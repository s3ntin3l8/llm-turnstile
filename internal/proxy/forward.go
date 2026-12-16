package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"strings"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/httpapi"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

const (
	// writeGrace is what is left to send a response after MaxRequest.
	writeGrace = 10 * time.Second
	// maxErrorBody is how much of a 400 is read to recognise a lost model.
	maxErrorBody = 64 << 10
)

var errModelGone = errors.New("the model server no longer has the model loaded")

// exchange is one request to the model server.
type exchange struct {
	app context.Context // done when the app has gone
	run context.Context // also done when the request has run too long
	// outcome is what the lease is released with.
	outcome scheduler.Outcome
}

// forward sends the request upstream and releases the lease when that exchange
// is over, however it ends.
func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, lease *scheduler.Lease, path string, body []byte) {
	x := &exchange{app: r.Context(), outcome: scheduler.OutcomeDone}
	start := time.Now()
	// Deferred, because ReverseProxy panics with http.ErrAbortHandler when a
	// response breaks off. It has closed the upstream body by then.
	defer func() {
		lease.Release(x.outcome)
		httpapi.AddLogAttrs(x.app, slog.Duration("run", time.Since(start)))
	}()

	run, cancel := context.WithTimeout(x.app, p.opts.MaxRequest)
	defer cancel()
	x.run = run

	// The server's write timeout started when the request arrived. The new
	// deadline also frees the lease of an app that stops reading.
	_ = http.NewResponseController(w).SetWriteDeadline(start.Add(p.opts.MaxRequest + writeGrace))

	out := r.WithContext(run)
	out.Body = io.NopCloser(bytes.NewReader(body))
	out.ContentLength = int64(len(body))
	out.TransferEncoding = nil

	(&httputil.ReverseProxy{
		Transport:     p.opts.Transport,
		FlushInterval: -1, // pass on every token as it arrives
		ErrorLog:      slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
		Rewrite: func(pr *httputil.ProxyRequest) {
			p.rewrite(pr, path)
		},
		ModifyResponse: x.inspect,
		ErrorHandler:   x.fail,
	}).ServeHTTP(w, out)
}

func (p *Proxy) rewrite(pr *httputil.ProxyRequest, path string) {
	// The endpoint's own path, not the app's spelling of it, and no query.
	pr.Out.URL.Path, pr.Out.URL.RawPath, pr.Out.URL.RawQuery = "/"+path, "", ""
	pr.SetURL(p.opts.Upstream)
	pr.Out.Trailer = nil
	// Only these headers are passed on. Above all not the app's key, its cookies
	// or anything about its address.
	header := http.Header{}
	for _, name := range []string{"Content-Type", "Accept", "User-Agent"} {
		if v := pr.In.Header.Get(name); v != "" {
			header.Set(name, v)
		}
	}
	if p.opts.UpstreamKey != "" {
		header.Set("Authorization", "Bearer "+p.opts.UpstreamKey)
	}
	pr.Out.Header = header
}

// inspect looks at the response before it is passed on.
func (x *exchange) inspect(resp *http.Response) error {
	switch {
	case resp.StatusCode >= 500:
		x.outcome = scheduler.OutcomeModelLost
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return fmt.Errorf("unexpected redirect, status %d", resp.StatusCode)
	case resp.StatusCode == http.StatusBadRequest:
		head, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		if err != nil {
			return fmt.Errorf("read error response: %w", err)
		}
		if modelGone(head) {
			return errModelGone
		}
		resp.Body = readCloser{io.MultiReader(bytes.NewReader(head), resp.Body), resp.Body}
	}
	resp.Body = &upstreamBody{ReadCloser: resp.Body, x: x}
	return nil
}

type readCloser struct {
	io.Reader
	io.Closer
}

// upstreamBody notices a response that breaks off.
type upstreamBody struct {
	io.ReadCloser
	x *exchange
}

func (b *upstreamBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	// An error because the app left, or because the time is up, says nothing
	// about the model.
	if err != nil && err != io.EOF && b.x.run.Err() == nil {
		b.x.outcome = scheduler.OutcomeModelLost
	}
	return n, err
}

// modelGone reports whether a 400 says that the model is not there, which
// happens when someone unloads or swaps it by hand.
func modelGone(body []byte) bool {
	var response struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &response) != nil {
		return false
	}
	var message string
	if json.Unmarshal(response.Error, &message) != nil {
		var object struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(response.Error, &object) != nil {
			return false
		}
		message = object.Message
	}
	return message == "Model unloaded." || strings.HasPrefix(message, "Failed to load model")
}

// fail answers when there is no response to pass on. Nothing has been sent yet.
func (x *exchange) fail(w http.ResponseWriter, _ *http.Request, err error) {
	var answer apiError
	switch {
	case errors.Is(err, errModelGone):
		// Apps rightly give up on a 400, but this is worth another try.
		x.outcome = scheduler.OutcomeModelLost
		answer = errModelLost
	case x.app.Err() != nil:
		panic(http.ErrAbortHandler)
	case x.run.Err() != nil:
		answer = errTooLong
	default:
		x.outcome = scheduler.OutcomeModelLost
		answer = errUpstream
	}
	httpapi.AddLogAttrs(x.app, slog.Any("error", err))
	writeError(w, answer)
}

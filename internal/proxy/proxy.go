// Package proxy serves the OpenAI-compatible API to the apps. Every model
// request takes a lease from the scheduler before it is sent upstream, so that
// none reaches the model server while its model is not loaded.
package proxy

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
	"github.com/s3ntin3l8/llm-turnstile/internal/httpapi"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// ModelLister reports the models the model server offers.
type ModelLister interface {
	Models(ctx context.Context) ([]string, error)
}

// Options configure a Proxy. All durations and limits must be set.
type Options struct {
	Upstream    *url.URL
	UpstreamKey string // may be empty
	Transport   http.RoundTripper
	Models      []config.Model
	Apps        []config.App

	// MaxRequest is how long a request may run once it has a lease.
	MaxRequest time.Duration
	// MaxBody is the largest request body accepted, in bytes.
	MaxBody int64
	// MaxBuffered bounds all request bodies held at once, in bytes. It must be
	// at least MaxBody.
	MaxBuffered int64
	// BodyTimeout is how long an app may take to send its request body.
	BodyTimeout time.Duration
	// ListTimeout bounds GET /v1/models.
	ListTimeout time.Duration
}

// Proxy is the handler for the /v1 API.
type Proxy struct {
	opts      Options
	scheduler *scheduler.Scheduler
	lister    ModelLister
	types     map[string]string // model name to type
	apps      []app
	bodies    budget
}

// app holds its key in a buffer of fixed size, so that comparing takes the same
// time whatever the lengths are.
type app struct {
	config.App
	key [config.MaxKeyLen]byte
	// priority is used when a request asks for none, maxPriority caps what it
	// may ask for.
	priority, maxPriority scheduler.Priority
}

// priorityHeader lets a request say how soon it wants to be served. It is not
// forwarded: see rewrite.
const priorityHeader = "X-Turnstile-Priority"

// New returns a proxy. Requests are forwarded only with a lease from s.
func New(opts Options, s *scheduler.Scheduler, lister ModelLister) *Proxy {
	p := &Proxy{opts: opts, scheduler: s, lister: lister, types: map[string]string{}, bodies: budget{max: opts.MaxBuffered}}
	for _, m := range opts.Models {
		p.types[m.Name] = m.Type
	}
	for _, a := range opts.Apps {
		known := app{App: a}
		copy(known.key[:], a.APIKey)
		// config.Load has checked them; a bad one means normal.
		known.priority, known.maxPriority, _ = a.Priorities()
		p.apps = append(p.apps, known)
	}
	return p
}

// Buffered reports the bytes reserved for request bodies.
func (p *Proxy) Buffered() int64 { return p.bodies.held() }

// ServeHTTP serves the three endpoints. Everything else is not found, above all
// the model server's management API, which only the scheduler may use.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var serve func(http.ResponseWriter, *http.Request, *app)
	switch r.Method + " " + r.URL.Path {
	case "POST /v1/chat/completions":
		serve = p.forwardTo("v1/chat/completions", config.TypeChat)
	case "POST /v1/embeddings":
		serve = p.forwardTo("v1/embeddings", config.TypeEmbedding)
	case "GET /v1/models":
		serve = p.listModels
	default:
		writeError(w, apiError{http.StatusNotFound, "invalid_request_error", "not_found", "unknown endpoint"})
		return
	}
	a, ok := p.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, apiError{http.StatusUnauthorized, "authentication_error", "invalid_api_key", "missing or invalid API key"})
		return
	}
	httpapi.AddLogAttrs(r.Context(), slog.String("app", a.Name))
	serve(w, r, a)
}

// authenticate finds the app that sent the request. It takes the same time
// whichever key matches, or none.
func (p *Proxy) authenticate(r *http.Request) (*app, bool) {
	scheme, key, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	key = strings.TrimSpace(key)
	var sent [config.MaxKeyLen]byte
	copy(sent[:], key)
	var found *app
	ok := false
	for i := range p.apps {
		a := &p.apps[i]
		// The lengths are compared too: the buffers of a key and of the same
		// key with zero bytes or with more than fits are alike.
		if subtle.ConstantTimeCompare(sent[:], a.key[:])&subtle.ConstantTimeEq(int32(len(key)), int32(len(a.APIKey))) == 1 {
			found, ok = a, true
		}
	}
	return found, ok && strings.EqualFold(scheme, "Bearer")
}

func (p *Proxy) listModels(w http.ResponseWriter, r *http.Request, _ *app) {
	ctx, cancel := context.WithTimeout(r.Context(), p.opts.ListTimeout)
	defer cancel()
	offered, err := p.lister.Models(ctx)
	if err != nil {
		if r.Context().Err() != nil {
			panic(http.ErrAbortHandler) // the app has gone
		}
		httpapi.AddLogAttrs(r.Context(), slog.Any("error", err))
		writeError(w, errUnavailable)
		return
	}

	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	list := struct {
		Object string  `json:"object"`
		Data   []model `json:"data"`
	}{Object: "list", Data: []model{}}
	for _, m := range p.opts.Models {
		if slices.Contains(offered, m.Name) {
			list.Data = append(list.Data, model{ID: m.Name, Object: "model", OwnedBy: "llm-turnstile"})
		}
	}
	writeJSON(w, http.StatusOK, list)
}

// forwardTo returns the handler of an endpoint that needs a model of the type.
func (p *Proxy) forwardTo(path, modelType string) func(http.ResponseWriter, *http.Request, *app) {
	return func(w http.ResponseWriter, r *http.Request, a *app) {
		priority := a.priority
		if v := r.Header.Get(priorityHeader); v != "" {
			asked, ok := scheduler.ParsePriority(v)
			if !ok {
				refuseUnread(w, apiError{http.StatusBadRequest, "invalid_request_error", "invalid_request",
					priorityHeader + " must be low, normal or high"})
				return
			}
			priority = min(asked, a.maxPriority)
		}
		// The body stays in memory until the handler returns, queued and running
		// time included, so room for it is reserved before it is read.
		if r.ContentLength > p.opts.MaxBody {
			refuseUnread(w, errTooLarge)
			return
		}
		reserved := r.ContentLength
		if reserved < 0 {
			reserved = p.opts.MaxBody // the length is not known yet
		}
		if !p.bodies.reserve(reserved) {
			refuseUnread(w, errOverloaded)
			return
		}
		// Deferred, so that a panic with http.ErrAbortHandler gives it back too.
		defer func() { p.bodies.release(reserved) }()

		body, ok := p.readBody(w, r)
		if !ok {
			return
		}
		p.bodies.release(reserved - int64(len(body)))
		reserved = int64(len(body))
		model, err := modelOf(body)
		if err != nil {
			writeError(w, apiError{http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error()})
			return
		}
		switch t, known := p.types[model]; {
		case !known:
			writeError(w, errUnknownModel)
			return
		case t != modelType:
			httpapi.AddLogAttrs(r.Context(), slog.String("model", model))
			writeError(w, apiError{http.StatusBadRequest, "invalid_request_error", "invalid_model_type",
				"this endpoint needs a model of type " + modelType})
			return
		}
		httpapi.AddLogAttrs(r.Context(), slog.String("model", model))

		queued := time.Now()
		lease, err := p.scheduler.Acquire(r.Context(), scheduler.Request{App: a.Name, Priority: priority, Model: model})
		httpapi.AddLogAttrs(r.Context(), slog.Duration("queue", time.Since(queued)))
		if err != nil {
			p.refuse(w, r, err)
			return
		}
		p.forward(w, r, lease, path, body)
	}
}

// readBody reads the whole request body before the request is queued: the model
// is in it, and a queued request should not depend on the app still sending.
func (p *Proxy) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	// The server's read timeout is meant for headers and small bodies, so the
	// body gets its own. Without a body, net/http is already watching the
	// connection, and a deadline would cancel the request.
	rc := http.NewResponseController(w)
	if r.ContentLength != 0 {
		_ = rc.SetReadDeadline(time.Now().Add(p.opts.BodyTimeout))
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, p.opts.MaxBody))
	var maxBytes *http.MaxBytesError
	switch {
	case errors.As(err, &maxBytes):
		writeError(w, errTooLarge)
	case errors.Is(err, os.ErrDeadlineExceeded):
		writeError(w, apiError{http.StatusRequestTimeout, "invalid_request_error", "request_timeout",
			"the request body took too long to arrive"})
	case err != nil:
		panic(http.ErrAbortHandler) // the app has gone
	default:
		// An expired read deadline would cancel the request while it waits or
		// runs. net/http lifts it itself once a body has been read to its end;
		// this does not rely on that.
		_ = rc.SetReadDeadline(time.Time{})
		return body, true
	}
	return nil, false
}

// refuseUnread answers without reading the body, so the connection cannot be
// used again.
func refuseUnread(w http.ResponseWriter, e apiError) {
	w.Header().Set("Connection", "close")
	writeError(w, e)
}

// modelOf returns the body's "model". It matches the key exactly and rejects
// duplicates, so that the model server cannot read another model from the same
// bytes than the proxy did.
func modelOf(body []byte) (string, error) {
	invalid := errors.New("the request body must be a JSON object")
	if !json.Valid(body) {
		return "", invalid
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return "", invalid
	}
	var model string
	seen := false
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return "", invalid
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return "", invalid
		}
		if key != "model" {
			continue
		}
		if seen {
			return "", errors.New(`the request has more than one "model"`)
		}
		seen = true
		if err := json.Unmarshal(value, &model); err != nil {
			return "", errors.New(`"model" must be a string`)
		}
	}
	if model == "" {
		return "", errors.New(`"model" is required`)
	}
	return model, nil
}

// refuse answers a request that got no lease.
func (p *Proxy) refuse(w http.ResponseWriter, r *http.Request, err error) {
	// The scheduler's errors come first: a load that timed out also matches
	// context.DeadlineExceeded.
	var answer apiError
	switch {
	case errors.Is(err, scheduler.ErrClosed):
		answer = errShuttingDown
	case errors.Is(err, scheduler.ErrLoadFailed):
		answer = errLoadFailed
	case errors.Is(err, scheduler.ErrBackendUnavailable):
		answer = errUnavailable
	case errors.Is(err, scheduler.ErrUnknownModel):
		answer = errUnknownModel
	default:
		// The app disconnected while queued: there is nobody to answer.
		panic(http.ErrAbortHandler)
	}
	// The cause names the upstream host, so it is logged and not sent.
	httpapi.AddLogAttrs(r.Context(), slog.Any("error", err))
	writeError(w, answer)
}

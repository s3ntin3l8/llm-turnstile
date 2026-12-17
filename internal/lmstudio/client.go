// Package lmstudio talks to LM Studio's management API. Its Client is the
// scheduler's Backend.
package lmstudio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

const (
	// maxResponse bounds what is read of a successful response. A machine with
	// many downloaded models lists a few MiB at most.
	maxResponse = 16 << 20
	// maxExcerpt bounds how much of an error body ends up in an error.
	maxExcerpt = 300
	// While a model loads, the server may answer the list with a 5xx for a few
	// seconds. The list is asked again after listPause, for up to listRetryFor.
	listRetryFor = 10 * time.Second
	listPause    = 250 * time.Millisecond
	// typeLLM is the type of the models of which only one may be loaded.
	typeLLM = "llm"
)

// Client calls one LM Studio server. Every call is bounded by its context only:
// a load takes minutes.
type Client struct {
	base   *url.URL
	apiKey string
	http   *http.Client

	retryFor, pause time.Duration // for the list
}

// NewTransport returns a transport for talking to the model server: it ignores
// proxy settings from the environment, which would send prompts elsewhere.
func NewTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	// Gives up early on a machine that is switched off and does not even refuse
	// the connection.
	t.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	// Every request gets its own connection: a POST sent on a reused one that
	// the server has just closed fails and cannot be repeated, and the setup
	// costs nothing next to a model's run time.
	t.DisableKeepAlives = true
	// Responses are passed on as they are, and error bodies are inspected.
	t.DisableCompression = true
	return t
}

// New returns a client for the server at base. apiKey may be empty.
func New(base *url.URL, apiKey string) *Client {
	return &Client{
		base:   base,
		apiKey: apiKey,
		http: &http.Client{
			Transport: NewTransport(),
			// A redirect is an error, like any other non-2xx answer: following
			// one could send the key to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		retryFor: listRetryFor,
		pause:    listPause,
	}
}

type model struct {
	Key             string `json:"key"`
	Type            string `json:"type"`
	LoadedInstances []struct {
		ID string `json:"id"`
	} `json:"loaded_instances"`
}

// statusError is an answer other than 2xx.
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string { return fmt.Sprintf("status %d: %q", e.code, e.body) }

// list asks for the models. While a model loads the server may answer with a
// 5xx for a few seconds, so that is asked again, but only that: a 4xx, an
// answer that cannot be read and a failed connection are not. When the retries
// run out or ctx ends, the last answer is the error, not the ended context.
func (c *Client) list(ctx context.Context) ([]model, error) {
	ctx, cancel := context.WithTimeout(ctx, c.retryFor)
	defer cancel()
	var last error
	for {
		models, err := c.listOnce(ctx)
		var status *statusError
		switch {
		case err == nil:
			return models, nil
		case errors.As(err, &status) && status.code >= 500:
			last = err
		case last != nil && ctx.Err() != nil:
			return nil, last // the attempt was cut off
		default:
			return nil, err
		}
		select {
		case <-time.After(c.pause):
		case <-ctx.Done():
			return nil, last
		}
	}
}

func (c *Client) listOnce(ctx context.Context) ([]model, error) {
	var out struct {
		Models []model `json:"models"`
	}
	if err := c.call(ctx, http.MethodGet, "api/v1/models", nil, &out); err != nil {
		return nil, fmt.Errorf("list models: %w", err)
	}
	// A wrong URL can answer 200 with other JSON, which must not look like a
	// server without any model.
	if out.Models == nil {
		return nil, fmt.Errorf("list models: the response has no \"models\" list")
	}
	return out.Models, nil
}

// Models reports the keys of all models the server offers, loaded or not.
func (c *Client) Models(ctx context.Context) ([]string, error) {
	models, err := c.list(ctx)
	if err != nil {
		return nil, err
	}
	keys := make([]string, len(models))
	for i, m := range models {
		keys[i] = m.Key
	}
	return keys, nil
}

// Loaded reports the models that have an instance, with whether each is of
// type "llm". Models of any other type, or of none, are not.
func (c *Client) Loaded(ctx context.Context) ([]scheduler.LoadedModel, error) {
	models, err := c.list(ctx)
	if err != nil {
		slog.Warn("cannot read the loaded models", "error", err)
		return nil, err
	}
	var loaded []scheduler.LoadedModel
	for _, m := range models {
		if len(m.LoadedInstances) > 0 {
			loaded = append(loaded, scheduler.LoadedModel{Name: m.Key, LLM: m.Type == typeLLM})
		}
	}
	return loaded, nil
}

// instances returns the ids of the model's loaded instances.
func (c *Client) instances(ctx context.Context, key string) ([]string, error) {
	models, err := c.list(ctx)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, m := range models {
		if m.Key != key {
			continue
		}
		for _, i := range m.LoadedInstances {
			ids = append(ids, i.ID)
		}
	}
	return ids, nil
}

// Load loads the model, unless it has an instance already: loading it again
// could create a second one.
func (c *Client) Load(ctx context.Context, key string) (err error) {
	start := time.Now()
	ids, err := c.instances(ctx, key)
	if err == nil && len(ids) > 0 {
		slog.Debug("model already loaded", "model", key)
		return nil
	}
	defer func() { logChange("loaded model", "loading model failed", key, start, err) }()
	if err != nil {
		return err
	}
	return c.call(ctx, http.MethodPost, "api/v1/models/load", map[string]string{"model": key}, nil)
}

// Unload unloads all instances of the model. None being loaded is success.
func (c *Client) Unload(ctx context.Context, key string) (err error) {
	start := time.Now()
	ids, err := c.instances(ctx, key)
	if err == nil && len(ids) == 0 {
		return nil
	}
	defer func() { logChange("unloaded model", "unloading model failed", key, start, err) }()
	if err != nil {
		return err
	}
	for _, id := range ids {
		err := c.call(ctx, http.MethodPost, "api/v1/models/unload", map[string]string{"instance_id": id}, nil)
		if err == nil {
			continue
		}
		// It may have gone meanwhile, by hand or by its TTL. Ask rather than
		// interpret the error.
		left, listErr := c.instances(ctx, key)
		if listErr != nil {
			return err
		}
		for _, other := range left {
			if other == id {
				return err
			}
		}
	}
	return nil
}

func logChange(done, failed, key string, start time.Time, err error) {
	if err != nil {
		slog.Error(failed, "model", key, "duration", time.Since(start), "error", err)
		return
	}
	slog.Info(done, "model", key, "duration", time.Since(start))
}

// call sends one request. in is sent as JSON and out is decoded from the
// response; either may be nil.
func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base.JoinPath(path).String(), body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, maxExcerpt))
		return &statusError{resp.StatusCode, strings.TrimSpace(string(excerpt))}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if len(data) > maxResponse {
		return fmt.Errorf("response is larger than %d bytes", maxResponse)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

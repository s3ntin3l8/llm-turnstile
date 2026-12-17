package lmstudio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// server answers the model list with instances of model "m" and records the
// other calls. fail, if set, may answer one of them itself.
type server struct {
	instances []string
	calls     []string
	fail      func(w http.ResponseWriter, call string) bool
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		var ids []string
		for _, id := range s.instances {
			ids = append(ids, `{"id":"`+id+`","config":{"parallel":4},"remaining_ttl_seconds":60}`)
		}
		_, _ = io.WriteString(w, `{"models":[{"type":"llm","key":"m","extra":1,"loaded_instances":[`+strings.Join(ids, ",")+`]},`+
			`{"type":"embedding","key":"other","loaded_instances":[]}]}`)
		return
	}
	body, _ := io.ReadAll(r.Body)
	call := strings.TrimPrefix(r.URL.Path, "/prefix/api/v1/models/") + " " + string(body)
	s.calls = append(s.calls, call)
	if s.fail != nil && s.fail(w, call) {
		return
	}
	s.instances = slices.DeleteFunc(s.instances, func(id string) bool { return strings.Contains(call, `"`+id+`"`) })
}

func client(t *testing.T, h http.Handler, key string) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL + "/prefix")
	if err != nil {
		t.Fatal(err)
	}
	c := New(u, key)
	c.retryFor, c.pause = 250*time.Millisecond, time.Millisecond
	return c
}

func TestModelsAndLoaded(t *testing.T) {
	c := client(t, &server{instances: []string{"m"}}, "")
	if got, err := c.Models(t.Context()); err != nil || !slices.Equal(got, []string{"m", "other"}) {
		t.Errorf("Models = %q, %v", got, err)
	}
	if got, err := c.Loaded(t.Context()); err != nil || !slices.Equal(got, []scheduler.LoadedModel{{Name: "m", LLM: true}}) {
		t.Errorf("Loaded = %v, %v", got, err)
	}
}

func TestLoad(t *testing.T) {
	s := &server{}
	c := client(t, s, "")
	if err := c.Load(t.Context(), "m"); err != nil || !slices.Equal(s.calls, []string{`load {"model":"m"}`}) {
		t.Errorf("Load = %v, calls %q", err, s.calls)
	}
	// A loaded model is left alone, or there would be a second instance.
	s.instances, s.calls = []string{"m"}, nil
	if err := c.Load(t.Context(), "m"); err != nil || len(s.calls) != 0 {
		t.Errorf("Load of a loaded model = %v, calls %q", err, s.calls)
	}
}

func TestUnload(t *testing.T) {
	s := &server{instances: []string{"m", "m:2"}}
	c := client(t, s, "")
	if err := c.Unload(t.Context(), "m"); err != nil {
		t.Fatal(err)
	}
	if want := []string{`unload {"instance_id":"m"}`, `unload {"instance_id":"m:2"}`}; !slices.Equal(s.calls, want) {
		t.Errorf("calls = %q", s.calls)
	}
	s.calls = nil
	if err := c.Unload(t.Context(), "m"); err != nil || len(s.calls) != 0 {
		t.Errorf("Unload with nothing loaded = %v, calls %q", err, s.calls)
	}
}

func TestUnloadFails(t *testing.T) {
	refuse := func(w http.ResponseWriter) bool {
		http.Error(w, "busy", http.StatusConflict)
		return true
	}
	s := &server{instances: []string{"m"}}
	s.fail = func(w http.ResponseWriter, _ string) bool { return refuse(w) }
	c := client(t, s, "")
	if err := c.Unload(t.Context(), "m"); err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "busy") {
		t.Errorf("Unload = %v, want the status and the body", err)
	}
	// The instance went away by itself.
	s.fail = func(w http.ResponseWriter, _ string) bool {
		s.instances = nil
		return refuse(w)
	}
	if err := c.Unload(t.Context(), "m"); err != nil {
		t.Errorf("Unload of a vanished instance = %v", err)
	}
}

// Without the list nothing is changed: a load could make a second instance.
func TestChangesNeedTheList(t *testing.T) {
	var calls []string
	c := client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method)
		http.Error(w, "starting up", http.StatusServiceUnavailable)
	}), "")
	if err := c.Load(t.Context(), "m"); err == nil {
		t.Error("Load = nil, want an error")
	}
	if err := c.Unload(t.Context(), "m"); err == nil {
		t.Error("Unload = nil, want an error")
	}
	if len(calls) == 0 || slices.ContainsFunc(calls, func(m string) bool { return m != http.MethodGet }) {
		t.Errorf("calls = %q, want lists only", calls)
	}
}

// An unload that fails stays failed when the list cannot say otherwise.
func TestUnloadFailsAndSoDoesTheList(t *testing.T) {
	s := &server{instances: []string{"m"}}
	down := false
	s.fail = func(w http.ResponseWriter, _ string) bool {
		down = true
		http.Error(w, "busy", http.StatusConflict)
		return true
	}
	c := client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down {
			http.Error(w, "gone", http.StatusServiceUnavailable)
			return
		}
		s.ServeHTTP(w, r)
	}), "")
	if err := c.Unload(t.Context(), "m"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Errorf("Unload = %v, want the unload's own error", err)
	}
}

func TestBadAnswers(t *testing.T) {
	cases := map[string]struct {
		handler http.HandlerFunc
		want    string
	}{
		"long error body": {func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, strings.Repeat("x", 10_000), http.StatusInternalServerError)
		}, "status 500"},
		"redirect": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		}, "status 302"},
		"other JSON": {func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{}`) }, `no "models" list`},
		"not JSON":   {func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `<html>`) }, "decode"},
		"too large": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(make([]byte, maxResponse+1))
		}, "larger than"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := client(t, tc.handler, "").Loaded(t.Context())
			if err == nil || !strings.Contains(err.Error(), tc.want) || len(err.Error()) > 500 {
				t.Errorf("error = %.600v, want a short one with %q", err, tc.want)
			}
		})
	}
}

func TestKey(t *testing.T) {
	for key, want := range map[string]string{"": "", "placeholder": "Bearer placeholder"} { // pragma: allowlist secret
		var got string
		c := client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Authorization")
			_, _ = io.WriteString(w, `{"models":[]}`)
		}), key)
		if _, err := c.Loaded(t.Context()); err != nil || got != want {
			t.Errorf("key %q: Authorization = %q, %v; want %q", key, got, err, want)
		}
	}
}

func TestTransportIgnoresProxyEnvironment(t *testing.T) {
	if NewTransport().Proxy != nil {
		t.Error("the transport may send requests through a proxy")
	}
}

// The list answers 5xx for a while after a model starts to load.
func TestListIsRetriedOn5xx(t *testing.T) {
	n := 0
	c := client(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n++; n < 4 {
			http.Error(w, "loading", http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, `{"models":[{"type":"llm","key":"m","loaded_instances":[{"id":"m"}]}]}`)
	}), "")
	got, err := c.Loaded(t.Context())
	if err != nil || n != 4 || !slices.Equal(got, []scheduler.LoadedModel{{Name: "m", LLM: true}}) {
		t.Errorf("Loaded = %v, %v after %d calls, want success on the fourth", got, err, n)
	}
}

func TestListIsNotRetriedOtherwise(t *testing.T) {
	for name, handler := range map[string]http.HandlerFunc{
		"4xx":       func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusUnauthorized) },
		"malformed": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `<html>`) },
		"no list":   func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{}`) },
	} {
		t.Run(name, func(t *testing.T) {
			n := 0
			c := client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { n++; handler(w, r) }), "")
			if _, err := c.Loaded(t.Context()); err == nil || n != 1 {
				t.Errorf("Loaded = %v after %d calls, want an error after one", err, n)
			}
		})
	}
	t.Run("connection refused", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		u, _ := url.Parse(srv.URL)
		srv.Close()
		c := New(u, "")
		start := time.Now()
		if _, err := c.Loaded(t.Context()); err == nil || time.Since(start) > c.pause {
			t.Errorf("Loaded = %v after %v, want an immediate error", err, time.Since(start))
		}
	})
}

// A load or an unload is sent once, whatever the answer.
func TestChangesAreNeverRetried(t *testing.T) {
	s := &server{instances: []string{"m"}}
	s.fail = func(w http.ResponseWriter, _ string) bool {
		http.Error(w, "boom", http.StatusInternalServerError)
		return true
	}
	c := client(t, s, "")
	_ = c.Unload(t.Context(), "m")
	if len(s.calls) != 1 {
		t.Errorf("calls = %q, want the unload once", s.calls)
	}
	s.instances, s.calls = nil, nil
	_ = c.Load(t.Context(), "m")
	if len(s.calls) != 1 {
		t.Errorf("calls = %q, want the load once", s.calls)
	}
}

// The error is the server's last answer, not a bare deadline, whether the retry
// limit or the caller's context ends it, and the caller's context still ends it.
func TestListRetryEndsWithTheLastAnswer(t *testing.T) {
	always500 := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "loading", http.StatusInternalServerError)
	})
	c := client(t, always500, "")
	_, err := c.Loaded(t.Context())
	if err == nil || !strings.Contains(err.Error(), "status 500") || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("after the retry limit: %v, want the last status", err)
	}

	c.retryFor, c.pause = time.Minute, 5*time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.Loaded(ctx)
	if err == nil || !strings.Contains(err.Error(), "status 500") || time.Since(start) > 5*time.Second {
		t.Errorf("after the caller's deadline: %v in %v, want the last status soon", err, time.Since(start))
	}

	ctx, cancel = context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if _, err = c.Loaded(ctx); err == nil || ctx.Err() == nil || time.Since(start) > 5*time.Second {
		t.Errorf("after the caller is gone: %v, want an error as soon as it is", err)
	}
}

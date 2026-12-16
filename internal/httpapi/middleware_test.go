package httpapi

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/http/httputil"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// records returns the logged records with the given message.
func (b *syncBuffer) records(t *testing.T, msg string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("bad log line %q: %v", line, err)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	logs := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

// serve runs h behind the server's middleware, on a real connection.
func serve(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(withMiddleware(h))
	t.Cleanup(srv.Close)
	return srv
}

func get(url string) (status int, body string, err error) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

func TestPanicAndLogging(t *testing.T) {
	cases := map[string]struct {
		handler     http.HandlerFunc
		status      int // logged, and received unless the request is aborted
		bytes       int
		aborted     bool
		crashLogged bool
	}{
		"ok": {
			handler: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("hello")) },
			status:  200, bytes: 5,
		},
		"nothing written": {
			handler: func(http.ResponseWriter, *http.Request) {},
			status:  200,
		},
		"first final status wins": {
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusTeapot)
				w.WriteHeader(http.StatusOK)
			},
			status: 418,
		},
		"panic before writing": {
			handler: func(http.ResponseWriter, *http.Request) { panic("boom") },
			status:  500, bytes: len("internal server error\n"), crashLogged: true,
		},
		"panic after early hints": {
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusEarlyHints)
				panic("boom")
			},
			status: 500, bytes: len("internal server error\n"), crashLogged: true,
		},
		"panic after writing": {
			handler: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("part"))
				panic("boom")
			},
			status: 200, bytes: 4, aborted: true, crashLogged: true,
		},
		"panic after flushing headers": {
			handler: func(w http.ResponseWriter, _ *http.Request) {
				_ = http.NewResponseController(w).Flush()
				panic("boom")
			},
			status: 200, aborted: true, crashLogged: true,
		},
		"deliberate abort": {
			handler: func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
			status:  0, aborted: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			srv := serve(t, tc.handler)

			status, body, err := get(srv.URL + "/x?token=hunter2")
			srv.Close() // waits for the handler, and so for its log records

			if tc.aborted {
				if err == nil {
					t.Errorf("client saw a complete response: %d %q", status, body)
				}
			} else if err != nil || status != tc.status || len(body) != tc.bytes {
				t.Errorf("got %d %q %v, want status %d and %d bytes", status, body, err, tc.status, tc.bytes)
			}

			requests := logs.records(t, "request")
			if len(requests) != 1 {
				t.Fatalf("got %d request records, want 1", len(requests))
			}
			rec := requests[0]
			if rec["method"] != "GET" || rec["path"] != "/x" || rec["status"] != float64(tc.status) ||
				rec["bytes"] != float64(tc.bytes) || rec["duration"] == nil || (rec["aborted"] == true) != tc.aborted {
				t.Errorf("unexpected request record: %v", rec)
			}

			crashes := logs.records(t, "panic recovered")
			if (len(crashes) == 1) != tc.crashLogged {
				t.Errorf("crash records = %v, want logged %v", crashes, tc.crashLogged)
			}
			if tc.crashLogged && len(crashes) == 1 && !strings.Contains(crashes[0]["stack"].(string), "middleware_test.go") {
				t.Errorf("stack does not show the panicking handler: %v", crashes[0]["stack"])
			}
			logs.mu.Lock()
			defer logs.mu.Unlock()
			if strings.Contains(logs.buf.String(), "hunter2") {
				t.Error("query string was logged")
			}
		})
	}
}

func TestHealthLogLevel(t *testing.T) {
	cases := map[string]struct {
		path   string
		status int
		level  string
	}{
		"healthy":    {"/health", 200, "DEBUG"},
		"unhealthy":  {"/health", 503, "INFO"},
		"other path": {"/other", 200, "INFO"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			h := withMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tc.path, nil))

			requests := logs.records(t, "request")
			if len(requests) != 1 || requests[0]["level"] != tc.level {
				t.Errorf("request records = %v, want one at %s", requests, tc.level)
			}
		})
	}
}

func TestReverseProxyUpstreamDiesMidBody(t *testing.T) {
	logs := captureLogs(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("first half"))
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(target) }}
	front := serve(t, proxy.ServeHTTP)

	status, body, err := get(front.URL)
	front.Close()

	if err == nil {
		t.Errorf("client saw a complete response: %d %q", status, body)
	}
	if crashes := logs.records(t, "panic recovered"); len(crashes) != 0 {
		t.Errorf("abort logged as a crash: %v", crashes)
	}
	requests := logs.records(t, "request")
	if len(requests) != 1 || requests[0]["aborted"] != true || requests[0]["status"] != float64(200) {
		t.Errorf("unexpected request records: %v", requests)
	}
}

func TestStreamingThroughMiddleware(t *testing.T) {
	flushers := map[string]func(*testing.T, http.ResponseWriter){
		"ResponseController": func(t *testing.T, w http.ResponseWriter) {
			rc := http.NewResponseController(w)
			if err := rc.SetWriteDeadline(time.Now().Add(time.Minute)); err != nil {
				t.Errorf("SetWriteDeadline: %v", err)
			}
			if err := rc.Flush(); err != nil {
				t.Errorf("Flush: %v", err)
			}
		},
		"http.Flusher": func(t *testing.T, w http.ResponseWriter) {
			f, ok := w.(http.Flusher)
			if !ok {
				t.Error("not an http.Flusher")
				return
			}
			f.Flush()
		},
	}
	for name, flush := range flushers {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			srv := serve(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("one\n"))
				flush(t, w)
				select {
				case <-release:
				case <-time.After(5 * time.Second):
					t.Error("first chunk never reached the client")
				}
				_, _ = w.Write([]byte("two\n"))
			})

			resp, err := http.Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			body := bufio.NewReader(resp.Body)
			if line, err := body.ReadString('\n'); line != "one\n" {
				t.Fatalf("first chunk = %q, %v", line, err)
			}
			close(release)
			if rest, err := io.ReadAll(body); err != nil || string(rest) != "two\n" {
				t.Errorf("rest = %q, %v", rest, err)
			}
		})
	}
}

func TestInformationalResponse(t *testing.T) {
	logs := captureLogs(t)
	srv := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusCreated)
	})

	var informational []int
	trace := &httptrace.ClientTrace{Got1xxResponse: func(code int, _ textproto.MIMEHeader) error {
		informational = append(informational, code)
		return nil
	}}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	srv.Close()

	if resp.StatusCode != http.StatusCreated || len(informational) != 1 || informational[0] != http.StatusEarlyHints {
		t.Errorf("got %d after %v, want 201 after [103]", resp.StatusCode, informational)
	}
	if requests := logs.records(t, "request"); len(requests) != 1 || requests[0]["status"] != float64(201) {
		t.Errorf("unexpected request records: %v", requests)
	}
}

func TestHijack(t *testing.T) {
	logs := captureLogs(t)
	h := withMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("not an http.Hijacker")
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = brw.WriteString("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
		_ = brw.Flush()
	}))
	// Server.Close does not wait for hijacked connections, so signal when the
	// middleware has returned.
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()

	if status, _, err := get(srv.URL); err != nil || status != http.StatusNoContent {
		t.Errorf("got %d, %v; want 204", status, err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return")
	}
	if requests := logs.records(t, "request"); len(requests) != 1 || requests[0]["hijacked"] != true {
		t.Errorf("unexpected request records: %v", requests)
	}
}

// captureLogs uses a JSONHandler and records decodes it, so this checks the
// attribute value itself and not a handler's escaping of it.
func TestLoggedPathHasNoLineBreaks(t *testing.T) {
	cases := map[string]struct{ target, want string }{
		"normal path": {"/a/b%20c", "/a/b c"},
		"CR and LF":   {"/a%0d%0aforged%0a", "/aforged"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			h := withMiddleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				panic("boom")
			}))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tc.target, nil))

			for _, msg := range []string{"request", "panic recovered"} {
				records := logs.records(t, msg)
				if len(records) != 1 || records[0]["path"] != tc.want {
					t.Errorf("%q records = %v, want path %q", msg, records, tc.want)
				}
			}
		})
	}
}

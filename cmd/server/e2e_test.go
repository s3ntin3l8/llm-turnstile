package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

const (
	keyOne = "placeholder-one" // pragma: allowlist secret
	keyTwo = "placeholder-two" // pragma: allowlist secret
)

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// records returns the logged records with the given message.
func (b *logBuffer) records(msg string) []map[string]any {
	var out []map[string]any
	for line := range strings.Lines(b.String()) {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

// rig is the whole service in front of a fake LM Studio.
type rig struct {
	t       *testing.T
	lm      *fakeLM
	url     string
	service *service
	logs    *logBuffer
	stop    context.CancelFunc
	stopped chan error
}

type setup func(*config.Config, *timings)

func newRig(t *testing.T, changes ...setup) *rig {
	t.Helper()
	logs := &logBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	lm := newFakeLM(t)
	cfg := config.Config{
		Upstream: config.UpstreamConfig{URL: "http://" + lm.addr, APIKey: upstreamKey},
		Models: []config.Model{
			{Name: chatA, Type: config.TypeChat, Parallel: parallel[chatA]},
			{Name: chatB, Type: config.TypeChat, Parallel: parallel[chatB]},
			{Name: embed, Type: config.TypeEmbedding, Parallel: parallel[embed]},
		},
		Apps: []config.App{
			{Name: "one", APIKey: keyOne},
			{Name: "two", APIKey: keyTwo},
		},
		Limits: config.LimitsConfig{MaxBodyMiB: 1, MaxBufferedMiB: 64},
	}
	durations := timings{
		read:  200 * time.Millisecond,
		write: 200 * time.Millisecond,
		scheduler: scheduler.Config{
			FairnessWait:  200 * time.Millisecond,
			MinTurn:       10 * time.Millisecond,
			LoadTimeout:   5 * time.Second,
			UnloadTimeout: 5 * time.Second,
			ProbeTimeout:  2 * time.Second,
		},
		maxRequest: 20 * time.Second,
		body:       10 * time.Second,
		list:       300 * time.Millisecond,
		shutdown:   time.Second,
	}
	for _, change := range changes {
		change(&cfg, &durations)
	}

	svc, err := newService(cfg, durations)
	if err != nil {
		t.Fatal(err)
	}
	l := listen(t)
	ctx, stop := context.WithCancel(context.Background())
	r := &rig{t: t, lm: lm, url: "http://" + l.Addr().String(), service: svc, logs: logs, stop: stop, stopped: make(chan error, 1)}
	go func() { r.stopped <- svc.serve(ctx, l) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-r.stopped:
			if err != nil {
				t.Errorf("serve = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("serve did not return")
		}
	})
	return r
}

type response struct {
	status int
	header http.Header
	body   string
	err    error // no response, or one that broke off
}

// code is the error code of an OpenAI-style error response.
func (r response) code() string {
	var body struct {
		Error struct{ Message, Type, Code string }
	}
	if json.Unmarshal([]byte(r.body), &body) != nil || body.Error.Message == "" || body.Error.Type == "" {
		return ""
	}
	return body.Error.Code
}

// call is a request under way.
type call struct {
	t      *testing.T
	cancel context.CancelFunc
	done   chan response
}

func (c call) wait() response {
	c.t.Helper()
	select {
	case r := <-c.done:
		return r
	case <-time.After(10 * time.Second):
		c.t.Fatal("no response")
		return response{}
	}
}

func (c call) ok() {
	c.t.Helper()
	if r := c.wait(); r.err != nil || r.status != http.StatusOK {
		c.t.Fatalf("got %d %q %v, want 200", r.status, r.body, r.err)
	}
}

var client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (r *rig) send(method, path, key string, body io.Reader, header ...string) call {
	ctx, cancel := context.WithCancel(context.Background())
	c := call{t: r.t, cancel: cancel, done: make(chan response, 1)}
	req, err := http.NewRequestWithContext(ctx, method, r.url+path, body)
	if err != nil {
		r.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	go func() {
		defer cancel()
		resp, err := client.Do(req)
		if err != nil {
			c.done <- response{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		c.done <- response{status: resp.StatusCode, header: resp.Header, body: string(b), err: err}
	}()
	return c
}

func body(model, test string) io.Reader {
	return strings.NewReader(fmt.Sprintf(`{"model":%q,"test":%q}`, model, test))
}

func path(model string) string {
	if model == embed {
		return "/v1/embeddings"
	}
	return "/v1/chat/completions"
}

// ask sends a model request.
func (r *rig) ask(key, model, test string) call {
	return r.send(http.MethodPost, path(model), key, body(model, test))
}

// until waits for something to become true.
func (r *rig) until(what string, ok func() bool) {
	r.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s: %+v", what, r.service.scheduler.Snapshot())
		}
	}
}

// running waits until n requests are being answered by the fake.
func (r *rig) running(n int) {
	r.t.Helper()
	r.until(fmt.Sprintf("%d running upstream", n), func() bool { _, _, got := r.lm.counts(); return got == n })
}

func (r *rig) queued(n int) {
	r.t.Helper()
	r.until(fmt.Sprintf("%d queued", n), func() bool { return len(r.service.scheduler.Snapshot().Queued) == n })
}

// idle waits until no lease is out.
func (r *rig) idle() {
	r.t.Helper()
	r.until("no lease", func() bool { return len(r.service.scheduler.Snapshot().Running) == 0 })
}

// The bug this proxy exists for: two apps with different models.
func TestTwoAppsWithDifferentModels(t *testing.T) {
	r := newRig(t)
	var calls []call
	for range 8 {
		calls = append(calls, r.ask(keyOne, chatA, ""), r.ask(keyTwo, chatB, ""), r.ask(keyOne, embed, ""))
	}
	for _, c := range calls {
		c.ok()
	}
	if got := r.lm.changes(); !strings.Contains(got, "load "+chatA) || !strings.Contains(got, "load "+chatB) {
		t.Errorf("loads = %q", got)
	}
}

func TestForwardedRequest(t *testing.T) {
	r := newRig(t)
	const sent = "{ \"test\": \"\",\n  \"model\":\"vendor/chat-a\", \"messages\": [{\"content\": \"a secret prompt \\u00e9\"}] }"
	resp := r.send(http.MethodPost, "/v1/chat/completions?token=hunter2", keyOne, strings.NewReader(sent),
		"Content-Type", "application/json", "Accept", "text/event-stream", "Cookie", "session=hunter2",
		"X-Forwarded-For", "192.0.2.1", "X-Real-Ip", "192.0.2.1", "Forwarded", "for=192.0.2.1",
		"Accept-Encoding", "gzip", "X-Custom", "hunter2", "X-Turnstile-Priority", "low").wait()
	if resp.status != http.StatusOK || resp.body != `{"ok":true}` {
		t.Fatalf("got %d %q %v", resp.status, resp.body, resp.err)
	}
	got, gotBody := r.lm.lastRequest()
	if gotBody != sent {
		t.Errorf("body = %q, want it unchanged", gotBody)
	}
	if got.URL.RawQuery != "" || got.Header.Get("Content-Type") != "application/json" || got.Header.Get("Accept") != "text/event-stream" {
		t.Errorf("forwarded %q %v", got.URL.RawQuery, got.Header)
	}
	for _, name := range []string{"Cookie", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto",
		"X-Real-Ip", "Forwarded", "Accept-Encoding", "X-Custom", "X-Turnstile-Priority"} {
		if v := got.Header.Get(name); v != "" {
			t.Errorf("forwarded %s: %q", name, v)
		}
	}

	r.idle()
	r.until("the log line", func() bool { return len(r.logs.records("request")) == 1 })
	rec := r.logs.records("request")[0]
	if rec["app"] != "one" || rec["model"] != chatA || rec["path"] != "/v1/chat/completions" ||
		rec["status"] != float64(200) || rec["bytes"] != float64(len(resp.body)) || rec["queue"] == nil || rec["run"] == nil {
		t.Errorf("request record = %v", rec)
	}
	if len(r.logs.records("loaded model")) != 1 || r.logs.records("loaded model")[0]["duration"] == nil {
		t.Errorf("load records = %v", r.logs.records("loaded model"))
	}
	for _, secret := range []string{"secret prompt", "hunter2", keyOne, upstreamKey, `"ok"`} { // pragma: allowlist secret
		if strings.Contains(r.logs.String(), secret) {
			t.Errorf("logs contain %q", secret)
		}
	}
}

func TestStreamingArrivesAsItIsSent(t *testing.T) {
	r := newRig(t)
	req, err := http.NewRequest(http.MethodPost, r.url+"/v1/chat/completions", body(chatA, "stream"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+keyOne)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	stream := bufio.NewReader(resp.Body)
	// The fake waits for open before it sends the rest.
	if line, err := stream.ReadString('\n'); line != "data: one\n" {
		t.Fatalf("first chunk = %q, %v", line, err)
	}
	r.lm.open()
	if rest, err := io.ReadAll(stream); err != nil || string(rest) != "\ndata: [DONE]\n\n" {
		t.Errorf("rest = %q, %v", rest, err)
	}
}

func TestDisconnectWhileQueued(t *testing.T) {
	r := newRig(t)
	first := r.ask(keyOne, chatA, "hold")
	r.running(1)
	gone := r.ask(keyTwo, chatB, "")
	r.queued(1)
	gone.cancel()
	r.queued(0)
	r.lm.open()
	first.ok()
	r.ask(keyOne, chatA, "").ok()
	if got := r.lm.changes(); got != "load "+chatA {
		t.Errorf("changes = %q, want no load for the request that left", got)
	}
}

func TestDisconnectWhileRunning(t *testing.T) {
	for _, test := range []string{"hang", "stream"} {
		t.Run(test, func(t *testing.T) {
			r := newRig(t)
			gone := r.ask(keyOne, chatA, test)
			r.running(1)
			next := r.ask(keyTwo, chatB, "")
			r.queued(1)
			gone.cancel()
			next.ok()
			r.running(0) // the upstream call was cancelled
			r.idle()
		})
	}
}

// Each request is queued behind a held one, where its priority can be read.
func TestPriorityHeader(t *testing.T) {
	r := newRig(t, func(cfg *config.Config, _ *timings) {
		cfg.Apps[0].Priority, cfg.Apps[0].MaxPriority = "low", "normal"
	})
	held := r.ask(keyOne, chatB, "hold") // chat-b serves one at a time
	r.running(1)

	var calls []call
	for i, tc := range []struct {
		key    string
		header []string // none or the header's value
		want   scheduler.Priority
	}{
		{keyOne, nil, scheduler.PriorityLow},
		{keyOne, []string{""}, scheduler.PriorityLow},
		{keyOne, []string{"Normal"}, scheduler.PriorityNormal},
		{keyOne, []string{"HIGH"}, scheduler.PriorityNormal}, // above maxPriority
		{keyTwo, nil, scheduler.PriorityNormal},
		{keyTwo, []string{"high"}, scheduler.PriorityNormal}, // maxPriority defaults to priority
		{keyTwo, []string{"low"}, scheduler.PriorityLow},
	} {
		var header []string
		if tc.header != nil {
			header = []string{"x-turnstile-priority", tc.header[0]}
		}
		calls = append(calls, r.send(http.MethodPost, path(chatB), tc.key, body(chatB, ""), header...))
		r.queued(i + 1)
		if got := r.service.scheduler.Snapshot().Queued[i].Priority; got != tc.want {
			t.Errorf("case %d: priority = %v, want %v", i, got, tc.want)
		}
	}
	r.lm.open()
	held.ok()
	for _, c := range calls {
		c.ok()
	}
}

func TestUnknownPriorityIsRefused(t *testing.T) {
	r := newRig(t)
	for _, value := range []string{"urgent", "1", "high, low"} {
		resp := r.send(http.MethodPost, path(chatA), keyOne, body(chatA, ""), "X-Turnstile-Priority", value).wait()
		if resp.status != http.StatusBadRequest || resp.code() != "invalid_request" ||
			!strings.Contains(resp.body, "X-Turnstile-Priority") {
			t.Errorf("%q: got %d %q %v", value, resp.status, resp.body, resp.err)
		}
	}
	if probes, started, _ := r.lm.counts(); probes != 0 || started != 0 {
		t.Errorf("refused requests reached the model server: %d probes, %d requests", probes, started)
	}
}

// The app's limit from the config reaches the scheduler.
func TestMaxParallelFromConfig(t *testing.T) {
	r := newRig(t, func(cfg *config.Config, _ *timings) { cfg.Apps[0].MaxParallel = 1 })
	first := r.ask(keyOne, chatA, "hold") // chat-a serves two at a time
	r.running(1)
	second := r.ask(keyOne, chatA, "")
	r.queued(1)
	r.ask(keyTwo, chatA, "").ok()
	r.queued(1)
	r.lm.open()
	first.ok()
	second.ok()
}

func TestModelRequestErrors(t *testing.T) {
	r := newRig(t)
	big := `{"model":"vendor/chat-a","x":"` + strings.Repeat("x", 1<<20) + `"}`
	cases := map[string]struct {
		path, body string
		status     int
		code       string
	}{
		"unknown model":     {"/v1/chat/completions", `{"model":"vendor/other"}`, 404, "model_not_found"},
		"no model":          {"/v1/chat/completions", `{}`, 400, "invalid_request"},
		"empty body":        {"/v1/chat/completions", ``, 400, "invalid_request"},
		"empty model":       {"/v1/chat/completions", `{"model":""}`, 400, "invalid_request"},
		"null model":        {"/v1/chat/completions", `{"model":null}`, 400, "invalid_request"},
		"number as model":   {"/v1/chat/completions", `{"model":1}`, 400, "invalid_request"},
		"other case":        {"/v1/chat/completions", `{"Model":"vendor/chat-a"}`, 400, "invalid_request"},
		"two models":        {"/v1/chat/completions", `{"model":"vendor/chat-a","model":"vendor/chat-b"}`, 400, "invalid_request"},
		"escaped duplicate": {"/v1/chat/completions", `{"model":"vendor/chat-a","mod\u0065l":"vendor/chat-b"}`, 400, "invalid_request"},
		"not JSON":          {"/v1/chat/completions", `model=vendor/chat-a`, 400, "invalid_request"},
		"not an object":     {"/v1/chat/completions", `["vendor/chat-a"]`, 400, "invalid_request"},
		"two values":        {"/v1/chat/completions", `{"model":"vendor/chat-a"}{}`, 400, "invalid_request"},
		"cut off":           {"/v1/chat/completions", `{"model":"vendor/chat-a",`, 400, "invalid_request"},
		"embedding as chat": {"/v1/chat/completions", `{"model":"vendor/embed"}`, 400, "invalid_model_type"},
		"chat as embedding": {"/v1/embeddings", `{"model":"vendor/chat-a"}`, 400, "invalid_model_type"},
		"too large":         {"/v1/chat/completions", big, 413, "request_too_large"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp := r.send(http.MethodPost, tc.path, keyOne, strings.NewReader(tc.body)).wait()
			if resp.status != tc.status || resp.code() != tc.code {
				t.Errorf("got %d %q %v, want %d %s", resp.status, resp.body, resp.err, tc.status, tc.code)
			}
		})
	}
	t.Run("too large without a length", func(t *testing.T) {
		resp := r.send(http.MethodPost, "/v1/chat/completions", keyOne, struct{ io.Reader }{strings.NewReader(big)}).wait()
		if resp.status != 413 || resp.code() != "request_too_large" {
			t.Errorf("got %d %q %v", resp.status, resp.body, resp.err)
		}
	})
	if probes, started, _ := r.lm.counts(); probes != 0 || started != 0 {
		t.Errorf("rejected requests reached the model server: %d probes, %d requests", probes, started)
	}
}

func TestBodyTooSlow(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.body = 100 * time.Millisecond })
	reader, writer := io.Pipe()
	defer func() { _ = writer.Close() }()
	go func() { _, _ = writer.Write([]byte(`{"model":`)) }()
	resp := r.send(http.MethodPost, "/v1/chat/completions", keyOne, reader).wait()
	if resp.status != http.StatusRequestTimeout || resp.code() != "request_timeout" {
		t.Errorf("got %d %q %v, want 408", resp.status, resp.body, resp.err)
	}
}

func TestUpstreamAnswers(t *testing.T) {
	cases := map[string]struct {
		status int
		code   string // of the proxy's own error
		body   string // passed through
	}{
		"unloaded":        {status: 503, code: "model_lost"},
		"unloaded-object": {status: 503, code: "model_lost"},
		"load-failed":     {status: 503, code: "model_lost"},
		"bad-request":     {status: 400, body: `{"error":"context length exceeded"}`},
		// An answer that is not understood is passed on; half of one is not.
		"odd-bad-request":     {status: 400, body: `{"error":7}`},
		"cut-off-bad-request": {status: 502, code: "upstream_error"},
		"not-found":           {status: 404, body: `{"error":"nothing here"}`},
		"server-error":        {status: 500, body: `{"error":"boom"}`},
		"close":               {status: 502, code: "upstream_error"},
		"redirect":            {status: 502, code: "upstream_error"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			resp := r.ask(keyOne, chatA, name).wait()
			if resp.status != tc.status || (tc.code != "" && resp.code() != tc.code) || (tc.body != "" && resp.body != tc.body) {
				t.Errorf("got %d %q %v", resp.status, resp.body, resp.err)
			}
			if (resp.header.Get("Retry-After") != "") != (tc.status == 503) {
				t.Errorf("Retry-After = %q", resp.header.Get("Retry-After"))
			}
			if strings.Contains(resp.body, r.lm.addr) {
				t.Errorf("response names the upstream: %s", resp.body)
			}
			r.idle()
			r.ask(keyOne, chatA, "").ok()
		})
	}
}

// While another request holds a lease nothing else would make the scheduler
// look again, so this shows what the outcome of a lease was.
func TestOutcome(t *testing.T) {
	cases := map[string]bool{ // whether the loaded models are read again
		"unloaded":     true,
		"server-error": true,
		"close":        true,
		"drop":         true,
		"bad-request":  false,
		"not-found":    false,
		"":             false,
	}
	for name, lost := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			held := r.ask(keyOne, chatA, "hold")
			r.running(1)
			r.ask(keyOne, chatA, name).wait()
			r.running(1)
			r.until("one lease", func() bool { return len(r.service.scheduler.Snapshot().Running) == 1 })
			before, _, _ := r.lm.counts()

			// An embedding request is served at once, unless the loaded models
			// have to be read first.
			r.lm.set(func() { r.lm.loaded[embed] = true })
			third := r.ask(keyTwo, chatA, "expect-unloaded")
			if name == "unloaded" {
				// It has to be loaded again, which waits for the held request.
				r.queued(1)
				r.lm.open()
				third.ok()
				if got := r.lm.changes(); got != "load "+chatA+", load "+chatA {
					t.Errorf("changes = %q", got)
				}
			} else {
				third.wait()
				r.lm.open()
			}
			held.ok()
			if after, _, _ := r.lm.counts(); (after > before) != lost {
				t.Errorf("probes went from %d to %d, want a new one: %v", before, after, lost)
			}
		})
	}
}

func TestBrokenResponseLooksBroken(t *testing.T) {
	r := newRig(t)
	resp := r.ask(keyOne, chatA, "drop").wait()
	if resp.err == nil {
		t.Errorf("client saw a complete response: %d %q", resp.status, resp.body)
	}
	r.idle()
	r.until("the log line", func() bool { return len(r.logs.records("request")) == 1 })
	if rec := r.logs.records("request")[0]; rec["aborted"] != true || rec["run"] == nil {
		t.Errorf("request record = %v", rec)
	}
	if got := r.logs.records("panic recovered"); len(got) != 0 {
		t.Errorf("logged as a crash: %v", got)
	}
}

func TestMaxRequestTime(t *testing.T) {
	limit := func(_ *config.Config, d *timings) { d.maxRequest = 300 * time.Millisecond }

	t.Run("no response yet", func(t *testing.T) {
		r := newRig(t, limit)
		first := r.ask(keyOne, chatA, "hang")
		r.running(1)
		// Queued for longer than the limit, which counts from the grant.
		second := r.ask(keyTwo, chatB, "")
		if resp := first.wait(); resp.status != 504 || resp.code() != "max_request_time" {
			t.Errorf("got %d %q %v, want 504", resp.status, resp.body, resp.err)
		}
		second.ok()
	})
	t.Run("while streaming", func(t *testing.T) {
		r := newRig(t, limit)
		if resp := r.ask(keyOne, chatA, "stream").wait(); resp.err == nil {
			t.Errorf("client saw a complete response: %d %q", resp.status, resp.body)
		}
		r.idle()
		r.running(0)
	})
}

// Waiting and running are not bounded by the server's read and write timeouts.
func TestLongerThanTheServerTimeouts(t *testing.T) {
	// Shorter than the waits, so that a read deadline left behind would show.
	r := newRig(t, func(_ *config.Config, d *timings) { d.body = 300 * time.Millisecond })
	long := func() { time.Sleep(600 * time.Millisecond) } // three times either timeout

	running := r.ask(keyOne, chatA, "hold")
	r.running(1)
	queued := r.ask(keyTwo, chatB, "stream")
	r.queued(1)
	long()
	r.lm.open()
	running.ok()
	r.running(1)
	long()
	r.lm.open()
	if resp := queued.wait(); resp.err != nil || resp.body != "data: one\n\ndata: [DONE]\n\n" {
		t.Errorf("got %d %q %v", resp.status, resp.body, resp.err)
	}

	// An error after a long wait still gets through.
	first := r.ask(keyOne, chatA, "hold")
	r.running(1)
	r.lm.set(func() { r.lm.failLoad = true })
	failing := r.ask(keyTwo, chatB, "")
	r.queued(1)
	long()
	r.lm.open()
	first.ok()
	if resp := failing.wait(); resp.status != 503 || resp.code() != "model_load_failed" || resp.header.Get("Retry-After") == "" {
		t.Errorf("got %d %q %v, want a failed load", resp.status, resp.body, resp.err)
	}
}

// The body has its own deadline in place of the server's read timeout.
func TestSlowBody(t *testing.T) {
	r := newRig(t)
	reader, writer := io.Pipe()
	go func() {
		_, _ = writer.Write([]byte(`{"model":`))
		time.Sleep(600 * time.Millisecond) // three times the read timeout
		_, _ = writer.Write([]byte(`"vendor/chat-a"}`))
		_ = writer.Close()
	}()
	r.send(http.MethodPost, "/v1/chat/completions", keyOne, reader).ok()
}

func TestModelServerOffAndOnAgain(t *testing.T) {
	r := newRig(t)
	r.ask(keyOne, chatA, "").ok()
	r.idle()
	r.lm.stop()
	for _, model := range []string{chatA, chatB, embed} {
		if resp := r.ask(keyOne, model, "").wait(); resp.status != 503 || resp.code() != "backend_unavailable" || resp.header.Get("Retry-After") == "" {
			t.Errorf("%s: got %d %q %v, want 503", model, resp.status, resp.body, resp.err)
		}
	}
	resp := r.send(http.MethodGet, "/v1/models", keyOne, nil).wait()
	if resp.status != 503 || resp.code() != "backend_unavailable" || strings.Contains(resp.body, r.lm.addr) {
		t.Errorf("models: got %d %q %v", resp.status, resp.body, resp.err)
	}
	if resp := r.send(http.MethodGet, "/health", "", nil).wait(); resp.status != 200 {
		t.Errorf("health: got %d %v", resp.status, resp.err)
	}
	r.lm.restart()
	r.ask(keyOne, chatA, "").ok()
}

// The machine dies under a request that the scheduler thinks can be served.
func TestModelServerOffWhileBusy(t *testing.T) {
	r := newRig(t)
	held := r.ask(keyOne, chatA, "hang")
	r.running(1)
	r.lm.stop()
	if resp := held.wait(); resp.status != 502 || resp.code() != "upstream_error" {
		t.Errorf("got %d %q %v, want 502", resp.status, resp.body, resp.err)
	}
	r.idle()
	r.lm.restart()
	r.ask(keyOne, chatA, "").ok()
}

func TestAuthentication(t *testing.T) {
	r := newRig(t)
	for name, header := range map[string]string{
		"none":         "",
		"wrong":        "Bearer nope",
		"empty":        "Bearer ",
		"no scheme":    keyOne,
		"basic":        "Basic " + keyOne,
		"prefix":       "Bearer " + keyOne[:len(keyOne)-1],
		"upstream key": "Bearer " + upstreamKey,
		"longer":       "Bearer " + keyOne + "x",
		"huge":         "Bearer " + keyOne + strings.Repeat("x", config.MaxKeyLen),
	} {
		for _, target := range []string{"POST /v1/chat/completions", "POST /v1/embeddings", "GET /v1/models"} {
			method, p, _ := strings.Cut(target, " ")
			resp := r.send(method, p, "", body(chatA, ""), "Authorization", header).wait()
			if resp.status != 401 || resp.code() != "invalid_api_key" {
				t.Errorf("%s %s: got %d %q %v, want 401", name, target, resp.status, resp.body, resp.err)
			}
		}
	}
	if probes, started, _ := r.lm.counts(); probes != 0 || started != 0 {
		t.Errorf("unauthenticated requests reached the model server: %d probes, %d requests", probes, started)
	}
}

// A key of the longest length fills its buffer, so only the length tells it
// from the same key with more behind it.
func TestLongestKey(t *testing.T) {
	long := strings.Repeat("k", config.MaxKeyLen)
	r := newRig(t, func(c *config.Config, _ *timings) { c.Apps[0].APIKey = long })
	if resp := r.send(http.MethodGet, "/v1/models", long, nil).wait(); resp.status != 200 {
		t.Errorf("got %d %v, want 200", resp.status, resp.err)
	}
	if resp := r.send(http.MethodGet, "/v1/models", long+"k", nil).wait(); resp.status != 401 {
		t.Errorf("one byte more: got %d %v, want 401", resp.status, resp.err)
	}
}

func TestNotFound(t *testing.T) {
	r := newRig(t)
	for _, target := range []string{
		"GET /api/v1/models", "POST /api/v1/models/load", "POST /api/v1/models/unload", "GET /api/v0/models",
		"POST /v1/completions", "POST /v1/responses", "GET /v1/models/x", "GET /v1", "GET /v1/", "GET /",
		"GET /v1/chat/completions", "POST /v1/models", "DELETE /v1/models",
	} {
		method, p, _ := strings.Cut(target, " ")
		resp := r.send(method, p, keyOne, body(chatA, "")).wait()
		if resp.status != 404 || resp.code() != "not_found" {
			t.Errorf("%s: got %d %q %v, want 404", target, resp.status, resp.body, resp.err)
		}
	}
	if probes, started, _ := r.lm.counts(); probes != 0 || started != 0 {
		t.Errorf("reached the model server: %d probes, %d requests", probes, started)
	}
}

func TestListModels(t *testing.T) {
	r := newRig(t)
	// It does not queue behind a running request and a model waiting its turn.
	held := r.ask(keyOne, chatA, "hold")
	r.running(1)
	waiting := r.ask(keyTwo, chatB, "")
	r.queued(1)
	resp := r.send(http.MethodGet, "/v1/models", keyOne, nil).wait()
	var list struct {
		Object string
		Data   []struct{ ID, Object string }
	}
	if err := json.Unmarshal([]byte(resp.body), &list); err != nil || resp.status != 200 || list.Object != "list" {
		t.Fatalf("got %d %q %v", resp.status, resp.body, err)
	}
	var ids []string
	for _, m := range list.Data {
		ids = append(ids, m.ID)
		if m.Object != "model" {
			t.Errorf("object = %q", m.Object)
		}
	}
	if got := strings.Join(ids, " "); got != chatA+" "+chatB+" "+embed {
		t.Errorf("models = %q, want the configured ones only", got)
	}

	r.lm.set(func() { r.lm.hangList = true })
	start := time.Now()
	resp = r.send(http.MethodGet, "/v1/models", keyOne, nil).wait()
	if resp.status != 503 || time.Since(start) > 3*time.Second {
		t.Errorf("hanging model server: got %d after %s, want a quick 503", resp.status, time.Since(start))
	}
	// An app that stops waiting is not an error of the model server.
	gone := r.send(http.MethodGet, "/v1/models", keyOne, nil)
	probes, _, _ := r.lm.counts()
	r.until("the list call", func() bool { n, _, _ := r.lm.counts(); return n > probes })
	gone.cancel()
	r.until("its log line", func() bool {
		return slices.ContainsFunc(r.logs.records("request"), func(rec map[string]any) bool { return rec["aborted"] == true })
	})
	r.lm.set(func() { r.lm.hangList = false })
	r.lm.open()
	held.ok()
	waiting.ok()
}

func TestShutdown(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.shutdown = 5 * time.Second })
	running := r.ask(keyOne, chatA, "hold")
	r.running(1)
	queued := r.ask(keyTwo, chatB, "")
	r.queued(1)

	r.stop()
	// Well before the running request ends.
	if resp := queued.wait(); resp.status != 503 || resp.code() != "shutting_down" || resp.header.Get("Retry-After") == "" {
		t.Errorf("queued: got %d %q %v, want 503", resp.status, resp.body, resp.err)
	}
	if _, err := net.DialTimeout("tcp", strings.TrimPrefix(r.url, "http://"), time.Second); err == nil {
		t.Error("still accepting connections")
	}
	select {
	case err := <-r.stopped:
		t.Fatalf("stopped while a request was running: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	r.lm.open()
	running.ok()
	err := <-r.stopped
	r.stopped <- err // for the cleanup
}

func TestShutdownCutsOffAfterTheTimeout(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.shutdown = 200 * time.Millisecond })
	running := r.ask(keyOne, chatA, "hang")
	r.running(1)
	r.stop()
	if resp := running.wait(); resp.err == nil {
		t.Errorf("got %d %q, want the connection cut", resp.status, resp.body)
	}
	err := <-r.stopped
	r.stopped <- err
	if err != nil {
		t.Errorf("serve = %v, want nil", err)
	}
	r.running(0)
	if got := r.logs.records("request"); len(got) != 1 || got[0]["run"] == nil {
		t.Errorf("request records = %v", got)
	}
}

// Many requests of all kinds at once. The fake checks that the rules hold.
func TestMixedLoad(t *testing.T) {
	r := newRig(t)
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			for range 15 {
				key := []string{keyOne, keyTwo}[rand.IntN(2)]
				model := []string{chatA, chatA, chatB, embed}[rand.IntN(4)]
				test := []string{"", "", "", "", "server-error", "drop", "close", "bad-request", "leave"}[rand.IntN(9)]
				c := r.ask(key, model, test)
				if test == "leave" {
					time.Sleep(time.Duration(rand.IntN(30)) * time.Millisecond)
					c.cancel()
				}
				resp := c.wait()
				if test == "" && (resp.err != nil || resp.status != 200) {
					t.Errorf("%s: got %d %q %v", model, resp.status, resp.body, resp.err)
				}
				if errors.Is(resp.err, context.DeadlineExceeded) {
					t.Errorf("%s %q: %v", model, test, resp.err)
				}
			}
		})
	}
	wg.Wait()
	r.idle()
}

// An explicit load evicts nothing in LM Studio: the fake fails the test if a
// chat model is loaded next to another large one, configured or not.
func TestChatSwitchUnloadsAModelThatIsNotConfigured(t *testing.T) {
	r := newRig(t)
	r.lm.set(func() { r.lm.loaded["vendor/other"] = true })
	r.ask(keyOne, chatA, "").ok()
	if got, want := r.lm.changes(), "unload vendor/other, load "+chatA; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	logged := r.logs.records("unloading a model that is not configured, so that only one large model is loaded")
	if len(logged) != 1 || logged[0]["model"] != "vendor/other" || logged[0]["level"] != "INFO" {
		t.Errorf("log lines = %v, want one at info about the unconfigured model", logged)
	}
	// An embedding model is not a swap.
	r.ask(keyOne, embed, "").ok()
	if got, want := r.lm.changes(), "unload vendor/other, load "+chatA+", load "+embed; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
}

// The list answers 500 while a model loads, and shortly after.
func TestListSurvivesALoad(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.list = 5 * time.Second })
	r.lm.set(func() { r.lm.slowLoad, r.lm.listDown = time.Second, 50*time.Millisecond })
	loading := r.ask(keyOne, chatA, "")
	r.until("the load", func() bool { return strings.Contains(r.lm.changes(), "load") })
	resp := r.send(http.MethodGet, "/v1/models", keyOne, nil).wait()
	if resp.status != 200 || !strings.Contains(resp.body, chatA) {
		t.Errorf("list during a load: got %d %q", resp.status, resp.body)
	}
	loading.ok()
	r.lm.mu.Lock()
	fails := r.lm.listFails
	r.lm.mu.Unlock()
	if fails == 0 {
		t.Error("the fake never answered 500, so nothing was retried")
	}
}

func TestIdleModelIsUnloaded(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.scheduler.IdleUnload = 300 * time.Millisecond })
	r.ask(keyOne, chatA, "").ok()
	r.until("the idle unload", func() bool { return strings.Contains(r.lm.changes(), "unload "+chatA) })
	// The next request loads it again.
	r.ask(keyOne, chatA, "").ok()
	if got, want := r.lm.changes(), "load "+chatA+", unload "+chatA+", load "+chatA; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
}

// After a restart nothing is known about what is loaded, and no request comes.
func TestIdleUnloadOfAModelLeftOverFromBefore(t *testing.T) {
	r := newRig(t, func(_ *config.Config, d *timings) { d.scheduler.IdleUnload = 300 * time.Millisecond })
	r.lm.set(func() { r.lm.loaded[chatA] = true; r.lm.loaded["vendor/other"] = true })
	r.until("the idle unload", func() bool { return r.lm.changes() == "unload "+chatA })
	r.lm.mu.Lock()
	defer r.lm.mu.Unlock()
	if !r.lm.loaded["vendor/other"] {
		t.Error("a model that is not configured was unloaded for being idle")
	}
}

func TestIdleUnloadReachesTheScheduler(t *testing.T) {
	cfg := config.Config{Scheduler: config.SchedulerConfig{IdleUnloadSecs: 7}}
	if got := timingsFrom(cfg).scheduler.IdleUnload; got != 7*time.Second {
		t.Errorf("IdleUnload = %v, want 7s", got)
	}
}

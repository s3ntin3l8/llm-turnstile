package main

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

const statusPassword = "placeholder-status" // pragma: allowlist secret

var statusPaths = []string{"/status", "/status.json", "/status.css"}

func withStatus(c *config.Config, _ *timings) {
	c.Status = config.StatusConfig{Enabled: true, Password: statusPassword}
}

func basic(user, password string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
}

// status fetches a status path with the right password.
func (r *rig) status(p string) response {
	r.t.Helper()
	resp := r.send(http.MethodGet, p, "", nil, "Authorization", basic("operator", statusPassword)).wait()
	if resp.err != nil || resp.status != http.StatusOK {
		r.t.Fatalf("GET %s: got %d %q %v, want 200", p, resp.status, resp.body, resp.err)
	}
	return resp
}

type statusReport struct {
	State            string
	Target           string
	OperationSeconds *int64
	Models           []struct {
		Name, Type        string
		Loaded            bool
		Running, Parallel int
		Waiting           int
	}
	Running, Waiting []struct {
		App, Model, Priority string
		Seconds              int64
	}
	WaitingTotal     int
	WaitingTruncated bool
	WaitingCounts    []struct {
		App, Model string
		Count      int
	}
	BufferedBytes      int64
	BufferedLimitBytes int64
}

func (r *rig) report() statusReport {
	r.t.Helper()
	var out statusReport
	if err := json.Unmarshal([]byte(r.status("/status.json").body), &out); err != nil {
		r.t.Fatal(err)
	}
	return out
}

func TestStatusIsOffByDefault(t *testing.T) {
	r := newRig(t)
	for _, p := range statusPaths {
		for _, auth := range []string{"", basic("x", statusPassword)} {
			resp := r.send(http.MethodGet, p, "", nil, "Authorization", auth).wait()
			if resp.status != http.StatusNotFound || resp.code() != "not_found" {
				t.Errorf("GET %s: got %d %q %v, want 404", p, resp.status, resp.body, resp.err)
			}
		}
	}
}

func TestStatusAuthentication(t *testing.T) {
	r := newRig(t, withStatus)
	for name, header := range map[string]string{
		"none":         "",
		"wrong":        basic("operator", "nope"),
		"empty":        basic("operator", ""),
		"prefix":       basic("operator", statusPassword[:len(statusPassword)-1]),
		"longer":       basic("operator", statusPassword+"x"),
		"zero byte":    basic("operator", statusPassword+"\x00"),
		"as user name": basic(statusPassword, ""),
		"app key":      basic("one", keyOne),
		"bearer key":   "Bearer " + keyOne,
		"bearer":       "Bearer " + statusPassword,
	} {
		for _, p := range statusPaths {
			resp := r.send(http.MethodGet, p, "", nil, "Authorization", header).wait()
			if resp.status != http.StatusUnauthorized {
				t.Errorf("%s %s: got %d %q %v, want 401", name, p, resp.status, resp.body, resp.err)
				continue
			}
			if got := resp.header.Get("WWW-Authenticate"); !strings.HasPrefix(got, "Basic ") {
				t.Errorf("%s %s: WWW-Authenticate = %q", name, p, got)
			}
			if got := resp.header.Get("Cache-Control"); got != "no-store" {
				t.Errorf("%s %s: Cache-Control = %q", name, p, got)
			}
		}
	}
	// Any user name does.
	resp := r.send(http.MethodGet, "/status", "", nil, "Authorization", basic("", statusPassword)).wait()
	if resp.status != http.StatusOK {
		t.Errorf("without a user name: got %d, want 200", resp.status)
	}
	// The password is not an app key.
	if resp := r.send(http.MethodGet, "/v1/models", statusPassword, nil).wait(); resp.status != http.StatusUnauthorized {
		t.Errorf("the status password opened the API: %d", resp.status)
	}
}

func TestStatusHeaders(t *testing.T) {
	r := newRig(t, withStatus)
	for p, contentType := range map[string]string{
		"/status":      "text/html; charset=utf-8",
		"/status.json": "application/json",
		"/status.css":  "text/css; charset=utf-8",
	} {
		h := r.status(p).header
		if got := h.Get("Content-Type"); got != contentType {
			t.Errorf("%s: Content-Type = %q, want %q", p, got, contentType)
		}
		if got := h.Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s: Cache-Control = %q", p, got)
		}
		if h.Get("Content-Security-Policy") == "" {
			t.Errorf("%s: no Content-Security-Policy", p)
		}
	}
}

func TestStatusShowsRunningWaitingAndDraining(t *testing.T) {
	r := newRig(t, withStatus, func(c *config.Config, tm *timings) {
		c.Apps[1].Priority = "high"
		tm.scheduler.FairnessWait = time.Minute
	})
	first := r.ask(keyOne, chatA, "hold")
	r.running(1)
	second := r.ask(keyTwo, chatB, "")
	r.until("draining", func() bool { return r.service.scheduler.Snapshot().State == scheduler.StateDraining })

	got := r.report()
	if got.State != "draining" || got.Target != chatB || got.OperationSeconds != nil {
		t.Errorf("state = %q, target = %q, seconds = %v", got.State, got.Target, got.OperationSeconds)
	}
	if len(got.Running) != 1 || got.Running[0].App != "one" || got.Running[0].Model != chatA || got.Running[0].Priority != "normal" {
		t.Errorf("running = %+v", got.Running)
	}
	if len(got.Waiting) != 1 || got.Waiting[0].App != "two" || got.Waiting[0].Model != chatB || got.Waiting[0].Priority != "high" {
		t.Errorf("waiting = %+v", got.Waiting)
	}
	if got.WaitingTotal != 1 || got.WaitingTruncated || len(got.WaitingCounts) != 1 || got.WaitingCounts[0].Count != 1 {
		t.Errorf("counts: total %d, truncated %v, %+v", got.WaitingTotal, got.WaitingTruncated, got.WaitingCounts)
	}
	if len(got.Models) != 3 {
		t.Fatalf("models = %+v", got.Models)
	}
	a, b := got.Models[0], got.Models[1]
	if a.Name != chatA || a.Type != "chat" || !a.Loaded || a.Running != 1 || a.Parallel != 2 || a.Waiting != 0 {
		t.Errorf("chat-a = %+v", a)
	}
	if b.Name != chatB || b.Loaded || b.Running != 0 || b.Parallel != 1 || b.Waiting != 1 {
		t.Errorf("chat-b = %+v", b)
	}
	if got.BufferedBytes <= 0 || got.BufferedLimitBytes != 64<<20 {
		t.Errorf("buffered = %d of %d", got.BufferedBytes, got.BufferedLimitBytes)
	}
	page := r.status("/status").body
	for _, want := range []string{"Draining:", chatB, "loaded</strong>", "not loaded", "Running (1)", "Waiting (1)"} {
		if !strings.Contains(page, want) {
			t.Errorf("the page lacks %q:\n%s", want, page)
		}
	}

	r.lm.open()
	first.ok()
	second.ok()
}

// What the page shows is metadata: nothing of a request, no key and nothing
// about the model server.
func TestStatusShowsNoSecrets(t *testing.T) {
	r := newRig(t, withStatus)
	const marker = "unique-prompt-marker"
	prompt := func(model string) string {
		return `{"model":"` + model + `","test":"hold","messages":[{"role":"user","content":"` + marker + `"}]}`
	}
	running := r.send(http.MethodPost, path(chatA), keyOne, strings.NewReader(prompt(chatA)))
	r.running(1)
	waiting := r.send(http.MethodPost, path(chatB), keyTwo, strings.NewReader(prompt(chatB)))
	r.queued(1)

	for _, p := range statusPaths {
		out := r.status(p).body
		for _, secret := range []string{marker, keyOne, keyTwo, upstreamKey, statusPassword, r.lm.addr} { // pragma: allowlist secret
			if strings.Contains(out, secret) {
				t.Errorf("%s shows %q:\n%s", p, secret, out)
			}
		}
	}

	r.lm.open()
	running.ok()
	r.running(1)
	r.lm.open()
	waiting.ok()
}

// A failed load's cause names the model server, so the page has no errors.
func TestStatusShowsNoBackendError(t *testing.T) {
	r := newRig(t, withStatus)
	r.lm.set(func() { r.lm.failLoad = true })
	r.ask(keyOne, chatA, "").wait()
	for _, p := range statusPaths {
		if out := r.status(p).body; strings.Contains(out, "out of memory") || strings.Contains(out, r.lm.addr) {
			t.Errorf("%s shows the backend's error:\n%s", p, out)
		}
	}
}

func TestStatusEscapesNames(t *testing.T) {
	const app = `<script>alert("app")</script>`
	const name = `vendor/<img src=x onerror=alert(1)>&"`
	r := newRig(t, withStatus, func(c *config.Config, _ *timings) {
		c.Apps[0].Name = app
		c.Models = append(c.Models, config.Model{Name: name, Type: config.TypeChat, Parallel: 1})
	})
	held := r.ask(keyTwo, chatA, "hold")
	r.running(1)
	// The fake does not know the odd model, so this one is only left waiting.
	odd := r.ask(keyOne, name, "")
	r.queued(1)

	page := r.status("/status").body
	for _, raw := range []string{"<script", "<img", `alert("app")`} {
		if strings.Contains(page, raw) {
			t.Errorf("the page holds %q unescaped:\n%s", raw, page)
		}
	}
	for _, escaped := range []string{"&lt;script&gt;", "vendor/&lt;img"} {
		if !strings.Contains(page, escaped) {
			t.Errorf("the page lacks %q:\n%s", escaped, page)
		}
	}
	if raw := r.status("/status.json").body; strings.Contains(raw, "<") {
		t.Errorf("the JSON holds a raw <: %s", raw)
	}
	if got := r.report(); got.Waiting[0].App != app || got.Waiting[0].Model != name {
		t.Errorf("waiting = %+v", got.Waiting)
	}

	odd.cancel()
	r.queued(0)
	r.lm.open()
	held.ok()
}

// The page runs under default-src 'self', which blocks anything inline.
func TestStatusHasNothingInline(t *testing.T) {
	r := newRig(t, withStatus)
	held := r.ask(keyOne, chatA, "hold")
	r.running(1)
	page := strings.ToLower(r.status("/status").body)
	for _, inline := range []string{"<style", "style=", "<script", " onclick", " onload", "javascript:"} {
		if strings.Contains(page, inline) {
			t.Errorf("the page holds %q:\n%s", inline, page)
		}
	}
	for _, want := range []string{`<meta http-equiv="refresh" content="5">`, `<link rel="stylesheet" href="/status.css">`} {
		if !strings.Contains(page, want) {
			t.Errorf("the page lacks %q", want)
		}
	}
	r.lm.open()
	held.ok()
}

func TestStatusCutsOffTheWaitingList(t *testing.T) {
	const waiting = 53
	r := newRig(t, withStatus, func(_ *config.Config, tm *timings) { tm.scheduler.FairnessWait = time.Minute })
	held := r.ask(keyOne, chatA, "hold")
	r.running(1)

	var calls []call
	for i := range waiting {
		key := keyOne
		if i%3 == 0 {
			key = keyTwo
		}
		calls = append(calls, r.ask(key, chatB, ""))
		r.queued(i + 1) // so that the order is known
	}

	got := r.report()
	if got.WaitingTotal != waiting || !got.WaitingTruncated || len(got.Waiting) != 50 {
		t.Errorf("total %d, truncated %v, %d rows", got.WaitingTotal, got.WaitingTruncated, len(got.Waiting))
	}
	if got.Waiting[0].App != "two" || got.Waiting[1].App != "one" {
		t.Errorf("not longest waiting first: %+v", got.Waiting[:2])
	}
	if len(got.WaitingCounts) != 2 || got.WaitingCounts[0].App != "one" || got.WaitingCounts[0].Count != 35 ||
		got.WaitingCounts[1].App != "two" || got.WaitingCounts[1].Count != 18 {
		t.Errorf("counts = %+v", got.WaitingCounts)
	}
	page := r.status("/status").body
	if !strings.Contains(page, "Only the 50 longest waiting") || !strings.Contains(page, "Waiting (53)") {
		t.Errorf("the page does not say it is cut:\n%s", page)
	}

	for _, c := range calls {
		c.cancel()
	}
	r.queued(0)
	r.lm.open()
	held.ok()
}

func TestStatusDuringALoad(t *testing.T) {
	r := newRig(t, withStatus)
	r.lm.set(func() { r.lm.loadDelay = 2 * time.Second })
	c := r.ask(keyOne, chatA, "")
	r.until("loading", func() bool { return r.service.scheduler.Snapshot().State == scheduler.StateLoading })
	if got := r.report(); got.State != "loading" || got.Target != chatA || got.OperationSeconds == nil {
		t.Errorf("state = %q, target = %q, seconds = %v", got.State, got.Target, got.OperationSeconds)
	}
	if page := r.status("/status").body; !strings.Contains(page, "Swapping:") || !strings.Contains(page, "(for ") {
		t.Errorf("the page does not show the load:\n%s", page)
	}
	c.ok()
}

// Looking at the page must not make the scheduler ask or tell the model server
// anything, idle or busy.
func TestStatusMakesNoBackendCall(t *testing.T) {
	r := newRig(t, withStatus, func(_ *config.Config, tm *timings) { tm.scheduler.FairnessWait = time.Minute })
	look := func() {
		t.Helper()
		probes, _, _ := r.lm.counts()
		changes := r.lm.changes()
		for range 5 {
			for _, p := range statusPaths {
				r.status(p)
			}
		}
		if now, _, _ := r.lm.counts(); now != probes || r.lm.changes() != changes {
			t.Errorf("the status page reached the model server: %d probes, then %d; %q, then %q",
				probes, now, changes, r.lm.changes())
		}
	}
	look() // before anything was probed
	r.ask(keyOne, chatA, "").ok()
	r.idle()
	look()
	held := r.ask(keyOne, chatA, "hold")
	r.running(1)
	other := r.ask(keyTwo, chatB, "")
	r.queued(1)
	look()
	r.lm.open()
	held.ok()
	other.ok()
}

// The page reloads every 5 seconds, which should not fill the log.
func TestStatusIsLoggedAtDebug(t *testing.T) {
	r := newRig(t, withStatus)
	r.status("/status")
	r.send(http.MethodGet, "/status", "", nil).wait()
	r.until("both log lines", func() bool { return len(r.logs.records("request")) == 2 })
	levels := map[float64]any{}
	for _, rec := range r.logs.records("request") {
		levels[rec["status"].(float64)] = rec["level"]
	}
	if levels[200] != "DEBUG" || levels[401] != "INFO" {
		t.Errorf("levels = %v", levels)
	}
	if logs := r.logs.String(); strings.Contains(logs, statusPassword) {
		t.Errorf("the log holds the password: %s", logs)
	}
}

func TestStatusNeedsAPassword(t *testing.T) {
	_, err := newService(config.Config{
		Upstream: config.UpstreamConfig{URL: "http://lmstudio.example"},
		Models:   []config.Model{{Name: chatA, Type: config.TypeChat, Parallel: 1}},
		Status:   config.StatusConfig{Enabled: true},
	}, timings{})
	if err == nil {
		t.Fatal("newService accepted a status page without a password")
	}
}

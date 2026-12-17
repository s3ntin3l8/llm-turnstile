package main

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	chatA = "vendor/chat-a" // 2 at once
	chatB = "vendor/chat-b" // 1 at once
	embed = "vendor/embed"  // 2 at once

	upstreamKey = "placeholder-upstream" // pragma: allowlist secret
)

var parallel = map[string]int{chatA: 2, chatB: 1, embed: 2}

// fakeLM stands in for LM Studio. What the real one gets wrong when it is used
// badly fails the test here: a request for a model that is not loaded, and a
// load or unload while requests run.
//
// The "test" field of a request body picks how it is answered.
type fakeLM struct {
	t    *testing.T
	addr string
	srv  *httptest.Server

	// gate is what "hold" and "stream" requests wait for.
	gate chan struct{}

	mu       sync.Mutex
	loaded   map[string]bool
	inFlight map[*http.Request]running
	changing bool     // a load or unload is under way
	history  []string // loads and unloads
	probes   int
	started  int // model requests
	last     *http.Request
	lastBody []byte
	failLoad bool
	slowLoad time.Duration
	hangList bool
	// Like the real server, the list answers 500 while a model loads, and for
	// listDown after that if a test asks for it: every retry costs a pause.
	listDown  time.Duration
	listUntil time.Time
	listFails int // how many lists were answered with 500
}

// running is a model request being answered.
type running struct {
	model    string
	mayLeave bool // the test cancels it
}

func newFakeLM(t *testing.T) *fakeLM {
	f := &fakeLM{
		t:        t,
		gate:     make(chan struct{}),
		loaded:   map[string]bool{},
		inFlight: map[*http.Request]running{},
	}
	f.start("127.0.0.1:0")
	t.Cleanup(f.stop)
	return f
}

func (f *fakeLM) start(addr string) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		f.t.Fatal(err)
	}
	f.addr = l.Addr().String()
	f.srv = &httptest.Server{Listener: l, Config: &http.Server{Handler: f}}
	f.srv.Start()
}

// stop switches the machine off: connections are refused, and it forgets what
// it had loaded.
func (f *fakeLM) stop() {
	f.srv.CloseClientConnections()
	f.srv.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.loaded)
}

func (f *fakeLM) restart() { f.start(f.addr) }

// open lets all waiting "hold" and "stream" requests go on.
func (f *fakeLM) open() {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.gate)
	f.gate = make(chan struct{})
}

func (f *fakeLM) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeLM) changes() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.history, ", ")
}

func (f *fakeLM) counts() (probes, started, running int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.probes, f.started, len(f.inFlight)
}

func (f *fakeLM) lastRequest() (*http.Request, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last, string(f.lastBody)
}

func (f *fakeLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+upstreamKey {
		f.t.Errorf("%s: Authorization = %q", r.URL.Path, r.Header.Get("Authorization"))
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	switch r.Method + " " + r.URL.Path {
	case "GET /api/v1/models":
		f.list(w, r)
	case "POST /api/v1/models/load":
		f.load(w, body)
	case "POST /api/v1/models/unload":
		f.unload(w, body)
	case "POST /v1/chat/completions", "POST /v1/embeddings":
		f.generate(w, r, body)
	default:
		f.t.Errorf("unexpected upstream request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (f *fakeLM) list(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.probes++
	hang := f.hangList
	if f.changing || time.Now().Before(f.listUntil) {
		f.listFails++
		f.mu.Unlock()
		http.Error(w, `{"error":"loading"}`, http.StatusInternalServerError)
		return
	}
	type instance struct {
		ID string `json:"id"`
	}
	type model struct {
		Key       string     `json:"key"`
		Type      string     `json:"type"`
		Instances []instance `json:"loaded_instances"`
	}
	var models []model
	// The last one is offered by the server but not configured in the proxy.
	for _, key := range []string{chatA, chatB, embed, "vendor/other"} {
		m := model{Key: key, Type: "llm", Instances: []instance{}}
		if key == embed {
			m.Type = "embedding"
		}
		if f.loaded[key] {
			m.Instances = append(m.Instances, instance{ID: key})
		}
		models = append(models, m)
	}
	f.mu.Unlock()
	if hang {
		<-r.Context().Done()
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"models": models})
}

// idle fails the test if a request is running. One that was abandoned may take
// a moment to notice, so it is given that.
func (f *fakeLM) idle(what string) {
	f.mu.Lock()
	current := maps.Clone(f.inFlight)
	f.mu.Unlock()
	for r, request := range current {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
			f.t.Errorf("%s while a request runs on %s", what, request.model)
		}
	}
}

func (f *fakeLM) begin(what string) {
	f.idle(what)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changing {
		f.t.Errorf("%s overlaps another load or unload", what)
	}
	f.changing = true
	f.history = append(f.history, what)
}

func (f *fakeLM) load(w http.ResponseWriter, body []byte) {
	var req struct{ Model string }
	_ = json.Unmarshal(body, &req)
	f.begin("load " + req.Model)
	f.mu.Lock()
	delay := max(f.slowLoad, 20*time.Millisecond)
	f.mu.Unlock()
	time.Sleep(delay)
	f.idle("end of loading " + req.Model)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.changing = false
	f.listUntil = time.Now().Add(f.listDown)
	if f.failLoad {
		http.Error(w, `{"error":"out of memory"}`, http.StatusInternalServerError)
		return
	}
	if f.loaded[req.Model] {
		f.t.Errorf("second instance of %s", req.Model)
	}
	for other := range f.loaded {
		if other != embed && req.Model != embed {
			f.t.Errorf("loading %s while %s is loaded", req.Model, other)
		}
	}
	f.loaded[req.Model] = true
}

func (f *fakeLM) unload(w http.ResponseWriter, body []byte) {
	var req struct {
		ID string `json:"instance_id"`
	}
	_ = json.Unmarshal(body, &req)
	f.begin("unload " + req.ID)
	time.Sleep(5 * time.Millisecond)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.changing = false
	if !f.loaded[req.ID] {
		http.Error(w, "no such instance", http.StatusNotFound)
		return
	}
	delete(f.loaded, req.ID)
}

func (f *fakeLM) generate(w http.ResponseWriter, r *http.Request, body []byte) {
	var req struct{ Model, Test string }
	if err := json.Unmarshal(body, &req); err != nil {
		f.t.Errorf("upstream got a bad body: %v", err)
	}

	f.mu.Lock()
	f.started++
	f.last, f.lastBody = r.Clone(r.Context()), body
	if f.changing {
		f.t.Errorf("request for %s during a load or unload", req.Model)
	}
	if !f.loaded[req.Model] {
		// Only a test that unloads by hand may get here, and it asks for it.
		if req.Test != "expect-unloaded" {
			f.t.Errorf("request for %s, which is not loaded", req.Model)
		}
		f.mu.Unlock()
		http.Error(w, `{"error":"Model unloaded."}`, http.StatusBadRequest)
		return
	}
	// A request the app abandons stays here until the fake notices, which may be
	// after the proxy has rightly given its place to the next one.
	n := 0
	for _, other := range f.inFlight {
		if other == (running{model: req.Model}) {
			n++
		}
	}
	if n >= parallel[req.Model] {
		f.t.Errorf("more than %d requests at once on %s", parallel[req.Model], req.Model)
	}
	f.inFlight[r] = running{model: req.Model, mayLeave: req.Test == "leave"}
	gate := f.gate
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.inFlight, r)
	}()

	rc := http.NewResponseController(w)
	wait := func(c <-chan struct{}) bool {
		select {
		case <-c:
			return true
		case <-r.Context().Done():
			return false
		}
	}
	lose := func(status int, response string) {
		f.mu.Lock()
		delete(f.loaded, req.Model)
		f.mu.Unlock()
		w.WriteHeader(status)
		_, _ = io.WriteString(w, response)
	}
	switch req.Test {
	case "hang":
		wait(nil)
	case "hold":
		if wait(gate) {
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	case "stream":
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
		_ = rc.Flush()
		if wait(gate) {
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
		}
	case "drop":
		_, _ = io.WriteString(w, "data: one\n\n")
		_ = rc.Flush()
		panic(http.ErrAbortHandler)
	case "close":
		panic(http.ErrAbortHandler)
	case "unloaded":
		lose(http.StatusBadRequest, `{"error":"Model unloaded."}`)
	case "unloaded-object":
		lose(http.StatusBadRequest, `{"error":{"message":"Model unloaded.","type":"invalid_request_error"}}`)
	case "load-failed":
		lose(http.StatusBadRequest, `{"error":"Failed to load model \"x\". Error: out of memory"}`)
	case "bad-request":
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"context length exceeded"}`)
	case "odd-bad-request":
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":7}`)
	case "cut-off-bad-request":
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":`)
		_ = rc.Flush()
		panic(http.ErrAbortHandler)
	case "not-found":
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":"nothing here"}`)
	case "server-error":
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	case "redirect":
		http.Redirect(w, r, "http://lmstudio.example/elsewhere", http.StatusTemporaryRedirect)
	default:
		select {
		case <-time.After(10 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.WriteString(w, `{"ok":true}`); err != nil && !errors.Is(err, net.ErrClosed) {
			return
		}
	}
}

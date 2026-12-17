// Package status serves the operator's view of the scheduler: what is loaded,
// what runs and what waits.
//
// It shows metadata only. Its sources are a scheduler snapshot, the configured
// models and the size of the buffered bodies, so it has no way to reach a
// prompt, a response, a key, the model server's address or its errors, and
// serving it makes no backend call.
package status

import (
	"bytes"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// maxRows is how many waiting requests are listed one by one. The counts cover
// all of them.
const maxRows = 50

var (
	//go:embed status.html
	pageSource string
	//go:embed status.css
	styleSheet []byte

	page = template.Must(template.New("status").Funcs(template.FuncMap{"duration": duration, "mib": mib}).Parse(pageSource))
)

// Options configure a Handler.
type Options struct {
	Password string
	Models   []config.Model
	Snapshot func() scheduler.Snapshot
	// Buffered reports the bytes reserved for request bodies, out of
	// BufferedLimit.
	Buffered      func() int64
	BufferedLimit int64
}

// Handler serves the status page. Create one with New.
type Handler struct {
	opts Options
	// password is held in a buffer of fixed size, like the app keys.
	password [config.MaxKeyLen]byte
	mux      *http.ServeMux
}

// Paths are the paths a Handler serves.
var Paths = []string{"/status", "/status.json", "/status.css"}

// New returns a handler. It refuses to serve without a password.
func New(opts Options) (*Handler, error) {
	if opts.Password == "" || len(opts.Password) > config.MaxKeyLen {
		return nil, errors.New("status: a password of 1 to 512 bytes is required")
	}
	h := &Handler{opts: opts, mux: http.NewServeMux()}
	copy(h.password[:], opts.Password)
	h.mux.HandleFunc("GET /status", h.html)
	h.mux.HandleFunc("GET /status.json", h.json)
	h.mux.HandleFunc("GET /status.css", h.css)
	return h, nil
}

// ServeHTTP asks for the password before anything else.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Basic realm="llm-turnstile status", charset="UTF-8"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	h.mux.ServeHTTP(w, r)
}

// authorized checks the password of HTTP Basic authentication, in constant
// time. The user name does not matter.
func (h *Handler) authorized(r *http.Request) bool {
	_, password, ok := r.BasicAuth()
	var sent [config.MaxKeyLen]byte
	copy(sent[:], password)
	// The lengths are compared too: the buffers of a password and of the same
	// one with zero bytes or with more than fits are alike.
	match := subtle.ConstantTimeCompare(sent[:], h.password[:]) &
		subtle.ConstantTimeEq(int32(len(password)), int32(len(h.opts.Password)))
	return ok && match == 1
}

// The field names of report and its parts are documented in the README.
type report struct {
	GeneratedAt string `json:"generatedAt"`
	State       string `json:"state"`
	Target      string `json:"target"`
	// OperationSeconds is null unless a load or probe is under way.
	OperationSeconds   *int64    `json:"operationSeconds"`
	Models             []model   `json:"models"`
	Running            []request `json:"running"`
	Waiting            []request `json:"waiting"`
	WaitingTotal       int       `json:"waitingTotal"`
	WaitingTruncated   bool      `json:"waitingTruncated"`
	WaitingCounts      []count   `json:"waitingCounts"`
	BufferedBytes      int64     `json:"bufferedBytes"`
	BufferedLimitBytes int64     `json:"bufferedLimitBytes"`
}

type model struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Loaded   bool   `json:"loaded"`
	Running  int    `json:"running"`
	Parallel int    `json:"parallel"`
	Waiting  int    `json:"waiting"`
}

type request struct {
	App      string `json:"app"`
	Model    string `json:"model"`
	Priority string `json:"priority"`
	Seconds  int64  `json:"seconds"`
}

type count struct {
	App   string `json:"app"`
	Model string `json:"model"`
	Count int    `json:"count"`
}

func (h *Handler) report() report {
	snap := h.opts.Snapshot()
	r := report{
		GeneratedAt:        time.Now().UTC().Format(time.RFC3339),
		State:              string(snap.State),
		Target:             snap.Target,
		Models:             []model{},
		WaitingTotal:       len(snap.Queued),
		WaitingCounts:      []count{},
		BufferedBytes:      h.opts.Buffered(),
		BufferedLimitBytes: h.opts.BufferedLimit,
	}
	if snap.State == scheduler.StateLoading || snap.State == scheduler.StateProbing {
		s := seconds(snap.OperationElapsed)
		r.OperationSeconds = &s
	}

	running, waiting := map[string]int{}, map[string]int{}
	perApp := map[count]int{} // keyed with Count 0
	for _, e := range snap.Running {
		running[e.Model]++
	}
	for _, e := range snap.Queued {
		waiting[e.Model]++
		perApp[count{App: e.App, Model: e.Model}]++
	}
	for _, m := range h.opts.Models {
		r.Models = append(r.Models, model{
			Name: m.Name, Type: m.Type, Loaded: slices.Contains(snap.Loaded, m.Name),
			Running: running[m.Name], Parallel: m.Parallel, Waiting: waiting[m.Name],
		})
	}
	for key, n := range perApp {
		key.Count = n
		r.WaitingCounts = append(r.WaitingCounts, key)
	}
	slices.SortFunc(r.WaitingCounts, func(a, b count) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}
		if c := strings.Compare(a.App, b.App); c != 0 {
			return c
		}
		return strings.Compare(a.Model, b.Model)
	})

	// The snapshot lists both longest first: leases oldest first, and the queue
	// in the order of arrival.
	r.Running = requests(snap.Running)
	r.Waiting = requests(snap.Queued[:min(len(snap.Queued), maxRows)])
	r.WaitingTruncated = len(snap.Queued) > maxRows
	return r
}

func requests(entries []scheduler.Entry) []request {
	out := make([]request, 0, len(entries))
	for _, e := range entries {
		out = append(out, request{App: e.App, Model: e.Model, Priority: e.Priority.String(), Seconds: seconds(e.Elapsed)})
	}
	return out
}

func seconds(d time.Duration) int64 { return int64(d / time.Second) }

// duration writes seconds as 42s, 3m05s or 1h02m00s.
func duration(s int64) string {
	d := time.Duration(s) * time.Second
	switch {
	case d < time.Minute:
		return d.String()
	case d < time.Hour:
		return fmt.Sprintf("%dm%02ds", s/60, s%60)
	}
	return fmt.Sprintf("%dh%02dm%02ds", s/3600, s/60%60, s%60)
}

// mib writes bytes as MiB.
func mib(n int64) string { return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20)) }

func (h *Handler) html(w http.ResponseWriter, _ *http.Request) {
	// Rendered before anything is sent, so that a failure is not a half page.
	var buf bytes.Buffer
	if err := page.Execute(&buf, h.report()); err != nil {
		slog.Error("status page", "error", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	write(w, "text/html; charset=utf-8", buf.Bytes())
}

func (h *Handler) json(w http.ResponseWriter, _ *http.Request) {
	body, err := json.Marshal(h.report())
	if err != nil {
		slog.Error("status JSON", "error", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	write(w, "application/json", append(body, '\n'))
}

func (h *Handler) css(w http.ResponseWriter, _ *http.Request) {
	write(w, "text/css; charset=utf-8", styleSheet)
}

func write(w http.ResponseWriter, contentType string, body []byte) {
	w.Header().Set("Content-Type", contentType)
	_, _ = w.Write(body)
}

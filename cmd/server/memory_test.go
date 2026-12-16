package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
)

// padded is a request body of exactly n bytes.
func padded(model, test string, n int) string {
	head := fmt.Sprintf(`{"model":%q,"test":%q,"x":"`, model, test)
	return head + strings.Repeat("x", n-len(head)-2) + `"}`
}

// big is more than half of the one MiB that the rig below can hold.
const big = 700 << 10

// oneBody can hold one big body, but not two.
func oneBody(c *config.Config, _ *timings) {
	c.Limits = config.LimitsConfig{MaxBodyMiB: 1, MaxBufferedMiB: 1}
}

func (r *rig) post(body io.Reader) call {
	return r.send(http.MethodPost, "/v1/chat/completions", keyOne, body)
}

func (r *rig) big(model, test string) call {
	return r.post(strings.NewReader(padded(model, test, big)))
}

// holds waits for the reserved bytes to be exactly n. A reservation given back
// twice would leave less than nothing.
func (r *rig) holds(n int) {
	r.t.Helper()
	r.until(fmt.Sprintf("%d bytes reserved, not %d", n, r.service.proxy.Buffered()), func() bool {
		return r.service.proxy.Buffered() == int64(n)
	})
}

func (r *rig) refused(c call) {
	r.t.Helper()
	resp := c.wait()
	if resp.status != 503 || resp.code() != "overloaded" || resp.header.Get("Retry-After") == "" {
		r.t.Errorf("got %d %q %v, want 503 overloaded", resp.status, resp.body, resp.err)
	}
}

func TestBodyMemoryWhileRunningAndQueued(t *testing.T) {
	r := newRig(t, oneBody)
	running := r.big(chatA, "hold")
	r.running(1)
	r.holds(big)
	r.refused(r.big(chatA, ""))
	r.holds(big)
	// What still fits is served.
	r.post(strings.NewReader(padded(chatA, "", 100<<10))).ok()
	r.holds(big)
	r.lm.open()
	running.ok()
	r.holds(0)

	held := r.ask(keyOne, chatA, "hold")
	r.running(1)
	queued := r.big(chatB, "")
	r.queued(1)
	r.refused(r.big(chatA, ""))
	r.lm.open()
	held.ok()
	queued.ok()
	r.holds(0)
}

// The declared length counts from the start, not the bytes that have arrived.
func TestBodyMemoryWhileReading(t *testing.T) {
	r := newRig(t, oneBody)
	text := padded(chatA, "", big)
	reader, writer := io.Pipe()
	req, err := http.NewRequest(http.MethodPost, r.url+"/v1/chat/completions", reader)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = big
	req.Header.Set("Authorization", "Bearer "+keyOne)
	status := make(chan int, 1)
	go func() {
		resp, err := client.Do(req)
		if err != nil {
			status <- 0
			return
		}
		_ = resp.Body.Close()
		status <- resp.StatusCode
	}()
	_, _ = writer.Write([]byte(text[:10]))
	r.holds(big)

	// The refusal does not wait for a body: this one is never sent.
	unsent, silent := io.Pipe()
	defer func() { _ = silent.Close() }()
	second, err := http.NewRequestWithContext(t.Context(), http.MethodPost, r.url+"/v1/chat/completions", unsent)
	if err != nil {
		t.Fatal(err)
	}
	second.ContentLength = big
	second.Header.Set("Authorization", "Bearer "+keyOne)
	start := time.Now()
	resp, err := client.Do(second)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 503 || time.Since(start) > 5*time.Second { // the body timeout is 10s
		t.Errorf("got %d after %s, want a 503 at once", resp.StatusCode, time.Since(start))
	}

	_, _ = writer.Write([]byte(text[10:]))
	_ = writer.Close()
	if got := <-status; got != 200 {
		t.Errorf("status = %d, want 200", got)
	}
	r.holds(0)
}

func TestBodyMemoryOfUnknownLength(t *testing.T) {
	r := newRig(t, oneBody)
	unsized := func(s string) io.Reader { return struct{ io.Reader }{strings.NewReader(s)} }

	// The largest body is assumed until it has been read.
	reader, writer := io.Pipe()
	first := r.post(reader)
	_, _ = writer.Write([]byte(`{"model":"vendor/chat-a",`))
	r.holds(1 << 20)
	r.refused(r.post(strings.NewReader(padded(chatA, "", 100))))
	_, _ = writer.Write([]byte(`"test":"hold"}`))
	_ = writer.Close()
	r.running(1)
	r.holds(len(`{"model":"vendor/chat-a","test":"hold"}`))
	r.lm.open()
	first.ok()
	r.holds(0)

	// With anything else held there is no room to assume it.
	held := r.ask(keyOne, chatA, "hold")
	r.running(1)
	r.refused(r.post(unsized(padded(chatA, "", 100))))
	r.lm.open()
	held.ok()
	r.holds(0)
}

func TestBodyMemoryIsGivenBack(t *testing.T) {
	cases := map[string]func(r *rig){
		"success":        func(r *rig) { r.big(chatA, "").ok() },
		"upstream error": func(r *rig) { r.big(chatA, "server-error").wait() },
		"no connection":  func(r *rig) { r.big(chatA, "close").wait() },
		"broken off":     func(r *rig) { r.big(chatA, "drop").wait() }, // a panic in the handler
		"model lost":     func(r *rig) { r.big(chatA, "unloaded").wait() },
		"unknown model":  func(r *rig) { r.big("vendor/other", "").wait() },
		"wrong type":     func(r *rig) { r.big(embed, "").wait() },
		"not JSON":       func(r *rig) { r.post(strings.NewReader(strings.Repeat("x", big))).wait() },
		"too large":      func(r *rig) { r.post(strings.NewReader(padded(chatA, "", 1<<20+1))).wait() },
		"too large, unsized": func(r *rig) {
			r.post(struct{ io.Reader }{strings.NewReader(padded(chatA, "", 1<<20+1))}).wait()
		},
		"load failed": func(r *rig) {
			r.lm.set(func() { r.lm.failLoad = true })
			r.big(chatA, "").wait()
			r.lm.set(func() { r.lm.failLoad = false })
		},
		"gone while reading": func(r *rig) {
			reader, writer := io.Pipe()
			c := r.post(reader)
			_, _ = writer.Write([]byte(`{`))
			r.holds(1 << 20)
			c.cancel()
			_ = writer.CloseWithError(io.ErrClosedPipe)
		},
		"gone while queued": func(r *rig) {
			held := r.ask(keyOne, chatA, "hold")
			r.running(1)
			c := r.big(chatB, "")
			r.queued(1)
			r.holds(big + len(`{"model":"vendor/chat-a","test":"hold"}`))
			c.cancel()
			r.queued(0)
			r.lm.open()
			held.ok()
		},
		"gone while running": func(r *rig) {
			c := r.big(chatA, "hang")
			r.running(1)
			c.cancel()
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, oneBody)
			run(r)
			r.holds(0)
			r.big(chatA, "").ok()
			r.holds(0)
		})
	}
}

func TestBodyMemoryUnderLoad(t *testing.T) {
	r := newRig(t, func(c *config.Config, _ *timings) {
		c.Limits = config.LimitsConfig{MaxBodyMiB: 1, MaxBufferedMiB: 2}
	})
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			model := []string{chatA, chatB}[i%2]
			c := r.big(model, "")
			if i%5 == 0 {
				c.cancel()
				c.wait()
				return
			}
			// A refused upload may also end with the connection closed before
			// the answer is read.
			resp := c.wait()
			if resp.err == nil && resp.status != 200 && resp.code() != "overloaded" {
				t.Errorf("got %d %q", resp.status, resp.body)
			}
			if held := r.service.proxy.Buffered(); held < 0 || held > 2<<20 {
				t.Errorf("%d bytes reserved", held)
			}
		})
	}
	wg.Wait()
	r.holds(0)
}

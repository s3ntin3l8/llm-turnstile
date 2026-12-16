package httpapi

import (
	"bufio"
	"net"
	"net/http"
)

// responseWriter records what has been sent to the client, for the logging and
// recovery middleware.
type responseWriter struct {
	http.ResponseWriter
	status   int // final status code; 0 until the response has started
	bytes    int64
	hijacked bool
}

// wrapResponseWriter returns w itself if it is already a *responseWriter, so the
// middleware in one chain share their bookkeeping.
func wrapResponseWriter(w http.ResponseWriter) *responseWriter {
	if rw, ok := w.(*responseWriter); ok {
		return rw
	}
	return &responseWriter{ResponseWriter: w}
}

// started reports whether it is too late to send a different response.
func (w *responseWriter) started() bool { return w.status != 0 || w.hijacked }

func (w *responseWriter) markStarted(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *responseWriter) WriteHeader(code int) {
	w.ResponseWriter.WriteHeader(code) // panics on an invalid code
	// 1xx responses are informational and a final status still follows,
	// except for 101 Switching Protocols.
	if code >= http.StatusOK || code == http.StatusSwitchingProtocols {
		w.markStarted(code)
	}
}

func (w *responseWriter) Write(b []byte) (int, error) {
	w.markStarted(http.StatusOK)
	n, err := w.ResponseWriter.Write(b)
	w.bytes += int64(n)
	return n, err
}

// FlushError is what http.ResponseController calls. Flushing sends the headers,
// so it must be recorded here rather than left to Unwrap.
func (w *responseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err == nil {
		w.markStarted(http.StatusOK)
	}
	return err
}

// Flush keeps handlers that type-assert http.Flusher working.
func (w *responseWriter) Flush() { _ = w.FlushError() }

// Hijack keeps handlers that type-assert http.Hijacker working.
func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.hijacked = true
	}
	return conn, brw, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

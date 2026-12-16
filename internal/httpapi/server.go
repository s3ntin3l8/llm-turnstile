package httpapi

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/s3ntin3l8/go-http-template/internal/config"
)

var ErrServerClosed = http.ErrServerClosed

func New(cfg config.Config) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)

	return &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: withMiddleware(mux),
		// net/http's own errors would otherwise be logged at Info, and lost
		// when logLevel is warn or error.
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelError),
		// Guards against slowloris (a client that trickles headers in to
		// hold a connection open) -- ReadTimeout alone doesn't cover the
		// time before headers finish arriving.
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       time.Duration(cfg.HTTP.ReadTimeoutSecs) * time.Second,
		WriteTimeout:      time.Duration(cfg.HTTP.WriteTimeoutSecs) * time.Second,
	}
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"healthy"}`))
}

// withMiddleware applies the server's middleware, outermost first. Logging is
// outermost so that it sees the 500 sent by recovery and aborted requests.
func withMiddleware(h http.Handler) http.Handler {
	return chain(h,
		loggingMiddleware,
		recoveryMiddleware,
		securityHeadersMiddleware,
	)
}

type middleware func(http.Handler) http.Handler

func chain(final http.Handler, mws ...middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		final = mws[i](final)
	}
	return final
}

// logPath returns the request path for logging, without the query string. The
// path is decoded, so a client can put CR or LF in it (%0d, %0a); they are
// removed so that no log handler can be made to start a forged line.
func logPath(r *http.Request) string {
	p := strings.ReplaceAll(r.URL.Path, "\n", "")
	return strings.ReplaceAll(p, "\r", "")
}

func recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := wrapResponseWriter(w)
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			// A deliberate abort (httputil.ReverseProxy uses it for a partly
			// sent response): net/http handles it, without logging a crash.
			if v == http.ErrAbortHandler {
				panic(v)
			}
			slog.Error("panic recovered", "error", v, "method", r.Method, "path", logPath(r),
				"stack", string(debug.Stack()))
			// Too late for a 500: abort, so the client does not take a
			// truncated response as complete.
			if rw.started() {
				panic(http.ErrAbortHandler)
			}
			http.Error(rw, "internal server error", http.StatusInternalServerError)
		}()
		next.ServeHTTP(rw, r)
	})
}

func securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("X-XSS-Protection", "0")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'")
		next.ServeHTTP(w, r)
	})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := wrapResponseWriter(w)
		completed := false
		// Deferred, without recover, so that a panic is logged and carries on.
		defer func() {
			status := rw.status
			// net/http sends 200 for a handler that returns without writing.
			// An aborted request that sent nothing keeps status 0.
			if completed && !rw.started() {
				status = http.StatusOK
			}

			level := slog.LevelInfo
			if r.URL.Path == "/health" && completed && status >= 200 && status < 300 {
				level = slog.LevelDebug
			}
			attrs := []slog.Attr{
				slog.String("method", r.Method),
				slog.String("path", logPath(r)),
				slog.Int("status", status),
				slog.Int64("bytes", rw.bytes),
				slog.Duration("duration", time.Since(start)),
			}
			if !completed {
				attrs = append(attrs, slog.Bool("aborted", true))
			}
			// The handler owns a hijacked connection (a protocol upgrade), so
			// what it sent there is in neither status nor bytes.
			if rw.hijacked {
				attrs = append(attrs, slog.Bool("hijacked", true))
			}
			slog.LogAttrs(r.Context(), level, "request", attrs...)
		}()
		next.ServeHTTP(rw, r)
		completed = true
	})
}

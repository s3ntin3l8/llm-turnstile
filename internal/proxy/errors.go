package proxy

import (
	"encoding/json"
	"net/http"
	"time"
)

// apiError is an error response in OpenAI's format.
type apiError struct {
	status  int
	typ     string
	code    string
	message string
}

var (
	errUnknownModel = apiError{http.StatusNotFound, "invalid_request_error", "model_not_found", "unknown model"}
	errUnavailable  = apiError{http.StatusServiceUnavailable, "server_error", "backend_unavailable",
		"the model server is unavailable"}
	errLoadFailed   = apiError{http.StatusServiceUnavailable, "server_error", "model_load_failed", "the model could not be loaded"}
	errModelLost    = apiError{http.StatusServiceUnavailable, "server_error", "model_lost", "the model was unloaded, try again"}
	errShuttingDown = apiError{http.StatusServiceUnavailable, "server_error", "shutting_down", "the proxy is shutting down"}
	errOverloaded   = apiError{http.StatusServiceUnavailable, "server_error", "overloaded",
		"too many requests are waiting, try again"}
	errTooLarge = apiError{http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large",
		"the request body is too large"}
	errUpstream = apiError{http.StatusBadGateway, "server_error", "upstream_error", "the request to the model server failed"}
	errTooLong  = apiError{http.StatusGatewayTimeout, "server_error", "max_request_time", "the request ran too long"}
)

// retryAfterSecs is sent with every 503. Loading a large model takes about this
// long.
const retryAfterSecs = "30"

func writeError(w http.ResponseWriter, e apiError) {
	if e.status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", retryAfterSecs)
	}
	var body struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	body.Error.Message, body.Error.Type, body.Error.Code = e.message, e.typ, e.code
	writeJSON(w, e.status, body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	// The server's write timeout may have passed while the request was queued.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(writeGrace))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"golang.org/x/net/http/httpguts"
)

// Request describes the single HTTP operation performed on each iteration.
type Request struct {
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

// Normalize validates the request and returns a copy with its wire defaults.
func (r Request) Normalize() (Request, error) {
	r.Method = strings.ToUpper(r.Method)
	if r.Method == "" {
		r.Method = http.MethodGet
	}
	switch r.Method {
	case http.MethodGet:
		if r.Body != "" {
			return Request{}, fmt.Errorf("%w: GET does not accept a request body", ErrInvalidOptions)
		}
	case http.MethodPost:
		if r.Body != "" && !json.Valid([]byte(r.Body)) {
			return Request{}, fmt.Errorf("%w: POST body must be valid JSON", ErrInvalidOptions)
		}
	default:
		return Request{}, fmt.Errorf("%w: request method must be GET or POST", ErrInvalidOptions)
	}
	headers := make(map[string]string, len(r.Headers))
	for name, value := range r.Headers {
		if !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(value) {
			return Request{}, fmt.Errorf("%w: invalid HTTP header", ErrInvalidOptions)
		}
		name = http.CanonicalHeaderKey(name)
		switch name {
		case "Host", "Content-Length", "Transfer-Encoding", "Trailer":
			return Request{}, fmt.Errorf("%w: %s is set by the HTTP transport", ErrInvalidOptions, name)
		}
		if _, exists := headers[name]; exists {
			return Request{}, fmt.Errorf("%w: duplicate HTTP header %s", ErrInvalidOptions, name)
		}
		headers[name] = value
	}
	if _, exists := headers["Content-Type"]; !exists && r.Body != "" {
		headers["Content-Type"] = "application/json"
	}
	r.Headers = headers
	return r, nil
}

func (r Request) Validate() error {
	_, err := r.Normalize()
	return err
}

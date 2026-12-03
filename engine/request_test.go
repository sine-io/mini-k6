package engine

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRequestDefaultsAndValidation(t *testing.T) {
	request, err := (Request{}).Normalize()
	if err != nil || request.Method != "GET" {
		t.Fatalf("default request = %+v, %v", request, err)
	}
	headers := map[string]string{"content-type": "application/vnd.fixture+json"}
	request, err = (Request{Method: "post", Headers: headers, Body: "{}"}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	headers["content-type"] = "text/plain"
	if request.Method != "POST" || request.Headers["Content-Type"] != "application/vnd.fixture+json" {
		t.Fatalf("normalized request = %+v", request)
	}
	for _, invalid := range []Request{
		{Method: "PATCH"},
		{Method: "GET", Body: "{}"},
		{Method: "POST", Body: "{"},
		{Headers: map[string]string{"x-a": "1", "X-A": "2"}},
		{Headers: map[string]string{"Bad Header": "x"}},
		{Headers: map[string]string{"X-Fixture": "x\r\n"}},
		{Headers: map[string]string{"Host": "example.test"}},
	} {
		if err := invalid.Validate(); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("expected invalid options for %+v, got %v", invalid, err)
		}
	}
}

func TestRunShardSendsConfiguredJSONAndHeadersOnEveryIteration(t *testing.T) {
	const payload = `{"operation":"lookup","ids":[13,21]}`
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if r.Method != "POST" || string(body) != payload || err != nil ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Fixture") != "load-test" ||
			r.UserAgent() != "fixture-client" {
			t.Errorf("request: %s %s headers=%v read error=%v", r.Method, body, r.Header, err)
		}
		received.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	summary, err := RunShard(t.Context(), Options{
		URL: server.URL, VUs: 3, Iterations: 24,
		Request: Request{Method: "POST", Body: payload, Headers: map[string]string{
			"x-fixture": "load-test", "User-Agent": "fixture-client",
		}},
	}, Shard{Segment: "0:1", Sequence: "0,1"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if received.Load() != 24 || summary.Iterations != 24 || summary.HTTPRequests != 24 || summary.FailedRequests != 0 {
		t.Fatalf("fixture count %d, summary %+v", received.Load(), summary)
	}
}

func TestRunShardKeepsResponseErrorDetailsOnWorker(t *testing.T) {
	const private = "private-fixture-value"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 101 %s\r\n\r\n", r.Header.Get("X-Private"))
	}))
	defer server.Close()
	_, err := RunShard(t.Context(), Options{
		URL: server.URL, VUs: 1, Iterations: 1,
		Request: Request{Headers: map[string]string{"X-Private": private}},
	}, Shard{Segment: "0:1", Sequence: "0,1"}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "configured request") || strings.Contains(err.Error(), private) {
		t.Fatalf("unexpected reportable error: %v", err)
	}
}

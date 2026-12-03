package engine

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/lib/executor"
)

func TestRunCountsCompletedIterationsAndHTTPFailures(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 100 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	summary, err := Run(t.Context(), Options{URL: server.URL, VUs: 4, Iterations: 100})
	if err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 100 {
		t.Errorf("server received %d requests, want 100", got)
	}
	if summary.Iterations != 100 || summary.HTTPRequests != 100 || summary.FailedRequests != 1 {
		t.Errorf("summary = %+v, want 100 iterations, 100 requests and 1 failure", summary)
	}
	if summary.HTTPDurationP95 <= 0 {
		t.Errorf("HTTP p95 = %s, want a positive duration", summary.HTTPDurationP95)
	}
}

func TestRunCancellationKeepsCompletedIteration(t *testing.T) {
	var requests atomic.Int64
	secondStarted := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 2 {
			close(secondStarted)
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	defer close(release)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type result struct {
		summary Summary
		err     error
	}
	done := make(chan result, 1)
	go func() {
		summary, err := Run(ctx, Options{URL: server.URL, VUs: 1, Iterations: 2})
		done <- result{summary, err}
	}()
	select {
	case <-secondStarted:
		cancel()
	case r := <-done:
		t.Fatalf("run ended before the second request: %+v, %v", r.summary, r.err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the second request")
	}
	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Errorf("run error = %v, want context.Canceled", r.err)
		}
		if r.summary.Iterations != 1 || r.summary.HTTPRequests < 1 {
			t.Errorf("summary after cancellation = %+v, want one completed iteration and its request", r.summary)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancellation")
	}
}

func TestRunCountsTransportFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		// Close the connection before sending response headers.
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()

	summary, err := Run(t.Context(), Options{URL: server.URL, VUs: 1, Iterations: 1})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Iterations != 1 || summary.HTTPRequests != 1 || summary.FailedRequests != 1 {
		t.Errorf("summary = %+v, want one completed iteration and one failed request", summary)
	}
}

func TestRunRejectsInvalidOptions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("invalid options reached the target")
	}))
	defer server.Close()

	cases := map[string]Options{
		"relative URL":                   {URL: "/path", VUs: 1, Iterations: 1},
		"unsupported scheme":             {URL: "file:///tmp/example", VUs: 1, Iterations: 1},
		"zero VUs":                       {URL: server.URL, VUs: 0, Iterations: 1},
		"zero iterations":                {URL: server.URL, VUs: 1, Iterations: 0},
		"fewer iterations than VUs":      {URL: server.URL, VUs: 2, Iterations: 1},
		"unknown executor":               {URL: server.URL, VUs: 1, Executor: "unknown"},
		"mixed time and iteration count": {URL: server.URL, VUs: 1, Iterations: 1, Duration: time.Second},
		"timed with fixed count":         {URL: server.URL, VUs: 1, Iterations: 1, Executor: "constant-vus", Duration: time.Second, MaxIterations: 1},
		"shorter than k6 minimum":        {URL: server.URL, VUs: 1, Executor: "constant-vus", Duration: time.Millisecond, MaxIterations: 1},
		"insufficient timed budget":      {URL: server.URL, VUs: 2, Executor: "constant-vus", Duration: time.Second, MaxIterations: 1},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Run(t.Context(), opts); err == nil {
				t.Error("expected a configuration error")
			}
		})
	}
}

func TestTimedRunReportsInterruptedIterationAfterGrace(t *testing.T) {
	previous := executor.DefaultGracefulStopValue
	executor.DefaultGracefulStopValue = 10 * time.Millisecond
	t.Cleanup(func() { executor.DefaultGracefulStopValue = previous })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	summary, err := Run(t.Context(), Options{URL: server.URL, VUs: 1, Executor: "constant-vus", Duration: time.Second, MaxIterations: 10})
	if err == nil || summary.Iterations != 0 || errors.Is(err, context.Canceled) {
		t.Fatalf("forced stop produced summary=%+v error=%v", summary, err)
	}
}

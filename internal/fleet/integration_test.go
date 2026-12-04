package fleet

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The target, controller and two workers communicate only through HTTP. Losing
// one successful upload response forces a real worker to replay the same batch.
func TestTwoWorkersCompleteAfterLostAcknowledgment(t *testing.T) {
	var requests atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 100 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer target.Close()

	var lost, replayed atomic.Bool
	fleet := startTestFleet(t, target.URL, func(handler http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/batch" && lost.CompareAndSwap(false, true) {
				result := httptest.NewRecorder()
				handler.ServeHTTP(result, r)
				if result.Code < 200 || result.Code >= 300 {
					t.Errorf("first batch rejected: %d %s", result.Code, result.Body)
				}
				http.Error(w, "response lost after commit", http.StatusServiceUnavailable)
				return
			}
			if r.URL.Path == "/v1/batch" && lost.Load() {
				replayed.Store(true)
			}
			handler.ServeHTTP(w, r)
		})
	})
	id := fleet.submit(t, 4, 100)
	report := fleet.waitFinal(t, id)
	if !lost.Load() || !replayed.Load() {
		t.Fatal("expected loss of the first batch acknowledgment and subsequent uploads")
	}
	if report.Status != "completed" || !report.Complete || len(report.Nodes) != 2 {
		t.Fatalf("final status: %+v", report)
	}
	for _, node := range report.Nodes {
		if !node.Complete || node.ExpectedIterations == nil || *node.ExpectedIterations != 50 {
			t.Fatalf("unexpected shard state: %+v", node)
		}
	}
	sum := report.Totals
	if requests.Load() != 100 || sum.Iterations != 100 || sum.Requests != 100 || sum.RateSamples != 100 ||
		sum.Failures != 1 || sum.FailureRate == nil || *sum.FailureRate != .01 || sum.P95 == nil || *sum.P95 <= 0 {
		t.Fatalf("server received %d, aggregate = %+v", requests.Load(), sum)
	}
}

func TestTwoWorkersCancelAndFlushPartialResults(t *testing.T) {
	for _, plan := range []Plan{
		{Nodes: []string{"a", "b"}, Executor: "shared-iterations", VUs: 2, Iterations: 100},
		{Nodes: []string{"a", "b"}, Executor: "constant-vus", VUs: 2, Duration: "30s"},
		{Nodes: []string{"a", "b"}, Executor: "constant-arrival-rate", PreAllocatedVUs: 2, MaxVUs: 2,
			Rate: 20, TimeUnit: "1s", Duration: "30s", MaxIterations: 100,
			Thresholds: map[string][]string{"dropped_iterations": {"count==0"}}},
	} {
		t.Run(plan.Executor, func(t *testing.T) { checkCancelAndFlush(t, plan) })
	}
}

func checkCancelAndFlush(t *testing.T, plan Plan) {
	t.Helper()
	var requests atomic.Int64
	blocked := make(chan struct{})
	release := make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n <= 2 {
			return
		}
		if n == 4 {
			close(blocked)
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer target.Close()
	defer close(release)

	fleet := startTestFleet(t, target.URL, nil)
	var submitted Report
	if err := fleet.admin.call(fleet.ctx, http.MethodPost, "/v1/runs", plan, &submitted); err != nil {
		t.Fatal(err)
	}
	id := submitted.ID
	select {
	case <-blocked:
	case <-fleet.ctx.Done():
		t.Fatal("workers did not reach the two blocked requests")
	}
	if err := fleet.admin.call(fleet.ctx, http.MethodPost, "/v1/runs/"+id+"/cancel", nil, nil); err != nil {
		t.Fatal(err)
	}
	report := fleet.waitFinal(t, id)
	if plan.Executor == "constant-arrival-rate" && (report.Totals.DroppedIterations == nil ||
		len(report.Thresholds) != 1 || report.Thresholds[0].Status != "not_evaluated") {
		t.Fatalf("canceled arrival plan lost drop observations or evaluated a partial run: %+v", report)
	}
	if report.Status != "canceled" || !report.Complete || report.Totals.Iterations != 2 || report.Totals.Requests < 2 || requests.Load() != 4 {
		t.Fatalf("server received %d, canceled run: %+v", requests.Load(), report)
	}
}

type testFleetClient struct {
	ctx   context.Context
	admin *client
}

func startTestFleet(t *testing.T, target string, wrap func(http.Handler) http.Handler) testFleetClient {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(stop)
	tokens := map[string]string{"a": "test-node-a", "b": "test-node-b"}
	var handler http.Handler = NewController("test-admin", tokens, 2*time.Second)
	if wrap != nil {
		handler = wrap(handler)
	}
	registered := make(chan string, 2)
	var polls sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		if r.URL.Path == "/v1/poll" {
			auth := r.Header.Get("Authorization")
			if _, seen := polls.LoadOrStore(auth, true); !seen {
				registered <- auth
			}
		}
	}))
	t.Cleanup(server.Close)

	var workers sync.WaitGroup
	for node, token := range tokens {
		workers.Go(func() {
			err := RunWorker(ctx, WorkerConfig{
				Sun: server.URL, Node: node, Token: token, Target: target,
				MaxVUs: 4, MaxIterations: 100, PollInterval: 10 * time.Millisecond,
			})
			if err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
				t.Errorf("worker %s: %v", node, err)
			}
		})
	}
	t.Cleanup(func() {
		stop()
		workers.Wait()
	})
	for range tokens {
		select {
		case <-registered:
		case <-ctx.Done():
			t.Fatal("workers did not register")
		}
	}
	admin, err := newClient(server.URL, "test-admin")
	if err != nil {
		t.Fatal(err)
	}
	return testFleetClient{ctx, admin}
}

func (f testFleetClient) submit(t *testing.T, vus, iters int64) string {
	t.Helper()
	var run Report
	if err := f.admin.call(f.ctx, http.MethodPost, "/v1/runs", Plan{Nodes: []string{"a", "b"}, VUs: vus, Iterations: iters}, &run); err != nil {
		t.Fatal(err)
	}
	if run.ID == "" {
		t.Fatal("sun returned an empty run ID")
	}
	return run.ID
}

func (f testFleetClient) waitFinal(t *testing.T, id string) Report {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		var report Report
		if err := f.admin.call(f.ctx, http.MethodGet, "/v1/runs/"+id, nil, &report); err != nil {
			t.Fatal(err)
		}
		switch report.Status {
		case "completed", "canceled", "failed", "incomplete":
			return report
		}
		select {
		case <-tick.C:
		case <-f.ctx.Done():
			t.Fatalf("timed out waiting for a terminal report: %+v", report)
		}
	}
}

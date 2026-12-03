package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

func TestWorkerExpiresLeaseAndRetriesIdenticalEnd(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	var requests atomic.Int64
	stoppedRequest := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		select {
		case <-r.Context().Done():
			stoppedRequest <- struct{}{}
		case <-ctx.Done():
		}
	}))
	defer target.Close()

	ends := make(chan End, 2)
	idleAgain := make(chan struct{}, 1)
	var started, committed atomic.Bool
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/poll":
			var p Poll
			if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
				t.Error(err)
				return
			}
			command := Command{
				RunID: "first", Action: "prepare", LeaseMillis: 100, VUs: 1, Iterations: 1,
				Shard: engine.Shard{Segment: "0:1", Sequence: "0,1"},
			}
			switch {
			case committed.Load() && p.RunID == "":
				select {
				case idleAgain <- struct{}{}:
				default:
				}
			case p.Ready && started.CompareAndSwap(false, true):
				command.Action = "start"
			case started.Load():
				http.Error(w, "heartbeat unavailable", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(command)
		case "/v1/batch":
			w.WriteHeader(http.StatusNoContent)
		case "/v1/end":
			var end End
			if err := json.NewDecoder(r.Body).Decode(&end); err != nil {
				t.Error(err)
				return
			}
			ends <- end
			if committed.CompareAndSwap(false, true) {
				http.Error(w, "acknowledgment lost", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer control.Close()

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunWorker(workerCtx, WorkerConfig{Sun: control.URL, Token: "a-secret", Node: "a", Target: target.URL,
			PollInterval: 5 * time.Millisecond, MaxVUs: 1, MaxIterations: 1})
	}()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("worker returned: %v", err)
		}
	}()

	select {
	case <-stoppedRequest:
	case <-ctx.Done():
		t.Fatal("in-flight request was not canceled at lease expiry")
	}
	var received [2]End
	for i := range received {
		select {
		case received[i] = <-ends:
		case <-ctx.Done():
			t.Fatal("end was not retried after losing its acknowledgment")
		}
	}
	if !reflect.DeepEqual(received[0], received[1]) || received[0].Status != "failed" ||
		received[0].Error != errLeaseExpired.Error() || received[0].StartedAt.IsZero() {
		t.Fatalf("terminal records = %+v", received)
	}
	// The controller offers the old run again after the End. The worker stays idle.
	for range 2 {
		select {
		case <-idleAgain:
		case <-ctx.Done():
			t.Fatal("worker re-executed the old run or stopped polling")
		}
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("target received %d requests, want one", got)
	}
}

func TestWorkerBudgetUsesLocalShare(t *testing.T) {
	cmd := Command{VUs: 4, Iterations: 100, Shard: engine.Shard{Segment: "0:1/2", Sequence: "0,1/2,1"}}
	if _, err := workerLoadOptions(WorkerConfig{MaxVUs: 2, MaxIterations: 50}, cmd); err != nil {
		t.Fatal(err)
	}
	for _, config := range []WorkerConfig{{MaxVUs: 1, MaxIterations: 50}, {MaxVUs: 2, MaxIterations: 49}} {
		if _, err := workerLoadOptions(config, cmd); err == nil {
			t.Fatalf("accepted shard with local budget %+v", config)
		}
	}
}

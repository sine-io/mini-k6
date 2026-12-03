package engine

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestShardAllocation(t *testing.T) {
	halves := "0,1/2,1"
	for _, tc := range []struct {
		vus, iterations  int64
		shard            Shard
		wantVU, wantIter int64
	}{
		{3, 10, Shard{"0:1/2", halves}, 2, 7},
		{3, 10, Shard{"1/2:1", halves}, 1, 3},
		{4, 101, Shard{"0:1/2", halves}, 2, 51},
		{1, 9, Shard{"1/2:1", halves}, 0, 0},
	} {
		v, i, err := Allocation(tc.vus, tc.iterations, tc.shard)
		if err != nil || v != tc.wantVU || i != tc.wantIter {
			t.Errorf("%+v: got VUs %d, iterations %d, err %v", tc, v, i, err)
		}
	}
	for _, bad := range []Shard{
		{}, {"0:1/3", halves}, {"0:1/2", "0,1/2"}, {"0:1", "0,1e-99999999,1"},
		{"0:1", "0,1/18446744073709551616,1"},
	} {
		if _, _, err := Allocation(1, 1, bad); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("invalid shard %+v returned %v", bad, err)
		}
	}
}

func TestRunShardGateAndBatches(t *testing.T) {
	var requests atomic.Int64
	var released atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !released.Load() {
			t.Error("GET before ready returned")
		}
		if requests.Add(1)%5 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer target.Close()
	ready := func(context.Context) error {
		released.Store(true)
		return nil
	}
	var totals Batch
	var batches int
	observe := func(b Batch) error {
		batches++
		if b.Iterations > batchSize || b.Requests > batchSize || b.Requests != b.RateSamples || b.Requests != int64(len(b.Durations)) {
			t.Errorf("inconsistent batch: iters=%d requests=%d samples=%d durations=%d", b.Iterations, b.Requests, b.RateSamples, len(b.Durations))
		}
		for _, ms := range b.Durations {
			if math.IsInf(ms, 0) || math.IsNaN(ms) || ms < 0 {
				t.Errorf("invalid duration %g", ms)
			}
		}
		totals.Iterations += b.Iterations
		totals.Requests += b.Requests
		totals.Failures += b.Failures
		return nil
	}
	// Two equal segments get 2+1 VUs; this one gets 200 of the 300 iterations.
	summary, err := RunShard(t.Context(), Options{URL: target.URL, VUs: 3, Iterations: 300}, Shard{"0:1/2", "0,1/2,1"}, ready, observe)
	if err != nil || batches < 2 || totals.Iterations != 200 || totals.Requests != 200 || totals.Failures != 40 ||
		requests.Load() != 200 || summary.Iterations != totals.Iterations || summary.HTTPRequests != totals.Requests || summary.FailedRequests != totals.Failures {
		t.Fatalf("summary=%+v batches=%d counts=%+v requests=%d err=%v", summary, batches, totals, requests.Load(), err)
	}
}

func TestRunShardReadyFailureAndZeroWork(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") }))
	defer server.Close()
	opts := Options{URL: server.URL, VUs: 1, Iterations: 1}
	problem := errors.New("start barrier closed")
	for _, tc := range []struct {
		segment string
		err     error
	}{{"0:1/2", problem}, {"1/2:1", nil}} {
		ready := false
		summary, err := RunShard(t.Context(), opts, Shard{tc.segment, "0,1/2,1"}, func(context.Context) error {
			ready = true
			return tc.err
		}, func(Batch) error { return errors.New("unexpected data from idle shard") })
		if !ready || !errors.Is(err, tc.err) || summary != (Summary{}) {
			t.Errorf("segment %s ready %t summary %+v err %v", tc.segment, ready, summary, err)
		}
	}
}

func TestRunShardStopsOnOutputFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	problem := errors.New("output closed")
	calls := 0
	summary, err := RunShard(t.Context(), Options{URL: server.URL, VUs: 1, Iterations: 10000}, Shard{"0:1", "0,1"}, nil, func(Batch) error {
		calls++
		return problem
	})
	if !errors.Is(err, problem) || calls != 1 || summary.Iterations >= 10000 {
		t.Fatalf("output error: calls=%d summary=%+v err=%v", calls, summary, err)
	}
}

func TestRunShardDoesNotFollowRedirects(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("redirect followed") }))
	defer other.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusFound)
	}))
	defer server.Close()
	summary, err := RunShard(t.Context(), Options{URL: server.URL, VUs: 1, Iterations: 1}, Shard{"0:1", "0,1"}, nil, nil)
	if err != nil || summary.HTTPRequests != 1 || summary.FailedRequests != 0 || summary.Iterations != 1 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func TestTimedShardGracefullyFinishesAdmittedRequests(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
		// This response outlasts the active period and should finish during graceful stop.
		time.Sleep(1100 * time.Millisecond)
	}))
	defer server.Close()
	const globalVUs = 4
	opts := Options{URL: server.URL, VUs: globalVUs, Executor: "constant-vus", Duration: time.Second, MaxIterations: globalVUs}
	var reported int64
	summary, err := RunShard(t.Context(), opts, Shard{"0:1/2", "0,1/2,1"}, nil, func(batch Batch) error {
		reported += batch.Iterations
		return nil
	})
	if err != nil || requests.Load() != 2 || summary.HTTPRequests != 2 || summary.Iterations != 2 || reported != 2 {
		t.Fatalf("target=%d summary=%+v reported=%d error=%v", requests.Load(), summary, reported, err)
	}
}

func TestTimedShardAbortsAtRequestBudget(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	defer server.Close()
	opts := Options{URL: server.URL, VUs: 4, Executor: "constant-vus", Duration: time.Minute, MaxIterations: 9}
	shard := Shard{"0:1/2", "0,1/2,1"}
	vus, cap, err := AllocationFor(opts, shard)
	if err != nil || vus != 2 || cap != 5 {
		t.Fatalf("assigned vus=%d cap=%d error=%v", vus, cap, err)
	}
	summary, err := RunShard(t.Context(), opts, shard, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "budget") || requests.Load() != cap || summary.HTTPRequests != cap || summary.Iterations != cap {
		t.Fatalf("target=%d summary=%+v error=%v", requests.Load(), summary, err)
	}
}

func TestTimedShardWithZeroVUs(t *testing.T) {
	opts := Options{URL: "http://localhost", VUs: 1, Executor: "constant-vus", Duration: time.Minute, MaxIterations: 100}
	shard := Shard{"1/2:1", "0,1/2,1"}
	vus, limit, err := AllocationFor(opts, shard)
	if err != nil || vus != 0 || limit != 0 {
		t.Fatalf("idle allocation vus=%d limit=%d err=%v", vus, limit, err)
	}
	ready := false
	summary, err := RunShard(t.Context(), opts, shard, func(context.Context) error { ready = true; return nil }, nil)
	if !ready || err != nil || summary != (Summary{}) {
		t.Fatalf("idle shard ready=%t summary=%+v err=%v", ready, summary, err)
	}
}

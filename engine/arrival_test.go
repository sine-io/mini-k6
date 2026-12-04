package engine

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestArrivalFastAndSaturated(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		latency              time.Duration
		preallocated, maxVUs int64
		wantDrops            bool
	}{
		{"fast", 0, 2, 2, false},
		{"slow", 160 * time.Millisecond, 1, 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				time.Sleep(tt.latency)
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			opts := Options{URL: server.URL, Executor: "constant-arrival-rate", Rate: 20, TimeUnit: time.Second, Duration: time.Second, PreAllocatedVUs: tt.preallocated, MaxVUs: tt.maxVUs, MaxIterations: 100}
			var drops int64
			got, err := RunShard(t.Context(), opts, Shard{"0:1", "0,1"}, nil, func(b Batch) error {
				drops += b.DroppedIterations
				return nil
			})
			if err != nil || got.Iterations != requests.Load() || got.HTTPRequests != got.Iterations || got.FailedRequests != 0 || drops != got.DroppedIterations || (drops > 0) != tt.wantDrops {
				t.Fatalf("summary=%+v batches dropped=%d target=%d err=%v", got, drops, requests.Load(), err)
			}
			if observed := got.Iterations + drops; observed < 19 || observed > 21 {
				t.Errorf("observed %d arrival slots", observed)
			}
		})
	}
}

func TestArrivalGrowsVUAllocationAndCancels(t *testing.T) {
	var active atomic.Int64
	var started atomic.Int64
	grew := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		started.Add(1)
		if active.Add(1) == 2 {
			close(grew)
		}
		defer active.Add(-1)
		<-r.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	opts := Options{URL: server.URL, Executor: "constant-arrival-rate", Rate: 20, Duration: time.Minute, PreAllocatedVUs: 1, MaxVUs: 2, MaxIterations: 100}
	done := make(chan error, 1)
	go func() { _, err := Run(ctx, opts); done <- err }()
	select {
	case <-grew:
		cancel()
	case <-ctx.Done():
		t.Fatal("k6 did not acquire the second VU")
	}
	if err := <-done; !errors.Is(err, context.Canceled) || started.Load() != 2 {
		t.Fatalf("started=%d err=%v", started.Load(), err)
	}
}

func TestArrivalShardBudgetsAndNoWork(t *testing.T) {
	a, b := Shard{"0:1/2", "0,1/2,1"}, Shard{"1/2:1", "0,1/2,1"}
	opts := Options{URL: "http://127.0.0.1", Executor: "constant-arrival-rate", Rate: 4, Duration: time.Second, PreAllocatedVUs: 1, MaxVUs: 3, MaxIterations: 10}
	for i, shard := range []Shard{a, b} {
		vus, quota, err := AllocationFor(opts, shard)
		if err != nil || vus != []int64{2, 1}[i] || quota != []int64{7, 3}[i] {
			t.Fatalf("allocation=%d/%d, err=%v", vus, quota, err)
		}
		cap, err := ArrivalSlotLimit(opts, shard)
		if err != nil || cap != []int64{3, 2}[i] {
			t.Fatalf("slot limit=%d err=%v", cap, err)
		}
	}
	opts.MaxVUs = 0
	ready := false
	got, err := RunShard(t.Context(), opts, b, func(context.Context) error { ready = true; return nil }, nil)
	if err != nil || got != (Summary{}) || !ready {
		t.Fatalf("idle shard %+v ready=%v err=%v", got, ready, err)
	}
}

func TestArrivalRejectsUnrepresentableSchedules(t *testing.T) {
	for _, tt := range []struct {
		rate           int64
		unit, duration time.Duration
	}{
		{0, time.Second, time.Second},
		{2, time.Nanosecond, time.Second},
		{1, math.MaxInt64, time.Second},
		{1_000_001, time.Second, time.Second},
	} {
		if _, err := ArrivalSlots(tt.rate, tt.unit, tt.duration); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("accepted %+v", tt)
		}
	}
	if n, err := ArrivalSlots(2, 0, 1250*time.Millisecond); err != nil || n != 3 {
		t.Errorf("want 3 slots: %d %v", n, err)
	}
}

func TestArrivalSparseStripedDeadline(t *testing.T) {
	const sequence = "0,1/3,2/3,1"
	opts := Options{URL: "http://127.0.0.1", Executor: "constant-arrival-rate", Rate: 1, TimeUnit: 2_000_000 * time.Hour, Duration: time.Second, PreAllocatedVUs: 3, MaxVUs: 3, MaxIterations: 5}
	// On the first shard the initial tick is due now; preparing its next
	// (global index 3) would wrap. On the third shard the initial index 2 wraps.
	for _, segment := range []string{"0:1/3", "2/3:1"} {
		shard := Shard{segment, sequence}
		if _, _, err := AllocationFor(opts, shard); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("%s allocation error = %v", segment, err)
		}
		if _, err := ArrivalSlotLimit(opts, shard); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("%s slot limit error = %v", segment, err)
		}
		ready := false
		if _, err := RunShard(t.Context(), opts, shard, func(context.Context) error { ready = true; return nil }, nil); !errors.Is(err, ErrInvalidOptions) || ready {
			t.Fatalf("%s prepare=%v err=%v", segment, ready, err)
		}
	}
	// Global index 1 on the second shard is in the representable future and
	// this run stops before that tick. The full sequence only prepares index 1.
	for _, shard := range []Shard{{"1/3:2/3", sequence}, {"0:1", "0,1"}} {
		if _, _, err := AllocationFor(opts, shard); err != nil {
			t.Fatalf("%+v valid sparse schedule: %v", shard, err)
		}
	}
	if err := opts.checkArrivalTimer(nil); err != nil {
		t.Fatalf("unsharded sparse schedule: %v", err)
	}
}

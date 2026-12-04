package fleet

import (
	"errors"
	"math"
	"testing"

	"github.com/sine-io/mini-k6/engine"
)

func TestGlobalTotalsMergeSamplesAndIgnoreRetries(t *testing.T) {
	var all aggregate
	a, b := newStreamLedger(100), newStreamLedger(100)
	fast := engine.Batch{Iterations: 99, Requests: 99, RateSamples: 99, Durations: make([]float64, 99)}
	for i := range fast.Durations {
		fast.Durations[i] = 1
	}
	slow := engine.Batch{Iterations: 1, Requests: 1, Failures: 1, RateSamples: 1, Durations: []float64{100}}
	for _, d := range []struct {
		ledger *streamLedger
		batch  engine.Batch
	}{{&a, fast}, {&b, slow}, {&a, fast}, {&b, slow}} {
		if err := d.ledger.add(1, d.batch, &all); err != nil {
			t.Fatal(err)
		}
	}
	got := all.totals(false)
	if got.Iterations != 100 || got.Requests != 100 || got.Failures != 1 || got.RateSamples != 100 ||
		got.FailureRate == nil || *got.FailureRate != 0.01 || got.P95 == nil || *got.P95 != 1 {
		t.Fatalf("global result = %+v, want 1%% failed and a pooled p95 of 1 ms", got)
	}
	// k6 interpolates percentiles instead of using a nearest-rank percentile.
	var interpolated aggregate
	var l streamLedger
	if err := l.add(1, engine.Batch{Requests: 2, RateSamples: 1, Failures: 1, Durations: []float64{1, 101}}, &interpolated); err != nil {
		t.Fatal(err)
	}
	got = interpolated.totals(false)
	if got.P95 == nil || *got.P95 != 96 || got.FailureRate == nil || *got.FailureRate != 1 {
		t.Fatalf("want interpolated p95 of 96 and 1/1 evaluated samples failed, got %+v", got)
	}
}

func TestLedgerRepairsGapsAfterEndAndRejectsConflicts(t *testing.T) {
	var all aggregate
	l := newStreamLedger(2)
	b := engine.Batch{Requests: 1, RateSamples: 1, Durations: []float64{10}}
	if err := l.add(2, b, &all); err != nil {
		t.Fatal(err)
	}
	if err := l.end(1); err == nil {
		t.Fatal("accepted final sequence below received batch")
	}
	if err := l.end(2); err != nil {
		t.Fatal(err)
	}
	if l.complete() {
		t.Fatal("missing batch 1")
	}
	if err := l.end(3); err == nil {
		t.Fatal("accepted conflicting End")
	}
	if err := l.add(3, b, &all); err == nil {
		t.Fatal("accepted batch after final sequence")
	}
	b.Durations[0] = 20
	if err := l.add(2, b, &all); err == nil {
		t.Fatal("accepted conflicting duplicate")
	}
	if err := l.add(1, engine.Batch{Iterations: 1}, &all); err != nil {
		t.Fatal(err)
	}
	b.Durations[0] = 10
	if err := l.add(2, b, &all); err != nil {
		t.Fatal(err)
	}
	if err := l.end(2); err != nil {
		t.Fatal(err)
	}
	got := all.totals(false)
	if !l.complete() || got.Requests != 1 || got.Iterations != 1 || *got.P95 != 10 {
		t.Fatalf("repaired ledger complete=%t totals=%+v", l.complete(), got)
	}
}

func TestLedgerRejectsInvalidSamplesWithoutMutation(t *testing.T) {
	var all aggregate
	l := newStreamLedger(2)
	for _, bad := range []engine.Batch{
		{}, {Iterations: -1}, {Iterations: math.MaxInt64},
		{Requests: 2, Durations: []float64{1}}, {Requests: -1},
		{Requests: 1, RateSamples: 2, Durations: []float64{1}},
		{Requests: 1, RateSamples: 0, Failures: 1, Durations: []float64{1}},
		{Requests: 1, Durations: []float64{math.NaN()}},
		{Requests: 1, Durations: []float64{math.Inf(1)}},
		{Requests: 1, Durations: []float64{-1}},
	} {
		if err := l.add(1, bad, &all); err == nil {
			t.Fatalf("accepted invalid batch %+v", bad)
		}
	}
	b := engine.Batch{Iterations: 2, Requests: 2, Durations: []float64{0, 0}}
	for _, seq := range []int{0, -1, 5, math.MaxInt} {
		if err := l.add(seq, b, &all); err == nil {
			t.Fatalf("accepted seq %d", seq)
		}
	}
	if err := l.add(1, b, &all); err != nil {
		t.Fatal(err)
	}
	if err := l.add(1, b, &all); err != nil {
		t.Fatal("replay at budget", err)
	}
	if err := l.add(2, engine.Batch{Iterations: 1}, &all); err == nil {
		t.Fatal("exceeded iteration budget")
	}
	if err := l.add(2, engine.Batch{Requests: 1, Durations: []float64{0}}, &all); err == nil {
		t.Fatal("exceeded request budget")
	}
	if err := l.end(1); err != nil {
		t.Fatal(err)
	}
	got := all.totals(false)
	if !l.complete() || got.Iterations != 2 || got.Requests != 2 || got.FailureRate != nil || got.P95 == nil || *got.P95 != 0 {
		t.Fatalf("complete=%t totals=%+v", l.complete(), got)
	}
}

func TestEmptyShardAndEmptyTotals(t *testing.T) {
	var all aggregate
	l := newStreamLedger(0)
	if err := l.add(1, engine.Batch{Iterations: 1}, &all); err == nil {
		t.Fatal("zero-work shard accepted a batch")
	}
	if err := l.end(1); err == nil {
		t.Fatal("zero-work shard claimed data")
	}
	if err := l.end(0); err != nil {
		t.Fatal(err)
	}
	if !l.complete() {
		t.Fatal("empty shard not complete")
	}
	got := all.totals(false)
	if got.FailureRate != nil || got.P95 != nil || got.Requests != 0 {
		t.Fatalf("empty totals = %+v", got)
	}
}

func TestBatchAcknowledgmentRequiresDurableWrite(t *testing.T) {
	ledger := newStreamLedger(1)
	var total aggregate
	batch := engine.Batch{Iterations: 1, Requests: 1, RateSamples: 1, Durations: []float64{7}}
	failure := errors.New("database write failed")
	err := ledger.accept(1, batch, &total, func() error { return failure })
	if !errors.Is(err, failure) || ledger.requests != 0 || total.totals(false).P95 != nil {
		t.Fatalf("failed transaction changed metrics: %v %+v", err, total.totals(false))
	}
	writes := 0
	for range 2 {
		err := ledger.accept(1, batch, &total, func() error { writes++; return nil })
		if err != nil {
			t.Fatal(err)
		}
	}
	if writes != 1 || total.totals(false).Requests != 1 {
		t.Fatalf("writes=%d, totals=%+v", writes, total.totals(false))
	}
}

func TestArrivalLedgerDeduplicatesDropsAndBoundsSchedule(t *testing.T) {
	var all aggregate
	ledger := newStreamLedger(2)
	ledger.slotLimit = new(int64(6))
	dropped := engine.Batch{DroppedIterations: 5}
	for range 2 {
		if err := ledger.add(1, dropped, &all); err != nil {
			t.Fatal(err)
		}
	}
	if err := ledger.add(1, engine.Batch{DroppedIterations: 4}, &all); err == nil {
		t.Fatal("accepted conflicting replay")
	}
	if err := ledger.add(2, engine.Batch{DroppedIterations: -1}, &all); err == nil {
		t.Fatal("accepted negative drop counter")
	}
	if err := ledger.add(2, engine.Batch{DroppedIterations: 2}, &all); err == nil {
		t.Fatal("exceeded slot limit")
	}
	// A single additional arrival can have its completion delivered before its HTTP sample.
	if err := ledger.add(3, engine.Batch{Iterations: 1}, &all); err != nil {
		t.Fatal(err)
	}
	if err := ledger.add(2, engine.Batch{Requests: 1, Durations: []float64{4}}, &all); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []engine.Batch{{DroppedIterations: 1}, {Iterations: 1}, {Requests: 1, Durations: []float64{2}}} {
		if err := ledger.add(4, extra, &all); err == nil {
			t.Fatal("accepted work after six scheduled slots", extra)
		}
	}
	if err := ledger.end(3); err != nil || !ledger.complete() {
		t.Fatalf("invalid end: %v", err)
	}
	if got := all.totals(true); got.DroppedIterations == nil || *got.DroppedIterations != 5 || got.Iterations != 1 || got.Requests != 1 || ledger.dropped != 5 {
		t.Fatalf("unexpected totals %+v", got)
	}
}

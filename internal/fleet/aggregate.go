package fleet

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/metrics"
)

// All ledger and aggregate operations run under the controller's run-state lock.
type streamLedger struct {
	limit      *int64
	slotLimit  *int64
	dropped    int64
	batches    map[int][sha256.Size]byte
	highest    int
	ended      bool
	last       int
	iterations int64
	requests   int64
}

func newStreamLedger(expectedIterations int64) streamLedger {
	return streamLedger{limit: &expectedIterations}
}

func (l *streamLedger) budget() int64 {
	if l.limit == nil {
		return MaxIterations
	}
	return *l.limit
}

func (l *streamLedger) sequenceLimit() int64 {
	// A completed HTTP iteration can yield separate HTTP and completion batches.
	// Each dropped slot can also produce a batch by itself.
	limit := 2 * l.budget()
	if l.slotLimit != nil {
		limit += *l.slotLimit
	}
	return limit
}

// Every nonempty batch consumes at least one request, completed iteration or drop.
// Dropped slots consume no HTTP request budget.
func (l *streamLedger) add(seq int, b engine.Batch, all *aggregate) error {
	return l.accept(seq, b, all, nil)
}

// Persist a validated, previously unseen batch before acknowledging or applying it.
func (l *streamLedger) accept(seq int, b engine.Batch, all *aggregate, persist func() error) error {
	budget := l.budget()
	if seq < 1 || int64(seq) > l.sequenceLimit() || (l.ended && seq > l.last) {
		return fmt.Errorf("unexpected batch sequence %d", seq)
	}
	if b.DroppedIterations < 0 || (l.slotLimit == nil && b.DroppedIterations > 0) || b.Iterations < 0 || b.Iterations > budget || b.Requests < 0 || b.Requests > budget ||
		b.Failures < 0 || b.Failures > b.RateSamples || b.RateSamples > b.Requests ||
		int64(len(b.Durations)) != b.Requests || (b.Requests == 0 && b.Iterations == 0 && b.DroppedIterations == 0) {
		return fmt.Errorf("invalid counters or duration count in batch %d", seq)
	}
	for _, ms := range b.Durations {
		if math.IsNaN(ms) || math.IsInf(ms, 0) || ms < 0 || ms > float64(math.MaxInt64)/1e6 {
			return fmt.Errorf("invalid duration %v in batch %d", ms, seq)
		}
	}

	digest := batchDigest(b)
	if previous, ok := l.batches[seq]; ok {
		if previous != digest {
			return fmt.Errorf("conflicting replay of batch %d", seq)
		}
		return nil
	}
	if b.Iterations > budget-l.iterations || b.Requests > budget-l.requests ||
		b.Iterations > MaxIterations-int64(all.iterations.Value) || b.Requests > MaxIterations-int64(all.requests.Value) {
		return fmt.Errorf("batch %d exceeds run or shard budget", seq)
	}
	if l.slotLimit != nil {
		// One scheduled slot may be dropped or may produce both an HTTP sample
		// and a completion sample. Those two samples can arrive in either order.
		remaining := *l.slotLimit - l.dropped
		if b.DroppedIterations > remaining-max(l.iterations+b.Iterations, l.requests+b.Requests) {
			return fmt.Errorf("batch %d exceeds scheduled arrival slots", seq)
		}
	}
	if persist != nil {
		if err := persist(); err != nil {
			return err
		}
	}
	if l.batches == nil {
		l.batches = make(map[int][sha256.Size]byte)
	}
	l.batches[seq] = digest
	l.highest = max(l.highest, seq)
	l.iterations += b.Iterations
	l.requests += b.Requests
	l.dropped += b.DroppedIterations
	all.merge(b)
	return nil
}

// Keep a fixed-size receipt for replay checks; the Trend sink retains the raw
// durations once. Each field has a fixed width and durations occupy the tail.
func batchDigest(b engine.Batch) [sha256.Size]byte {
	data := make([]byte, 0, 8*(5+len(b.Durations)))
	for _, n := range [...]int64{b.Iterations, b.Requests, b.Failures, b.RateSamples, b.DroppedIterations} {
		data = binary.LittleEndian.AppendUint64(data, uint64(n))
	}
	for _, ms := range b.Durations {
		data = binary.LittleEndian.AppendUint64(data, math.Float64bits(math.Abs(ms)))
	}
	return sha256.Sum256(data)
}

func (l *streamLedger) end(last int) error {
	if last < l.highest || last < 0 || int64(last) > l.sequenceLimit() || (l.ended && last != l.last) {
		return fmt.Errorf("inconsistent final batch sequence %d", last)
	}
	l.last, l.ended = last, true
	return nil
}

func (l *streamLedger) complete() bool {
	return l.ended && len(l.batches) == l.last
}

type aggregate struct {
	dropped    metrics.CounterSink
	iterations metrics.CounterSink
	requests   metrics.CounterSink
	failures   metrics.RateSink
	durations  metrics.TrendSink
}

func (a *aggregate) merge(b engine.Batch) {
	a.dropped.Add(metrics.Sample{Value: float64(b.DroppedIterations)})
	a.iterations.Add(metrics.Sample{Value: float64(b.Iterations)})
	a.requests.Add(metrics.Sample{Value: float64(b.Requests)})
	a.failures.Trues += b.Failures
	a.failures.Total += b.RateSamples
	for _, ms := range b.Durations {
		a.durations.Add(metrics.Sample{Value: ms})
	}
}

func (a *aggregate) totals(includeDrops bool) Totals {
	t := Totals{
		Iterations: int64(a.iterations.Value), Requests: int64(a.requests.Value),
		Failures: a.failures.Trues, RateSamples: a.failures.Total,
	}
	if includeDrops {
		t.DroppedIterations = new(int64(a.dropped.Value))
	}
	if !a.failures.IsEmpty() {
		rate := a.failures.Format(0)["rate"]
		t.FailureRate = &rate
	}
	if !a.durations.IsEmpty() {
		p95 := a.durations.P(0.95)
		t.P95 = &p95
	}
	return t
}

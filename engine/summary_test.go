package engine

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/metrics"
)

func TestSummaryHTTPDurationPercentile(t *testing.T) {
	builtin := metrics.RegisterBuiltinMetrics(metrics.NewRegistry())
	samples := make(chan metrics.SampleContainer, 100)
	for ms := 100; ms >= 1; ms-- {
		samples <- metrics.Sample{
			TimeSeries: metrics.TimeSeries{Metric: builtin.HTTPReqDuration},
			Value:      float64(ms),
		}
	}
	close(samples)
	got := summarize(samples, builtin, nil)
	if want := 95050 * time.Microsecond; got.HTTPDurationP95 != want {
		t.Errorf("p95 = %v, want %v", got.HTTPDurationP95, want)
	}
}

func TestOptionsRejectUnrepresentableSizes(t *testing.T) {
	for _, o := range []Options{
		{URL: "http://localhost:65536", VUs: 1, Iterations: 1},
		{URL: "http://localhost", VUs: math.MaxInt64, Iterations: math.MaxInt64},
	} {
		if _, err := o.k6Options(); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("options %+v: got %v, want ErrInvalidOptions", o, err)
		}
	}
}

func TestDroppedSamplesReachSummaryAndDropOnlyBatches(t *testing.T) {
	builtin := metrics.RegisterBuiltinMetrics(metrics.NewRegistry())
	samples := make(chan metrics.SampleContainer, 2)
	for _, n := range []float64{batchSize, 3} {
		samples <- metrics.Sample{TimeSeries: metrics.TimeSeries{Metric: builtin.DroppedIterations}, Value: n}
	}
	close(samples)
	var batches []Batch
	stream := &batchStream{reportDrops: true, lastFlush: time.Now(), observe: func(b Batch) error { batches = append(batches, b); return nil }}
	summary := summarize(samples, builtin, stream)
	if summary.DroppedIterations != batchSize+3 || summary.HTTPRequests != 0 || len(batches) != 2 ||
		batches[0].DroppedIterations != batchSize || batches[1].DroppedIterations != 3 {
		t.Fatalf("summary=%+v, batches=%+v", summary, batches)
	}
}

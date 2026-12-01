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

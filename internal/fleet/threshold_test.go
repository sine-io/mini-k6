package fleet

import (
	"slices"
	"strings"
	"testing"

	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/metrics"
)

func TestThresholdsUsePooledSinksAndStableOrder(t *testing.T) {
	input := map[string][]string{
		metrics.HTTPReqFailedName:   {"rate<=0.01", "rate<0.01"},
		metrics.HTTPReqDurationName: {"p(100)==101", "p(0)==1", "p(95)<=1"},
	}
	rules, err := compileThresholds(input)
	if err != nil {
		t.Fatal(err)
	}
	if input[metrics.HTTPReqDurationName][0] != "p(100)==101" {
		t.Fatal("compilation reordered caller's expressions")
	}
	var all aggregate
	fast := make([]float64, 99)
	for i := range fast {
		fast[i] = 1
	}
	all.merge(engine.Batch{Requests: 99, RateSamples: 99, Durations: fast})
	all.merge(engine.Batch{Requests: 1, RateSamples: 1, Failures: 1, Durations: []float64{101}})
	want := []ThresholdResult{
		{metrics.HTTPReqDurationName, "p(0)==1", "passed"},
		{metrics.HTTPReqDurationName, "p(100)==101", "passed"},
		{metrics.HTTPReqDurationName, "p(95)<=1", "passed"},
		{metrics.HTTPReqFailedName, "rate<0.01", "failed"},
		{metrics.HTTPReqFailedName, "rate<=0.01", "passed"},
	}
	if got := evaluateThresholds(rules, &all, true); !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for _, r := range evaluateThresholds(rules, &all, false) {
		if r.Status != "not_evaluated" {
			t.Errorf("incomplete run reused a final result: %+v", r)
		}
	}
}

func TestThresholdsUseOnlyObservedMetric(t *testing.T) {
	rules, err := compileThresholds(map[string][]string{
		metrics.HTTPReqFailedName:   {"rate<1"},
		metrics.HTTPReqDurationName: {"p(95)==96"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var all aggregate
	for _, r := range evaluateThresholds(rules, &all, true) {
		if r.Status != "not_evaluated" {
			t.Errorf("empty metric produced a threshold verdict: %+v", r)
		}
	}
	all.merge(engine.Batch{Requests: 2, Durations: []float64{1, 101}})
	want := []ThresholdResult{
		{metrics.HTTPReqDurationName, "p(95)==96", "passed"},
		{metrics.HTTPReqFailedName, "rate<1", "not_evaluated"},
	}
	if got := evaluateThresholds(rules, &all, true); !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestInvalidThresholdsFailDuringCompilation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		expressions []string
	}{
		{"http_reqs", []string{"count>0"}},
		{"http_req_duration{status:200}", []string{"avg<5"}},
		{metrics.HTTPReqDurationName, nil},
		{metrics.HTTPReqDurationName, []string{"rate<1"}},
		{metrics.HTTPReqFailedName, []string{"avg<1"}},
		{metrics.HTTPReqDurationName, []string{""}},
		{metrics.HTTPReqDurationName, []string{"p<5"}},
		{metrics.HTTPReqDurationName, []string{"p(-0.1)<5"}},
		{metrics.HTTPReqDurationName, []string{"p(100.001)<5"}},
		{metrics.HTTPReqDurationName, []string{"p(NaN)<5"}},
		{metrics.HTTPReqDurationName, []string{"p(+Inf)<5"}},
		{metrics.HTTPReqDurationName, []string{"p(-Inf)<5"}},
		{metrics.HTTPReqFailedName, []string{"rate<NaN"}},
		{metrics.HTTPReqFailedName, []string{"rate!= -Infinity"}},
		{metrics.HTTPReqDurationName, []string{"p(99) <= +Inf"}},
		{metrics.HTTPReqDurationName, []string{strings.Repeat(" ", maxThresholdExpressionBytes+1)}},
		{metrics.HTTPReqFailedName, make([]string, maxThresholdExpressions+1)},
	} {
		if _, err := compileThresholds(map[string][]string{tc.name: tc.expressions}); err == nil {
			t.Errorf("accepted metric %s with expressions %q", tc.name, tc.expressions)
		}
	}
	if rules, err := compileThresholds(nil); err != nil || len(rules) != 0 {
		t.Errorf("empty plan thresholds = %v, %v", rules, err)
	}
}

func TestDropCountThresholdUsesZeroAndRequiresCompletedRun(t *testing.T) {
	rules, err := compileThresholds(map[string][]string{metrics.DroppedIterationsName: {"count==0"}})
	if err != nil {
		t.Fatal(err)
	}
	var all aggregate
	status := func(completed bool) string { return evaluateThresholds(rules, &all, completed)[0].Status }
	if got := status(true); got != "passed" {
		t.Fatal("zero drops:", got)
	}
	all.merge(engine.Batch{DroppedIterations: 2})
	if got := status(true); got != "failed" {
		t.Fatal("two drops:", got)
	}
	if got := status(false); got != "not_evaluated" {
		t.Fatal("partial run:", got)
	}
	if _, err := compileThresholds(map[string][]string{metrics.DroppedIterationsName: {"rate<1"}}); err == nil {
		t.Fatal("accepted unsupported elapsed-time threshold")
	}
}

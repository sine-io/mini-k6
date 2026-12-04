package fleet

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/sine-io/mini-k6/metrics"
)

// ThresholdResult records the final assessment of one global metric expression.
type ThresholdResult struct {
	Metric     string `json:"metric"`
	Expression string `json:"expression"`
	Status     string `json:"status"`
}

type thresholdRule struct {
	metric string
	checks metrics.Thresholds
}

const maxThresholdExpressions = 64
const maxThresholdExpressionBytes = 256

func compileThresholds(rules map[string][]string) ([]thresholdRule, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	registry := metrics.NewRegistry()
	metrics.RegisterBuiltinMetrics(registry)
	var compiled []thresholdRule
	total := 0
	for _, name := range slices.Sorted(maps.Keys(rules)) {
		if name != metrics.HTTPReqDurationName && name != metrics.HTTPReqFailedName && name != metrics.DroppedIterationsName {
			return nil, fmt.Errorf("unsupported global threshold metric %q", name)
		}
		expressions := rules[name]
		if len(expressions) == 0 {
			return nil, fmt.Errorf("no threshold expressions for %s", name)
		}
		if len(expressions) > maxThresholdExpressions-total {
			return nil, fmt.Errorf("at most %d threshold expressions are allowed", maxThresholdExpressions)
		}
		for _, src := range expressions {
			if name == metrics.DroppedIterationsName && !strings.HasPrefix(strings.TrimSpace(src), "count") {
				return nil, fmt.Errorf("%s supports count thresholds", name)
			}
			if len(src) > maxThresholdExpressionBytes {
				return nil, fmt.Errorf("threshold expression exceeds %d bytes for %s", maxThresholdExpressionBytes, name)
			}
			// k6 parses the limit as float64 and accepts NaN/Inf. Fleet rules
			// require a finite limit; k6 still parses and type-checks the rule.
			operatorEnd := strings.LastIndexAny(src, "<>=!")
			value, _ := strconv.ParseFloat(strings.TrimSpace(src[operatorEnd+1:]), 64)
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return nil, fmt.Errorf("threshold limit must be finite for %s: %q", name, src)
			}
			if operatorStart := strings.IndexAny(src, "<>=!"); operatorStart >= 0 && strings.TrimSpace(src[:operatorStart]) == "p" {
				return nil, fmt.Errorf("threshold percentile requires p(number) for %s: %q", name, src)
			}
		}
		expressions = slices.Clone(expressions)
		slices.Sort(expressions)
		checks := metrics.NewThresholds(expressions)
		if err := checks.Parse(); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if err := checks.Validate(name, registry); err != nil {
			return nil, err
		}
		compiled = append(compiled, thresholdRule{metric: name, checks: checks})
		total += len(expressions)
	}
	return compiled, nil
}

// Called under the controller lock: the upstream evaluator updates LastFailed
// for each expression, and percentile evaluation may sort the raw trend samples.
func evaluateThresholds(rules []thresholdRule, all *aggregate, completed bool) []ThresholdResult {
	var results []ThresholdResult
	for i := range rules {
		rule := &rules[i]
		var sink metrics.Sink = &all.durations
		switch rule.metric {
		case metrics.HTTPReqFailedName:
			sink = &all.failures
		case metrics.DroppedIterationsName:
			sink = &all.dropped
		}
		// Zero missed slots is a measured count once all arrival streams complete.
		evaluated := completed && (rule.metric == metrics.DroppedIterationsName || !sink.IsEmpty())
		if evaluated {
			// Supported aggregations are independent of elapsed run duration.
			_, err := rule.checks.Run(sink, 0)
			evaluated = err == nil
		}
		for _, check := range rule.checks.Thresholds {
			status := "not_evaluated"
			if evaluated {
				status = "passed"
				if check.LastFailed {
					status = "failed"
				}
			}
			results = append(results, ThresholdResult{Metric: rule.metric, Expression: check.Source, Status: status})
		}
	}
	return results
}

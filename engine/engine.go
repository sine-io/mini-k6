// Package engine runs a compiled HTTP GET scenario using the k6 scheduler.
package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"
	"gopkg.in/guregu/null.v3"

	"github.com/sine-io/mini-k6/internal/execution"
	"github.com/sine-io/mini-k6/internal/execution/local"
	"github.com/sine-io/mini-k6/lib"
	"github.com/sine-io/mini-k6/lib/executor"
	"github.com/sine-io/mini-k6/metrics"
)

// ErrInvalidOptions identifies an invalid target or workload.
var ErrInvalidOptions = errors.New("invalid options")

// Options sets the target and the total iterations shared by all VUs.
type Options struct {
	URL        string
	VUs        int64
	Iterations int64
}

// Summary contains all observations received before a run ended.
type Summary struct {
	Iterations      int64
	HTTPRequests    int64
	FailedRequests  int64
	HTTPDurationP95 time.Duration
}

func (o Options) k6Options() (lib.Options, error) {
	target, err := url.Parse(o.URL)
	if err != nil || target.Hostname() == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return lib.Options{}, fmt.Errorf("%w: target must be an absolute HTTP or HTTPS URL with a hostname", ErrInvalidOptions)
	}

	if port := target.Port(); port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return lib.Options{}, fmt.Errorf("%w: URL port must be in the range 0–65535", ErrInvalidOptions)
		}
	}

	scenario, err := sharedScenario(o.VUs, o.Iterations)
	if err != nil {
		return lib.Options{}, err
	}
	return lib.Options{
		Scenarios:    lib.ScenarioConfigs{lib.DefaultScenarioName: scenario},
		SystemTags:   &metrics.DefaultSystemTagSet,
		MaxRedirects: null.IntFrom(10),
		Batch:        null.IntFrom(20),
		BatchPerHost: null.IntFrom(6),
		UserAgent:    null.StringFrom("mini-k6"),
	}, nil
}

func sharedScenario(vus, iterations int64) (executor.SharedIterationsConfig, error) {
	// The scheduler allocates a buffered channel of two-word VU interfaces.
	const vuSlotBytes = 2 * (strconv.IntSize / 8)
	if vus > math.MaxInt/vuSlotBytes {
		return executor.SharedIterationsConfig{}, fmt.Errorf("%w: VU pool size overflows the platform address space", ErrInvalidOptions)
	}
	scenario := executor.NewSharedIterationsConfig(lib.DefaultScenarioName)
	scenario.VUs = null.IntFrom(vus)
	scenario.Iterations = null.IntFrom(iterations)
	if err := errors.Join(scenario.Validate()...); err != nil {
		return executor.SharedIterationsConfig{}, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	return scenario, nil
}

// Run executes the scenario and returns the observed metrics, including partial
// results if ctx is canceled or the executor reaches its time limit.
func Run(ctx context.Context, opts Options) (Summary, error) {
	return run(ctx, opts, nil, nil, nil)
}

func run(ctx context.Context, opts Options, shard *Shard, ready func(context.Context) error, observe func(Batch) error) (Summary, error) {
	options, err := opts.k6Options()
	if err != nil {
		return Summary{}, err
	}
	if err := ctx.Err(); err != nil {
		return Summary{}, err
	}

	expected := opts.Iterations
	if shard != nil {
		segment, sequence, tuple, err := shard.parse(opts.VUs)
		if err != nil {
			return Summary{}, err
		}
		options.ExecutionSegment, options.ExecutionSegmentSequence = segment, sequence
		options.MaxRedirects = null.IntFrom(0)
		cfg := options.Scenarios[lib.DefaultScenarioName].(executor.SharedIterationsConfig)
		expected = cfg.GetIterations(tuple)
	}

	registry := metrics.NewRegistry()
	pre := &lib.TestPreInitState{
		Logger:         logrus.New(),
		Registry:       registry,
		BuiltinMetrics: metrics.RegisterBuiltinMetrics(registry),
	}
	runner, err := newRunner(opts.URL, pre, options)
	if err != nil {
		return Summary{}, err
	}
	scheduler, err := execution.NewScheduler(&lib.TestRunState{
		TestPreInitState: pre,
		Options:          options,
		Runner:           runner,
		RunTags:          registry.RootTagSet(),
	}, local.NewController())
	if err != nil {
		return Summary{}, err
	}

	samples := make(chan metrics.SampleContainer, 1000)
	runCtx, abort := execution.NewTestRunContext(ctx, pre.Logger)
	defer abort(context.Canceled)
	var stream *batchStream
	if observe != nil {
		stream = &batchStream{observe: observe, abort: abort, lastFlush: time.Now()}
	}
	result := make(chan Summary, 1)
	go func() { result <- summarize(samples, pre.BuiltinMetrics, stream) }()
	stopVUEmission, err := scheduler.Init(runCtx, samples)
	if err == nil {
		if ready != nil {
			err = ready(runCtx)
		}
		if err == nil {
			err = scheduler.Run(ctx, runCtx, samples)
		}
		stopVUEmission()
	}
	// Init stops its own metric emitter on error. All producers have now exited.
	close(samples)
	summary := <-result
	if stream != nil && stream.err != nil {
		return summary, stream.err
	}
	if err != nil {
		return summary, err
	}
	if err := ctx.Err(); err != nil {
		return summary, err
	}
	if summary.Iterations != expected {
		return summary, fmt.Errorf("run incomplete: completed %d of %d iterations", summary.Iterations, expected)
	}
	return summary, nil
}

func summarize(samples <-chan metrics.SampleContainer, builtin *metrics.BuiltinMetrics, stream *batchStream) Summary {
	for batch := range samples {
		values := batch.GetSamples()
		for _, s := range values {
			switch s.Metric {
			case builtin.Iterations, builtin.HTTPReqs, builtin.HTTPReqFailed, builtin.HTTPReqDuration:
				s.Metric.Sink.Add(s)
			}
		}
		if stream != nil {
			stream.add(values, builtin)
		}
	}
	if stream != nil {
		stream.flush()
	}
	return Summary{
		Iterations:      int64(builtin.Iterations.Sink.(*metrics.CounterSink).Value),
		HTTPRequests:    int64(builtin.HTTPReqs.Sink.(*metrics.CounterSink).Value),
		FailedRequests:  builtin.HTTPReqFailed.Sink.(*metrics.RateSink).Trues,
		HTTPDurationP95: metrics.ToD(builtin.HTTPReqDuration.Sink.(*metrics.TrendSink).P(0.95)),
	}
}

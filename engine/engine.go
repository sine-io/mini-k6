// Package engine runs pure Go HTTP scenarios using the k6 scheduler.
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
	"github.com/sine-io/mini-k6/lib/types"
	"github.com/sine-io/mini-k6/metrics"
)

// ErrInvalidOptions identifies an invalid target or workload.
var ErrInvalidOptions = errors.New("invalid options")

// Options sets a local HTTP request and its k6 workload. An empty Executor
// selects shared-iterations. For constant-vus, Duration is the active period
// and MaxIterations caps admitted iterations across the complete run.
type Options struct {
	URL           string
	VUs           int64
	Iterations    int64
	Executor      string
	Duration      time.Duration
	MaxIterations int64
	Request       Request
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

	scenario, err := o.scenario()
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

func (o Options) scenario() (lib.ExecutorConfig, error) {
	// The scheduler allocates a buffered channel of two-word VU interfaces.
	const vuSlotBytes = 2 * (strconv.IntSize / 8)
	if o.VUs > math.MaxInt/vuSlotBytes {
		return nil, fmt.Errorf("%w: VU pool size overflows the platform address space", ErrInvalidOptions)
	}
	var cfg lib.ExecutorConfig
	switch o.Executor {
	case "", "shared-iterations":
		if o.Duration != 0 || o.MaxIterations != 0 {
			return nil, fmt.Errorf("%w: duration and max iterations apply only to constant-vus", ErrInvalidOptions)
		}
		sc := executor.NewSharedIterationsConfig(lib.DefaultScenarioName)
		sc.VUs = null.IntFrom(o.VUs)
		sc.Iterations = null.IntFrom(o.Iterations)
		cfg = sc
	case "constant-vus":
		if o.Iterations != 0 || o.MaxIterations < o.VUs {
			return nil, fmt.Errorf("%w: constant-vus requires a request budget of at least the number of VUs and no fixed iteration count", ErrInvalidOptions)
		}
		sc := executor.NewConstantVUsConfig(lib.DefaultScenarioName)
		if o.Duration > math.MaxInt64-sc.GetGracefulStop() {
			return nil, fmt.Errorf("%w: duration plus graceful stop overflows", ErrInvalidOptions)
		}
		sc.VUs = null.IntFrom(o.VUs)
		sc.Duration = types.NullDurationFrom(o.Duration)
		cfg = sc
	default:
		return nil, fmt.Errorf("%w: unknown executor %q", ErrInvalidOptions, o.Executor)
	}
	if err := errors.Join(cfg.Validate()...); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	return cfg, nil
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

	count := opts.Iterations
	timed := opts.Executor == "constant-vus"
	if timed {
		count = opts.MaxIterations
	}
	if shard != nil || timed {
		options.MaxRedirects = null.IntFrom(0)
	}
	if shard != nil {
		segment, sequence, tuple, err := shard.parse(opts.VUs)
		if err != nil {
			return Summary{}, err
		}
		options.ExecutionSegment, options.ExecutionSegmentSequence = segment, sequence
		_, count = allocate(opts.VUs, count, tuple)
	}

	registry := metrics.NewRegistry()
	pre := &lib.TestPreInitState{
		Logger:         logrus.New(),
		Registry:       registry,
		BuiltinMetrics: metrics.RegisterBuiltinMetrics(registry),
	}
	runner, err := newRunner(opts.URL, pre, options, opts.Request)
	if err != nil {
		return Summary{}, err
	}
	if timed {
		runner.budget = newRequestBudget(count)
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
	if timed {
		interrupted := scheduler.GetState().GetPartialIterationCount()
		if interrupted > 0 || summary.HTTPRequests != summary.Iterations {
			return summary, fmt.Errorf("run incomplete: %d interrupted iterations, %d HTTP requests and %d completed iterations",
				interrupted, summary.HTTPRequests, summary.Iterations)
		}
	} else if summary.Iterations != count {
		return summary, fmt.Errorf("run incomplete: completed %d of %d iterations", summary.Iterations, count)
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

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
// selects shared-iterations. For timed workloads, Duration is the active period
// and MaxIterations caps admitted iterations across the complete run.
type Options struct {
	URL             string
	VUs             int64
	Iterations      int64
	Executor        string
	Duration        time.Duration
	MaxIterations   int64
	Rate            int64
	TimeUnit        time.Duration
	PreAllocatedVUs int64
	MaxVUs          int64
	Request         Request
}

// Summary contains all observations received before a run ended.
type Summary struct {
	DroppedIterations int64
	Iterations        int64
	HTTPRequests      int64
	FailedRequests    int64
	HTTPDurationP95   time.Duration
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

// ArrivalSlots returns the number of global start slots before the duration
// deadline. k6 calculates a nanosecond timer period from the reciprocal rate.
func ArrivalSlots(rate int64, timeUnit, duration time.Duration) (int64, error) {
	if timeUnit == 0 {
		timeUnit = time.Second
	}
	if rate <= 0 || timeUnit < 0 || duration <= 0 || rate > int64(timeUnit) {
		return 0, fmt.Errorf("%w: positive rate, time unit and duration with at least 1ns between arrivals are required", ErrInvalidOptions)
	}
	period := executor.ArrivalInterval(rate, timeUnit)
	if period <= 0 {
		return 0, fmt.Errorf("%w: arrival period overflows the k6 timer", ErrInvalidOptions)
	}
	slots := int64((duration-1)/period) + 1
	if slots > 1_000_000 {
		return 0, fmt.Errorf("%w: arrival schedule exceeds 1000000 slots", ErrInvalidOptions)
	}
	return slots, nil
}

func (o Options) vuLimit() int64 {
	if o.Executor == "constant-arrival-rate" {
		if o.MaxVUs == 0 {
			return o.PreAllocatedVUs
		}
		return o.MaxVUs
	}
	return o.VUs
}

func (o Options) timed() bool {
	return o.Executor == "constant-arrival-rate" || o.Executor == "constant-vus"
}

func (o Options) countLimit() int64 {
	if o.timed() {
		return o.MaxIterations
	}
	return o.Iterations
}

func (o Options) scenario() (lib.ExecutorConfig, error) {
	// The scheduler allocates a buffered channel of two-word VU interfaces.
	const vuSlotBytes = 2 * (strconv.IntSize / 8)
	if o.vuLimit() > math.MaxInt/vuSlotBytes {
		return nil, fmt.Errorf("%w: VU pool size overflows the platform address space", ErrInvalidOptions)
	}
	if o.Executor != "constant-arrival-rate" && (o.Rate != 0 || o.TimeUnit != 0 || o.MaxVUs != 0 || o.PreAllocatedVUs != 0) {
		return nil, fmt.Errorf("%w: arrival parameters require constant-arrival-rate", ErrInvalidOptions)
	}
	var cfg lib.ExecutorConfig
	switch o.Executor {
	case "", "shared-iterations":
		if o.Duration != 0 || o.MaxIterations != 0 {
			return nil, fmt.Errorf("%w: duration and max iterations require a timed executor", ErrInvalidOptions)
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
		sc.VUs = null.IntFrom(o.VUs)
		sc.Duration = types.NullDurationFrom(o.Duration)
		cfg = sc
	case "constant-arrival-rate":
		if o.Iterations != 0 || o.VUs != 0 || o.PreAllocatedVUs <= 0 || o.MaxIterations <= 0 {
			return nil, fmt.Errorf("%w: constant-arrival-rate requires positive preallocated VUs and request budget; iterations and vus must be omitted", ErrInvalidOptions)
		}
		if _, err := ArrivalSlots(o.Rate, o.TimeUnit, o.Duration); err != nil {
			return nil, err
		}
		sc := executor.NewConstantArrivalRateConfig(lib.DefaultScenarioName)
		sc.Rate = null.IntFrom(o.Rate)
		if o.TimeUnit != 0 {
			sc.TimeUnit = types.NullDurationFrom(o.TimeUnit)
		}
		sc.Duration = types.NullDurationFrom(o.Duration)
		sc.PreAllocatedVUs = null.IntFrom(o.PreAllocatedVUs)
		sc.MaxVUs = null.IntFrom(o.vuLimit())
		cfg = sc
	default:
		return nil, fmt.Errorf("%w: unknown executor %q", ErrInvalidOptions, o.Executor)
	}
	if o.Duration > math.MaxInt64-cfg.GetGracefulStop() {
		return nil, fmt.Errorf("%w: duration plus graceful stop overflows", ErrInvalidOptions)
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

	count := opts.countLimit()
	timed := opts.timed()
	if shard != nil || timed {
		options.MaxRedirects = null.IntFrom(0)
	}
	var tuple *lib.ExecutionTuple
	if shard != nil {
		options.ExecutionSegment, options.ExecutionSegmentSequence, tuple, err = shard.parse(opts.vuLimit())
		if err != nil {
			return Summary{}, err
		}
		_, count = allocate(opts.vuLimit(), count, tuple)
	}
	if err := opts.checkArrivalTimer(tuple); err != nil {
		return Summary{}, err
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
		stream = &batchStream{reportDrops: opts.Executor == "constant-arrival-rate", observe: observe, abort: abort, lastFlush: time.Now()}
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
			case builtin.DroppedIterations, builtin.Iterations, builtin.HTTPReqs, builtin.HTTPReqFailed, builtin.HTTPReqDuration:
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
		DroppedIterations: int64(builtin.DroppedIterations.Sink.(*metrics.CounterSink).Value),
		Iterations:        int64(builtin.Iterations.Sink.(*metrics.CounterSink).Value),
		HTTPRequests:      int64(builtin.HTTPReqs.Sink.(*metrics.CounterSink).Value),
		FailedRequests:    builtin.HTTPReqFailed.Sink.(*metrics.RateSink).Trues,
		HTTPDurationP95:   metrics.ToD(builtin.HTTPReqDuration.Sink.(*metrics.TrendSink).P(0.95)),
	}
}

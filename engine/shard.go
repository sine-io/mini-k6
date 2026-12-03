package engine

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	"gopkg.in/guregu/null.v3"

	"github.com/sine-io/mini-k6/lib"
	"github.com/sine-io/mini-k6/lib/executor"
	"github.com/sine-io/mini-k6/metrics"
)

// Shard is one segment of the complete execution sequence shared by all nodes.
type Shard struct {
	Segment  string `json:"segment"`
	Sequence string `json:"sequence"`
}

// Batch carries increments since the preceding batch and the original k6 durations in milliseconds.
type Batch struct {
	Iterations  int64     `json:"iterations"`
	Requests    int64     `json:"requests"`
	Failures    int64     `json:"failures"`
	RateSamples int64     `json:"rate_samples"`
	Durations   []float64 `json:"durations_ms"`
}

// Allocation returns the shard's VUs and iterations using k6's shared-iterations resegmentation.
func Allocation(vus, iterations int64, shard Shard) (localVUs, localIterations int64, err error) {
	return AllocationFor(Options{VUs: vus, Iterations: iterations}, shard)
}

// AllocationFor returns the VU allocation and either the assigned shared
// iterations or the local hard cap on iterations for constant-vus.
func AllocationFor(opts Options, shard Shard) (localVUs, localIterations int64, err error) {
	if _, err := opts.scenario(); err != nil {
		return 0, 0, err
	}
	_, _, tuple, err := shard.parse(opts.VUs)
	if err != nil {
		return 0, 0, err
	}
	count := opts.Iterations
	if opts.Executor == "constant-vus" {
		count = opts.MaxIterations
	}
	localVUs, localIterations = allocate(opts.VUs, count, tuple)
	return localVUs, localIterations, nil
}

func allocate(vus, iterations int64, tuple *lib.ExecutionTuple) (int64, int64) {
	// Resegment the budget on exactly those nodes that receive VUs. Both
	// constant-vus and shared-iterations scale their VUs through the same tuple.
	cfg := executor.SharedIterationsConfig{VUs: null.IntFrom(vus), Iterations: null.IntFrom(iterations)}
	return cfg.GetVUs(tuple), cfg.GetIterations(tuple)
}

func (shard Shard) parse(vus int64) (*lib.ExecutionSegment, *lib.ExecutionSegmentSequence, *lib.ExecutionTuple, error) {
	if shard.Segment == "" || shard.Sequence == "" {
		return nil, nil, nil, fmt.Errorf("%w: segment and full sequence are required", ErrInvalidOptions)
	}
	// The native parser accepts exponents, and its striping table allocates one slot
	// per common-denominator unit. Bound both before handling a wire assignment.
	if len(shard.Segment) > 128 || len(shard.Sequence) > 4096 || strings.Count(shard.Sequence, ",") > 128 ||
		strings.Trim(shard.Segment+shard.Sequence, "0123456789/.,:%") != "" {
		return nil, nil, nil, fmt.Errorf("%w: unsupported shard fraction or sequence size", ErrInvalidOptions)
	}
	segment, err := lib.NewExecutionSegmentFromString(shard.Segment)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: invalid segment: %v", ErrInvalidOptions, err)
	}
	sequence, err := lib.NewExecutionSegmentSequenceFromString(shard.Sequence)
	if err != nil || !sequence.IsFull() {
		return nil, nil, nil, fmt.Errorf("%w: invalid or incomplete execution sequence", ErrInvalidOptions)
	}
	const maxStripeSlots = 4096
	lcd := big.NewInt(1)
	one := big.NewRat(1, 1)
	for _, part := range sequence {
		denom := part.CopyScaleRat(one).Denom()
		gcd := new(big.Int).GCD(nil, nil, lcd, denom)
		lcd.Quo(lcd, gcd)
		lcd.Mul(lcd, denom)
		if !lcd.IsInt64() || lcd.Int64() > maxStripeSlots {
			return nil, nil, nil, fmt.Errorf("%w: execution sequence needs more than %d stripe slots", ErrInvalidOptions, maxStripeSlots)
		}
	}
	if vus%lcd.Int64() != 0 && vus > maxStripeSlots {
		return nil, nil, nil, fmt.Errorf("%w: rescaling %d VUs exceeds the shard stripe budget", ErrInvalidOptions, vus)
	}
	tuple, err := lib.NewExecutionTuple(segment, &sequence)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: %v", ErrInvalidOptions, err)
	}
	return segment, &sequence, tuple, nil
}

// RunShard initializes VUs, calls ready to await the start signal and runs the assigned share.
// The target is supplied locally; HTTP redirects are disabled. observe receives batches serially.
// Returning an error from either callback prevents or stops the run and returns the error to its caller.
func RunShard(ctx context.Context, opts Options, shard Shard, ready func(context.Context) error, observe func(Batch) error) (Summary, error) {
	return run(ctx, opts, &shard, ready, observe)
}

// The single consumer forwards whole k6 sample containers. Each HTTP trail holds its
// request count, status judgment and duration. Iteration completion arrives separately.
type batchStream struct {
	observe   func(Batch) error
	abort     func(error)
	pending   Batch
	lastFlush time.Time
	err       error
}

const batchSize = 128

func (s *batchStream) add(values []metrics.Sample, builtin *metrics.BuiltinMetrics) {
	if s.err != nil {
		return
	}
	for _, v := range values {
		switch v.Metric {
		case builtin.Iterations:
			s.pending.Iterations += int64(v.Value)
		case builtin.HTTPReqs:
			s.pending.Requests += int64(v.Value)
		case builtin.HTTPReqFailed:
			s.pending.RateSamples++
			if v.Value != 0 {
				s.pending.Failures++
			}
		case builtin.HTTPReqDuration:
			if v.Value < 0 || math.IsNaN(v.Value) || math.IsInf(v.Value, 0) {
				s.err = fmt.Errorf("invalid HTTP duration in shard sample: %g ms", v.Value)
				s.abort(s.err)
				return
			}
			s.pending.Durations = append(s.pending.Durations, v.Value)
		}
	}
	// The scheduler also emits VU samples once a second between requests.
	if s.pending.Iterations >= batchSize || len(s.pending.Durations) >= batchSize || time.Since(s.lastFlush) >= time.Second {
		s.flush()
	}
}

func (s *batchStream) flush() {
	if s.err != nil || (s.pending.Iterations == 0 && s.pending.Requests == 0) {
		return
	}
	if err := s.observe(s.pending); err != nil {
		s.err = err
		s.abort(err)
	}
	s.pending = Batch{}
	s.lastFlush = time.Now()
}

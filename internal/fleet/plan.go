package fleet

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/metrics"
)

const arrivalExecutor = "constant-arrival-rate"

func (p Plan) timed() bool { return p.Executor == "constant-vus" || p.Executor == arrivalExecutor }

func (p Plan) maxVUs() int64 {
	if p.Executor == arrivalExecutor {
		return p.MaxVUs
	}
	return p.VUs
}

// normalize has already parsed and canonicalized durations for this plan.
func (p Plan) engineOptions() engine.Options {
	duration, _ := time.ParseDuration(p.Duration)
	unit, _ := time.ParseDuration(p.TimeUnit)
	return engine.Options{Executor: p.Executor, VUs: p.VUs, Iterations: p.Iterations, Duration: duration, MaxIterations: p.MaxIterations,
		Rate: p.Rate, TimeUnit: unit, PreAllocatedVUs: p.PreAllocatedVUs, MaxVUs: p.MaxVUs}
}

func (p Plan) validCounts(iterations, requests int64, expected *int64) bool {
	return iterations == requests && (p.timed() || (expected != nil && iterations == *expected))
}

func (p *Plan) normalize() error {
	if p.Executor == "" {
		p.Executor = "shared-iterations"
	}
	if p.Scenario == "" {
		p.Scenario = "default"
	}
	if !validScenarioLabel(p.Scenario) || (p.ScenarioVersion != "" && !validScenarioLabel(p.ScenarioVersion)) {
		return errors.New("invalid scenario name or version")
	}
	if p.Executor == arrivalExecutor {
		if p.MaxVUs == 0 {
			p.MaxVUs = p.PreAllocatedVUs
		}
		if p.VUs != 0 || p.PreAllocatedVUs < 1 || p.PreAllocatedVUs > p.MaxVUs || p.MaxVUs > MaxVUs {
			return fmt.Errorf("constant-arrival-rate requires 1 <= pre_allocated_vus <= max_vus <= %d and no vus", MaxVUs)
		}
		if p.TimeUnit == "" {
			p.TimeUnit = "1s"
		}
		unit, err := time.ParseDuration(p.TimeUnit)
		if err != nil || unit <= 0 {
			return errors.New("time_unit must be a positive duration")
		}
		p.TimeUnit = unit.String()
	} else {
		if p.VUs < 1 || p.VUs > MaxVUs {
			return fmt.Errorf("global VUs must be in 1..%d", MaxVUs)
		}
		if p.Rate != 0 || p.TimeUnit != "" || p.PreAllocatedVUs != 0 || p.MaxVUs != 0 {
			return errors.New("rate, time_unit, pre_allocated_vus and max_vus are only valid with constant-arrival-rate")
		}
		if _, ok := p.Thresholds[metrics.DroppedIterationsName]; ok {
			return errors.New("dropped_iterations threshold requires constant-arrival-rate")
		}
	}
	switch p.Executor {
	case "shared-iterations":
		if p.Iterations < p.VUs || p.Iterations > MaxIterations || p.Duration != "" || p.MaxIterations != 0 {
			return errors.New("shared-iterations requires an iteration count between VUs and 1000000")
		}
	case "constant-vus", arrivalExecutor:
		duration, err := time.ParseDuration(p.Duration)
		if err != nil || duration < time.Second || duration > maxPlanDuration {
			return fmt.Errorf("%s duration must be between 1s and 10m", p.Executor)
		}
		p.Duration = duration.String()
		if p.Iterations != 0 || p.MaxIterations < 0 || p.MaxIterations > MaxIterations {
			return fmt.Errorf("%s requires a duration and accepts a positive request ceiling up to %d", p.Executor, MaxIterations)
		}
		if p.Executor == arrivalExecutor {
			unit, _ := time.ParseDuration(p.TimeUnit)
			slots, err := engine.ArrivalSlots(p.Rate, unit, duration)
			if err != nil {
				return err
			}
			if p.MaxIterations == 0 {
				// k6 can admit one last iteration at the duration boundary.
				p.MaxIterations = min(int64(MaxIterations), slots+1)
			}
		} else if p.MaxIterations != 0 && p.MaxIterations < p.VUs {
			return errors.New("constant-vus request ceiling must cover all VUs")
		}
	default:
		return errors.New("unknown executor")
	}
	return nil
}

func validDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// Old workers only understand shared GET. Supply that capability to the
// planner while keeping their prepare command in its original wire format.
func (p *Poll) normalizeCapabilities() error {
	if p.Version != Protocol {
		return errors.New("incompatible worker version")
	}
	if p.Target != "" && !validDigest(p.Target) {
		return errors.New("invalid default target fingerprint")
	}
	if len(p.Executors) == 0 && len(p.Scenarios) == 0 && p.Target != "" {
		p.Executors = []string{"shared-iterations"}
		p.Scenarios = map[string]ScenarioInfo{"default": {Version: "1", Fingerprint: p.Target}}
		return nil
	}
	if len(p.Scenarios) == 0 || len(p.Scenarios) > 64 || len(p.Executors) == 0 || len(p.Executors) > 3 || p.MaxVUs <= 0 || p.MaxIterations <= 0 {
		return errors.New("invalid worker scenarios, executors or budgets")
	}
	for _, executor := range p.Executors {
		if executor != "shared-iterations" && executor != "constant-vus" && executor != arrivalExecutor {
			return errors.New("unknown worker executor")
		}
	}
	if slices.Contains(p.Executors, "constant-vus") || slices.Contains(p.Executors, arrivalExecutor) {
		if d, err := time.ParseDuration(p.MaxDuration); err != nil || d < time.Second {
			return errors.New("invalid worker duration limit")
		}
	}
	for name, info := range p.Scenarios {
		if !validScenarioLabel(name) || !validScenarioLabel(info.Version) || !validDigest(info.Fingerprint) {
			return errors.New("invalid worker scenario metadata")
		}
	}
	if p.Target != "" {
		if p.Scenarios["default"] != (ScenarioInfo{Version: "1", Fingerprint: p.Target}) {
			return errors.New("inconsistent default scenario")
		}
	} else if _, ok := p.Scenarios["default"]; ok {
		return errors.New("default scenario requires a target fingerprint")
	}
	return nil
}

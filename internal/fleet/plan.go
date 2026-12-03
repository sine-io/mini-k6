package fleet

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"
)

func (p Plan) timed() bool { return p.Executor == "constant-vus" }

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
	if p.VUs < 1 || p.VUs > MaxVUs {
		return fmt.Errorf("global VUs must be in 1..%d", MaxVUs)
	}
	switch p.Executor {
	case "shared-iterations":
		if p.Iterations < p.VUs || p.Iterations > MaxIterations || p.Duration != "" || p.MaxIterations != 0 {
			return errors.New("shared-iterations requires an iteration count between VUs and 1000000")
		}
	case "constant-vus":
		duration, err := time.ParseDuration(p.Duration)
		if err != nil || duration < time.Second || duration > maxPlanDuration {
			return errors.New("constant-vus duration must be between 1s and 10m")
		}
		if p.Iterations != 0 || (p.MaxIterations != 0 && (p.MaxIterations < p.VUs || p.MaxIterations > MaxIterations)) {
			return errors.New("constant-vus accepts a request ceiling between VUs and 1000000 and no iteration target")
		}
		p.Duration = duration.String()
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
	if len(p.Scenarios) == 0 || len(p.Scenarios) > 64 || len(p.Executors) == 0 || len(p.Executors) > 2 || p.MaxVUs <= 0 || p.MaxIterations <= 0 {
		return errors.New("invalid worker scenarios, executors or budgets")
	}
	for _, executor := range p.Executors {
		if executor != "shared-iterations" && executor != "constant-vus" {
			return errors.New("unknown worker executor")
		}
	}
	if slices.Contains(p.Executors, "constant-vus") {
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

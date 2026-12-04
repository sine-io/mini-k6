// Package loadflags parses load model flags shared by the two command-line clients.
package loadflags

import (
	"flag"
	"fmt"
	"time"
)

type Flags struct {
	Executor                       string
	VUs, Iterations, MaxIterations int64
	Rate, PreAllocatedVUs, MaxVUs  int64
	TimeUnit, Duration             time.Duration
}

func (p *Flags) Register(fs *flag.FlagSet, defaultBudget int64) {
	fs.StringVar(&p.Executor, "executor", "", "shared-iterations (default), constant-vus, or constant-arrival-rate")
	fs.Int64Var(&p.VUs, "vus", 1, "global VU count for shared-iterations or constant-vus")
	fs.Int64Var(&p.Iterations, "iterations", 1, "total shared iterations")
	fs.DurationVar(&p.Duration, "duration", 0, "duration of a timed workload")
	fs.Int64Var(&p.MaxIterations, "max-iterations", defaultBudget, "maximum admitted iterations for a timed workload")
	fs.Int64Var(&p.Rate, "rate", 0, "target iteration starts per time unit for constant-arrival-rate")
	fs.DurationVar(&p.TimeUnit, "time-unit", time.Second, "time unit for the arrival rate")
	fs.Int64Var(&p.PreAllocatedVUs, "pre-allocated-vus", 0, "initial global VU allocation for constant-arrival-rate")
	fs.Int64Var(&p.MaxVUs, "max-vus", 0, "global arrival-rate VU ceiling (defaults to pre-allocated-vus)")
}

// Resolve removes flags' defaults that do not apply to the selected model,
// while rejecting an explicit option belonging to another model.
func (p *Flags) Resolve(fs *flag.FlagSet) error {
	arrival := p.Executor == "constant-arrival-rate"
	timed := arrival || p.Executor == "constant-vus"
	if !timed && p.Executor != "" && p.Executor != "shared-iterations" {
		return fmt.Errorf("unknown executor %q", p.Executor)
	}
	var err error
	fs.Visit(func(f *flag.Flag) {
		var allowed = true
		switch f.Name {
		case "iterations":
			allowed = !timed
		case "vus":
			allowed = !arrival
		case "duration", "max-iterations":
			allowed = timed
		case "rate", "time-unit", "pre-allocated-vus", "max-vus":
			allowed = arrival
		}
		if !allowed {
			err = fmt.Errorf("--%s is incompatible with the selected executor", f.Name)
		} else if f.Name == "max-vus" && p.MaxVUs < 1 {
			err = fmt.Errorf("--max-vus must be positive")
		}
	})
	if err != nil {
		return err
	}
	if timed {
		p.Iterations = 0
	} else {
		p.MaxIterations = 0
	}
	if arrival {
		p.VUs = 0
		if p.MaxVUs == 0 {
			p.MaxVUs = p.PreAllocatedVUs
		}
		if p.Rate <= 0 || p.TimeUnit <= 0 || p.PreAllocatedVUs <= 0 || p.MaxVUs < p.PreAllocatedVUs {
			return fmt.Errorf("constant-arrival-rate requires a positive rate, time unit and pre-allocated VUs, with max VUs at least pre-allocated VUs")
		}
	} else {
		p.TimeUnit = 0
	}
	return nil
}

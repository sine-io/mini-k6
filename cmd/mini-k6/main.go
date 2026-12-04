package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/sine-io/mini-k6/cmd/internal/loadflags"
	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/metrics"
)

const usage = "usage: mini-k6 run --url URL [--executor shared-iterations|constant-vus|constant-arrival-rate] [load flags]; use mini-k6 run --help for flags"

type report struct {
	Rate              int64    `json:"rate,omitempty"`
	TimeUnit          string   `json:"time_unit,omitempty"`
	DroppedIterations int64    `json:"dropped_iterations"`
	Status            string   `json:"status"`
	Iterations        int64    `json:"iterations"`
	HTTPRequests      int64    `json:"http_reqs"`
	FailedRequests    int64    `json:"failed_requests"`
	HTTPFailureRate   *float64 `json:"http_req_failed"`
	HTTPDurationP95MS *float64 `json:"http_req_duration_p95_ms"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprintln(stdout, usage)
		return 0
	}
	if len(args) == 0 || args[0] != "run" {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	var workload loadflags.Flags
	flags := flag.NewFlagSet("mini-k6 run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	target := flags.String("url", "", "HTTP(S) URL to request")
	workload.Register(flags, 10_000)
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}

	if err := workload.Resolve(flags); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	opts := engine.Options{
		URL: *target, Executor: workload.Executor, VUs: workload.VUs, Iterations: workload.Iterations,
		Duration: workload.Duration, MaxIterations: workload.MaxIterations, Rate: workload.Rate,
		TimeUnit: workload.TimeUnit, PreAllocatedVUs: workload.PreAllocatedVUs, MaxVUs: workload.MaxVUs,
	}
	summary, err := engine.Run(ctx, opts)
	if errors.Is(err, engine.ErrInvalidOptions) {
		fmt.Fprintln(stderr, err)
		return 2
	}
	result := report{
		Status:            "completed",
		Iterations:        summary.Iterations,
		DroppedIterations: summary.DroppedIterations,
		HTTPRequests:      summary.HTTPRequests,
		FailedRequests:    summary.FailedRequests,
	}
	if workload.TimeUnit > 0 {
		result.Rate, result.TimeUnit = workload.Rate, workload.TimeUnit.String()
	}
	if summary.HTTPRequests > 0 {
		rate := float64(summary.FailedRequests) / float64(summary.HTTPRequests)
		p95 := metrics.D(summary.HTTPDurationP95)
		result.HTTPFailureRate = &rate
		result.HTTPDurationP95MS = &p95
	}
	code := 0
	if err != nil {
		fmt.Fprintln(stderr, err)
		result.Status = "failed"
		code = 1
		if errors.Is(err, context.Canceled) {
			result.Status = "canceled"
			code = 130
		}
	}
	if err := json.NewEncoder(stdout).Encode(result); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return code
}

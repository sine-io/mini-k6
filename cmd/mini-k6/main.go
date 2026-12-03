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

	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/metrics"
)

const usage = "usage: mini-k6 run --url URL [--vus N] [--iterations N | --executor constant-vus --duration D [--max-iterations N]]"

type report struct {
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
	var opts engine.Options
	flags := flag.NewFlagSet("mini-k6 run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&opts.URL, "url", "", "HTTP(S) URL to request")
	flags.Int64Var(&opts.VUs, "vus", 1, "number of concurrent virtual users")
	flags.StringVar(&opts.Executor, "executor", "shared-iterations", "shared-iterations or constant-vus")
	iterations := flags.Int64("iterations", 1, "total shared iterations")
	flags.DurationVar(&opts.Duration, "duration", 0, "active duration for constant-vus")
	budget := flags.Int64("max-iterations", 10_000, "maximum requests for constant-vus")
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

	timed := opts.Executor == "constant-vus"
	var invalidFlag string
	flags.Visit(func(f *flag.Flag) {
		if (timed && f.Name == "iterations") || (!timed && (f.Name == "max-iterations" || f.Name == "duration")) {
			invalidFlag = f.Name
		}
	})
	if invalidFlag != "" {
		fmt.Fprintf(stderr, "--%s is incompatible with executor %s\n", invalidFlag, opts.Executor)
		return 2
	}
	if timed {
		opts.MaxIterations = *budget
	} else {
		opts.Iterations = *iterations
	}

	summary, err := engine.Run(ctx, opts)
	if errors.Is(err, engine.ErrInvalidOptions) {
		fmt.Fprintln(stderr, err)
		return 2
	}
	result := report{
		Status:         "completed",
		Iterations:     summary.Iterations,
		HTTPRequests:   summary.HTTPRequests,
		FailedRequests: summary.FailedRequests,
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

package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sine-io/mini-k6/internal/fleet"
)

func main() {
	var cfg fleet.WorkerConfig
	flag.StringVar(&cfg.Sun, "sun", "http://127.0.0.1:9080", "sun origin (HTTPS across machines)")
	flag.StringVar(&cfg.Node, "node", "", "registered node name")
	flag.StringVar(&cfg.Target, "target", "", "locally approved HTTP(S) test endpoint")
	flag.StringVar(&cfg.ScenariosFile, "scenarios", "", "JSON file of locally approved named HTTP requests")
	flag.DurationVar(&cfg.MaxDuration, "max-duration", fleet.DefaultMaxDuration, "maximum constant-vus duration per run")
	flag.Int64Var(&cfg.MaxVUs, "max-vus", 4, "local VU budget per shard")
	flag.Int64Var(&cfg.MaxIterations, "max-iterations", 10000, "local iteration budget per shard")
	flag.DurationVar(&cfg.PollInterval, "poll", 250*time.Millisecond, "control polling interval")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	cfg.Token = os.Getenv("MINIK6_TOKEN")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := fleet.RunWorker(ctx, cfg); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

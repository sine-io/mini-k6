package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sine-io/mini-k6/internal/fleet"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: sun serve|run|status|cancel [flags]")
	}
	action := args[0]
	flags := flag.NewFlagSet("sun "+action, flag.ContinueOnError)
	if action == "serve" {
		return serve(ctx, flags, args[1:])
	}
	var id, nodes string
	var plan fleet.Plan
	sun := flags.String("sun", "http://127.0.0.1:9080", "sun origin")
	switch action {
	case "run":
		flags.Func("threshold", "global metric=expression (repeatable)", func(value string) error {
			metric, expression, ok := strings.Cut(value, "=")
			if !ok || metric == "" || expression == "" {
				return errors.New("expected metric=expression")
			}
			if plan.Thresholds == nil {
				plan.Thresholds = map[string][]string{}
			}
			plan.Thresholds[metric] = append(plan.Thresholds[metric], expression)
			return nil
		})
		flags.StringVar(&nodes, "nodes", "", "comma-separated registered nodes")
		flags.StringVar(&plan.Executor, "executor", "", "load model: shared-iterations (default) or constant-vus")
		flags.StringVar(&plan.Scenario, "scenario", "", "HTTP scenario configured on every selected worker (default: worker target)")
		flags.StringVar(&plan.ScenarioVersion, "scenario-version", "", "required version of the named HTTP scenario")
		flags.Int64Var(&plan.VUs, "vus", 1, "global VU count")
		flags.Int64Var(&plan.Iterations, "iterations", 1, "global iteration count for shared-iterations")
		flags.StringVar(&plan.Duration, "duration", "", "constant-vus run duration, e.g. 30s or 2m")
		flags.Int64Var(&plan.MaxIterations, "max-iterations", 0, "global iteration ceiling for constant-vus (default: coordinator selects)")
	case "status", "cancel":
		flags.StringVar(&id, "id", "", "run ID")
	default:
		return errors.New("usage: sun serve|run|status|cancel [flags]")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	if action == "run" {
		if plan.Executor == "constant-vus" {
			var iterationsSet bool
			flags.Visit(func(f *flag.Flag) { iterationsSet = iterationsSet || f.Name == "iterations" })
			if iterationsSet {
				return errors.New("--iterations applies to shared-iterations; use --duration with constant-vus")
			}
			plan.Iterations = 0
		}
		if nodes == "" {
			return errors.New("--nodes is required")
		}
		for _, node := range strings.Split(nodes, ",") {
			plan.Nodes = append(plan.Nodes, strings.TrimSpace(node))
		}
	}
	report, err := fleet.AdminRequest(ctx, *sun, os.Getenv("MINIK6_TOKEN"), action, id, plan)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}

func serve(ctx context.Context, flags *flag.FlagSet, args []string) error {
	listen := flags.String("listen", "127.0.0.1:9080", "control listen address")
	dbPath := flags.String("db", "mini-k6.db", "SQLite run history path")
	file := flags.String("credentials", "", "JSON with admin token and worker name/token map")
	cert := flags.String("tls-cert", "", "PEM server certificate")
	key := flags.String("tls-key", "", "PEM server private key")
	lease := flags.Duration("lease", 10*time.Second, "time without a heartbeat before marking a node lost")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return err
	}
	if (*cert == "") != (*key == "") || (*cert == "" && !fleet.LoopbackHost(host)) {
		return errors.New("non-loopback listeners require --tls-cert and --tls-key")
	}
	if *lease < time.Second || *lease > 10*time.Minute {
		return errors.New("--lease must be between 1s and 10m")
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		return fmt.Errorf("read --credentials: %w", err)
	}
	var creds struct {
		Admin   string            `json:"admin"`
		Workers map[string]string `json:"workers"`
	}
	if err = json.Unmarshal(data, &creds); err != nil {
		return err
	}
	if strings.TrimSpace(creds.Admin) == "" || len(creds.Workers) == 0 {
		return errors.New("credentials require admin and workers")
	}
	used := map[string]bool{creds.Admin: true}
	for node, token := range creds.Workers {
		if strings.TrimSpace(node) == "" || strings.TrimSpace(token) == "" || used[token] {
			return errors.New("each named node needs a distinct nonempty token")
		}
		used[token] = true
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	store, err := fleet.OpenStore(*dbPath)
	if err != nil {
		return err
	}
	defer store.Close()
	server := http.Server{Addr: *listen, Handler: fleet.NewPersistentController(creds.Admin, creds.Workers, *lease, store),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	stopped := make(chan struct{})
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		select {
		case <-ctx.Done():
			drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Shutdown(drain); err != nil {
				_ = server.Close()
			}
		case <-stopped:
		}
	}()
	defer func() { close(stopped); <-shutdownDone }()
	fmt.Fprintln(os.Stderr, "sun listening on", listener.Addr())
	if *cert != "" {
		err = server.ServeTLS(listener, *cert, *key)
	} else {
		err = server.Serve(listener)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

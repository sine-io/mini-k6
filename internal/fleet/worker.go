package fleet

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sine-io/mini-k6/engine"
)

const DefaultMaxDuration = 10 * time.Minute

var (
	errLeaseExpired = errors.New("controller lease expired")
	errRunCanceled  = errors.New("controller canceled the run")
)

type workerRun struct {
	id          string
	cancel      context.CancelCauseFunc
	start       chan struct{}
	done        chan error
	ready       atomic.Bool
	released    bool
	expiry      time.Time
	serverLease time.Duration
}

// RunWorker registers a worker session and executes at most one finite shard at a time.
func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	if strings.TrimSpace(cfg.Node) == "" || cfg.MaxVUs < 1 || cfg.MaxIterations < 1 || cfg.PollInterval <= 0 {
		return errors.New("node ID, positive local budgets and poll interval are required")
	}
	if cfg.MaxDuration == 0 {
		cfg.MaxDuration = DefaultMaxDuration
	}
	if cfg.MaxDuration < time.Second {
		return errors.New("maximum constant-vus duration must be at least 1s")
	}
	scenarios, err := loadWorkerScenarios(cfg.Target, cfg.ScenariosFile)
	if err != nil {
		return err
	}
	api, err := newClient(cfg.Sun, cfg.Token)
	if err != nil {
		return err
	}
	session, err := uuid.NewRandom()
	if err != nil {
		return err
	}
	node := Poll{
		Identity:  Identity{Node: cfg.Node, Session: session.String()},
		Version:   Protocol,
		Executors: []string{"shared-iterations", "constant-vus"},
		Scenarios: make(map[string]ScenarioInfo, len(scenarios)),
		MaxVUs:    cfg.MaxVUs, MaxIterations: cfg.MaxIterations, MaxDuration: cfg.MaxDuration.String(),
	}
	for name, scenario := range scenarios {
		node.Scenarios[name] = scenario.info
	}
	if s, ok := scenarios["default"]; ok {
		node.Target = s.info.Fingerprint
	}
	workerCtx, stop := context.WithCancel(ctx)
	seen := make(map[string]bool)
	var active *workerRun
	defer func() {
		stop()
		if active != nil {
			active.cancel(context.Canceled)
			<-active.done
		}
	}()

	for ctx.Err() == nil {
		poll := node
		pollCtx := workerCtx
		cancelPoll := func() {}
		if active != nil {
			select {
			case err := <-active.done:
				lease := active.serverLease
				active = nil
				if err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					var response *HTTPError
					if errors.As(err, &response) && (response.Status == http.StatusForbidden || response.Status == http.StatusUnauthorized) {
						return err
					}
					// A finite reporting retry window has been exhausted. Stop renewing
					// this run's lease so sun can mark it incomplete, then register again.
					log.Printf("terminal record not acknowledged; pausing heartbeats for %s: %v", lease, err)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(lease):
					}
				}
			default:
				poll.RunID = active.id
				poll.Ready = active.ready.Load()
				if time.Now().Before(active.expiry) {
					pollCtx, cancelPoll = context.WithDeadline(workerCtx, active.expiry)
				} else {
					active.cancel(errLeaseExpired)
				}
			}
		}

		var cmd Command
		sent := time.Now()
		err := api.call(pollCtx, http.MethodPost, "/v1/poll", poll, &cmd)
		cancelPoll()
		if active != nil && !time.Now().Before(active.expiry) {
			active.cancel(errLeaseExpired)
		}
		if err == nil {
			// A slow reply cannot extend the last known lease beyond its expiry.
			serverLease := time.Duration(min(cmd.LeaseMillis, int64(600_000))) * time.Millisecond
			expiry := sent.Add(min(serverLease, 30*time.Second))
			validLease := cmd.LeaseMillis > 0 && cmd.LeaseMillis <= 600_000 && time.Now().Before(expiry)
			switch {
			case active == nil && validLease && cmd.Action == "prepare" && cmd.RunID != "" && len(cmd.RunID) <= 128 && !seen[cmd.RunID]:
				seen[cmd.RunID] = true
				taskCtx, cancel := context.WithCancelCause(workerCtx)
				active = &workerRun{
					id: cmd.RunID, cancel: cancel, start: make(chan struct{}),
					done: make(chan error, 1), expiry: expiry, serverLease: serverLease,
				}
				identity := node.Identity
				identity.RunID = cmd.RunID
				go active.execute(taskCtx, workerCtx, api, cfg, scenarios, identity, cmd)
			case active != nil && cmd.RunID == active.id:
				switch cmd.Action {
				case "cancel":
					active.cancel(errRunCanceled)
				case "start", "prepare", "wait":
					if validLease {
						active.expiry = expiry
						active.serverLease = serverLease
						if cmd.Action == "start" && active.ready.Load() && !active.released {
							active.released = true
							close(active.start)
						}
					} else {
						active.cancel(errLeaseExpired)
					}
				}
			}
		} else if workerPermanentError(err) {
			return fmt.Errorf("poll controller: %w", err)
		}

		delay := cfg.PollInterval
		if active != nil {
			if left := time.Until(active.expiry); left > 0 {
				delay = min(delay, max(time.Millisecond, left/2))
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

func workerPermanentError(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.Status >= 400 && httpErr.Status < 500 &&
		httpErr.Status != http.StatusRequestTimeout && httpErr.Status != http.StatusTooManyRequests
}

// sendRecord retries the same immutable record (including its sequence number) on lost replies.
// Both the total retry window and each HTTP attempt are bounded.
func sendRecord(ctx context.Context, api *client, path string, record any) error {
	window, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		reqCtx, stop := context.WithTimeout(window, time.Second)
		err = api.call(reqCtx, http.MethodPost, path, record, nil)
		stop()
		if err == nil || workerPermanentError(err) {
			return err
		}
		select {
		case <-window.Done():
			return fmt.Errorf("%s: %w", path, err)
		case <-time.After(time.Duration(1<<attempt) * 35 * time.Millisecond):
		}
	}
	return fmt.Errorf("%s: %w", path, err)
}

func (w *workerRun) execute(ctx, reportCtx context.Context, api *client, cfg WorkerConfig, scenarios map[string]workerScenario, id Identity, cmd Command) {
	defer w.cancel(context.Canceled)
	end := End{Identity: id}
	ready := func(ctx context.Context) error {
		w.ready.Store(true)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.start:
			if err := ctx.Err(); err != nil {
				return err
			}
			end.StartedAt = time.Now().UTC()
			return nil
		}
	}
	observe := func(batch engine.Batch) error {
		end.LastSeq++
		record := Delivery{Identity: id, Seq: end.LastSeq, Batch: batch}
		return sendRecord(reportCtx, api, "/v1/batch", record)
	}

	opts, err := workerLoadOptions(cfg, cmd)
	if err == nil {
		var scenario workerScenario
		scenario, err = resolveWorkerScenario(scenarios, cmd)
		if err == nil {
			opts.URL, opts.Request = scenario.url, scenario.request
			_, err = engine.RunShard(ctx, opts, cmd.Shard, ready, observe)
		}
	}
	end.Status = "completed"
	if cause := context.Cause(ctx); cause != nil {
		end.Status, end.Error = "failed", ctx.Err().Error()
		switch {
		case errors.Is(cause, errLeaseExpired):
			end.Error = errLeaseExpired.Error()
		case errors.Is(cause, errRunCanceled):
			end.Status, end.Error = "canceled", errRunCanceled.Error()
		case errors.Is(cause, context.Canceled):
			end.Status = "canceled"
		}
	} else if err != nil {
		end.Status = "failed"
		end.Error = err.Error()
	}
	w.done <- sendRecord(reportCtx, api, "/v1/end", end)
}

func workerLoadOptions(cfg WorkerConfig, cmd Command) (engine.Options, error) {
	opts := engine.Options{VUs: cmd.VUs, Iterations: cmd.Iterations, Executor: cmd.Executor, MaxIterations: cmd.MaxIterations}
	if cmd.VUs <= 0 || cmd.VUs > MaxVUs {
		return opts, errors.New("invalid global VU count")
	}
	switch cmd.Executor {
	case "", "shared-iterations":
		if cmd.Iterations < cmd.VUs || cmd.Iterations > MaxIterations || cmd.Duration != "" || cmd.MaxIterations != 0 {
			return opts, errors.New("invalid global shared-iterations workload")
		}
	case "constant-vus":
		duration, err := time.ParseDuration(cmd.Duration)
		if err != nil || duration < time.Second || duration > cfg.MaxDuration {
			return opts, errors.New("duration is invalid or exceeds worker duration limit")
		}
		if cmd.Iterations != 0 || cmd.MaxIterations < 1 || cmd.MaxIterations > MaxIterations {
			return opts, errors.New("invalid global constant-vus workload")
		}
		opts.Duration = duration
	default:
		return opts, errors.New("unsupported executor")
	}
	vus, iterations, err := engine.AllocationFor(opts, cmd.Shard)
	if err != nil {
		return opts, err
	}
	if vus > cfg.MaxVUs || iterations > cfg.MaxIterations {
		return opts, fmt.Errorf("shard requires %d VUs and %d iterations, local limits are %d and %d",
			vus, iterations, cfg.MaxVUs, cfg.MaxIterations)
	}
	return opts, nil
}

package fleet

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sine-io/mini-k6/engine"
)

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
	target, err := url.Parse(cfg.Target)
	if err != nil || target.Hostname() == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return errors.New("worker target must be a local operator-selected absolute HTTP(S) URL")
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
		Identity: Identity{Node: cfg.Node, Session: session.String()},
		Version:  Protocol,
		Target:   fmt.Sprintf("%x", sha256.Sum256([]byte(cfg.Target))),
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
				go active.execute(taskCtx, workerCtx, api, cfg, identity, cmd)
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

func (w *workerRun) execute(ctx, reportCtx context.Context, api *client, cfg WorkerConfig, id Identity, cmd Command) {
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

	err := checkWorkerBudget(cfg, cmd)
	if err == nil {
		opts := engine.Options{URL: cfg.Target, VUs: cmd.VUs, Iterations: cmd.Iterations}
		_, err = engine.RunShard(ctx, opts, cmd.Shard, ready, observe)
	}
	end.Status = "completed"
	if cause := context.Cause(ctx); cause != nil {
		end.Status = "failed"
		if errors.Is(cause, errRunCanceled) || errors.Is(cause, context.Canceled) {
			end.Status = "canceled"
		}
		end.Error = cause.Error()
	} else if err != nil {
		end.Status = "failed"
		end.Error = err.Error()
	}
	w.done <- sendRecord(reportCtx, api, "/v1/end", end)
}

func checkWorkerBudget(cfg WorkerConfig, cmd Command) error {
	if cmd.VUs <= 0 || cmd.VUs > MaxVUs || cmd.Iterations < cmd.VUs || cmd.Iterations > MaxIterations {
		return errors.New("invalid global workload budget")
	}
	vus, iterations, err := engine.Allocation(cmd.VUs, cmd.Iterations, cmd.Shard)
	if err != nil {
		return err
	}
	if vus > cfg.MaxVUs || iterations > cfg.MaxIterations {
		return fmt.Errorf("shard requires %d VUs and %d iterations, local limits are %d and %d",
			vus, iterations, cfg.MaxVUs, cfg.MaxIterations)
	}
	return nil
}

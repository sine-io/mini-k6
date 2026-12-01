package fleet

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sine-io/mini-k6/engine"
	"github.com/sine-io/mini-k6/lib"
)

// Controller keeps one active run and the preceding run for reports and retried acknowledgments.
type Controller struct {
	mux               *http.ServeMux
	admin             string
	tokens            map[string]string
	lease             time.Duration
	now               func() time.Time
	mu                sync.Mutex
	members           map[string]registration
	current, previous *fleetRun
}

type registration struct {
	session, version, target string
	lastSeen                 time.Time
}

type fleetRun struct {
	id               string
	plan             Plan
	nodes            map[string]*assignedNode
	all              aggregate
	status, stopping string
	stopAt           time.Time
	finished         bool
}

type assignedNode struct {
	session                    string
	shard                      engine.Shard
	expected                   int64
	ledger                     streamLedger
	dispatched, ready, started bool
	lost, failure              string
	end                        *End
	endedAt                    time.Time
}

func NewController(admin string, workers map[string]string, lease time.Duration) *Controller {
	c := &Controller{admin: admin, tokens: make(map[string]string), lease: lease, now: time.Now,
		members: make(map[string]registration), mux: http.NewServeMux()}
	for node, token := range workers {
		c.tokens[node] = token
	}
	c.mux.HandleFunc("POST /v1/poll", workerEndpoint(c, func(v Poll) Identity { return v.Identity }, c.poll))
	c.mux.HandleFunc("POST /v1/batch", workerEndpoint(c, func(v Delivery) Identity { return v.Identity }, c.batch))
	c.mux.HandleFunc("POST /v1/end", workerEndpoint(c, func(v End) Identity { return v.Identity }, c.end))
	c.mux.HandleFunc("POST /v1/runs", c.submit)
	c.mux.HandleFunc("GET /v1/runs/{id}", c.report)
	c.mux.HandleFunc("POST /v1/runs/{id}/cancel", c.report)
	return c
}

func (c *Controller) ServeHTTP(w http.ResponseWriter, r *http.Request) { c.mux.ServeHTTP(w, r) }

func authorized(r *http.Request, token string) bool {
	value, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	provided, expected := sha256.Sum256([]byte(value)), sha256.Sum256([]byte(token))
	return ok && token != "" && subtle.ConstantTimeCompare(provided[:], expected[:]) == 1
}

func readMessage(w http.ResponseWriter, r *http.Request, dest any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil || dec.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid JSON message", http.StatusBadRequest)
		return false
	}
	return true
}

func workerEndpoint[T any](c *Controller, identity func(T) Identity, apply func(T, time.Time) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var v T
		if !readMessage(w, r, &v) {
			return
		}
		id := identity(v)
		if !authorized(r, c.tokens[id.Node]) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if id.Session == "" || len(id.Session) > 128 {
			http.Error(w, "invalid session", http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		now := c.now()
		c.advance(now)
		reply, err := apply(v, now)
		c.advance(now)
		c.mu.Unlock()
		writeResponse(w, reply, err)
	}
}

func writeResponse(w http.ResponseWriter, value any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if value == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func (c *Controller) submit(w http.ResponseWriter, r *http.Request) {
	if !authorized(r, c.admin) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var plan Plan
	if !readMessage(w, r, &plan) {
		return
	}
	if len(plan.Nodes) == 0 || len(plan.Nodes) > len(c.tokens) || plan.VUs < 1 || plan.VUs > MaxVUs ||
		plan.Iterations < plan.VUs || plan.Iterations > MaxIterations {
		http.Error(w, "invalid node set or workload", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	now := c.now()
	c.advance(now)
	run, err := c.create(plan, now)
	var report Report
	if err == nil {
		report = run.snapshot()
	}
	c.mu.Unlock()
	writeResponse(w, report, err)
}

func (c *Controller) create(plan Plan, now time.Time) (*fleetRun, error) {
	if c.current != nil && !c.current.finished {
		return nil, errors.New("a run is already active")
	}
	var full *lib.ExecutionSegment // k6 uses nil for the full segment
	segs, err := full.Split(int64(len(plan.Nodes)))
	if err != nil {
		return nil, err
	}
	sequence, err := lib.NewExecutionSegmentSequence(segs...)
	if err != nil {
		return nil, err
	}
	run := &fleetRun{id: rand.Text(), plan: plan, nodes: make(map[string]*assignedNode), status: "preparing"}
	var target string
	for i, name := range plan.Nodes {
		m, ok := c.members[name]
		if !ok || now.Sub(m.lastSeen) >= c.lease || m.version != Protocol || (i > 0 && m.target != target) {
			return nil, fmt.Errorf("worker %q is unavailable, incompatible, or configured for a different target", name)
		}
		if run.nodes[name] != nil {
			return nil, errors.New("duplicate worker")
		}
		target = m.target
		shard := engine.Shard{Segment: segs[i].String(), Sequence: sequence.String()}
		_, expected, err := engine.Allocation(plan.VUs, plan.Iterations, shard)
		if err != nil {
			return nil, err
		}
		run.nodes[name] = &assignedNode{session: m.session, shard: shard, expected: expected, ledger: newStreamLedger(expected)}
	}
	c.previous, c.current = c.current, run
	return run, nil
}

func (c *Controller) report(w http.ResponseWriter, r *http.Request) {
	if !authorized(r, c.admin) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	c.mu.Lock()
	now := c.now()
	c.advance(now)
	run := c.find(r.PathValue("id"))
	if run == nil {
		c.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	if r.Method == http.MethodPost && !run.finished {
		run.stop("canceled", now)
		c.advance(now)
	}
	report := run.snapshot()
	c.mu.Unlock()
	writeResponse(w, report, nil)
}

func (c *Controller) find(id string) *fleetRun {
	for _, run := range []*fleetRun{c.current, c.previous} {
		if run != nil && run.id == id {
			return run
		}
	}
	return nil
}

func (c *Controller) poll(p Poll, now time.Time) (any, error) {
	cmd := Command{Action: "idle", LeaseMillis: c.lease.Milliseconds()}
	hash, err := hex.DecodeString(p.Target)
	if p.Version != Protocol || err != nil || len(hash) != sha256.Size {
		return nil, errors.New("incompatible version or invalid target fingerprint")
	}
	run := c.current
	m := c.members[p.Node]
	var s *assignedNode
	if run != nil {
		s = run.nodes[p.Node]
	}
	// A delayed heartbeat for an old run must never register a node or renew a current lease.
	if p.RunID != "" && (run == nil || run.finished || p.RunID != run.id || s == nil || s.session != p.Session || !s.dispatched) {
		cmd.Action, cmd.RunID = "cancel", p.RunID
		return cmd, nil
	}
	if run != nil && !run.finished && s != nil && s.lost == "" && !s.ledger.complete() &&
		(s.session != p.Session || (m.target != "" && m.target != p.Target)) {
		s.lost = "worker session or target changed"
		run.stop("incomplete", now)
	}
	c.members[p.Node] = registration{p.Session, p.Version, p.Target, now}
	if run == nil || run.finished || s == nil || s.session != p.Session {
		return cmd, nil
	}
	cmd.RunID = run.id
	if run.stopping != "" || s.lost != "" {
		if p.RunID != "" {
			cmd.Action = "cancel"
		}
		return cmd, nil
	}
	if s.end != nil {
		return cmd, nil
	}
	if p.RunID == "" {
		cmd.Action, cmd.VUs, cmd.Iterations, cmd.Shard = "prepare", run.plan.VUs, run.plan.Iterations, s.shard
		s.dispatched = true
		return cmd, nil
	}
	s.ready = s.ready || p.Ready
	cmd.Action = "wait"
	for _, other := range run.nodes {
		if !other.ready {
			return cmd, nil
		}
	}
	run.status = "running"
	s.started = true
	cmd.Action = "start"
	return cmd, nil
}

// Match the run and the exact session that received its assignment. Old runs
// accept acknowledgments for existing records only, never new work.
func (c *Controller) owner(id Identity) (*fleetRun, *assignedNode, error) {
	run := c.find(id.RunID)
	if run != nil {
		s := run.nodes[id.Node]
		if s != nil && s.dispatched && s.session == id.Session {
			return run, s, nil
		}
	}
	return nil, nil, errors.New("unknown run or unassigned worker session")
}

func (c *Controller) batch(d Delivery, _ time.Time) (any, error) {
	run, s, err := c.owner(d.Identity)
	if err != nil {
		return nil, err
	}
	if !s.started {
		return nil, errors.New("shard has not started")
	}
	if run.finished || s.lost != "" {
		if _, exists := s.ledger.batches[d.Seq]; !exists {
			return nil, errors.New("shard closed")
		}
	}
	return nil, s.ledger.add(d.Seq, d.Batch, &run.all)
}

func (c *Controller) end(v End, now time.Time) (any, error) {
	run, s, err := c.owner(v.Identity)
	if err != nil {
		return nil, err
	}
	if s.end != nil {
		old := s.end
		if old.LastSeq != v.LastSeq || old.Status != v.Status || old.Error != v.Error || !old.StartedAt.Equal(v.StartedAt) {
			return nil, errors.New("conflicting end record")
		}
		return nil, nil
	}
	if run.finished || s.lost != "" {
		return nil, errors.New("shard closed")
	}
	if len(v.Error) > 4096 || (v.Status != "completed" && v.Status != "failed" && v.Status != "canceled") {
		return nil, errors.New("invalid end record")
	}
	if v.Status == "completed" && !s.started {
		return nil, errors.New("shard has not started")
	}
	if err := s.ledger.end(v.LastSeq); err != nil {
		return nil, err
	}
	s.end, s.endedAt = &v, now
	if v.Status == "failed" || (v.Status == "canceled" && run.stopping == "") {
		run.stop("failed", now)
	}
	return nil, nil
}

func (run *fleetRun) stop(reason string, now time.Time) {
	if run.stopping == "" {
		run.stopping, run.stopAt, run.status = reason, now, "canceling"
	}
	if reason == "incomplete" {
		run.stopping = reason
	}
}

// advance finalizes streams after their end records and stops surviving shards
// after a lease loss. No network call or worker goroutine owns controller state.
func (c *Controller) advance(now time.Time) {
	run := c.current
	if run == nil || run.finished {
		return
	}
	for name, s := range run.nodes {
		if s.lost != "" {
			continue
		}
		if s.ledger.complete() {
			if s.end != nil && s.end.Status == "completed" && (s.ledger.iterations != s.expected || s.ledger.requests != s.expected) {
				s.failure = "completed stream count differs from its allocation"
				run.stop("failed", now)
			}
			continue
		}
		switch {
		case now.Sub(c.members[name].lastSeen) >= c.lease:
			s.lost = "worker lease expired"
		case s.end != nil && now.Sub(s.endedAt) >= c.lease:
			s.lost = "missing declared result batches"
		case run.stopping != "" && now.Sub(run.stopAt) >= c.lease:
			s.lost = "worker did not finish before cancellation timeout"
		}
		if s.lost != "" {
			run.stop("incomplete", now)
		}
	}
	for _, s := range run.nodes {
		if run.stopping != "" && !s.dispatched && s.end == nil && s.lost == "" {
			// No prepare command was issued, so this shard has an empty result stream.
			s.end = &End{Status: "canceled"}
			_ = s.ledger.end(0)
		}
	}
	for _, s := range run.nodes {
		if s.lost == "" && !s.ledger.complete() {
			return
		}
	}
	run.status, run.finished = run.stopping, true
	if run.status == "" {
		run.status = "completed"
	}
}

func (run *fleetRun) snapshot() Report {
	report := Report{ID: run.id, Status: run.status, Complete: true, Totals: run.all.totals()}
	for _, name := range run.plan.Nodes {
		s := run.nodes[name]
		n := NodeReport{Node: name, ExpectedIterations: s.expected, Complete: s.ledger.complete(), Status: "preparing"}
		if s.end != nil {
			n.StartedAt = s.end.StartedAt
		}
		switch {
		case s.lost != "":
			n.Status, n.Error = "incomplete", s.lost
		case s.failure != "":
			n.Status, n.Error = "failed", s.failure
		case s.end != nil:
			n.Status, n.Error = s.end.Status, s.end.Error
		case run.stopping != "":
			n.Status = "canceling"
		case s.started:
			n.Status = "running"
		case s.ready:
			n.Status = "ready"
		}
		report.Nodes = append(report.Nodes, n)
		report.Complete = report.Complete && n.Complete
	}
	return report
}

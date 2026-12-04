package fleet

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/sine-io/mini-k6/engine"
)

func TestStoreRestartRecoversAcceptedBatchesAndCompletedNodes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	open := func() *Store {
		t.Helper()
		s, err := OpenStore(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open()
	at := time.Now().UTC()
	plan := Plan{Nodes: []string{"a", "b"}, VUs: 2, Iterations: 4,
		Thresholds: map[string][]string{"http_req_failed": {"rate<0.5"}}}
	r := Report{ID: "active", Status: "preparing", CreatedAt: at, Plan: plan, Nodes: []NodeReport{
		{Node: "a", ExpectedIterations: new(int64(2))}, {Node: "b", ExpectedIterations: new(int64(2))},
	}}
	if err := s.begin(plan, r); err != nil {
		t.Fatal(err)
	}
	b := engine.Batch{Requests: 2, RateSamples: 2, Failures: 1, Durations: []float64{1, 2}, Iterations: 2}
	if err := s.add(r.ID, "a", 1, b, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.add(r.ID, "a", 1, b, at.Add(2*time.Second)); err != nil {
		t.Fatalf("identical replay: %v", err)
	}
	r.Nodes[0].Status, r.Nodes[0].Complete, r.Nodes[0].StartedAt = "completed", true, at
	r.Status = "running"
	if err := s.save(r); err != nil {
		t.Fatal(err)
	}
	b.Failures = 2
	if err := s.add(r.ID, "a", 1, b, at); err == nil {
		t.Fatal("conflicting replay accepted")
	}
	if err := s.add(r.ID, "b", 1, engine.Batch{Requests: 1, RateSamples: 1, Durations: []float64{12}, Iterations: 1}, at); err != nil {
		t.Fatal(err)
	}
	if rival, err := OpenStore(path); err == nil {
		rival.Close()
		t.Fatal("two controllers acquired the same database")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	got, err := s.report(r.ID)
	if err != nil || got.Status != "interrupted" || got.Complete || got.Totals.Iterations != 3 || got.Totals.Requests != 3 ||
		got.Totals.Failures != 1 || got.Totals.P95 == nil || *got.Totals.P95 != 11 || len(got.Thresholds) != 1 ||
		got.Thresholds[0].Status != "not_evaluated" || !got.CreatedAt.Equal(at) {
		t.Fatalf("recovered report %+v, err %v", got, err)
	}
	if got.Nodes[0].Requests != 2 || got.Nodes[0].Status != "completed" || !got.Nodes[0].Complete ||
		!got.Nodes[0].StartedAt.Equal(at) || got.Nodes[1].Iterations != 1 || got.Nodes[1].Status != "interrupted" || got.Nodes[1].Complete {
		t.Fatalf("recovered nodes %+v", got.Nodes)
	}
	if err := s.add(r.ID, "b", 2, b, at); err == nil {
		t.Fatal("accepted a late batch after terminal recovery")
	}
	batches, err := s.batches(r.ID)
	if err != nil || len(batches) != 2 || !batches[0].At.Equal(at) || !batches[1].At.Equal(at.Add(time.Second)) {
		t.Fatalf("historical batches %+v, err %v", batches, err)
	}
}

func TestStoreTerminalHistoryAndPagination(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	s, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	at := time.Now().UTC()
	for i, id := range []string{"older", "newer"} {
		r := Report{ID: id, Status: "preparing", CreatedAt: at.Add(time.Duration(i) * time.Second)}
		if err := s.begin(Plan{}, r); err != nil {
			t.Fatal(err)
		}
		r.Status, r.Complete = "completed", true
		if err := s.finish(r); err != nil {
			t.Fatal(err)
		}
		if err := s.finish(r); err != nil {
			t.Fatal(err)
		}
		r.Status, r.Complete = "failed", false
		if err := s.finish(r); err == nil {
			t.Fatal("terminal report overwritten")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	for offset, id := range []string{"newer", "older"} {
		page, err := s.list(1, offset)
		if err != nil || len(page) != 1 || page[0].ID != id || page[0].Status != "completed" || !page[0].Complete {
			t.Fatalf("page %d: %+v, %v", offset, page, err)
		}
	}
	if _, err := s.report("no-such-run"); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("missing run: %v", err)
	}
}

func TestTimedRunRecoveryChecksStreamAndActualCounts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timed.db")
	s, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	plan := Plan{
		Nodes: []string{"finished", "mismatch", "missing"}, VUs: 3,
		Executor: "constant-vus", Duration: "30s", Scenario: "checkout", ScenarioVersion: "v1",
	}
	at := time.Now().UTC()
	r := Report{ID: "timed", Plan: plan, CreatedAt: at, Status: "running"}
	for _, name := range plan.Nodes {
		last := 1
		if name == "missing" {
			last = 2
		}
		r.Nodes = append(r.Nodes, NodeReport{Node: name, Status: "completed", LastSeq: &last, AllocatedVUs: new(int64(1))})
	}
	if err := s.begin(plan, r); err != nil {
		t.Fatal(err)
	}
	for _, name := range plan.Nodes {
		b := engine.Batch{Iterations: 2, Requests: 2, RateSamples: 2, Durations: []float64{1, 2}}
		if name == "mismatch" {
			b.Iterations = 1
		}
		if err := s.add(r.ID, name, 1, b, at); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.report(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "interrupted" || got.Complete || got.Plan.Executor != plan.Executor || got.Plan.Duration != plan.Duration ||
		got.Plan.Scenario != plan.Scenario || got.Plan.ScenarioVersion != plan.ScenarioVersion || got.Totals.Requests != 6 {
		t.Fatalf("recovered timed report: %+v", got)
	}
	for i, status := range []string{"completed", "failed", "interrupted"} {
		n := got.Nodes[i]
		if n.Status != status || n.Complete != (status != "interrupted") || n.AllocatedVUs == nil || *n.AllocatedVUs != 1 || n.Requests != 2 {
			t.Errorf("recovered shard %s: %+v", plan.Nodes[i], n)
		}
	}
}

func TestSQLiteRestartRebuildsDropOnlyBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "arrival.db")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	plan := Plan{Executor: "constant-arrival-rate", Nodes: []string{"a"}, Thresholds: map[string][]string{"dropped_iterations": {"count==0"}}}
	r := Report{ID: "arrival", Status: "running", Plan: plan, CreatedAt: time.Now(), Nodes: []NodeReport{{Node: "a", DroppedIterations: new(int64(99))}}}
	if err := store.begin(plan, r); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.add(r.ID, "a", 1, engine.Batch{DroppedIterations: 8}, r.CreatedAt); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	got, err := store.report(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "interrupted" || got.Complete || got.Totals.DroppedIterations == nil || *got.Totals.DroppedIterations != 8 || got.Totals.Requests != 0 || got.Nodes[0].DroppedIterations == nil || *got.Nodes[0].DroppedIterations != 8 || got.Thresholds[0].Status != "not_evaluated" {
		t.Fatalf("recovered report: %+v", got)
	}
}

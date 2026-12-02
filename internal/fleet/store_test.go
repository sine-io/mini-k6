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
		{Node: "a", ExpectedIterations: 2}, {Node: "b", ExpectedIterations: 2},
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

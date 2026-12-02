package fleet

import (
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

// Fixed samples sent via the worker protocol let us independently check the
// global thresholds and exactly which data survived the controller restart.
func TestPersistentControllerAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	sun := openPersistentTestServer(t, path)
	for _, node := range []string{"a", "b"} {
		if cmd := sun.poll(node, "", false); cmd.Action != "idle" {
			t.Fatalf("register %s: %+v", node, cmd)
		}
	}

	completed := sun.start()
	sun.deliver(completed, "a", []float64{1, 1}, 0)
	sun.finish(completed, "a")
	sun.deliver(completed, "b", []float64{2, 200}, 1)
	sun.finish(completed, "b")
	final := sun.report(completed)
	if final.CreatedAt.IsZero() || !final.Complete || final.Status != "completed" ||
		final.Totals.FailureRate == nil || *final.Totals.FailureRate != 0.25 {
		t.Fatalf("completed report: %+v", final)
	}
	checkThresholdStatuses(t, final, "passed", "failed")

	active := sun.start()
	sun.finish(active, "a") // Last batch arrives after its End.
	sun.deliver(active, "a", []float64{1, 1}, 0)
	sun.deliver(active, "b", []float64{200}, 1)
	sun.deliver(active, "b", []float64{200}, 1) // Repeat an acknowledged batch.
	before := sun.report(active)
	if before.Status != "running" || before.Complete || before.Totals.Requests != 3 {
		t.Fatalf("pre-restart report: %+v", before)
	}
	sun.close()

	sun = openPersistentTestServer(t, path)
	if got := sun.report(completed); !reflect.DeepEqual(got, final) {
		t.Fatalf("completed report changed after reopening\nbefore: %+v\nafter: %+v", final, got)
	}
	recovered := sun.report(active)
	if recovered.Status != "interrupted" || recovered.Complete ||
		!recovered.CreatedAt.Equal(before.CreatedAt) || !reflect.DeepEqual(recovered.Totals, before.Totals) {
		t.Fatalf("recovered report: %+v; pre-restart totals: %+v", recovered, before.Totals)
	}
	if len(recovered.Nodes) != 2 || recovered.Nodes[0].Node != "a" || !recovered.Nodes[0].Complete ||
		recovered.Nodes[0].Status != "completed" || recovered.Nodes[1].Complete {
		t.Fatalf("recovered shards: %+v", recovered.Nodes)
	}
	checkThresholdStatuses(t, recovered, "not_evaluated", "not_evaluated")

	for offset, want := range []string{active, completed} {
		var page []Report
		sun.call("GET", "/v1/runs?limit=1&offset="+strconv.Itoa(offset), "operator-key", nil, &page)
		if len(page) != 1 || page[0].ID != want {
			t.Fatalf("history page at offset %d: %+v", offset, page)
		}
	}
	var nodes []struct{ Node, Status string }
	sun.call("GET", "/v1/nodes", "operator-key", nil, &nodes)
	statuses := map[string]string{}
	for _, node := range nodes {
		statuses[node.Node] = node.Status
	}
	if !reflect.DeepEqual(statuses, map[string]string{"a": "offline", "b": "offline"}) {
		t.Fatalf("nodes after restart: %+v", nodes)
	}
	if stale := sun.poll("b", active, true); stale.Action != "cancel" || stale.RunID != active {
		t.Fatalf("stale worker poll after restart: %+v", stale)
	}

	export := "/v1/runs/" + active + "/report.html"
	for _, path := range []string{"/v1/nodes", "/v1/runs", "/v1/runs/" + active, export} {
		sun.get(path, "worker-a", http.StatusUnauthorized)
	}
	html, mt := sun.get(export, "operator-key", http.StatusOK)
	if mt != "text/html" || !strings.Contains(strings.ToLower(html), "<html") || !strings.Contains(string(decodeDashboard(t, []byte(html))["config"][0]), active) {
		t.Fatalf("expected an HTML export identifying run %s; media type %q, %d bytes", active, mt, len(html))
	}
	sun.get("/v1/runs/absent/report.html", "operator-key", http.StatusNotFound)
}

func checkThresholdStatuses(t *testing.T, report Report, duration, failureRate string) {
	t.Helper()
	got := make(map[string]string)
	for _, threshold := range report.Thresholds {
		got[threshold.Metric+" "+threshold.Expression] = threshold.Status
	}
	want := map[string]string{"http_req_duration p(95)<400": duration, "http_req_failed rate<0.25": failureRate}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("threshold results: %+v; want %+v", got, want)
	}
}

type persistentTestServer struct {
	t *testing.T
	*httptest.Server
	close func()
}

func openPersistentTestServer(t *testing.T, path string) persistentTestServer {
	t.Helper()
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	tokens := map[string]string{"a": "worker-a", "b": "worker-b"}
	server := httptest.NewServer(NewPersistentController("operator-key", tokens, time.Minute, store))
	closeServer := sync.OnceFunc(func() {
		server.Close()
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(closeServer)
	return persistentTestServer{t, server, closeServer}
}

func (s persistentTestServer) call(method, path, token string, body, out any) {
	s.t.Helper()
	c, err := newClient(s.URL, token)
	if err != nil {
		s.t.Fatal(err)
	}
	if err := c.call(s.t.Context(), method, path, body, out); err != nil {
		s.t.Fatalf("%s %s: %v", method, path, err)
	}
}

func (s persistentTestServer) get(path, token string, status int) (string, string) {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.t.Context(), http.MethodGet, s.URL+path, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := s.Client().Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != status {
		s.t.Fatalf("GET %s: status %d, want %d; read error %v", path, resp.StatusCode, status, err)
	}
	mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		s.t.Fatal(err)
	}
	return string(b), mt
}

func (s persistentTestServer) poll(node, id string, ready bool) Command {
	s.t.Helper()
	var cmd Command
	msg := Poll{Identity: Identity{Node: node, Session: node, RunID: id}, Ready: ready, Version: Protocol, Target: strings.Repeat("0", 64)}
	s.call("POST", "/v1/poll", "worker-"+node, msg, &cmd)
	return cmd
}

func (s persistentTestServer) start() string {
	s.t.Helper()
	plan := Plan{Nodes: []string{"a", "b"}, VUs: 2, Iterations: 4, Thresholds: map[string][]string{
		"http_req_duration": {"p(95)<400"}, "http_req_failed": {"rate<0.25"},
	}}
	var run Report
	s.call("POST", "/v1/runs", "operator-key", plan, &run)
	for _, node := range plan.Nodes {
		if cmd := s.poll(node, "", false); cmd.Action != "prepare" || cmd.RunID != run.ID {
			s.t.Fatalf("prepare %s: %+v", node, cmd)
		}
	}
	s.poll("a", run.ID, true)
	for _, node := range []string{"b", "a"} {
		if cmd := s.poll(node, run.ID, true); cmd.Action != "start" {
			s.t.Fatalf("start %s: %+v", node, cmd)
		}
	}
	return run.ID
}

func (s persistentTestServer) deliver(id, node string, durations []float64, failures int64) {
	s.t.Helper()
	n := int64(len(durations))
	s.call("POST", "/v1/batch", "worker-"+node, Delivery{Identity: Identity{RunID: id, Session: node, Node: node},
		Seq: 1, Batch: engine.Batch{Iterations: n, Requests: n, RateSamples: n, Durations: durations, Failures: failures}}, nil)
}

func (s persistentTestServer) finish(id, node string) {
	s.t.Helper()
	s.call("POST", "/v1/end", "worker-"+node, End{Identity: Identity{RunID: id, Session: node, Node: node},
		LastSeq: 1, Status: "completed", StartedAt: time.Now().UTC()}, nil)
}

func (s persistentTestServer) report(id string) Report {
	s.t.Helper()
	var report Report
	s.call("GET", "/v1/runs/"+id, "operator-key", nil, &report)
	return report
}

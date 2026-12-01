package fleet

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

type controllerProbe struct {
	t   *testing.T
	c   *Controller
	now time.Time
}

func newControllerProbe(t *testing.T) *controllerProbe {
	c := NewController("operator", map[string]string{"a": "secret-a", "b": "secret-b"}, time.Second)
	p := &controllerProbe{t: t, c: c, now: time.Unix(1000, 0)}
	c.now = func() time.Time { return p.now }
	return p
}

func (p *controllerProbe) call(method, path, token string, body, out any, want int) {
	p.t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		p.t.Fatal(err)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	p.c.ServeHTTP(w, req)
	if w.Code != want {
		p.t.Fatalf("%s %s: got %d %s; want %d", method, path, w.Code, w.Body, want)
	}
	if out != nil {
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			p.t.Fatal(err)
		}
	}
}

func (p *controllerProbe) poll(node, session, id string, ready bool) Command {
	p.t.Helper()
	msg := Poll{Identity: Identity{Node: node, Session: session, RunID: id}, Version: Protocol, Target: strings.Repeat("0", 64), Ready: ready}
	var cmd Command
	p.call("POST", "/v1/poll", "secret-"+node, msg, &cmd, 200)
	return cmd
}

func (p *controllerProbe) start(nodes ...string) string {
	p.t.Helper()
	for _, node := range nodes {
		p.poll(node, node, "", false)
	}
	var report Report
	p.call("POST", "/v1/runs", "operator", Plan{Nodes: nodes, VUs: int64(len(nodes)), Iterations: int64(2 * len(nodes))}, &report, 200)
	for _, node := range nodes {
		if cmd := p.poll(node, node, "", false); cmd.Action != "prepare" || cmd.RunID != report.ID {
			p.t.Fatalf("prepare: %+v", cmd)
		}
	}
	for i, node := range nodes {
		cmd := p.poll(node, node, report.ID, true)
		if i < len(nodes)-1 && cmd.Action != "wait" {
			p.t.Fatalf("started before barrier: %+v", cmd)
		}
	}
	for _, node := range nodes {
		for range 2 {
			if cmd := p.poll(node, node, report.ID, true); cmd.Action != "start" || cmd.RunID != report.ID {
				p.t.Fatalf("start: %+v", cmd)
			}
		}
	}
	return report.ID
}

func (p *controllerProbe) report(id string) Report {
	p.t.Helper()
	var report Report
	p.call("GET", "/v1/runs/"+id, "operator", nil, &report, 200)
	return report
}

func controllerBatch(node, run string, seq int) Delivery {
	return Delivery{Identity: Identity{Node: node, Session: node, RunID: run}, Seq: seq,
		Batch: engine.Batch{Iterations: 1, Requests: 1, RateSamples: 1, Durations: []float64{2}}}
}

func TestControllerAuthorizesIdentityAndRequiresMatchingTargets(t *testing.T) {
	p := newControllerProbe(t)
	p.poll("a", "a", "", false)
	msg := Poll{Identity: Identity{Node: "b", Session: "b"}, Version: Protocol, Target: strings.Repeat("1", 64)}
	p.call("POST", "/v1/poll", "secret-a", msg, nil, 401)
	p.call("POST", "/v1/poll", "operator", msg, nil, 401)
	p.call("POST", "/v1/poll", "secret-b", msg, nil, 200)
	plan := Plan{Nodes: []string{"a", "b"}, VUs: 2, Iterations: 4}
	p.call("POST", "/v1/runs", "secret-a", plan, nil, 401)
	p.call("POST", "/v1/runs", "operator", plan, nil, 409)
	msg.Version = "different"
	p.call("POST", "/v1/poll", "secret-b", msg, nil, 409)
}

func TestControllerKeepsRunAndSessionBoundAcrossReplays(t *testing.T) {
	p := newControllerProbe(t)
	id := p.start("a")
	batch := controllerBatch("a", id, 2)
	p.call("POST", "/v1/batch", "secret-a", batch, nil, 204)
	bad := batch
	bad.Session = "foreign"
	p.call("POST", "/v1/batch", "secret-a", bad, nil, 409)
	end := End{Identity: batch.Identity, LastSeq: 2, Status: "completed", StartedAt: p.now}
	p.call("POST", "/v1/end", "secret-a", end, nil, 204)
	if r := p.report(id); r.Complete || r.Totals.Iterations != 1 {
		t.Fatalf("gap lost: %+v", r)
	}
	batch.Seq = 1
	p.call("POST", "/v1/batch", "secret-a", batch, nil, 204)
	if r := p.report(id); !r.Complete || r.Status != "completed" || !r.Nodes[0].StartedAt.Equal(p.now) {
		t.Fatalf("final: %+v", r)
	}
	next := p.start("a")
	p.call("POST", "/v1/batch", "secret-a", batch, nil, 204)
	p.call("POST", "/v1/end", "secret-a", end, nil, 204)
	end.Status = "canceled"
	p.call("POST", "/v1/end", "secret-a", end, nil, 409)
	if cmd := p.poll("a", "a", id, true); cmd.Action != "cancel" || cmd.RunID != id {
		t.Fatalf("stale poll: %+v", cmd)
	}
	if r := p.report(next); r.Totals.Requests != 0 || r.Status != "running" {
		t.Fatalf("previous replay modified new run: %+v", r)
	}
}

func TestControllerLeaseAndRestartCancelSurvivors(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "lease"
		if restart {
			name = "new session"
		}
		t.Run(name, func(t *testing.T) {
			p := newControllerProbe(t)
			id := p.start("a", "b")
			batch := controllerBatch("a", id, 1)
			p.call("POST", "/v1/batch", "secret-a", batch, nil, 204)
			if restart {
				p.poll("b", "replacement", "", false)
			} else {
				p.now = p.now.Add(750 * time.Millisecond)
				p.poll("a", "a", id, true)
				p.now = p.now.Add(251 * time.Millisecond)
			}
			if cmd := p.poll("a", "a", id, true); cmd.Action != "cancel" {
				t.Fatalf("survivor: %+v", cmd)
			}
			p.call("POST", "/v1/end", "secret-a", End{Identity: batch.Identity, LastSeq: 1, Status: "canceled"}, nil, 204)
			r := p.report(id)
			if r.Status != "incomplete" || r.Complete || r.Totals.Iterations != 1 || r.Nodes[1].Status != "incomplete" {
				t.Fatalf("lost shard: %+v", r)
			}
		})
	}
}

func TestControllerTerminalEndGapAndWrongCount(t *testing.T) {
	for _, gap := range []bool{false, true} {
		p := newControllerProbe(t)
		id := p.start("a")
		batch := controllerBatch("a", id, 1)
		p.call("POST", "/v1/batch", "secret-a", batch, nil, 204)
		end := End{Identity: batch.Identity, Status: "completed", LastSeq: 1}
		if gap {
			end.LastSeq = 2
		}
		p.call("POST", "/v1/end", "secret-a", end, nil, 204)
		if gap {
			p.now = p.now.Add(750 * time.Millisecond)
			p.poll("a", "a", id, true)
			p.now = p.now.Add(251 * time.Millisecond)
		}
		r := p.report(id)
		if !gap && (r.Status != "failed" || !r.Complete) {
			t.Fatalf("underfilled shard: %+v", r)
		}
		if gap && (r.Status != "incomplete" || r.Complete || !strings.Contains(r.Nodes[0].Error, "batches")) {
			t.Fatalf("missing batch: %+v", r)
		}
	}
}

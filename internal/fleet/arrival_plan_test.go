package fleet

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sine-io/mini-k6/engine"
)

func arrivalPlan() Plan {
	return Plan{Nodes: []string{"a", "b"}, Executor: arrivalExecutor, Scenario: "checkout", Rate: 20, Duration: "1s", PreAllocatedVUs: 2}
}

func TestArrivalPlanRejectsIncompatibleModelsAndUnboundedSchedule(t *testing.T) {
	for name, change := range map[string]func(*Plan){
		"fixed VUs":                      func(p *Plan) { p.VUs = 2 },
		"fixed iterations":               func(p *Plan) { p.Iterations = 10 },
		"invalid unit":                   func(p *Plan) { p.TimeUnit = "0s" },
		"invalid rate":                   func(p *Plan) { p.Rate = 0 },
		"oversized schedule":             func(p *Plan) { p.Rate = 1000001 },
		"max smaller than preallocation": func(p *Plan) { p.MaxVUs = 1 },
		"excessive max":                  func(p *Plan) { p.MaxVUs = MaxVUs + 1 },
		"missing preallocation":          func(p *Plan) { p.PreAllocatedVUs = 0 },
		"mixed constant-vus":             func(p *Plan) { p.Executor = "constant-vus"; p.VUs = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			plan := arrivalPlan()
			change(&plan)
			if err := plan.normalize(); err == nil {
				t.Fatal("accepted invalid plan", plan)
			}
		})
	}
	p := checkoutPlan()
	p.Thresholds = map[string][]string{"dropped_iterations": {"count==0"}}
	if err := p.normalize(); err == nil {
		t.Fatal("closed model accepted dropped iteration threshold")
	}
}

func TestArrivalProtocolRejectsOldWorkerBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		capable bool
		maxVUs  int64
		message string
	}{
		{"MVP4", false, 2, "does not support"}, {"max VUs", true, 1, "requires 2 VUs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newControllerProbe(t)
			a, b := checkoutWorker("a"), checkoutWorker("b")
			a.Executors = append(a.Executors, arrivalExecutor)
			if tc.capable {
				b.Executors = append(b.Executors, arrivalExecutor)
			}
			b.MaxVUs = tc.maxVUs
			p.capabilityPoll(a)
			p.capabilityPoll(b)
			plan := arrivalPlan()
			plan.MaxVUs = 4
			data, err := json.Marshal(plan)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/runs", bytes.NewReader(data))
			req.Header.Set("Authorization", "Bearer operator")
			rec := httptest.NewRecorder()
			p.c.ServeHTTP(rec, req)
			if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `worker "b"`) || !strings.Contains(rec.Body.String(), tc.message) {
				t.Fatalf("response %d: %s", rec.Code, rec.Body.String())
			}
			if p.capabilityPoll(a).Action != "idle" || p.capabilityPoll(b).Action != "idle" {
				t.Fatal("dispatched incompatible plan")
			}
		})
	}
}

func TestArrivalShardCommandAndBudget(t *testing.T) {
	p := newControllerProbe(t)
	a, b := checkoutWorker("a"), checkoutWorker("b")
	a.Executors = append(a.Executors, arrivalExecutor)
	b.Executors = append(b.Executors, arrivalExecutor)
	p.capabilityPoll(a)
	p.capabilityPoll(b)
	plan := arrivalPlan()
	plan.MaxVUs = 3
	var report Report
	p.call("POST", "/v1/runs", "operator", plan, &report, 200)
	if report.Plan.TimeUnit != "1s" || report.Plan.MaxIterations != 21 || report.Plan.ScenarioVersion != "v1" {
		t.Fatalf("plan defaults %+v", report.Plan)
	}
	for i, node := range []Poll{a, b} {
		cmd := p.capabilityPoll(node)
		if cmd.Action != "prepare" || cmd.VUs != 0 || cmd.PreAllocatedVUs != 2 || cmd.MaxVUs != 3 || cmd.Iterations != 0 || cmd.Rate != 20 || cmd.TimeUnit != "1s" || cmd.Duration != "1s" {
			t.Fatalf("bad prepare command %+v", cmd)
		}
		cfg := WorkerConfig{MaxVUs: 2, MaxIterations: 50, MaxDuration: maxPlanDuration}
		opts, err := workerLoadOptions(cfg, cmd)
		if err != nil {
			t.Fatal(err)
		}
		vus, limit, err := engine.AllocationFor(opts, cmd.Shard)
		if err != nil {
			t.Fatal(err)
		}
		if n := report.Nodes[i]; n.ExpectedIterations != nil || n.AllocatedVUs == nil || *n.AllocatedVUs != vus || vus != int64(2-i) {
			t.Fatalf("shard allocation %+v", n)
		}
		cfg.MaxIterations = limit - 1
		if _, err := workerLoadOptions(cfg, cmd); err == nil {
			t.Fatal("worker accepted oversized budget")
		}
	}
}

func TestArrivalAllowsSparseSchedule(t *testing.T) {
	p := arrivalPlan()
	p.Rate = 1
	p.TimeUnit = "1h"
	p.PreAllocatedVUs = 8
	if err := p.normalize(); err != nil {
		t.Fatal(err)
	}
	if p.MaxVUs != 8 || p.MaxIterations != 2 {
		t.Fatalf("incorrect defaults %+v", p)
	}
}

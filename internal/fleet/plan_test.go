package fleet

import (
	"strings"
	"testing"
)

func checkoutWorker(node string) Poll {
	return Poll{
		Identity: Identity{Node: node, Session: node}, Version: Protocol,
		Executors: []string{"shared-iterations", "constant-vus"},
		Scenarios: map[string]ScenarioInfo{"checkout": {Version: "v1", Fingerprint: strings.Repeat("a", 64)}},
		MaxVUs:    2, MaxIterations: 50, MaxDuration: "30s",
	}
}

func checkoutPlan() Plan {
	return Plan{Nodes: []string{"a", "b"}, VUs: 4, Executor: "constant-vus", Duration: "30s", Scenario: "checkout"}
}

func (p *controllerProbe) capabilityPoll(worker Poll) Command {
	p.t.Helper()
	var cmd Command
	p.call("POST", "/v1/poll", "secret-"+worker.Node, worker, &cmd, 200)
	return cmd
}

func TestControllerRejectsIncompatibleTimedPlanBeforeDispatch(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Plan, *Poll)
		code   int
	}{
		{"wrong requested version", func(p *Plan, _ *Poll) { p.ScenarioVersion = "v2" }, 409},
		{"workers disagree on version", func(_ *Plan, w *Poll) {
			w.Scenarios["checkout"] = ScenarioInfo{Version: "v2", Fingerprint: strings.Repeat("a", 64)}
		}, 409},
		{"same version with different content", func(_ *Plan, w *Poll) {
			w.Scenarios["checkout"] = ScenarioInfo{Version: "v1", Fingerprint: strings.Repeat("b", 64)}
		}, 409},
		{"unconfigured scenario", func(p *Plan, _ *Poll) { p.Scenario = "orders" }, 409},
		{"unsupported executor", func(_ *Plan, w *Poll) { w.Executors = []string{"shared-iterations"} }, 409},
		{"short duration", func(p *Plan, _ *Poll) { p.Duration = "999ms" }, 400},
		{"global duration limit", func(p *Plan, _ *Poll) { p.Duration = "10m1s" }, 400},
		{"global VU limit", func(p *Plan, _ *Poll) { p.VUs = MaxVUs + 1 }, 400},
		{"global iterations limit", func(p *Plan, _ *Poll) { p.MaxIterations = MaxIterations + 1 }, 400},
		{"mixed load models", func(p *Plan, _ *Poll) { p.Iterations = 8 }, 400},
		{"local VU limit", func(_ *Plan, w *Poll) { w.MaxVUs = 1 }, 409},
		{"local duration limit", func(_ *Plan, w *Poll) { w.MaxDuration = "29s" }, 409},
		{"local iterations limit", func(p *Plan, _ *Poll) { p.MaxIterations = 102 }, 409},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newControllerProbe(t)
			a, b, plan := checkoutWorker("a"), checkoutWorker("b"), checkoutPlan()
			tc.change(&plan, &b)
			p.capabilityPoll(a)
			p.capabilityPoll(b)
			p.call("POST", "/v1/runs", "operator", plan, nil, tc.code)
			if p.capabilityPoll(a).Action != "idle" || p.capabilityPoll(b).Action != "idle" {
				t.Fatal("rejected plan was dispatched")
			}
		})
	}
}

func TestControllerTimedBudgetAndScenarioChange(t *testing.T) {
	p := newControllerProbe(t)
	a, b := checkoutWorker("a"), checkoutWorker("b")
	b.MaxIterations = 40 // two VUs on each worker give 20 iterations per VU
	p.capabilityPoll(a)
	p.capabilityPoll(b)
	var report Report
	p.call("POST", "/v1/runs", "operator", checkoutPlan(), &report, 200)
	if report.Plan.MaxIterations != 80 || report.Plan.ScenarioVersion != "v1" || report.ScenarioFingerprint != a.Scenarios["checkout"].Fingerprint {
		t.Fatalf("resolved plan: %+v", report)
	}
	for _, w := range []Poll{a, b} {
		cmd := p.capabilityPoll(w)
		if cmd.Action != "prepare" || cmd.RunID != report.ID || cmd.MaxIterations != 80 || cmd.Iterations != 0 ||
			cmd.Executor != "constant-vus" || cmd.Duration != "30s" || cmd.Scenario != "checkout" ||
			cmd.ScenarioVersion != "v1" || cmd.ScenarioFingerprint != report.ScenarioFingerprint {
			t.Fatalf("timed prepare: %+v", cmd)
		}
	}
	a.RunID, b.RunID, a.Ready, b.Ready = report.ID, report.ID, true, true
	if p.capabilityPoll(a).Action != "wait" || p.capabilityPoll(b).Action != "start" || p.capabilityPoll(a).Action != "start" {
		t.Fatal("workers did not synchronize")
	}
	b.Scenarios["checkout"] = ScenarioInfo{Version: "v1", Fingerprint: strings.Repeat("c", 64)}
	if p.capabilityPoll(b).Action != "cancel" || p.capabilityPoll(a).Action != "cancel" {
		t.Fatal("workers continued after scenario content changed")
	}
	p.call("POST", "/v1/end", "secret-a", End{Identity: a.Identity, Status: "canceled"}, nil, 204)
	r := p.report(report.ID)
	if r.Status != "incomplete" || r.Complete {
		t.Fatalf("changed scenario: %+v", r)
	}
}

func TestControllerLegacyAndCurrentWorkersShareDefaultGET(t *testing.T) {
	p := newControllerProbe(t)
	p.poll("a", "a", "", false)
	b := checkoutWorker("b")
	b.Target = strings.Repeat("0", 64)
	b.Scenarios["default"] = ScenarioInfo{Version: "1", Fingerprint: b.Target}
	p.capabilityPoll(b)
	plan := checkoutPlan()
	plan.Scenario = "default"
	p.call("POST", "/v1/runs", "operator", plan, nil, 409)
	p.call("POST", "/v1/runs", "operator", Plan{Nodes: plan.Nodes, VUs: 2, Iterations: 6}, nil, 200)
	for _, cmd := range []Command{p.poll("a", "a", "", false), p.capabilityPoll(b)} {
		if cmd.Action != "prepare" || cmd.VUs != 2 || cmd.Iterations != 6 || cmd.Executor != "" || cmd.Duration != "" ||
			cmd.MaxIterations != 0 || cmd.Scenario != "" || cmd.ScenarioVersion != "" || cmd.ScenarioFingerprint != "" {
			t.Fatalf("legacy prepare: %+v", cmd)
		}
	}
}

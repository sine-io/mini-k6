package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sine-io/mini-k6/internal/fleet"
)

func TestRunSelectsModelAndScenario(t *testing.T) {
	t.Setenv("MINIK6_TOKEN", "test")
	plans := make(chan fleet.Plan, 2)
	sun := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var plan fleet.Plan
		if err := json.NewDecoder(r.Body).Decode(&plan); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		plans <- plan
		_, _ = w.Write([]byte("{}"))
	}))
	defer sun.Close()
	base := []string{"run", "--sun", sun.URL, "--nodes", "a,b"}
	if err := run(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	if plan := <-plans; plan.Iterations != 1 || plan.Duration != "" {
		t.Fatalf("default model changed: %+v", plan)
	}
	timed := append(base, "--executor", "constant-vus", "--vus", "4", "--duration", "30s",
		"--scenario", "orders", "--scenario-version", "v2", "--max-iterations", "3000")
	if err := run(context.Background(), timed); err != nil {
		t.Fatal(err)
	}
	plan := <-plans
	if plan.Iterations != 0 || plan.Executor != "constant-vus" || plan.VUs != 4 || plan.Duration != "30s" ||
		plan.Scenario != "orders" || plan.ScenarioVersion != "v2" || plan.MaxIterations != 3000 {
		t.Fatalf("unexpected timed plan: %+v", plan)
	}
	if err := run(context.Background(), append(timed, "--iterations", "1")); err == nil {
		t.Fatal("accepted an iteration target for a timed run")
	}
}

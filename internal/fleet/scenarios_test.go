package fleet

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

func writeWorkerScenarios(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenarios.json")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestNamedRequestFingerprintsAndResolution(t *testing.T) {
	first := `{"scenarios":{"checkout":{"version":"v1","url":"http://127.0.0.1/private","method":"post","headers":{"x-tenant":"private-tenant"},"body": { "sku": 1 }}}}`
	second := `{"scenarios":{"checkout":{"version":"v1","url":"http://127.0.0.1/private","method":"POST","headers":{"Content-Type":"application/json","X-Tenant":"private-tenant"},"body":{"sku":1}}}}`
	load := func(text string) map[string]workerScenario {
		t.Helper()
		list, err := loadWorkerScenarios("", writeWorkerScenarios(t, text))
		if err != nil {
			t.Fatal(err)
		}
		return list
	}
	local := load(first)
	request := local["checkout"]
	if request.info != load(second)["checkout"].info || request.request.Body != `{"sku":1}` {
		t.Fatalf("normalized configurations diverged: %+v", request)
	}
	for before, after := range map[string]string{"127.0.0.1/private": "127.0.0.1/other", "private-tenant": "other", `"sku":1`: `"sku":2`} {
		if request.info == load(strings.Replace(second, before, after, 1))["checkout"].info {
			t.Errorf("changing %q did not change the fingerprint", before)
		}
	}
	prep := Command{Scenario: "checkout", ScenarioVersion: "v1", ScenarioFingerprint: request.info.Fingerprint}
	if _, err := resolveWorkerScenario(local, prep); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Command{{}, {Scenario: "missing"}, {Scenario: "checkout"}, {Scenario: "checkout", ScenarioVersion: "v2", ScenarioFingerprint: request.info.Fingerprint}, {Scenario: "checkout", ScenarioVersion: "v1", ScenarioFingerprint: strings.Repeat("0", 64)}} {
		if _, err := resolveWorkerScenario(local, bad); err == nil {
			t.Errorf("accepted mismatched or unnamed prepare %+v", bad)
		}
	}
	data, err := json.Marshal(request.info)
	if err != nil || strings.Contains(string(data), "private") || strings.Contains(string(data), "sku") {
		t.Fatalf("registration leaks request details: %s, %v", data, err)
	}
	legacy, err := loadWorkerScenarios("http://127.0.0.1/legacy", "")
	if err != nil {
		t.Fatal(err)
	}
	if s, err := resolveWorkerScenario(legacy, Command{}); err != nil || s.request.Method != "GET" {
		t.Fatalf("legacy request %+v, %v", s, err)
	}
}

func TestInvalidLocalScenarioFilesRejected(t *testing.T) {
	for _, text := range []string{
		`{"scenarios":{}}`, `{"scenarios":{}} {}`,
		`{"scenarios":{"default":{"version":"1","url":"http://127.0.0.1/foo"}}}`,
		`{"scenarios":{"test":{"version":"1","url":"http://127.0.0.1/foo","script":"anything"}}}`,
		`{"scenarios":{"test":{"version":"","url":"http://127.0.0.1/foo"}}}`,
		`{"scenarios":{"test":{"version":"1","url":"file:///anything"}}}`,
		`{"scenarios":{"test":{"version":"1","url":"http://127.0.0.1:66666"}}}`,
		`{"scenarios":{"test":{"version":"1","url":"http://127.0.0.1","method":"GET","body":{}}}}`,
	} {
		if _, err := loadWorkerScenarios("", writeWorkerScenarios(t, text)); err == nil {
			t.Errorf("accepted invalid catalog %s", text)
		}
	}
}

func TestWorkerTimedBudget(t *testing.T) {
	cmd := Command{Executor: "constant-vus", Duration: "30s", VUs: 4, MaxIterations: 400, Shard: engine.Shard{Segment: "0:1/2", Sequence: "0,1/2,1"}}
	local := WorkerConfig{MaxVUs: 2, MaxIterations: 200, MaxDuration: 30 * time.Second}
	opts, err := workerLoadOptions(local, cmd)
	if err != nil || opts.Duration != 30*time.Second || opts.MaxIterations != 400 {
		t.Fatalf("options = %+v, error = %v", opts, err)
	}
	for _, change := range []func(*Command){
		func(c *Command) { c.VUs++ }, func(c *Command) { c.Iterations = 10 },
		func(c *Command) { c.MaxIterations += 2 }, func(c *Command) { c.Duration = "31s" },
		func(c *Command) { c.Executor = "unknown" }, func(c *Command) { c.MaxIterations = 0 },
	} {
		bad := cmd
		change(&bad)
		if _, err := workerLoadOptions(local, bad); err == nil {
			t.Errorf("accepted command exceeding or omitting local limits: %+v", bad)
		}
	}
}

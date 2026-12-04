package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRunCommandReportsRedirectAndFailure(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/final", http.StatusFound)
	})
	mux.HandleFunc("/final", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"run", "--url", server.URL + "/start"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr = %s", code, &stderr)
	}
	var result map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatalf("stdout = %s, want a JSON summary: %v", &stdout, err)
	}
	if result["status"] != "completed" || result["iterations"] != 1.0 || result["http_reqs"] != 2.0 ||
		result["failed_requests"] != 1.0 || result["http_req_failed"] != 0.5 {
		t.Errorf("summary = %v, want 1 completed iteration, 2 requests and 50%% failure rate", result)
	}
	if p95, ok := result["http_req_duration_p95_ms"].(float64); !ok || p95 <= 0 {
		t.Errorf("HTTP p95 in milliseconds = %v, want a positive number", result["http_req_duration_p95_ms"])
	}
}

func TestTimedCommandReportsBudgetExhaustion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"run", "--url", server.URL, "--executor", "constant-vus", "--duration", "30s", "--max-iterations", "3"}, &stdout, &stderr)
	var result report
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil || code != 1 || result.Status != "failed" || result.HTTPRequests != 3 {
		t.Fatalf("code=%d report=%+v stderr=%s err=%v", code, result, stderr.String(), err)
	}
}

func TestRunCommandRejectsInvalidArgs(t *testing.T) {
	for _, args := range [][]string{nil, {"run", "--vus", "bad"}, {"run", "--url", "/relative"}} {
		var stdout, stderr bytes.Buffer
		code := run(t.Context(), args, &stdout, &stderr)
		if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Errorf("args %v: exit code = %d, stdout = %q, stderr = %q", args, code, &stdout, &stderr)
		}
	}
}

func TestRunCommandCanceledBeforeRequests(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("canceled run reached the target")
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"run", "--url", server.URL}, &stdout, &stderr)
	if code != 130 {
		t.Fatalf("exit code = %d, stderr = %s", code, &stderr)
	}
	var result map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result["status"] != "canceled" || result["http_reqs"] != 0.0 || result["iterations"] != 0.0 {
		t.Errorf("summary after cancellation = %v", result)
	}
	for _, key := range []string{"http_req_duration_p95_ms", "http_req_failed"} {
		if v, ok := result[key]; !ok || v != nil {
			t.Errorf("%s = %v (present = %t), want null for an empty run", key, v, ok)
		}
	}
}

func TestArrivalCommandReportsPlannedRateAndDrops(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(100 * time.Millisecond)
	}))
	defer target.Close()
	var out, logs bytes.Buffer
	code := run(t.Context(), []string{"run", "--url", target.URL, "--executor", "constant-arrival-rate",
		"--rate", "40", "--pre-allocated-vus", "1", "--duration", "1s"}, &out, &logs)
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || code != 0 || r.Status != "completed" ||
		r.Rate != 40 || r.TimeUnit != "1s" || r.DroppedIterations <= 0 || r.Iterations != r.HTTPRequests || r.Iterations == 0 || r.FailedRequests != 0 {
		t.Fatalf("code=%d summary=%+v stderr=%s err=%v", code, r, logs.String(), err)
	}
}

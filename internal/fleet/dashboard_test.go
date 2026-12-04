package fleet

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

func unpackReport(t *testing.T, report Report, batches []timedBatch) map[string][]json.RawMessage {
	t.Helper()
	var html bytes.Buffer
	if err := renderDashboard(&html, report, batches); err != nil {
		t.Fatal(err)
	}
	return decodeDashboard(t, html.Bytes())
}

func decodeDashboard(t *testing.T, html []byte) map[string][]json.RawMessage {
	t.Helper()
	_, after, ok := bytes.Cut(html, []byte(dashboardDataTag))
	if !ok {
		t.Fatal("missing upstream report data element")
	}
	body, _, ok := bytes.Cut(after, []byte("</script>"))
	if !ok {
		t.Fatal("unterminated report data")
	}
	gz, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(bytes.TrimSpace(body))))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	events := map[string][]json.RawMessage{}
	dec := json.NewDecoder(gz)
	for {
		var item struct {
			Event string
			Data  json.RawMessage
		}
		if err := dec.Decode(&item); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		events[item.Event] = append(events[item.Event], item.Data)
	}
	return events
}

func TestDashboardUsesReceiptWindowsAndGlobalRawTrend(t *testing.T) {
	t0 := time.Date(2026, 1, 3, 12, 4, 1, 0, time.UTC)
	batches := []timedBatch{
		{At: t0.Add(2100 * time.Millisecond), Batch: engine.Batch{Iterations: 1, Requests: 1, Failures: 1, RateSamples: 1, Durations: []float64{100}}},
		{At: t0.Add(100 * time.Millisecond), Batch: engine.Batch{Iterations: 3, Requests: 3, RateSamples: 3, Durations: []float64{1, 2, 3}}},
	}
	report := Report{ID: "run-a", Status: "completed", Complete: true, CreatedAt: t0,
		Thresholds: []ThresholdResult{{Metric: "http_req_failed", Expression: "rate<0.1", Status: "failed"}}}
	events := unpackReport(t, report, batches)
	if len(events["snapshot"]) != 3 || len(events["threshold"]) != 1 {
		t.Fatalf("unexpected snapshots or thresholds: %v", events)
	}
	rows := func(data json.RawMessage) [][]float64 {
		t.Helper()
		var v [][]float64
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if len(v) != 5 {
			t.Fatalf("unexpected metric rows %v", v)
		}
		return v
	}
	first, empty, last := rows(events["snapshot"][0]), rows(events["snapshot"][1]), rows(events["snapshot"][2])
	if first[2][0] != 3 || last[2][0] != 1 || len(empty[1]) != 0 || len(empty[0]) != 0 || empty[2][0] != 0 ||
		first[4][0] != float64(t0.UnixMilli()) || last[4][0] != float64(t0.Add(2*time.Second).UnixMilli()) {
		t.Fatalf("receipt windows: %v %v %v", first, empty, last)
	}
	total := rows(events["cumulative"][0])
	if math.Abs(total[0][5]-85.45) > .0001 || total[1][0] != .25 || total[2][0] != 4 || total[3][0] != 4 {
		t.Fatalf("invalid pooled trend or rates: %v", total)
	}
}

func TestDashboardEmptyAndShortReports(t *testing.T) {
	now := time.Now().UTC()
	report := Report{ID: "run-b", Status: "canceled", CreatedAt: now}
	empty := unpackReport(t, report, nil)
	if len(empty["snapshot"]) != 0 || !strings.Contains(string(empty["config"][0]), "尚未收到") {
		t.Fatal("empty run has a misleading chart")
	}
	one := unpackReport(t, report, []timedBatch{{At: now, Batch: engine.Batch{Iterations: 1}}})
	if len(one["snapshot"]) != 1 || strings.Contains(string(one["config"][0]), "\"kind\":\"chart\"") {
		t.Fatal("single real point must produce a summary-only report")
	}
}

func TestArrivalDashboardIncludesDropOnlyWindows(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	report := Report{Plan: Plan{Executor: "constant-arrival-rate", Rate: 20, TimeUnit: "1s", Duration: "30s"}, CreatedAt: t0,
		Totals: Totals{Iterations: 1, Requests: 1, DroppedIterations: new(int64(7))}}
	events := unpackReport(t, report, []timedBatch{
		{At: t0, Batch: engine.Batch{DroppedIterations: 7}},
		{At: t0.Add(time.Second), Batch: engine.Batch{Iterations: 1, Requests: 1, Durations: []float64{10}}},
	})
	if !strings.Contains(string(events["metric"][0]), "dropped_iterations") || !strings.Contains(string(events["config"][0]), "丢弃迭代 7") {
		t.Fatal("missing drop metric or metadata")
	}
	for _, event := range []string{"start", "stop", "snapshot", "cumulative"} {
		var rows [][]float64
		if err := json.Unmarshal(events[event][0], &rows); err != nil || len(rows) != 6 || len(rows[5]) != 1 {
			t.Fatalf("%s: %v %v", event, rows, err)
		}
		if event == "snapshot" && (rows[0][0] != 7 || rows[3][0] != 0) {
			t.Fatalf("drop-only window: %v", rows)
		}
		if event == "cumulative" && (rows[0][0] != 7 || rows[3][0] != 1 || rows[4][0] != 1) {
			t.Fatalf("cumulative: %v", rows)
		}
	}
}

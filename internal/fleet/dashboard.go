// The HTML exporter below adapts grafana/k6 v2.4.0 internal/dashboard/report.go.
// SPDX-FileCopyrightText: 2023 Iván Szkiba
// SPDX-FileCopyrightText: 2023 Raintank, Inc. dba Grafana Labs
// SPDX-License-Identifier: AGPL-3.0-only
// SPDX-License-Identifier: MIT

package fleet

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	assets "github.com/grafana/xk6-dashboard-assets"
)

// This marker and the gzip/base64 stream order are the upstream report contract.
const dashboardDataTag = "<script id=\"data\" type=\"application/json; charset=utf-8; gzip; base64\">"

func renderDashboard(out io.Writer, report Report, batches []timedBatch) error {
	prefix, suffix, ok := bytes.Cut(assets.Report(), []byte(dashboardDataTag))
	if !ok {
		return errors.New("dashboard report template has no data element")
	}
	if _, err := out.Write(prefix); err != nil {
		return err
	}
	if _, err := io.WriteString(out, dashboardDataTag); err != nil {
		return err
	}
	b64 := base64.NewEncoder(base64.StdEncoding, out)
	gz := gzip.NewWriter(b64)
	if err := writeDashboardEvents(gz, report, batches); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	if err := b64.Close(); err != nil {
		return err
	}
	_, err := out.Write(suffix)
	return err
}

type dashboardEvent struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

// Windows are based on sun's first acceptance of each batch, including intermittent
// gaps. The adaptive whole-second period bounds the size of long-running charts.
func dashboardWindows(batches []timedBatch) (time.Time, time.Time, time.Duration, []aggregate, aggregate) {
	var total aggregate
	if len(batches) == 0 {
		return time.Time{}, time.Time{}, time.Second, nil, total
	}
	first, last := batches[0].At, batches[0].At
	for _, b := range batches {
		if b.At.Before(first) {
			first = b.At
		}
		if b.At.After(last) {
			last = b.At
		}
	}
	base := first.UTC().Truncate(time.Second)
	span := last.Sub(base) / time.Second
	const maxPoints = 1024
	step := time.Duration(span/maxPoints+1) * time.Second
	windows := make([]aggregate, int(last.Sub(base)/step)+1)
	for _, b := range batches {
		windows[b.At.Sub(base)/step].merge(b.Batch)
		total.merge(b.Batch)
	}
	return base, last, step, windows, total
}

func writeDashboardEvents(out io.Writer, report Report, batches []timedBatch) error {
	base, last, step, windows, total := dashboardWindows(batches)
	width := time.Duration(len(windows)) * step
	start := report.CreatedAt
	if start.IsZero() {
		start = base
	}
	if last.IsZero() {
		last = start
	}
	cfg := dashboardConfig(report, len(windows), step)
	enc := json.NewEncoder(out)
	emit := func(event string, data any) error { return enc.Encode(dashboardEvent{event, data}) }
	checks, failed := map[string][]string{}, map[string][]string{}
	for _, t := range report.Thresholds {
		checks[t.Metric] = append(checks[t.Metric], t.Expression)
		if t.Status == "failed" {
			failed[t.Metric] = append(failed[t.Metric], t.Expression)
		}
	}
	params := map[string]any{
		"period": step.Milliseconds(), "thresholds": checks,
		"aggregates": map[string][]string{
			"counter": {"count", "rate"}, "rate": {"rate"}, "gauge": {"value"},
			"trend": {"avg", "max", "med", "min", "p(90)", "p(95)", "p(99)"},
		},
	}
	metricDefs := map[string]map[string]string{
		"http_req_duration": {"type": "trend", "contains": "time"}, "http_req_failed": {"type": "rate"},
		"http_reqs": {"type": "counter"}, "iterations": {"type": "counter"}, "time": {"type": "gauge", "contains": "time"},
	}
	includeDrops := report.Plan.Executor == "constant-arrival-rate"
	if includeDrops {
		metricDefs["dropped_iterations"] = map[string]string{"type": "counter"}
	}
	for _, e := range []dashboardEvent{{"config", cfg}, {"param", params}, {"metric", metricDefs}} {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	if !start.IsZero() {
		if err := emit("start", dashboardClock(start, includeDrops)); err != nil {
			return err
		}
	}
	for i := range windows {
		at := base.Add(time.Duration(i) * step)
		if err := emit("snapshot", dashboardRows(&windows[i], at, step, includeDrops)); err != nil {
			return err
		}
	}
	if !last.IsZero() {
		if err := emit("stop", dashboardClock(last, includeDrops)); err != nil {
			return err
		}
		if err := emit("cumulative", dashboardRows(&total, last, width, includeDrops)); err != nil {
			return err
		}
	}
	if len(failed) != 0 {
		return emit("threshold", failed)
	}
	return nil
}

// The frontend indexes rows by metric name in lexical order and columns by param.aggregates.
// Empty arrays represent missing measurements. Counter zero is a valid observation.
func dashboardClock(at time.Time, includeDrops bool) [][]float64 {
	rows := [][]float64{{}, {}, {}, {}, {float64(at.UnixMilli())}}
	if includeDrops {
		rows = slices.Insert(rows, 0, []float64{})
	}
	return rows
}

func dashboardRows(a *aggregate, at time.Time, period time.Duration, includeDrops bool) [][]float64 {
	rows := dashboardClock(at, false)
	if !a.durations.IsEmpty() {
		f := a.durations.Format(period)
		rows[0] = []float64{f["avg"], f["max"], f["med"], f["min"], f["p(90)"], f["p(95)"], a.durations.P(.99)}
	}
	if !a.failures.IsEmpty() {
		rows[1] = []float64{a.failures.Format(period)["rate"]}
	}
	rows[2] = []float64{a.requests.Value, a.requests.Rate(period)}
	rows[3] = []float64{a.iterations.Value, a.iterations.Rate(period)}
	if includeDrops {
		rows = slices.Insert(rows, 0, []float64{a.dropped.Value, a.dropped.Rate(period)})
	}
	return rows
}

func dashboardConfig(report Report, windowCount int, step time.Duration) map[string]any {
	panel := func(kind, title, expr string) map[string]any {
		return map[string]any{"id": title, "title": title, "kind": kind, "series": []map[string]string{{"query": expr}}}
	}
	sections := []map[string]any{}
	if windowCount > 0 {
		sections = append(sections, map[string]any{"id": "totals", "panels": []any{
			panel("summary", "请求与迭代", "[?!tags && counter]"),
			panel("summary", "HTTP 失败率", "[?!tags && rate]"),
			panel("summary", "HTTP 请求耗时", "[?!tags && trend]"),
		}})
	}
	if windowCount > 1 {
		sections = append(sections, map[string]any{"id": "timeline", "title": "中心端接收时间线", "panels": []any{
			panel("chart", "每秒接收的请求样本", "http_reqs[?!tags && rate]"),
			panel("chart", "HTTP 请求耗时 p95", "http_req_duration[?!tags && p95]"),
			panel("chart", "HTTP 失败率", "http_req_failed[?!tags && rate]"),
		}})
	}
	integrity := "结果不完整"
	if report.Complete {
		integrity = "结果完整"
	}
	info := []string{fmt.Sprintf("运行 %s · 状态 %s · %s。", report.ID, report.Status, integrity)}
	plan := report.Plan
	if plan.Executor == "constant-arrival-rate" {
		info = append(info, fmt.Sprintf("目标每 %s 启动 %d 次迭代，计划时长 %s，已完成 %d 轮、已接收 %d 次 HTTP 请求。", plan.TimeUnit, plan.Rate, plan.Duration, report.Totals.Iterations, report.Totals.Requests))
		if dropped := report.Totals.DroppedIterations; dropped != nil {
			info = append(info, fmt.Sprintf("丢弃迭代 %d 轮。", *dropped))
		}
	} else if plan.Executor == "constant-vus" {
		info = append(info, fmt.Sprintf("固定并发 %d VU，计划时长 %s，实际完成 %d 轮。", plan.VUs, plan.Duration, report.Totals.Iterations))
	} else if plan.Iterations > 0 {
		info = append(info, fmt.Sprintf("共享迭代 %d VU，实际完成 %d / %d 轮。", plan.VUs, report.Totals.Iterations, plan.Iterations))
	}
	if plan.Scenario != "" {
		info = append(info, fmt.Sprintf("HTTP 场景 %s %s。", plan.Scenario, plan.ScenarioVersion))
	}
	switch windowCount {
	case 0:
		info = append(info, "中心端尚未收到指标样本。")
	case 1:
		info = append(info, "全部样本位于同一中心端接收窗口，仅展示全场摘要。")
	}
	if windowCount != 0 {
		info = append(info, fmt.Sprintf("按 sun 首次接收批次的时间分窗，每窗 %s。计数器速率按完整接收窗口折算；请求耗时取自压力节点。", step))
	}
	for _, t := range report.Thresholds {
		info = append(info, fmt.Sprintf("%s %s · %s。", t.Metric, t.Expression, t.Status))
	}
	tab := map[string]any{"id": "run", "title": "mini-k6 压测报告", "summary": strings.Join(info, " "), "sections": sections}
	return map[string]any{"title": "mini-k6", "tabs": []any{tab}}
}

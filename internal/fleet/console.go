package fleet

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

//go:embed web
var consoleFiles embed.FS

func (c *Controller) registerConsole() {
	root, err := fs.Sub(consoleFiles, "web")
	if err != nil {
		panic(err)
	}
	files := http.FileServerFS(root)
	c.mux.Handle("GET /assets/{file}", http.StripPrefix("/assets", files))
	c.mux.Handle("GET /{$}", files)
	c.mux.HandleFunc("GET /v1/nodes", c.adminHandler(c.nodes))
	c.mux.HandleFunc("GET /v1/runs", c.adminHandler(c.history))
	c.mux.HandleFunc("GET /v1/runs/{id}/report.html", c.adminHandler(c.export))
}

func (c *Controller) adminHandler(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r, c.admin) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

type nodeStatus struct {
	Executors []string                `json:"executors,omitempty"`
	Scenarios map[string]ScenarioInfo `json:"scenarios,omitempty"`
	Node      string                  `json:"node"`
	Status    string                  `json:"status"`
}

func (c *Controller) nodes(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	now := c.now()
	err := c.advance(now)
	list := make([]nodeStatus, 0, len(c.tokens))
	for name := range c.tokens {
		status := "offline"
		m, ok := c.members[name]
		if ok && now.Sub(m.lastSeen) < c.lease {
			status = "online"
			if run := c.current; run != nil && !run.finished {
				if n := run.nodes[name]; n != nil && n.session == m.Session && n.lost == "" && !n.ledger.complete() {
					status = "busy"
				}
			}
		}
		list = append(list, nodeStatus{Node: name, Status: status, Executors: m.Executors, Scenarios: m.Scenarios})
	}
	c.mu.Unlock()
	slices.SortFunc(list, func(a, b nodeStatus) int { return strings.Compare(a.Node, b.Node) })
	writeResponse(w, list, err)
}

func (c *Controller) history(w http.ResponseWriter, r *http.Request) {
	limit, offset := 50, 0
	q := r.URL.Query()
	var err error
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
	}
	if err == nil && q.Has("offset") {
		offset, err = strconv.Atoi(q.Get("offset"))
	}
	if err != nil || limit < 1 || limit > 100 || offset < 0 {
		http.Error(w, "limit must be 1..100 and offset nonnegative", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	list := []Report{}
	if err = c.advance(c.now()); err == nil {
		if c.store != nil {
			list, err = c.store.list(limit, offset)
			if err != nil {
				err = storageError{err}
			} else {
				for i := range list {
					if run := c.current; run != nil && run.id == list[i].ID && !run.finished {
						list[i] = run.snapshot()
					}
				}
			}
		} else {
			for _, run := range []*fleetRun{c.current, c.previous} {
				if run != nil {
					list = append(list, run.snapshot())
				}
			}
			list = list[min(offset, len(list)):]
			list = list[:min(limit, len(list))]
		}
	}
	c.mu.Unlock()
	writeResponse(w, list, err)
}

func (c *Controller) export(w http.ResponseWriter, r *http.Request) {
	if c.store == nil {
		http.Error(w, "run database required", http.StatusServiceUnavailable)
		return
	}
	// Read the report and corresponding accepted batches as one point-in-time view.
	c.mu.Lock()
	report, err := c.lookup(r.PathValue("id"), false)
	var batches []timedBatch
	if err == nil {
		batches, err = c.store.batches(report.ID)
		if err != nil {
			err = storageError{err}
		}
	}
	c.mu.Unlock()
	if err != nil {
		writeResponse(w, nil, err)
		return
	}
	var out bytes.Buffer
	if err := renderDashboard(&out, report, batches); err != nil {
		http.Error(w, "cannot render report", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "mini-k6-"+report.ID+".html"))
	_, _ = out.WriteTo(w)
}

package fleet

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sine-io/mini-k6/engine"
)

// Store is the durable run history of one sun process. Binaries opening a store
// must register the pure Go "sqlite" database/sql driver.
type Store struct {
	db *sql.DB
}

type timedBatch struct {
	At    time.Time
	Batch engine.Batch
}

const schema = `
CREATE TABLE IF NOT EXISTS runs (
	id TEXT PRIMARY KEY NOT NULL,
	created_at INTEGER NOT NULL,
	terminal INTEGER NOT NULL DEFAULT 0,
	report BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_newest ON runs(created_at DESC);
CREATE TABLE IF NOT EXISTS batches (
	run_id TEXT NOT NULL REFERENCES runs(id),
	node TEXT NOT NULL,
	seq INTEGER NOT NULL,
	received_at INTEGER NOT NULL,
	payload BLOB NOT NULL,
	PRIMARY KEY(run_id,node,seq)
);
CREATE INDEX IF NOT EXISTS batches_by_time ON batches(run_id,received_at);
`

// OpenStore opens or creates a SQLite database and finalizes unfinished runs as
// interrupted. Only one server owns the file, including during recovery.
func OpenStore(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("empty SQLite database path")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &Store{db: db}
	// Select exclusive locking before WAL. The retained connection keeps the
	// write lock between transactions, so another server cannot start recovery.
	_, err = db.Exec("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;" + schema)
	if err == nil {
		err = s.recover()
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open SQLite run history: %w", err)
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) begin(plan Plan, report Report) error {
	report.Plan = plan
	data, err := json.Marshal(report)
	if err != nil {
		return err
	}
	_, err = s.db.Exec("INSERT INTO runs(id,created_at,report) VALUES(?,?,?)", report.ID, report.CreatedAt.UnixNano(), data)
	return err
}

// add commits the entire validated batch before the controller acknowledges it.
// Replaying identical bytes preserves the original reception timestamp.
func (s *Store) add(id, node string, seq int, batch engine.Batch, at time.Time) error {
	data, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	res, err := s.db.Exec(`INSERT INTO batches(run_id,node,seq,received_at,payload)
		SELECT id,?,?,?,? FROM runs WHERE id=? AND terminal=0
		ON CONFLICT(run_id,node,seq) DO UPDATE SET payload=excluded.payload
		WHERE batches.payload=excluded.payload`, node, seq, at.UnixNano(), data, id)
	return requireUpdate(res, err, "unknown or terminal run, or conflicting batch")
}

func (s *Store) save(report Report) error   { return s.writeReport(report, false) }
func (s *Store) finish(report Report) error { return s.writeReport(report, true) }

func (s *Store) writeReport(report Report, terminal bool) error {
	data, err := json.Marshal(report)
	if err != nil {
		return err
	}
	res, err := s.db.Exec(`UPDATE runs SET report=?,terminal=? WHERE id=? AND
		(terminal=0 OR (terminal=? AND report=?))`, data, terminal, report.ID, terminal, data)
	return requireUpdate(res, err, "unknown run or conflicting terminal report")
}

func requireUpdate(res sql.Result, err error, problem string) error {
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && count == 0 {
		return errors.New(problem)
	}
	return err
}

func (s *Store) report(id string) (Report, error) {
	var r Report
	var data []byte
	if err := s.db.QueryRow("SELECT report FROM runs WHERE id=?", id).Scan(&data); err != nil {
		return r, err
	}
	err := json.Unmarshal(data, &r)
	return r, err
}

func (s *Store) list(limit, offset int) ([]Report, error) {
	rows, err := s.db.Query("SELECT report FROM runs ORDER BY created_at DESC,rowid DESC LIMIT ? OFFSET ?", limit, offset)
	if err != nil {
		return nil, err
	}
	return readReports(rows)
}

func readReports(rows *sql.Rows) ([]Report, error) {
	defer rows.Close()
	reports := []Report{}
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		var r Report
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, err
		}
		reports = append(reports, r)
	}
	return reports, rows.Err()
}

type batchReader interface {
	Query(string, ...any) (*sql.Rows, error)
}

func visitBatches(q batchReader, id string, visit func(string, timedBatch)) error {
	rows, err := q.Query(`SELECT node,received_at,payload FROM batches WHERE run_id=? ORDER BY received_at,rowid`, id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var node string
		var nanos int64
		var data []byte
		if err := rows.Scan(&node, &nanos, &data); err != nil {
			return err
		}
		var b engine.Batch
		if err := json.Unmarshal(data, &b); err != nil {
			return err
		}
		visit(node, timedBatch{At: time.Unix(0, nanos).UTC(), Batch: b})
	}
	return rows.Err()
}

func (s *Store) batches(id string) ([]timedBatch, error) {
	batches := []timedBatch{}
	err := visitBatches(s.db, id, func(_ string, b timedBatch) { batches = append(batches, b) })
	return batches, err
}

func (s *Store) recover() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.Query("SELECT report FROM runs WHERE terminal=0")
	if err != nil {
		return err
	}
	reports, err := readReports(rows)
	if err != nil {
		return err
	}
	for _, r := range reports {
		nodes := make(map[string]*NodeReport, len(r.Nodes))
		for i := range r.Nodes {
			n := &r.Nodes[i]
			n.Iterations, n.Requests = 0, 0
			if r.Plan.Executor == "constant-arrival-rate" {
				n.DroppedIterations = new(int64)
			}
			nodes[n.Node] = n
		}
		receipts := make(map[string]int, len(nodes))
		var all aggregate
		err := visitBatches(tx, r.ID, func(node string, b timedBatch) {
			all.merge(b.Batch)
			if n := nodes[node]; n != nil {
				receipts[node]++
				n.Iterations += b.Batch.Iterations
				n.Requests += b.Batch.Requests
				if n.DroppedIterations != nil {
					*n.DroppedIterations += b.Batch.DroppedIterations
				}
			}
		})
		if err != nil {
			return err
		}
		for _, n := range nodes {
			// A last batch may have arrived after its End was checkpointed.
			if n.LastSeq != nil {
				n.Complete = *n.LastSeq == receipts[n.Node]
			}
			if !n.Complete {
				n.Status = "interrupted"
				if n.Error == "" {
					n.Error = "sun restarted before the shard stream was complete"
				}
			} else if n.Status == "completed" && !r.Plan.validCounts(n.Iterations, n.Requests, n.ExpectedIterations) {
				n.Status, n.Error = "failed", "completed stream counts are inconsistent with the workload"
			}
		}
		r.Status, r.Complete, r.Totals = "interrupted", false, all.totals(r.Plan.Executor == "constant-arrival-rate")
		rules, err := compileThresholds(r.Plan.Thresholds)
		if err != nil {
			return err
		}
		r.Thresholds = evaluateThresholds(rules, &all, false)
		data, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if _, err := tx.Exec("UPDATE runs SET report=?,terminal=1 WHERE id=?", data, r.ID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

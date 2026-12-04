// Package fleet coordinates one finite workload on registered workers.
package fleet

import (
	"time"

	"github.com/sine-io/mini-k6/engine"
)

const Protocol = "mini-k6/fleet/1"
const MaxIterations = 1000000
const MaxVUs = 64
const maxPlanDuration = 10 * time.Minute

type Plan struct {
	Rate            int64               `json:"rate,omitempty"`
	TimeUnit        string              `json:"time_unit,omitempty"`
	PreAllocatedVUs int64               `json:"pre_allocated_vus,omitempty"`
	MaxVUs          int64               `json:"max_vus,omitempty"`
	Executor        string              `json:"executor,omitempty"`
	Duration        string              `json:"duration,omitempty"`
	Scenario        string              `json:"scenario,omitempty"`
	ScenarioVersion string              `json:"scenario_version,omitempty"`
	MaxIterations   int64               `json:"max_iterations,omitempty"`
	Thresholds      map[string][]string `json:"thresholds,omitempty"`
	Nodes           []string            `json:"nodes"`
	VUs             int64               `json:"vus,omitempty"`
	Iterations      int64               `json:"iterations,omitempty"`
}

type Identity struct {
	Node    string `json:"node"`
	Session string `json:"session"`
	RunID   string `json:"run_id,omitempty"`
}

type Poll struct {
	Executors     []string                `json:"executors,omitempty"`
	Scenarios     map[string]ScenarioInfo `json:"scenarios,omitempty"`
	MaxVUs        int64                   `json:"max_vus,omitempty"`
	MaxIterations int64                   `json:"max_iterations,omitempty"`
	MaxDuration   string                  `json:"max_duration,omitempty"`
	Identity
	Version string `json:"version"`
	Target  string `json:"target"` // hash of the operator-configured URL
	Ready   bool   `json:"ready,omitempty"`
}

type Command struct {
	Rate                int64        `json:"rate,omitempty"`
	TimeUnit            string       `json:"time_unit,omitempty"`
	PreAllocatedVUs     int64        `json:"pre_allocated_vus,omitempty"`
	MaxVUs              int64        `json:"max_vus,omitempty"`
	Executor            string       `json:"executor,omitempty"`
	Duration            string       `json:"duration,omitempty"`
	Scenario            string       `json:"scenario,omitempty"`
	ScenarioVersion     string       `json:"scenario_version,omitempty"`
	MaxIterations       int64        `json:"max_iterations,omitempty"`
	ScenarioFingerprint string       `json:"scenario_fingerprint,omitempty"`
	Action              string       `json:"action"` // idle, prepare, wait, start, cancel
	RunID               string       `json:"run_id,omitempty"`
	VUs                 int64        `json:"vus,omitempty"`
	Iterations          int64        `json:"iterations,omitempty"`
	Shard               engine.Shard `json:"shard,omitempty"`
	LeaseMillis         int64        `json:"lease_ms"`
}

type Delivery struct {
	Identity
	Seq   int          `json:"seq"` // starts at 1
	Batch engine.Batch `json:"batch"`
}

type End struct {
	StartedAt time.Time `json:"started_at,omitzero"`
	Identity
	LastSeq int    `json:"last_seq"` // zero for an empty stream
	Status  string `json:"status"`   // completed, canceled, failed
	Error   string `json:"error,omitempty"`
}

type Totals struct {
	DroppedIterations *int64   `json:"dropped_iterations,omitempty"`
	Iterations        int64    `json:"iterations"`
	Requests          int64    `json:"http_reqs"`
	Failures          int64    `json:"failed_requests"`
	RateSamples       int64    `json:"rate_samples"`
	FailureRate       *float64 `json:"http_req_failed"`
	P95               *float64 `json:"http_req_duration_p95_ms"`
}

type NodeReport struct {
	DroppedIterations  *int64    `json:"dropped_iterations,omitempty"`
	AllocatedVUs       *int64    `json:"allocated_vus,omitempty"`
	LastSeq            *int      `json:"last_seq,omitempty"` // declared by this shard when it ends
	Iterations         int64     `json:"iterations"`
	Requests           int64     `json:"http_reqs"`
	StartedAt          time.Time `json:"started_at,omitzero"`
	Node               string    `json:"node"`
	Status             string    `json:"status"`
	Complete           bool      `json:"complete"`
	ExpectedIterations *int64    `json:"expected_iterations,omitempty"`
	Error              string    `json:"error,omitempty"`
}

type Report struct {
	ScenarioFingerprint string            `json:"scenario_fingerprint,omitempty"`
	CreatedAt           time.Time         `json:"created_at"`
	Plan                Plan              `json:"plan"`
	Thresholds          []ThresholdResult `json:"thresholds,omitempty"`
	ID                  string            `json:"id"`
	Status              string            `json:"status"`   // preparing, running, canceling, completed, canceled, failed, incomplete, interrupted
	Complete            bool              `json:"complete"` // all shard streams ended and all declared batches arrived
	Totals              Totals            `json:"totals"`
	Nodes               []NodeReport      `json:"nodes"`
}

type WorkerConfig struct {
	Sun, Node, Token, Target string
	ScenariosFile            string
	MaxDuration              time.Duration
	MaxVUs, MaxIterations    int64 // locally authorized per-shard limits
	PollInterval             time.Duration
}

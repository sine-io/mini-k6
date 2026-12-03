package engine

import (
	"context"
	"sync/atomic"

	"github.com/sine-io/mini-k6/errext"
)

// A timed shard checks its budget before starting each request. If a VU runs
// out, admitted VUs can finish their HTTP and iteration samples before abort.
type requestBudget struct {
	toStart  atomic.Int64
	toFinish atomic.Int64
	drained  chan struct{}
}

func newRequestBudget(limit int64) *requestBudget {
	b := &requestBudget{drained: make(chan struct{})}
	b.toStart.Store(limit)
	b.toFinish.Store(limit)
	if limit == 0 {
		close(b.drained)
	}
	return b
}

func (b *requestBudget) start(ctx context.Context) error {
	if b.toStart.Add(-1) >= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.drained:
		return &errext.InterruptError{Reason: "request budget exhausted before the configured duration"}
	}
}

func (b *requestBudget) finish() {
	if b.toFinish.Add(-1) == 0 {
		close(b.drained)
	}
}

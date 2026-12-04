package executor

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/sine-io/mini-k6/lib"
)

// activeVUPool controls the activeVUs
// executing the received requests for iterations.
type activeVUPool struct {
	iterations chan struct{}
	running    atomic.Uint64
	execState  *lib.ExecutionState
	wg         sync.WaitGroup
}

// newActiveVUPool returns an activeVUPool.
func newActiveVUPool(es *lib.ExecutionState) *activeVUPool {
	return &activeVUPool{
		iterations: make(chan struct{}),
		execState:  es,
	}
}

// TryRunIteration invokes a request to execute a new iteration.
// When there are no available VUs to process the request
// then false is returned.
func (p *activeVUPool) TryRunIteration() bool {
	select {
	case p.iterations <- struct{}{}:
		return true
	default:
		return false
	}
}

// Running returns the number of the currently running VUs.
func (p *activeVUPool) Running() uint64 {
	return p.running.Load()
}

// AddVU adds the active VU to the pool of VUs for handling the incoming
// requests. When a new request is accepted the runfn function is executed. This
// is also when we change the global active VUs counter, since it results in a
// more accurate report of VUs that are _actually_ active.
func (p *activeVUPool) AddVU(ctx context.Context, avu lib.ActiveVU, runfn func(context.Context, lib.ActiveVU) bool) {
	p.wg.Add(1)
	ch := make(chan struct{})
	go func() {
		defer p.wg.Done()

		close(ch)
		for range p.iterations {
			p.running.Add(uint64(1))
			p.execState.ModCurrentlyActiveVUsCount(+1)
			runfn(ctx, avu)
			p.execState.ModCurrentlyActiveVUsCount(-1)
			p.running.Add(^uint64(0))
		}
	}()
	<-ch
}

// Close stops the pool from accepting requests
// then it will wait for all on-going iterations to complete.
func (p *activeVUPool) Close() {
	close(p.iterations)
	p.wg.Wait()
}

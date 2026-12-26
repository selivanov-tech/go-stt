package queue

import (
	"context"
	"errors"
	"sync"
)

// ErrClosed is returned by Submit after the queue has shut down.
var ErrClosed = errors.New("queue is shut down")

// InProc is a bounded in-process worker pool. The ids channel is never closed;
// shutdown is signalled by cancelling ctx. That way no Submit pins a lock across
// a blocking send, so Shutdown's deadline always wins.
type InProc struct {
	workers int
	ids     chan string
	wg      sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc
}

func NewInProc(workers, buffer int) *InProc {
	if workers < 1 {
		workers = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &InProc{
		workers: workers,
		ids:     make(chan string, buffer),
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (q *InProc) Consume(h Handler) {
	for range q.workers {
		q.wg.Go(func() { q.worker(h) })
	}
}

func (q *InProc) worker(h Handler) {
	for {
		select {
		case id := <-q.ids:
			h(q.ctx, id)
		case <-q.ctx.Done():
			return
		}
	}
}

func (q *InProc) Submit(id string) error {
	if q.ctx.Err() != nil {
		return ErrClosed
	}
	select {
	case q.ids <- id:
		return nil
	case <-q.ctx.Done():
		return ErrClosed
	}
}

func (q *InProc) Shutdown(ctx context.Context) error {
	q.cancel()
	done := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

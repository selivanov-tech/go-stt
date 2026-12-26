// Package queue is a queue of job ids behind an interface, so the in-process one can be
// swapped for an external queue later. The job itself is in the store.
package queue

import "context"

// Handler works on one job. A stopping queue ends ctx.
type Handler func(ctx context.Context, id string)

type Queue interface {
	Submit(id string) error
	// Consume starts to pass ids to h, several at once. Call it one time.
	Consume(h Handler)
	Shutdown(ctx context.Context) error
}

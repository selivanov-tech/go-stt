// Package drain counts the work that a clean stop has to wait for.
package drain

import (
	"context"
	"sync"
)

// Tracker lets work in until Stop, and says when the last of it is done.
type Tracker struct {
	mu       sync.Mutex
	active   int
	stopping context.Context
	stop     context.CancelFunc
	idle     chan struct{}
}

func New() *Tracker {
	t := &Tracker{idle: make(chan struct{})}
	t.stopping, t.stop = context.WithCancel(context.Background())
	return t
}

// Enter starts a piece of work, or refuses it after Stop. After true the caller must
// call Leave.
func (t *Tracker) Enter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopping.Err() != nil {
		return false
	}
	t.active++
	return true
}

// Add starts a piece of work that follows from one the caller is still inside of, so it
// is let in after Stop too.
func (t *Tracker) Add() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active++
}

func (t *Tracker) Leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active--
	if t.active == 0 && t.stopping.Err() != nil {
		close(t.idle)
	}
}

// Stop refuses further work and returns how much is still going on. Call it one time.
func (t *Tracker) Stop() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stop()
	if t.active == 0 {
		close(t.idle)
	}
	return t.active
}

// Stopping ends when Stop is called.
func (t *Tracker) Stopping() context.Context { return t.stopping }

// Idle is closed when Stop was called and no work is left.
func (t *Tracker) Idle() <-chan struct{} { return t.idle }

// Package limit bounds the work of the whole service: how many transcriptions run
// at once, and how many admitted requests may exist beside them.
package limit

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// ErrFull is returned by Enter when every place is taken.
var ErrFull = errors.New("too many requests waiting")

// Priority orders the waiting requests: a free slot goes to High first.
type Priority int

const (
	Low Priority = iota
	High
)

// Gate has a number of transcription slots and a number of places. A request takes
// a place in Enter (or is refused at once), a slot in Wait, gives the slot back in
// Done and the place in Leave.
type Gate struct {
	mu      sync.Mutex
	slots   int // free slots
	places  int // free places; below zero after Reserve
	waiting [2][]chan struct{}
}

// New allows running transcriptions at once and waiting more requests beside them.
func New(running, waiting int) *Gate {
	running = max(running, 1)
	return &Gate{slots: running, places: running + max(waiting, 0)}
}

// Enter takes a place without blocking. The caller must call Leave.
func (g *Gate) Enter(p Priority) (*Ticket, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.places <= 0 {
		return nil, ErrFull
	}
	g.places--
	return &Ticket{gate: g, priority: p}, nil
}

// Reserve takes a place even when none is free, for work that was admitted before. New
// requests are refused until enough places are given back. The caller must call Leave.
func (g *Gate) Reserve(p Priority) *Ticket {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.places--
	return &Ticket{gate: g, priority: p}
}

// Ticket is one admitted request. Its methods are called from one goroutine at a time.
type Ticket struct {
	gate     *Gate
	priority Priority
	running  bool
	left     bool
}

// Wait blocks until the request may transcribe, or until ctx ends.
func (t *Ticket) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := t.gate
	g.mu.Lock()
	if g.slots > 0 {
		g.slots--
		t.running = true
		g.mu.Unlock()
		return nil
	}
	turn := make(chan struct{})
	g.waiting[t.priority] = append(g.waiting[t.priority], turn)
	g.mu.Unlock()

	select {
	case <-turn:
		t.running = true
		return nil
	case <-ctx.Done():
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	line := g.waiting[t.priority]
	if i := slices.Index(line, turn); i >= 0 {
		g.waiting[t.priority] = slices.Delete(line, i, i+1)
	} else {
		g.freeSlot() // the slot was handed over while ctx ended
	}
	return ctx.Err()
}

// Done gives the slot back; the request keeps its place. Repeated calls do nothing.
func (t *Ticket) Done() {
	if !t.running {
		return
	}
	t.running = false
	t.gate.mu.Lock()
	defer t.gate.mu.Unlock()
	t.gate.freeSlot()
}

// Leave gives back the place, and the slot if it is still held. Repeated calls do nothing.
func (t *Ticket) Leave() {
	t.Done()
	if t.left {
		return
	}
	t.left = true
	t.gate.mu.Lock()
	defer t.gate.mu.Unlock()
	t.gate.places++
}

// freeSlot hands the slot to the next waiting request. g.mu must be held.
func (g *Gate) freeSlot() {
	for _, p := range []Priority{High, Low} {
		if line := g.waiting[p]; len(line) > 0 {
			g.waiting[p] = line[1:]
			close(line[0])
			return
		}
	}
	g.slots++
}

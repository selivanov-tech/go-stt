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

// Priority orders the waiting requests: a free slot goes to High first, then to Low, then
// to Long.
type Priority int

const (
	Low Priority = iota
	High
	Long  // a piece of a long recording; see LimitLong
	alone // see WaitAlone
	priorities
)

// Gate has a number of transcription slots and a number of places. A request takes
// a place in Enter (or is refused at once), a slot in Wait, gives the slot back in
// Done and the place in Leave.
type Gate struct {
	mu       sync.Mutex
	capacity int // all slots
	slots    int // free slots
	places   int // free places; below zero after Reserve
	long     int // slots held by Long
	maxLong  int
	solo     bool // the only running request must stay the only one
	waiting  [priorities][]chan struct{}
}

// New allows running transcriptions at once and waiting more requests beside them.
func New(running, waiting int) *Gate {
	running = max(running, 1)
	return &Gate{capacity: running, slots: running, places: running + max(waiting, 0), maxLong: running}
}

// LimitLong bounds how many slots Long may hold at once, so that others find one free.
// Call it before the gate is used.
func (g *Gate) LimitLong(n int) { g.maxLong = min(max(n, 1), g.capacity) }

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
	held     Priority // of the slot, while running
	running  bool
	left     bool
}

// SetPriority changes the line for the next Wait.
func (t *Ticket) SetPriority(p Priority) { t.priority = p }

// Wait blocks until the request may transcribe, or until ctx ends.
func (t *Ticket) Wait(ctx context.Context) error { return t.wait(ctx, t.priority) }

// WaitAlone is Wait for a request that may break the ones beside it: it runs when no
// other does, and no other starts until it is done. It goes before every line.
func (t *Ticket) WaitAlone(ctx context.Context) error { return t.wait(ctx, alone) }

func (t *Ticket) wait(ctx context.Context, p Priority) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := t.gate
	turn := make(chan struct{})
	g.mu.Lock()
	g.waiting[p] = append(g.waiting[p], turn)
	g.hand()
	g.mu.Unlock()

	select {
	case <-turn:
		t.running, t.held = true, p
		return nil
	case <-ctx.Done():
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	line := g.waiting[p]
	if i := slices.Index(line, turn); i >= 0 {
		g.waiting[p] = slices.Delete(line, i, i+1)
		g.hand() // the others may have waited for this one
	} else {
		g.freeSlot(p) // the slot was handed over while ctx ended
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
	t.gate.freeSlot(t.held)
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

// freeSlot takes a slot back and hands it on. g.mu must be held.
func (g *Gate) freeSlot(p Priority) {
	g.slots++
	switch p {
	case Long:
		g.long--
	case alone:
		g.solo = false
	}
	g.hand()
}

// hand gives free slots to waiting requests. g.mu must be held.
func (g *Gate) hand() {
	for g.slots > 0 && !g.solo {
		p, ok := g.next()
		if !ok {
			return
		}
		switch p {
		case Long:
			g.long++
		case alone:
			g.solo = true
		}
		g.slots--
		turn := g.waiting[p][0]
		g.waiting[p] = g.waiting[p][1:]
		close(turn)
	}
}

// next is the line whose first request gets the next slot. g.mu must be held.
func (g *Gate) next() (Priority, bool) {
	if len(g.waiting[alone]) > 0 {
		return alone, g.slots == g.capacity // nobody starts until the running ones are done
	}
	for _, p := range []Priority{High, Low} {
		if len(g.waiting[p]) > 0 {
			return p, true
		}
	}
	return Long, len(g.waiting[Long]) > 0 && g.long < g.maxLong
}

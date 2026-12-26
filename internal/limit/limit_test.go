package limit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func enter(t *testing.T, g *Gate, p Priority) *Ticket {
	t.Helper()
	ticket, err := g.Enter(p)
	if err != nil {
		t.Fatalf("Enter: %v", err)
	}
	return ticket
}

func waiters(g *Gate) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiting[Low]) + len(g.waiting[High])
}

func untilWaiting(t *testing.T, g *Gate, n int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if waiters(g) == n {
			return
		}
	}
	t.Fatalf("waiting = %d, want %d", waiters(g), n)
}

func TestEnterRefusesWhenFull(t *testing.T) {
	g := New(1, 1)
	first := enter(t, g, Low)
	enter(t, g, High)
	if _, err := g.Enter(High); !errors.Is(err, ErrFull) {
		t.Fatalf("third Enter = %v, want ErrFull", err)
	}
	first.Leave()
	first.Leave() // must not free a second place
	enter(t, g, Low)
	if _, err := g.Enter(Low); !errors.Is(err, ErrFull) {
		t.Fatalf("Enter after one Leave = %v, want ErrFull", err)
	}
}

func TestHighPriorityGoesFirst(t *testing.T) {
	g := New(1, 3)
	ctx := context.Background()
	running := enter(t, g, Low)
	if err := running.Wait(ctx); err != nil {
		t.Fatal(err)
	}

	order := make(chan string, 3)
	start := func(name string, p Priority, line int) {
		ticket := enter(t, g, p)
		go func() {
			defer ticket.Leave()
			if err := ticket.Wait(ctx); err == nil {
				order <- name
			}
		}()
		untilWaiting(t, g, line)
	}
	start("job 1", Low, 1)
	start("job 2", Low, 2)
	start("sync", High, 3)
	running.Leave()

	for _, want := range []string{"sync", "job 1", "job 2"} {
		if got := <-order; got != want {
			t.Fatalf("next = %q, want %q", got, want)
		}
	}
}

func TestCancelledWaitLeavesTheLine(t *testing.T) {
	g := New(1, 2)
	running := enter(t, g, Low)
	if err := running.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	quitter := enter(t, g, Low)
	got := make(chan error)
	go func() { got <- quitter.Wait(ctx) }()
	untilWaiting(t, g, 1)
	cancel()
	if err := <-got; !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait = %v, want context.Canceled", err)
	}
	quitter.Leave()
	running.Leave()

	next := enter(t, g, Low)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := next.Wait(ctx); err != nil {
		t.Fatalf("the slot was lost: %v", err)
	}
}

// Cancellation races with the hand-over of a slot: no slot may be lost or doubled.
func TestSlotsSurviveCancellationRaces(t *testing.T) {
	const slots = 3
	g := New(slots, 200)
	var running, peak atomic.Int32
	var wg sync.WaitGroup
	for i := range 200 {
		ticket := enter(t, g, Priority(i%2))
		wg.Go(func() {
			defer ticket.Leave()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%20)*time.Millisecond)
			defer cancel()
			if ticket.Wait(ctx) != nil {
				return
			}
			n := running.Add(1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			time.Sleep(time.Millisecond)
			running.Add(-1)
		})
	}
	wg.Wait()
	if peak.Load() > slots {
		t.Fatalf("%d ran at once, want at most %d", peak.Load(), slots)
	}
	if g.slots != slots || g.places != slots+200 || waiters(g) != 0 {
		t.Fatalf("after all: slots %d, places %d, waiting %d", g.slots, g.places, waiters(g))
	}
}

func TestReserveGoesBeyondTheBound(t *testing.T) {
	g := New(1, 0)
	first, second := g.Reserve(Low), g.Reserve(Low)
	first.Leave()
	if _, err := g.Enter(High); !errors.Is(err, ErrFull) {
		t.Fatalf("Enter beside a reserved place = %v, want ErrFull", err)
	}
	second.Leave()
	enter(t, g, High)
}

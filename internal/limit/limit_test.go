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

// started runs Wait in the background and reports when the slot is there.
func started(t *testing.T, ticket *Ticket, wait func(context.Context) error) <-chan struct{} {
	t.Helper()
	out := make(chan struct{})
	go func() {
		if wait(context.Background()) == nil {
			close(out)
		}
	}()
	return out
}

func inLine(t *testing.T, g *Gate, p Priority, n int) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Millisecond) {
		g.mu.Lock()
		got := len(g.waiting[p])
		g.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d wait in line %d, want %d", got, p, n)
		}
	}
}

func running(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestLongLeavesASlotForOthers(t *testing.T) {
	g := New(4, 20)
	g.LimitLong(3)
	var long []*Ticket
	var turns []<-chan struct{}
	for i := range 5 {
		ticket := enter(t, g, Long)
		long = append(long, ticket)
		turns = append(turns, started(t, ticket, ticket.Wait))
		if i < 3 {
			<-turns[i]
		}
	}
	inLine(t, g, Long, 2)
	short := enter(t, g, Low)
	if err := short.Wait(context.Background()); err != nil { // at once: the fourth slot is free
		t.Fatal(err)
	}

	// With every slot taken, a short one goes before the long ones that came earlier.
	next := enter(t, g, Low)
	nextTurn := started(t, next, next.Wait)
	inLine(t, g, Low, 1)
	long[0].Done()
	<-nextTurn
	inLine(t, g, Long, 2)
	if running(turns[3]) || running(turns[4]) {
		t.Fatal("a long one took the slot of a short one")
	}
	short.Done()
	next.Done()
	for !running(turns[3]) && !running(turns[4]) {
		time.Sleep(time.Millisecond)
	}
	inLine(t, g, Long, 1)
}

func TestAloneRunsWithoutOthers(t *testing.T) {
	g := New(3, 20)
	first, second := enter(t, g, Low), enter(t, g, Long)
	for _, ticket := range []*Ticket{first, second} {
		if err := ticket.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	suspect := enter(t, g, Long)
	suspectTurn := started(t, suspect, suspect.WaitAlone)
	inLine(t, g, alone, 1)
	sync := enter(t, g, High)
	syncTurn := started(t, sync, sync.Wait)
	inLine(t, g, High, 1)
	first.Done()
	inLine(t, g, alone, 1) // the second one still runs
	if running(suspectTurn) || running(syncTurn) {
		t.Fatal("somebody runs beside a request that waits to be alone")
	}
	second.Done()
	<-suspectTurn
	inLine(t, g, High, 1)
	if running(syncTurn) {
		t.Fatal("somebody runs beside a request that must be alone")
	}
	suspect.Done()
	<-syncTurn

	// One that gives up its turn must not block the others.
	ctx, cancel := context.WithCancel(context.Background())
	quitter := enter(t, g, Low)
	got := make(chan error)
	go func() { got <- quitter.WaitAlone(ctx) }()
	inLine(t, g, alone, 1)
	third := enter(t, g, Low)
	thirdTurn := started(t, third, third.Wait)
	inLine(t, g, Low, 1)
	cancel()
	<-got
	<-thirdTurn
}

// All lines at once, with cancellation: the bounds hold and nothing is lost.
func TestBoundsHoldInARace(t *testing.T) {
	const slots, maxLong = 4, 3
	g := New(slots, 400)
	g.LimitLong(maxLong)
	var all, long, solo atomic.Int32
	var wg sync.WaitGroup
	for i := range 400 {
		p := Priority(i % 3)
		ticket := enter(t, g, p)
		wg.Go(func() {
			defer ticket.Leave()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(20+i%200)*time.Millisecond)
			defer cancel()
			wait, isAlone := ticket.Wait, i%20 == 0
			if isAlone {
				wait = ticket.WaitAlone
			}
			if wait(ctx) != nil {
				return
			}
			defer ticket.Done()
			n := all.Add(1)
			defer all.Add(-1)
			if n > slots || isAlone && n > 1 || !isAlone && solo.Load() > 0 {
				t.Errorf("%d run at once, alone: %v", n, isAlone)
			}
			if isAlone {
				solo.Add(1)
				defer solo.Add(-1)
			} else if p == Long {
				if n := long.Add(1); n > maxLong {
					t.Errorf("%d long ones run at once", n)
				}
				defer long.Add(-1)
			}
			time.Sleep(time.Millisecond)
		})
	}
	wg.Wait()
	if g.slots != slots || g.long != 0 || g.solo || g.places != slots+400 {
		t.Fatalf("after all: slots %d, long %d, solo %v, places %d", g.slots, g.long, g.solo, g.places)
	}
}

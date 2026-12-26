package tgbot

import (
	"slices"
	"testing"
)

func TestOffsetPassesOnlyAnUnbrokenRunOfFinishedUpdates(t *testing.T) {
	w := newWindow()
	if got := w.offset(); got != 0 {
		t.Fatalf("offset = %d before any update", got)
	}
	a, b, c := w.add(10), w.add(11), w.add(12)
	if w.add(11) != nil {
		t.Fatal("a repeated update was taken as new")
	}
	moved := func() bool {
		select {
		case <-w.progress:
			return true
		default:
			return false
		}
	}
	w.finish(b)
	if got := w.offset(); got != 10 || moved() {
		t.Fatalf("offset = %d with update 10 unfinished", got)
	}
	w.finish(a)
	if !moved() {
		t.Fatal("no signal that the offset can move")
	}
	if got := w.offset(); got != 12 {
		t.Fatalf("offset = %d, want 12", got)
	}
	if held, unfinished := w.count(); held != 1 || unfinished != 1 {
		t.Fatalf("held %d, unfinished %d", held, unfinished)
	}
	w.finish(c)
	if got := w.offset(); got != 13 || moved() {
		t.Fatalf("offset = %d, want 13 and no signal left over", got)
	}
	// After a quiet week Telegram may go on from a random, lower number.
	low := w.add(3)
	if got := w.offset(); low == nil || got != 3 {
		t.Fatalf("offset = %d, want 3", got)
	}
}

func TestQueueOrderAndLimits(t *testing.T) {
	var ran []int
	q := newQueue(2, 2, 3, func(t *task) { ran = append(ran, t.n) })
	tasks := map[int]*task{}
	add := func(n int, chat int64, unlimited bool) admission {
		m := &message{}
		m.Chat.ID = chat
		tasks[n] = &task{n: n, m: m}
		return q.add(tasks[n], unlimited)
	}
	for _, step := range []struct {
		n    int
		chat int64
		want admission
	}{
		{1, 1, started}, {2, 1, queued}, {3, 1, queued}, {4, 1, chatFull},
		{5, 2, started}, {6, 3, queued}, {7, 3, queueFull},
	} {
		if got := add(step.n, step.chat, false); got != step.want {
			t.Fatalf("recording %d: admission %d, want %d", step.n, got, step.want)
		}
	}
	if got := add(8, 1, true); got != queued {
		t.Fatalf("without limits: admission %d", got)
	}
	q.finish(tasks[5]) // chat 1 is busy, so its older recordings wait and chat 3 goes
	q.finish(tasks[1])
	q.finish(tasks[2])
	if want := []int{1, 5, 6, 2, 3}; !slices.Equal(ran, want) {
		t.Fatalf("order = %v, want %v", ran, want)
	}
	left := q.close()
	q.finish(tasks[3])
	if len(left) != 1 || left[0].n != 8 || len(ran) != 5 {
		t.Fatalf("after close: left %d, ran %v", len(left), ran)
	}
}

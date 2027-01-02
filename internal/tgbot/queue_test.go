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

// queueRig drives a queue without a bot.
type queueRig struct {
	*queue
	t     *testing.T
	tasks map[int]*task
	ran   []int
}

func newQueueRig(t *testing.T, workers, perLane, total int) *queueRig {
	r := &queueRig{t: t, tasks: map[int]*task{}}
	r.queue = newQueue(workers, perLane, total, func(t *task) { r.ran = append(r.ran, t.n) })
	return r
}

func (r *queueRig) put(n int, chat int64, l lane, unlimited bool) admission {
	m := &message{}
	m.Chat.ID = chat
	r.tasks[n] = &task{n: n, m: m, lane: l}
	return r.add(r.tasks[n], unlimited)
}

func (r *queueRig) want(ran ...int) {
	r.t.Helper()
	if !slices.Equal(r.ran, ran) {
		r.t.Fatalf("order = %v, want %v", r.ran, ran)
	}
}

func TestQueueOrderAndLimits(t *testing.T) {
	r := newQueueRig(t, 2, 2, 3)
	for _, step := range []struct {
		n    int
		chat int64
		want admission
	}{
		{1, 1, started}, {2, 1, queued}, {3, 1, queued}, {4, 1, chatFull},
		{5, 2, started}, {6, 3, queued}, {7, 3, queueFull},
	} {
		if got := r.put(step.n, step.chat, short, false); got != step.want {
			t.Fatalf("recording %d: admission %d, want %d", step.n, got, step.want)
		}
	}
	if got := r.put(8, 1, short, true); got != queued {
		t.Fatalf("without limits: admission %d", got)
	}
	r.finish(r.tasks[5]) // chat 1 is busy, so its older recordings wait and chat 3 goes
	r.finish(r.tasks[1])
	r.finish(r.tasks[2])
	r.want(1, 5, 6, 2, 3)
	left := r.close()
	r.finish(r.tasks[3])
	if len(left) != 1 || left[0].n != 8 || len(r.ran) != 5 {
		t.Fatalf("after close: left %d, ran %v", len(left), r.ran)
	}
}

func TestLanesOfOneChat(t *testing.T) {
	r := newQueueRig(t, 4, 10, 30)
	for n, l := range []lane{long, short, long, short, short} {
		r.put(n, 1, l, false)
	}
	r.want(0, 1) // one of each, whatever came first
	r.finish(r.tasks[1])
	r.finish(r.tasks[3])
	r.want(0, 1, 3, 4)
	r.finish(r.tasks[0])
	r.want(0, 1, 3, 4, 2)
}

func TestLimitsAreCountedPerLane(t *testing.T) {
	r := newQueueRig(t, 4, 10, 30)
	for n := range 11 { // one runs, ten wait
		if got := r.put(n, 1, long, false); got == chatFull || got == queueFull {
			t.Fatalf("long recording %d is refused", n)
		}
	}
	if got := r.put(11, 1, long, false); got != chatFull {
		t.Fatalf("one long recording too many: admission %d", got)
	}
	if got := r.put(12, 1, short, false); got != started {
		t.Fatalf("a short one beside them: admission %d, want it to start", got)
	}
}

func TestLongRecordingsLeaveAWorker(t *testing.T) {
	r := newQueueRig(t, 3, 10, 30)
	for chat := range 4 {
		r.put(chat, int64(chat), long, false)
	}
	r.want(0, 1)
	if got := r.put(9, 9, short, false); got != started {
		t.Fatalf("a short recording: admission %d, want it to start", got)
	}
	r.finish(r.tasks[9])
	r.want(0, 1, 9) // the free worker is not for a third long one
	r.finish(r.tasks[0])
	r.want(0, 1, 9, 2)

	one := newQueueRig(t, 1, 10, 30)
	one.put(1, 1, long, false)
	one.put(2, 1, short, false)
	one.want(1)
	one.finish(one.tasks[1])
	one.want(1, 2)
}

func TestRecordingThatTurnsOutLongLeavesTheShortLane(t *testing.T) {
	r := newQueueRig(t, 4, 1, 30)
	r.put(1, 1, short, false)
	r.put(2, 1, short, false)
	r.put(3, 1, long, false)
	r.want(1, 3)
	if !r.relane(r.tasks[1]) { // a second long one of this chat: it runs already
		t.Fatal("not moved")
	}
	r.want(1, 3, 2)
	if r.relane(r.tasks[1]) {
		t.Fatal("moved twice")
	}
	r.put(4, 2, short, false)
	r.put(5, 2, short, false)
	r.want(1, 3, 2, 4)
	r.put(6, 3, long, false) // no worker is free now
	r.finish(r.tasks[2])
	r.want(1, 3, 2, 4, 6) // the third and last place for a long one
	if r.relane(r.tasks[4]) {
		t.Fatal("moved beyond the bound of long recordings")
	}
	r.finish(r.tasks[3])
	if !r.relane(r.tasks[4]) {
		t.Fatal("not moved when a place was free")
	}
	r.want(1, 3, 2, 4, 6, 5)
	for _, n := range []int{1, 4, 5, 6} {
		r.finish(r.tasks[n])
	}
	if len(r.busy)+len(r.accepted)+r.running+r.long != 0 {
		t.Fatalf("something is still counted: %v %v %d %d", r.busy, r.accepted, r.running, r.long)
	}
}

func TestLaneOfARecording(t *testing.T) {
	for _, c := range []struct {
		duration, size int64
		want           lane
	}{
		{1, 0, short}, {300, 200 << 20, short}, {301, 1, long}, {9000, 0, long},
		{0, 1, short}, {0, 5 << 20, short}, {0, 5<<20 + 1, long}, {0, 0, long}, {-1, 1, short}, {-1, 0, long},
	} {
		if got := laneOf(&media{Duration: c.duration, Size: c.size}); got != c.want {
			t.Errorf("%d s, %d bytes: %v, want %v", c.duration, c.size, got, c.want)
		}
	}
}

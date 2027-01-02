package tgbot

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// gatedSTT keeps every job running until it is released, then answers "text <job id>".
type gatedSTT struct {
	mu   sync.Mutex
	open map[string]bool
	all  bool
}

func gate(f *fakeSTT) *gatedSTT {
	g := &gatedSTT{open: map[string]bool{}}
	f.status = func(w http.ResponseWriter, id string, _ int) {
		g.mu.Lock()
		ready := g.all || g.open[id]
		g.mu.Unlock()
		if !ready {
			_, _ = w.Write([]byte(`{"status":"running"}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{"status":"done","text":"raw","corrected_text":"text %s","correction":{"status":"done"}}`, id)
	}
	return g
}

func (g *gatedSTT) release(ids ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.all = g.all || len(ids) == 0
	for _, id := range ids {
		g.open[id] = true
	}
}

func allowBoth(c *Config) { c.AllowedChats = []int64{friend, friend2} }

func (r *rig) waitJobs(n int) {
	r.t.Helper()
	r.waitFor(fmt.Sprintf("%d jobs", n), func() bool { return len(r.stt.submitted()) == n })
}

// answersTo returns the texts sent in answer to one message, without temporary ones.
func (r *rig) answersTo(message int64) []string {
	var out []string
	for _, c := range r.tg.replies() {
		if c.replyTo() == message {
			out = append(out, c.text())
		}
	}
	return out
}

// restarted is a new bot process between the same two fakes. Telegram gets a new address:
// closing the old one waits for requests the stopped bot gave up on, so none of them can
// be served later as if Telegram had recovered.
func (r *rig) restarted() *rig {
	r.tg.Close()
	r.tg.Server = httptest.NewServer(r.tg)
	r.t.Cleanup(r.tg.Close)
	next := *r
	next.log = &syncBuffer{}
	next.bot = newBot(r.bot.cfg, slog.New(slog.NewTextHandler(next.log, nil)), r.tg.URL)
	next.bot.timing = r.bot.timing
	return &next
}

func TestBusyWorkersDoNotHoldBackOtherAnswers(t *testing.T) {
	r := newRig(t, allowBoth)
	g := gate(r.stt)
	r.tg.push(friend, voice())
	r.tg.push(friend2, voice())
	r.start()
	r.waitJobs(2) // both workers are busy
	r.waitFor("the status message", func() bool { return len(r.tg.visible(friend)) > 0 })
	if got := r.tg.visible(friend); !slices.Equal(got, []string{textStatus}) {
		t.Fatalf("a recording that starts at once shows %q", got)
	}

	third := r.tg.push(friend, voice())
	start := r.tg.push(friend, map[string]any{"text": "/start"})
	r.tg.push(stranger, voice())
	r.waitFor("the queue message, help and the refusal", func() bool {
		return slices.Contains(r.tg.visible(friend), textQueued) && len(r.answersTo(start)) == 1 && len(r.tg.visible(stranger)) == 1
	})
	if got := r.answersTo(start)[0]; got != textHelp {
		t.Fatalf("/start got %q", got)
	}
	if n := len(r.stt.submitted()); n != 2 {
		t.Fatalf("%d jobs, want the third recording to wait", n)
	}
	if n := len(r.tg.made("download")); n != 2 {
		t.Fatalf("%d downloads, want none for a waiting recording", n)
	}

	g.release()
	r.waitFor("the third answer", func() bool { return len(r.answersTo(third)) == 1 })
	r.settled()
	r.statusGone()
	if edits := r.tg.made("editMessageText"); len(edits) != 1 || edits[0].text() != textStatus {
		t.Fatalf("edits = %+v, want the queue message to become the status", edits)
	}
	if log := r.log.String(); strings.Count(log, "recording started") != 3 || !strings.Contains(log, "waited_ms=") {
		t.Fatalf("the log misses the start of a recording:\n%s", log)
	}
	r.noLeaks()
}

func TestRepliesOfOneChatKeepTheOrder(t *testing.T) {
	r := newRig(t, nil)
	r.stt.status = func(w http.ResponseWriter, id string, _ int) {
		word := map[string]string{"job-1": "alpha ", "job-2": "bravo "}[id]
		_, _ = fmt.Fprintf(w, `{"status":"done","text":"x","corrected_text":%q,"correction":{"status":"done"}}`, strings.Repeat(word, 2000))
	}
	first, second := r.tg.push(friend, voice()), r.tg.push(friend, voice())
	r.start()
	r.settled()
	var order []string
	for _, c := range r.tg.replies() {
		order = append(order, c.text()[:5])
	}
	if want := []string{"alpha", "bravo"}; !slices.Equal(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	if len(r.answersTo(first)) != 1 || len(r.answersTo(second)) != 1 {
		t.Fatal("each reply must answer its recording")
	}
}

func TestQueueLimitsInTheBot(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.AllowedChats = []int64{friend, friend2}
		c.Workers, c.QueuePerChat, c.QueueTotal = 1, 1, 2
	})
	g := gate(r.stt)
	r.start()
	r.waitFor("the end of the start", func() bool { return len(r.tg.made("getUpdates")) >= 2 })
	running := r.tg.push(friend, voice())
	r.waitJobs(1)
	waiting, over := r.tg.push(friend, voice()), r.tg.push(friend, voice())
	other, overAll := r.tg.push(friend2, voice()), r.tg.push(friend2, voice())
	r.waitFor("two refusals", func() bool { return len(r.answersTo(over)) == 1 && len(r.answersTo(overAll)) == 1 })
	if a, b := r.answersTo(over)[0], r.answersTo(overAll)[0]; a != textChatFull || b != textBusy {
		t.Fatalf("over the chat limit: %q; over the total: %q", a, b)
	}
	g.release()
	r.settled()
	for _, id := range []int64{running, waiting, other} {
		if got := r.answersTo(id); len(got) != 1 || !strings.HasPrefix(got[0], "text job-") {
			t.Fatalf("message %d got %q", id, got)
		}
	}
	if n := len(r.stt.submitted()); n != 3 {
		t.Fatalf("%d jobs, want 3", n)
	}
	r.noLeaks()
}

func TestBacklogAtStartIsNotRefused(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Workers, c.QueuePerChat, c.QueueTotal = 1, 1, 1 })
	for range 5 {
		r.tg.push(friend, voice())
	}
	r.start()
	r.settled()
	if n := len(r.stt.submitted()); n != 5 {
		t.Fatalf("%d jobs, want all 5", n)
	}
	if !strings.Contains(r.log.String(), `"updates pending at start" count=5`) {
		t.Fatalf("log:\n%s", r.log)
	}
}

func TestConfirmationWaitsForEarlierWork(t *testing.T) {
	r := newRig(t, allowBoth)
	g := gate(r.stt)
	r.tg.push(friend, voice())
	r.start()
	r.waitJobs(1)
	later := r.tg.push(friend2, voice())
	r.waitJobs(2)
	g.release("job-2")
	r.waitFor("the later answer", func() bool { return len(r.answersTo(later)) == 1 })
	polls := len(r.tg.made("getUpdates"))
	r.waitFor("more polls", func() bool { return len(r.tg.made("getUpdates")) > polls+3 })
	if n := r.tg.unconfirmed(); n != 2 {
		t.Fatalf("%d unconfirmed updates, want 2 while the first is unfinished", n)
	}
	g.release()
	r.settled()
	if n := r.tg.unconfirmed(); n != 0 {
		t.Fatalf("%d unconfirmed updates, want none", n)
	}
	if got := r.answersTo(later); len(got) != 1 {
		t.Fatalf("the later recording got %d answers", len(got))
	}
}

func TestPanicEndsTheRecordingNotTheBot(t *testing.T) {
	r := newRig(t, nil)
	r.bot.stt = nil
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != textFailed {
		t.Fatalf("reply = %q", got)
	}
	r.settled()
	r.statusGone()
	if !strings.Contains(r.log.String(), "outcome=panic") {
		t.Fatalf("log:\n%s", r.log)
	}
}

func TestCleanStopFinishesAcceptedRecordings(t *testing.T) {
	r := newRig(t, func(c *Config) { c.DrainTimeout = 10 * time.Second })
	g := gate(r.stt)
	first, second := r.tg.push(friend, voice()), r.tg.push(friend, voice())
	r.start()
	r.waitJobs(1)
	r.waitFor("the queue message", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })
	time.AfterFunc(20*time.Millisecond, func() { g.release() })
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if len(r.answersTo(first)) != 1 || len(r.answersTo(second)) != 1 {
		t.Fatalf("replies = %+v, want one per recording", r.tg.replies())
	}
	if n := r.tg.unconfirmed(); n != 0 {
		t.Fatalf("%d unconfirmed updates, want none", n)
	}
	r.statusGone()
	if !strings.Contains(r.log.String(), "left_for_next_start=0") {
		t.Fatalf("log:\n%s", r.log)
	}
}

func TestCleanStopLeavesTheRestForTheNextStart(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Workers = 1 })
	g := gate(r.stt)
	done := r.tg.push(friend, voice())
	running, waiting := r.tg.push(friend, voice()), r.tg.push(friend, voice())
	r.start()
	r.waitJobs(1)
	g.release("job-1")
	r.waitJobs(2)
	r.waitFor("the queue message", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	// Only the finished answer is in the chat: no temporary message, no request to resend.
	if got := r.tg.visible(friend); !slices.Equal(got, []string{"text job-1"}) {
		t.Fatalf("visible after the stop = %q", got)
	}
	if n := r.tg.unconfirmed(); n != 2 {
		t.Fatalf("%d unconfirmed updates, want 2", n)
	}
	if !strings.Contains(r.log.String(), "left_for_next_start=2") {
		t.Fatalf("log:\n%s", r.log)
	}
	r.noLeaks()

	g.release()
	next := r.restarted()
	next.start()
	next.settled()
	for _, id := range []int64{done, running, waiting} {
		if got := next.answersTo(id); len(got) != 1 {
			t.Fatalf("message %d got %q, want one answer", id, got)
		}
	}
	next.statusGone()
	if !strings.Contains(next.log.String(), `"updates pending at start" count=2`) {
		t.Fatalf("log:\n%s", next.log)
	}
	next.noLeaks()
}

// TestBotProcess is not a test: the test below runs it as a process that can be killed.
func TestBotProcess(t *testing.T) {
	telegram := os.Getenv("TGBOT_TEST_TELEGRAM")
	if telegram == "" {
		t.Skip("runs only as a child of the tests of a hard stop")
	}
	cfg := Config{
		Token: NewSecret(testToken), AllowedChats: []int64{friend, friend2}, STTURL: os.Getenv("TGBOT_TEST_STT"),
		StateDir: os.Getenv("TGBOT_TEST_STATE"), MaxFile: testMaxFile, Language: "ru", Workers: 2, QueuePerChat: 10, QueueTotal: 30, JobTimeout: time.Minute, DrainTimeout: 10 * time.Second,
	}
	bot := newBot(cfg, slog.New(slog.NewTextHandler(os.Stderr, nil)), telegram)
	bot.timing = testTiming()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := bot.Run(ctx); err != nil {
		t.Fatal(err)
	}
}

// startProcess runs TestBotProcess between the fakes of r.
func (r *rig) startProcess(stateDir string) (*exec.Cmd, *syncBuffer) {
	r.t.Helper()
	cmd := exec.CommandContext(context.WithoutCancel(r.t.Context()), os.Args[0], "-test.run=^TestBotProcess$")
	cmd.Env = append(os.Environ(), "TGBOT_TEST_TELEGRAM="+r.tg.URL, "TGBOT_TEST_STT="+r.stt.URL, "TGBOT_TEST_STATE="+stateDir)
	log := &syncBuffer{}
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = cmd.Process.Kill() })
	return cmd, log
}

func TestHardStopLosesNothing(t *testing.T) {
	r := newRig(t, nil)
	g := gate(r.stt)
	startProcess := func() (*exec.Cmd, *syncBuffer) { return r.startProcess("") }

	running := r.tg.push(friend, voice())
	first, _ := startProcess()
	r.waitJobs(1)
	answered := r.tg.push(friend2, voice())
	r.waitJobs(2)
	g.release("job-2")
	r.waitFor("one answer", func() bool { return len(r.answersTo(answered)) == 1 })
	waiting := r.tg.push(friend, voice())
	r.waitFor("the queue message", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	if len(r.answersTo(running))+len(r.answersTo(waiting)) != 0 {
		t.Fatal("the process was killed too late for this test")
	}

	g.release()
	second, log := startProcess()
	r.waitFor("every answer", func() bool { return len(r.answersTo(running)) == 1 && len(r.answersTo(waiting)) == 1 })
	if err := second.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := second.Wait(); err != nil {
		t.Fatalf("the second process: %v\n%s", err, log)
	}
	if n := r.tg.unconfirmed(); n != 0 {
		t.Fatalf("%d unconfirmed updates after the clean stop", n)
	}
	// The price without a state directory: this one was answered, but an earlier one was
	// unfinished. See TestKilledBotRepeatsNoAnswer.
	if got := r.answersTo(answered); len(got) != 2 {
		t.Fatalf("the answered recording got %d answers, want 2", len(got))
	}
	if want := "count=" + strconv.Itoa(3); !strings.Contains(log.String(), want) {
		t.Fatalf("the log misses %q:\n%s", want, log)
	}
}

package tgbot

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func longVoice() map[string]any {
	m := voice()
	m["voice"].(map[string]any)["duration"] = 7200
	return m
}

func TestShortRecordingPassesALongOne(t *testing.T) {
	r := newRig(t, nil)
	g := gate(r.stt)
	first := r.tg.push(friend, longVoice())
	r.start()
	r.waitJobs(1)
	second := r.tg.push(friend, longVoice())
	r.waitFor("the second long one waiting", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })

	note := r.tg.push(friend, voice())
	r.waitJobs(2)
	// Two status messages at once, each an answer to its own recording.
	r.waitFor("both status messages", func() bool {
		shown := r.tg.visible(friend)
		return slices.Equal(shown, []string{textStatus, textQueued, textStatus})
	})
	var statusOf []int64
	for _, c := range r.tg.made("sendMessage") {
		statusOf = append(statusOf, c.replyTo())
	}
	if !slices.Equal(statusOf, []int64{first, second, note}) {
		t.Fatalf("status messages answer %v, want %v", statusOf, []int64{first, second, note})
	}

	g.release("job-2")
	r.waitFor("the answer to the note", func() bool { return len(r.answersTo(note)) == 1 })
	if got := r.answersTo(note)[0]; got != "text job-2" || len(r.tg.replies()) != 1 {
		t.Fatalf("answer %q, %d replies; want the text of the note alone", got, len(r.tg.replies()))
	}
	if n := len(r.stt.submitted()); n != 2 {
		t.Fatalf("%d jobs, want the second long recording to wait for the first", n)
	}
	r.waitFor("only the status of the note gone", func() bool {
		return slices.Equal(r.tg.visible(friend), []string{textStatus, textQueued, "text job-2"})
	})

	g.release()
	r.settled()
	r.statusGone()
	var order []int64
	for _, c := range r.tg.replies() {
		order = append(order, c.replyTo())
	}
	if want := []int64{note, first, second}; !slices.Equal(order, want) {
		t.Fatalf("answers to %v, want %v", order, want)
	}
	if log := r.log.String(); strings.Count(log, "lane=long") != 2 || strings.Count(log, "lane=short") != 1 {
		t.Fatalf("the log misses the lanes:\n%s", log)
	}
	r.noLeaks()
}

func TestManyLongRecordingsDoNotRefuseAShortOne(t *testing.T) {
	r := newRig(t, func(c *Config) { c.QueuePerChat = 2 })
	g := gate(r.stt)
	r.start()
	r.waitFor("the end of the start", func() bool { return len(r.tg.made("getUpdates")) >= 2 })
	r.tg.push(friend, longVoice())
	r.waitJobs(1)
	r.tg.push(friend, longVoice())
	r.tg.push(friend, longVoice())
	over := r.tg.push(friend, longVoice())
	r.waitFor("the refusal", func() bool { return len(r.answersTo(over)) == 1 })
	if got := r.answersTo(over)[0]; got != textChatFull {
		t.Fatalf("one long recording too many got %q", got)
	}
	note := r.tg.push(friend, voice())
	r.waitJobs(2)
	g.release("job-2")
	r.waitFor("the answer to the note", func() bool { return slices.Equal(r.answersTo(note), []string{"text job-2"}) })
	g.release()
	r.settled()
}

func TestLongRecordingsOfAllChatsLeaveAWorker(t *testing.T) {
	r := newRig(t, allowBoth) // two workers
	g := gate(r.stt)
	r.tg.push(friend, longVoice())
	r.tg.push(friend2, longVoice())
	r.start()
	r.waitFor("the second long one waiting", func() bool { return slices.Contains(r.tg.visible(friend2), textQueued) })
	note := r.tg.push(friend2, voice())
	r.waitJobs(2)
	g.release("job-2")
	r.waitFor("the answer to the note", func() bool { return slices.Equal(r.answersTo(note), []string{"text job-2"}) })
	g.release()
	r.settled()
	if n := len(r.stt.submitted()); n != 3 {
		t.Fatalf("%d jobs, want 3", n)
	}
}

// Telegram says 12 seconds, go-stt finds two hours.
func TestWrongDurationDoesNotBlockTheShortLane(t *testing.T) {
	r := newRig(t, nil)
	var measured, ended atomic.Bool
	r.stt.status = func(w http.ResponseWriter, id string, _ int) {
		switch {
		case id == "job-2" || ended.Load():
			_, _ = fmt.Fprintf(w, `{"status":"done","text":"raw","corrected_text":"text %s","correction":{"status":"done"}}`, id)
		case measured.Load():
			_, _ = w.Write([]byte(`{"status":"running","progress":{"done_s":120,"total_s":7200}}`))
		default:
			_, _ = w.Write([]byte(`{"status":"running"}`))
		}
	}
	liar := r.tg.push(friend, voice())
	r.start()
	r.waitJobs(1)
	note := r.tg.push(friend, voice())
	r.waitFor("the note waiting", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })
	measured.Store(true)
	r.waitFor("the answer to the note", func() bool { return slices.Equal(r.answersTo(note), []string{"text job-2"}) })
	if len(r.answersTo(liar)) != 0 {
		t.Fatal("the long recording has an answer already")
	}
	ended.Store(true)
	r.settled()
	if got := r.answersTo(liar); !slices.Equal(got, []string{"text job-1"}) {
		t.Fatalf("the long recording got %q", got)
	}
	if n := strings.Count(r.log.String(), "recording is long after all"); n != 1 {
		t.Fatalf("moved %d times, want once; log:\n%s", n, r.log)
	}
}

func TestOneWorkerIsWarnedAbout(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Workers = 1 })
	r.start()
	r.waitFor("the warning", func() bool { return strings.Contains(r.log.String(), "TGBOT_WORKERS is 1") })
}

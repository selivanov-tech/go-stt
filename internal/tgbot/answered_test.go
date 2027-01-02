package tgbot

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func listIn(dir string, log *syncBuffer) *answered {
	return newAnswered(dir, NewSecret(testToken), slog.New(slog.NewTextHandler(log, nil)))
}

func TestAnsweredListIsKept(t *testing.T) {
	dir, now := t.TempDir(), time.Unix(1_800_000_000, 0)
	log := &syncBuffer{}
	a := listIn(dir, log)
	a.load(now)
	a.add("old", now.Add(-answeredFor))
	a.add("recent", now.Add(-answeredFor+time.Minute))
	a.add("new", now)
	if info, err := os.Stat(filepath.Join(dir, answeredFile)); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("file: %v, %v; want mode 600", info, err)
	}

	next := listIn(dir, log)
	next.load(now)
	if next.has("old") || !next.has("recent") || !next.has("new") || next.has("other") {
		t.Fatalf("list after the restart = %v", next.at)
	}
	next.load(now.Add(-answeredFor)) // the clock went back: no entry may stay for ever
	if len(next.at) != 1 {
		t.Fatalf("list after a jump of the clock = %v", next.at)
	}

	for i := range maxAnswered + 50 {
		next.at[fmt.Sprint(i)] = now.Unix() + int64(i)
	}
	next.add("last", now.Add(time.Hour))
	if len(next.at) != maxAnswered || !next.has("last") || next.has("0") || !next.has(fmt.Sprint(maxAnswered)) {
		t.Fatalf("%d entries, want the newest %d", len(next.at), maxAnswered)
	}
	if info, err := os.Stat(filepath.Join(dir, answeredFile)); err != nil || info.Size() > maxAnsweredFile/5 {
		t.Fatalf("file: %v, %v", info, err)
	}
	if strings.Contains(log.String(), "ERROR") || strings.Contains(log.String(), "not read") {
		t.Fatalf("log:\n%s", log)
	}
}

// Whatever is wrong with the list, every recording gets its text.
func TestBrokenStateDirectoryHoldsBackNoText(t *testing.T) {
	for name, c := range map[string]struct {
		prepare func(t *testing.T, dir string) string
		log     string
	}{
		"not set": {func(*testing.T, string) string { return "" }, "TGBOT_STATE_DIR is not set"},
		"missing": {func(_ *testing.T, dir string) string { return filepath.Join(dir, "secret_place") }, `reason="no such file or directory"`},
		"read-only": {func(t *testing.T, dir string) string {
			if os.Getuid() == 0 {
				t.Skip("root can write everywhere")
			}
			if err := os.Chmod(dir, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
			return dir
		}, `reason="permission denied"`},
		"broken file": {func(t *testing.T, dir string) string {
			if err := os.WriteFile(filepath.Join(dir, answeredFile), []byte(`{"answered":{"secret words`), 0o600); err != nil {
				t.Fatal(err)
			}
			return dir
		}, `reason="broken file"`},
		"a directory in its place": {func(t *testing.T, dir string) string {
			if err := os.Mkdir(filepath.Join(dir, answeredFile), 0o700); err != nil {
				t.Fatal(err)
			}
			return dir
		}, "not written"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, func(c2 *Config) { c2.StateDir = c.prepare(t, t.TempDir()) })
			first, second := r.tg.push(friend, voice()), r.tg.push(friend, voice())
			r.start()
			r.settled()
			if len(r.answersTo(first)) != 1 || len(r.answersTo(second)) != 1 {
				t.Fatalf("replies = %+v, want one per recording", r.tg.replies())
			}
			_ = r.stop()
			if n := strings.Count(r.log.String(), c.log); n != 1 {
				t.Fatalf("%d lines with %q, want 1; log:\n%s", n, c.log, r.log)
			}
			if strings.Contains(r.log.String(), "secret_place") || strings.Contains(r.log.String(), answeredFile) {
				t.Fatalf("the path is in the log:\n%s", r.log)
			}
			r.noLeaks()
		})
	}
}

// answeredBesideALong brings a bot to the point where a long recording runs and everything
// after it is answered: a note, /start, a stranger and a button. Nothing is confirmed.
func answeredBesideALong(t *testing.T, stateDir string) (r *rig, g *gatedSTT, longID int64, answers func() []string) {
	t.Helper()
	r = newRig(t, func(c *Config) { c.StateDir = stateDir })
	g = gate(r.stt)
	longID = r.tg.push(friend, longVoice())
	note := r.tg.push(friend, voice())
	r.start()
	r.waitJobs(2)
	noteJob := "" // the two start together, so either can be the first
	r.waitFor("the job of the note", func() bool {
		m := &message{ID: note}
		m.Chat.ID = friend
		r.stt.mu.Lock()
		defer r.stt.mu.Unlock()
		noteJob = r.stt.jobs[newJobRequest(NewSecret(testToken), m, &media{}, "ru").key]
		return noteJob != ""
	})
	g.release(noteJob)
	r.waitFor("the answer to the note", func() bool { return len(r.answersTo(note)) == 1 })
	start := r.tg.push(friend, map[string]any{"text": "/start"})
	r.tg.push(stranger, voice())
	var file shownMessage
	r.waitFor("help, the refusal and the file", func() bool {
		for _, m := range r.tg.inChat(friend) {
			if m.file {
				file = m
			}
		}
		return len(r.answersTo(start)) == 1 && len(r.tg.visible(stranger)) == 1 && file.file
	})
	r.tg.press(friend, file, nil)
	r.waitFor("the text as a message and no button", func() bool {
		return len(r.answersTo(int64(file.id))) == 1 && !slices.ContainsFunc(r.tg.inChat(friend), func(m shownMessage) bool { return m.button })
	})
	if n := r.tg.unconfirmed(); n != 5 {
		t.Fatalf("%d unconfirmed updates, want all 5 behind the long recording", n)
	}
	answers = func() []string { // to everything but the long recording
		var out []string
		for _, c := range r.tg.replies() {
			if c.replyTo() != longID {
				out = append(out, fmt.Sprintf("%s %d %s", c.method, c.replyTo(), c.text()))
			}
		}
		slices.Sort(out)
		return out
	}
	return r, g, longID, answers
}

func TestCleanStopRepeatsNoAnswer(t *testing.T) {
	for name, kept := range map[string]bool{"with a state directory": true, "without one": false} {
		t.Run(name, func(t *testing.T) {
			dir := ""
			if kept {
				dir = t.TempDir()
			}
			r, g, longID, answers := answeredBesideALong(t, dir)
			before := answers()
			if err := r.stop(); err != nil {
				t.Fatal(err)
			}
			if n := r.tg.unconfirmed(); n != 5 {
				t.Fatalf("%d unconfirmed updates after the stop, want 5", n)
			}
			next := r.restarted()
			g.release()
			next.start()
			next.settled()
			if got := next.answersTo(longID); len(got) != 1 {
				t.Fatalf("the long recording got %d answers, want 1", len(got))
			}
			if n := len(r.stt.submitted()); n != 2 {
				t.Fatalf("%d uploads, want 2", n)
			}
			after := answers()
			if kept && !slices.Equal(after, before) {
				t.Fatalf("answers after the restart:\n%q\nbefore:\n%q", after, before)
			}
			if !kept && len(after) <= len(before) {
				t.Fatal("without the list the answers repeat: does this test still show anything?")
			}
			if got := strings.Contains(next.log.String(), `"updates answered before the restart" count=4`); got != kept {
				t.Fatalf("log:\n%s", next.log)
			}
			_ = next.stop()
			r.noLeaks()
			next.noLeaks()
		})
	}
}

func TestKilledBotRepeatsNoAnswer(t *testing.T) {
	dir := t.TempDir()
	r := newRig(t, nil)
	g := gate(r.stt)
	longID := r.tg.push(friend, longVoice())
	first, _ := r.startProcess(dir)
	r.waitJobs(1)
	note, start := r.tg.push(friend, voice()), r.tg.push(friend, map[string]any{"text": "/start"})
	r.waitJobs(2)
	g.release("job-2")
	// An answer is on the list before its update is finished, and that is before the log
	// line; the file is the only thing to look at from outside.
	r.waitFor("both on the list", func() bool {
		data, _ := os.ReadFile(filepath.Join(dir, answeredFile))
		return strings.Count(string(data), ":") == 3 && len(r.answersTo(note)) == 1 && len(r.answersTo(start)) == 1
	})
	waiting := r.tg.push(friend, longVoice())
	r.waitFor("the second long one waiting", func() bool { return slices.Contains(r.tg.visible(friend), textQueued) })
	if err := first.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	if n := r.tg.unconfirmed(); n != 4 {
		t.Fatalf("%d unconfirmed updates, want 4", n)
	}

	g.release()
	second, log := r.startProcess(dir)
	r.waitFor("everything confirmed", func() bool { return r.tg.unconfirmed() == 0 })
	if err := second.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := second.Wait(); err != nil {
		t.Fatalf("the second process: %v\n%s", err, log)
	}
	for name, id := range map[string]int64{"long": longID, "note": note, "help": start, "waiting": waiting} {
		if got := r.answersTo(id); len(got) != 1 {
			t.Errorf("%s: %d answers, want 1", name, len(got))
		}
	}
	if n := len(r.stt.submitted()); n != 3 {
		t.Errorf("%d uploads, want 3", n)
	}
	if !strings.Contains(log.String(), `"updates answered before the restart" count=2`) {
		t.Errorf("log:\n%s", log)
	}
}

func TestStateFileHoldsNothingPersonal(t *testing.T) {
	dir := t.TempDir()
	r, g, _, _ := answeredBesideALong(t, dir)
	g.release()
	r.settled()
	_ = r.stop()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != answeredFile {
		t.Fatalf("files: %v, %v; want %s only", entries, err, answeredFile)
	}
	data, err := os.ReadFile(filepath.Join(dir, answeredFile))
	if err != nil {
		t.Fatal(err)
	}
	// The whole content is checked, so nothing unexpected can hide in it.
	if !regexp.MustCompile(`^\{"answered":\{("[0-9a-f]{32}":[0-9]{10},?){5}\}\}$`).Match(data) {
		t.Fatalf("the file has another shape: %s", data)
	}
	for _, private := range []string{fmt.Sprint(friend), fmt.Sprint(stranger)} {
		if strings.Contains(string(data), private) {
			t.Error("a chat id is in the file")
		}
	}
	r.noLeaks()
}

// A text that Telegram did not take may not be listed: if its update comes again, the
// text gets another chance.
func TestLostReplyIsNotListed(t *testing.T) {
	dir := t.TempDir()
	r := newRig(t, func(c *Config) { c.StateDir = dir })
	r.bot.timing.replyLimit = shortOutage
	g := gate(r.stt)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		return method == "sendDocument" && badGateway(w)
	})
	r.tg.push(friend, longVoice())
	r.start()
	r.waitJobs(1)
	r.tg.push(friend, voice())
	r.waitJobs(2)
	g.release("job-2")
	r.waitFor("the loss", func() bool { return strings.Contains(r.log.String(), "reply lost") })
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	next := r.restarted()
	r.tg.setHook(nil)
	g.release()
	next.start()
	next.settled()
	shown := 0
	for _, text := range r.tg.visible(friend) {
		if text == "text job-2" {
			shown++
		}
	}
	if shown != 1 {
		t.Fatalf("the text is %d times in the chat, want once", shown)
	}
}

func TestKeysOfAnsweredMessages(t *testing.T) {
	a := listIn("", &syncBuffer{})
	msg := func(chat, id int64) update {
		m := &message{ID: id}
		m.Chat.ID = chat
		return update{Message: m}
	}
	keys := map[string]string{
		"message": a.keyOf(msg(1, 23)), "other message": a.keyOf(msg(1, 24)), "digits moved": a.keyOf(msg(12, 3)),
		"press": a.keyOf(update{Press: &callbackQuery{ID: "1"}}), "other press": a.keyOf(update{Press: &callbackQuery{ID: "2"}}),
		"other bot": newAnswered("", NewSecret("2:x"), slog.New(slog.DiscardHandler)).keyOf(msg(1, 23)),
	}
	seen := map[string]string{}
	for name, key := range keys {
		if other, ok := seen[key]; ok || len(key) != 32 {
			t.Errorf("%s has the key of %s, or a bad one: %q", name, other, key)
		}
		seen[key] = name
	}
	if a.keyOf(msg(1, 23)) != keys["message"] || a.keyOf(update{}) != "" || a.has("") {
		t.Error("a key must be the same every time, and an empty update has none")
	}
}

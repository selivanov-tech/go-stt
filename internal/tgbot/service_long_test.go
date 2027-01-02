package tgbot

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// speech is a worker that recognizes a recording in windows, from the file the service
// has stored. "secretwordN" is spoken at N/2 seconds.
type speech struct {
	*httptest.Server
	lengthS float64
	noteS   float64                                   // the length of a file under 1 KB, when set
	hold    func(piece string, times int) (wait bool) // true: no answer until the service ends
	refuse  func(piece string) (code int)             // 0: no refusal

	mu    sync.Mutex
	asked map[string]int // "length" or the offset of a window
	sum   [sha256.Size]byte
}

func newSpeech(t *testing.T, lengthS float64) *speech {
	s := &speech{lengthS: lengthS, asked: map[string]int{}}
	s.Server = httptest.NewServer(s)
	t.Cleanup(func() { s.CloseClientConnections(); s.Close() })
	return s
}

func (s *speech) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Path     string  `json:"audio_path"`
		Offset   float64 `json:"offset_s"`
		Duration float64 `json:"duration_s"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	piece := "length"
	if r.URL.Path == "/transcribe" {
		piece = fmt.Sprint(req.Offset)
	}
	s.mu.Lock()
	s.asked[piece]++
	times := s.asked[piece]
	s.mu.Unlock()
	if s.hold != nil && s.hold(piece, times) {
		<-r.Context().Done()
		return
	}
	if s.refuse != nil {
		if code := s.refuse(piece); code != 0 {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"detail":"secretword of the worker"}`))
			return
		}
	}
	f, err := os.Open(req.Path)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	defer func() { _ = f.Close() }()
	length := s.lengthS
	if info, err := f.Stat(); s.noteS > 0 && err == nil && info.Size() < 1<<10 {
		length = s.noteS
	}
	if piece == "length" {
		h := sha256.New()
		_, _ = io.Copy(h, f)
		s.mu.Lock()
		h.Sum(s.sum[:0])
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"duration_s": length, "seek": true})
		return
	}
	end := min(req.Offset+req.Duration, length)
	words := []map[string]any{}
	for n := 0; float64(n)/2+0.4 <= end; n++ {
		if at := float64(n) / 2; at >= req.Offset {
			words = append(words, map[string]any{"start": at, "end": at + 0.4, "text": fmt.Sprintf("secretword%d", n)})
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"text": "", "engine": "fake", "offset_s": req.Offset, "duration_s": req.Duration,
		"words": words, "audio_duration_s": end - req.Offset, "end_of_audio": end >= length})
}

func (s *speech) text() string { return spoken(s.lengthS) }

func spoken(lengthS float64) string {
	var words []string
	for n := 0; float64(n)/2+0.4 <= lengthS; n++ {
		words = append(words, fmt.Sprintf("secretword%d", n))
	}
	return strings.Join(words, " ")
}

func (s *speech) times(piece string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked[piece]
}

// newEditor is an LLM that writes every word with a capital. It refuses the part of the
// text in which the first word stands.
func newEditor(t *testing.T) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		part := req.Messages[len(req.Messages)-1].Content
		if strings.Contains(part, "secretword0 ") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
			"message":       map[string]any{"content": strings.ReplaceAll(part, "secretword", "Secretword")},
			"finish_reason": "stop",
		}}})
	}))
	t.Cleanup(s.Close)
	return s
}

// longStage is the bot with a local Bot API server and the real service with windows.
type longStage struct {
	*rig
	bin, data, token, otherToken string
	env                          []string
	log                          *syncBuffer
	route                        *serviceRoute
	service                      *serviceProcess
}

func newLongStage(t *testing.T, bin, workerURL string, env ...string) *longStage {
	t.Helper()
	st := &longStage{bin: bin, data: filepath.Join(t.TempDir(), "data"), log: &syncBuffer{},
		token: newServiceToken(t), otherToken: newServiceToken(t)}
	st.rig = newRig(t, func(c *Config) {
		c.STTToken, c.MaxFile, c.JobTimeout = NewSecret(st.token), 300<<20, 5*time.Minute
	})
	st.useLocalServer()
	st.env = append([]string{
		"STT_STORE=dir", "STT_DATA_DIR=" + st.data, "STT_WORKER_AUDIO_DIR=" + filepath.Join(st.data, "audio"),
		"STT_TOKENS=bot:" + st.token + ",other:" + st.otherToken, "STT_WORKER_URL=" + workerURL,
		"STT_CORRECT_API_KEY=fake-key", "STT_CORRECT_BASE_URL=" + newEditor(t).URL,
	}, env...)
	st.route = newServiceRoute(st.bot)
	st.startService()
	return st
}

func (st *longStage) startService() {
	st.t.Helper()
	st.service = startService(st.t, st.bin, st.log, st.env...)
	st.route.service.Store(st.service)
}

// restartBot ends the bot, which must leave one recording, and returns its successor.
func (st *longStage) restartBot() *rig {
	st.t.Helper()
	if err := st.stop(); err != nil {
		st.t.Fatal(err)
	}
	if n := st.tg.unconfirmed(); n != 1 {
		st.t.Fatalf("%d unconfirmed updates after the stop, want the recording", n)
	}
	next := st.restarted()
	next.bot.stt.client.Transport = st.route
	return next
}

func (st *longStage) checkLogs(bots ...*rig) {
	st.t.Helper()
	logs := map[string]string{"service": st.log.String()}
	for i, b := range bots {
		b.noLeaks()
		logs[fmt.Sprintf("bot %d", i+1)] = b.log.String()
	}
	for name, content := range logs {
		for _, private := range []string{st.token, st.otherToken, "ecretword", "fake-key", testToken, "secret_path"} {
			if strings.Contains(content, private) {
				st.t.Errorf("the log of the %s holds private data", name)
			}
		}
	}
	if st.t.Failed() {
		st.t.Logf("service log:\n%s", st.log)
	}
}

// putFile makes Telegram give this file for every recording and returns its checksum.
func (st *longStage) putFile(size int64) [sha256.Size]byte {
	st.t.Helper()
	path := st.tg.store("documents/secret_path.mp4", []byte("the beginning"))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		st.t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt([]byte("the end"), size-7); err != nil { // a hole in between: no space on the disk
		st.t.Fatal(err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, 0, size)); err != nil {
		st.t.Fatal(err)
	}
	st.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		if method == "getFile" {
			_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"file_path":%q,"file_size":%d}}`, path, size)
		}
		return method == "getFile"
	})
	return [sha256.Size]byte(h.Sum(nil))
}

func meeting(size int64) map[string]any {
	return map[string]any{"document": map[string]any{"file_id": "f", "file_unique_id": "u", "mime_type": "video/mp4", "file_name": "secret_file.mp4", "file_size": size}}
}

// A video of 40 MB and 11 minutes. In its third window first the bot ends, then the
// service is killed; both start again. The recording is sent once, recognized once and
// answered once.
func TestLongRecordingOverRestartsOfBothSides(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	const size = 40 << 20
	worker := newSpeech(t, 700)
	worker.hold = func(piece string, times int) bool { return piece == "220" && times == 1 }
	st := newLongStage(t, buildService(t), worker.URL)
	sum := st.putFile(size)

	id := st.tg.push(friend, meeting(size))
	st.start()
	const shown = "🎧 Распознаю… Готово 3 мин из 11 мин."
	st.waitFor("the progress in the chat", func() bool { return slices.Equal(st.tg.visible(friend), []string{shown}) })
	if left := st.tg.filesLeft(); len(left) != 0 {
		t.Fatalf("the service has the recording, but the Bot API server still has %v", left)
	}

	next := st.restartBot()
	st.service.end(syscall.SIGKILL)
	files := len(st.tg.made("getFile"))
	next.start()
	next.waitFor("the new bot looking for its job", func() bool { return st.route.searched("error") > 0 })
	st.startService()
	next.settled()

	got := next.answersTo(id)
	if len(got) != 1 || len(next.tg.replies()) != 1 {
		t.Fatalf("%d answers, want one", len(next.tg.replies()))
	}
	text, noted := strings.CutSuffix(got[0], "\n\n"+textPartly)
	if !noted || strings.ToLower(text) != worker.text() {
		t.Fatalf("the file has %d characters, want all %d words and the note", len(text), strings.Count(worker.text(), " ")+1)
	}
	if !strings.HasPrefix(text, "secretword0 ") || !strings.Contains(text, " Secretword1399") {
		t.Fatal("want the first part as it was recognized and the last one corrected")
	}
	reply := next.tg.replies()[0]
	if reply.params["caption"] != textPartly || reply.button() {
		t.Fatalf("caption %v, button %v", reply.params["caption"], reply.button())
	}

	if n := st.route.submitted("202"); n != 1 || len(st.route.submits) != 1 {
		t.Fatalf("submits = %v, want the recording sent once", st.route.submits)
	}
	if len(st.tg.made("getFile")) != files {
		t.Fatal("the restarted bot asked for the file again")
	}
	if worker.sum != sum {
		t.Fatal("the worker got another file")
	}
	if a, b, c := worker.times("0"), worker.times("110"), worker.times("220"); a != 1 || b != 1 || c != 2 {
		t.Fatalf("windows recognized %d, %d and %d times, want 1, 1 and 2", a, b, c)
	}
	next.statusGone()
	if stored, err := os.ReadDir(filepath.Join(st.data, "audio")); err != nil || len(stored) != 0 {
		t.Fatalf("recordings left in the service: %d, %v", len(stored), err)
	}

	// For another consumer the job does not exist: the same answer as for no job at all.
	m := &message{ID: id}
	m.Chat.ID = friend
	key := newJobRequest(NewSecret(testToken), m, &media{UniqueID: "u"}, "ru").key
	own, err := next.bot.stt.find(t.Context(), key)
	if err != nil || own.Status != "done" {
		t.Fatalf("the job of the bot: %q, %v", own.Status, err)
	}
	other := newSTT(st.service.url, NewSecret(st.otherToken))
	_, byID := other.job(t.Context(), own.ID)
	_, byKey := other.find(t.Context(), key)
	_, none := other.job(t.Context(), strings.Repeat("0", 32))
	for name, err := range map[string]error{"by id": byID, "by key": byKey, "no such job": none} {
		if !errors.Is(err, errJobGone) {
			t.Errorf("%s: %v, want %v", name, err, errJobGone)
		}
	}
	_ = next.stop()
	st.checkLogs(st.rig, next)
}

// A note passes a recording of 11 minutes that hangs in its third window. Then the bot
// stops, the service is killed, and both start again: each has one job and one answer.
func TestNotePassesALongRecordingInTheRealService(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	worker := newSpeech(t, 700)
	worker.noteS = 30
	worker.hold = func(piece string, times int) bool { return piece == "220" && times == 1 }
	st := newLongStage(t, buildService(t), worker.URL) // two slots, one of them for long windows
	st.bot.cfg.StateDir = t.TempDir()
	st.bot.answered = newAnswered(st.bot.cfg.StateDir, st.bot.cfg.Token, st.bot.log)
	video := st.tg.store("documents/secret_path.mp4", make([]byte, 6<<20))
	st.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "getFile" || n > 1 { // the note is a file of the fake itself
			return false
		}
		_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"file_path":%q,"file_size":%d}}`, video, 6<<20)
		return true
	})
	long := st.tg.push(friend, meeting(6<<20)) // no duration: its size says long
	st.start()
	st.waitFor("the long recording hanging", func() bool { return worker.times("220") == 1 })

	note := st.tg.push(friend, voice())
	st.waitFor("the answer to the note", func() bool { return len(st.answersTo(note)) == 1 })
	want := spoken(30) + "\n\n" + textUncorrected
	if got := st.answersTo(note)[0]; got != want || len(st.answersTo(long)) != 0 {
		t.Fatalf("the note got %d characters, want %d, and the long recording nothing yet", len(got), len(want))
	}
	if err := st.stop(); err != nil {
		t.Fatal(err)
	}
	if n := st.tg.unconfirmed(); n != 2 {
		t.Fatalf("%d unconfirmed updates, want both", n)
	}
	st.service.end(syscall.SIGKILL)
	next := st.restarted()
	next.bot.stt.client.Transport = st.route
	st.startService()
	next.start()
	next.settled()
	if a, b := len(next.answersTo(note)), len(next.answersTo(long)); a != 1 || b != 1 {
		t.Fatalf("%d answers to the note and %d to the long recording, want one each", a, b)
	}
	text, _ := strings.CutSuffix(next.answersTo(long)[0], "\n\n"+textPartly)
	if strings.ToLower(text) != worker.text() {
		t.Fatal("the long recording has another text")
	}
	if n := st.route.submitted("202"); n != 2 || len(st.route.submits) != 1 {
		t.Fatalf("submits = %v, want each recording sent once", st.route.submits)
	}
	_ = next.stop()
	st.checkLogs(st.rig, next)
}

func TestFailuresOfTheRealService(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	bin := buildService(t)
	always := func(code int) func(string) int { return func(string) int { return code } }
	for reason, c := range map[string]struct {
		env     string
		refuse  func(string) int
		away    bool
		want    string
		outcome string
	}{
		"too_long":           {env: "STT_MAX_JOB_SECONDS=300", want: tooLongText(5 * time.Minute), outcome: "too_long"},
		"unreadable_audio":   {refuse: always(http.StatusBadRequest), want: textNoSound, outcome: "unreadable"},
		"gave_up":            {refuse: always(http.StatusInternalServerError), want: textFailed, outcome: "failed"},
		"engine_error":       {refuse: always(http.StatusUnprocessableEntity), want: textFailed, outcome: "failed"},
		"worker_unavailable": {env: "STT_WORKER_WAIT=2s", away: true, want: textFailed, outcome: "failed"},
	} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			worker := newSpeech(t, 700)
			worker.refuse = c.refuse
			if c.away {
				worker.Close()
			}
			env := []string{"STT_LONG_WINDOWS=1"}
			if c.env != "" {
				env = append(env, c.env)
			}
			st := newLongStage(t, bin, worker.URL, env...)
			st.putFile(1 << 20)
			st.tg.push(friend, meeting(1<<20))
			st.start()
			if got := st.oneReply(); got.text() != c.want || got.method != "sendMessage" {
				t.Fatalf("reply = %q by %s, want %q", got.text(), got.method, c.want)
			}
			st.settled()
			_ = st.stop()
			if want := `outcome=` + c.outcome + ` `; !strings.Contains(st.rig.log.String(), want) ||
				!strings.Contains(st.rig.log.String(), `err="stt: job failed `+reason+`"`) {
				t.Fatalf("the log misses %q or the reason:\n%s", want, st.rig.log)
			}
			if left := st.tg.filesLeft(); len(left) != 0 || st.route.submitted("202") != 1 {
				t.Fatalf("files left: %v, submits: %v", left, st.route.submits)
			}
			st.checkLogs(st.rig)
		})
	}
}

// A text of one message from the real service gets the button, and the button works.
func TestShortRecordingAndItsButtonWithTheRealService(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	worker := newSpeech(t, 30)
	st := newLongStage(t, buildService(t), worker.URL)
	st.tg.push(friend, voice())
	st.start()
	st.settled()
	want := worker.text() + "\n\n" + textUncorrected // the editor refuses the first part, here the only one
	st.waitFor("the file alone", func() bool { return len(st.tg.inChat(friend)) == 1 })
	file := st.tg.inChat(friend)[0]
	if !file.file || !file.button || file.text != want {
		t.Fatalf("message: file %v, button %v, %d characters", file.file, file.button, len(file.text))
	}
	st.tg.press(friend, file, nil)
	st.settled()
	if got := st.tg.visible(friend); len(got) != 2 || got[1] != want {
		t.Fatalf("%d messages, want the file and its text", len(got))
	}
	if left := st.tg.filesLeft(); len(left) != 0 {
		t.Fatalf("files left: %v", left)
	}
	_ = st.stop()
	st.checkLogs(st.rig)
}

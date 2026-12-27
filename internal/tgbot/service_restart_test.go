package tgbot

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// serviceRoute carries the bot's requests to the current run of the service, which gets
// a new port every time, and counts how the submits ended.
type serviceRoute struct {
	next    http.RoundTripper
	service atomic.Pointer[serviceProcess]

	mu       sync.Mutex
	submits  map[string]int // by status code, or "error"
	searches map[string]int // by key, the same way
	polls    int            // answered ones
}

func newServiceRoute(b *Bot) *serviceRoute {
	s := &serviceRoute{next: b.stt.client.Transport, submits: map[string]int{}, searches: map[string]int{}}
	b.stt.client.Transport = s
	return s
}

func (s *serviceRoute) RoundTrip(req *http.Request) (*http.Response, error) {
	to, err := url.Parse(s.service.Load().url)
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.URL.Host, req.Host = to.Host, to.Host
	resp, err := s.next.RoundTrip(req)

	outcome := "error"
	if err == nil {
		outcome = strconv.Itoa(resp.StatusCode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case req.Method == http.MethodPost:
		s.submits[outcome]++
	case req.URL.Path == "/v1/jobs":
		s.searches[outcome]++
	case err == nil:
		s.polls++
	}
	return resp, err
}

func (s *serviceRoute) submitted(outcome string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.submits[outcome]
}

func (s *serviceRoute) searched(outcome string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.searches[outcome]
}

func (s *serviceRoute) polled() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.polls
}

// The service ends while it recognises a recording and starts again on the same
// directory. Every step waits for an event; the times are only there to end a hang.
func TestServiceRestartUnderTheBot(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	bin := buildService(t)
	const text = "Secret words, in ru."

	for name, c := range map[string]struct {
		signal   syscall.Signal
		drain    string // STT_DRAIN_TIMEOUT
		finishes bool   // the worker answers during the clean stop
		arrives  string // when a second recording comes: "", "stopping" or "down"
	}{
		"clean stop, job finished in time":       {signal: syscall.SIGTERM, drain: "1m", finishes: true},
		"clean stop, job cut off":                {signal: syscall.SIGTERM, drain: "2s"},
		"killed":                                 {signal: syscall.SIGKILL, drain: "1m"},
		"new recording while the service stops":  {signal: syscall.SIGTERM, drain: "1m", finishes: true, arrives: "stopping"},
		"new recording while the service is off": {signal: syscall.SIGKILL, drain: "1m", arrives: "down"},
	} {
		t.Run(name, func(t *testing.T) {
			hold := make(chan struct{})
			release := sync.OnceFunc(func() { close(hold) })
			var atWorker atomic.Int64
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req map[string]any
				_ = json.NewDecoder(r.Body).Decode(&req)
				atWorker.Add(1)
				select {
				case <-hold:
					_, _ = w.Write([]byte(`{"text":"secret words in ru","engine":"mock"}`))
				case <-r.Context().Done(): // the service has ended
				}
			}))
			t.Cleanup(worker.Close)
			t.Cleanup(release) // first, or Close would wait for a held request
			llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"` + text + `"},"finish_reason":"stop"}]}`))
			}))
			t.Cleanup(llm.Close)

			token := newServiceToken(t)
			r := newRig(t, func(c *Config) {
				c.AllowedChats = []int64{friend, friend2}
				c.STTToken = NewSecret(token)
				c.JobTimeout = 5 * time.Minute
			})
			r.patience = time.Minute
			r.bot.timing.sttOutage = 5 * time.Minute
			log := &syncBuffer{}
			t.Cleanup(func() { // after both have ended
				r.noLeaks()
				for name, content := range map[string]string{"service": log.String(), "bot": r.log.String()} {
					for _, private := range []string{token, "ecret words", "fake-key", "audio_base64"} {
						if strings.Contains(content, private) {
							t.Errorf("the %s log holds private data", name)
						}
					}
				}
				if t.Failed() {
					t.Logf("service log:\n%s\nbot log:\n%s", log, r.log)
				}
			})
			env := []string{
				"STT_STORE=dir", "STT_DATA_DIR=" + filepath.Join(t.TempDir(), "data"), "STT_DRAIN_TIMEOUT=" + c.drain,
				"STT_TOKENS=bot:" + token, "STT_WORKER_URL=" + worker.URL,
				"STT_CORRECT_API_KEY=fake-key", "STT_CORRECT_BASE_URL=" + llm.URL,
			}
			route := newServiceRoute(r.bot)
			service := startService(t, bin, log, env...)
			route.service.Store(service)

			recordings := []int64{r.tg.push(friend, voice())}
			r.start()
			r.waitFor("the recording at the worker", func() bool { return atWorker.Load() == 1 && route.polled() > 0 })

			if err := service.cmd.Process.Signal(c.signal); err != nil {
				t.Fatal(err)
			}
			if c.signal == syscall.SIGTERM {
				r.waitFor("the stop", func() bool { return strings.Contains(log.String(), "finishing the work") })
			}
			if c.arrives == "stopping" {
				recordings = append(recordings, r.tg.push(friend2, voice()))
				r.waitFor("a 503 for the new recording", func() bool { return route.submitted("503") > 0 })
			}
			if c.finishes {
				release()
			}
			select {
			case <-service.exited:
			case <-time.After(r.patience):
				t.Fatal("the service did not stop")
			}
			if c.arrives == "down" {
				recordings = append(recordings, r.tg.push(friend2, voice()))
				// Only a recording without a job searches by key; the first one has its job and
				// asks for it by id. So this is the new recording, trying and failing.
				r.waitFor("a failed attempt", func() bool { return route.searched("error") > 0 })
			}
			if !c.finishes && len(r.tg.replies()) != 0 {
				t.Fatalf("an answer before the job was done: %+v", r.tg.replies())
			}
			release()
			route.service.Store(startService(t, bin, log, env...))

			r.settled()
			for _, id := range recordings {
				if got := r.answersTo(id); len(got) != 1 || got[0] != text {
					t.Fatalf("message %d got %q, want the text once", id, got)
				}
			}
			if n := len(r.tg.replies()); n != len(recordings) {
				t.Fatalf("%d replies for %d recordings", n, len(recordings))
			}
			if n := route.submitted("202"); n != len(recordings) {
				t.Fatalf("the service accepted %d jobs for %d recordings", n, len(recordings))
			}
			if c.arrives == "" && len(route.submits) != 1 {
				t.Fatalf("submits = %v, want only the first one", route.submits)
			}
			if !strings.Contains(log.String(), "jobs recovered") {
				t.Fatal("the second start did not read the directory")
			}
			r.statusGone()
			_ = r.stop()
		})
	}
}

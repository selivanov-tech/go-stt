package tgbot

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// The tests below run the bot against the real service: cmd/server as a process of its
// own, with authentication on. Only its worker, the LLM and Telegram are fakes.

// needsStreamedJobs: the service of this branch does not take a recording as a stream yet.
func needsStreamedJobs(t *testing.T) {
	t.Helper()
	t.Skip("needs POST /v1/jobs with the recording as its body")
}

func buildService(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "go-stt")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/server").CombinedOutput(); err != nil {
		t.Fatalf("build the service: %v\n%s", err, out)
	}
	return bin
}

// serviceProcess is one run of the binary.
type serviceProcess struct {
	t      *testing.T
	cmd    *exec.Cmd
	url    string
	log    *syncBuffer
	exited chan struct{}
}

// startService runs the binary on a free port and waits until it answers.
func startService(t *testing.T, bin string, log *syncBuffer, env ...string) *serviceProcess {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), bin)
	cmd.Env = append(slices.Clone(env), "STT_ADDR="+addr) // nothing from the environment of the test
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &serviceProcess{t: t, cmd: cmd, url: "http://" + addr, log: log, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(p.exited) }()
	t.Cleanup(func() { p.end(syscall.SIGTERM) })
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if resp, err := http.Get(p.url + "/healthz"); err == nil {
			_ = resp.Body.Close()
			return p
		}
	}
	t.Fatalf("the service did not come up:\n%s", log)
	return nil
}

// end sends a signal and waits for the exit.
func (p *serviceProcess) end(sig syscall.Signal) {
	p.t.Helper()
	_ = p.cmd.Process.Signal(sig)
	select {
	case <-p.exited:
	case <-time.After(time.Minute):
		_ = p.cmd.Process.Kill()
		p.t.Error("the service did not stop")
	}
}

func newServiceToken(t *testing.T) string { // what "openssl rand -hex 32" prints
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func TestWithTheRealService(t *testing.T) {
	needsStreamedJobs(t)
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	bin := buildService(t)

	var audioBytes, transcriptions, corrections atomic.Int64
	var hold atomic.Pointer[chan struct{}] // when set, the worker answers after it is closed
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Audio    string `json:"audio_base64"`
			Language string `json:"language"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		audio, _ := base64.StdEncoding.DecodeString(req.Audio)
		audioBytes.Store(int64(len(audio)))
		transcriptions.Add(1)
		if c := hold.Load(); c != nil {
			<-*c
		}
		_, _ = w.Write([]byte(`{"text":"secret words in ` + req.Language + `","engine":"mock"}`))
	}))
	t.Cleanup(worker.Close)
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		corrections.Add(1)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"Secret words, in ru."},"finish_reason":"stop"}]}`))
	}))
	t.Cleanup(llm.Close)

	token := newServiceToken(t)
	base := []string{
		"STT_TOKENS=bot:" + token + ",other:" + newServiceToken(t),
		"STT_WORKER_URL=" + worker.URL,
		"STT_CORRECT_API_KEY=fake-key",
		"STT_CORRECT_BASE_URL=" + llm.URL,
	}
	withService := func(t *testing.T, botToken string, env ...string) (*rig, *syncBuffer) {
		log := &syncBuffer{}
		url := startService(t, bin, log, append(slices.Clone(base), env...)...).url
		// Through LoadConfig, so the token passes the bot's own checks.
		cfg, err := LoadConfig(func(key string) string {
			return map[string]string{"TGBOT_TOKEN": testToken, "TGBOT_STT_URL": url, "TGBOT_STT_TOKEN": botToken}[key]
		})
		if err != nil {
			t.Fatal(err)
		}
		r := newRig(t, func(c *Config) {
			c.STTURL, c.STTToken, c.JobTimeout = cfg.STTURL, cfg.STTToken, 30*time.Second
		})
		r.patience = time.Minute
		t.Cleanup(func() {
			for name, text := range map[string]string{"service": log.String(), "bot": r.log.String()} {
				for _, private := range []string{botToken, token, "ecret words", "fake-key"} {
					if strings.Contains(text, private) {
						t.Errorf("the %s log holds private data", name)
					}
				}
			}
		})
		return r, log
	}

	t.Run("right token, largest file", func(t *testing.T) {
		r, log := withService(t, token)
		r.tg.file = make([]byte, testMaxFile)
		r.tg.push(friend, map[string]any{"voice": map[string]any{"file_id": "f", "duration": 5}})
		r.start()
		if got := r.oneReply().text(); got != "Secret words, in ru." {
			t.Fatalf("reply = %q", got)
		}
		if audioBytes.Load() != testMaxFile || corrections.Load() != 1 {
			t.Fatalf("the worker got %d bytes, the LLM %d calls", audioBytes.Load(), corrections.Load())
		}
		if !strings.Contains(log.String(), "consumer=bot") {
			t.Fatalf("the service log does not name the consumer:\n%s", log)
		}
		r.statusGone()
	})

	t.Run("wrong token, largest file", func(t *testing.T) {
		r, log := withService(t, newServiceToken(t))
		before := transcriptions.Load()
		r.tg.file = make([]byte, testMaxFile)
		r.tg.push(friend, map[string]any{"voice": map[string]any{"file_id": "f"}})
		r.start()
		if got := r.oneReply().text(); got != textFailed {
			t.Fatalf("reply = %q", got)
		}
		_ = r.stop()
		if !strings.Contains(r.log.String(), "outcome=stt_unauthorized") {
			t.Fatalf("bot log:\n%s", r.log)
		}
		if n := strings.Count(log.String(), "reason=unauthorized"); n != 1 || transcriptions.Load() != before {
			t.Fatalf("%d refused requests, want 1; %d transcriptions, want none", n, transcriptions.Load()-before)
		}
		r.statusGone()
	})

	t.Run("queue full", func(t *testing.T) {
		held := make(chan struct{})
		release := sync.OnceFunc(func() { close(held) })
		defer release() // or a failed test would leave the worker waiting
		hold.Store(&held)
		defer hold.Store(nil)
		r, log := withService(t, token, "STT_QUEUE_WORKERS=1", "STT_QUEUE_BUFFER=0")
		r.bot.allowed[friend2] = true // recordings of one chat never meet at the service
		before := transcriptions.Load()
		first := r.tg.push(friend, voice())
		r.start()
		r.waitFor("the first job", func() bool { return transcriptions.Load() == before+1 })
		second := r.tg.push(friend2, voice())
		r.waitFor("the refusal", func() bool { return len(r.tg.replies()) == 1 })
		release()
		r.waitFor("the first reply", func() bool { return len(r.tg.replies()) == 2 })
		got := r.tg.replies()
		if got[0].text() != textBusy || got[0].replyTo() != second {
			t.Fatalf("second message: %+v", got[0])
		}
		if got[1].text() != "Secret words, in ru." || got[1].replyTo() != first {
			t.Fatalf("first message: %+v", got[1])
		}
		if n := strings.Count(log.String(), "reason=queue_full"); n != 1 {
			t.Fatalf("%d refused requests, want 1", n)
		}
	})
}

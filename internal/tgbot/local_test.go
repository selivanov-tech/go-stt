package tgbot

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The token is in the path of every request, so nothing may be sent before the check.
func TestLocalServerMustHaveAPrivateAddress(t *testing.T) {
	for address, allowed := range map[string]bool{
		"127.0.0.1:1":              true,
		"[::1]:1":                  true,
		"10.255.255.254:1":         true,
		"172.18.0.5:1":             true,
		"192.168.1.1:1":            true,
		"[fd00::1]:1":              true,
		"[::ffff:127.0.0.1]:1":     true,
		"149.154.167.220:80":       false,
		"172.32.0.1:80":            false,
		"169.254.169.254:80":       false,
		"0.0.0.0:80":               false,
		"[2001:67c:4e8:f004::9]:1": false,
		"[::ffff:8.8.8.8]:80":      false,
	} {
		t.Run(address, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, err := newLocalHTTPClient().Transport.(*http.Transport).DialContext(ctx, "tcp", address)
			refused := err != nil && transportError("x", err).kind == kindAddress
			if refused == allowed {
				t.Fatalf("err = %v, want allowed = %v", err, allowed)
			}
		})
	}
}

func TestPublicAddressOfTheLocalServerEndsTheBot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // only ends a hang
	defer cancel()
	log := &syncBuffer{}
	cfg := Config{Token: NewSecret(testToken), LocalAPIURL: "http://192.0.2.1:1", LocalAPIDir: t.TempDir(), Workers: 1}
	err := New(cfg, slog.New(slog.NewTextHandler(log, nil))).Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "public address refused") {
		t.Fatalf("err = %v", err)
	}
	if s := err.Error() + log.String(); strings.Contains(s, testToken) || strings.Contains(s, "192.0.2.1") {
		t.Fatalf("the token or the address is in the output: %s", s)
	}
}

func TestLocalClientIgnoresTheProxy(t *testing.T) {
	if newLocalHTTPClient().Transport.(*http.Transport).Proxy != nil {
		t.Fatal("requests to the local server may go through a proxy")
	}
}

func TestLocalFileIsOpenedOnlyInTheDirectoryOfTheBot(t *testing.T) {
	base := t.TempDir()
	files := filepath.Join(base, "files")
	write := func(name string) string {
		path := filepath.Join(base, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("content"), 0o640); err != nil {
			t.Fatal(err)
		}
		return path
	}
	alt := strings.ReplaceAll(testToken, ":", "~")
	outside := write("outside.oga")
	link := filepath.Join(files, testToken, "voice", "link.oga")
	good := write("files/" + testToken + "/voice/a.oga")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]errKind{
		good:                               "",
		write("files/" + alt + "/music/b"): "",
		outside:                            kindPath,
		write("files/other-bot/voice/c"):   kindPath,
		files + "/" + testToken + "/../../outside.oga": kindPath,
		"voice/a.oga":                        kindPath,
		files + "/" + testToken:              kindPath,
		link:                                 kindFile,
		filepath.Dir(good):                   kindFile,
		files + "/" + testToken + "/missing": kindFile,
	} {
		tg := newTelegram("http://127.0.0.1", NewSecret(testToken))
		tg.files = files
		s, err := tg.openLocal(path, testMaxFile)
		if want == "" {
			if err != nil || s.size != 7 {
				t.Errorf("%s: err = %v", path, err)
				continue
			}
			for range 2 { // the second time it is already gone
				if !s.remove() {
					t.Errorf("%s was not removed", path)
				}
			}
			if data, err := io.ReadAll(s); err != nil || string(data) != "content" {
				t.Errorf("an open file must stay readable: %q, %v", data, err)
			}
			_ = s.Close()
			continue
		}
		if ce := asCallError(err); ce == nil || ce.kind != want || strings.Contains(err.Error(), testToken) {
			t.Errorf("%s: err = %v, want %q", path, err, want)
		}
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatal("a file outside the directory was touched")
	}
}

func TestLocalFileThatIsGoneIsAskedForOnceMore(t *testing.T) {
	r := newRig(t, nil)
	r.useLocalServer()
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "getFile" || n > 1 {
			return false
		}
		gone := filepath.Join(r.tg.local, testToken, "voice/gone.oga")
		_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"file_path":%q}}`, gone)
		return true
	})
	var s *sound
	err := r.bot.retry(t.Context(), func() (err error) { // only for a connection that fails
		s, err = r.bot.tg.open(t.Context(), "f", testMaxFile)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if n := len(r.tg.made("getFile")); n != 2 || s.size != int64(len(audioRaw)) {
		t.Fatalf("%d calls of getFile, size %d", n, s.size)
	}
}

func TestLocalFileOverTheLimitIsRefusedAndRemoved(t *testing.T) {
	r := newRig(t, nil)
	r.useLocalServer()
	err := r.bot.retry(t.Context(), func() error {
		_, err := r.bot.tg.open(t.Context(), "f", 5)
		return err
	})
	if ce := asCallError(err); ce == nil || !ce.tooBig {
		t.Fatalf("err = %v", err)
	}
	if left := r.tg.filesLeft(); len(left) != 0 {
		t.Fatalf("files left: %v", left)
	}
}

func TestSweepRemovesOnlyOldMediaOfThisBot(t *testing.T) {
	r := newRig(t, nil)
	r.useLocalServer()
	old := time.Now().Add(-2 * leftoverAge)
	for _, name := range []string{"voice/old", "documents/old.txt", "temp/old", "td.binlog", "voice/../../other/voice/old"} {
		path := r.tg.store(name, nil)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	r.tg.store("voice/new", nil)
	r.start()
	r.waitFor("the sweep", func() bool { return strings.Contains(r.log.String(), "removed=3 not_removed=0") })
	got := r.tg.filesLeft()
	slices.Sort(got)
	if want := []string{"../other/voice/old", "td.binlog", "voice/new"}; !slices.Equal(got, want) {
		t.Fatalf("files left: %v, want %v", got, want)
	}
	_ = r.stop()
	r.noLeaks()
}

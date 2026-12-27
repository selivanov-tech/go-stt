package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	cases := []struct {
		name    string
		profile Profile
		store   string
		wantErr bool
	}{
		{"local + memory", ProfileLocal, "memory", false},
		{"local + empty defaults ok", ProfileLocal, "", false},
		{"production + memory refused", ProfileProduction, "memory", true},
		{"production + empty refused", ProfileProduction, "", true},
		{"production + postgres ok", ProfileProduction, "postgres", false},
		{"production + sqlite ok", ProfileProduction, "sqlite", false},
		{"unknown profile refused", Profile("staging"), "postgres", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Config{Addr: "127.0.0.1:8080", Profile: tc.profile, Store: tc.store}
			if err := c.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestLoadEngineTimeout(t *testing.T) {
	cases := []struct {
		env  string
		want time.Duration
	}{
		{"45m", 45 * time.Minute},
		{"", DefaultEngineTimeout},
		{"soon", DefaultEngineTimeout},
		{"-1m", DefaultEngineTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv("STT_ENGINE_TIMEOUT", tc.env)
			if got := Load().EngineTimeout; got != tc.want {
				t.Fatalf("EngineTimeout = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLoadListensOnLoopbackByDefault(t *testing.T) {
	t.Setenv("STT_ADDR", "")
	if got := Load().Addr; got != "127.0.0.1:8080" {
		t.Fatalf("Addr = %q, want 127.0.0.1:8080", got)
	}
}

func TestLoadLimits(t *testing.T) {
	cases := []struct {
		workers, buffer         string
		wantWorkers, wantBuffer int
		wantErr                 bool
	}{
		{"", "", 2, 256, false},
		{"4", "0", 4, 0, false},
		{"0", "8", 0, 0, true},
		{"2", "8x", 0, 0, true},
		{"2", "-1", 0, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.workers+"/"+tc.buffer, func(t *testing.T) {
			t.Setenv("STT_QUEUE_WORKERS", tc.workers)
			t.Setenv("STT_QUEUE_BUFFER", tc.buffer)
			c := Load()
			if err := c.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && (c.QueueWorkers != tc.wantWorkers || c.QueueBuffer != tc.wantBuffer) {
				t.Fatalf("limits = %d/%d, want %d/%d", c.QueueWorkers, c.QueueBuffer, tc.wantWorkers, tc.wantBuffer)
			}
		})
	}
}

func TestLoadCorrection(t *testing.T) {
	for _, key := range []string{"API_KEY", "MODEL", "BASE_URL", "TIMEOUT", "PROVIDERS"} {
		t.Setenv("STT_CORRECT_"+key, "")
	}
	c := Load()
	if c.CorrectAPIKey != "" || c.CorrectModel != "deepseek/deepseek-v4.1-flash-1214" ||
		c.CorrectBaseURL != "https://openrouter.ai/api/v1" || c.CorrectTimeout != time.Minute || c.CorrectProviders != nil {
		t.Fatalf("correction defaults = %+v", c)
	}

	t.Setenv("STT_CORRECT_API_KEY", " key\n")
	t.Setenv("STT_CORRECT_TIMEOUT", "5s")
	t.Setenv("STT_CORRECT_PROVIDERS", "one, two,,")
	c = Load()
	if c.CorrectAPIKey != "key" || c.CorrectTimeout != 5*time.Second || !slices.Equal(c.CorrectProviders, []string{"one", "two"}) {
		t.Fatalf("key trimmed: %v, timeout %v, providers %q", c.CorrectAPIKey == "key", c.CorrectTimeout, c.CorrectProviders)
	}

	t.Setenv("STT_CORRECT_BASE_URL", "openrouter.ai/api/v1")
	if err := Load().Validate(); err == nil {
		t.Fatal("a base URL without a scheme must be refused")
	}
}

func TestAddressWithoutTokens(t *testing.T) {
	loopback := map[string]bool{
		"127.0.0.1:8080": true, "127.1.2.3:8080": true, "[::1]:8080": true, "localhost:8080": true, "LocalHost:8080": true,

		"0.0.0.0:8080": false, ":8080": false, "[::]:8080": false, "192.168.1.5:8080": false, "10.0.0.1:8080": false,
		"example.com:8080": false, "localhost.example.com:8080": false, "127.0.0.1.example.com:8080": false,
		"": false, "127.0.0.1": false,
	}
	for addr, want := range loopback {
		t.Setenv("STT_TOKENS", "")
		t.Setenv("STT_TOKENS_FILE", "")
		c := Load()
		c.Addr = addr // Load would turn an empty address into the default
		if err := c.Validate(); (err == nil) != want {
			t.Errorf("%q without tokens: err = %v, want a start: %v", addr, err, want)
		}
		t.Setenv("STT_TOKENS", "bot:"+strings.Repeat("a", 32))
		c = Load()
		c.Addr = addr
		if err := c.Validate(); err != nil {
			t.Errorf("%q with a token: %v", addr, err)
		}
	}
}

func TestLoadTokens(t *testing.T) {
	token := strings.Repeat("a", 32)
	dir := t.TempDir()
	file := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := file("good", "# consumers\nbot:"+token+"\n")
	cases := []struct {
		name, list, path string
		want             int
		wantErr          bool
	}{
		{"none", "", "", 0, false},
		{"environment", "bot:" + token, "", 1, false},
		{"file", "", good, 1, false},
		{"both", "bot:" + token, good, 0, true},
		{"no such file", "", filepath.Join(dir, "absent"), 0, true},
		{"pair instead of a path", "", "bot:" + token, 0, true},
		{"directory", "", dir, 0, true},
		{"empty file", "", file("empty", "\n"), 0, true},
		{"short token in a file", "", file("short", "bot:"+token[1:]), 0, true},
		{"short token", "bot:" + token[1:], "", 0, true},
		{"name repeats", "bot:" + token + ",bot:" + token + "b", "", 0, true},
		{"only a comma", ",", "", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("STT_ADDR", "")
			t.Setenv("STT_TOKENS", tc.list)
			t.Setenv("STT_TOKENS_FILE", tc.path)
			c := Load()
			err := c.Validate()
			if (err != nil) != tc.wantErr || c.Tokens.Len() != tc.want {
				t.Fatalf("Validate() = %v with %d consumers; want error %v, %d consumers", err, c.Tokens.Len(), tc.wantErr, tc.want)
			}
			if err != nil && (strings.Contains(err.Error(), token[1:]) || strings.Contains(err.Error(), dir)) {
				t.Fatalf("the error repeats the value of the setting: %v", err)
			}
		})
	}
}

// A secret can land in the wrong variable, so no start error repeats a value.
func TestStartErrorsDoNotRepeatValues(t *testing.T) {
	secret := strings.Repeat("a1", 32)
	for _, key := range []string{
		"STT_PROFILE", "STT_ADDR", "STT_QUEUE_WORKERS", "STT_QUEUE_BUFFER",
		"STT_TOKENS", "STT_TOKENS_FILE", "STT_CORRECT_BASE_URL",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, secret)
			err := Load().Validate()
			if err == nil {
				t.Fatal("the value must be refused")
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error repeats the value: %v", err)
			}
		})
	}
}

func TestLoadDurableJobs(t *testing.T) {
	cases := []struct {
		name, store, dir, ttl, drain string
		wantTTL, wantDrain           time.Duration
		wantErr                      bool
	}{
		{"defaults", "", "", "", "", time.Hour, 30 * time.Second, false},
		{"dir", "dir", "/data", "10m", "2m", 10 * time.Minute, 2 * time.Minute, false},
		{"dir without a directory", "dir", "", "", "", 0, 0, true},
		{"ttl without a unit", "dir", "/data", "60", "", 0, 0, true},
		{"zero ttl", "dir", "/data", "0s", "", 0, 0, true},
		{"negative drain", "", "", "", "-1s", 0, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range map[string]string{"STORE": tc.store, "DATA_DIR": tc.dir, "JOB_TTL": tc.ttl, "DRAIN_TIMEOUT": tc.drain} {
				t.Setenv("STT_"+key, value)
			}
			c := Load()
			err := c.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() = %v, want an error: %v", err, tc.wantErr)
			}
			if err == nil && (c.JobTTL != tc.wantTTL || c.DrainTimeout != tc.wantDrain || c.Durable() != (tc.store == "dir")) {
				t.Fatalf("ttl %v, drain %v, durable %v", c.JobTTL, c.DrainTimeout, c.Durable())
			}
		})
	}
	c := Config{Addr: "127.0.0.1:8080", Profile: ProfileProduction, Store: "dir", DataDir: "/data"}
	if err := c.Validate(); err != nil {
		t.Fatalf("production with dir: %v", err)
	}
}

func TestStartErrorsDoNotRepeatDurations(t *testing.T) {
	secret := strings.Repeat("a1", 32)
	for _, key := range []string{"STT_JOB_TTL", "STT_DRAIN_TIMEOUT"} {
		t.Setenv(key, secret)
		if err := Load().Validate(); err == nil || strings.Contains(err.Error(), secret) {
			t.Fatalf("%s: %v; want an error without the value", key, err)
		}
	}
}

func TestLoadLongRecordings(t *testing.T) {
	keys := []string{"STORE", "DATA_DIR", "WORKER_AUDIO_DIR", "MAX_UPLOAD_MB", "MAX_JOB_SECONDS", "WINDOW_SECONDS",
		"WINDOW_OVERLAP_SECONDS", "WINDOW_TIMEOUT", "WORKER_WAIT", "LONG_WINDOWS", "CORRECT_PARALLEL", "QUEUE_WORKERS"}
	load := func(t *testing.T, env map[string]string) (Config, error) {
		for _, key := range keys {
			t.Setenv("STT_"+key, env[key])
		}
		c := Load()
		return c, c.Validate()
	}
	with := func(pairs ...string) map[string]string {
		env := map[string]string{"STORE": "dir", "DATA_DIR": "/data", "WORKER_AUDIO_DIR": "/srv/audio", "QUEUE_WORKERS": "4"}
		for i := 0; i < len(pairs); i += 2 {
			env[pairs[i]] = pairs[i+1]
		}
		return env
	}

	c, err := load(t, nil)
	if err != nil || c.MaxUploadMB != 24 || c.MaxJobSeconds != 9000 || c.WindowSeconds != 120 || c.OverlapSeconds != 10 ||
		c.WindowTimeout != 3*time.Minute || c.WorkerWait != 15*time.Minute || c.LongWindows != 0 || c.CorrectParallel != 4 {
		t.Errorf("defaults = %+v, %v", c, err)
	}
	if c, err := load(t, with("LONG_WINDOWS", "3")); err != nil || c.MaxUploadMB != 300 || c.WorkerAudioDir != "/srv/audio" || c.LongWindows != 3 {
		t.Errorf("with a shared folder = %+v, %v", c, err)
	}
	for _, bad := range [][]string{
		{"STORE", "memory"}, {"WORKER_AUDIO_DIR", "audio"}, {"WORKER_AUDIO_DIR", "", "MAX_UPLOAD_MB", "300"},
		{"MAX_UPLOAD_MB", "0"}, {"MAX_UPLOAD_MB", "300MB"}, {"MAX_JOB_SECONDS", "0"}, {"WINDOW_SECONDS", "5"}, {"WINDOW_SECONDS", "601"},
		{"WINDOW_OVERLAP_SECONDS", "61"}, {"WINDOW_OVERLAP_SECONDS", "0"}, {"WINDOW_TIMEOUT", "180"}, {"WORKER_WAIT", "15"},
		{"LONG_WINDOWS", "0"}, {"LONG_WINDOWS", "5"}, {"CORRECT_PARALLEL", "0"},
	} {
		if _, err := load(t, with(bad...)); err == nil {
			t.Errorf("%v must be refused", bad)
		}
	}
}

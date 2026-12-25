package config

import (
	"slices"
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
			c := Config{Profile: tc.profile, Store: tc.store}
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

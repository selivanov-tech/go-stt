package tgbot

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testToken = "1000001:TEST-token_value"

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"TGBOT_TOKEN": testToken}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token.reveal() != testToken || len(cfg.AllowedChats) != 0 || cfg.STTURL != "http://127.0.0.1:8080" ||
		cfg.Language != "ru" || cfg.Workers != 2 || cfg.JobTimeout != 30*time.Minute || cfg.MaxAudio != 0 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadConfigValues(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte(testToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(env(map[string]string{
		"TGBOT_TOKEN_FILE":        file,
		"TGBOT_ALLOWED_CHATS":     " 101, 102,",
		"TGBOT_STT_URL":           "http://stt:8080/",
		"TGBOT_LANGUAGE":          "en",
		"TGBOT_WORKERS":           "4",
		"TGBOT_JOB_TIMEOUT":       "5m",
		"TGBOT_MAX_AUDIO_SECONDS": "600",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token.reveal() != testToken || fmt.Sprint(cfg.AllowedChats) != "[101 102]" || cfg.STTURL != "http://stt:8080" ||
		cfg.Language != "en" || cfg.Workers != 4 || cfg.JobTimeout != 5*time.Minute || cfg.MaxAudio != 10*time.Minute {
		t.Fatalf("unexpected values: %+v", cfg)
	}
}

func TestLoadConfigErrorsHideValues(t *testing.T) {
	const bad = "CANARY"
	cases := map[string]map[string]string{
		"no token":           {},
		"both token sources": {"TGBOT_TOKEN": testToken, "TGBOT_TOKEN_FILE": "/" + bad},
		"token format":       {"TGBOT_TOKEN": bad},
		"token file missing": {"TGBOT_TOKEN_FILE": "/nonexistent/" + bad},
		"chat not a number":  {"TGBOT_TOKEN": testToken, "TGBOT_ALLOWED_CHATS": "1," + bad},
		"group chat id":      {"TGBOT_TOKEN": testToken, "TGBOT_ALLOWED_CHATS": "-1001"},
		"stt url":            {"TGBOT_TOKEN": testToken, "TGBOT_STT_URL": "ftp://" + bad},
		"workers":            {"TGBOT_TOKEN": testToken, "TGBOT_WORKERS": "99"},
		"job timeout":        {"TGBOT_TOKEN": testToken, "TGBOT_JOB_TIMEOUT": bad},
		"max audio":          {"TGBOT_TOKEN": testToken, "TGBOT_MAX_AUDIO_SECONDS": "-1"},
	}
	for name, vars := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := LoadConfig(env(vars))
			if err == nil {
				t.Fatal("no error")
			}
			for _, secret := range []string{bad, testToken, "-1001"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("the error shows a value: %v", err)
				}
			}
		})
	}
}

func TestSecretIsNeverPrinted(t *testing.T) {
	cfg := Config{Token: NewSecret(testToken)}
	client := newTelegram("http://127.0.0.1", cfg.Token) // holds it in an unexported field
	var out bytes.Buffer
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		fmt.Fprintf(&out, format, cfg)
		fmt.Fprintf(&out, format, cfg.Token)
		fmt.Fprintf(&out, format, *client)
	}
	slog.New(slog.NewTextHandler(&out, nil)).Info("x", "cfg", cfg, "token", cfg.Token)
	slog.New(slog.NewJSONHandler(&out, nil)).Info("x", "cfg", cfg, "token", cfg.Token)
	_ = json.NewEncoder(&out).Encode(cfg)
	if strings.Contains(out.String(), testToken) || strings.Contains(out.String(), fmt.Sprintf("%x", testToken)) {
		t.Fatalf("token printed:\n%s", out.String())
	}
}

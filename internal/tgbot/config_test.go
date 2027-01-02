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

const (
	testToken    = "1000001:TEST-token_value"
	testSTTToken = "stt-TEST.token~value+/42=="
)

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"TGBOT_TOKEN": testToken}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token.reveal() != testToken || len(cfg.AllowedChats) != 0 || cfg.STTURL != "http://127.0.0.1:8080" ||
		cfg.Language != "ru" || cfg.Workers != 2 || cfg.JobTimeout != 90*time.Minute || cfg.MaxAudio != 0 || cfg.STTToken.reveal() != "" ||
		cfg.QueuePerChat != 10 || cfg.QueueTotal != 30 || cfg.DrainTimeout != time.Minute ||
		cfg.StateDir != "" || cfg.LocalAPIURL != "" || cfg.LocalAPIDir != "" || cfg.MaxFile != 20<<20 {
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
		"TGBOT_QUEUE_PER_CHAT":    "3",
		"TGBOT_QUEUE_TOTAL":       "7",
		"TGBOT_STATE_DIR":         "/nonexistent/state",
		"TGBOT_DRAIN_TIMEOUT":     "0",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token.reveal() != testToken || fmt.Sprint(cfg.AllowedChats) != "[101 102]" || cfg.STTURL != "http://stt:8080" ||
		cfg.Language != "en" || cfg.Workers != 4 || cfg.JobTimeout != 5*time.Minute || cfg.MaxAudio != 10*time.Minute ||
		cfg.QueuePerChat != 3 || cfg.QueueTotal != 7 || cfg.StateDir != "/nonexistent/state" || cfg.DrainTimeout != 0 {
		t.Fatalf("unexpected values: %+v", cfg)
	}
}

func TestLoadConfigErrorsHideValues(t *testing.T) {
	const bad = "CANARY"
	cases := map[string]map[string]string{
		"no token":           {},
		"both token sources": {"TGBOT_TOKEN": testToken, "TGBOT_TOKEN_FILE": "/" + bad},
		"token format":       {"TGBOT_TOKEN": bad},
		"both stt sources":   {"TGBOT_TOKEN": testToken, "TGBOT_STT_TOKEN": testSTTToken, "TGBOT_STT_TOKEN_FILE": "/" + bad},
		"stt name:token":     {"TGBOT_TOKEN": testToken, "TGBOT_STT_TOKEN": "name:" + bad},
		"stt token space":    {"TGBOT_TOKEN": testToken, "TGBOT_STT_TOKEN": bad + " x"},
		"stt file missing":   {"TGBOT_TOKEN": testToken, "TGBOT_STT_TOKEN_FILE": "/nonexistent/" + bad},
		"token file missing": {"TGBOT_TOKEN_FILE": "/nonexistent/" + bad},
		"chat not a number":  {"TGBOT_TOKEN": testToken, "TGBOT_ALLOWED_CHATS": "1," + bad},
		"group chat id":      {"TGBOT_TOKEN": testToken, "TGBOT_ALLOWED_CHATS": "-1001"},
		"stt url":            {"TGBOT_TOKEN": testToken, "TGBOT_STT_URL": "ftp://" + bad},
		"workers":            {"TGBOT_TOKEN": testToken, "TGBOT_WORKERS": "99"},
		"job timeout":        {"TGBOT_TOKEN": testToken, "TGBOT_JOB_TIMEOUT": bad},
		"queue per chat":     {"TGBOT_TOKEN": testToken, "TGBOT_QUEUE_PER_CHAT": "0"},
		"queue total":        {"TGBOT_TOKEN": testToken, "TGBOT_QUEUE_TOTAL": "51"},
		"drain timeout":      {"TGBOT_TOKEN": testToken, "TGBOT_DRAIN_TIMEOUT": "-1s"},
		"local url alone":    {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://" + bad},
		"local dir alone":    {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_FILES_DIR": "/" + bad},
		"local url https":    {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "https://" + bad, "TGBOT_LOCAL_API_FILES_DIR": "/"},
		"local url path":     {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://host/" + bad, "TGBOT_LOCAL_API_FILES_DIR": "/"},
		"local url user":     {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://" + bad + "@host", "TGBOT_LOCAL_API_FILES_DIR": "/"},
		"local dir relative": {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://host", "TGBOT_LOCAL_API_FILES_DIR": bad},
		"local dir missing":  {"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://host", "TGBOT_LOCAL_API_FILES_DIR": "/nonexistent/" + bad},
		"state dir relative": {"TGBOT_TOKEN": testToken, "TGBOT_STATE_DIR": bad},
		"file size":          {"TGBOT_TOKEN": testToken, "TGBOT_MAX_FILE_MB": "0"},
		"file size in cloud": {"TGBOT_TOKEN": testToken, "TGBOT_MAX_FILE_MB": "21"},
		"max audio":          {"TGBOT_TOKEN": testToken, "TGBOT_MAX_AUDIO_SECONDS": "-1"},
	}
	for name, vars := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := LoadConfig(env(vars))
			if err == nil {
				t.Fatal("no error")
			}
			for _, secret := range []string{bad, testToken, testSTTToken, "-1001"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("the error shows a value: %v", err)
				}
			}
		})
	}
}

func TestLocalAPISettings(t *testing.T) {
	dir := t.TempDir()
	cfg, err := LoadConfig(env(map[string]string{
		"TGBOT_TOKEN":               testToken,
		"TGBOT_LOCAL_API_URL":       "http://bot-api:8081/",
		"TGBOT_LOCAL_API_FILES_DIR": dir + "/",
		"TGBOT_MAX_FILE_MB":         "300",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalAPIURL != "http://bot-api:8081" || cfg.LocalAPIDir != dir || cfg.MaxFile != 300<<20 {
		t.Fatalf("unexpected values: %+v", cfg)
	}
	if got := New(cfg, slog.New(slog.DiscardHandler)).tg.base; got != cfg.LocalAPIURL {
		t.Fatalf("the bot talks to %q", got)
	}
	cfg.LocalAPIURL = ""
	if got := New(cfg, slog.New(slog.DiscardHandler)).tg.base; got != "https://api.telegram.org" {
		t.Fatalf("the bot talks to %q", got)
	}
}

func TestSTTTokenSources(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for name, vars := range map[string]map[string]string{
		"variable": {"TGBOT_STT_TOKEN": testSTTToken},
		"file":     {"TGBOT_STT_TOKEN_FILE": write("good", testSTTToken+"\n")},
	} {
		vars["TGBOT_TOKEN"] = testToken
		cfg, err := LoadConfig(env(vars))
		if err != nil || cfg.STTToken.reveal() != testSTTToken {
			t.Errorf("%s: token not loaded, err = %v", name, err)
		}
	}
	// Going on without a token would hide the mistake behind 401 answers.
	_, err := LoadConfig(env(map[string]string{"TGBOT_TOKEN": testToken, "TGBOT_STT_TOKEN_FILE": write("empty", " \n")}))
	if err == nil || !strings.Contains(err.Error(), "TGBOT_STT_TOKEN_FILE is empty") {
		t.Errorf("empty file: err = %v", err)
	}
}

func TestSecretIsNeverPrinted(t *testing.T) {
	cfg := Config{Token: NewSecret(testToken), STTToken: NewSecret(testSTTToken)}
	// Both clients hold a token in an unexported field.
	tg, stt := newTelegram("http://127.0.0.1", cfg.Token), newSTT("http://127.0.0.1", cfg.STTToken)
	var out bytes.Buffer
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		fmt.Fprintf(&out, format, cfg)
		fmt.Fprintf(&out, format, cfg.Token)
		fmt.Fprintf(&out, format, *tg)
		fmt.Fprintf(&out, format, *stt)
	}
	slog.New(slog.NewTextHandler(&out, nil)).Info("x", "cfg", cfg, "token", cfg.Token)
	slog.New(slog.NewJSONHandler(&out, nil)).Info("x", "cfg", cfg, "token", cfg.Token)
	_ = json.NewEncoder(&out).Encode(cfg)
	for _, token := range []string{testToken, testSTTToken} {
		if strings.Contains(out.String(), token) || strings.Contains(out.String(), fmt.Sprintf("%x", token)) {
			t.Fatalf("token printed:\n%s", out.String())
		}
	}
}

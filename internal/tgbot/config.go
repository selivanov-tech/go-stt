// Package tgbot is a Telegram front end for go-stt: a voice note in, its text out.
// It talks to Telegram by long polling and to go-stt over HTTP only.
//
// Two rules hold everywhere in this package. Bot API URLs contain the token, so no
// URL and no raw transport error leaves the HTTP helpers (see callError). Logs hold
// numbers and states only: no text, file names, user names or chat ids.
package tgbot

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const redacted = "[redacted]"

// Secret holds a value that must not be printed. The value sits behind a pointer,
// so even fmt's reflection over a struct with an unexported Secret shows an address.
type Secret struct{ v *string }

func NewSecret(s string) Secret { return Secret{v: &s} }

func (s Secret) reveal() string {
	if s.v == nil {
		return ""
	}
	return *s.v
}

func (Secret) String() string               { return redacted }
func (Secret) GoString() string             { return redacted }
func (Secret) LogValue() slog.Value         { return slog.StringValue(redacted) }
func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

type Config struct {
	Token        Secret
	AllowedChats []int64       // private chats that get service; empty means nobody
	LocalAPIURL  string        // base URL of a local Bot API server; empty means api.telegram.org
	LocalAPIDir  string        // where that server keeps its files, at the same path as there
	MaxFile      int64         // largest file accepted, in bytes
	STTURL       string        // go-stt base URL, no trailing slash
	STTToken     Secret        // bearer token for go-stt; empty means none is sent
	Language     string        // language sent with every job
	StateDir     string        // where the list of answered messages is kept; empty: nowhere
	Workers      int           // recordings handled at once, one short and one long per chat
	QueuePerChat int           // short, and as many long, recordings of one chat that may wait beside the running ones
	QueueTotal   int           // the same for all chats together
	DrainTimeout time.Duration // for accepted work at shutdown
	JobTimeout   time.Duration // cap for one recording, resend included
	MaxAudio     time.Duration // longest recording accepted; 0 means no limit
}

var (
	tokenFormat  = regexp.MustCompile(`^[0-9]+:[A-Za-z0-9_-]+$`)
	bearerFormat = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`) // RFC 6750, section 2.1
)

// LoadConfig reads the TGBOT_* variables. Errors name the variable, never its value.
func LoadConfig(getenv func(string) string) (Config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}

	token, err := loadToken(get)
	if err != nil {
		return Config{}, err
	}
	sttToken, err := loadSTTToken(get)
	if err != nil {
		return Config{}, err
	}
	localURL, localDir, err := loadLocalAPI(get)
	if err != nil {
		return Config{}, err
	}
	maxMB, err := strconv.Atoi(get("TGBOT_MAX_FILE_MB", "20"))
	if err != nil || maxMB < 1 || maxMB > 2000 {
		return Config{}, errors.New("TGBOT_MAX_FILE_MB must be a number from 1 to 2000")
	}
	if maxMB > cloudMaxMB && localURL == "" {
		return Config{}, errors.New("TGBOT_MAX_FILE_MB above 20 needs a local Bot API server (TGBOT_LOCAL_API_URL)")
	}
	// A missing directory is no reason to refuse: the texts arrive without it too.
	stateDir := get("TGBOT_STATE_DIR", "")
	if stateDir != "" && !filepath.IsAbs(stateDir) {
		return Config{}, errors.New("TGBOT_STATE_DIR must be an absolute path")
	}
	chats, err := parseChats(get("TGBOT_ALLOWED_CHATS", ""))
	if err != nil {
		return Config{}, err
	}
	sttURL := strings.TrimRight(get("TGBOT_STT_URL", "http://127.0.0.1:8080"), "/")
	if u, err := url.Parse(sttURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return Config{}, errors.New("TGBOT_STT_URL is not a valid http(s) URL")
	}
	workers, err := strconv.Atoi(get("TGBOT_WORKERS", "2"))
	if err != nil || workers < 1 || workers > 8 {
		return Config{}, errors.New("TGBOT_WORKERS must be a number from 1 to 8")
	}
	// Workers and waiting recordings together must stay well under maxWindow, or
	// messages that need no worker would wait too.
	perChat, err := strconv.Atoi(get("TGBOT_QUEUE_PER_CHAT", "10"))
	if err != nil || perChat < 1 || perChat > 50 {
		return Config{}, errors.New("TGBOT_QUEUE_PER_CHAT must be a number from 1 to 50")
	}
	total, err := strconv.Atoi(get("TGBOT_QUEUE_TOTAL", "30"))
	if err != nil || total < 1 || total > 50 {
		return Config{}, errors.New("TGBOT_QUEUE_TOTAL must be a number from 1 to 50")
	}
	drain, err := time.ParseDuration(get("TGBOT_DRAIN_TIMEOUT", "60s"))
	if err != nil || drain < 0 {
		return Config{}, errors.New("TGBOT_DRAIN_TIMEOUT must be a duration such as 60s, or 0")
	}
	jobTimeout, err := time.ParseDuration(get("TGBOT_JOB_TIMEOUT", "90m"))
	if err != nil || jobTimeout <= 0 {
		return Config{}, errors.New("TGBOT_JOB_TIMEOUT must be a positive duration such as 90m")
	}
	maxSeconds, err := strconv.Atoi(get("TGBOT_MAX_AUDIO_SECONDS", "0"))
	if err != nil || maxSeconds < 0 {
		return Config{}, errors.New("TGBOT_MAX_AUDIO_SECONDS must be 0 (no limit) or a positive number")
	}

	return Config{
		Token:        token,
		AllowedChats: chats,
		LocalAPIURL:  localURL,
		LocalAPIDir:  localDir,
		MaxFile:      int64(maxMB) << 20,
		STTURL:       sttURL,
		STTToken:     sttToken,
		Language:     get("TGBOT_LANGUAGE", "ru"),
		StateDir:     stateDir,
		Workers:      workers,
		QueuePerChat: perChat,
		QueueTotal:   total,
		DrainTimeout: drain,
		JobTimeout:   jobTimeout,
		MaxAudio:     time.Duration(maxSeconds) * time.Second,
	}, nil
}

func loadToken(get func(key, def string) string) (Secret, error) {
	value, err := readSecret(get, "TGBOT_TOKEN")
	if err != nil {
		return Secret{}, err
	}
	if value == "" {
		return Secret{}, errors.New("set TGBOT_TOKEN or TGBOT_TOKEN_FILE")
	}
	if !tokenFormat.MatchString(value) {
		return Secret{}, errors.New("the bot token does not look like a Telegram token")
	}
	return NewSecret(value), nil
}

// loadLocalAPI returns empty strings when the bot uses api.telegram.org. The URL is only
// half of the protection of the token: see newLocalHTTPClient.
func loadLocalAPI(get func(key, def string) string) (base, dir string, err error) {
	base, dir = strings.TrimRight(get("TGBOT_LOCAL_API_URL", ""), "/"), get("TGBOT_LOCAL_API_FILES_DIR", "")
	if base == "" && dir == "" {
		return "", "", nil
	}
	if base == "" || dir == "" {
		return "", "", errors.New("set both TGBOT_LOCAL_API_URL and TGBOT_LOCAL_API_FILES_DIR, or neither")
	}
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.Host == "" || base != "http://"+u.Host {
		return "", "", errors.New("TGBOT_LOCAL_API_URL must look like http://host:8081")
	}
	if !filepath.IsAbs(dir) {
		return "", "", errors.New("TGBOT_LOCAL_API_FILES_DIR must be an absolute path")
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return "", "", errors.New("TGBOT_LOCAL_API_FILES_DIR is not a directory the bot can open")
	}
	return base, filepath.Clean(dir), nil
}

// loadSTTToken returns an empty Secret when no token is set: go-stt may run without
// authentication.
func loadSTTToken(get func(key, def string) string) (Secret, error) {
	value, err := readSecret(get, "TGBOT_STT_TOKEN")
	if err != nil || value == "" {
		return Secret{}, err
	}
	if !bearerFormat.MatchString(value) {
		return Secret{}, errors.New("the go-stt token has characters a bearer token cannot have " +
			"(give the token alone, without the consumer name)")
	}
	return NewSecret(value), nil
}

// readSecret takes a value from the variable key or from the file named by key_FILE.
// It returns "" when neither is set. An empty file is an error, not a missing value.
func readSecret(get func(key, def string) string, key string) (string, error) {
	value, file := get(key, ""), get(key+"_FILE", "")
	if value != "" && file != "" {
		return "", fmt.Errorf("set only one of %s and %s_FILE", key, key)
	}
	if file == "" {
		return value, nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		// The path is left out: a token pasted into the wrong variable would be in it.
		reason := "read error"
		switch {
		case errors.Is(err, fs.ErrNotExist):
			reason = "no such file"
		case errors.Is(err, fs.ErrPermission):
			reason = "permission denied"
		}
		return "", fmt.Errorf("cannot read the file named by %s_FILE: %s", key, reason)
	}
	value = strings.TrimSpace(string(data))
	if value == "" {
		return "", fmt.Errorf("the file named by %s_FILE is empty", key)
	}
	return value, nil
}

func parseChats(list string) ([]int64, error) {
	var chats []int64
	for i, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		id, err := strconv.ParseInt(item, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("TGBOT_ALLOWED_CHATS: entry %d is not a private chat id (a positive number)", i+1)
		}
		chats = append(chats, id)
	}
	return chats, nil
}

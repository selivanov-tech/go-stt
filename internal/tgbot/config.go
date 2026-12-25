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
	STTURL       string        // go-stt base URL, no trailing slash
	Language     string        // language sent with every job
	Workers      int           // messages handled at once
	JobTimeout   time.Duration // cap for one recording, resend included
	MaxAudio     time.Duration // longest recording accepted; 0 means no limit
}

var tokenFormat = regexp.MustCompile(`^[0-9]+:[A-Za-z0-9_-]+$`)

// LoadConfig reads the TGBOT_* variables. Errors name the variable, never its value.
func LoadConfig(getenv func(string) string) (Config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}

	token, err := loadToken(get("TGBOT_TOKEN", ""), get("TGBOT_TOKEN_FILE", ""))
	if err != nil {
		return Config{}, err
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
	jobTimeout, err := time.ParseDuration(get("TGBOT_JOB_TIMEOUT", "30m"))
	if err != nil || jobTimeout <= 0 {
		return Config{}, errors.New("TGBOT_JOB_TIMEOUT must be a positive duration such as 30m")
	}
	maxSeconds, err := strconv.Atoi(get("TGBOT_MAX_AUDIO_SECONDS", "0"))
	if err != nil || maxSeconds < 0 {
		return Config{}, errors.New("TGBOT_MAX_AUDIO_SECONDS must be 0 (no limit) or a positive number")
	}

	return Config{
		Token:        token,
		AllowedChats: chats,
		STTURL:       sttURL,
		Language:     get("TGBOT_LANGUAGE", "ru"),
		Workers:      workers,
		JobTimeout:   jobTimeout,
		MaxAudio:     time.Duration(maxSeconds) * time.Second,
	}, nil
}

func loadToken(value, file string) (Secret, error) {
	if (value == "") == (file == "") {
		return Secret{}, errors.New("set exactly one of TGBOT_TOKEN and TGBOT_TOKEN_FILE")
	}
	if file != "" {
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
			return Secret{}, fmt.Errorf("cannot read the file named by TGBOT_TOKEN_FILE: %s", reason)
		}
		value = strings.TrimSpace(string(data))
	}
	if !tokenFormat.MatchString(value) {
		return Secret{}, errors.New("the bot token does not look like a Telegram token")
	}
	return NewSecret(value), nil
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

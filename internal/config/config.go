package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/selivanov-tech/go-stt/internal/auth"
)

type Profile string

const (
	ProfileLocal      Profile = "local"
	ProfileProduction Profile = "production"
)

// DefaultEngineTimeout leaves room for long recordings on local models.
const DefaultEngineTimeout = 30 * time.Minute

// DefaultCorrectTimeout covers one LLM call; a long transcript takes the model a while.
const DefaultCorrectTimeout = 60 * time.Second

const (
	DefaultJobTTL       = time.Hour
	DefaultDrainTimeout = 30 * time.Second
)

// StoreDir is the STT_STORE value that keeps jobs and audio in DataDir.
const StoreDir = "dir"

type Config struct {
	Addr            string  // HTTP listen address
	Profile         Profile // local | production
	DefaultEngine   string  // engine spec used when a request omits one
	Store           string  // job store: memory | dir (sqlite and postgres are stubs)
	DataDir         string  // where the dir store keeps jobs and audio
	WorkerURL       string  // Python model-worker base URL (local profile)
	WorkerCmd       string  // optional command to autostart the worker
	WorkerDir       string  // working dir for the worker command
	WorkerAutostart bool
	QueueWorkers    int           // transcriptions running at once, sync and queued together
	QueueBuffer     int           // requests admitted beside the running ones; more are refused
	EngineTimeout   time.Duration // cap for one transcription, sync or queued
	JobTTL          time.Duration // how long the dir store keeps a finished job
	DrainTimeout    time.Duration // cap for a clean stop

	CorrectAPIKey    string        // LLM key; empty means correction is unavailable. Never log it.
	CorrectModel     string        // chat model that corrects transcripts
	CorrectBaseURL   string        // OpenAI-compatible API base, without /chat/completions
	CorrectTimeout   time.Duration // cap for one LLM call
	CorrectProviders []string      // upstream providers allowed to serve the model; empty means any

	Tokens auth.Tokens // consumers of /v1/*; empty means no authentication

	loadErr error // a setting that could not be read; reported by Validate
}

func Load() Config {
	workers, workersErr := intSetting("STT_QUEUE_WORKERS", 2, 1)
	buffer, bufferErr := intSetting("STT_QUEUE_BUFFER", 256, 0)
	jobTTL, jobTTLErr := durationSetting("STT_JOB_TTL", DefaultJobTTL)
	drain, drainErr := durationSetting("STT_DRAIN_TIMEOUT", DefaultDrainTimeout)
	tokens, tokensErr := loadTokens()
	return Config{
		Addr:            getenv("STT_ADDR", "127.0.0.1:8080"),
		Profile:         Profile(getenv("STT_PROFILE", "local")),
		DefaultEngine:   getenv("STT_DEFAULT_ENGINE", "python:mock"),
		Store:           getenv("STT_STORE", "memory"),
		DataDir:         os.Getenv("STT_DATA_DIR"),
		WorkerURL:       getenv("STT_WORKER_URL", "http://127.0.0.1:8090"),
		WorkerCmd:       getenv("STT_WORKER_CMD", ""),
		WorkerDir:       getenv("STT_WORKER_DIR", "../py-stt"),
		WorkerAutostart: getenv("STT_WORKER_AUTOSTART", "false") == "true",
		QueueWorkers:    workers,
		QueueBuffer:     buffer,
		EngineTimeout:   durationDefault(getenv("STT_ENGINE_TIMEOUT", ""), DefaultEngineTimeout),
		JobTTL:          jobTTL,
		DrainTimeout:    drain,

		CorrectAPIKey:    strings.TrimSpace(os.Getenv("STT_CORRECT_API_KEY")),
		CorrectModel:     getenv("STT_CORRECT_MODEL", "deepseek/deepseek-v4.1-flash-1214"),
		CorrectBaseURL:   getenv("STT_CORRECT_BASE_URL", "https://openrouter.ai/api/v1"),
		CorrectTimeout:   durationDefault(getenv("STT_CORRECT_TIMEOUT", ""), DefaultCorrectTimeout),
		CorrectProviders: splitList(os.Getenv("STT_CORRECT_PROVIDERS")),

		Tokens:  tokens,
		loadErr: errors.Join(workersErr, bufferErr, jobTTLErr, drainErr, tokensErr),
	}
}

// MaxInFlight is how many requests exist at once: running, waiting and being corrected.
func (c Config) MaxInFlight() int { return c.QueueWorkers + c.QueueBuffer }

// Durable says whether jobs survive a restart.
func (c Config) Durable() bool { return c.Store == StoreDir }

// Validate reports config that would be unsafe to run. Call it before start. Its errors
// name the variable, not the value: a secret can land in the wrong one.
func (c Config) Validate() error {
	if c.loadErr != nil {
		return c.loadErr
	}
	if c.Tokens.Len() == 0 && !isLoopback(c.Addr) {
		return errors.New("STT_ADDR is not a loopback address, so the API needs tokens: " +
			"set STT_TOKENS or STT_TOKENS_FILE, or listen on 127.0.0.1")
	}
	if c.CorrectBaseURL != "" {
		u, err := url.Parse(c.CorrectBaseURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return errors.New("STT_CORRECT_BASE_URL must be an http(s) URL")
		}
	}
	switch c.Profile {
	case ProfileLocal, ProfileProduction:
	default:
		return errors.New("STT_PROFILE must be local or production")
	}
	if c.Store == StoreDir && c.DataDir == "" {
		return errors.New("STT_STORE=dir needs STT_DATA_DIR")
	}
	durable := c.Durable() || c.Store == "sqlite" || c.Store == "postgres"
	if c.requiresDurableStore() && !durable {
		return fmt.Errorf(
			"profile %q needs a durable job store: set STT_STORE=dir "+
				"(the in-memory store loses jobs on restart and grows without bound)",
			c.Profile,
		)
	}
	return nil
}

// isLoopback says whether only this machine can reach the listen address. It never
// asks DNS: any host name except localhost counts as open to others.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

// loadTokens reads the consumers. A setting that is present but unusable is an
// error, never "no authentication".
func loadTokens() (auth.Tokens, error) {
	list, path := os.Getenv("STT_TOKENS"), os.Getenv("STT_TOKENS_FILE")
	source := "STT_TOKENS"
	switch {
	case list != "" && path != "":
		return auth.Tokens{}, errors.New("set STT_TOKENS or STT_TOKENS_FILE, not both")
	case path != "":
		source = "STT_TOKENS_FILE"
		data, err := os.ReadFile(path)
		if err != nil {
			return auth.Tokens{}, errors.New("STT_TOKENS_FILE: " + readFailure(err))
		}
		list = string(data)
	case list == "":
		return auth.Tokens{}, nil
	}
	tokens, err := auth.Parse(list)
	if err != nil {
		return auth.Tokens{}, fmt.Errorf("%s: %w", source, err)
	}
	return tokens, nil
}

// readFailure is the system's reason without the path: the setting can hold a token
// that was put there by mistake.
func readFailure(err error) string {
	var reason syscall.Errno
	if errors.As(err, &reason) {
		return reason.Error()
	}
	return "the file cannot be read"
}

func (c Config) requiresDurableStore() bool {
	return c.Profile != ProfileLocal
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// intSetting refuses a value it cannot use: a typo in a limit must not silently
// turn into the larger default.
func intSetting(key string, def, minimum int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < minimum {
		return def, fmt.Errorf("%s must be a whole number, %d or more", key, minimum)
	}
	return n, nil
}

// durationSetting refuses a value it cannot use, as intSetting does.
func durationSetting(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return def, fmt.Errorf("%s must be a positive duration, like 90s or 1h", key)
	}
	return d, nil
}

func splitList(s string) []string {
	var out []string
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func durationDefault(s string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return d
	}
	return def
}

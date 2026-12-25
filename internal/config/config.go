package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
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

type Config struct {
	Addr            string  // HTTP listen address
	Profile         Profile // local | production
	DefaultEngine   string  // engine spec used when a request omits one
	Store           string  // job store: memory | sqlite | postgres
	WorkerURL       string  // Python model-worker base URL (local profile)
	WorkerCmd       string  // optional command to autostart the worker
	WorkerDir       string  // working dir for the worker command
	WorkerAutostart bool
	QueueWorkers    int           // transcriptions running at once, sync and queued together
	QueueBuffer     int           // requests admitted beside the running ones; more are refused
	EngineTimeout   time.Duration // cap for one transcription, sync or queued

	CorrectAPIKey    string        // LLM key; empty means correction is unavailable. Never log it.
	CorrectModel     string        // chat model that corrects transcripts
	CorrectBaseURL   string        // OpenAI-compatible API base, without /chat/completions
	CorrectTimeout   time.Duration // cap for one LLM call
	CorrectProviders []string      // upstream providers allowed to serve the model; empty means any

	loadErr error // a limit that could not be read; reported by Validate
}

func Load() Config {
	workers, workersErr := intSetting("STT_QUEUE_WORKERS", 2, 1)
	buffer, bufferErr := intSetting("STT_QUEUE_BUFFER", 256, 0)
	return Config{
		Addr:            getenv("STT_ADDR", "127.0.0.1:8080"),
		Profile:         Profile(getenv("STT_PROFILE", "local")),
		DefaultEngine:   getenv("STT_DEFAULT_ENGINE", "python:mock"),
		Store:           getenv("STT_STORE", "memory"),
		WorkerURL:       getenv("STT_WORKER_URL", "http://127.0.0.1:8090"),
		WorkerCmd:       getenv("STT_WORKER_CMD", ""),
		WorkerDir:       getenv("STT_WORKER_DIR", "../py-stt"),
		WorkerAutostart: getenv("STT_WORKER_AUTOSTART", "false") == "true",
		QueueWorkers:    workers,
		QueueBuffer:     buffer,
		EngineTimeout:   durationDefault(getenv("STT_ENGINE_TIMEOUT", ""), DefaultEngineTimeout),

		CorrectAPIKey:    strings.TrimSpace(os.Getenv("STT_CORRECT_API_KEY")),
		CorrectModel:     getenv("STT_CORRECT_MODEL", "deepseek/deepseek-v4.1-flash-1214"),
		CorrectBaseURL:   getenv("STT_CORRECT_BASE_URL", "https://openrouter.ai/api/v1"),
		CorrectTimeout:   durationDefault(getenv("STT_CORRECT_TIMEOUT", ""), DefaultCorrectTimeout),
		CorrectProviders: splitList(os.Getenv("STT_CORRECT_PROVIDERS")),

		loadErr: errors.Join(workersErr, bufferErr),
	}
}

// MaxInFlight is how many requests exist at once: running, waiting and being corrected.
func (c Config) MaxInFlight() int { return c.QueueWorkers + c.QueueBuffer }

// Validate reports config that would be unsafe to run. Call it before start.
func (c Config) Validate() error {
	if c.loadErr != nil {
		return c.loadErr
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
		return fmt.Errorf("unknown profile %q (use local|production)", c.Profile)
	}
	durable := c.Store == "sqlite" || c.Store == "postgres"
	if c.requiresDurableStore() && !durable {
		return fmt.Errorf(
			"profile %q needs a durable job store: set STT_STORE=sqlite|postgres "+
				"(the in-memory store loses jobs on restart and grows without bound)",
			c.Profile,
		)
	}
	return nil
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

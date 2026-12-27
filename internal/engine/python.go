package engine

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// PythonEngine calls the model-worker over HTTP; pyEngine picks the model
// (mock, faster_whisper, mlx_whisper, ...).
type PythonEngine struct {
	pyEngine string
	name     string
	baseURL  string
	model    string
	client   *http.Client
}

// workerTransport opens a connection for every call. The worker closes an idle one after
// a few seconds; a call sent at that moment would fail, and net/http does not repeat a
// POST. It is separate from http.DefaultTransport, where other requests to the worker
// leave their connections.
var workerTransport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableKeepAlives = true
	return t
}()

// WorkerError is an answer of the worker other than 200.
type WorkerError struct {
	Code int
	Body string
}

func (e *WorkerError) Error() string {
	return fmt.Sprintf("worker returned %d: %s", e.Code, e.Body)
}

func NewPythonEngine(pyEngine, baseURL, model string, timeout time.Duration) *PythonEngine {
	return &PythonEngine{
		pyEngine: pyEngine,
		name:     "python:" + pyEngine,
		baseURL:  baseURL,
		model:    model,
		client:   &http.Client{Transport: workerTransport, Timeout: timeout},
	}
}

func (e *PythonEngine) Name() string { return e.name }

type pyRequest struct {
	AudioURL    string `json:"audio_url,omitempty"`
	AudioPath   string `json:"audio_path,omitempty"`
	AudioBase64 string `json:"audio_base64,omitempty"`
	Language    string `json:"language,omitempty"`
	Model       string `json:"model,omitempty"`
	Engine      string `json:"engine"`
}

func (e *PythonEngine) Transcribe(ctx context.Context, audio AudioRef, opts Options) (Result, error) {
	model := opts.Model
	if model == "" {
		model = e.model
	}
	var out Result
	err := e.call(ctx, "/transcribe", pyRequest{
		AudioURL:    audio.URL,
		AudioPath:   audio.Path,
		AudioBase64: audio.Base64,
		Language:    opts.Language,
		Model:       model,
		Engine:      e.pyEngine,
	}, &out)
	if err != nil {
		return Result{}, err
	}
	if out.Engine == "" {
		out.Engine = e.name
	}
	return out, nil
}

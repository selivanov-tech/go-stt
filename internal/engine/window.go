package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
)

// This file is the whole contract with the worker about pieces of a long recording.

// ErrNoWindows means that the engine cannot recognize a piece of a recording.
var ErrNoWindows = errors.New("the engine does not recognize a recording in pieces")

// ErrOldWorker: a worker that does not know the window fields ignores them and
// recognizes the whole recording every time. Its answer must never pass for a window.
var ErrOldWorker = errors.New("the worker did not confirm the window: it is too old for long recordings")

// Word is one word with its time from the start of the whole recording, in seconds.
type Word struct {
	Start float64 `json:"start"`
	End   float64 `json:"end"`
	Text  string  `json:"text"`
}

// Window is a piece of a recording. Seek is what Length answered: whether the worker may
// jump to the piece instead of reading from the start.
type Window struct {
	OffsetS, DurationS float64
	Seek               bool
}

type WindowResult struct {
	Words            []Word
	Engine, Model    string
	DetectedLanguage string
	LatencyMS        int64
	AudioS           float64 // how much sound there really was
	End              bool    // the recording ends in this window
}

// Windowed is an engine that recognizes a recording in pieces.
type Windowed interface {
	Window(ctx context.Context, path string, opts Options, w Window) (WindowResult, error)
	// Length measures a recording. seek goes into every later Window.
	Length(ctx context.Context, path string) (durationS float64, seek bool, err error)
}

type pyWindowRequest struct {
	pyRequest
	OffsetS   float64 `json:"offset_s"`
	DurationS float64 `json:"duration_s"`
	Seek      bool    `json:"seek"`
}

type pyWindowResponse struct {
	Result
	OffsetS    *float64 `json:"offset_s"`
	DurationS  *float64 `json:"duration_s"`
	Words      []Word   `json:"words"`
	EndOfAudio *bool    `json:"end_of_audio"`
}

func (e *PythonEngine) Window(ctx context.Context, path string, opts Options, w Window) (WindowResult, error) {
	model := opts.Model
	if model == "" {
		model = e.model
	}
	var out pyWindowResponse
	err := e.call(ctx, "/transcribe", pyWindowRequest{
		pyRequest: pyRequest{AudioPath: path, Language: opts.Language, Model: model, Engine: e.pyEngine},
		OffsetS:   w.OffsetS, DurationS: w.DurationS, Seek: w.Seek,
	}, &out)
	var we *WorkerError
	if errors.As(err, &we) && we.Code == http.StatusNotImplemented {
		return WindowResult{}, ErrNoWindows
	}
	if err != nil {
		return WindowResult{}, err
	}
	if !same(out.OffsetS, w.OffsetS) || !same(out.DurationS, w.DurationS) || out.EndOfAudio == nil {
		return WindowResult{}, ErrOldWorker
	}
	res := WindowResult{
		Words: out.Words, Engine: out.Engine, Model: out.Model, DetectedLanguage: out.DetectedLanguage,
		LatencyMS: out.LatencyMS, AudioS: out.AudioDurationS, End: *out.EndOfAudio,
	}
	if res.Engine == "" {
		res.Engine = e.name
	}
	return res, nil
}

func same(got *float64, want float64) bool { return got != nil && math.Abs(*got-want) < 0.01 }

func (e *PythonEngine) Length(ctx context.Context, path string) (float64, bool, error) {
	var out struct {
		DurationS *float64 `json:"duration_s"`
		Seek      bool     `json:"seek"`
	}
	if err := e.call(ctx, "/length", map[string]string{"audio_path": path}, &out); err != nil {
		return 0, false, err
	}
	if out.DurationS == nil || !(*out.DurationS >= 0) || math.IsInf(*out.DurationS, 0) {
		return 0, false, errors.New("the worker gave no length")
	}
	return *out.DurationS, out.Seek, nil
}

// call sends one request to the worker and decodes its answer.
func (e *PythonEngine) call(ctx context.Context, route string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+route, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := e.client.Do(req)
	if err != nil {
		return &CallError{Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return &WorkerError{Code: resp.StatusCode, Body: string(data)}
	}
	if err != nil {
		return &CallError{Err: err}
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode worker response: %w", err)
	}
	return nil
}

// Package job is one transcription job as plain data: enough to run it again in
// another process.
package job

import (
	"time"

	"github.com/selivanov-tech/go-stt/internal/correct"
	"github.com/selivanov-tech/go-stt/internal/engine"
)

type Status string

const (
	StatusQueued  Status = "queued"
	StatusRunning Status = "running"
	StatusDone    Status = "done"
	StatusFailed  Status = "failed"
)

// Job is the stored record, not the answer of the API: it also holds who sent the job
// and where its audio is.
type Job struct {
	ID         string    `json:"id"`
	Status     Status    `json:"status"`
	Params     Params    `json:"params"`
	Consumer   string    `json:"consumer,omitempty"`
	Audio      Audio     `json:"audio"`
	Attempts   int       `json:"attempts"`          // starts of the transcription, or of the current window
	Suspect    bool      `json:"suspect,omitempty"` // the worker or the service died under it: it runs alone
	Whole      bool      `json:"whole,omitempty"`   // the engine knows no windows
	Windows    *Windows  `json:"windows,omitempty"` // the work on a recording sent as a stream
	CreatedAt  time.Time `json:"created_at,omitzero"`
	StartedAt  time.Time `json:"started_at,omitzero"`
	FinishedAt time.Time `json:"finished_at,omitzero"`
	Result     *Result   `json:"result,omitempty"`
	Error      string    `json:"error,omitempty"`
	ErrorCode  string    `json:"error_code,omitempty"`
	LimitS     int       `json:"limit_s,omitempty"` // the length that was exceeded

	// AwaySince is when the worker stopped taking connections. Not stored: a new process
	// gives the worker the whole time again.
	AwaySince time.Time `json:"-"`
}

// Windows is how far the work on a long recording is: everything that a restart must not
// do again.
type Windows struct {
	LengthS  float64 `json:"length_s"` // of one window; the setting may change under way
	OverlapS float64 `json:"overlap_s"`
	TotalS   float64 `json:"total_s,omitempty"` // of the recording; 0 until measured
	Seek     bool    `json:"seek,omitempty"`

	DoneS    float64       `json:"done_s"` // recognized up to here
	Count    int           `json:"count"`  // finished windows
	Complete bool          `json:"complete,omitempty"`
	Words    []engine.Word `json:"words,omitempty"` // already joined
	Seams    []int         `json:"seams,omitempty"` // indexes of words where another window begins

	Engine           string `json:"engine,omitempty"`
	Model            string `json:"model,omitempty"`
	DetectedLanguage string `json:"detected_language,omitempty"`
	LatencyMS        int64  `json:"latency_ms,omitempty"`

	Parts []correct.Part `json:"parts,omitempty"` // of the correction
}

// Unfinished says whether the job still has work to do.
func (j Job) Unfinished() bool { return j.Status == StatusQueued || j.Status == StatusRunning }

type Params struct {
	Engine   string `json:"engine"` // the resolved engine spec, never empty
	Model    string `json:"model,omitempty"`
	Language string `json:"language,omitempty"`
	Correct  bool   `json:"correct,omitempty"`
}

// Audio says where the recording is. Key addresses the audio store; URL and Path are
// the client's, passed on as sent.
type Audio struct {
	Key  string `json:"key,omitempty"`
	Raw  bool   `json:"raw,omitempty"`  // stored as sent in a stream; otherwise as base64 text
	Size int64  `json:"size,omitempty"` // of what is stored
	URL  string `json:"url,omitempty"`
	Path string `json:"path,omitempty"`
}

// Result is what a transcription gives. Result.Text stays the raw text.
type Result struct {
	engine.Result
	CorrectedText string        `json:"corrected_text,omitempty"`
	Correction    *correct.Info `json:"correction,omitempty"`
}

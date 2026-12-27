// Package correct fixes punctuation, grammar and obvious recognition slips in a
// transcript with an LLM behind an OpenAI-compatible chat endpoint (OpenRouter).
//
// Nothing here logs, and no error text leaves the package: an upstream error can
// repeat the transcript, so a failure is reported as a short category only.
package correct

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type Status string

const (
	StatusDone        Status = "done"
	StatusPartial     Status = "partial"     // some parts of a long text stayed raw
	StatusFailed      Status = "failed"      // the call failed or the answer was rejected
	StatusUnavailable Status = "unavailable" // no key configured
	StatusSkipped     Status = "skipped"     // nothing to correct
)

const maxAnswerBytes = 8 << 20

type Config struct {
	APIKey    string
	Model     string
	BaseURL   string
	Timeout   time.Duration
	Providers []string // upstream providers allowed to serve the model; empty means any
	Parallel  int      // parts of long texts corrected at once
}

// Info is the "correction" object of the API.
type Info struct {
	Status    Status   `json:"status"`
	Model     string   `json:"model,omitempty"`
	LatencyMS int64    `json:"latency_ms,omitempty"`
	CostUSD   *float64 `json:"cost_usd,omitempty"`

	PartsTotal  int `json:"parts_total,omitempty"` // only for a text corrected in parts
	PartsFailed int `json:"parts_failed,omitempty"`
}

// Outcome is the result of one correction. Text is set when Status is done or partial;
// Failure is a category that is safe to log.
type Outcome struct {
	Text    string
	Info    Info
	Failure string
}

type Corrector struct {
	cfg    Config
	client *http.Client
	calls  chan struct{} // one place for every running call about a part
}

func New(cfg Config) *Corrector {
	return &Corrector{
		cfg:   cfg,
		calls: make(chan struct{}, max(cfg.Parallel, 1)),
		client: &http.Client{
			// A redirect would carry the transcript to another address.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Skip says that there is nothing to do for this text, and why.
func (c *Corrector) Skip(text string) (Outcome, bool) {
	if strings.TrimSpace(text) == "" {
		return Outcome{Info: Info{Status: StatusSkipped}}, true
	}
	if c.cfg.APIKey == "" {
		return Outcome{Info: Info{Status: StatusUnavailable}}, true
	}
	return Outcome{}, false
}

// Correct never fails the caller: without a correction the raw text stands.
func (c *Corrector) Correct(ctx context.Context, text string) Outcome {
	if out, skip := c.Skip(text); skip {
		return out
	}
	started := time.Now()
	parts := Split(strings.TrimSpace(text), nil)
	if len(parts) == 1 {
		p := &parts[0]
		p.Fixed, p.CostUSD, p.Failure = c.fix(ctx, p.Raw)
	} else {
		c.Fix(ctx, nil, parts, func() {})
	}
	return c.Outcome(parts, time.Since(started))
}

// fix is one call to the model with a check of its answer.
func (c *Corrector) fix(ctx context.Context, text string) (fixed string, cost *float64, failure string) {
	answer, cost, failure := c.ask(ctx, text)
	if failure == "" && !plausible(text, answer) {
		failure = "rejected_length"
	}
	if failure != "" {
		return "", cost, failure
	}
	return answer, cost, ""
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type reasoning struct {
	Effort string `json:"effort"`
}

// provider is OpenRouter's routing object: who may see the transcript.
type provider struct {
	DataCollection string   `json:"data_collection"`
	ZDR            bool     `json:"zdr"`
	Only           []string `json:"only,omitempty"`
}

type chatRequest struct {
	Model       string    `json:"model"`
	Messages    []message `json:"messages"`
	Temperature float64   `json:"temperature"`
	MaxTokens   int       `json:"max_tokens"`
	Reasoning   reasoning `json:"reasoning"`
	Provider    provider  `json:"provider"`
}

type chatResponse struct {
	Choices []struct {
		Message      message `json:"message"`
		FinishReason string  `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		Cost *float64 `json:"cost"`
	} `json:"usage"`
}

// ask returns the answer and its cost, or a failure category. The cost can be
// known for a failed answer too: a cut-off one is still billed.
func (c *Corrector) ask(ctx context.Context, text string) (answer string, cost *float64, failure string) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	body, err := json.Marshal(chatRequest{
		Model: c.cfg.Model,
		Messages: []message{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: wrap(text)},
		},
		// A token holds at least a character of ordinary text, so this is roomy.
		MaxTokens: utf8.RuneCountInString(text) + 256,
		Reasoning: reasoning{Effort: "none"},
		Provider:  provider{DataCollection: "deny", ZDR: true, Only: c.cfg.Providers},
	})
	if err != nil {
		return "", nil, "bad_request"
	}
	url := strings.TrimRight(c.cfg.BaseURL, "/") + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", nil, "bad_request"
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return "", nil, callFailure(ctx)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", nil, "http_" + strconv.Itoa(resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	if err != nil {
		return "", nil, callFailure(ctx)
	}
	var out chatResponse
	if json.Unmarshal(data, &out) != nil || len(out.Choices) == 0 {
		return "", nil, "bad_response"
	}
	if out.Choices[0].FinishReason != "stop" {
		return "", out.Usage.Cost, "unfinished"
	}
	return unwrap(out.Choices[0].Message.Content), out.Usage.Cost, ""
}

func callFailure(ctx context.Context) string {
	switch ctx.Err() {
	case nil:
		return "unreachable"
	case context.DeadlineExceeded:
		return "timeout"
	default:
		return "canceled"
	}
}

// plausible rejects an answer that cannot be the same text with small fixes: a
// refusal, a summary, or an essay written on the speaker's request.
func plausible(raw, answer string) bool {
	in, out := float64(utf8.RuneCountInString(raw)), float64(utf8.RuneCountInString(answer))
	return out > 0 && out >= 0.6*in-10 && out <= 1.4*in+20
}

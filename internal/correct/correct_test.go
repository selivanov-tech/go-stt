package correct

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	raw   = "so we meet on tuesday at the office and bring the documents with you"
	fixed = "So we meet on Tuesday at the office, and bring the documents with you."
)

func answer(content, finish string) string {
	b, _ := json.Marshal(map[string]any{
		"choices": []any{map[string]any{
			"message":       map[string]any{"role": "assistant", "content": content},
			"finish_reason": finish,
		}},
		"usage": map[string]any{"cost": 0.00002},
	})
	return string(b)
}

func corrector(t *testing.T, h http.HandlerFunc) *Corrector {
	t.Helper()
	llm := httptest.NewServer(h)
	t.Cleanup(llm.Close)
	return New(Config{APIKey: "test-key", Model: "test/model", BaseURL: llm.URL + "/v1/", Timeout: 5 * time.Second})
}

func reply(code int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}
}

func TestDone(t *testing.T) {
	for name, content := range map[string]string{
		"plain":       fixed,
		"tags echoed": "<transcript>\n" + fixed + "\n</transcript>\n",
	} {
		t.Run(name, func(t *testing.T) {
			out := corrector(t, reply(http.StatusOK, answer(content, "stop"))).Correct(context.Background(), raw)
			if out.Text != fixed || out.Failure != "" {
				t.Fatalf("outcome = %+v", out)
			}
			info := out.Info
			if info.Status != StatusDone || info.Model != "test/model" || info.LatencyMS < 1 || info.CostUSD == nil || *info.CostUSD != 0.00002 {
				t.Fatalf("info = %+v", info)
			}
		})
	}
}

func TestFailed(t *testing.T) {
	cases := []struct {
		name    string
		code    int
		body    string
		failure string
	}{
		{"http error", http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`, "http_429"},
		{"redirect is not followed", http.StatusTemporaryRedirect, "", "http_307"},
		{"not json", http.StatusOK, "<html>", "bad_response"},
		{"error inside 200", http.StatusOK, `{"error":{"code":502,"message":"upstream"}}`, "bad_response"},
		{"cut off", http.StatusOK, answer(fixed, "length"), "unfinished"},
		{"stopped by an error", http.StatusOK, answer(fixed, "error"), "unfinished"},
		{"empty answer", http.StatusOK, answer(" ", "stop"), "rejected_length"},
		{"much shorter", http.StatusOK, answer("Meeting on Tuesday.", "stop"), "rejected_length"},
		{"much longer", http.StatusOK, answer(strings.Repeat(fixed+" ", 3), "stop"), "rejected_length"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := corrector(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/elsewhere")
				reply(tc.code, tc.body)(w, r)
			}).Correct(context.Background(), raw)
			if out.Info.Status != StatusFailed || out.Failure != tc.failure || out.Text != "" {
				t.Fatalf("outcome = %+v, want failed/%s without text", out, tc.failure)
			}
		})
	}
}

func TestTimeoutAndUnreachable(t *testing.T) {
	release := make(chan struct{})
	c := corrector(t, func(http.ResponseWriter, *http.Request) { <-release })
	defer close(release)
	c.cfg.Timeout = 50 * time.Millisecond
	if out := c.Correct(context.Background(), raw); out.Info.Status != StatusFailed || out.Failure != "timeout" {
		t.Fatalf("slow LLM: %+v", out)
	}

	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	c.cfg.BaseURL, c.cfg.Timeout = gone.URL, 5*time.Second
	if out := c.Correct(context.Background(), raw); out.Info.Status != StatusFailed || out.Failure != "unreachable" {
		t.Fatalf("LLM down: %+v", out)
	}
}

func TestNoCallWithoutKeyOrText(t *testing.T) {
	c := corrector(t, func(http.ResponseWriter, *http.Request) { t.Error("the LLM was called") })
	if out := c.Correct(context.Background(), " \n"); out != (Outcome{Info: Info{Status: StatusSkipped}}) {
		t.Fatalf("empty text: %+v", out)
	}
	c.cfg.APIKey = ""
	if out := c.Correct(context.Background(), raw); out != (Outcome{Info: Info{Status: StatusUnavailable}}) {
		t.Fatalf("no key: %+v", out)
	}
}

func TestRequest(t *testing.T) {
	for _, providers := range [][]string{nil, {"one", "two"}} {
		var got map[string]any
		c := corrector(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer test-key" {
				t.Errorf("path %q or key is wrong", r.URL.Path)
			}
			_ = json.NewDecoder(r.Body).Decode(&got)
			reply(http.StatusOK, answer(fixed, "stop"))(w, r)
		})
		c.cfg.Providers = providers
		c.Correct(context.Background(), raw)

		p, _ := got["provider"].(map[string]any)
		if p["data_collection"] != "deny" || p["zdr"] != true {
			t.Fatalf("provider = %v, want data collection denied and zero retention", p)
		}
		only, set := p["only"].([]any)
		if set != (providers != nil) || len(only) != len(providers) {
			t.Fatalf("only = %v, want %v", only, providers)
		}
		if got["model"] != "test/model" || got["temperature"] != 0.0 {
			t.Fatalf("model %v, temperature %v", got["model"], got["temperature"])
		}
		if r, _ := got["reasoning"].(map[string]any); r["effort"] != "none" {
			t.Fatalf("reasoning = %v", got["reasoning"])
		}
		messages, _ := got["messages"].([]any)
		if len(messages) != 2 {
			t.Fatalf("messages = %v", messages)
		}
		system, user := messages[0].(map[string]any), messages[1].(map[string]any)
		if system["role"] != "system" || system["content"] != systemPrompt ||
			user["role"] != "user" || user["content"] != "<transcript>\n"+raw+"\n</transcript>" {
			t.Fatalf("the transcript must be only in the user message: %v", messages)
		}
	}
}

func TestPlausible(t *testing.T) {
	cases := []struct {
		raw, answer string
		want        bool
	}{
		{"да", "Да.", true},
		{"привет как дела", "Привет, как дела?", true},
		{"да", "", false},
		{strings.Repeat("слово ", 100), strings.Repeat("Слово, ", 100), true},
		{strings.Repeat("слово ", 100), strings.Repeat("слово ", 50), false},
		{strings.Repeat("слово ", 100), strings.Repeat("слово ", 150), false},
	}
	for _, tc := range cases {
		if got := plausible(tc.raw, tc.answer); got != tc.want {
			t.Errorf("plausible(%d runes, %d runes) = %v, want %v", len([]rune(tc.raw)), len([]rune(tc.answer)), got, tc.want)
		}
	}
}

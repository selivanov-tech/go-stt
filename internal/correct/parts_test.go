package correct

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// longText has sentences of 3 to 40 words and a seam about every 1600 characters, as
// windows of two minutes give.
func longText(rng *rand.Rand, runes int) (text string, seams []int) {
	var b strings.Builder
	n, left, nextSeam := 0, 0, 1600
	for n < runes {
		if n > 0 {
			b.WriteByte(' ')
			n++
		}
		if n >= nextSeam {
			seams = append(seams, b.Len())
			nextSeam += 1500 + rng.IntN(300)
		}
		if left == 0 {
			left = 3 + rng.IntN(38)
		}
		word := fmt.Sprintf("слово%d", rng.IntN(1000))
		if left--; left == 0 {
			word += "."
		}
		b.WriteString(word)
		n += utf8.RuneCountInString(word)
	}
	return b.String(), seams
}

func TestSplit(t *testing.T) {
	for seed := range uint64(200) {
		text, seams := longText(rand.New(rand.NewPCG(seed, 1)), 5000+int(seed)*600)
		parts := Split(text, seams)
		at := 0
		for i, p := range parts {
			n := utf8.RuneCountInString(p.Raw)
			if n > partMax || i < len(parts)-1 && n < partMin {
				t.Errorf("seed %d: part %d has %d characters", seed, i, n)
			}
			if text[at:at+len(p.Raw)] != p.Raw {
				t.Fatalf("seed %d: part %d is not the next piece of the text", seed, i)
			}
			at += len(p.Raw)
			if i == len(parts)-1 {
				break
			}
			at++ // the space
			if !strings.HasSuffix(p.Raw, ".") {
				t.Errorf("seed %d: part %d ends inside a sentence", seed, i)
			}
			if near := nearestSeam(text, at, seams); near < seamRoom {
				t.Errorf("seed %d: part %d ends %d characters from a seam", seed, i, near)
			}
		}
		if at != len(text) {
			t.Fatalf("seed %d: the parts end at %d of %d", seed, at, len(text))
		}
	}
}

func TestSplitWithoutSentences(t *testing.T) {
	short := strings.Repeat("ж", partMax)
	if parts := Split(short, nil); len(parts) != 1 || parts[0].Raw != short {
		t.Errorf("a text of %d characters gives %d parts, want 1", partMax, len(parts))
	}
	for name, text := range map[string]string{
		"no punctuation": strings.TrimSpace(strings.Repeat("слово ", 3000)),
		"no spaces":      strings.Repeat("ж", 20000),
	} {
		var joined string
		for _, p := range Split(text, nil) {
			if !utf8.ValidString(p.Raw) || utf8.RuneCountInString(p.Raw) > partMax {
				t.Errorf("%s: a part of %d characters", name, utf8.RuneCountInString(p.Raw))
			}
			joined += p.Raw
		}
		if joined != strings.ReplaceAll(text, " ", "") && strings.ReplaceAll(joined, " ", "") != strings.ReplaceAll(text, " ", "") {
			t.Errorf("%s: the parts are not the text", name)
		}
	}
	// A seam at the only sentence end: the cut goes elsewhere.
	head, tail := strings.TrimSpace(strings.Repeat("слово ", 500))+".", strings.TrimSpace(strings.Repeat("ещё ", 1000))
	seam := len(head) + 1
	if parts := Split(head+" "+tail, []int{seam}); len(parts) < 2 || parts[0].Raw == head {
		t.Error("the cut is at a seam")
	}
}

// partModel answers like the real one; verdict decides about each call.
func partModel(t *testing.T, verdict func(call int64, text string) int) (*Corrector, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	old := partRetryPause
	partRetryPause = time.Millisecond
	var calls, atOnce, peak atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atOnce.Add(1)
		defer atOnce.Add(-1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		var req chatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		text := unwrap(req.Messages[1].Content)
		if code := verdict(calls.Add(1), text); code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": strings.ToUpper(text)}, "finish_reason": "stop"}},
			"usage":   map[string]any{"cost": 0.001},
		})
	}))
	t.Cleanup(func() { ts.Close(); partRetryPause = old })
	return New(Config{APIKey: "k", Model: "m", BaseURL: ts.URL, Timeout: time.Minute, Parallel: 3}), &calls, &peak
}

func TestLongTextIsCorrectedInParts(t *testing.T) {
	text, _ := longText(rand.New(rand.NewPCG(1, 1)), 30000)
	total := len(Split(text, nil))
	c, calls, peak := partModel(t, func(int64, string) int { time.Sleep(5 * time.Millisecond); return 200 })
	out := c.Correct(t.Context(), text)
	if out.Info.Status != StatusDone || out.Text != strings.ToUpper(text) || out.Info.PartsTotal != total || out.Info.PartsFailed != 0 {
		t.Fatalf("info = %+v, the text is right: %v", out.Info, out.Text == strings.ToUpper(text))
	}
	if calls.Load() != int64(total) || peak.Load() > 3 || *out.Info.CostUSD < 0.00099*float64(total) || *out.Info.CostUSD > 0.00101*float64(total) {
		t.Errorf("%d calls for %d parts, %d at once, cost %v", calls.Load(), total, peak.Load(), *out.Info.CostUSD)
	}
}

func TestPartThatFailsStaysRaw(t *testing.T) {
	text, _ := longText(rand.New(rand.NewPCG(2, 1)), 30000)
	parts := Split(text, nil)
	bad := parts[2].Raw
	c, calls, _ := partModel(t, func(_ int64, text string) int {
		if text == bad {
			return 502
		}
		return 200
	})
	out := c.Correct(t.Context(), text)
	var want []string
	for _, p := range parts {
		if p.Raw != bad {
			p.Raw = strings.ToUpper(p.Raw)
		}
		want = append(want, p.Raw)
	}
	if out.Info.Status != StatusPartial || out.Info.PartsTotal != len(parts) || out.Info.PartsFailed != 1 || out.Failure != "http_502" || out.Text != strings.Join(want, " ") {
		t.Fatalf("info = %+v, failure %q", out.Info, out.Failure)
	}
	if calls.Load() != int64(len(parts))+1 {
		t.Errorf("%d calls for %d parts, want one repeated", calls.Load(), len(parts))
	}
}

func TestModelThatIsDownIsLeftAlone(t *testing.T) {
	text, _ := longText(rand.New(rand.NewPCG(3, 1)), 130000)
	c, calls, _ := partModel(t, func(int64, string) int { return 503 })
	out := c.Correct(t.Context(), text)
	if out.Info.Status != StatusFailed || out.Text != "" || out.Info.PartsFailed != out.Info.PartsTotal || out.Info.PartsTotal < 30 {
		t.Fatalf("info = %+v", out.Info)
	}
	if n := calls.Load(); n > 2*(failuresInARow+2) {
		t.Errorf("%d calls to a model that is down", n)
	}
}

// What is done stays done when the work is stopped and taken up again.
func TestFixGoesOnAfterAStop(t *testing.T) {
	text, _ := longText(rand.New(rand.NewPCG(4, 1)), 40000)
	parts := Split(text, nil)
	stop := make(chan struct{})
	var once sync.Once
	c, calls, _ := partModel(t, func(call int64, _ string) int {
		if call == 4 {
			once.Do(func() { close(stop) })
		}
		return 200
	})
	saved := 0
	if c.Fix(t.Context(), stop, parts, func() { saved++ }) {
		t.Fatal("Fix says that everything is done")
	}
	first := calls.Load()
	if first > 6 || int64(saved) != first {
		t.Fatalf("%d calls after the stop at the fourth, %d saved", first, saved)
	}
	data, _ := json.Marshal(parts) // over a restart
	var again []Part
	_ = json.Unmarshal(data, &again)
	if !c.Fix(t.Context(), nil, again, func() {}) || calls.Load() != int64(len(parts)) {
		t.Fatalf("%d calls for %d parts in all", calls.Load(), len(parts))
	}
	if out := c.Outcome(again, time.Second); out.Text != strings.ToUpper(text) {
		t.Error("the text is not the corrected one")
	}
}

// A cut-off call is nobody's failure: the part stays open.
func TestFixCutOffLeavesPartsOpen(t *testing.T) {
	text, _ := longText(rand.New(rand.NewPCG(5, 1)), 20000)
	parts := Split(text, nil)
	ctx, cancel := context.WithCancel(t.Context())
	c, _, _ := partModel(t, func(call int64, _ string) int {
		if call == 2 {
			cancel()
			time.Sleep(20 * time.Millisecond)
		}
		return 200
	})
	if c.Fix(ctx, nil, parts, func() {}) {
		t.Fatal("Fix says that everything is done")
	}
	if slices.ContainsFunc(parts, func(p Part) bool { return p.Failure != "" }) {
		t.Errorf("a part failed because of the cut")
	}
}

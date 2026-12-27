package correct

import (
	"cmp"
	"context"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// A long text is corrected in parts: each fits the time limit of one call, and a part
// that fails costs only itself.
const (
	partTarget = 3000 // characters
	partMin    = 1500
	partMax    = 4500 // a text up to this long is one call, as ever
	seamRoom   = 150  // characters between a seam of the recognition and the end of a part

	partAttempts = 2
	// After so many failed parts in a row the rest is not tried: a model that is down
	// must not hold the text back for its time limit again and again.
	failuresInARow = 3
)

// partRetryPause is a variable, so tests can shorten it.
var partRetryPause = time.Second

// Part is a piece of a long text and what became of it. It is plain data, so a job can
// keep it over a restart.
type Part struct {
	Raw     string   `json:"raw"`
	Fixed   string   `json:"fixed,omitempty"`
	Failure string   `json:"failure,omitempty"` // a category that is safe to log
	CostUSD *float64 `json:"cost_usd,omitempty"`
}

func (p Part) open() bool { return p.Fixed == "" && p.Failure == "" }

// Split cuts a text at the ends of sentences. seams are the byte offsets of the words
// where the recognition of another window begins; the model smooths a seam only when it
// sees both sides, so a cut stays away from them.
func Split(text string, seams []int) []Part {
	var parts []Part
	start := 0
	for utf8.RuneCountInString(text[start:]) > partMax {
		end := cutAfter(text, start, seams)
		parts = append(parts, Part{Raw: strings.TrimSpace(text[start:end])})
		start = end
	}
	if rest := strings.TrimSpace(text[start:]); rest != "" || parts == nil {
		parts = append(parts, Part{Raw: rest})
	}
	return parts
}

// cutAfter finds the best end of the part that begins at start.
func cutAfter(text string, start int, seams []int) int {
	best, bestRank, bestDistance := 0, 100, 0
	n, last := 0, ' ' // characters before the current one, and the one before it
	lastWord := ' '
	for i, r := range text[start:] {
		if n > partMax {
			break
		}
		if n >= partMin && unicode.IsSpace(last) && !unicode.IsSpace(r) {
			at := start + i
			rank := 0
			if !strings.ContainsRune(".!?…", lastWord) {
				rank += 2
				if lastWord != ',' {
					rank++
				}
			}
			switch near := nearestSeam(text, at, seams); {
			case near == 0:
				rank += 20
			case near < seamRoom:
				rank++
			}
			distance := max(n-partTarget, partTarget-n)
			if rank < bestRank || rank == bestRank && distance < bestDistance {
				best, bestRank, bestDistance = at, rank, distance
			}
		}
		if !unicode.IsSpace(r) {
			lastWord = r
		}
		last = r
		n++
	}
	if best > 0 {
		return best
	}
	end := start // no space at all: cut by length
	for range partMax {
		_, size := utf8.DecodeRuneInString(text[end:])
		end += size
	}
	return end
}

// nearestSeam is the distance to the nearest seam, counted up to seamRoom.
func nearestSeam(text string, at int, seams []int) int {
	near := seamRoom
	for _, s := range seams {
		lo, hi := min(s, at), max(s, at)
		if hi-lo < seamRoom*utf8.UTFMax {
			near = min(near, utf8.RuneCountInString(text[lo:hi]))
		}
	}
	return near
}

// Fix corrects the open parts, several at once. After each one it calls done, one call at
// a time. When stop ends, no new part starts; when ctx ends, the running ones are cut off
// and stay open. It returns whether every part is closed.
func (c *Corrector) Fix(ctx context.Context, stop <-chan struct{}, parts []Part, done func()) bool {
	var mu sync.Mutex // guards parts and what follows
	next, failed := 0, 0
	take := func() (int, string, bool) {
		mu.Lock()
		defer mu.Unlock()
		for ; next < len(parts); next++ {
			if !parts[next].open() {
				continue
			}
			if failed >= failuresInARow {
				parts[next].Failure = "not_tried"
				continue
			}
			next++
			return next - 1, parts[next-1].Raw, true
		}
		return 0, "", false
	}

	var wg sync.WaitGroup
	for range min(c.parallel(), len(parts)) {
		wg.Go(func() {
			for {
				select { // the calls of all long texts share the limit
				case c.calls <- struct{}{}:
				case <-stop:
					return
				case <-ctx.Done():
					return
				}
				if ended(stop) || ctx.Err() != nil {
					<-c.calls
					return
				}
				i, raw, ok := take()
				if !ok {
					<-c.calls
					return
				}
				fixed, cost, failure := c.fixPart(ctx, raw)
				<-c.calls
				mu.Lock()
				if ctx.Err() == nil || failure == "" {
					parts[i].Fixed, parts[i].CostUSD, parts[i].Failure = fixed, cost, failure
					if failure == "" {
						failed = 0
					} else {
						failed++
					}
					done()
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	for _, p := range parts {
		if p.open() {
			return false
		}
	}
	return true
}

func ended(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func (c *Corrector) parallel() int { return cap(c.calls) }

// fixPart is one part with a second try after a failure that may pass by itself.
func (c *Corrector) fixPart(ctx context.Context, raw string) (fixed string, cost *float64, failure string) {
	for i := 1; ; i++ {
		var paid *float64
		fixed, paid, failure = c.fix(ctx, raw)
		cost = add(cost, paid)
		if failure == "" || i == partAttempts || !passing(failure) {
			return fixed, cost, failure
		}
		select {
		case <-time.After(partRetryPause):
		case <-ctx.Done():
			return "", cost, "canceled"
		}
	}
}

func passing(failure string) bool {
	return failure == "timeout" || failure == "unreachable" || failure == "http_429" || strings.HasPrefix(failure, "http_5")
}

func add(sum, more *float64) *float64 {
	if sum == nil || more == nil {
		if sum == nil {
			return more
		}
		return sum
	}
	total := *sum + *more
	return &total
}

// Outcome sums up the parts of one text. A part that failed gives its raw text.
func (c *Corrector) Outcome(parts []Part, took time.Duration) Outcome {
	out := Outcome{Info: Info{Status: StatusDone, Model: c.cfg.Model, LatencyMS: max(1, took.Milliseconds())}}
	texts := make([]string, len(parts))
	failed := 0
	for i, p := range parts {
		texts[i] = p.Fixed
		if p.Fixed == "" {
			texts[i] = p.Raw
			failed++
			if out.Failure == "" {
				out.Failure = cmp.Or(p.Failure, "canceled")
			}
		}
		out.Info.CostUSD = add(out.Info.CostUSD, p.CostUSD)
	}
	if len(parts) > 1 {
		out.Info.PartsTotal, out.Info.PartsFailed = len(parts), failed
	}
	switch {
	case failed == len(parts):
		out.Info.Status = StatusFailed
		return out
	case failed > 0:
		out.Info.Status = StatusPartial
	}
	out.Text = strings.Join(texts, " ")
	return out
}

// Package join makes one text of the windows of a long recording. Neighbouring windows
// share some seconds of sound. The recognizer hears them twice, and the two hearings
// differ: in words, and in the time of the same word (up to a second). So the cut is not
// put at a moment but at a word that both windows heard.
package join

import (
	"math"
	"strings"
	"unicode"

	"github.com/selivanov-tech/go-stt/internal/engine"
)

const (
	// matchWithin is how far apart the two times of one word may be, in seconds.
	matchWithin = 0.5
	// repeatWithin is the same when nothing matched and the cut is a guess.
	repeatWithin = 1.0
	// outside is how far a time may lie beyond its window before the word is dropped.
	outside = 0.5
)

// Clean prepares the words of the window from lo to hi: no empty ones, in order, inside
// the window. dropped counts words with an impossible time.
func Clean(words []engine.Word, lo, hi float64) (clean []engine.Word, dropped int) {
	last := lo
	for _, w := range words {
		w.Text = strings.TrimSpace(w.Text)
		if w.Text == "" {
			continue
		}
		if !(w.Start >= lo-outside && w.End <= hi+outside && w.Start <= w.End) {
			dropped++
			continue
		}
		w.Start = min(max(w.Start, last), hi)
		w.End = min(max(w.End, w.Start), hi)
		last = w.Start
		clean = append(clean, w)
	}
	return clean, dropped
}

// Append adds the words of the next window. The sound from lo to hi is in both. seam is
// the index of the first word that comes from the next window.
func Append(words, next []engine.Word, lo, hi float64) (joined []engine.Word, seam int) {
	keep, from := cut(words, next, lo, hi)
	return append(words[:keep:keep], next[from:]...), keep
}

// cut says how many words stay and where the next window takes over.
func cut(words, next []engine.Word, lo, hi float64) (keep, from int) {
	first := len(words)
	for first > 0 && words[first-1].End > lo {
		first--
	}
	last := 0
	for last < len(next) && next[last].Start < hi {
		last++
	}
	middle := (lo + hi) / 2

	best, bestAgrees := math.Inf(1), false
	for i := first; i < len(words); i++ {
		for j := 0; j < last; j++ {
			if !sameWord(words, i, next, j) || math.Abs(center(words[i])-center(next[j])) > matchWithin {
				continue
			}
			// A neighbour that matches too makes a chance match of a short word unlikely.
			agrees := sameWord(words, i-1, next, j-1) || sameWord(words, i+1, next, j+1)
			distance := math.Abs(center(words[i]) - middle)
			if agrees && !bestAgrees || agrees == bestAgrees && distance < best {
				best, bestAgrees, keep, from = distance, agrees, i+1, j+1
			}
		}
	}
	if !math.IsInf(best, 1) {
		return keep, from
	}

	// Nothing in common. A window that heard nothing gives way to the one that did.
	keep = len(words)
	if last > 0 {
		for keep > first && center(words[keep-1]) >= middle {
			keep--
		}
	}
	if keep == 0 {
		return 0, 0
	}
	for from < last && center(next[from]) < words[keep-1].End {
		from++
	}
	if from < last && sameWord(words, keep-1, next, from) && math.Abs(center(words[keep-1])-center(next[from])) <= repeatWithin {
		from++
	}
	return keep, from
}

func center(w engine.Word) float64 { return (w.Start + w.End) / 2 }

func sameWord(a []engine.Word, i int, b []engine.Word, j int) bool {
	if i < 0 || j < 0 || i >= len(a) || j >= len(b) {
		return false
	}
	x := plain(a[i].Text)
	return x != "" && x == plain(b[j].Text)
}

// plain drops what two hearings of one word may differ in: case and punctuation.
func plain(word string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == 'ё' || r == 'Ё':
			return 'е'
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			return unicode.ToLower(r)
		}
		return -1
	}, word)
}

// Text joins the words. seams are the byte offsets of the words with the given indexes.
func Text(words []engine.Word, at []int) (text string, seams []int) {
	var b strings.Builder
	for i, w := range words {
		if i > 0 {
			b.WriteByte(' ')
		}
		if len(at) > 0 && at[0] == i {
			seams = append(seams, b.Len())
			at = at[1:]
		}
		b.WriteString(w.Text)
	}
	return b.String(), seams
}

const (
	segmentPause = 1.0  // seconds of silence that end a segment
	segmentMax   = 30.0 // seconds
)

// Segments groups the words into sentences, or shorter pieces where someone pauses.
func Segments(words []engine.Word) []engine.Segment {
	var out []engine.Segment
	start := 0
	for i, w := range words {
		if i+1 < len(words) && !EndsSentence(w.Text) &&
			words[i+1].Start-w.End < segmentPause && words[i+1].End-words[start].Start <= segmentMax {
			continue
		}
		text, _ := Text(words[start:i+1], nil)
		out = append(out, engine.Segment{Start: words[start].Start, End: w.End, Text: text})
		start = i + 1
	}
	return out
}

// EndsSentence says whether a sentence ends with this word.
func EndsSentence(word string) bool {
	word = strings.TrimRight(word, `"'»”)`)
	return strings.HasSuffix(word, ".") || strings.HasSuffix(word, "!") || strings.HasSuffix(word, "?") || strings.HasSuffix(word, "…")
}

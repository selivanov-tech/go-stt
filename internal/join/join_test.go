package join

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/selivanov-tech/go-stt/internal/engine"
)

// speech is a recording with n known words, about two a second.
func speech(rng *rand.Rand, n int) []engine.Word {
	common := []string{"и", "в", "не", "Ну,", "да."}
	words := make([]engine.Word, n)
	at := 0.3
	for i := range words {
		text := fmt.Sprintf("слово%d", i)
		if rng.IntN(3) == 0 { // words that repeat all the time, as in real speech
			text = common[rng.IntN(len(common))]
		}
		length := 0.1 + rng.Float64()*0.4
		words[i] = engine.Word{Start: at, End: at + length, Text: text}
		at += length + rng.Float64()*0.3
	}
	return words
}

// hear is what a window returns: the words inside it, their times shifted a little.
func hear(rng *rand.Rand, words []engine.Word, lo, hi, jitter float64) []engine.Word {
	var out []engine.Word
	for _, w := range words {
		if w.Start < lo || w.End > hi {
			continue // cut by the edge: not heard
		}
		shift := 0.0
		if jitter > 0 {
			shift = (rng.Float64()*2 - 1) * jitter
		}
		out = append(out, engine.Word{Start: w.Start + shift, End: w.End + shift, Text: w.Text})
	}
	clean, _ := Clean(out, lo, hi)
	return clean
}

func texts(words []engine.Word) []string {
	var out []string
	for _, w := range words {
		out = append(out, w.Text)
	}
	return out
}

func TestWindowsGiveTheSpokenWords(t *testing.T) {
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 1))
		spoken := speech(rng, 700)
		total := spoken[len(spoken)-1].End + 0.2
		const window, overlap = 60.0, 10.0
		joined := hear(rng, spoken, 0, window, 0.2)
		var seams []int
		for lo := window - overlap; lo+overlap < total; lo += window - overlap {
			hi := min(lo+window, total)
			var seam int
			joined, seam = Append(joined, hear(rng, spoken, lo, hi, 0.2), lo, lo+overlap)
			seams = append(seams, seam)
		}
		if got, want := texts(joined), texts(spoken); !slices.Equal(got, want) {
			t.Fatalf("seed %d: %d words of %d, or in another order", seed, len(got), len(want))
		}
		if !slices.IsSorted(seams) || len(seams) < 5 {
			t.Fatalf("seams = %v", seams)
		}
	}
}

func words(list string, start float64) []engine.Word { // "a b c": one word a second
	var out []engine.Word
	for i, text := range strings.Fields(list) {
		at := start + float64(i)
		if text != "_" {
			out = append(out, engine.Word{Start: at, End: at + 0.8, Text: text})
		}
	}
	return out
}

func TestSeams(t *testing.T) {
	cases := []struct {
		name  string
		left  []engine.Word // up to 20
		right []engine.Word // from 10
		want  string
		seam  int // -1: any
	}{
		{"both heard the same", words("a b c d e f g", 8), words("c d e f g h i", 10), "a b c d e f g h i", -1},
		{"case and punctuation differ", words("a b c, d", 9), words("B C D e", 10), "a b c, d e", -1},
		{"a word crosses the middle", words("a b c d e f", 9.6), words("b c d e f g", 10.6), "a b c d e f g", -1},
		{"the edges are heard wrongly", words("a b c d e f g bad", 8), words("bad d e f g h i j", 10), "a b c d e f g h i j", -1},
		{"the right window heard nothing", words("a b c d e", 8), nil, "a b c d e", 5},
		{"the right one heard nothing in the overlap", words("a b c d e", 8), words("x y", 21), "a b c d e x y", 5},
		{"the left one heard nothing in the overlap", words("a b", 5), words("c d e", 11), "a b c d e", 2},
		{"the left one heard nothing at all", nil, words("c d e", 11), "c d e", 0},
		{"nothing in common", words("a b c d e f", 12), words("p q r s t", 13), "a b c r s t", 3},
		{"nothing in common but the word at the cut", words("a b c", 12), []engine.Word{{Start: 14.85, End: 15.6, Text: "C"}, {Start: 16, End: 17, Text: "d"}}, "a b c d", 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := slices.Clone(tc.left)
			got, seam := Append(tc.left, tc.right, 10, 20)
			if text := strings.Join(texts(got), " "); text != tc.want {
				t.Errorf("joined %q, want %q", text, tc.want)
			}
			if tc.seam >= 0 && seam != tc.seam {
				t.Errorf("seam = %d, want %d", seam, tc.seam)
			}
			if !slices.Equal(tc.left, before) {
				t.Error("the words before were changed in place")
			}
		})
	}
}

// Words said twice stay twice: only the second hearing goes.
func TestRepeatedSpeechStays(t *testing.T) {
	spoken := words("да да да нет нет да да", 9)
	got, _ := Append(hear(rand.New(rand.NewPCG(1, 1)), spoken, 0, 20, 0.1), hear(rand.New(rand.NewPCG(2, 2)), spoken, 9, 30, 0.1), 9, 20)
	if !slices.Equal(texts(got), texts(spoken)) {
		t.Errorf("joined %v, want %v", texts(got), texts(spoken))
	}
}

// evenly speaks the words one every step seconds.
func evenly(list string, start, step float64) []engine.Word {
	var out []engine.Word
	for i, text := range strings.Fields(list) {
		at := start + float64(i)*step
		out = append(out, engine.Word{Start: at, End: at + step*0.8, Text: text})
	}
	return out
}

// A word said several times in a row, faster than two hearings of one word are told apart
// by time: a number, or "yes yes yes". Every position of the overlap is tried.
func TestQuickRepetitionsAtEveryPosition(t *testing.T) {
	const list = "мы платим по этому счёту пять ноль ноль ноль рублей и всего там ещё да да да да нет"
	for _, step := range []float64{0.12, 0.2, 0.3, 0.45} {
		spoken := evenly(list, 0, step)
		total := spoken[len(spoken)-1].End
		for lo := 0.0; lo < total; lo += 0.05 {
			for _, overlap := range []float64{2, 3, 5} {
				left, right := hear(nil, spoken, 0, lo+overlap, 0), hear(nil, spoken, lo, total+1, 0)
				if got, _ := Append(left, right, lo, lo+overlap); !slices.Equal(texts(got), texts(spoken)) {
					t.Fatalf("step %v, overlap of %v s at %.2f: %q", step, overlap, lo, strings.Join(texts(got), " "))
				}
			}
		}
	}
}

// The same with other speech around, and with times that differ between two hearings as
// they do in the real recognizer.
func TestQuickRepetitionsWithUnsteadyTimes(t *testing.T) {
	doubled, lost, seams := 0, 0, 0
	for seed := range uint64(6000) {
		rng := rand.New(rand.NewPCG(seed, 7))
		var spoken []engine.Word
		at := 0.0
		for len(spoken) < 90 {
			text, times, step := fmt.Sprintf("слово%d", rng.IntN(30)), 1, 0.15+rng.Float64()*0.4
			if rng.IntN(4) == 0 {
				text, times = []string{"ноль", "да", "нет"}[rng.IntN(3)], 2+rng.IntN(5)
			}
			for range times {
				spoken = append(spoken, engine.Word{Start: at, End: at + step*0.8, Text: text})
				at += step
			}
			at += rng.Float64() * 0.3
		}
		lo := 5 + rng.Float64()*(at-20)
		jitter := []float64{0, 0.02, 0.05, 0.1}[seed%4]
		left, right := hear(rng, spoken, 0, lo+10, jitter), hear(rng, spoken, lo, at+1, jitter)
		got, _ := Append(left, right, lo, lo+10)
		seams++
		if len(got) > len(spoken) {
			doubled++
		} else if !slices.Equal(texts(got), texts(spoken)) {
			lost++
		}
	}
	if doubled+lost > 0 {
		t.Errorf("%d seams with a doubled word and %d with a lost one, of %d", doubled, lost, seams)
	}
}

func TestCleanDropsImpossibleTimes(t *testing.T) {
	nan := func() float64 { z := 0.0; return z / z }()
	got, dropped := Clean([]engine.Word{
		{Start: 99.8, End: 100.2, Text: "early"}, // a little outside: moved in
		{Start: 101, End: 102, Text: "  "},
		{Start: 103, End: 102, Text: "backwards"},
		{Start: 20, End: 21, Text: "from another window"},
		{Start: nan, End: 104, Text: "no time"},
		{Start: 105, End: 106, Text: "good"},
		{Start: 104.5, End: 104.8, Text: "out of order"},
		{Start: 219, End: 220.3, Text: "late"},
		{Start: 230, End: 231, Text: "after the end"},
	}, 100, 220)
	if want := []string{"early", "good", "out of order", "late"}; !slices.Equal(texts(got), want) || dropped != 4 {
		t.Fatalf("clean = %v, dropped %d; want %v and 4", texts(got), dropped, want)
	}
	for i, w := range got {
		if w.Start < 100 || w.End > 220 || w.Start > w.End || i > 0 && w.Start < got[i-1].Start {
			t.Errorf("%+v is outside or out of order", w)
		}
	}
}

func TestTextAndSegments(t *testing.T) {
	list := words("Раз два. три _ _ четыре", 0)
	text, seams := Text(list, []int{0, 2})
	if text != "Раз два. три четыре" || !slices.Equal(seams, []int{0, len("Раз два. ")}) {
		t.Errorf("text %q, seams %v", text, seams)
	}
	var got []string
	for _, s := range Segments(list) {
		got = append(got, fmt.Sprintf("%.0f-%.1f %s", s.Start, s.End, s.Text))
	}
	if want := []string{"0-1.8 Раз два.", "2-2.8 три", "5-5.8 четыре"}; !slices.Equal(got, want) {
		t.Errorf("segments = %q, want %q", got, want)
	}
}

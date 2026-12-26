package auth

import (
	"fmt"
	"strings"
	"testing"
)

var (
	tokenA = strings.Repeat("a", 32)
	tokenB = strings.Repeat("0123456789abcdef", 4) // the form of `openssl rand -hex 32`
)

func TestParse(t *testing.T) {
	cases := []struct {
		name, list string
		want       int // consumers; 0 means refused
	}{
		{"one", "bot:" + tokenA, 1},
		{"commas", " bot:" + tokenA + ", other-1:" + tokenB + ",", 2},
		{"file", "# consumers\n\nbot:" + tokenA + "\r\n  # old:short, x\nother:" + tokenB + "\n", 2},
		{"all characters", "bot:AZaz09-._~+/" + strings.Repeat("x", 20) + "==", 1},

		{"empty", "", 0},
		{"only separators", " ,\n# comment\n", 0},
		{"no colon", tokenA, 0},
		{"no name", ":" + tokenA, 0},
		{"swapped", tokenB + ":bot", 0},
		{"capital in the name", "Bot:" + tokenA, 0},
		{"space in the name", "my bot:" + tokenA, 0},
		{"long name", strings.Repeat("n", 33) + ":" + tokenA, 0},
		{"31 characters", "bot:" + tokenA[1:], 0},
		{"no token", "bot:", 0},
		{"= in the middle", "bot:" + tokenA + "=x", 0},
		{"space in the token", "bot:" + tokenA + " x", 0},
		{"colon in the token", "bot:" + tokenA + ":x", 0},
		{"not ASCII", "bot:" + tokenA + "я", 0},
		{"name repeats", "bot:" + tokenA + ",bot:" + tokenB, 0},
		{"token repeats", "bot:" + tokenA + ",other:" + tokenA, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(tc.list)
			if (err == nil) != (tc.want > 0) || got.Len() != tc.want {
				t.Fatalf("Parse = %d consumers, err %v; want %d", got.Len(), err, tc.want)
			}
			if err != nil && (strings.Contains(err.Error(), tokenA[1:]) || strings.Contains(err.Error(), tokenB)) {
				t.Fatalf("the error holds a token: %v", err)
			}
		})
	}
}

func TestConsumer(t *testing.T) {
	tokens, err := Parse("bot:" + tokenA + ",other:" + tokenB)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		headers []string
		want    string
	}{
		{"first", []string{"Bearer " + tokenA}, "bot"},
		{"last", []string{"Bearer " + tokenB}, "other"},
		{"scheme in lower case", []string{"bearer " + tokenB}, "other"},

		{"missing", nil, ""},
		{"empty", []string{""}, ""},
		{"scheme only", []string{"Bearer"}, ""},
		{"empty token", []string{"Bearer "}, ""},
		{"token only", []string{tokenA}, ""},
		{"other scheme", []string{"Basic " + tokenA}, ""},
		{"wrong", []string{"Bearer " + strings.Repeat("b", 32)}, ""},
		{"prefix", []string{"Bearer " + tokenA[1:]}, ""},
		{"longer", []string{"Bearer " + tokenA + "a"}, ""},
		{"two spaces", []string{"Bearer  " + tokenA}, ""},
		{"name and token", []string{"Bearer bot:" + tokenA}, ""},
		{"two headers", []string{"Bearer " + tokenA, "Bearer " + tokenA}, ""},
	}
	for _, tc := range cases {
		if got, ok := tokens.Consumer(tc.headers); got != tc.want || ok != (tc.want != "") {
			t.Errorf("%s: Consumer = %q, %v; want %q", tc.name, got, ok, tc.want)
		}
	}
	if _, ok := (Tokens{}).Consumer([]string{"Bearer " + tokenA}); ok {
		t.Error("an empty list must know nobody")
	}
}

func TestPrintedTokensHoldNoToken(t *testing.T) {
	tokens, _ := Parse("bot:" + tokenA)
	if s := fmt.Sprintf("%+v %#v", tokens, tokens); strings.Contains(s, tokenA) {
		t.Fatal("printing the list shows a token")
	}
}

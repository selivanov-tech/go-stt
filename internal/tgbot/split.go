package tgbot

import (
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// maxMessage is Telegram's limit for one message. It is counted here in UTF-16
// units, as Telegram counts text offsets; that is never less than the characters.
const maxMessage = 4096

// splitMessage cuts text into parts of at most limit UTF-16 units. It prefers the
// end of a line, then of a sentence, then a space, and cuts a word only when there
// is no other place. Only white space at the cuts is dropped.
func splitMessage(text string, limit int) []string {
	var parts []string
	text = strings.TrimSpace(text)
	for text != "" {
		end := prefixLen(text, limit)
		if end < len(text) {
			end = cutPoint(text, end)
		}
		parts = append(parts, strings.TrimRightFunc(text[:end], unicode.IsSpace))
		text = strings.TrimLeftFunc(text[end:], unicode.IsSpace)
	}
	return parts
}

// prefixLen is the length in bytes of the longest prefix that fits into limit units.
func prefixLen(s string, limit int) int {
	units := 0
	for i, r := range s {
		units += utf16.RuneLen(r)
		if units > limit {
			return i
		}
	}
	return len(s)
}

// cutPoint finds where to cut s, given that at most max bytes fit.
func cutPoint(s string, max int) int {
	line, sentence, space := 0, 0, 0
	var prev rune
	for i, r := range s {
		if i > max {
			break
		}
		if unicode.IsSpace(r) && i > 0 {
			space = i
			if r == '\n' {
				line = i
			}
			if strings.ContainsRune(".!?…", prev) {
				sentence = i
			}
		}
		prev = r
	}
	switch {
	case line > max/2:
		return line
	case sentence > max/2:
		return sentence
	case space > 0:
		return space
	case max > 0:
		return max
	default: // one character is over the limit: take it whole rather than loop
		_, n := utf8.DecodeRuneInString(s)
		return n
	}
}

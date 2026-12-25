// Package auth knows which bearer token belongs to which consumer of the API.
// It keeps only hashes, and no error or value it returns holds a token.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

const minTokenLength = 32

var (
	namePattern = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
	// token68 of RFC 7235: "=" only at the end. It has no "," and no ":".
	tokenPattern = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)
)

// Tokens is the list of consumers. The zero value has none: no authentication.
type Tokens struct {
	entries []entry
}

type entry struct {
	name string
	hash [sha256.Size]byte
}

// Parse reads name:token pairs, separated by commas or line breaks. Empty lines and
// lines that start with # are skipped. Errors name an entry by its number only: a
// broken entry can hold the token in any part of it.
func Parse(list string) (Tokens, error) {
	var t Tokens
	number := 0
	for line := range strings.Lines(list) {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		for pair := range strings.SplitSeq(line, ",") {
			if pair = strings.TrimSpace(pair); pair == "" {
				continue
			}
			number++
			e, err := parseEntry(pair)
			if err != nil {
				return Tokens{}, fmt.Errorf("token entry %d: %w", number, err)
			}
			for i, other := range t.entries {
				if other.name == e.name || other.hash == e.hash {
					return Tokens{}, fmt.Errorf("token entry %d repeats the name or the token of entry %d", number, i+1)
				}
			}
			t.entries = append(t.entries, e)
		}
	}
	if number == 0 {
		return Tokens{}, errors.New("the token list is empty")
	}
	return t, nil
}

func parseEntry(pair string) (entry, error) {
	name, token, found := strings.Cut(pair, ":")
	switch {
	case !found:
		return entry{}, errors.New("want name:token")
	case !namePattern.MatchString(name):
		return entry{}, errors.New("the name must be 1 to 32 of a-z, 0-9 and -")
	case len(token) < minTokenLength:
		return entry{}, fmt.Errorf("the token is shorter than %d characters", minTokenLength)
	case !tokenPattern.MatchString(token):
		return entry{}, errors.New("the token may hold letters, digits and -._~+/ with = only at the end")
	}
	return entry{name: name, hash: sha256.Sum256([]byte(token))}, nil
}

// Len is the number of consumers.
func (t Tokens) Len() int { return len(t.entries) }

// Consumer returns the name behind the Authorization header values of a request.
func (t Tokens) Consumer(headers []string) (string, bool) {
	if len(headers) != 1 {
		return "", false
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	// Hashes have one length, and every entry is compared: the time says nothing
	// about how close a guess was or whose token it is.
	hash := sha256.Sum256([]byte(token))
	found := -1
	for i, e := range t.entries {
		found = subtle.ConstantTimeSelect(subtle.ConstantTimeCompare(hash[:], e.hash[:]), i, found)
	}
	if found < 0 {
		return "", false
	}
	return t.entries[found].name, true
}

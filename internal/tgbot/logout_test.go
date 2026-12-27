package tgbot

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLogOutCloud(t *testing.T) {
	const loggedOut = `{"ok":false,"error_code":400,"description":"Logged out"}`
	for name, c := range map[string]struct {
		code      int // 0: no connection
		body      string
		err       string
		temporary bool
	}{
		"out now":             {200, `{"ok":true,"result":true}`, "", false},
		"out already":         {400, loggedOut, "", false},
		"other 400":           {400, `{"ok":false,"error_code":400,"description":"Bad Request"}`, "telegram logOut: http 400", false},
		"wrong token":         {401, `{"ok":false,"error_code":401,"description":"Unauthorized"}`, "telegram logOut: http 401", false},
		"no such bot":         {404, `{"ok":false,"error_code":404,"description":"Not Found"}`, "telegram logOut: http 404", false},
		"too many":            {429, `{"ok":false,"error_code":429,"parameters":{"retry_after":600}}`, "telegram logOut: http 429", true},
		"server error":        {502, `<html>`, "telegram logOut: http 502", true},
		"answer not readable": {200, `<html>`, "telegram logOut: decode", true},
		"no connection":       {0, "", "telegram logOut: connection", true},
	} {
		t.Run(name, func(t *testing.T) {
			var urls []string
			err := logOutCloud(t.Context(), logOutEnv, fakeCloud(&urls, func(int) (int, string) { return c.code, c.body }))
			if (err == nil) != (c.err == "") || err != nil && err.Error() != c.err {
				t.Fatalf("err = %v, want %q", err, c.err)
			}
			if IsTemporary(err) != c.temporary {
				t.Fatalf("temporary = %v, want %v", !c.temporary, c.temporary)
			}
			if want := "https://api.telegram.org/bot" + testToken + "/logOut"; len(urls) != 1 || urls[0] != want {
				t.Fatal("want one request, to the cloud")
			}
		})
	}
}

func TestLogOutCutOffBySignalIsTemporary(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		cancel()
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	if err := logOutCloud(ctx, logOutEnv, client); err == nil || !IsTemporary(err) {
		t.Fatalf("err = %v, want a temporary one", err)
	}
}

// A release can end between the logout and the note that it is done, so it calls again.
func TestSecondLogOutIsNoError(t *testing.T) {
	var urls []string
	client := fakeCloud(&urls, func(n int) (int, string) {
		switch n {
		case 1:
			return 200, `{"ok":true,"result":true}`
		case 2, 3:
			return 400, `{"ok":false,"error_code":400,"description":"Logged out"}`
		default: // later the cloud logs the bot in and out again
			return 200, `{"ok":true,"result":true}`
		}
	})
	for range 4 {
		if err := logOutCloud(t.Context(), logOutEnv, client); err != nil {
			t.Fatal(err)
		}
	}
	if len(urls) != 4 {
		t.Fatalf("%d requests, want 4", len(urls))
	}
}

func logOutEnv(key string) string {
	return map[string]string{"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://bot-api:8081"}[key] // the address is not used
}

func fakeCloud(urls *[]string, answer func(n int) (code int, body string)) *http.Client {
	return &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		*urls = append(*urls, r.URL.String())
		code, body := answer(len(*urls))
		if code == 0 {
			return nil, errors.New("no connection to " + r.URL.String())
		}
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	})}
}

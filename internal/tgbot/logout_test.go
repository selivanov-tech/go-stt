package tgbot

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLogOutCloud(t *testing.T) {
	for name, c := range map[string]struct {
		code int
		body string
		err  string
	}{
		"done":    {http.StatusOK, `{"ok":true,"result":true}`, ""},
		"refused": {http.StatusBadRequest, `{"ok":false,"error_code":400,"description":"Logged out"}`, "telegram logOut: http 400"},
		"not ok":  {http.StatusOK, `<html>`, "telegram logOut: decode"},
	} {
		t.Run(name, func(t *testing.T) {
			var urls []string
			client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				urls = append(urls, r.URL.String())
				return &http.Response{StatusCode: c.code, Body: io.NopCloser(strings.NewReader(c.body)), Header: http.Header{}}, nil
			})}
			err := logOutCloud(t.Context(), env(map[string]string{
				"TGBOT_TOKEN": testToken, "TGBOT_LOCAL_API_URL": "http://bot-api:8081", // not used
			}), client)
			if (err == nil) != (c.err == "") || err != nil && err.Error() != c.err {
				t.Fatalf("err = %v, want %q", err, c.err)
			}
			if want := "https://api.telegram.org/bot" + testToken + "/logOut"; len(urls) != 1 || urls[0] != want {
				t.Fatal("want one request, to the cloud")
			}
		})
	}
}

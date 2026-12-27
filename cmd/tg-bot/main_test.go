package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/tgbot"
)

func TestRunStopsOnBadConfig(t *testing.T) {
	for name, vars := range map[string]map[string]string{
		"no token":  {},
		"bad token": {"TGBOT_TOKEN": "CANARY"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			code := run(t.Context(), nil, func(k string) string { return vars[k] }, &out, nil)
			if code != 1 || !strings.Contains(out.String(), "invalid config") {
				t.Fatalf("exit code %d, output %q", code, out.String())
			}
			if strings.Contains(out.String(), "CANARY") {
				t.Fatalf("the output shows the value: %q", out.String())
			}
		})
	}
}

// errTemporary is a real error of the package: a call that was cut off by its deadline.
func errTemporary(t *testing.T) error {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0)) // nothing is sent
	defer cancel()
	err := tgbot.LogOutCloud(ctx, func(key string) string { return map[string]string{"TGBOT_TOKEN": "1:TEST"}[key] })
	if err == nil {
		t.Fatal("want an error")
	}
	return err
}

func TestCommandLine(t *testing.T) {
	for name, c := range map[string]struct {
		args []string
		err  error
		code int
		out  string
	}{
		"logged out":     {[]string{"logout-cloud"}, nil, 0, "logged out"},
		"not logged out": {[]string{"logout-cloud"}, errors.New("telegram logOut: http 400"), 1, "http 400"},
		"not now":        {[]string{"logout-cloud"}, errTemporary(t), 3, "try again"},
		"unknown":        {[]string{"CANARY"}, nil, 2, "unknown arguments"},
		"too many":       {[]string{"logout-cloud", "CANARY"}, nil, 2, "unknown arguments"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			calls := 0
			code := run(t.Context(), c.args, func(string) string { return "" }, &out, func(context.Context, func(string) string) error {
				calls++
				return c.err
			})
			if code != c.code || !strings.Contains(out.String(), c.out) || strings.Contains(out.String(), "CANARY") {
				t.Fatalf("exit code %d, output %q", code, out.String())
			}
			if want := map[bool]int{true: 0, false: 1}[c.code == 2]; calls != want {
				t.Fatalf("%d calls, want %d", calls, want)
			}
		})
	}
}

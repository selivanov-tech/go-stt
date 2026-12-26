package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRunStopsOnBadConfig(t *testing.T) {
	for name, vars := range map[string]map[string]string{
		"no token":  {},
		"bad token": {"TGBOT_TOKEN": "CANARY"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			code := run(t.Context(), func(k string) string { return vars[k] }, &out)
			if code != 1 || !strings.Contains(out.String(), "invalid config") {
				t.Fatalf("exit code %d, output %q", code, out.String())
			}
			if strings.Contains(out.String(), "CANARY") {
				t.Fatalf("the output shows the value: %q", out.String())
			}
		})
	}
}

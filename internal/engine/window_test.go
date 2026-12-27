package engine

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func windowEngine(t *testing.T, answer string, code int, seen *map[string]any, route *string) Windowed {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*route = r.URL.Path
		*seen = nil
		_ = json.NewDecoder(r.Body).Decode(seen)
		w.WriteHeader(code)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(ts.Close)
	return Build("python:tiny", ts.URL, time.Minute).(Windowed)
}

func TestWindowContract(t *testing.T) {
	var seen map[string]any
	var route string
	e := windowEngine(t, `{"text":"a b","engine":"tiny","model":"m","latency_ms":7,"detected_language":"ru","audio_duration_s":12.5,
		"offset_s":110,"duration_s":120,"words":[{"start":110.2,"end":110.5,"text":"a"}],"end_of_audio":true}`, 200, &seen, &route)
	res, err := e.Window(t.Context(), "/audio/x", Options{Language: "ru", Model: "m"}, Window{OffsetS: 110, DurationS: 120, Seek: true})
	if err != nil || len(res.Words) != 1 || res.Words[0].Start != 110.2 || !res.End || res.AudioS != 12.5 || res.LatencyMS != 7 {
		t.Fatalf("result = %+v, %v", res, err)
	}
	want := map[string]any{"audio_path": "/audio/x", "offset_s": 110.0, "duration_s": 120.0, "seek": true, "language": "ru", "model": "m", "engine": "tiny"}
	if route != "/transcribe" || len(seen) != len(want) {
		t.Errorf("%s got %v, want %v", route, seen, want)
	}
	for k, v := range want {
		if seen[k] != v {
			t.Errorf("%s = %v, want %v", k, seen[k], v)
		}
	}
	// The first window is sent with every field, zero or not.
	_, _ = e.Window(t.Context(), "/audio/x", Options{}, Window{DurationS: 120})
	if seen["offset_s"] != 0.0 || seen["seek"] != false {
		t.Errorf("first window = %v", seen)
	}

	e = windowEngine(t, `{"duration_s":7200.5,"seek":true}`, 200, &seen, &route)
	if d, seek, err := e.Length(t.Context(), "/audio/x"); err != nil || d != 7200.5 || !seek || route != "/length" || seen["audio_path"] != "/audio/x" {
		t.Errorf("Length = %v, %v, %v; %s got %v", d, seek, err, route, seen)
	}
}

// Any answer that is not about this very window must not pass for one.
func TestWindowRefusesOtherAnswers(t *testing.T) {
	var seen map[string]any
	var route string
	for name, answer := range map[string]string{
		"an old worker":        `{"text":"the whole recording","engine":"tiny","audio_duration_s":7200}`,
		"another offset":       `{"offset_s":0,"duration_s":120,"words":[],"end_of_audio":false}`,
		"another length":       `{"offset_s":110,"duration_s":60,"words":[],"end_of_audio":false}`,
		"no word about an end": `{"offset_s":110,"duration_s":120,"words":[]}`,
		"not json":             `<html>`,
	} {
		e := windowEngine(t, answer, 200, &seen, &route)
		if _, err := e.Window(t.Context(), "/a", Options{}, Window{OffsetS: 110, DurationS: 120}); err == nil || strings.Contains(err.Error(), "whole recording") {
			t.Errorf("%s: %v, want an error without the text", name, err)
		}
	}
	e := windowEngine(t, `{"detail":"no windows"}`, 501, &seen, &route)
	if _, err := e.Window(t.Context(), "/a", Options{}, Window{DurationS: 120}); !errors.Is(err, ErrNoWindows) {
		t.Errorf("501 = %v, want ErrNoWindows", err)
	}
	for _, answer := range []string{`{}`, `{"duration_s":-1}`} {
		if _, _, err := windowEngine(t, answer, 200, &seen, &route).Length(t.Context(), "/a"); err == nil {
			t.Errorf("Length %s must fail", answer)
		}
	}
}

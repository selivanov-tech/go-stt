package store

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
)

// eachBackend runs a test against every adapter pair: they must behave the same.
func eachBackend(t *testing.T, test func(t *testing.T, b *Backend)) {
	t.Run("memory", func(t *testing.T) {
		b, err := Build("memory")
		if err != nil {
			t.Fatal(err)
		}
		test(t, b)
	})
	t.Run("dir", func(t *testing.T) { test(t, openDir(t, t.TempDir()+"/data")) })
}

func openDir(t *testing.T, path string) *Backend {
	t.Helper()
	b, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func put(t *testing.T, b *Backend, j job.Job) {
	t.Helper()
	if err := b.Jobs.Put(t.Context(), j); err != nil {
		t.Fatal(err)
	}
}

func idsOf(jobs []job.Job) []string {
	var out []string
	for _, j := range jobs {
		out = append(out, j.ID)
	}
	return out
}

var noon = time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)

func TestJobsKeepWholeRecords(t *testing.T) {
	eachBackend(t, func(t *testing.T, b *Backend) {
		want := job.Job{
			ID: "a1", Status: job.StatusDone, Consumer: "bot", Attempts: 2, Error: "e",
			Params:    job.Params{Engine: "python:mock", Model: "m", Language: "ru", Correct: true},
			Audio:     job.Audio{Key: "a1"},
			CreatedAt: noon, StartedAt: noon.Add(time.Second), FinishedAt: noon.Add(time.Minute),
			Result: &job.Result{Result: engine.Result{Text: "<b> & \"слова\"", Segments: []engine.Segment{{End: 1.5, Text: "x"}}}, CorrectedText: "c"},
		}
		put(t, b, job.Job{ID: "a1", Status: job.StatusQueued})
		put(t, b, want)
		got, err := b.Jobs.Get(t.Context(), "a1")
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("Get = %+v, %v; want %+v", got, err, want)
		}
		for range 2 { // the second Delete finds nothing
			if err := b.Jobs.Delete(t.Context(), "a1"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := b.Jobs.Get(t.Context(), "a1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
		}
	})
}

func TestJobsAreListedByState(t *testing.T) {
	eachBackend(t, func(t *testing.T, b *Backend) {
		put(t, b, job.Job{ID: "first", Status: job.StatusRunning, CreatedAt: noon})
		put(t, b, job.Job{ID: "second", Status: job.StatusQueued, CreatedAt: noon.Add(time.Minute)})
		put(t, b, job.Job{ID: "olddone", Status: job.StatusDone, CreatedAt: noon, FinishedAt: noon})
		put(t, b, job.Job{ID: "oldfailed", Status: job.StatusFailed, CreatedAt: noon, FinishedAt: noon})
		put(t, b, job.Job{ID: "fresh", Status: job.StatusDone, CreatedAt: noon, FinishedAt: noon.Add(time.Hour)})

		gone, err := b.Jobs.DeleteFinished(t.Context(), noon.Add(time.Minute))
		slices.Sort(gone)
		if err != nil || !slices.Equal(gone, []string{"olddone", "oldfailed"}) {
			t.Fatalf("DeleteFinished = %v, %v", gone, err)
		}
		if _, err := b.Jobs.Get(t.Context(), "fresh"); err != nil {
			t.Fatalf("a fresh job is gone: %v", err)
		}
		left, err := b.Jobs.Unfinished(t.Context())
		if err != nil || !slices.Equal(idsOf(left), []string{"first", "second"}) {
			t.Fatalf("Unfinished = %v, %v", idsOf(left), err)
		}
	})
}

func read(b *Backend, key string) (string, error) {
	r, err := b.Audio.Open(context.Background(), key)
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	return string(data), err
}

func TestAudioPort(t *testing.T) {
	eachBackend(t, func(t *testing.T, b *Backend) {
		ctx := t.Context()
		for _, key := range []string{"a", "b"} {
			if err := b.Audio.Put(ctx, key, strings.NewReader("sound "+key), 7); err != nil {
				t.Fatal(err)
			}
		}
		if data, err := read(b, "a"); err != nil || data != "sound a" {
			t.Fatalf("Get = %q, %v", data, err)
		}
		for range 2 {
			if err := b.Audio.Delete(ctx, "a"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := read(b, "a"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
		}
		if keys, err := b.Audio.Keys(ctx); err != nil || !slices.Equal(keys, []string{"b"}) {
			t.Fatalf("Keys = %v, %v", keys, err)
		}
	})
}

func TestUnfinishedJobsAreNeverEvicted(t *testing.T) {
	memory := NewMemoryWithCap(2)
	dir := openDir(t, t.TempDir()+"/data").Jobs.(*dirJobs)
	dir.max = 2
	for name, jobs := range map[string]Jobs{"memory": memory, "dir": dir} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			for i, j := range []job.Job{
				{ID: "waiting", Status: job.StatusQueued},
				{ID: "old", Status: job.StatusDone},
				{ID: "new", Status: job.StatusDone},
				{ID: "running", Status: job.StatusRunning},
			} {
				j.CreatedAt = noon.Add(time.Duration(i) * time.Minute)
				if !j.Unfinished() {
					j.FinishedAt = j.CreatedAt
				}
				if err := jobs.Put(ctx, j); err != nil {
					t.Fatal(err)
				}
			}
			for id, want := range map[string]bool{"waiting": true, "running": true, "old": false, "new": false} {
				if _, err := jobs.Get(ctx, id); (err == nil) != want {
					t.Errorf("%s: %v, want it kept: %v", id, err, want)
				}
			}
		})
	}
}

// A recording is there as a whole or not at all, whatever its source does.
func TestAudioIsStoredWholeOrNotAtAll(t *testing.T) {
	broken := errors.New("the client is gone")
	for name, data := range map[string]io.Reader{
		"shorter than announced": strings.NewReader("soun"),
		"longer than announced":  strings.NewReader("sound and more"),
		"broken in the middle":   io.MultiReader(strings.NewReader("so"), iotest.ErrReader(broken)),
	} {
		t.Run(name, func(t *testing.T) {
			eachBackend(t, func(t *testing.T, b *Backend) {
				if err := b.Audio.Put(t.Context(), "a", data, 5); err == nil {
					t.Fatal("Put = nil, want an error")
				}
				if _, err := read(b, "a"); !errors.Is(err, ErrNotFound) {
					t.Errorf("Open = %v, want ErrNotFound", err)
				}
			})
		})
	}
}

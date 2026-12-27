package store

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/job"
)

func TestDirSurvivesReopening(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openDir(t, path)
	put(t, b, job.Job{ID: "a", Status: job.StatusQueued, Audio: job.Audio{Key: "a"}})
	if err := b.Audio.Put(t.Context(), "a", strings.NewReader("sound"), 5); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b = openDir(t, path)
	left, err := b.Jobs.Unfinished(t.Context())
	if err != nil || !slices.Equal(idsOf(left), []string{"a"}) {
		t.Fatalf("Unfinished = %v, %v", left, err)
	}
	if data, err := read(b, "a"); err != nil || data != "sound" {
		t.Fatalf("audio = %q, %v", data, err)
	}
}

func TestDirHasOneOwner(t *testing.T) {
	path := t.TempDir() + "/data"
	first := openDir(t, path)
	if _, err := OpenDir(path); err == nil || !strings.Contains(err.Error(), "another instance") {
		t.Fatalf("second OpenDir = %v, want a refusal", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	openDir(t, path)
}

func TestDirIsPrivate(t *testing.T) {
	path := t.TempDir() + "/parent/data"
	b := openDir(t, path)
	put(t, b, job.Job{ID: "a", Status: job.StatusQueued})
	if err := b.Audio.Put(t.Context(), "a", strings.NewReader("sound"), 5); err != nil {
		t.Fatal(err)
	}
	files := 0
	err := filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		} else {
			files++
		}
		if info.Mode().Perm() != want {
			t.Errorf("%s has mode %v, want %v", strings.TrimPrefix(p, path), info.Mode().Perm(), want)
		}
		return nil
	})
	if err != nil || files != 3 {
		t.Fatalf("%d files, %v; want lock, job and audio", files, err)
	}

	open := t.TempDir()
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDir(open); err == nil {
		t.Fatal("a directory open to others must be refused")
	}
	if entries, _ := os.ReadDir(open); len(entries) != 0 {
		t.Fatalf("a refused directory was written to: %v", entries)
	}
}

func TestDirNamesCannotLeaveIt(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(root+"/outside.json", []byte(`{"id":"../../outside","status":"done"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	b := openDir(t, root+"/data")
	for _, name := range []string{"../../outside", "", ".", "..", "a/b", "A", ".tmp-1", strings.Repeat("a", 65)} {
		if _, err := b.Jobs.Get(t.Context(), name); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(%q) = %v, want ErrNotFound", name, err)
		}
		if _, err := read(b, name); !errors.Is(err, ErrNotFound) {
			t.Errorf("audio Get(%q) = %v, want ErrNotFound", name, err)
		}
		if b.Jobs.Put(t.Context(), job.Job{ID: name}) == nil || b.Audio.Put(t.Context(), name, strings.NewReader("x"), 1) == nil {
			t.Errorf("Put(%q) must be refused", name)
		}
		_, _ = b.Jobs.Delete(t.Context(), name), b.Audio.Delete(t.Context(), name)
	}
	if _, err := os.Stat(root + "/outside.json"); err != nil {
		t.Fatal(err)
	}
}

func TestDirAfterACrash(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openDir(t, path)
	put(t, b, job.Job{ID: "good", Status: job.StatusQueued})
	_ = b.Close()
	for name, content := range map[string]string{
		"jobs/.tmp-1":        `{"id":"half`,
		"audio/.tmp-2":       "half",
		"jobs/broken.json":   `{"id":"broken","sta`,
		"jobs/swapped.json":  `{"id":"good","status":"queued"}`,
		"jobs/strange.json":  `{"id":"strange","status":"paused"}`,
		"jobs/notes.txt":     "not ours",
		"jobs/UPPER-1.json":  "{}",
		"audio/Not-Ours.txt": "not ours",
	} {
		if err := os.WriteFile(filepath.Join(path, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	b = openDir(t, path)
	left, err := b.Jobs.Unfinished(t.Context())
	if err != nil || !slices.Equal(idsOf(left), []string{"good"}) {
		t.Fatalf("Unfinished = %v, %v", idsOf(left), err)
	}
	for _, id := range []string{"broken", "swapped", "strange"} {
		if _, err := b.Jobs.Get(t.Context(), id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(%s) = %v, want ErrNotFound", id, err)
		}
	}
	if keys, _ := b.Audio.Keys(t.Context()); len(keys) != 0 {
		t.Errorf("audio keys = %v", keys)
	}
	if tmp, _ := filepath.Glob(path + "/*/.tmp-*"); len(tmp) != 0 {
		t.Errorf("temporary files stay: %v", tmp)
	}

	// A broken record leaves by the age of its file.
	if gone, err := b.Jobs.DeleteFinished(t.Context(), time.Now().Add(-time.Hour)); err != nil || len(gone) != 0 {
		t.Fatalf("DeleteFinished(an hour ago) = %v, %v", gone, err)
	}
	gone, err := b.Jobs.DeleteFinished(t.Context(), time.Now().Add(time.Hour))
	slices.Sort(gone)
	if err != nil || !slices.Equal(gone, []string{"broken", "strange", "swapped"}) {
		t.Fatalf("DeleteFinished = %v, %v", gone, err)
	}
}

func TestDirErrorsHoldNoPath(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openDir(t, path)
	put(t, b, job.Job{ID: "secretid", Status: job.StatusQueued})
	for _, dir := range []string{path + "/jobs", path + "/audio"} {
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	}
	if os.Getuid() == 0 {
		t.Skip("root ignores the mode")
	}
	ctx := t.Context()
	_, getErr := b.Jobs.Get(ctx, "secretid")
	_, audioErr := read(b, "secretid")
	_, keysErr := b.Audio.Keys(ctx)
	_ = b.Close()
	_, openErr := OpenDir(path)
	_, fileErr := OpenDir(path + "/lock")
	for name, err := range map[string]error{
		"get": getErr, "audio get": audioErr, "keys": keysErr, "open": openErr, "not a directory": fileErr,
		"put": b.Jobs.Put(ctx, job.Job{ID: "secretid"}), "audio put": b.Audio.Put(ctx, "secretid", strings.NewReader("x"), 1),
		"delete": b.Jobs.Delete(ctx, "secretid"),
	} {
		if err == nil || errors.Is(err, ErrNotFound) || strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "secretid") {
			t.Errorf("%s: %v; want an error without a path or an id", name, err)
		}
	}
}

// The worker has the folder mounted: it must stay the same one, and hold no job record.
func TestDirKeepsItsAudioFolder(t *testing.T) {
	path := t.TempDir() + "/data"
	folder := func() os.FileInfo {
		info, err := os.Stat(path + "/audio")
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	b := openDir(t, path)
	first := folder()
	put(t, b, job.Job{ID: "a", Status: job.StatusQueued})
	if err := b.Audio.Put(t.Context(), "a", strings.NewReader("sound"), 5); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(path + "/audio"); len(entries) != 1 || entries[0].Name() != "a" {
		t.Errorf("audio/ holds %v, want the recording only", entries)
	}
	_ = b.Audio.Delete(t.Context(), "a")
	_ = b.Close()
	openDir(t, path)
	if !os.SameFile(first, folder()) {
		t.Error("audio/ was replaced")
	}
}

func TestLink(t *testing.T) {
	b, err := OpenDir(t.TempDir()+"/data", WithWorkerPath("/srv/audio"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	if ref, err := b.Audio.Link(t.Context(), "a1"); err != nil || ref.Path != "/srv/audio/a1" {
		t.Errorf("Link = %+v, %v", ref, err)
	}
	if _, err := b.Audio.Link(t.Context(), "../jobs/a1"); err == nil {
		t.Error("a link outside the folder")
	}
	eachBackend(t, func(t *testing.T, b *Backend) {
		if _, err := b.Audio.Link(t.Context(), "a1"); !errors.Is(err, ErrNoLink) {
			t.Errorf("Link without a shared folder = %v, want ErrNoLink", err)
		}
	})
}

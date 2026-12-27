package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
)

const (
	tmpPrefix  = ".tmp-"
	jobSuffix  = ".json"
	unreadable = "unreadable" // only in the index: a record that cannot be parsed
)

// A name reaches the file system only in this form: a job id also comes from a URL.
var namePattern = regexp.MustCompile(`^[a-z0-9]{1,64}$`)

// DirOption changes a part of OpenDir.
type DirOption func(*dirAudio)

// WithWorkerPath says under which path the worker sees the folder audio/. Without it the
// worker gets no link.
func WithWorkerPath(path string) DirOption { return func(d *dirAudio) { d.workerPath = path } }

// OpenDir keeps jobs and audio in files of one directory:
//
//	lock            held while the backend is open
//	jobs/<id>.json  one record
//	audio/<key>     one recording
//
// The directory belongs to one process on one machine: a second OpenDir fails until the
// first process ends, even if it was killed. A network file system may not keep that
// promise.
//
// The folders are created once and never replaced: a worker in a container has audio/
// mounted and would keep the old one.
func OpenDir(dir string, opts ...DirOption) (*Backend, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, dirError("create", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return nil, dirError("open", err)
	}
	// Not repaired here: the setting may name a directory that others use.
	if info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("data directory: other users have access to it, want mode 700")
	}
	// The descriptor is closed on exec, so a child process does not keep the lock.
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, dirError("open", err)
	}
	b, err := openLocked(dir, lock, opts)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	return b, nil
}

func openLocked(root string, lock *os.File, opts []DirOption) (*Backend, error) {
	err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, errors.New("data directory: another instance is using it")
	}
	if err != nil {
		return nil, dirError("lock", err)
	}
	jobsDir, audioDir := filepath.Join(root, "jobs"), filepath.Join(root, "audio")
	for _, dir := range []string{jobsDir, audioDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, dirError("create", err)
		}
		if err := removeTemporary(dir); err != nil {
			return nil, err
		}
	}
	if err := syncDir(root); err != nil {
		return nil, dirError("sync", err)
	}
	jobs := &dirJobs{dir: jobsDir, max: maxJobs, index: make(map[string]indexEntry)}
	if err := jobs.load(); err != nil {
		return nil, err
	}
	audio := &dirAudio{dir: audioDir}
	for _, opt := range opts {
		opt(audio)
	}
	return &Backend{Jobs: jobs, Audio: audio, close: lock.Close}, nil
}

// dirJobs keeps one file per job. The index holds what listing needs, without the texts.
type dirJobs struct {
	dir   string
	max   int
	mu    sync.Mutex
	index map[string]indexEntry
}

type indexEntry struct {
	status   job.Status
	created  time.Time
	finished time.Time
}

func (e indexEntry) unfinished() bool { return job.Job{Status: e.status}.Unfinished() }

func (d *dirJobs) file(id string) string { return filepath.Join(d.dir, id+jobSuffix) }

// load builds the index. A record that cannot be parsed does not stop the start: it is
// never served or run, and it goes when its file is older than a finished job may be.
func (d *dirJobs) load() error {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return dirError("list", err)
	}
	broken := 0
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), jobSuffix)
		if !ok || !namePattern.MatchString(id) {
			continue
		}
		data, err := os.ReadFile(d.file(id))
		if err != nil {
			return dirError("read", err)
		}
		j, err := parseJob(id, data)
		if err != nil {
			info, err := e.Info()
			if err != nil {
				return dirError("read", err)
			}
			d.index[id] = indexEntry{status: unreadable, finished: info.ModTime()}
			broken++
			continue
		}
		d.index[id] = entryOf(j)
	}
	if broken > 0 {
		slog.Warn("job records that cannot be read", "count", broken)
	}
	return nil
}

func entryOf(j job.Job) indexEntry {
	return indexEntry{status: j.Status, created: j.CreatedAt, finished: j.FinishedAt}
}

// parseJob does not pass on the error of the decoder: it can quote the record.
func parseJob(id string, data []byte) (job.Job, error) {
	var j job.Job
	if json.Unmarshal(data, &j) != nil || j.ID != id {
		return job.Job{}, errors.New("data directory: a job record cannot be read")
	}
	switch j.Status {
	case job.StatusQueued, job.StatusRunning, job.StatusDone, job.StatusFailed:
		return j, nil
	}
	return job.Job{}, errors.New("data directory: a job record has an unknown status")
}

func (d *dirJobs) Put(_ context.Context, j job.Job) error {
	if !namePattern.MatchString(j.ID) {
		return errors.New("data directory: unusable job id")
	}
	data, err := json.Marshal(j)
	if err != nil {
		return errors.New("data directory: the job cannot be encoded")
	}
	if err := writeFile(d.dir, j.ID+jobSuffix, bytes.NewReader(data), int64(len(data))); err != nil {
		return err
	}
	d.mu.Lock()
	d.index[j.ID] = entryOf(j)
	var evicted []string
	for len(d.index)-len(evicted) > d.max {
		id := d.oldestFinished(evicted)
		if id == "" {
			break
		}
		evicted = append(evicted, id)
	}
	d.mu.Unlock()
	for _, id := range evicted {
		_ = d.remove(id) // still indexed after a failure, so it is tried again
	}
	return nil
}

// oldestFinished returns the finished job that ended first. d.mu must be held.
func (d *dirJobs) oldestFinished(except []string) string {
	oldest := ""
	for id, e := range d.index {
		if e.unfinished() || slices.Contains(except, id) {
			continue
		}
		if oldest == "" || e.finished.Before(d.index[oldest].finished) {
			oldest = id
		}
	}
	return oldest
}

func (d *dirJobs) Get(_ context.Context, id string) (job.Job, error) {
	if !namePattern.MatchString(id) {
		return job.Job{}, ErrNotFound
	}
	d.mu.Lock()
	e, ok := d.index[id]
	d.mu.Unlock()
	if !ok || e.status == unreadable {
		return job.Job{}, ErrNotFound
	}
	data, err := readFile(d.file(id))
	if err != nil {
		return job.Job{}, err
	}
	return parseJob(id, []byte(data))
}

func (d *dirJobs) Delete(_ context.Context, id string) error {
	if !namePattern.MatchString(id) {
		return nil
	}
	return d.remove(id)
}

func (d *dirJobs) remove(id string) error {
	if err := removeFile(d.file(id)); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.index, id)
	return nil
}

func (d *dirJobs) Unfinished(ctx context.Context) ([]job.Job, error) {
	ids := d.ids(indexEntry.unfinished)
	out := make([]job.Job, 0, len(ids))
	for _, id := range ids {
		j, err := d.Get(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	slices.SortStableFunc(out, func(a, b job.Job) int { return a.CreatedAt.Compare(b.CreatedAt) })
	return out, nil
}

func (d *dirJobs) DeleteFinished(_ context.Context, before time.Time) ([]string, error) {
	var gone []string
	for _, id := range d.ids(func(e indexEntry) bool { return !e.unfinished() && e.finished.Before(before) }) {
		if err := d.remove(id); err != nil {
			return gone, err
		}
		gone = append(gone, id)
	}
	return gone, nil
}

func (d *dirJobs) ids(match func(indexEntry) bool) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for id, e := range d.index {
		if match(e) {
			out = append(out, id)
		}
	}
	return out
}

// dirAudio keeps one file per recording.
type dirAudio struct {
	dir        string
	workerPath string
}

func (d *dirAudio) Put(_ context.Context, key string, data io.Reader, size int64) error {
	if !namePattern.MatchString(key) {
		return errors.New("data directory: unusable audio key")
	}
	return writeFile(d.dir, key, data, size)
}

func (d *dirAudio) Open(_ context.Context, key string) (io.ReadCloser, error) {
	if !namePattern.MatchString(key) {
		return nil, ErrNotFound
	}
	f, err := os.Open(filepath.Join(d.dir, key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, dirError("read", err)
	}
	return f, nil
}

func (d *dirAudio) Link(_ context.Context, key string) (engine.AudioRef, error) {
	if d.workerPath == "" {
		return engine.AudioRef{}, ErrNoLink
	}
	if !namePattern.MatchString(key) {
		return engine.AudioRef{}, ErrNotFound
	}
	return engine.AudioRef{Path: path.Join(d.workerPath, key)}, nil
}

func (d *dirAudio) Delete(_ context.Context, key string) error {
	if !namePattern.MatchString(key) {
		return nil
	}
	return removeFile(filepath.Join(d.dir, key))
}

func (d *dirAudio) Keys(context.Context) ([]string, error) {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, dirError("list", err)
	}
	var out []string
	for _, e := range entries {
		if namePattern.MatchString(e.Name()) {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// writeFile replaces a file in one step. After it returns, the file survives a killed
// process and a power cut.
func writeFile(dir, name string, data io.Reader, size int64) (err error) {
	f, err := os.CreateTemp(dir, tmpPrefix+"*") // mode 600
	if err != nil {
		return dirError("write", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if err := copyExactly(f, data, size); err != nil {
		return dirError("write", err)
	}
	if err := f.Sync(); err != nil {
		return dirError("sync", err)
	}
	if err := f.Close(); err != nil {
		return dirError("write", err)
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return dirError("write", err)
	}
	if err := syncDir(dir); err != nil {
		return dirError("sync", err)
	}
	return nil
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

func readFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", dirError("read", err)
	}
	return string(data), nil
}

func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return dirError("delete", err)
	}
	return nil
}

// removeTemporary clears what a killed process left half-written.
func removeTemporary(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return dirError("list", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tmpPrefix) {
			if err := removeFile(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// dirError keeps the reason of the system and drops the path: it holds job ids.
func dirError(op string, err error) error {
	var reason syscall.Errno
	if errors.As(err, &reason) {
		return fmt.Errorf("data directory: %s: %w", op, reason)
	}
	return fmt.Errorf("data directory: %s failed", op)
}

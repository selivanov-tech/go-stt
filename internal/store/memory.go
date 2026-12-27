package store

import (
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
)

// Memory keeps job records until the process ends or they are evicted.
type Memory struct {
	mu    sync.RWMutex
	jobs  map[string]job.Job
	order []string // the oldest first
	max   int
}

func NewMemory() *Memory { return NewMemoryWithCap(maxJobs) }

// NewMemoryWithCap bounds the store to max jobs, evicting the oldest first. A job that
// still has work to do is never evicted. max <= 0 means unbounded.
func NewMemoryWithCap(max int) *Memory {
	return &Memory{jobs: make(map[string]job.Job), max: max}
}

func (m *Memory) Put(_ context.Context, j job.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.jobs[j.ID]; !exists {
		m.order = append(m.order, j.ID)
	}
	m.jobs[j.ID] = j
	for m.max > 0 && len(m.order) > m.max {
		i := slices.IndexFunc(m.order, func(id string) bool { return !m.jobs[id].Unfinished() })
		if i < 0 {
			break
		}
		delete(m.jobs, m.order[i])
		m.order = slices.Delete(m.order, i, i+1)
	}
	return nil
}

func (m *Memory) Get(_ context.Context, id string) (job.Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	j, ok := m.jobs[id]
	if !ok {
		return job.Job{}, ErrNotFound
	}
	return j, nil
}

func (m *Memory) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remove(func(j job.Job) bool { return j.ID == id })
	return nil
}

func (m *Memory) Unfinished(context.Context) ([]job.Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []job.Job
	for _, id := range m.order {
		if j := m.jobs[id]; j.Unfinished() {
			out = append(out, j)
		}
	}
	return out, nil
}

func (m *Memory) DeleteFinished(_ context.Context, before time.Time) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.remove(func(j job.Job) bool { return !j.Unfinished() && j.FinishedAt.Before(before) }), nil
}

// remove deletes the matching records and returns their ids. m.mu must be held.
func (m *Memory) remove(match func(job.Job) bool) []string {
	var gone []string
	m.order = slices.DeleteFunc(m.order, func(id string) bool {
		if !match(m.jobs[id]) {
			return false
		}
		delete(m.jobs, id)
		gone = append(gone, id)
		return true
	})
	return gone
}

// MemoryAudio keeps recordings until they are deleted.
type MemoryAudio struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewMemoryAudio() *MemoryAudio { return &MemoryAudio{data: make(map[string]string)} }

func (m *MemoryAudio) Put(_ context.Context, key string, data io.Reader, size int64) error {
	var b strings.Builder
	b.Grow(int(size))
	if err := copyExactly(&b, data, size); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = b.String()
	return nil
}

func (m *MemoryAudio) Open(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.data[key]
	if !ok {
		return nil, ErrNotFound
	}
	return io.NopCloser(strings.NewReader(data)), nil
}

func (m *MemoryAudio) Link(context.Context, string) (engine.AudioRef, error) {
	return engine.AudioRef{}, ErrNoLink
}

// copyExactly fails when data is shorter or longer than size.
func copyExactly(to io.Writer, data io.Reader, size int64) error {
	n, err := io.Copy(to, io.LimitReader(data, size+1))
	if err == nil && n != size {
		err = errors.New("the recording has another size than announced")
	}
	return err
}

func (m *MemoryAudio) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

func (m *MemoryAudio) Keys(context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Collect(maps.Keys(m.data)), nil
}

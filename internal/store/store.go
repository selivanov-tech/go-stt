// Package store keeps jobs and their audio behind two ports. The adapters here are
// memory and one directory; S3 and Postgres fit the same ports.
//
// No error of this package holds a path, a key or stored data, so it is safe to log.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
)

// ErrNotFound is returned by Get and Open.
var ErrNotFound = errors.New("not found")

// ErrNoLink is returned by Link when the worker cannot reach the store by itself.
var ErrNoLink = errors.New("the worker cannot read this store")

// maxJobs bounds the records of an adapter; the oldest finished ones go first.
const maxJobs = 10000

// Jobs keeps job records. A record has one writer at a time.
type Jobs interface {
	// Put writes the whole record. A reader sees the old one or the new one.
	Put(ctx context.Context, j job.Job) error
	Get(ctx context.Context, id string) (job.Job, error)
	// Delete removes a record; a missing one is not an error.
	Delete(ctx context.Context, id string) error
	// Unfinished lists the queued and running jobs, the oldest first.
	Unfinished(ctx context.Context) ([]job.Job, error)
	// DeleteFinished removes the jobs that finished before a moment and returns their ids.
	DeleteFinished(ctx context.Context, before time.Time) ([]string, error)
}

// Audio keeps recordings under keys. The data is opaque.
type Audio interface {
	// Put stores exactly size bytes of data, or nothing. The size is known before the
	// first byte, as an upload to S3 needs it.
	Put(ctx context.Context, key string, data io.Reader, size int64) error
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// Link says where the worker reads the recording itself: a path or a URL. Without
	// such a place it returns ErrNoLink, and the recording goes inside the request.
	Link(ctx context.Context, key string) (engine.AudioRef, error)
	// Delete removes a recording; a missing one is not an error.
	Delete(ctx context.Context, key string) error
	Keys(ctx context.Context) ([]string, error)
}

// Backend is a matching pair of adapters.
type Backend struct {
	Jobs  Jobs
	Audio Audio
	close func() error
}

// Close gives up what the backend holds. Nothing may use the ports after it.
func (b *Backend) Close() error {
	if b.close == nil {
		return nil
	}
	return b.close()
}

// Build selects a backend that needs no settings; the directory has OpenDir.
// sqlite/postgres are stubs until their adapters land.
func Build(kind string) (*Backend, error) {
	switch kind {
	case "", "memory":
		return &Backend{Jobs: NewMemory(), Audio: NewMemoryAudio()}, nil
	case "sqlite", "postgres":
		return nil, fmt.Errorf("store %q is not implemented yet", kind)
	default:
		return nil, fmt.Errorf("unknown store %q (use memory|dir)", kind)
	}
}

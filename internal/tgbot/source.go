package tgbot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const downloadTimeout = 3 * time.Minute

// sound is a file from Telegram, open for reading. It is streamed and never held in
// memory whole.
type sound struct {
	size   int64
	body   io.ReadCloser
	op     string // names the source in errors
	failed atomic.Pointer[callError]
}

func (s *sound) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		ce := transportError(s.op, err)
		s.failed.Store(ce)
		return n, ce
	}
	return n, err
}

func (s *sound) Close() error { return s.body.Close() }

var errFileTooBig = &callError{op: "telegram getFile", kind: kindHTTP, code: http.StatusRequestEntityTooLarge, tooBig: true}

// open gets a file ready for reading. A local server answers getFile when it has the
// whole file on its disk; the cloud only says where to download it.
func (t *telegram) open(ctx context.Context, fileID string, limit int64) (*sound, error) {
	file, err := t.getFile(ctx, fileID)
	if err != nil {
		return nil, err
	}
	if t.files == "" {
		if file.Size > limit {
			return nil, errFileTooBig
		}
		return t.download(ctx, file, limit)
	}
	s, err := t.openLocal(file.Path, limit)
	if ce := asCallError(err); ce != nil && ce.kind == kindFile {
		// The server cleans its disk by itself. It fetches a file that is gone once more.
		if file, err = t.getFile(ctx, fileID); err != nil {
			return nil, err
		}
		s, err = t.openLocal(file.Path, limit)
	}
	return s, err
}

func (t *telegram) download(ctx context.Context, file remoteFile, limit int64) (*sound, error) {
	const op = "telegram download"
	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	endpoint := t.base + "/file/bot" + t.token.reveal() + "/" + (&url.URL{Path: file.Path}).EscapedPath()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		cancel()
		return nil, transportError(op, err)
	}
	resp, err := t.client.Do(req) //nolint:bodyclose // closed below or by the reader of the sound
	if err != nil {
		cancel()
		return nil, transportError(op, err)
	}
	body := closer{resp.Body, func() error { cancel(); return resp.Body.Close() }}
	size := resp.ContentLength
	switch {
	case resp.StatusCode != http.StatusOK:
		_ = body.Close()
		return nil, &callError{op: op, kind: kindHTTP, code: resp.StatusCode}
	case size > limit:
		_ = body.Close()
		return nil, errFileTooBig
	case size < 0:
		// go-stt wants to know the length first. Telegram always gives it, so this is not
		// worth more than a buffer; limit is 20 MB here.
		defer func() { _ = body.Close() }()
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil {
			return nil, transportError(op, err)
		}
		if int64(len(data)) > limit {
			return nil, errFileTooBig
		}
		return &sound{size: int64(len(data)), body: io.NopCloser(bytes.NewReader(data)), op: op}, nil
	}
	return &sound{size: size, body: body, op: op}, nil
}

type closer struct {
	io.Reader
	close func() error
}

func (c closer) Close() error { return c.close() }

// localName turns a path from the local server into a name under t.files. The server
// keeps the files of a bot in a directory named by its token, where some systems need
// "~" for ":". Nothing outside that directory is opened or removed.
func (t *telegram) localName(path string) (string, bool) {
	name, err := filepath.Rel(t.files, path)
	if err != nil || !filepath.IsLocal(name) {
		return "", false
	}
	dir, rest, _ := strings.Cut(filepath.ToSlash(name), "/")
	return name, rest != "" && (dir == t.token.reveal() || dir == t.altDir())
}

func (t *telegram) altDir() string { return strings.ReplaceAll(t.token.reveal(), ":", "~") }

// openLocal opens a file of the local server. Its path holds the token, so no error of
// the file system leaves this function.
func (t *telegram) openLocal(path string, limit int64) (*sound, error) {
	const op = "telegram file"
	name, ok := t.localName(path)
	if !ok {
		return nil, &callError{op: op, kind: kindPath}
	}
	root, err := os.OpenRoot(t.files) // also keeps symbolic links inside
	if err != nil {
		return nil, &callError{op: op, kind: kindFile}
	}
	defer func() { _ = root.Close() }()
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, &callError{op: op, kind: kindFile}
	}
	if info.Size() > limit {
		_ = root.Remove(name)
		return nil, errFileTooBig
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, &callError{op: op, kind: kindFile}
	}
	return &sound{size: info.Size(), body: &localFile{File: f, t: t, name: name}, op: op}, nil
}

type localFile struct {
	*os.File
	t    *telegram
	name string
}

// remove deletes the copy on the disk of the local server; the cloud has none to delete.
// It reports whether nothing is left.
func (s *sound) remove() bool {
	f, ok := s.body.(*localFile)
	if !ok {
		return true
	}
	root, err := os.OpenRoot(f.t.files)
	if err != nil {
		return false
	}
	defer func() { _ = root.Close() }()
	err = root.Remove(f.name)
	return err == nil || errors.Is(err, fs.ErrNotExist)
}

// leftoverAge is how old a file of the local server must be to be cleared away. The bot
// removes a file as soon as it is read, so an older one was left by a crash.
const leftoverAge = time.Hour

// mediaDirs are the directories in which the server keeps what a bot asked for. The
// server can keep its database next to them, so nothing else is touched.
var mediaDirs = []string{"voice", "music", "videos", "video_notes", "documents", "temp"}

// sweep removes files that were left on the disk of the local server.
func (t *telegram) sweep(now time.Time) (removed, failed int) {
	if t.files == "" {
		return 0, 0
	}
	root, err := os.OpenRoot(t.files)
	if err != nil {
		return 0, 1
	}
	defer func() { _ = root.Close() }()
	for _, bot := range []string{t.token.reveal(), t.altDir()} {
		for _, dir := range mediaDirs {
			_ = fs.WalkDir(root.FS(), bot+"/"+dir, func(name string, d fs.DirEntry, err error) error {
				if err != nil || !d.Type().IsRegular() {
					return nil // mostly a directory the server has not made yet
				}
				info, err := d.Info()
				if err != nil || now.Sub(info.ModTime()) < leftoverAge {
					return nil
				}
				if root.Remove(name) == nil {
					removed++
				} else {
					failed++
				}
				return nil
			})
		}
	}
	return removed, failed
}

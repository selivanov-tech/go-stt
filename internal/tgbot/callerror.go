package tgbot

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

type errKind string

const (
	kindTimeout    errKind = "timeout"
	kindCanceled   errKind = "canceled"
	kindConnection errKind = "connection"
	kindHTTP       errKind = "http"
	kindDecode     errKind = "decode"
)

// callError is the only error the HTTP helpers return for a failed call. It has no
// Unwrap on purpose: *url.Error prints the request URL, and a Bot API URL contains
// the token. Remote error texts are left out too.
type callError struct {
	op         string // "telegram getFile", "stt submit"
	kind       errKind
	code       int           // HTTP status, for kindHTTP
	retryAfter time.Duration // what a 429 or 503 asked for
	tooBig     bool          // Telegram refused the file for its size
}

func (e *callError) Error() string {
	if e.kind == kindHTTP {
		return fmt.Sprintf("%s: http %d", e.op, e.code)
	}
	return fmt.Sprintf("%s: %s", e.op, e.kind)
}

func (e *callError) retryable() bool {
	switch e.kind {
	case kindTimeout, kindConnection, kindDecode:
		return true
	case kindHTTP:
		return e.code == http.StatusTooManyRequests || e.code >= 500
	default:
		return false
	}
}

// transportError reduces any error from net/http to its class.
func transportError(op string, err error) *callError {
	kind := kindConnection
	var ne net.Error
	switch {
	case errors.Is(err, context.Canceled):
		kind = kindCanceled
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		kind = kindTimeout
	}
	return &callError{op: op, kind: kind}
}

func asCallError(err error) *callError {
	var ce *callError
	if errors.As(err, &ce) {
		return ce
	}
	return nil
}

func isRetryable(err error) bool {
	ce := asCallError(err)
	return ce != nil && ce.retryable()
}

// maxRetryAfter bounds the wait Telegram may ask for: one chat over its limit must not
// hold back the confirmation of everybody's updates for hours.
const maxRetryAfter = 5 * time.Minute

// retry runs fn up to attempts times while its error is worth retrying.
func retry(ctx context.Context, attempts int, base time.Duration, fn func() error) error {
	for i := 1; ; i++ {
		err := fn()
		if err == nil || i == attempts || !isRetryable(err) {
			return err
		}
		wait := base << (i - 1)
		if ra := asCallError(err).retryAfter; ra > maxRetryAfter {
			return err
		} else if ra > 0 {
			wait = ra
		}
		if !sleep(ctx, wait) {
			return err
		}
	}
}

// sleep waits for d and reports whether ctx is still alive.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// newHTTPClient never follows redirects: Go would put the previous URL, token
// included, into the Referer header of the next request.
func newHTTPClient(useProxy bool) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if !useProxy {
		tr.Proxy = nil
	}
	return &http.Client{
		Transport:     tr,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

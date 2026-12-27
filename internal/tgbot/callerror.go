package tgbot

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

type errKind string

const (
	kindTimeout    errKind = "timeout"
	kindCanceled   errKind = "canceled"
	kindConnection errKind = "connection"
	kindHTTP       errKind = "http"
	kindDecode     errKind = "decode"
	kindFile       errKind = "cannot read the file"
	kindPath       errKind = "path outside the files of this bot"
	kindAddress    errKind = "public address refused"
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
	connected  bool          // there was a connection, so the request may have arrived
	unsure     bool          // the message may be in the chat: a repeat can be a copy
}

func (e *callError) Error() string {
	if e.kind == kindHTTP {
		return fmt.Sprintf("%s: http %d", e.op, e.code)
	}
	return fmt.Sprintf("%s: %s", e.op, e.kind)
}

func (e *callError) retryable() bool {
	switch e.kind {
	case kindTimeout, kindConnection, kindDecode, kindFile:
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
	case errors.Is(err, errPublicAddress):
		kind = kindAddress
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

// isPermanent reports whether the other side answered and will not change its mind.
func isPermanent(err error) bool {
	ce := asCallError(err)
	return ce != nil && ce.kind == kindHTTP && !ce.retryable()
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

var errPublicAddress = errors.New("public address")

// newLocalHTTPClient connects only to this machine and to private networks. The check
// sees the address of the connection itself, after DNS, so neither a mistake in the
// setting nor a wrong DNS answer sends the bot token to somebody else's server.
func newLocalHTTPClient() *http.Client {
	c := newHTTPClient(false)
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if ip := ap.Addr().Unmap(); err != nil || (!ip.IsLoopback() && !ip.IsPrivate()) {
			return errPublicAddress
		}
		return nil
	}}
	c.Transport.(*http.Transport).DialContext = dialer.DialContext
	return c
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

package engine

import (
	"context"
	"errors"
	"net"
)

// CallError is a call that ended without a whole answer of the worker.
type CallError struct{ Err error }

func (e *CallError) Error() string { return "worker call failed: " + e.Err.Error() }
func (e *CallError) Unwrap() error { return e.Err }

// Unreachable says that no connection was made: the worker never saw the audio.
func Unreachable(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial" && !errors.Is(err, context.Canceled)
}

// Lost says that the connection broke after it was made, as when the worker dies. A
// call that ran out of time or was cancelled is not lost.
func Lost(err error) bool {
	var call *CallError
	var timeout net.Error
	return errors.As(err, &call) && !Unreachable(err) && !errors.Is(err, context.Canceled) &&
		(!errors.As(err, &timeout) || !timeout.Timeout())
}

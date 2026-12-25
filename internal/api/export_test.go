package api

import (
	"testing"
	"time"
)

// SetTimeouts shortens the body and answer deadlines for one test. Call it before the
// server starts: cleanups run in reverse, so the values return after the server stops.
func SetTimeouts(t *testing.T, read, write time.Duration) {
	oldRead, oldWrite := bodyReadTimeout, responseWriteTimeout
	t.Cleanup(func() { bodyReadTimeout, responseWriteTimeout = oldRead, oldWrite })
	bodyReadTimeout, responseWriteTimeout = read, write
}

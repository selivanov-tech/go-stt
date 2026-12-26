package api

import (
	"testing"
	"time"
)

// SetPatience shortens the waits for a worker that is down and for a store that fails.
// Like SetTimeouts, call it before the server starts.
func SetPatience(t *testing.T, worker, pause time.Duration) {
	oldWorker, oldRetry, oldStorage := workerPatience, workerRetryPause, storageRetryPause
	t.Cleanup(func() { workerPatience, workerRetryPause, storageRetryPause = oldWorker, oldRetry, oldStorage })
	workerPatience, workerRetryPause, storageRetryPause = worker, pause, pause
}

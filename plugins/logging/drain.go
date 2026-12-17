package logging

import (
	"context"
	"errors"

	"github.com/maximhq/bifrost/framework/logstore"
)

// releaseUsageClaim ends a parked row's hold on its request's usage claim. It is safe to call more than once.
func releaseUsageClaim(row *logstore.Log) {
	if row == nil || row.UsageClaim == nil {
		return
	}
	claim := row.UsageClaim
	row.UsageClaim = nil
	claim.Unpark()
}

// FlushWrites returns once every entry queued before the call has been written
// to the log store. A governance usage sync calls it after a freeze drained the
// tickets, when every charged request has queued its row. It queues a marker (writeQueueEntry.flushed) behind
// them; the batch writer flushes as soon as it holds the marker, instead of waiting for its interval, and
// closes the marker's channel once that batch is written.
// It fails when the plugin shuts down first, since Cleanup's drain does not answer the marker, and when the
// batch writer has stopped, as it does once the context given to Init ends.
func (p *LoggerPlugin) FlushWrites(ctx context.Context) (err error) {
	if p.closed.Load() {
		return errLoggingPluginClosed
	}
	defer func() {
		// Cleanup can close writeQueue between the check above and the send, as sendLogToQueue also allows for.
		if recover() != nil {
			err = errLoggingPluginClosed
		}
	}()
	flushed := make(chan struct{})
	select {
	case p.writeQueue <- &writeQueueEntry{flushed: flushed}:
	case <-p.done:
		return errLoggingPluginClosed
	case <-p.batchWriterDone:
		return errLoggingPluginClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-flushed:
		return nil
	case <-p.done:
		return errLoggingPluginClosed
	case <-p.batchWriterDone:
		return errLoggingPluginClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// errLoggingPluginClosed is what FlushWrites returns once Cleanup has begun or the batch writer has stopped.
var errLoggingPluginClosed = errors.New("logging plugin is closed")

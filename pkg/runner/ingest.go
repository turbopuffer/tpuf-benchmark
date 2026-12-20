package runner

import (
	"context"
	"sync"
	"time"
)

// Ingestion counts acknowledged rows once, even after a retry. An ambiguous
// network failure may have applied a write without an acknowledgement.
type Ingestion struct {
	Documents    int           `json:"acknowledged_documents"`
	Batches      int           `json:"acknowledged_batches"`
	Attempts     int           `json:"write_attempts"`
	Retries      int           `json:"retries"`
	Throttled    int           `json:"http_429"`
	ServerErrors int           `json:"http_5xx"`
	NoResponse   int           `json:"no_response"`
	Failure      *WriteFailure `json:"failure,omitempty"`
}

// Only ordinal positions and bounded diagnostic fields may leave the worker.
type WriteFailure struct {
	Namespace int    `json:"namespace_number"`
	Batch     int    `json:"batch_number"`
	Rows      int    `json:"batch_documents"`
	Attempt   int    `json:"attempt"`
	HTTP      int    `json:"http_status"`
	Kind      string `json:"kind"`
}

// Record updates a caller-owned ingestion summary. Serialize it with
// snapshots so progress reporting can span several namespaces.
func (i *Ingestion) Record(ctx context.Context, batch WriteFailure, retry bool) {
	if batch.Attempt > 0 {
		i.Attempts++
		if batch.Attempt > 1 {
			i.Retries++
		}
		switch {
		case batch.HTTP == 200:
			i.Documents += batch.Rows
			i.Batches++
			return
		case batch.HTTP == 429:
			i.Throttled++
		case batch.HTTP >= 500:
			i.ServerErrors++
		case batch.HTTP == 0:
			i.NoResponse++
		}
	}
	if retry || i.Failure != nil {
		return
	}
	switch {
	case batch.HTTP != 0:
		batch.Kind = "http"
	case ctx.Err() == context.DeadlineExceeded:
		batch.Kind = "deadline"
	case ctx.Err() == context.Canceled:
		batch.Kind = "canceled"
	case batch.Kind == "":
		batch.Kind = "no_response"
	}
	i.Failure = &batch
}

// Upload describes one namespace. The first batch establishes ownership
// before any parallel writes start. A failure stops the sibling writers.
type Upload struct {
	Namespace, Documents, BatchSize int
	Workers, Attempts               int
}

// WriteBatch sends one prepared batch. The same rows are retried on
// throttling, transient server errors, and missing responses.
type WriteBatch func(context.Context) (status int, timedOut bool)

// Run calls prepare once per batch with a one-based document ID. Returning
// nil indicates that the source could not supply a vector. record may run
// concurrently and receives each attempt, including terminal failures.
func (u Upload) Run(ctx context.Context, prepare func(first, rows int) WriteBatch, record func(context.Context, WriteFailure, bool)) (created, complete bool) {
	if u.Documents <= 0 || u.BatchSize <= 0 || u.Workers <= 0 || u.Attempts <= 0 {
		return false, false
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	batch, workers := u.BatchSize, u.Workers
	send := func(start int) bool {
		pos := WriteFailure{Namespace: u.Namespace, Batch: start/batch + 1, Rows: min(batch, u.Documents-start)}
		if ctx.Err() != nil {
			record(ctx, pos, false)
			return false
		}
		write := prepare(start+1, pos.Rows)
		if write == nil {
			pos.Kind = "embedding_read"
			record(ctx, pos, false)
			return false
		}
		for attempt := 1; ; attempt++ {
			if ctx.Err() != nil {
				record(ctx, pos, false)
				return false
			}
			status, timedOut := write(ctx)
			event := pos
			event.Attempt, event.HTTP = attempt, status
			if timedOut {
				event.Kind = "timeout"
			}
			retry := attempt < u.Attempts && ctx.Err() == nil && (status == 429 || status == 0 || status >= 500)
			record(ctx, event, retry)
			if !retry {
				return status == 200
			}
			if !waitUntil(ctx, time.Now().Add(time.Second<<(attempt-1))) {
				record(ctx, pos, false)
				return false
			}
		}
	}
	if !send(0) {
		return false, false
	}
	var group sync.WaitGroup
	for i := 1; i <= workers; i++ {
		group.Go(func() {
			for j := i * batch; j < u.Documents; j += workers * batch {
				if !send(j) {
					cancel()
					return
				}
			}
		})
	}
	group.Wait()
	return true, ctx.Err() == nil
}

package runner

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := Upload{Namespace: 2, Documents: 11, BatchSize: 3, Workers: 2, Attempts: 2}
		var mu sync.Mutex
		var stats Ingestion
		var firstDone atomic.Bool
		var prepared [11]atomic.Int32
		created, complete := u.Run(t.Context(), func(first, rows int) WriteBatch {
			if first != 1 && !firstDone.Load() {
				t.Error("parallel writes before first batch succeeded")
			}
			for i := range rows {
				prepared[first-1+i].Add(1)
			}
			tried := false
			return func(context.Context) (int, bool) {
				if first == 1 {
					if !tried {
						tried = true
						return 429, false
					}
					firstDone.Store(true)
				}
				return 200, false
			}
		}, func(ctx context.Context, b WriteFailure, retry bool) {
			mu.Lock()
			defer mu.Unlock()
			stats.Record(ctx, b, retry)
		})
		if !created || !complete || stats.Documents != 11 || stats.Batches != 4 || stats.Attempts != 5 || stats.Throttled != 1 || stats.Retries != 1 || stats.Failure != nil {
			t.Fatal(stats)
		}
		for i := range prepared {
			if prepared[i].Load() != 1 {
				t.Fatalf("document %d prepared %d times", i+1, prepared[i].Load())
			}
		}
	})
}

func TestCancelBetweenBatches(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	u := Upload{Documents: 5, BatchSize: 2, Workers: 1, Attempts: 1}
	var stats Ingestion
	created, complete := u.Run(ctx, func(first, rows int) WriteBatch {
		return func(context.Context) (int, bool) {
			cancel()
			return 200, false
		}
	}, stats.Record)
	if !created || complete || stats.Documents != 2 || stats.Attempts != 1 ||
		stats.Failure == nil || stats.Failure.Kind != "canceled" || stats.Failure.Batch != 2 {
		t.Fatalf("created %v, complete %v, stats %+v", created, complete, stats)
	}
}

package runner

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestUploadBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sizes := []int{0, 2, 4, 9, 9}
		var active, peak atomic.Int32
		var offsets []int
		received := make([]atomic.Int32, len(sizes))
		next := func(ctx context.Context, offset int) (Batch, error) {
			offsets = append(offsets, offset)
			write := func(ctx context.Context, ns, rows int) error {
				if want := min(4, sizes[ns]-offset); want != rows || rows <= 0 {
					t.Errorf("namespace %d offset %d: got %d rows, want %d", ns, offset, rows, want)
				}
				received[ns].Add(int32(rows))
				if n := active.Add(1); n == 2 {
					peak.Store(n)
				} else if n > 2 {
					t.Errorf("%d concurrent writes", n)
				}
				time.Sleep(time.Millisecond)
				active.Add(-1)
				return nil
			}
			return Batch{Rows: 4, Write: write}, nil
		}
		dispatched, err := UploadBatches(t.Context(), sizes, 2, next)
		if err != nil || dispatched != 24 {
			t.Fatal(dispatched, err)
		}
		if !slices.Equal(offsets, []int{0, 4, 8}) || peak.Load() != 2 {
			t.Fatal(offsets, peak.Load())
		}
		for i, want := range sizes {
			if got := received[i].Load(); int(got) != want {
				t.Errorf("namespace %d: got %d rows, want %d", i, got, want)
			}
		}
	})
}

func TestUploadBatchesStopsAndDrains(t *testing.T) {
	for _, sourceFailure := range []bool{true, false} {
		stop := errors.New("upload failed")
		started := make(chan struct{})
		var drained atomic.Bool
		next := func(ctx context.Context, offset int) (Batch, error) {
			if offset == 1 {
				<-started
				if sourceFailure {
					return Batch{}, stop
				}
			}
			write := func(ctx context.Context, ns, rows int) error {
				switch offset {
				case 0:
					close(started)
					<-ctx.Done()
					drained.Store(true)
					return ctx.Err()
				case 1:
					return stop
				default:
					t.Error("write started after failure")
					return nil
				}
			}
			return Batch{Rows: 1, Write: write}, nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, err := UploadBatches(ctx, []int{3}, 2, next)
		cancel()
		if !errors.Is(err, stop) || !drained.Load() {
			t.Fatalf("source failure %v: %v (drained %v)", sourceFailure, err, drained.Load())
		}
	}
}

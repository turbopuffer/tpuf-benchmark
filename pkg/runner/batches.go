package runner

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// Batch is a block of rows shared across namespaces. Write sends the first
// rows of the block to the zero-based namespace. Calls can overlap, including
// across blocks, so any shared buffers must remain immutable.
type Batch struct {
	Rows  int
	Write func(ctx context.Context, namespace, rows int) error
}

// UploadBatches fills namespaces of ascending sizes with at most workers
// writes in flight. It calls next serially with the zero-based row offset.
// Each writer owns its retry policy. A source or write error cancels sibling
// work and is returned after all started writes finish. The count covers
// rows dispatched across namespaces, including writes that later failed.
func UploadBatches(
	ctx context.Context,
	sizes []int,
	workers int,
	next func(context.Context, int) (Batch, error),
) (int, error) {
	if workers <= 0 || next == nil {
		return 0, errors.New("batch upload requires workers and a source")
	}
	if !slices.IsSorted(sizes) || len(sizes) > 0 && sizes[0] < 0 {
		return 0, errors.New("namespace sizes must be nonnegative and sorted")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var writers sync.WaitGroup
	slots := make(chan struct{}, workers)
	first, dispatched := 0, 0
upload:
	for offset := 0; ctx.Err() == nil; {
		// Smaller namespaces finish first. Skip them on all later blocks.
		for first < len(sizes) && sizes[first] <= offset {
			first++
		}
		if first == len(sizes) {
			break
		}
		batch, err := next(ctx, offset)
		if err != nil {
			cancel(err)
			break
		}
		if batch.Rows <= 0 || batch.Write == nil {
			cancel(errors.New("invalid upload batch"))
			break
		}
		for i := first; i < len(sizes); i++ {
			select {
			case <-ctx.Done():
				break upload
			case slots <- struct{}{}:
			}
			if ctx.Err() != nil {
				break upload
			}
			rows := min(batch.Rows, sizes[i]-offset)
			dispatched += rows
			writers.Go(func() {
				defer func() { <-slots }()
				if err := batch.Write(ctx, i, rows); err != nil {
					cancel(err)
				}
			})
		}
		offset += min(batch.Rows, sizes[len(sizes)-1]-offset)
	}
	writers.Wait()
	return dispatched, context.Cause(ctx)
}

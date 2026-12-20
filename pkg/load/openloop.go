// Package load schedules fixed-rate reads and updates independently of
// completion times. It has no client, dataset, or reporting dependencies.
package load

import (
	"context"
	"sync"
	"time"
)

// Step runs for a whole number of seconds. Callers must supply positive
// Seconds, QueriesPerSecond and Workers, and nonnegative UpdatesPerSecond.
type Step struct {
	Seconds          int
	QueriesPerSecond int
	UpdatesPerSecond int
	Workers          int
}

// Arrival identifies a scheduled request even when earlier requests were
// skipped. Measure end-to-end latency from Due, including dispatch delay.
type Arrival struct {
	Sequence int // zero-based within the read or update stream
	Update   bool
	Start    time.Time
	Due      time.Time
}

func (s Step) arrivals(start time.Time, yield func(Arrival, int) bool) {
	q, u := s.QueriesPerSecond, s.UpdatesPerSecond
	reads, writes := 0, 0
	for reads < q*s.Seconds || writes < u*s.Seconds {
		// Merge two absolute timelines. A read wins a tie.
		update := u > 0 && int64(writes)*int64(q) < int64(reads)*int64(u)
		seq, rate := reads, q
		if update {
			seq, rate = writes, u
			writes++
		} else {
			reads++
		}
		due := start.Add(time.Second * time.Duration(seq) / time.Duration(rate))
		if !yield(Arrival{Sequence: seq, Update: update, Start: start, Due: due}, rate) {
			return
		}
	}
}

func waitUntil(ctx context.Context, deadline time.Time) bool {
	if delay := time.Until(deadline); delay > 0 {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
	}
	return ctx.Err() == nil
}

// Run calls send concurrently, with no queue. An arrival is skipped when
// all workers are busy or dispatch is over one interval late (5 ms grace at
// high rates). Count skips as scheduled minus sent, separately per stream.
// Run drains active work on cancellation. Elapsed includes that drain.
func (s Step) Run(ctx context.Context, send func(Arrival)) (start time.Time, elapsed time.Duration) {
	if s.Seconds <= 0 || s.QueriesPerSecond <= 0 || s.UpdatesPerSecond < 0 || s.Workers <= 0 {
		panic("invalid load step")
	}
	slots := make(chan struct{}, s.Workers)
	var wg sync.WaitGroup
	start = time.Now()
	s.arrivals(start, func(a Arrival, rate int) bool {
		if !waitUntil(ctx, a.Due) {
			return false
		}
		if time.Since(a.Due) > max(5*time.Millisecond, time.Second/time.Duration(rate)) {
			return true
		}
		select {
		case slots <- struct{}{}:
		default:
			return true
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			send(a)
		}()
		return true
	})
	wg.Wait()
	waitUntil(ctx, start.Add(time.Second*time.Duration(s.Seconds)))
	return start, time.Since(start)
}

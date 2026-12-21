// Package runner drives benchmark workloads independently of the client,
// request format, and reporting destination.
package runner

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

// Schedule offers two independent request streams sharing one concurrency
// limit. Rates are requests per second, so a batched writer divides its
// document rate by the batch size. Only whole requests are scheduled.
type Schedule struct {
	Duration         time.Duration
	QueriesPerSecond float64
	UpdatesPerSecond float64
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

type RunStats struct {
	Start         time.Time
	Elapsed       time.Duration
	Planned, Sent int
	SkippedLate   int // dispatch missed its deadline
	SkippedBusy   int // all worker slots were in use
}

func (s Schedule) counts() (int, int) {
	// Dividing a document rate by a batch size can leave an exact count
	// one floating-point step below an integer (e.g. 49 * (1/49)).
	// Correct that boundary without rounding fractional batches up.
	whole := func(rate float64) int {
		n := s.Duration.Seconds() * rate
		if n != math.Trunc(n) {
			n = math.Nextafter(n, math.Inf(1))
		}
		return int(n)
	}
	return whole(s.QueriesPerSecond), whole(s.UpdatesPerSecond)
}

func (s Schedule) arrivals(start time.Time, yield func(Arrival, time.Duration) bool) {
	q, u := s.QueriesPerSecond, s.UpdatesPerSecond
	nq, nu := s.counts()
	reads, writes := 0, 0
	for reads < nq || writes < nu {
		// Merge two absolute timelines. A read wins a tie.
		update := reads == nq || writes < nu && float64(writes)*q < float64(reads)*u
		seq, rate := reads, q
		if update {
			seq, rate = writes, u
			writes++
		} else {
			reads++
		}
		due := start.Add(time.Duration(float64(seq) * float64(time.Second) / rate))
		if !yield(Arrival{Sequence: seq, Update: update, Start: start, Due: due}, time.Duration(float64(time.Second)/rate)) {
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

// Classify a skip once. A late arrival does not compete for a worker.
func (s *RunStats) admit(delay, interval time.Duration, slots chan<- struct{}) bool {
	if delay > max(5*time.Millisecond, interval) {
		s.SkippedLate++
		return false
	}
	select {
	case slots <- struct{}{}:
		s.Sent++
		return true
	default:
		s.SkippedBusy++
		return false
	}
}

// Run measures a single workload. Requests may overlap. Returning an error
// stops the workload, while an unsuccessful Sample alone allows it to continue.
// The runner fills in Write, Client and Finished before delivering each sample
// to record. Calls to record are serialized and excluded from request latency.
// Busy or late arrivals are skipped. Elapsed includes draining started requests.
func Run(
	ctx context.Context,
	s Schedule,
	request func(context.Context, Arrival) (Sample, error),
	record func(Sample) error,
) (RunStats, error) {
	if request == nil || record == nil {
		return RunStats{}, errors.New("missing request or sample callback")
	}
	q, u := s.QueriesPerSecond, s.UpdatesPerSecond
	if s.Duration <= 0 || s.Workers <= 0 || !(q >= 0 && u >= 0) || !(s.Duration.Seconds()*(q+u) < math.MaxInt) {
		return RunStats{}, errors.New("invalid load schedule")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	slots := make(chan struct{}, s.Workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	reads, writes := s.counts()
	stats := RunStats{Start: time.Now(), Planned: reads + writes}
	s.arrivals(stats.Start, func(a Arrival, interval time.Duration) bool {
		if !waitUntil(ctx, a.Due) {
			return false
		}
		if !stats.admit(time.Since(a.Due), interval, slots) {
			return true
		}
		wg.Go(func() {
			defer func() { <-slots }()
			x, err := request(ctx, a)
			finished := time.Now()
			x.Write = a.Update
			x.Client = float64(finished.Sub(a.Due)) / float64(time.Millisecond)
			x.Finished = finished.Sub(a.Start).Seconds()
			if err != nil {
				x.Success = false
			}
			mu.Lock()
			defer mu.Unlock()
			if err := errors.Join(err, record(x)); err != nil {
				cancel(err)
			}
		})
		return true
	})
	wg.Wait()
	waitUntil(ctx, stats.Start.Add(s.Duration))
	stats.Elapsed = time.Since(stats.Start)
	return stats, context.Cause(ctx)
}

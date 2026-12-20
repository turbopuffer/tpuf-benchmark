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

// Compare the streaming merge against independently sorted arrival times.
func TestArrivalParity(t *testing.T) {
	for _, s := range []Schedule{{time.Second, 10, 0, 1}, {2 * time.Second, 3, 7, 2}, {3 * time.Second, 100, 1, 4}, {time.Second, 50000, 5000, 512}, {4 * time.Second, 0, 0.5, 1}, {1500 * time.Millisecond, 2.5, 1, 2}} {
		var want, got []Arrival
		start := time.Unix(1, 0)
		for stream, rate := range []float64{s.QueriesPerSecond, s.UpdatesPerSecond} {
			for seq := range int(rate * s.Duration.Seconds()) {
				due := start.Add(time.Duration(float64(seq) * 1e9 / rate))
				want = append(want, Arrival{Sequence: seq, Update: stream == 1, Start: start, Due: due})
			}
		}
		slices.SortStableFunc(want, func(a, b Arrival) int { return a.Due.Compare(b.Due) })
		s.arrivals(start, func(a Arrival, _ time.Duration) bool { got = append(got, a); return true })
		if !slices.Equal(got, want) {
			t.Fatal("arrival mismatch", s)
		}
	}
}

func TestNoQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sent atomic.Int32
		s := Schedule{Duration: time.Second, QueriesPerSecond: 2, UpdatesPerSecond: 2, Workers: 1}
		stats, err := s.Run(t.Context(), func(ctx context.Context, a Arrival) error {
			sent.Add(1)
			if a.Update || a.Sequence != 0 || a.Due != a.Start {
				t.Error("unexpected arrival")
			}
			time.Sleep(2 * time.Second)
			return nil
		})
		if err != nil || sent.Load() != 1 || stats.Sent != 1 || stats.SkippedBusy != 3 || stats.SkippedLate != 0 || stats.Planned != 4 || stats.Elapsed != 2*time.Second {
			t.Fatal(sent.Load(), stats, err)
		}
	})
}

func TestDispatchDeadline(t *testing.T) {
	for _, interval := range []time.Duration{time.Millisecond, 10 * time.Millisecond} {
		slots := make(chan struct{}, 1)
		var stats RunStats
		limit := max(5*time.Millisecond, interval)
		if stats.admit(limit+1, interval, slots) || !stats.admit(limit, interval, slots) || stats.admit(0, interval, slots) {
			t.Fatal("unexpected dispatch")
		}
		if stats.SkippedLate != 1 || stats.SkippedBusy != 1 || stats.Sent != 1 {
			t.Fatal(stats)
		}
	}
}

func TestCancellation(t *testing.T) {
	s := Schedule{Duration: time.Hour, QueriesPerSecond: 1, Workers: 1}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stats, err := s.Run(ctx, func(context.Context, Arrival) error { t.Error("canceled request sent"); return nil })
	if !errors.Is(err, context.Canceled) || stats.Sent != 0 {
		t.Fatal(stats, err)
	}

	stop := errors.New("bad result")
	stats, err = s.Run(t.Context(), func(context.Context, Arrival) error { return stop })
	if !errors.Is(err, stop) || stats.Sent != 1 {
		t.Fatal(stats, err)
	}
}

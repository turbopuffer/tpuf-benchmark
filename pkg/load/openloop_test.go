package load

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// Compare the streaming merge against independently sorted arrival times.
func TestArrivalParity(t *testing.T) {
	for _, s := range []Step{{1, 10, 0, 1}, {2, 3, 7, 2}, {3, 100, 1, 4}, {1, 50000, 5000, 512}} {
		var want, got []Arrival
		start := time.Unix(1, 0)
		for stream, rate := range []int{s.QueriesPerSecond, s.UpdatesPerSecond} {
			for seq := range rate * s.Seconds {
				due := start.Add(time.Duration(seq) * time.Second / time.Duration(rate))
				want = append(want, Arrival{Sequence: seq, Update: stream == 1, Start: start, Due: due})
			}
		}
		slices.SortStableFunc(want, func(a, b Arrival) int { return a.Due.Compare(b.Due) })
		s.arrivals(start, func(a Arrival, _ int) bool { got = append(got, a); return true })
		if !slices.Equal(got, want) {
			t.Fatal("arrival mismatch", s)
		}
	}
}

func TestNoQueue(t *testing.T) {
	// The first read occupies the only worker through the end of the step.
	// Both updates and the second read must be skipped, never deferred.
	var sent atomic.Int32
	s := Step{Seconds: 1, QueriesPerSecond: 2, UpdatesPerSecond: 2, Workers: 1}
	_, elapsed := s.Run(t.Context(), func(a Arrival) {
		sent.Add(1)
		if a.Update || a.Sequence != 0 || a.Due != a.Start {
			t.Error("unexpected arrival")
		}
		time.Sleep(time.Second)
	})
	if sent.Load() != 1 || elapsed < time.Second {
		t.Fatal(sent.Load(), elapsed)
	}
}

func TestCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	Step{Seconds: 3600, QueriesPerSecond: 1, Workers: 1}.Run(ctx, func(Arrival) { t.Error("canceled request sent") })
}

package runner

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Sweep repeats the same query mix at increasing rates. Updates share the
// worker limit with queries. Both sequences restart at zero at each step.
type Sweep struct {
	Rates                              []int
	UpdatesPerSecond, Seconds, Workers int
	Mix                                Mix
}

// Operations supplies the client's request construction, transport, and
// assertions. Calls may overlap. A failed request is a sample. An invalid
// result aborts the sweep to avoid measuring an incorrect workload.
type Operations interface {
	Query(ctx context.Context, family, sequence int) (sample Sample, valid bool)
	Update(ctx context.Context, sequence, revision int) bool
}

var ErrInvalidResult = errors.New("query result failed validation")

// Run returns all attempted steps, including the partial last step on error.
func (s Sweep) Run(ctx context.Context, ops Operations) ([]Step, error) {
	if len(s.Rates) == 0 || s.Mix.Families <= 0 || s.Mix.Class == nil || s.UpdatesPerSecond < 0 || s.Workers <= 0 || s.Seconds <= 0 {
		return nil, errors.New("invalid sweep")
	}
	for _, rate := range s.Rates {
		if rate <= 0 {
			return nil, errors.New("invalid query rate")
		}
	}
	steps := make([]Step, 0, len(s.Rates))
	for i, qps := range s.Rates {
		schedule := Schedule{Duration: time.Duration(s.Seconds) * time.Second, QueriesPerSecond: float64(qps), UpdatesPerSecond: float64(s.UpdatesPerSecond), Workers: s.Workers}
		var mu sync.Mutex
		var samples []Sample
		stats, err := schedule.Run(ctx, func(ctx context.Context, a Arrival) error {
			var x Sample
			valid := true
			if a.Update {
				// A replacement must be distinct even when the working set repeats.
				revision := i*s.UpdatesPerSecond*s.Seconds + a.Sequence + 1
				x.Write = true
				x.Success = ops.Update(ctx, a.Sequence, revision)
			} else {
				family := s.Mix.Class(a.Sequence)
				x, valid = ops.Query(ctx, family, a.Sequence)
				x.Class = family
			}
			finished := time.Now()
			x.Client = float64(finished.Sub(a.Due)) / float64(time.Millisecond)
			x.Finished = finished.Sub(a.Start).Seconds()
			mu.Lock()
			samples = append(samples, x)
			mu.Unlock()
			if !valid {
				return ErrInvalidResult
			}
			return nil
		})
		step := s.Mix.Reduce(samples, qps, s.UpdatesPerSecond, s.Seconds, stats.Elapsed.Seconds())
		step.StartedMS = stats.Start.UnixMilli()
		step.SkippedLate, step.SkippedBusy = stats.SkippedLate, stats.SkippedBusy
		steps = append(steps, step)
		if err != nil {
			return steps, err
		}
	}
	return steps, nil
}

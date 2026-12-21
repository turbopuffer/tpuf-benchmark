package runner

import (
	"context"
	"errors"
	"math"
	"time"
)

// Sweep repeats the same query mix at increasing rates. Updates share the
// worker limit with queries. Both sequences restart at zero at each step.
// Leave Mix empty for a single query family.
type Sweep struct {
	Rates                              []int
	UpdatesPerSecond, Seconds, Workers int
	Mix                                Mix
}

// Operations supplies the client's request construction, transport, and
// assertions. Calls may overlap. A failed request is a sample. An invalid
// result aborts the sweep to avoid measuring an incorrect workload.
type Operations struct {
	Query func(ctx context.Context, family, sequence int) (sample Sample, valid bool)
	// Update is only required when UpdatesPerSecond is positive.
	Update func(ctx context.Context, sequence, revision int) bool
}

var ErrInvalidResult = errors.New("query result failed validation")

// Run returns all attempted steps, including the partial last step on error.
func (s Sweep) Run(ctx context.Context, ops Operations) ([]Step, error) {
	if ops.Query == nil || s.UpdatesPerSecond > 0 && ops.Update == nil {
		return nil, errors.New("missing operation for requested traffic")
	}
	if s.Mix.Families == 0 && s.Mix.Class == nil {
		s.Mix = Mix{Families: 1, Class: func(int) int { return 0 }}
	}
	if len(s.Rates) == 0 || s.UpdatesPerSecond < 0 || s.Workers <= 0 ||
		s.Seconds <= 0 || int64(s.Seconds) > math.MaxInt64/int64(time.Second) {
		return nil, errors.New("invalid sweep")
	}
	for _, rate := range s.Rates {
		if rate <= 0 || rate > math.MaxInt/s.Seconds-s.UpdatesPerSecond {
			return nil, errors.New("invalid query rate")
		}
	}
	steps := make([]Step, 0, len(s.Rates))
	for i, qps := range s.Rates {
		if ctx.Err() != nil {
			return steps, context.Cause(ctx)
		}
		window := s.Mix.newWindow(s.Seconds * qps)
		if window == nil {
			return steps, errors.New("invalid query family")
		}
		schedule := Schedule{
			Duration:         time.Duration(s.Seconds) * time.Second,
			QueriesPerSecond: float64(qps),
			UpdatesPerSecond: float64(s.UpdatesPerSecond),
			Workers:          s.Workers,
		}
		request := func(ctx context.Context, a Arrival) (Sample, error) {
			if a.Update {
				// A replacement must be distinct even when the working set repeats.
				revision := i*s.UpdatesPerSecond*s.Seconds + a.Sequence + 1
				return Sample{Success: ops.Update(ctx, a.Sequence, revision)}, nil
			}
			family := s.Mix.Class(a.Sequence)
			x, valid := ops.Query(ctx, family, a.Sequence)
			x.Class = family
			if !valid {
				return x, ErrInvalidResult
			}
			return x, nil
		}
		stats, err := Run(ctx, schedule, request, window.record)
		step := window.step(qps, s.UpdatesPerSecond, s.Seconds, stats.Elapsed.Seconds())
		step.StartedMS = stats.Start.UnixMilli()
		step.SkippedLate, step.SkippedBusy = stats.SkippedLate, stats.SkippedBusy
		steps = append(steps, step)
		if err != nil {
			return steps, err
		}
	}
	return steps, nil
}

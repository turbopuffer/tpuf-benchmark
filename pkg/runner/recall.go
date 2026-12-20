package runner

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"
)

type RecallStats struct {
	Samples int     `json:"samples"`
	Empty   int     `json:"empty_ground_truth"`
	Mean    float64 `json:"mean"`
	Worst   float64 `json:"minimum"`
	P10     float64 `json:"p10"`
	SE      float64 `json:"standard_error"`
}

func recallSummary(values []float64, empty int) RecallStats {
	r := RecallStats{Samples: len(values), Empty: empty}
	if len(values) == 0 {
		return r
	}
	slices.Sort(values)
	r.Worst = values[0]
	r.P10 = percentile(values, 10)
	for _, v := range values {
		r.Mean += v
	}
	r.Mean /= float64(len(values))
	if len(values) > 1 {
		for _, v := range values {
			r.SE += (v - r.Mean) * (v - r.Mean)
		}
		r.SE = math.Sqrt(r.SE / float64(len(values)*(len(values)-1)))
	}
	return r
}

// Probe preserves missing measurements. A filter known to match nothing
// can return Empty without making a request.
type Probe struct {
	Empty  bool     `json:"-"`
	Status int      `json:"-"`
	Mean   *float64 `json:"avg_recall"`
	Count  *float64 `json:"avg_exhaustive_count"`
}

// RecallError carries no query data or service response body.
type RecallError struct{ Status int }

func (e *RecallError) Error() string {
	return fmt.Sprintf("unusable recall measurement (HTTP status %d)", e.Status)
}

// MeasureRecall evaluates held-out probes in family order. A zero top-k
// skips a non-vector family. Only fully measured families are returned.
// The three retries for index propagation are shared across all families.
func MeasureRecall(ctx context.Context, topK []int, samples int, probe func(context.Context, int, int) Probe, progress func(int)) ([]RecallStats, error) {
	stats := make([]RecallStats, len(topK))
	completed, retries := 0, 0
	for family, k := range topK {
		if k == 0 {
			continue
		}
		var values []float64
		empty := 0
		for i := range samples {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if progress != nil {
				progress(completed)
			}
			p := probe(ctx, family, i)
			for p.Status == 404 && retries < 3 {
				if !waitUntil(ctx, time.Now().Add(time.Second<<retries)) {
					return stats, ctx.Err()
				}
				retries++
				p = probe(ctx, family, i)
			}
			completed++
			if p.Empty {
				empty++
				continue
			}
			if p.Status != 200 || p.Count == nil || !(*p.Count >= 0 && *p.Count <= float64(k)) {
				return stats, &RecallError{p.Status}
			}
			if *p.Count == 0 {
				empty++
				continue
			}
			if p.Mean == nil || !(*p.Mean >= 0 && *p.Mean <= 1) {
				return stats, &RecallError{p.Status}
			}
			values = append(values, *p.Mean)
		}
		stats[family] = recallSummary(values, empty)
	}
	return stats, nil
}

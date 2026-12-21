package runner

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestRecallBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		probe := func(ctx context.Context, family, i int) Probe {
			calls++
			if family == 1 && i == 0 {
				return Probe{Empty: true}
			}
			if family == 1 && calls == 4 {
				count, mean := 4.0, 0.75
				return Probe{Status: 200, Count: &count, Mean: &mean}
			}
			return Probe{Status: 404}
		}
		stats, err := MeasureRecall(t.Context(), []int{0, 10, 5}, 2, probe, nil)
		var failure *RecallError
		if !errors.As(err, &failure) || failure.Status != 404 || calls != 6 || time.Since(start) != 7*time.Second {
			t.Fatal(err, calls, time.Since(start))
		}
		if stats[1].Mean != 0.75 || stats[1].Empty != 1 || stats[1].Samples != 1 || stats[2].Samples != 0 {
			t.Fatal(stats)
		}
	})
}

func TestMissingRecallIsNotZero(t *testing.T) {
	count := 1.0
	probe := func(context.Context, int, int) Probe { return Probe{Status: 200, Count: &count} }
	if _, err := MeasureRecall(t.Context(), []int{1}, 1, probe, nil); err == nil {
		t.Fatal("accepted missing mean")
	}
	count = 0
	if stats, err := MeasureRecall(t.Context(), []int{1}, 1, probe, nil); err != nil || stats[0].Empty != 1 {
		t.Fatal(stats, err)
	}
}

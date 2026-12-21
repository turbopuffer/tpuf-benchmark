package runner

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

type testOps struct {
	revisions []int
	invalid   bool
}

func (o *testOps) Query(_ context.Context, family, seq int) (Sample, bool) {
	time.Sleep(10 * time.Millisecond)
	return Sample{Success: seq != 1, Cache: "hot", Server: 4, Billed: true, Queried: 128, Returned: 8}, !o.invalid
}

func (o *testOps) Update(_ context.Context, seq, revision int) bool {
	o.revisions = append(o.revisions, revision)
	time.Sleep(1100 * time.Millisecond)
	return true
}

func (o *testOps) operations() Operations { return Operations{Query: o.Query, Update: o.Update} }

func TestReadOnlySweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Sweep{Rates: []int{3}, Seconds: 1, Workers: 1}
		ops := Operations{Query: new(testOps).Query}
		steps, err := s.Run(t.Context(), ops)
		if err != nil || len(steps) != 1 || len(steps[0].Families) != 1 || steps[0].All.Sent != 3 {
			t.Fatal(steps, err)
		}
		s.UpdatesPerSecond = 1
		if _, err := s.Run(t.Context(), ops); err == nil {
			t.Fatal("missing update callback")
		}
	})
}

func TestBusySweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mix := Mix{Families: 1, Class: func(int) int { return 0 }}
		s := Sweep{Rates: []int{2}, Seconds: 1, Workers: 1, UpdatesPerSecond: 2, Mix: mix}
		steps, err := s.Run(t.Context(), new(testOps).operations())
		if err != nil || len(steps) != 1 || steps[0].SkippedBusy != 2 || steps[0].SkippedLate != 0 || steps[0].Writes.Skipped != 2 {
			t.Fatal(steps, err)
		}
	})
}

func TestSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mix := Mix{Families: 2, Class: func(seq int) int { return seq % 2 }}
		s := Sweep{Rates: []int{4, 6}, Seconds: 1, Workers: 2, UpdatesPerSecond: 1, Mix: mix}
		ops := new(testOps)
		steps, err := s.Run(t.Context(), ops.operations())
		if err != nil || len(steps) != 2 || !slices.Equal(ops.revisions, []int{1, 2}) {
			t.Fatal(steps, err, ops)
		}
		for _, step := range steps {
			if step.All.Success != step.QPS-1 || step.All.Failed != 1 || step.All.Skipped != 0 || step.Families[1].Failed != 1 || step.Families[0].Planned != step.QPS/2 || step.Writes.Success != 1 {
				t.Fatal(step)
			}
			if step.Achieved != float64(step.QPS-1) || step.Seconds != 1.1 || step.SearchSeconds != 1 || step.All.Client.P99 != 10 || step.All.Server.P50 != 4 || step.All.Billing.Queried != 128*step.Achieved {
				t.Fatal(step)
			}
		}

		s.UpdatesPerSecond = 0
		steps, err = s.Run(t.Context(), Operations{Query: (&testOps{invalid: true}).Query})
		if !errors.Is(err, ErrInvalidResult) || len(steps) != 1 || steps[0].All.Sent != 1 || steps[0].All.Skipped != 3 || steps[0].Writes.Planned != 0 {
			t.Fatal(steps, err)
		}
	})
}

func TestInvalidFamilyBeforeTraffic(t *testing.T) {
	s := Sweep{Rates: []int{3}, Seconds: 1, Workers: 1,
		Mix: Mix{Families: 2, Class: func(i int) int { return i }},
	}
	steps, err := s.Run(t.Context(), Operations{Query: func(context.Context, int, int) (Sample, bool) {
		t.Error("sent a query before validating the mix")
		return Sample{}, false
	}})
	if err == nil || len(steps) != 0 {
		t.Fatal(steps, err)
	}
}

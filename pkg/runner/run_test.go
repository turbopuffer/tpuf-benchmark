package runner

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestRunWriteOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Schedule{Duration: 5 * time.Second, UpdatesPerSecond: 0.5, Workers: 1}
		request := func(_ context.Context, a Arrival) (Sample, error) {
			time.Sleep(750 * time.Microsecond)
			return Sample{Success: a.Sequence == 0}, nil
		}
		var metrics Metrics
		stats, err := Run(t.Context(), s, request, func(x Sample) error {
			if !x.Write || x.Client != 0.75 {
				t.Errorf("unexpected write: %+v", x)
			}
			time.Sleep(time.Millisecond)
			metrics.Record(x)
			return nil
		})
		if err != nil || stats.Planned != 2 || stats.Sent != 2 || metrics.Success != 1 || metrics.Failed != 1 {
			t.Fatal(stats, metrics, err)
		}
	})
}

func TestRunStopsOnReportError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Schedule{Duration: time.Second, QueriesPerSecond: 10, Workers: 1}
		stop := errors.New("report failed")
		stats, err := Run(t.Context(), s, func(context.Context, Arrival) (Sample, error) {
			return Sample{Success: true}, nil
		}, func(Sample) error { return stop })
		if !errors.Is(err, stop) || stats.Sent != 1 {
			t.Fatal(stats, err)
		}
	})
}

func TestMetrics(t *testing.T) {
	for _, m := range []*Metrics{{}, NewStreamingMetrics()} {
		m.Record(Sample{Client: 100})
		m.Record(Sample{Client: 1.25, Success: true})
		if m.Quantile(.99) != 1.25 || m.Failed != 1 || m.Success != 1 {
			t.Fatal(m)
		}
		m.Record(Sample{Client: .25, Success: true})
		if m.Quantile(0) != .25 || m.Quantile(1) != 1.25 {
			t.Fatal(m)
		}
		m.Reset()
		if m.Quantile(.50) != 0 || m.Success != 0 || m.Failed != 0 {
			t.Fatal(m)
		}
	}
}

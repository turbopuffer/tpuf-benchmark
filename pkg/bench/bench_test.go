package bench

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
)

func TestWarmupQueries(t *testing.T) {
	workloads := map[string]*QueryWorkload{
		"warm": {Concurrency: 2, ActiveNamespacePct: 1, Unthrottled: true, QueryDistribution: "uniform"},
		"cold": {SkipWarmup: true},
	}
	task := output.NewLogger(io.Discard).Task("warmup", 1)

	t.Run("deadline and skip", func(t *testing.T) {
		var calls atomic.Int32
		err := warmupQueries(t.Context(), 100*time.Millisecond, []int{1}, workloads, task,
			func(ctx context.Context, idx int, name string, _ *QueryWorkload) error {
				if name != "warm" || idx != 0 {
					return errors.New("unexpected workload or namespace")
				}
				calls.Add(1)
				<-ctx.Done()
				return ctx.Err()
			})
		if err != nil || calls.Load() == 0 {
			t.Fatalf("got %d calls and %v", calls.Load(), err)
		}
	})

	t.Run("empty", func(t *testing.T) {
		unexpected := errors.New("unexpected query")
		err := warmupQueries(t.Context(), time.Second, []int{0}, workloads, task,
			func(context.Context, int, string, *QueryWorkload) error { return unexpected })
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failure", func(t *testing.T) {
		expected := errors.New("query failed")
		err := warmupQueries(t.Context(), time.Second, []int{1}, workloads, task,
			func(context.Context, int, string, *QueryWorkload) error { return expected })
		if !errors.Is(err, expected) {
			t.Fatalf("got %v, want %v", err, expected)
		}
	})
}

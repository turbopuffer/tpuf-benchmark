package bench

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
)

func TestRallyVectorPartition(t *testing.T) {
	for _, tc := range []struct {
		sample float64
		count  int
		want   int
	}{
		{0, 100, 99},
		{0.12499, 100, 99},
		{0.125, 20, 119},
		{0.37499, 20, 119},
		{0.375, 5, 124},
		{0.99999, 5, 124},
	} {
		index := rallyVectorPartition(tc.sample, func(n int) int {
			if n != tc.count {
				t.Fatalf("sample %v chose tier with %d partitions, want %d", tc.sample, n, tc.count)
			}
			return n - 1
		})
		if index != tc.want {
			t.Fatalf("got %d, want %d", index, tc.want)
		}
	}
	if sizes := rallyVectorNamespaceSizes(0); len(sizes) != 125 {
		t.Fatalf("got %d partitions, want 125", len(sizes))
	}
	if sizes := rallyVectorNamespaceSizes(1); len(sizes) != 125 {
		t.Fatalf("got %d partitions, want 125", len(sizes))
	} else {
		total := 0
		for _, size := range sizes {
			total += size
		}
		if total != 1 {
			t.Fatalf("placed %d documents, want one", total)
		}
	}
}

func TestRallyVectorTierQueryLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	workload := &QueryWorkload{
		Unthrottled: true, ActiveNamespacePct: 1, NamespaceRange: []int{1, 3}, QueryDistribution: "uniform",
	}
	task := output.NewLogger(io.Discard).Task("tier", 0)
	load, err := generateQueryLoad(ctx, []int{1, 1, 1, 1}, workload, task)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if idx := <-load; idx != 1 && idx != 2 {
			t.Fatalf("got namespace %d outside requested tier", idx)
		}
	}
	workload.NamespaceRange = []int{3, 5}
	if _, err := generateQueryLoad(ctx, []int{1, 1, 1, 1}, workload, task); err == nil {
		t.Fatal("accepted a range outside the namespace list")
	}
}

func TestPrerenderedDocumentRange(t *testing.T) {
	buf := prerenderedBuffer{Buffer: []byte("one,two,three"), Offsets: []int{0, 4, 8}}
	if a, b := string(buf.getDocuments(0, 1)), string(buf.getDocuments(1, 3)); a != "one" || b != "two,three" {
		t.Fatalf("incorrect disjoint document ranges: %q and %q", a, b)
	}
}

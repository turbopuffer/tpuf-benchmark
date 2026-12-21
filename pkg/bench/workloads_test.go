package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
	"github.com/turbopuffer/tpuf-benchmark/pkg/runner"
	"github.com/turbopuffer/turbopuffer-go"
	"github.com/turbopuffer/turbopuffer-go/option"
)

type mockTransport func(*http.Request) (*http.Response, error)

func (fn mockTransport) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestMixedWorkloads(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sequential bool
		failQuery  bool
	}{
		{name: "parallel"},
		{name: "sequential", sequential: true},
		{name: "stop on error", sequential: true, failQuery: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testMixedWorkloads(t, tc.sequential, tc.failQuery)
			})
		})
	}
}

func testMixedWorkloads(t *testing.T, sequential, failQuery bool) {
	const latency = 600*time.Millisecond + 750*time.Microsecond
	var reads, writes atomic.Int32
	mock := mockTransport(func(req *http.Request) (*http.Response, error) {
		body := `{}`
		if strings.HasSuffix(req.URL.Path, "/query") {
			reads.Add(1)
			if failQuery {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			}
			time.Sleep(latency)
			body = `{"performance":{"cache_temperature":"hot","server_total_ms":490,"exhaustive_search_count":23}}`
		} else {
			writes.Add(1)
			b, _ := io.ReadAll(req.Body)
			if strings.Count(string(b), `"id"`) != 3 {
				t.Errorf("unexpected batch: %s", b)
			}
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})
	client := turbopuffer.NewClient(
		option.WithAPIKey("test"),
		option.WithBaseURL("https://example.invalid/"),
		option.WithHTTPClient(&http.Client{Transport: mock}),
	)
	ns := NewNamespace(t.Context(), &client, "test")
	doc, err := NewTemplate(`{"id":1}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := NewTemplate(`{"upsert_rows":[{{.UpsertBatchPlaceholder}}]}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	def := &Definition{
		Sequential:    sequential,
		Duration:      time.Second,
		WorkloadOrder: []WorkloadRef{{WorkloadKindQuery, "q"}, {WorkloadKindUpsert, "w"}},
		Workloads: Workloads{
			Query:  map[string]*QueryWorkload{"q": {QPS: 4, Concurrency: 1, QueryTemplate: doc}},
			Upsert: map[string]*UpsertWorkload{"w": {WPS: 6, UpsertBatchSize: 3, DocumentTemplate: doc, UpsertTemplate: batch}},
		},
	}
	def.ensureDefaults()
	var out bytes.Buffer
	logger := output.NewLogger(&out)
	reporter, err := StartReporter(def, t.TempDir()+"/report", logger)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise resets of the rolling window during the run.
	reporter.printInterval = 500 * time.Millisecond
	start := time.Now()
	err = runWorkloads(t.Context(), def, []*Namespace{ns}, []int{1}, reporter, logger.Task("test", 1))
	if failQuery {
		if closeErr := reporter.close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err == nil || reads.Load() != 1 || writes.Load() != 0 {
			t.Fatalf("expected a failed query to stop subsequent workloads, got %d reads, %d writes, %v", reads.Load(), writes.Load(), err)
		}
		return
	}
	if stopErr := reporter.Stop(); stopErr != nil {
		t.Fatal(stopErr)
	}
	if err != nil || reads.Load() != 2 || writes.Load() != 2 || !strings.Contains(out.String(), "4 planned, 2 sent, 2 skipped (2 busy, 0 late)") {
		t.Fatalf("reads %d, writes %d, %v: %s", reads.Load(), writes.Load(), err, out.String())
	}
	// At 4 QPS a single worker starts queries at 0 and 750ms.
	// The last query drains at 1.35075s, without slowing the write stream.
	q, w := reporter.workloadSpans[def.WorkloadOrder[0]], reporter.workloadSpans[def.WorkloadOrder[1]]
	if q.start != start || q.end.Sub(q.start) != 750*time.Millisecond+latency || w.end.Sub(w.start) != time.Second {
		t.Fatalf("unexpected workload spans: query %v, upsert %v", q, w)
	}
	if sequential && w.start != q.end || !sequential && w.start != q.start {
		t.Fatalf("unexpected start for writes: %v", w.start.Sub(start))
	}

	// The same saturated read workload via Sweep should agree with the CLI,
	// including the drain interval and fractional latency before formatting.
	sweep := runner.Sweep{Rates: []int{4}, Seconds: 1, Workers: 1}
	steps, err := sweep.Run(t.Context(), runner.Operations{
		Query: func(context.Context, int, int) (runner.Sample, bool) {
			time.Sleep(latency)
			return runner.Sample{Success: true}, true
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	step := steps[0]
	metrics := reporter.queryMetrics["q"].combined.cumulative
	if step.SkippedBusy != 2 || step.All.Client.P99 != 600.75 || metrics.Quantile(.99) != step.All.Client.P99 {
		t.Fatalf("CLI p99 %v, sweep %+v", metrics.Quantile(.99), step)
	}
	csv, err := os.ReadFile(filepath.Join(reporter.outputDir, "queries.csv"))
	if err != nil || strings.Count(string(csv), "q,test,1,hot,600,490,23") != 2 {
		t.Fatalf("query CSV: %s, %v", csv, err)
	}
	body, err := os.ReadFile(filepath.Join(reporter.outputDir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		Count      int
		Throughput float64
		Latencies  map[string]int64
		Documents  int `json:"num_documents"`
	}
	var report struct {
		Queries map[string]map[string]result
		Upserts map[string]result
	}
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatal(err)
	}
	for _, temp := range []string{"combined", "hot"} {
		got := report.Queries["q"][temp]
		if got.Count != step.All.Success || got.Throughput != step.Achieved || got.Latencies["p99"] != 600 {
			t.Fatalf("%s: %+v, sweep %+v", temp, got, step)
		}
	}
	if got := report.Upserts["w"]; got.Count != 2 || got.Throughput != 2 || got.Documents != 6 {
		t.Fatalf("upserts: %+v", got)
	}
}

func TestReporterLifecycle(t *testing.T) {
	start := func() (*Reporter, error) {
		return StartReporter(&Definition{}, t.TempDir()+"/report", output.NewLogger(io.Discard))
	}
	r, err := start()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := start(); err == nil {
		t.Fatal("expected a metrics registration conflict")
	}
	// A failed flush must prevent a final report and release both collectors.
	if err := r.queriesCSV.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(); err == nil {
		t.Fatal("expected CSV output failure")
	}
	if _, err := os.Stat(filepath.Join(r.outputDir, "report.json")); !os.IsNotExist(err) {
		t.Fatalf("unexpected report after failed flush: %v", err)
	}
	next, err := start()
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Stop(); err != nil {
		t.Fatal(err)
	}
}

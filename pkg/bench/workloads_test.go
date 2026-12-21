package bench

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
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
	var reads, writes atomic.Int32
	mock := mockTransport(func(req *http.Request) (*http.Response, error) {
		body := `{}`
		if strings.HasSuffix(req.URL.Path, "/query") {
			reads.Add(1)
			if failQuery {
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			}
			time.Sleep(600 * time.Millisecond)
			body = `{"performance":{"cache_temperature":"hot"}}`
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
	defer prometheus.Unregister(reporter.promQueryHist)
	defer prometheus.Unregister(reporter.promUpsertHist)
	defer func() {
		if err := reporter.Stop(); err != nil {
			t.Error(err)
		}
	}()
	start := time.Now()
	err = runWorkloads(t.Context(), def, []*Namespace{ns}, []int{1}, reporter, logger.Task("test", 1))
	if failQuery {
		if err == nil || reads.Load() != 1 || writes.Load() != 0 {
			t.Fatalf("expected a failed query to stop subsequent workloads, got %d reads, %d writes, %v", reads.Load(), writes.Load(), err)
		}
		return
	}
	if err != nil || reads.Load() != 2 || writes.Load() != 2 || !strings.Contains(out.String(), "4 planned, 2 sent, 2 skipped (2 busy, 0 late)") {
		t.Fatalf("reads %d, writes %d, %v: %s", reads.Load(), writes.Load(), err, out.String())
	}
	// At 4 QPS a single worker starts queries at 0 and 750ms.
	// The last query drains at 1.35s, without slowing the write stream.
	q, w := reporter.workloadSpans[def.WorkloadOrder[0]], reporter.workloadSpans[def.WorkloadOrder[1]]
	if q.start != start || q.end.Sub(q.start) != 1350*time.Millisecond || w.end.Sub(w.start) != time.Second {
		t.Fatalf("unexpected workload spans: query %v, upsert %v", q, w)
	}
	if sequential && w.start != q.end || !sequential && w.start != q.start {
		t.Fatalf("unexpected start for writes: %v", w.start.Sub(start))
	}
}

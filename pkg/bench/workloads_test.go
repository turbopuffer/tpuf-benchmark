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
	synctest.Test(t, func(t *testing.T) {
		var reads, writes atomic.Int32
		mock := mockTransport(func(req *http.Request) (*http.Response, error) {
			body := `{}`
			if strings.HasSuffix(req.URL.Path, "/query") {
				reads.Add(1)
				time.Sleep(600 * time.Millisecond)
				body = `{"performance":{"cache_temperature":"hot"}}`
			} else {
				writes.Add(1)
				b, _ := io.ReadAll(req.Body)
				if strings.Count(string(b), `"id"`) != 3 {
					t.Errorf("unexpected batch: %s", b)
				}
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		client := turbopuffer.NewClient(option.WithAPIKey("test"), option.WithBaseURL("https://example.invalid/"), option.WithHTTPClient(&http.Client{Transport: mock}))
		ns := NewNamespace(t.Context(), &client, "test")
		doc, err := NewTemplate(`{"id":1}`, nil)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := NewTemplate(`{"upsert_rows":[{{.UpsertBatchPlaceholder}}]}`, nil)
		if err != nil {
			t.Fatal(err)
		}
		def := &Definition{Duration: time.Second, Workloads: Workloads{
			Query:  map[string]*QueryWorkload{"q": {QPS: 4, Concurrency: 1, QueryTemplate: doc}},
			Upsert: map[string]*UpsertWorkload{"w": {WPS: 6, UpsertBatchSize: 3, DocumentTemplate: doc, UpsertTemplate: batch}},
		}}
		def.ensureDefaults()
		var out bytes.Buffer
		logger := output.NewLogger(&out)
		reporter, err := StartReporter(def, t.TempDir()+"/report", logger)
		if err != nil {
			t.Fatal(err)
		}
		defer prometheus.Unregister(reporter.promQueryHist)
		defer prometheus.Unregister(reporter.promUpsertHist)
		refs := []WorkloadRef{{WorkloadKindQuery, "q"}, {WorkloadKindUpsert, "w"}}
		err = runWorkloads(t.Context(), def, refs, []*Namespace{ns}, []int{1}, reporter, logger.Task("test", 1))
		if err != nil || reads.Load() != 2 || writes.Load() != 2 || !strings.Contains(out.String(), "4 planned, 2 sent, 2 skipped") {
			t.Fatalf("reads %d, writes %d, %v: %s", reads.Load(), writes.Load(), err, out.String())
		}
	})
}

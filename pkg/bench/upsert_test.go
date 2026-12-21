package bench

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
	"github.com/turbopuffer/turbopuffer-go"
	"github.com/turbopuffer/turbopuffer-go/option"
)

func TestUpsertTemplateRequiresOneBatch(t *testing.T) {
	for _, src := range []string{`{"upsert_rows":[]}`, `[{{.UpsertBatchPlaceholder}},{{.UpsertBatchPlaceholder}}]`} {
		tmpl, err := NewTemplate(src, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := splitUpsertTemplate(tmpl); err == nil {
			t.Fatalf("accepted invalid upsert template %s", src)
		}
	}
}

func TestSmallSetupBuffer(t *testing.T) {
	doc := template.Must(template.New("").Parse(`{"id":1}`))
	var rows int
	for block := range prerenderTemplateBuffers(t.Context(), doc, 4, 5) {
		rows += len(block.Offsets)
		if block.err != nil || cap(block.Buffer) > 1<<20 {
			t.Fatalf("small setup allocated %d bytes, err %v", cap(block.Buffer), block.err)
		}
	}
	if rows != 5 {
		t.Fatalf("rendered %d rows, want 5", rows)
	}
}

func TestSetupReturnsDocumentSourceError(t *testing.T) {
	unavailable := errors.New("vector cache unavailable")
	doc, err := NewTemplate(`{"vector":{{vector}}}`, template.FuncMap{
		"vector": func() (string, error) { return "", unavailable },
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := NewTemplate(`{"upsert_rows":[{{.UpsertBatchPlaceholder}}]}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = upsertDocumentsToNamespaces(t.Context(), doc, batch, []*Namespace{nil}, []int{1}, 1, 1, output.NewLogger(io.Discard))
	if !errors.Is(err, unavailable) {
		t.Fatalf("expected document source error, got %v", err)
	}
}

// A block is rendered once. Each namespace takes only the prefix it needs.
func TestSetupReusesRenderedRows(t *testing.T) {
	var rendered atomic.Int32
	doc, err := NewTemplate(`{"id":{{next}}}`, template.FuncMap{
		"next": func() int32 { return rendered.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := NewTemplate(`{"upsert_rows":[{{.UpsertBatchPlaceholder}}]}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	var throttled atomic.Bool
	var mu sync.Mutex
	got := map[string][]int{}
	mock := mockTransport(func(req *http.Request) (*http.Response, error) {
		var body struct {
			Rows []struct{ ID int } `json:"upsert_rows"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body.Rows) == 0 {
			t.Errorf("bad batch: %v", err)
		}
		// Force the SDK to reread a consumed body without rendering again.
		if !throttled.Swap(true) {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests, Body: http.NoBody,
				Header: http.Header{"Retry-After-Ms": {"1"}},
			}, nil
		}
		name := path.Base(req.URL.Path)
		mu.Lock()
		for _, row := range body.Rows {
			got[name] = append(got[name], row.ID)
		}
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
	client := turbopuffer.NewClient(
		option.WithAPIKey("test"), option.WithBaseURL("https://example.invalid/"),
		option.WithHTTPClient(&http.Client{Transport: mock}),
	)
	var namespaces []*Namespace
	for _, name := range []string{"empty", "small", "large", "other"} {
		namespaces = append(namespaces, NewNamespace(t.Context(), &client, name))
	}
	err = upsertDocumentsToNamespaces(t.Context(), doc, batch, namespaces, []int{0, 2, 5, 5}, 1, 2, output.NewLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	for _, ids := range got {
		slices.Sort(ids)
	}
	if rendered.Load() != 5 || len(got) != 3 || len(got["small"]) != 2 ||
		!slices.Equal(got["large"], []int{1, 2, 3, 4, 5}) || !slices.Equal(got["large"], got["other"]) {
		t.Fatalf("rendered %d documents, uploaded %v", rendered.Load(), got)
	}
}

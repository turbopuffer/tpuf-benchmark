package bench

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
)

func TestUpsertReturnsWriteError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/namespaces/retained" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		io.WriteString(w, `{"error":"request too large"}`)
	}))
	defer srv.Close()
	cfg := ServiceConfig{Endpoint: srv.URL, APIKey: "test"}
	client := cfg.NewClient()
	ns := NewNamespace(t.Context(), &client, "retained")
	doc := Template{Template: template.Must(template.New("").Parse(`{"id":1}`))}
	upsert := Template{Template: template.Must(template.New("").Parse(`{"upsert_rows":[{{.UpsertBatchPlaceholder}}]}`))}
	err := upsertDocumentsToNamespaces(t.Context(), doc, upsert, []*Namespace{ns}, []int{100}, 1, 1, 16, false, output.NewLogger(io.Discard))
	if err == nil || !strings.Contains(err.Error(), "413") {
		t.Fatalf("expected original HTTP 413, got %v", err)
	}
}

func TestPrerenderTemplateBuffers(t *testing.T) {
	badDocument := errors.New("invalid document")
	tmpl := template.Must(template.New("").Funcs(template.FuncMap{
		"bad": func() (string, error) { return "", badDocument },
	}).Parse(`{{bad}}`))
	ch, wait := prerenderTemplateBuffers(t.Context(), tmpl, 2, 20, 16)
	if _, ok := <-ch; ok || !errors.Is(wait(), badDocument) {
		t.Fatalf("expected render error, got %v", wait())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ch, wait = prerenderTemplateBuffers(ctx, tmpl, 1, 20, 16)
	if _, ok := <-ch; ok || !errors.Is(wait(), context.Canceled) {
		t.Fatalf("expected cancellation, got %v", wait())
	}
	ch, wait = prerenderTemplateBuffers(t.Context(), tmpl, 1, 0, 16)
	if _, ok := <-ch; ok || wait() != nil {
		t.Fatalf("expected empty success, got %v", wait())
	}
}

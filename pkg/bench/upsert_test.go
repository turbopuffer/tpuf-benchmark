package bench

import (
	"errors"
	"io"
	"testing"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
)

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

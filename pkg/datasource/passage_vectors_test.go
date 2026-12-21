package datasource

import (
	"strings"
	"testing"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
)

func TestLazyPassageTemplates(t *testing.T) {
	for _, tc := range []struct{ kind, prefix string }{{"CohereWikipediaEmbeddings", "wiki"}, {"CohereMSMarco", "msmarco"}} {
		t.Run(tc.kind, func(t *testing.T) {
			var kind Kind
			if err := kind.UnmarshalText([]byte(tc.kind)); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			ds := Make(ctx, kind, Config{DocumentCount: 10, CacheDir: t.TempDir(), CacheOnly: true})
			body := strings.ReplaceAll(`{{source_document 0 512 "i8"}} {{source_query 512 "i8"}}`, "source", tc.prefix)
			tmpl, err := template.New("doc").Funcs(ds.FuncMap(ctx)).Parse(body)
			if err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			if err := tmpl.Execute(&out, nil); err == nil || !strings.Contains(err.Error(), "outside setup corpus") {
				t.Fatal(err)
			}
		})
	}
}

func TestQueryOnlyPreparation(t *testing.T) {
	ctx := t.Context()
	// A fleet may contain more documents than a single corpus can hold.
	// Query-only access must still try the small query file, even then.
	w := passageVectors{source: catalog.MSMarcoID, prefix: "msmarco",
		cfg: Config{CacheDir: t.TempDir(), CacheOnly: true, DocumentCount: 1_000_000_000}}
	prepare := w.PreparedFuncs(ctx)
	if err := prepare["msmarco_query"](); err == nil || !strings.Contains(err.Error(), catalog.MSMarcoQuerySHA256) {
		t.Fatalf("expected a query file cache miss, got %v", err)
	}
	if w.documents.err != nil || w.documents.reader != nil {
		t.Fatal("query opened document reader")
	}
	if err := prepare["msmarco_document"](); err == nil || !strings.Contains(err.Error(), "invalid embedding configuration") {
		t.Fatalf("expected independent document validation, got %v", err)
	}
}

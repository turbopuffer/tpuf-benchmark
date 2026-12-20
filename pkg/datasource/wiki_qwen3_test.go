package datasource

import (
	"strings"
	"testing"
	"text/template"
)

func TestWikiQwen3LazyTemplates(t *testing.T) {
	var kind Kind
	if err := kind.UnmarshalText([]byte("WikiQwen3")); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ds := Make(ctx, kind, Config{DocumentCount: 10, CacheDir: t.TempDir()})
	tmpl, err := template.New("doc").Funcs(ds.FuncMap(ctx)).Parse(`{{wiki_document 0 512 "i8"}} {{wiki_query 512 "i8"}}`)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	if err := tmpl.Execute(&out, nil); err == nil || !strings.Contains(err.Error(), "outside setup corpus") {
		t.Fatal(err)
	}
	if ds.(*wikiQwen3).pack != nil {
		t.Fatal("unexpected download")
	}
}

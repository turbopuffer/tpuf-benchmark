package datasource

import (
	"strings"
	"testing"
	"text/template"
)

func TestLazyPassageTemplates(t *testing.T) {
	for _, tc := range []struct{ kind, prefix string }{{"WikiQwen3", "wiki"}, {"MSMarcoVectors", "msmarco"}} {
		t.Run(tc.kind, func(t *testing.T) {
			var kind Kind
			if err := kind.UnmarshalText([]byte(tc.kind)); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			ds := Make(ctx, kind, Config{DocumentCount: 10, CacheDir: t.TempDir()})
			body := strings.ReplaceAll(`{{source_document 0 512 "i8"}} {{source_query 512 "i8"}}`, "source", tc.prefix)
			tmpl, err := template.New("doc").Funcs(ds.FuncMap(ctx)).Parse(body)
			if err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			if err := tmpl.Execute(&out, nil); err == nil || !strings.Contains(err.Error(), "outside setup corpus") {
				t.Fatal(err)
			}
			if ds.(*passageVectors).pack != nil {
				t.Fatal("unexpected download")
			}
		})
	}
}

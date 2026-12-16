package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"text/template"

	"github.com/BurntSushi/toml"
	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource"
)

type v3TestQuery struct{}

func (v3TestQuery) Text() string        { return "search for an analytics engine" }
func (v3TestQuery) Vector(n int) string { return "[" + strings.Repeat("0.1,", n-1) + "0.1]" }

type v3TestCorpusSource struct{ datasource.Source }

func (s v3TestCorpusSource) FuncMap(ctx context.Context) template.FuncMap {
	fns := s.Source.FuncMap(ctx)
	fns["text"] = func() string { return "sample text with \"quotes\"\nand a newline" }
	fns["full_text_query"] = v3TestQuery{}.Text
	fns["query"] = func() v3TestQuery { return v3TestQuery{} }
	return fns
}

func TestV3TemplatesRenderJSON(t *testing.T) {
	files, err := filepath.Glob("../../benchmarks/v3/*/*.toml")
	if err != nil || len(files) == 0 {
		t.Fatalf("finding v3 definitions: %d files, %v", len(files), err)
	}
	if len(files) != 65 {
		t.Fatalf("expected 65 bespoke v3 runners, found %d", len(files))
	}
	configs := make(map[string]string, len(files))
	ctx := context.Background()
	cfg := datasource.Config{Seed: 1, VectorDimensions: 1024}
	rendered := 0
	for _, path := range files {
		var raw Definition
		md, err := toml.DecodeFile(path, &raw)
		if err != nil || len(md.Undecoded()) > 0 {
			t.Fatalf("%s: invalid TOML: %v; unused keys: %v", path, err, md.Undecoded())
		}
		// Pinning is external to the TOML, so otherwise equal pinned and unpinned runs are distinct.
		pinned := strings.Contains(raw.Name, "-pinned-")
		config := make(map[string]any)
		if _, err := toml.DecodeFile(path, &config); err != nil {
			t.Fatalf("%s: decoding configuration: %v", path, err)
		}
		delete(config, "name")
		delete(config, "description")
		body, err := json.Marshal(config)
		if err != nil {
			t.Fatalf("%s: encoding configuration: %v", path, err)
		}
		key := string(body)
		if pinned {
			key += "-pinned"
		}
		if previous, exists := configs[key]; exists {
			t.Fatalf("%s duplicates %s", path, previous)
		}
		configs[key] = path
		d, err := ParseDefinition(path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if d.Nightly || d.Name != strings.TrimSuffix(filepath.Base(path), ".toml") {
			t.Fatalf("%s: incorrect name or nightly setting", path)
		}
		if err := d.Init(ctx, cfg); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		render := func(section string, kind datasource.Kind, tmpl Template, args any) string {
			t.Helper()
			if kind != datasource.DatasourceRandom {
				// Parse with the real datasource above, then swap in offline corpus samples.
				source := v3TestCorpusSource{datasource.RandomDatasource(ctx, cfg)}
				if err := tmpl.parse(makeFuncMap(ctx, source)); err != nil {
					t.Fatalf("%s %s: %v", path, section, err)
				}
			}
			var buf bytes.Buffer
			if err := tmpl.Execute(&buf, args); err != nil {
				t.Fatalf("%s %s: %v", path, section, err)
			}
			if !json.Valid(buf.Bytes()) {
				t.Fatalf("%s %s rendered invalid JSON: %s", path, section, buf.String())
			}
			rendered++
			return buf.String()
		}
		renderUpsert := func(section string, source datasource.Kind, row, wrapper Template) {
			doc := render(section+" row", source, row, nil)
			render(section+" request", source, wrapper, struct{ UpsertBatchPlaceholder string }{doc})
		}
		renderUpsert("setup", d.Setup.Datasource, d.Setup.DocumentTemplate, d.Setup.UpsertTemplate)
		for _, workload := range d.Workloads.Upsert {
			renderUpsert("upsert", workload.Datasource, workload.DocumentTemplate, workload.UpsertTemplate)
		}
		for _, workload := range d.Workloads.Query {
			render("query", workload.Datasource, workload.QueryTemplate, nil)
		}
	}
	t.Logf("rendered %d JSON templates from %d v3 runners", rendered, len(files))
}

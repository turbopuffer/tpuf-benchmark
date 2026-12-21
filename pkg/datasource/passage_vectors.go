package datasource

import (
	"context"
	"errors"
	"sync"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
)

// Setup can be skipped when a namespace is reused. Keep the query bank
// independent so replay never needs to open the document shards.
type passageVectors struct {
	cfg                Config
	source, prefix     string
	documents, queries vectorReader
	format             sync.Once
	dims               int
	kind               string
}

type vectorReader struct {
	once   sync.Once
	reader *Vectors
	err    error
}

func (w *passageVectors) open(ctx context.Context, documents bool) (*Vectors, error) {
	cfg, ref := w.cfg, &w.documents
	if !documents {
		cfg.DocumentCount = 0
		ref = &w.queries
	}
	ref.once.Do(func() {
		ref.reader, ref.err = OpenVectors(ctx, cfg, w.source, 1024, "f16")
		if ref.err == nil {
			context.AfterFunc(ctx, ref.reader.Close)
		}
	})
	return ref.reader, ref.err
}

// PreparedFuncs maps template functions to the data they need before timing.
func (w *passageVectors) PreparedFuncs(ctx context.Context) map[string]func() error {
	return map[string]func() error{
		w.prefix + "_document": func() error { _, err := w.open(ctx, true); return err },
		w.prefix + "_query":    func() error { _, err := w.open(ctx, false); return err },
	}
}

func (w *passageVectors) FuncMap(ctx context.Context) template.FuncMap {
	vector := func(row catalog.Row, dims int, kind string) (string, error) {
		reader, err := w.open(ctx, row.DocumentID() != 0)
		if err != nil {
			return "", err
		}
		w.format.Do(func() { w.dims, w.kind = dims, kind })
		if dims != w.dims || kind != w.kind {
			return "", errors.New("use the same vector type and dimensions throughout the benchmark")
		}
		v, err := reader.vectorAs(row, dims, kind)
		if err != nil {
			return "", err
		}
		return vectorToString(v, dims), nil
	}
	next := MonotonicIDs()
	return template.FuncMap{
		w.prefix + "_document": func(id uint64, dims int, kind string) (string, error) {
			if id < 1 || id > uint64(w.cfg.DocumentCount) {
				return "", errors.New("document ID outside setup corpus")
			}
			return vector(catalog.Document(int(id)), dims, kind)
		},
		w.prefix + "_query": func(dims int, kind string) (string, error) {
			return vector(catalog.Query(int(next()-1)), dims, kind)
		},
	}
}

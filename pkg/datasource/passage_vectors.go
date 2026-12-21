package datasource

import (
	"context"
	"errors"
	"sync"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
)

// A definition shares one verified reader across its templates. Listing and
// parsing a definition never download vectors. First use sets the format.
type passageVectors struct {
	cfg            Config
	source, prefix string
	open, format   sync.Once
	dims           int
	kind           string
	reader         *Vectors
	err            error
}

func (w *passageVectors) PreparedFuncs() []string {
	return []string{w.prefix + "_document", w.prefix + "_query"}
}

// Prepare verifies the native files once, before timed traffic. Setup-only
// sources can still open lazily when the first document is rendered.
func (w *passageVectors) Prepare(ctx context.Context) error {
	w.open.Do(func() {
		w.reader, w.err = OpenVectors(ctx, w.cfg, w.source, 1024, "f16")
		if w.err == nil {
			context.AfterFunc(ctx, w.reader.Close)
		}
	})
	return w.err
}

func (w *passageVectors) FuncMap(ctx context.Context) template.FuncMap {
	vector := func(row catalog.Row, dims int, kind string) (string, error) {
		if err := w.Prepare(ctx); err != nil {
			return "", err
		}
		w.format.Do(func() { w.dims, w.kind = dims, kind })
		if dims != w.dims || kind != w.kind {
			return "", errors.New("use the same vector type and dimensions throughout the benchmark")
		}
		v, err := w.reader.vectorAs(row, dims, kind)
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

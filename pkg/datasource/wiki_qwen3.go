package datasource

import (
	"context"
	"errors"
	"sync"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/vectorpack"
	"github.com/turbopuffer/tpuf-benchmark/pkg/vectorpack/fetch"
)

// A definition shares one verified pack across its templates. Listing and
// parsing a definition never download vectors. First use sets the format.
type wikiQwen3 struct {
	cfg  Config
	once sync.Once
	dims int
	kind string
	pack *vectorpack.Pack
	err  error
}

func (w *wikiQwen3) FuncMap(ctx context.Context) template.FuncMap {
	vector := func(row, dims int, kind string) (string, error) {
		w.once.Do(func() {
			w.dims, w.kind = dims, kind
			corpus, _ := vectorpack.Lookup(vectorpack.WikiID)
			w.pack, w.err = corpus.Open(ctx, w.cfg.CacheDir, w.cfg.DocumentCount, dims, kind, fetch.Get)
			if w.err == nil {
				context.AfterFunc(ctx, w.pack.Close)
			}
		})
		if w.err != nil {
			return "", w.err
		}
		if dims != w.dims || kind != w.kind {
			return "", errors.New("use the same WikiQwen3 vector type and dimensions throughout the benchmark")
		}
		v, err := w.pack.Vector(row)
		if err != nil {
			return "", err
		}
		return vectorToString(v, dims), nil
	}
	next := MonotonicIDs()
	return template.FuncMap{
		"wiki_document": func(id uint64, dims int, kind string) (string, error) {
			if id < 1 || id > uint64(w.cfg.DocumentCount) {
				return "", errors.New("WikiQwen3 document ID outside setup corpus")
			}
			return vector(vectorpack.Document(int(id)), dims, kind)
		},
		"wiki_query": func(dims int, kind string) (string, error) {
			return vector(vectorpack.Query(int(next()-1)), dims, kind)
		},
	}
}

package datasource

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"net/url"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"text/template"

	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
)

// CohereMSMarco streams Parquet fields for text and hybrid benchmarks.
// The msmarco_document and msmarco_query helpers use pinned vectors for
// reproducible retrieval by ID, independent of the streaming cursors.
func CohereMSMarco(ctx context.Context, cfg Config) Source {
	cfg.ParseConcurrency = max(1, cfg.ParseConcurrency)
	return &cohereMSMarcoEmbeddings{
		dd:             newDownloader(cfg),
		passageVectors: passageVectors{cfg: cfg, source: catalog.MSMarcoID, prefix: "msmarco"},
	}
}

type cohereMSMarcoEmbeddings struct {
	dd *downloader
	passageVectors
}

// cohereMSMarcoQuery pairs an MSMarco query string with its embedding so hybrid
// templates can use both in a single multi-query request.
type cohereMSMarcoQuery struct {
	text string
	vec  []float32
}

func (q cohereMSMarcoQuery) Text() string {
	return q.text
}

func (q cohereMSMarcoQuery) Vector(dims int) string {
	return vectorToString(q.vec, dims)
}

var _ Source = (*cohereMSMarcoEmbeddings)(nil)

func (c *cohereMSMarcoEmbeddings) FuncMap(ctx context.Context) template.FuncMap {
	nextVec := lazyPull2(func() iter.Seq2[[]float32, error] {
		return parsingAndDownloadingIterator(ctx, c.dd,
			cohereMSMarcoPassageURLs(), parseCohereMSMarcoVectors)
	})
	nextText := lazyPull2(func() iter.Seq2[string, error] {
		return parsingAndDownloadingIterator(ctx, c.dd,
			cohereMSMarcoPassageURLs(), parseCohereMSMarcoTexts)
	})
	nextTitle := lazyPull2(func() iter.Seq2[string, error] {
		return parsingAndDownloadingIterator(ctx, c.dd,
			cohereMSMarcoPassageURLs(), parseCohereMSMarcoTitles)
	})
	nextURL := lazyPull2(func() iter.Seq2[string, error] {
		return parsingAndDownloadingIterator(ctx, c.dd,
			cohereMSMarcoPassageURLs(), parseCohereMSMarcoURLs)
	})
	// Keep the original cache key and query order for streaming benchmarks.
	loadQueries := sync.OnceValues(func() ([]cohereMSMarcoQuery, error) {
		const queryURL = "https://huggingface.co/datasets/Cohere/msmarco-v2.1-embed-english-v3/resolve/main/" + catalog.MSMarcoQueryPath + "?download=true"
		path, err := c.dd.maybeDownloadFile(ctx, "queries.parquet", queryURL, c.dd.cfg.Hooks, nil)
		if err != nil {
			return nil, err
		}
		return readMSMarcoQueries(path)
	})
	var queryIdx atomic.Uint64
	nextQuery := func() cohereMSMarcoQuery {
		queries, err := loadQueries()
		if err != nil {
			panic(err)
		}
		idx := queryIdx.Add(1) - 1
		return queries[idx%uint64(len(queries))]
	}

	funcs := c.passageVectors.FuncMap(ctx)
	maps.Copy(funcs, template.FuncMap{
		"text": func() string {
			text, err, ok := nextText()
			if !ok {
				panic("text source exhausted")
			} else if err != nil {
				panic(err)
			}
			return text
		},
		"title": func() string {
			title, err, ok := nextTitle()
			if !ok {
				panic("title source exhausted")
			} else if err != nil {
				panic(err)
			}
			return title
		},
		"url": func() string {
			url, err, ok := nextURL()
			if !ok {
				panic("url source exhausted")
			} else if err != nil {
				panic(err)
			}
			return url
		},
		"vector": func(dims int) string {
			vec, err, ok := nextVec()
			if !ok {
				panic("vector source exhausted")
			} else if err != nil {
				panic(err)
			}
			return vectorToString(vec, dims)
		},
		"query":           nextQuery,
		"full_text_query": func() string { return nextQuery().text },
	})
	return funcs
}

// cohereMSMarcoPassageURLs returns a sequence of (name, url) pairs for the
// Cohere MSMarco v2.1 passage embeddings.
func cohereMSMarcoPassageURLs() iter.Seq2[string, string] {
	const fileCount = 60

	urlBase := url.URL{
		Scheme:   "https",
		Host:     "huggingface.co",
		Path:     "/datasets/Cohere/msmarco-v2.1-embed-english-v3/resolve/main/passages_parquet/",
		RawQuery: "download=true",
	}

	return func(yield func(string, string) bool) {
		for i := range fileCount {
			name := fmt.Sprintf("msmarco_v2.1_doc_segmented_%02d.parquet", i)
			u := urlBase
			u.Path = path.Join(u.Path, name)
			if !yield(name, u.String()) {
				return
			}
		}
	}
}

// parseCohereMSMarcoVectors parses the embedding column from an MSMarco v2.1
// passages parquet file. The "emb" column (index 7) contains 1024-dimensional
// float32 embeddings stored as a repeated/sequence field.
func parseCohereMSMarcoVectors(mmapped *MemoryMappedFile) (iter.Seq[[]float32], error) {
	const column = 7
	const dims = 1024

	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, err
	}
	return f.float32Vectors(column, dims)
}

// parseCohereMSMarcoTexts parses the "segment" column (index 4) from an
// MSMarco v2.1 passages parquet file, yielding the text of each passage segment.
func parseCohereMSMarcoTexts(mmapped *MemoryMappedFile) (iter.Seq[string], error) {
	const column = 4

	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, err
	}
	return f.strings(column)
}

// parseCohereMSMarcoTitles parses the "title" column (index 2) from an
// MSMarco v2.1 passages parquet file, yielding the title of the document each
// passage segment belongs to.
func parseCohereMSMarcoTitles(mmapped *MemoryMappedFile) (iter.Seq[string], error) {
	const column = 2

	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, err
	}
	return f.strings(column)
}

// parseCohereMSMarcoURLs parses the "url" column (index 1) from an MSMarco
// v2.1 passages parquet file, yielding the URL of the document each passage
// segment belongs to. Files are sorted by URL.
func parseCohereMSMarcoURLs(mmapped *MemoryMappedFile) (iter.Seq[string], error) {
	const column = 1

	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, err
	}
	return f.strings(column)
}

// Both readers use the same TREC file. Keep text and vector paired in file
// order. Only the pinned reader partitions queries between load and recall.
func readMSMarcoQueries(path string) ([]cohereMSMarcoQuery, error) {
	m, err := MemoryMapFile(path)
	if err != nil {
		return nil, err
	}
	defer m.Unmap()
	f, err := openParquetFile(m)
	if err != nil {
		return nil, err
	}
	const textColumn, embColumn, dims = 1, 3, 1024
	texts, err := f.strings(textColumn)
	if err != nil {
		return nil, err
	}
	vectors, err := f.float32Vectors(embColumn, dims)
	if err != nil {
		return nil, err
	}
	queryTexts, embeddings := slices.Collect(texts), slices.Collect(vectors)
	if len(queryTexts) == 0 || len(queryTexts) != len(embeddings) {
		return nil, fmt.Errorf("MS MARCO queries: got %d texts and %d embeddings", len(queryTexts), len(embeddings))
	}
	queries := make([]cohereMSMarcoQuery, len(queryTexts))
	for i, text := range queryTexts {
		queries[i] = cohereMSMarcoQuery{text: text, vec: embeddings[i]}
	}
	return queries, nil
}

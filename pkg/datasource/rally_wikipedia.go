package datasource

import (
	"bufio"
	"compress/bzip2"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/template"
)

const (
	rallyWikipediaCorpusURL  = "https://rally-tracks.elastic.co/wikipedia/pages.json.bz2"
	rallyWikipediaQueriesURL = "https://raw.githubusercontent.com/elastic/rally-tracks/83fd2292df86e841e7707cd47c4e588dd97ebe95/wikipedia/queries.csv"
	rallyWikipediaQueryBatch = 100_000
	rallyWikipediaQuerySeed  = 42
)

type rallyWikipedia struct {
	dd *downloader
}

type rallyWikipediaDocument struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

func (d *rallyWikipedia) FuncMap(ctx context.Context) template.FuncMap {
	var (
		docMu      sync.Mutex
		docFile    *os.File
		docReader  *bufio.Reader
		docErr     error
		queryOnce  sync.Once
		queryErr   error
		queries    []string
		queryIndex atomic.Uint64
	)
	return template.FuncMap{
		"rally_wikipedia_document": func() (string, error) {
			docMu.Lock()
			defer docMu.Unlock()
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if docReader == nil && docErr == nil {
				docFile, docErr = d.open(ctx, "rally-wikipedia-pages.json.bz2", rallyWikipediaCorpusURL)
				if docErr == nil {
					docReader = bufio.NewReader(bzip2.NewReader(bufio.NewReaderSize(docFile, 1<<20)))
					file := docFile
					context.AfterFunc(ctx, func() { _ = file.Close() })
				}
			}
			if docErr != nil {
				return "", docErr
			}
			doc, err := readRallyWikipediaDocument(docReader)
			if err != nil {
				docErr = fmt.Errorf("reading Rally Wikipedia corpus: %w", err)
				return "", docErr
			}
			data, err := json.Marshal(doc)
			return string(data), err
		},
		"rally_wikipedia_query": func() (string, error) {
			queryOnce.Do(func() {
				f, err := d.open(ctx, "rally-wikipedia-83fd229-queries.csv", rallyWikipediaQueriesURL)
				if err != nil {
					queryErr = err
					return
				}
				defer f.Close()
				queries, queryErr = sampleRallyWikipediaQueries(f, rallyWikipediaQueryBatch, rallyWikipediaQuerySeed)
			})
			if queryErr != nil {
				return "", queryErr
			}
			return queries[(queryIndex.Add(1)-1)%uint64(len(queries))], nil
		},
	}
}

func (d *rallyWikipedia) open(ctx context.Context, key, url string) (*os.File, error) {
	file, err := d.dd.maybeDownloadFile(ctx, key, url, d.dd.cfg.Hooks)
	if err != nil {
		return nil, err
	}
	return os.Open(file)
}

func readRallyWikipediaDocument(r *bufio.Reader) (rallyWikipediaDocument, error) {
	var doc rallyWikipediaDocument
	metaLine, err := r.ReadBytes('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(metaLine) != 0 {
			return doc, io.ErrUnexpectedEOF
		}
		return doc, err
	}
	var meta struct {
		Index struct {
			ID string `json:"_id"`
		} `json:"index"`
	}
	if err := json.Unmarshal(metaLine, &meta); err != nil {
		return doc, fmt.Errorf("bulk action: %w", err)
	}
	if meta.Index.ID == "" {
		return doc, errors.New("bulk action has no index ID")
	}
	source, err := r.ReadBytes('\n')
	if err != nil {
		if !errors.Is(err, io.EOF) {
			return doc, err
		}
		if len(source) == 0 {
			return doc, io.ErrUnexpectedEOF
		}
	}
	if err := json.Unmarshal(source, &doc); err != nil {
		return doc, fmt.Errorf("bulk source: %w", err)
	}
	if doc.Title == "" {
		return doc, errors.New("bulk source has no title")
	}
	// Rally IDs are titles, which may exceed turbopuffer's 64-byte ID limit.
	id := sha256.Sum256([]byte(meta.Index.ID))
	doc.ID = hex.EncodeToString(id[:])
	return doc, nil
}

var rallyQuerySeparators = regexp.MustCompile("[^0-9a-zA-Z]+")

func sampleRallyWikipediaQueries(r io.Reader, count int, seed uint32) ([]string, error) {
	reader := csv.NewReader(r)
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("query CSV header: %w", err)
	}
	if len(header) != 2 || header[0] != "query" || header[1] != "probability" {
		return nil, errors.New("expected query,probability CSV header")
	}
	var queries []string
	var cumulative []float64
	total := 0.0
	for row := 2; ; row++ {
		fields, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("query CSV row %d: %w", row, err)
		}
		weight, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || weight < 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
			return nil, fmt.Errorf("invalid query weight on row %d: %q", row, fields[1])
		}
		total += weight
		queries = append(queries, strings.ToLower(rallyQuerySeparators.ReplaceAllString(fields[0], " ")))
		cumulative = append(cumulative, total)
	}
	if total <= 0 || math.IsInf(total, 0) {
		return nil, errors.New("query weights must have positive finite total")
	}
	rng := newRallyRandom(seed)
	result := make([]string, count)
	for i := range result {
		target := rng.float64() * total
		j := sort.Search(len(cumulative)-1, func(j int) bool { return cumulative[j] > target })
		result[i] = queries[j]
	}
	return result, nil
}

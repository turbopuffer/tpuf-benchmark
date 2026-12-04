package datasource

import (
	"bufio"
	"compress/bzip2"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"text/template"
)

const (
	rallyPassageCorpusKey  = "rally-msmarco-passage-documents3.json.bz2"
	rallyPassageCorpusURL  = "https://rally-tracks.elastic.co/msmarco-passage-ranking/documents3.json.bz2"
	rallyPassageQueriesKey = "rally-msmarco-passage-cda5481-queries.json"
	rallyPassageQueriesURL = "https://raw.githubusercontent.com/elastic/rally-tracks/cda54814728f5de2b042f7dee227b3d20181626c/msmarco-passage-ranking/queries.json"
)

type rallyMSMARCOPassage struct {
	dd *downloader
}

func (d *rallyMSMARCOPassage) FuncMap(ctx context.Context) template.FuncMap {
	var (
		docMu      sync.Mutex
		reader     *bufio.Reader
		docErr     error
		queryOnce  sync.Once
		queries    []string
		queryErr   error
		queryIndex atomic.Uint64
	)
	return template.FuncMap{
		"rally_passage_document": func() (string, error) {
			docMu.Lock()
			defer docMu.Unlock()
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if reader == nil && docErr == nil {
				var f *os.File
				f, docErr = d.open(ctx, rallyPassageCorpusKey, rallyPassageCorpusURL)
				if docErr == nil {
					reader = bufio.NewReader(bzip2.NewReader(bufio.NewReaderSize(f, 1<<20)))
					context.AfterFunc(ctx, func() { _ = f.Close() })
				}
			}
			if docErr != nil {
				return "", docErr
			}
			var doc string
			doc, docErr = readRallyPassageDocument(reader)
			return doc, docErr
		},
		"rally_passage_query": func() (string, error) {
			queryOnce.Do(func() {
				f, err := d.open(ctx, rallyPassageQueriesKey, rallyPassageQueriesURL)
				if err != nil {
					queryErr = err
					return
				}
				defer f.Close()
				queries, queryErr = loadRallyPassageQueries(f)
			})
			if queryErr != nil {
				return "", queryErr
			}
			return queries[(queryIndex.Add(1)-1)%uint64(len(queries))], nil
		},
	}
}

func (d *rallyMSMARCOPassage) open(ctx context.Context, key, url string) (*os.File, error) {
	path, err := d.dd.maybeDownloadFile(ctx, key, url, d.dd.cfg.Hooks)
	if err != nil {
		return nil, err
	}
	return os.Open(path)
}

func readRallyPassageDocument(r *bufio.Reader) (string, error) {
	line, err := r.ReadBytes('\n')
	if err != nil && (!errors.Is(err, io.EOF) || len(line) == 0) {
		return "", err
	}
	var doc struct {
		ID   string  `json:"id"`
		Text *string `json:"text"`
	}
	if err := json.Unmarshal(line, &doc); err != nil {
		return "", fmt.Errorf("decoding Rally passage: %w", err)
	}
	if doc.ID == "" || doc.Text == nil {
		return "", errors.New("Rally passage must have an ID and text")
	}
	body, err := json.Marshal(doc)
	return string(body), err
}

func loadRallyPassageQueries(r io.Reader) ([]string, error) {
	var rows []struct {
		Query *string `json:"query"`
	}
	dec := json.NewDecoder(r)
	if err := dec.Decode(&rows); err != nil {
		return nil, fmt.Errorf("decoding Rally queries: %w", err)
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after Rally queries")
	}
	if len(rows) == 0 {
		return nil, errors.New("Rally query file is empty")
	}
	queries := make([]string, len(rows))
	for i, row := range rows {
		if row.Query == nil {
			return nil, fmt.Errorf("Rally query at index %d has no query text", i)
		}
		queries[i] = *row.Query
	}
	return queries, nil
}

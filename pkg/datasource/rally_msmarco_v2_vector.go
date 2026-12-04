package datasource

import (
	"bufio"
	"compress/bzip2"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/template"

	"github.com/klauspost/compress/zstd"
)

const rallyV2BaseURL = "https://rally-tracks.elastic.co/cohere-msmarco-v2-embed-english-v3/"
const rallyV2QueryURL = "https://raw.githubusercontent.com/elastic/rally-tracks/cda54814728f5de2b042f7dee227b3d20181626c/msmarco-v2-vector/"
const rallyV2VectorBytes = 1024 * 4

var rallyV2Corpus = []string{
	"cohere-documents-01_base64.json.zst",
	"cohere-documents-02_base64.json.zst",
	"cohere-documents-03_base64.json.zst",
	"cohere-documents-04_base64_1M.json.zst",
}

type rallyMSMARCOV2Vector struct {
	dd   *downloader
	seed uint64
}

func (d *rallyMSMARCOV2Vector) open(ctx context.Context, base, name string) (*os.File, error) {
	path, err := d.dd.maybeDownloadFile(ctx, "rally-msmarco-v2-"+name, base+name, d.dd.cfg.Hooks)
	if err != nil {
		return nil, err
	}
	return os.Open(path)
}

func (d *rallyMSMARCOV2Vector) FuncMap(ctx context.Context) template.FuncMap {
	var (
		docMu   sync.Mutex
		nextDoc func() (string, error, bool)
		once    sync.Once
		queries []string
		loadErr error
		index   atomic.Uint64
	)
	return template.FuncMap{
		"rally_v2_document": func() (string, error) {
			docMu.Lock()
			defer docMu.Unlock()
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if nextDoc == nil {
				next, stop := iter.Pull2(d.documents(ctx))
				nextDoc = next
				context.AfterFunc(ctx, func() {
					docMu.Lock()
					defer docMu.Unlock()
					stop()
				})
			}
			doc, err, ok := nextDoc()
			if !ok {
				return "", io.EOF
			}
			return doc, err
		},
		"rally_v2_query": func() (string, error) {
			once.Do(func() {
				f, err := d.open(ctx, rallyV2QueryURL, "queries.json.bz2")
				if err != nil {
					loadErr = err
					return
				}
				defer f.Close()
				queries, loadErr = loadRallyV2Queries(bzip2.NewReader(f))
				rng := rand.New(rand.NewPCG(d.seed, 0))
				rng.Shuffle(len(queries), func(i, j int) { queries[i], queries[j] = queries[j], queries[i] })
			})
			if loadErr != nil {
				return "", loadErr
			}
			return queries[(index.Add(1)-1)%uint64(len(queries))], nil
		},
	}
}

func (d *rallyMSMARCOV2Vector) documents(ctx context.Context) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for _, name := range rallyV2Corpus {
			f, err := d.open(ctx, rallyV2BaseURL, name)
			if err != nil {
				yield("", err)
				return
			}
			zr, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(2))
			if err != nil {
				f.Close()
				yield("", err)
				return
			}
			scanner := bufio.NewScanner(zr)
			scanner.Buffer(make([]byte, 64<<10), 1<<20)
			for ctx.Err() == nil && scanner.Scan() {
				doc, err := renderRallyV2Document(scanner.Bytes())
				if !yield(doc, err) || err != nil {
					zr.Close()
					f.Close()
					return
				}
			}
			err = scanner.Err()
			zr.Close()
			f.Close()
			if err != nil {
				yield("", err)
				return
			}
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
		}
	}
}

func renderRallyV2Document(line []byte) (string, error) {
	var doc struct {
		ID  string `json:"docid"`
		Emb string `json:"emb"`
	}
	if err := json.Unmarshal(line, &doc); err != nil {
		return "", err
	}
	id, err := rallyV2ID(doc.ID)
	if err != nil {
		return "", err
	}
	var vector [rallyV2VectorBytes]byte
	if len(doc.Emb) != base64.StdEncoding.EncodedLen(len(vector)) {
		return "", fmt.Errorf("document %s has invalid embedding length %d", doc.ID, len(doc.Emb))
	}
	n, err := base64.StdEncoding.Decode(vector[:], []byte(doc.Emb))
	if err != nil || n != len(vector) {
		return "", fmt.Errorf("document %s has invalid embedding", doc.ID)
	}
	for i := 0; i < len(vector); i += 4 {
		binary.LittleEndian.PutUint32(vector[i:], binary.BigEndian.Uint32(vector[i:]))
	}
	return `{"id":` + strconv.FormatInt(id, 10) + `,"vector":"` + base64.StdEncoding.EncodeToString(vector[:]) + `"}`, nil
}

func rallyV2ID(raw string) (int64, error) {
	prefix, suffix, ok := strings.Cut(raw, "_")
	a, errA := strconv.ParseUint(prefix, 10, 31)
	b, errB := strconv.ParseUint(suffix, 10, 32)
	if !ok || errA != nil || errB != nil {
		return 0, fmt.Errorf("invalid MSMARCO v2 docid %q", raw)
	}
	return int64(a<<32 | b), nil
}

func loadRallyV2Queries(reader io.Reader) ([]string, error) {
	decoder := json.NewDecoder(reader)
	var queries []string
	for decoder.More() {
		var vector []float32
		if err := decoder.Decode(&vector); err != nil {
			return nil, err
		}
		if len(vector) != 1024 {
			return nil, fmt.Errorf("query has %d dimensions, want 1024", len(vector))
		}
		queries = append(queries, vectorToString(vector, 1024))
	}
	if len(queries) == 0 {
		return nil, fmt.Errorf("no MSMARCO v2 throughput queries")
	}
	return queries, nil
}

func (d *rallyMSMARCOV2Vector) LoadGroundTruth(ctx context.Context, variant string) ([]QuerySample, error) {
	if variant != "10m" {
		return nil, fmt.Errorf("unsupported MSMARCO v2 recall corpus %q", variant)
	}
	f, err := d.open(ctx, rallyV2QueryURL, "queries-recall-10m.json.bz2")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return loadRallyV2Recall(bzip2.NewReader(f))
}

func loadRallyV2Recall(reader io.Reader) ([]QuerySample, error) {
	decoder := json.NewDecoder(reader)
	var samples []QuerySample
	for decoder.More() {
		var query struct {
			Emb []float32           `json:"emb"`
			IDs [][]json.RawMessage `json:"ids"`
		}
		if err := decoder.Decode(&query); err != nil {
			return nil, err
		}
		if len(query.Emb) != 1024 || len(query.IDs) < 10 {
			return nil, fmt.Errorf("invalid MSMARCO v2 recall query: %d dimensions and %d neighbors", len(query.Emb), len(query.IDs))
		}
		neighbors := make([]int64, 0, 10)
		for _, pair := range query.IDs[:10] {
			var rawID string
			if len(pair) != 2 || json.Unmarshal(pair[0], &rawID) != nil {
				return nil, fmt.Errorf("invalid MSMARCO v2 recall neighbor")
			}
			id, err := rallyV2ID(rawID)
			if err != nil {
				return nil, err
			}
			neighbors = append(neighbors, id)
		}
		samples = append(samples, QuerySample{Vector: vectorToString(query.Emb, 1024), Neighbors: neighbors})
	}
	if len(samples) != 76 {
		return nil, fmt.Errorf("got %d MSMARCO v2 recall queries, want 76", len(samples))
	}
	return samples, nil
}

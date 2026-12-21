package datasource

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
	"github.com/x448/float16"
)

const vectorBytes = 1024 * 2 // One native f16 row.

// Vectors provides concurrent, repeatable access by logical row. Documents
// stay on disk. The small set of MS MARCO query embeddings fits in memory.
type Vectors struct {
	files     []*os.File
	temporary string
	queries   []cohereMSMarcoQuery
	corpus    catalog.Corpus
	docs, dim int
	kind      string
}

// OpenVectors verifies the files needed for a benchmark before it starts.
// Set DocumentCount to zero to load only the files needed for queries.
// Pass catalog.Document(id), catalog.Query(sequence), or
// catalog.Probe(family, sample) to Vector. Close the reader after all calls.
func OpenVectors(ctx context.Context, cfg Config, source string, dim int, kind string) (*Vectors, error) {
	c, ok := catalog.Lookup(source)
	if !ok || !catalog.Supported(dim, kind) || cfg.CacheDir == "" || cfg.DocumentCount < 0 || cfg.DocumentCount > c.MaxDocuments() {
		return nil, errors.New("invalid embedding configuration")
	}
	d := newDownloader(cfg)
	base := "https://huggingface.co/datasets/" + c.Dataset + "/resolve/" + c.Revision + "/"
	file := func(path, hash string, size int64) (string, error) {
		return d.maybeDownloadFile(ctx, hash, base+path+"?download=true", cfg.Hooks, &fileCheck{size, hash})
	}
	p := &Vectors{corpus: c, docs: cfg.DocumentCount, dim: dim, kind: kind}
	if c.HasQueries() {
		path, err := file(catalog.MSMarcoQueryPath, catalog.MSMarcoQuerySHA256, catalog.MSMarcoQueryBytes)
		if err != nil {
			return nil, fmt.Errorf("opening MS MARCO queries: %w", err)
		}
		p.queries, err = readMSMarcoQueries(path)
		if err != nil {
			return nil, err
		}
		if len(p.queries) != catalog.MSMarcoQueries {
			return nil, fmt.Errorf("unexpected MS MARCO query count: %d", len(p.queries))
		}
	}
	// Wikipedia's Parquet pages cannot be addressed by row. Build one
	// temporary file in catalog order before any timed requests.
	remaining := int(c.TemporaryBytes(cfg.DocumentCount) / vectorBytes)
	if c.ID == catalog.WikiID {
		index, err := os.CreateTemp("", "tpuf-wiki-*.f16")
		if err != nil {
			return nil, err
		}
		p.files = []*os.File{index}
		// Unlink now so interrupted runs release space on Unix. Windows
		// needs the handle closed before the file can be removed.
		if err := os.Remove(index.Name()); err != nil {
			p.temporary = index.Name()
		}
	}
	for _, shard := range c.Shards(cfg.DocumentCount) {
		path, err := file(shard.Path, shard.SHA256, shard.Size)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("opening %s: %w", shard.Path, err)
		}
		if c.ID == catalog.WikiID {
			rows := min(shard.Rows, remaining)
			if err := appendWikiRows(ctx, p.files[0], path, rows); err != nil {
				p.Close()
				return nil, fmt.Errorf("indexing %s: %w", shard.Path, err)
			}
			remaining -= rows
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			p.Close()
			return nil, err
		}
		p.files = append(p.files, f)
	}
	return p, nil
}

func (p *Vectors) Close() {
	for _, f := range p.files {
		f.Close()
	}
	if p.temporary != "" {
		os.Remove(p.temporary)
		p.temporary = ""
	}
}

// Vector returns a fresh slice suitable for a cosine-distance API request.
func (p *Vectors) Vector(row catalog.Row) ([]float32, error) {
	return p.vectorAs(row, p.dim, p.kind)
}

// vectorAs lets templates choose the output format after the files have
// been opened and verified, without a second pass over the dataset.
func (p *Vectors) vectorAs(row catalog.Row, dim int, kind string) ([]float32, error) {
	if !catalog.Supported(dim, kind) {
		return nil, errors.New("unsupported vector format")
	}
	loc, err := p.corpus.Locate(row, p.docs)
	if err != nil {
		return nil, err
	}
	if loc.QueryIndex >= 0 {
		// Quantization and callers may mutate the returned slice.
		v := slices.Clone(p.queries[loc.QueryIndex].vec[:dim])
		return formatVector(v, kind == "i8")
	}
	var buf [vectorBytes]byte
	if _, err := p.files[loc.Shard].ReadAt(buf[:2*dim], loc.Offset); err != nil {
		return nil, err
	}
	return decodeFloat16(buf[:2*dim], kind == "i8")
}

func decodeFloat16(data []byte, quantize bool) ([]float32, error) {
	v := make([]float32, len(data)/2)
	for i := range v {
		v[i] = float16.Frombits(binary.LittleEndian.Uint16(data[2*i:])).Float32()
	}
	return formatVector(v, quantize)
}

func formatVector(v []float32, quantize bool) ([]float32, error) {
	var peak float64
	for _, x := range v {
		peak = max(peak, math.Abs(float64(x)))
	}
	if math.IsInf(peak, 0) || math.IsNaN(peak) {
		return nil, errors.New("non-finite vector")
	}
	if peak == 0 {
		return nil, errors.New("empty vector")
	}
	if quantize {
		for i, x := range v {
			v[i] = float32(math.Round(float64(x) * 127 / peak))
		}
	}
	return v, nil
}

// appendWikiRows reuses the streaming reader's Parquet decoder. Keep only
// the requested prefix of the last shard, including the two held-out banks.
func appendWikiRows(ctx context.Context, dst *os.File, path string, rows int) error {
	m, err := MemoryMapFile(path)
	if err != nil {
		return err
	}
	defer m.Unmap()
	vectors, err := parseCohereWikipediaEmbeddingsVectors(m)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(dst, 1<<20)
	var buf [vectorBytes]byte
	for v := range vectors {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i, x := range v {
			binary.LittleEndian.PutUint16(buf[2*i:], float16.Fromfloat32(x).Bits())
		}
		if _, err := w.Write(buf[:]); err != nil {
			return err
		}
		rows--
		if rows == 0 {
			return w.Flush()
		}
	}
	return fmt.Errorf("missing %d Wikipedia vectors", rows)
}

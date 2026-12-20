package vectorpack

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
)

// Fetch is nil for a cache-only run. No credentials or study inputs are
// passed to the downloader.
type Fetch func(context.Context, string) (io.ReadCloser, error)

// Pack supports concurrent random access without holding the corpus in RAM.
type Pack struct {
	files     []*os.File
	corpus    Corpus
	docs, dim int
	quantize  bool
}

// Open verifies every required file before making any vectors available.
func (c Corpus) Open(ctx context.Context, dir string, docs, dim int, kind string, fetch Fetch) (*Pack, error) {
	shards := c.required(docs)
	if len(shards) == 0 || !Supported(dim, kind) || dir == "" {
		return nil, errors.New("unsupported vector pack configuration")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	p := &Pack{corpus: c, docs: docs, dim: dim, quantize: kind == "i8"}
	base := "https://huggingface.co/datasets/" + c.Dataset + "/resolve/" + c.Revision + "/"
	for _, s := range shards {
		f, err := s.open(ctx, dir, base, fetch)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("open %s: %w", s.path, err)
		}
		p.files = append(p.files, f)
	}
	return p, nil
}

func (p *Pack) Close() {
	for _, f := range p.files {
		f.Close()
	}
}

func (s shard) open(ctx context.Context, dir, base string, fetch Fetch) (*os.File, error) {
	path := filepath.Join(dir, s.sha256)
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return nil, errors.New("expected a regular vector file")
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		if err = s.verify(ctx, f, io.Discard); err != nil {
			f.Close()
			return nil, err
		}
		return f, nil
	case !os.IsNotExist(err) || fetch == nil:
		return nil, err
	}
	body, err := fetch(ctx, base+s.path)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	tmp, err := os.CreateTemp(dir, ".vectors-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(tmp.Name())
	err = s.verify(ctx, body, tmp)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return nil, err
	}
	return os.Open(path)
}

type checkedReader struct {
	ctx context.Context
	r   io.Reader
}

func (c checkedReader) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(b)
}

func (s shard) verify(ctx context.Context, r io.Reader, w io.Writer) error {
	size := int64(header) + int64(s.rows)*rowBytes
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(checkedReader{ctx, r}, size+1))
	if err != nil {
		return err
	}
	if n != size || fmt.Sprintf("%x", h.Sum(nil)) != s.sha256 {
		return errors.New("vector file size or checksum mismatch")
	}
	return nil
}

// The load and probe banks precede all indexed rows. IDs are one-based.
// Each of up to 16 families has room for 512 independent recall probes.
func Document(id int) int          { return 2*bank + id - 1 }
func Query(seq int) int            { return bank + seq%bank }
func Probe(family, sample int) int { return family*512 + sample }

// locate maps a validated logical row to its file and byte offset.
func (c Corpus) locate(row int) (int, int64) {
	if c.Dataset == msDataset {
		row = msMarcoRow(row)
	}
	i := 0
	for row >= c.shards[i].rows {
		row -= c.shards[i].rows
		i++
	}
	return i, int64(header) + int64(row)*rowBytes
}

// Vector returns a fresh slice suitable for a cosine-distance API request.
func (p *Pack) Vector(row int) ([]float32, error) {
	if row < 0 || row >= Document(p.docs+1) {
		return nil, errors.New("vector index out of bounds")
	}
	i, offset := p.corpus.locate(row)
	var buf [rowBytes]byte
	if _, err := p.files[i].ReadAt(buf[:2*p.dim], offset); err != nil {
		return nil, err
	}
	return decode(buf[:2*p.dim], p.quantize)
}

func decode(data []byte, quantize bool) ([]float32, error) {
	v := make([]float32, len(data)/2)
	var peak float64
	for i := range v {
		bits := binary.LittleEndian.Uint16(data[2*i:])
		exp := (bits >> 10) & 31
		if exp == 31 {
			return nil, errors.New("non-finite vector")
		}
		// Every finite binary16 value is exactly representable as binary32.
		if exp == 0 {
			v[i] = float32(bits&1023) * (1.0 / (1 << 24))
		} else {
			v[i] = math.Float32frombits(uint32(exp+112)<<23 | uint32(bits&1023)<<13)
		}
		if bits>>15 != 0 {
			v[i] = -v[i]
		}
		peak = max(peak, math.Abs(float64(v[i])))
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

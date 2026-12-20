package vectorpack

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDecode(t *testing.T) {
	var data []byte
	for _, bits := range []uint16{0, 1, 0x3c00, 0xb800, 0x4000} {
		data = binary.LittleEndian.AppendUint16(data, bits)
	}
	got, err := decode(data, false)
	if err != nil || !slices.Equal(got, []float32{0, float32(math.Ldexp(1, -24)), 1, -0.5, 2}) {
		t.Fatal(got, err)
	}
	got, err = decode(data, true)
	if err != nil || !slices.Equal(got, []float32{0, 0, 64, -32, 127}) {
		t.Fatal(got, err)
	}
	for _, invalid := range [][]byte{{0, 0}, {0, 124}, {1, 124}} {
		if _, err := decode(invalid, true); err == nil {
			t.Fatal("invalid vector accepted")
		}
	}
}

func TestVerifiedCache(t *testing.T) {
	data := make([]byte, header+rowBytes)
	binary.LittleEndian.PutUint16(data[header:], 0x3c00)
	s := shard{"example.npy", 1, fmt.Sprintf("%x", sha256.Sum256(data))}
	dir := t.TempDir()
	fetch := func(ctx context.Context, url string) (io.ReadCloser, error) {
		if url != "test/example.npy" {
			t.Fatal(url)
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	for _, get := range []Fetch{fetch, nil} {
		f, err := s.open(t.Context(), dir, "test/", get)
		if err != nil {
			t.Fatal(err)
		}
		p := Pack{corpus: Corpus{shards: []shard{s}}, files: []*os.File{f}, docs: 1, dim: 512}
		v, err := p.Vector(0)
		if err != nil || len(v) != 512 || v[0] != 1 {
			t.Fatal(err)
		}
		if _, err = p.Vector(Document(2)); err == nil {
			t.Fatal("read past end")
		}
		p.Close()
	}
	path := filepath.Join(dir, s.sha256)
	data[header] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.open(t.Context(), dir, "test/", nil); err == nil {
		t.Fatal("accepted corrupt cache")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := s.open(t.Context(), dir, "test/", fetch); err == nil {
		t.Fatal("accepted corrupt download")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal("partial file retained")
	}
}

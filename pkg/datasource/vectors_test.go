package datasource

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource/catalog"
)

func TestDecodeFloat16(t *testing.T) {
	var data []byte
	for _, bits := range []uint16{0, 1, 0x3c00, 0xb800, 0x4000} {
		data = binary.LittleEndian.AppendUint16(data, bits)
	}
	got, err := decodeFloat16(data, false)
	if err != nil || !slices.Equal(got, []float32{0, float32(math.Ldexp(1, -24)), 1, -0.5, 2}) {
		t.Fatal(got, err)
	}
	got, err = decodeFloat16(data, true)
	if err != nil || !slices.Equal(got, []float32{0, 0, 64, -32, 127}) {
		t.Fatal(got, err)
	}
	for _, invalid := range [][]byte{{0, 0}, {0, 124}, {1, 124}} {
		if _, err := decodeFloat16(invalid, true); err == nil {
			t.Fatal("invalid vector accepted")
		}
	}
}

func TestVerifiedCache(t *testing.T) {
	data := []byte("public vectors")
	check := &fileCheck{int64(len(data)), fmt.Sprintf("%x", sha256.Sum256(data))}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(data)
	}))
	defer srv.Close()
	d := newDownloader(Config{CacheDir: t.TempDir()})
	get := func() (string, error) {
		return d.maybeDownloadFile(t.Context(), check.sha256, srv.URL, Hooks{}, check)
	}
	d.cfg.CacheOnly = true
	if _, err := get(); !os.IsNotExist(err) {
		t.Fatalf("expected a cache miss, got %v", err)
	}
	d.cfg.CacheOnly = false
	path, err := get()
	if err != nil {
		t.Fatal(err)
	}
	d.cfg.CacheOnly = true
	if _, err := get(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte{0}, len(data)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := get(); err == nil {
		t.Fatal("accepted corrupt cache")
	}
	d.cfg.CacheOnly = false
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check.sha256 = "wrong"
	if _, err := get(); err == nil {
		t.Fatal("accepted corrupt download")
	}
	if entries, err := os.ReadDir(d.cfg.CacheDir); err != nil || len(entries) != 0 {
		t.Fatal("partial file retained")
	}
}

func TestMSMarcoQueryVectors(t *testing.T) {
	// Match the query file's first four columns. Use distinct coordinates
	// to catch row aliasing and accidental reuse of passage vectors.
	type row struct {
		ID   int64
		Text string
		Year int32
		Emb  []float32
	}
	rows := make([]row, catalog.MSMarcoQueries)
	for i := range rows {
		rows[i].Text = fmt.Sprintf("query %d", i)
		rows[i].Emb = make([]float32, 1024)
		rows[i].Emb[0] = float32(i + 1)
	}
	path := filepath.Join(t.TempDir(), "queries.parquet")
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatal(err)
	}
	// Existing hybrid and full-text templates share a cursor over every
	// query in file order, including the rows reserved for pinned recall.
	ds := CohereMSMarco(t.Context(), Config{CacheDir: filepath.Dir(path)})
	funcs := ds.FuncMap(t.Context())
	next := funcs["query"].(func() cohereMSMarcoQuery)
	text := funcs["full_text_query"].(func() string)
	first := next()
	if first.Text() != "query 0" || first.Vector(2) != "[1,0]" || text() != "query 1" {
		t.Fatal("wrong streaming query pair or cursor")
	}
	for i := 2; i < len(rows); i++ {
		if text() != rows[i].Text {
			t.Fatalf("wrong query at %d", i)
		}
	}
	if next().Text() != first.Text() {
		t.Fatal("query cursor did not wrap")
	}

	queries, err := readMSMarcoQueries(path)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := catalog.Lookup(catalog.MSMarcoID)
	v := Vectors{corpus: c, queries: queries, dim: 512, kind: "i8"}
	for _, logical := range []catalog.Row{catalog.Query(0), catalog.Probe(1, 7)} {
		x, err := v.Vector(logical)
		if err != nil || len(x) != 512 || x[0] != 127 {
			t.Fatal("invalid query", err)
		}
		x[0] = 0
		loc, _ := c.Locate(logical, 0)
		y, err := v.vectorAs(logical, 1024, "f16")
		if err != nil || y[0] != float32(loc.QueryIndex+1) {
			t.Fatal("mutated query or incorrect row", err)
		}
	}
	if _, err := v.Vector(catalog.Document(1)); err == nil {
		t.Fatal("read document from query-only cache")
	}
}

func TestDocumentAccess(t *testing.T) {
	c, _ := catalog.Lookup(catalog.MSMarcoID)
	f, err := os.CreateTemp(t.TempDir(), "vectors")
	if err != nil {
		t.Fatal(err)
	}
	v := Vectors{corpus: c, files: []*os.File{f}, docs: 2, dim: 512, kind: "f16"}
	defer v.Close()
	for id := 1; id <= 2; id++ {
		loc, _ := c.Locate(catalog.Document(id), 2)
		buf := make([]byte, 2048)
		binary.LittleEndian.PutUint16(buf, uint16(14+id)<<10)
		if _, err := f.WriteAt(buf, loc.Offset); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int{2, 1, 2} {
		x, err := v.Vector(catalog.Document(id))
		if err != nil || len(x) != 512 || x[0] != float32(id) {
			t.Fatal("wrong vector", id, err)
		}
	}
	if _, err := v.Vector(catalog.Document(3)); err == nil {
		t.Fatal("read past end")
	}
}

// Two small Parquet files exercise the same dictionary decoder as the
// production English split. The last shard only contributes its prefix.
func TestWikiIndex(t *testing.T) {
	type row struct {
		ID, URL, Title, Text string
		Emb                  []float32 `parquet:"emb,dict"`
	}
	write := func(name string, values ...float32) string {
		path := filepath.Join(t.TempDir(), name)
		rows := make([]row, len(values))
		for i, v := range values {
			rows[i].Emb = make([]float32, 1024)
			rows[i].Emb[0] = v
		}
		if err := parquet.WriteFile(path, rows); err != nil {
			t.Fatal(err)
		}
		return path
	}
	f, err := os.CreateTemp(t.TempDir(), "index")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	first, last := write("first", 1, 2), write("last", 3, 4)
	if err := appendWikiRows(t.Context(), f, first, 2); err != nil {
		t.Fatal(err)
	}
	if err := appendWikiRows(t.Context(), f, last, 1); err != nil {
		t.Fatal(err)
	}
	if st, err := f.Stat(); err != nil || st.Size() != 3*vectorBytes {
		t.Fatal(st, err)
	}
	c, _ := catalog.Lookup(catalog.WikiID)
	r := Vectors{corpus: c, files: []*os.File{f}, dim: 1024, kind: "f16"}
	for _, i := range []int{2, 0, 1, 2} {
		v, err := r.Vector(catalog.Probe(0, i))
		if err != nil || len(v) != 1024 || v[0] != float32(i+1) {
			t.Fatal("wrong row", i, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := appendWikiRows(ctx, f, first, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := appendWikiRows(t.Context(), f, last, 3); err == nil {
		t.Fatal("accepted short shard")
	}
}

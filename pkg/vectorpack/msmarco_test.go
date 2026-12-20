package vectorpack

import (
	"encoding/hex"
	"fmt"
	"testing"
)

func TestMSMarco100M(t *testing.T) {
	c, ok := Lookup(MSMarcoID)
	if !ok || c.MaxDocuments() != 113_520_750-2*bank {
		t.Fatal("unexpected capacity")
	}
	seen := make(map[string]bool)
	row := 0
	for i, s := range c.shards {
		want := fmt.Sprintf("passages_npy/msmarco_v2.1_doc_segmented_%02d.npy", i)
		if _, err := hex.DecodeString(s.sha256); err != nil || len(s.sha256) != 64 || seen[s.sha256] || s.path != want || s.rows <= 0 {
			t.Fatalf("invalid shard %d", i)
		}
		seen[s.sha256] = true
		row += s.rows
		if file, off := c.locate(row - 1); file != i || off != header+int64(s.rows-1)*rowBytes {
			t.Fatalf("bad last row in shard %d", i)
		}
	}
	if c.Bytes(100_000_000) != 207_408_018_048 || c.Bytes(c.MaxDocuments()+1) != 0 {
		t.Fatal("unexpected cache size")
	}
	// The first 52 NumPy files contain 99,427,042 rows before our split.
	file, off := c.locate(Document(100_000_000))
	if file != 52 || off != header+(100_000_000+2*bank-1-99_427_042)*rowBytes {
		t.Fatalf("100M mapped to %d at %d", file, off)
	}
}

func TestMSMarcoDisjointSplit(t *testing.T) {
	seen := make([]bool, 1<<20)
	for i := range seen {
		row := msMarcoRow(i)
		if row < 0 || row >= len(seen) || seen[row] {
			t.Fatalf("invalid mapping at %d", i)
		}
		seen[row] = true
	}
	if msMarcoRow(len(seen)) != len(seen) {
		t.Fatal("row order changed after reserved region")
	}
}

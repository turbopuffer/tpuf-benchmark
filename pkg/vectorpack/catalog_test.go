package vectorpack

import (
	"encoding/hex"
	"fmt"
	"testing"
)

func TestCatalog(t *testing.T) {
	for _, tc := range []struct {
		id             string
		capacity, docs int
		bytes          int64
	}{
		{WikiID, 17_456_815, 1_000_000, 2_422_820_096},
		{MSMarcoID, 113_504_366, 100_000_000, 207_408_018_048},
	} {
		c, ok := Lookup(tc.id)
		if !ok || c.MaxDocuments() != tc.capacity || c.Bytes(tc.docs) != tc.bytes || c.Bytes(tc.capacity+1) != 0 {
			t.Fatalf("%s: unexpected capacity or download size", tc.id)
		}
		seen := make(map[string]bool)
		row := 0
		for i, s := range c.shards {
			if _, err := hex.DecodeString(s.sha256); err != nil || len(s.sha256) != 64 || seen[s.sha256] || s.rows <= 0 {
				t.Fatalf("%s: invalid shard %d", tc.id, i)
			}
			if tc.id == MSMarcoID && s.path != fmt.Sprintf("passages_npy/msmarco_v2.1_doc_segmented_%02d.npy", i) {
				t.Fatalf("unexpected MS MARCO path %s", s.path)
			}
			seen[s.sha256] = true
			row += s.rows
			if file, off := c.locate(row - 1); file != i || off != header+int64(s.rows-1)*rowBytes {
				t.Fatalf("%s: bad last row in shard %d", tc.id, i)
			}
		}
		if row != Document(tc.capacity+1) {
			t.Fatalf("%s: unexpected row count", tc.id)
		}
	}
	if Probe(15, 511) >= Query(0) || Query(bank-1) >= Document(1) || Query(bank) != Query(0) {
		t.Fatal("overlapping vector banks")
	}
}

func TestMSMarco100M(t *testing.T) {
	c, _ := Lookup(MSMarcoID)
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

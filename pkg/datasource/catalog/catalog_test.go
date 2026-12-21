package catalog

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
		{WikiID, 41_471_726, 1_000_000, 2_382_253_857},
		{MSMarcoV1ID, 113_504_366, 100_000_000, 207_408_018_048},
		{MSMarcoID, 113_504_366, 100_000_000, 207_468_280_790},
	} {
		c, ok := Lookup(tc.id)
		if !ok || c.MaxDocuments() != tc.capacity || c.Bytes(tc.docs) != tc.bytes || c.Bytes(tc.capacity+1) != 0 {
			t.Fatalf("%s: unexpected capacity or download size", tc.id)
		}
		seen := make(map[string]bool)
		row := 0
		for i, s := range c.shards {
			if _, err := hex.DecodeString(s.SHA256); err != nil || len(s.SHA256) != 64 || seen[s.SHA256] || s.Rows <= 0 {
				t.Fatalf("%s: invalid shard %d", tc.id, i)
			}
			if tc.id == MSMarcoID && s.Path != fmt.Sprintf("passages_npy/msmarco_v2.1_doc_segmented_%02d.npy", i) {
				t.Fatalf("unexpected MS MARCO path %s", s.Path)
			}
			seen[s.SHA256] = true
			row += s.Rows
			file, offset := i, header+int64(s.Rows-1)*rowBytes
			if tc.id == WikiID {
				file, offset = 0, int64(row-1)*rowBytes
				if s.Path != fmt.Sprintf("en/%04d.parquet", i) || s.Size <= 0 {
					t.Fatalf("bad English shard %d", i)
				}
			} else if s.Size != offset+rowBytes {
				t.Fatalf("bad NumPy size for %s", s.Path)
			}
			if loc, err := c.Locate(Document(row-2*bank), tc.capacity); err != nil || loc.Shard != file || loc.Offset != offset {
				t.Fatalf("%s: bad last row in shard %d", tc.id, i)
			}
		}
		if row != tc.capacity+2*bank {
			t.Fatalf("%s: unexpected row count", tc.id)
		}
	}
}

func TestRowBoundaries(t *testing.T) {
	for _, id := range []string{MSMarcoID, MSMarcoV1ID, WikiID} {
		c, _ := Lookup(id)
		for _, row := range []Row{{}, Document(0), Document(2), Query(-1), Probe(16, 0), Probe(0, 512)} {
			if _, err := c.Locate(row, 1); err == nil {
				t.Fatalf("%s accepted invalid row %+v", id, row)
			}
		}
		probe, _ := c.Locate(Probe(15, 511), 1)
		query, _ := c.Locate(Query(0), 1)
		doc, _ := c.Locate(Document(1), 1)
		if probe == query || query == doc || probe == doc {
			t.Fatalf("%s: overlapping vector sets", id)
		}
	}
}

func TestMSMarco100M(t *testing.T) {
	c, _ := Lookup(MSMarcoID)
	// The first 52 NumPy files contain 99,427,042 rows before our split.
	loc, err := c.Locate(Document(100_000_000), 100_000_000)
	if err != nil || loc.Shard != 52 || loc.Offset != header+(100_000_000+2*bank-1-99_427_042)*rowBytes {
		t.Fatalf("100M mapped to %+v, %v", loc, err)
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

func TestMSMarcoQuerySplit(t *testing.T) {
	c, _ := Lookup(MSMarcoID)
	index := func(r Row) int {
		loc, err := c.Locate(r, 0)
		if err != nil {
			t.Fatal(err)
		}
		return loc.QueryIndex
	}
	seen := make(map[int]bool)
	for i := range MSMarcoQueries {
		row := Probe(0, i)
		if i >= RecallQueries {
			row = Query(i - RecallQueries)
		}
		q := index(row)
		if q < 0 || q >= MSMarcoQueries || seen[q] {
			t.Fatalf("invalid or repeated query index %d", q)
		}
		seen[q] = true
	}
	if index(Query(MSMarcoQueries-RecallQueries)) != index(Query(0)) {
		t.Fatal("load queries did not cycle")
	}
	if index(Probe(15, 499)) != index(Probe(0, 499)) {
		t.Fatal("query families must share probe assignments")
	}
}

func TestWikiIndexSize(t *testing.T) {
	c, _ := Lookup(WikiID)
	for _, n := range []int{0, 1, 100_000 - 2*bank, 100_001 - 2*bank, c.MaxDocuments()} {
		last := Document(n)
		if n == 0 {
			last = Query(bank - 1)
		}
		loc, err := c.Locate(last, n)
		if err != nil || loc.Offset+rowBytes != c.TemporaryBytes(n) {
			t.Fatalf("%d documents: unexpected index size", n)
		}
	}
}

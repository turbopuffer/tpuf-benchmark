// Package catalog describes pinned datasets and row assignments without I/O.
//
// Cohere MS MARCO v2.1 passage embeddings are available under Apache 2.0.
// https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3#license
//
// English Wikipedia passages © Wikipedia contributors, embedded by Cohere.
// https://huggingface.co/datasets/CohereLabs/wikipedia-2023-11-embed-multilingual-v3
package catalog

import (
	"errors"
	"slices"
)

const (
	WikiID       = "wiki-cohere-v1"
	wikiDataset  = "CohereLabs/wikipedia-2023-11-embed-multilingual-v3"
	wikiRevision = "ade45fb52bd549f5e8c065636fe4160a43c2af36"

	// MSMarcoV1ID preserves search-by-example replays. Both versions use
	// identical document rows. Only v2 reads the TREC query embeddings.
	MSMarcoV1ID        = "msmarco-cohere-v1"
	MSMarcoID          = "msmarco-cohere-v2"
	MSMarcoQueryPath   = "queries_parquet/queries.parquet"
	MSMarcoQueryBytes  = 60_262_742
	MSMarcoQuerySHA256 = "38fe0a817d2957f00eadfb38f4c91a32fc218e932e2391b11dbb1a2b78efc453"
	MSMarcoQueries     = 1677
	RecallQueries      = 512
	msDataset          = "CohereLabs/msmarco-v2.1-embed-english-v3"
	msRevision         = "e78737fe92ac1b783211b705c12207ca75fcc9b7"

	header   = 128
	rowBytes = 1024 * 2
	bank     = 8192
)

// Shard describes one verified source file.
type Shard struct {
	Path   string
	Rows   int
	SHA256 string
	Size   int64
}

// Supported covers full 1024D vectors and a 512D prefix, optionally
// quantized per vector. The MS MARCO prefix is a projection of the original vector.
func Supported(dim int, kind string) bool {
	return (dim == 512 || dim == 1024) && (kind == "i8" || kind == "f16")
}

// Corpus binds a versioned row order to immutable public files. Use Lookup
// so a saved study can only select a known dataset, never a URL.
type Corpus struct {
	ID, Dataset, Revision string
	shards                []Shard
}

func Lookup(id string) (Corpus, bool) {
	switch id {
	case MSMarcoID, MSMarcoV1ID:
		return Corpus{id, msDataset, msRevision, msMarco}, true
	case WikiID:
		return Corpus{id, wikiDataset, wikiRevision, wiki}, true
	default:
		return Corpus{}, false
	}
}

func (c Corpus) MaxDocuments() int {
	rows := 0
	for _, s := range c.shards {
		rows += s.Rows
	}
	return max(0, rows-2*bank)
}

// Shards returns the document files in stable row order.
func (c Corpus) Shards(docs int) []Shard {
	if docs < 0 || docs > c.MaxDocuments() || (docs == 0 && c.HasQueries()) {
		return nil
	}
	rows := docs + 2*bank
	for i, s := range c.shards {
		rows -= s.Rows
		if rows <= 0 {
			return slices.Clone(c.shards[:i+1])
		}
	}
	return nil
}

// Bytes returns the total cache size, or zero for an unsupported count.
// MS MARCO v2 can serve queries from its Parquet file with zero documents.
func (c Corpus) Bytes(docs int) int64 {
	var n int64
	if c.HasQueries() && docs >= 0 && docs <= c.MaxDocuments() {
		n = MSMarcoQueryBytes
	}
	for _, s := range c.Shards(docs) {
		n += s.Size
	}
	return n
}

// TemporaryBytes is the fixed-width file built from Wikipedia Parquet
// rows for random access. MS MARCO already provides row-addressable arrays.
func (c Corpus) TemporaryBytes(docs int) int64 {
	if c.ID != WikiID || docs < 0 || docs > c.MaxDocuments() {
		return 0
	}
	return int64(docs+2*bank) * rowBytes
}

// HasQueries reports whether the corpus supplies separate query embeddings.
func (c Corpus) HasQueries() bool { return c.ID == MSMarcoID }

// Row identifies a vector independently of the corpus, file layout, or format.
// Construct it with Document, Query, or Probe.
type Row struct {
	kind  byte
	index int
}

// Document selects a one-based document ID.
func Document(id int) Row { return Row{'d', id} }

// Query selects a zero-based arrival. It cycles within the load set.
func Query(seq int) Row { return Row{'q', seq} }

// Probe selects a held-out sample within one of up to 16 query families.
func Probe(family, sample int) Row {
	if family < 0 || family >= bank/RecallQueries || sample < 0 || sample >= RecallQueries {
		return Row{}
	}
	return Row{'p', family*RecallQueries + sample}
}

// DocumentID returns the one-based document ID, or zero for a query or probe.
func (r Row) DocumentID() int {
	if r.kind == 'd' && r.index > 0 {
		return r.index
	}
	return 0
}

// Location identifies a row in a fixed-width file or an in-memory query.
type Location struct {
	Shard      int
	Offset     int64
	QueryIndex int // -1 for a passage
}

// Locate resolves a row within an opened dataset. With zero documents, only
// queries and probes are available.
func (c Corpus) Locate(r Row, docs int) (Location, error) {
	var row int
	switch {
	case r.DocumentID() > 0 && r.index <= docs:
		row = 2*bank + r.index - 1
	case r.kind == 'q' && r.index >= 0:
		if c.HasQueries() {
			return queryLocation(RecallQueries + r.index%(MSMarcoQueries-RecallQueries)), nil
		}
		row = bank + r.index%bank
	case r.kind == 'p':
		if c.HasQueries() {
			// Compare different filters against the same held-out queries.
			return queryLocation(r.index % RecallQueries), nil
		}
		row = r.index
	default:
		return Location{}, errors.New("invalid vector row")
	}
	if c.ID == WikiID {
		return Location{Offset: int64(row) * rowBytes, QueryIndex: -1}, nil
	}
	row = msMarcoRow(row)
	for i, s := range c.shards {
		if row < s.Rows {
			return Location{Shard: i, Offset: header + int64(row)*rowBytes, QueryIndex: -1}, nil
		}
		row -= s.Rows
	}
	return Location{}, errors.New("vector row outside corpus")
}

// Permute both sets together to mix TREC years without overlap.
func queryLocation(index int) Location {
	return Location{QueryIndex: index * 997 % MSMarcoQueries}
}

// The passages are URL-sorted. Spread held-out examples over the first
// million rows instead of taking a contiguous range of related passages.
// Reserve one row per block for queries and keep document reads sequential.
// This permutation stays inside shard zero, including on small replays.
func msMarcoRow(row int) int {
	const block = 64
	const heldOut = 2 * bank
	switch {
	case row < heldOut:
		// An odd multiplier permutes the power-of-two bank without collisions.
		return (row * 509 % heldOut) * block
	case row < heldOut*block:
		doc := row - heldOut
		return doc + 1 + doc/(block-1)
	default:
		return row
	}
}

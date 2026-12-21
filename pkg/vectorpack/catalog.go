// Package vectorpack reads a reproducible split of public passage embeddings.
//
// Cohere MS MARCO v2.1 passage embeddings are available under Apache 2.0.
// https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3#license
//
// Sherlock-Comms Qwen3 embeddings derive from English Wikipedia © its authors.
// The vectors and adaptations use CC BY-SA 4.0 (https://creativecommons.org/licenses/by-sa/4.0/).
// https://huggingface.co/datasets/Sherlock-Comms/wikipedia-en-2026-07-01-qwen3-embed-4b
package vectorpack

const (
	WikiID       = "wiki-qwen3-v1"
	wikiDataset  = "Sherlock-Comms/wikipedia-en-2026-07-01-qwen3-embed-4b"
	wikiRevision = "92699a4a1fb267a0d8c8a6b45259fbb8b1d498b2"
	MSMarcoID    = "msmarco-cohere-v1"
	msDataset    = "CohereLabs/msmarco-v2.1-embed-english-v3"
	msRevision   = "e78737fe92ac1b783211b705c12207ca75fcc9b7"

	header   = 128
	rowBytes = 1024 * 2
	bank     = 8192
)

type shard struct {
	path   string
	rows   int
	sha256 string
}

// Supported covers full 1024D vectors and a 512D prefix, optionally
// quantized per vector. The MS MARCO prefix is a projection of the original vector.
func Supported(dim int, kind string) bool {
	return (dim == 512 || dim == 1024) && (kind == "i8" || kind == "f16")
}

// Corpus binds a versioned row order to immutable public files. Use Lookup
// so a saved study can only select a known dataset, never a URL.
type Corpus struct {
	Dataset, Revision string
	shards            []shard
}

func Lookup(id string) (Corpus, bool) {
	switch id {
	case MSMarcoID:
		return Corpus{msDataset, msRevision, msMarco}, true
	case WikiID:
		return Corpus{wikiDataset, wikiRevision, wiki}, true
	default:
		return Corpus{}, false
	}
}

func (c Corpus) MaxDocuments() int {
	rows := 0
	for _, s := range c.shards {
		rows += s.rows
	}
	return max(0, rows-2*bank)
}

func (c Corpus) required(docs int) []shard {
	if docs < 1 || docs > c.MaxDocuments() {
		return nil
	}
	rows := docs + 2*bank
	for i, s := range c.shards {
		rows -= s.rows
		if rows <= 0 {
			return c.shards[:i+1]
		}
	}
	return nil
}

// Bytes gives the total size of the required files, including held-out rows.
func (c Corpus) Bytes(docs int) int64 {
	var n int64
	for _, s := range c.required(docs) {
		n += int64(header) + int64(s.rows)*rowBytes
	}
	return n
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

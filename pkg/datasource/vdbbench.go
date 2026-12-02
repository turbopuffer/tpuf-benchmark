package datasource

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"path"
	"sync"
	"sync/atomic"
	"text/template"

	"github.com/klauspost/compress/zstd"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/rle"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

const vdbbenchBaseURL = "https://assets.zilliz.com/benchmark"

// VDBRow is a single training document from a VectorDBBench parquet dataset,
// preserving the original row ID so query results match ground-truth neighbors.
type VDBRow struct {
	ID     int64
	Vector string
}

type vdbbenchSpec struct {
	dirName        string
	dims           int
	trainFileCount int
	useShuffled    bool
	gtFiles        map[string]string
}

var (
	vdbbenchCohere1MSpec = vdbbenchSpec{
		dirName:        "cohere_medium_1m",
		dims:           768,
		trainFileCount: 1,
		useShuffled:    true,
		gtFiles: map[string]string{
			"":           "neighbors.parquet",
			"unfiltered": "neighbors.parquet",
			"1p":         "neighbors_head_1p.parquet",
			"99p":        "neighbors_tail_1p.parquet",
		},
	}
	vdbbenchCohere10MSpec = vdbbenchSpec{
		dirName:        "cohere_large_10m",
		dims:           768,
		trainFileCount: 10,
		useShuffled:    true,
		gtFiles: map[string]string{
			"":           "neighbors.parquet",
			"unfiltered": "neighbors.parquet",
			"1p":         "neighbors_head_1p.parquet",
			"99p":        "neighbors_tail_1p.parquet",
		},
	}
	vdbbenchLAION100MSpec = vdbbenchSpec{
		dirName:        "laion_large_100m",
		dims:           768,
		trainFileCount: 100,
		useShuffled:    false,
		gtFiles: map[string]string{
			"":           "neighbors.parquet",
			"unfiltered": "neighbors.parquet",
		},
	}
)

// VDBBenchCohere1M returns a datasource for VectorDBBench's Cohere 1M (768D) dataset.
func VDBBenchCohere1M(ctx context.Context, cfg Config) Source {
	return newVDBBenchDatasource(cfg, vdbbenchCohere1MSpec)
}

// VDBBenchCohere10M returns a datasource for VectorDBBench's Cohere 10M (768D) dataset.
func VDBBenchCohere10M(ctx context.Context, cfg Config) Source {
	return newVDBBenchDatasource(cfg, vdbbenchCohere10MSpec)
}

// VDBBenchLAION100M returns a datasource for VectorDBBench's LAION 100M (768D) dataset.
func VDBBenchLAION100M(ctx context.Context, cfg Config) Source {
	return newVDBBenchDatasource(cfg, vdbbenchLAION100MSpec)
}

func newVDBBenchDatasource(cfg Config, spec vdbbenchSpec) *vdbbenchDatasource {
	cfg.ParseConcurrency = max(1, cfg.ParseConcurrency)
	return &vdbbenchDatasource{
		dd:   newDownloader(cfg),
		spec: spec,
	}
}

type vdbbenchDatasource struct {
	dd   *downloader
	spec vdbbenchSpec

	testOnce    sync.Once
	testQueries []vdbTestQuery
	testErr     error
	testIdx     atomic.Uint64
}

var (
	_ Source       = (*vdbbenchDatasource)(nil)
	_ RecallSource = (*vdbbenchDatasource)(nil)
)

type vdbTestQuery struct {
	ID     int64
	Vector string
}

func (v *vdbbenchDatasource) fileURL(filename string) string {
	return vdbbenchBaseURL + "/" + path.Join(v.spec.dirName, filename)
}

func (v *vdbbenchDatasource) cacheKey(filename string) string {
	return v.spec.dirName + "-" + filename
}

func (v *vdbbenchDatasource) trainURLs() iter.Seq2[string, string] {
	prefix := "train"
	if v.spec.useShuffled {
		prefix = "shuffle_train"
	}
	return func(yield func(string, string) bool) {
		if v.spec.trainFileCount == 1 {
			name := prefix + ".parquet"
			yield(v.cacheKey(name), v.fileURL(name))
			return
		}
		for i := range v.spec.trainFileCount {
			name := fmt.Sprintf("%s-%02d-of-%d.parquet", prefix, i, v.spec.trainFileCount)
			if !yield(v.cacheKey(name), v.fileURL(name)) {
				return
			}
		}
	}
}

func (v *vdbbenchDatasource) FuncMap(ctx context.Context) template.FuncMap {
	dims := v.spec.dims
	nextRow := lazyPull2(func() iter.Seq2[VDBRow, error] {
		return parsingAndDownloadingIterator(ctx, v.dd, v.trainURLs(), func(mmapped *MemoryMappedFile) (iter.Seq[VDBRow], error) {
			return parseVDBBenchTrainRows(mmapped, dims)
		})
	})

	return template.FuncMap{
		"vdb_row": func() VDBRow {
			row, err, ok := nextRow()
			if !ok {
				panic("vdbbench train row source exhausted")
			} else if err != nil {
				panic(err)
			}
			return row
		},
		"test_vector": func() string {
			queries, err := v.loadTestQueries(ctx)
			if err != nil {
				panic(err)
			}
			if len(queries) == 0 {
				panic("vdbbench test query source is empty")
			}
			idx := v.testIdx.Add(1) - 1
			return queries[idx%uint64(len(queries))].Vector
		},
	}
}

func (v *vdbbenchDatasource) downloadAndMMap(ctx context.Context, filename string) (*MemoryMappedFile, error) {
	fp, err := v.dd.maybeDownloadFile(ctx, v.cacheKey(filename), v.fileURL(filename), v.dd.cfg.Hooks)
	if err != nil {
		return nil, err
	}
	return MemoryMapFile(fp)
}

func (v *vdbbenchDatasource) loadTestQueries(ctx context.Context) ([]vdbTestQuery, error) {
	v.testOnce.Do(func() {
		mmapped, err := v.downloadAndMMap(ctx, "test.parquet")
		if err != nil {
			v.testErr = fmt.Errorf("downloading test.parquet: %w", err)
			return
		}
		defer mmapped.Unmap()
		v.testQueries, v.testErr = parseVDBBenchTestQueries(mmapped, v.spec.dims)
	})
	return v.testQueries, v.testErr
}

// LoadGroundTruth downloads test.parquet and the requested ground-truth
// neighbors parquet file ("unfiltered", "1p", or "99p") and returns the
// paired (query vector, ground-truth neighbor IDs) slice.
func (v *vdbbenchDatasource) LoadGroundTruth(ctx context.Context, variant string) ([]QuerySample, error) {
	gtFile, ok := v.spec.gtFiles[variant]
	if !ok {
		return nil, fmt.Errorf("unsupported ground_truth variant %q for %s", variant, v.spec.dirName)
	}
	queries, err := v.loadTestQueries(ctx)
	if err != nil {
		return nil, err
	}
	mmapped, err := v.downloadAndMMap(ctx, gtFile)
	if err != nil {
		return nil, fmt.Errorf("downloading %s: %w", gtFile, err)
	}
	defer mmapped.Unmap()

	neighborsByID, err := parseVDBBenchNeighbors(mmapped)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %w", gtFile, err)
	}

	samples := make([]QuerySample, 0, len(queries))
	for _, q := range queries {
		neighbors, ok := neighborsByID[q.ID]
		if !ok {
			return nil, fmt.Errorf("missing ground-truth neighbors for query id %d in %s", q.ID, gtFile)
		}
		samples = append(samples, QuerySample{
			ID:        q.ID,
			Vector:    q.Vector,
			Neighbors: neighbors,
		})
	}
	return samples, nil
}

func parseVDBBenchTrainRows(mmapped *MemoryMappedFile, dims int) (iter.Seq[VDBRow], error) {
	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, err
	}
	idSeq, err := f.int64s(0)
	if err != nil {
		return nil, err
	}
	vecSeq, err := f.float32Vectors(1, dims)
	if err != nil {
		return nil, err
	}
	return func(yield func(VDBRow) bool) {
		nextID, stopID := iter.Pull(idSeq)
		defer stopID()
		for vec := range vecSeq {
			id, ok := nextID()
			if !ok {
				panic("vdbbench train parquet: id column shorter than emb column")
			}
			if !yield(VDBRow{ID: id, Vector: vectorToString(vec, dims)}) {
				return
			}
		}
	}, nil
}

func parseVDBBenchTestQueries(mmapped *MemoryMappedFile, dims int) ([]vdbTestQuery, error) {
	rows, err := parseVDBBenchTrainRows(mmapped, dims)
	if err != nil {
		return nil, err
	}
	var out []vdbTestQuery
	for r := range rows {
		out = append(out, vdbTestQuery{ID: r.ID, Vector: r.Vector})
	}
	return out, nil
}

func parseVDBBenchNeighbors(mmapped *MemoryMappedFile) (map[int64][]int64, error) {
	f, err := openParquetFile(mmapped)
	if err != nil {
		return nil, fmt.Errorf("opening neighbors parquet: %w", err)
	}
	idSeq, err := f.int64s(0)
	if err != nil {
		return nil, fmt.Errorf("reading id column: %w", err)
	}
	ids := make([]int64, 0, f.numRows())
	for id := range idSeq {
		ids = append(ids, id)
	}

	lists, err := readInt64ListColumn(f.file, mmapped.Data, 1)
	if err != nil {
		return nil, fmt.Errorf("reading neighbors_id column: %w", err)
	}
	if len(lists) != len(ids) {
		return nil, fmt.Errorf("neighbors parquet row count mismatch: %d ids vs %d neighbor lists", len(ids), len(lists))
	}

	result := make(map[int64][]int64, len(ids))
	for i, id := range ids {
		result[id] = lists[i]
	}
	return result, nil
}

// readInt64ListColumn reads a repeated int64 list column (e.g. Arrow's
// list<item: int64>) by grouping leaf values on repetition_level == 0.
// Falls back to direct DataPageV2 decoding when parquet-go's RLE level decoder
// trips on large bit-packed definition level blocks (seen in Zilliz's
// neighbors_head_1p.parquet).
func readInt64ListColumn(pf *parquet.File, raw []byte, colIdx int) ([][]int64, error) {
	lists, err := readInt64ListColumnViaPages(pf, colIdx)
	if err == nil {
		return lists, nil
	}
	return readInt64ListColumnV2(pf, raw, colIdx)
}

func readInt64ListColumnViaPages(pf *parquet.File, colIdx int) ([][]int64, error) {
	var lists [][]int64
	var cur []int64
	hasCur := false
	buf := make([]parquet.Value, 4096)

	for _, rg := range pf.RowGroups() {
		pages := rg.ColumnChunks()[colIdx].Pages()
		for {
			page, err := pages.ReadPage()
			if err == io.EOF {
				break
			}
			if err != nil {
				pages.Close()
				return nil, err
			}
			vr := page.Values()
			for {
				n, rerr := vr.ReadValues(buf)
				for i := range n {
					v := buf[i]
					if v.RepetitionLevel() == 0 {
						if hasCur {
							lists = append(lists, cur)
						}
						cur = make([]int64, 0, 100)
						hasCur = true
					}
					if !v.IsNull() {
						cur = append(cur, v.Int64())
					}
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					parquet.Release(page)
					pages.Close()
					return nil, rerr
				}
			}
			parquet.Release(page)
		}
		if err := pages.Close(); err != nil {
			return nil, err
		}
	}
	if hasCur {
		lists = append(lists, cur)
	}
	return lists, nil
}

func readInt64ListColumnV2(pf *parquet.File, raw []byte, colIdx int) ([][]int64, error) {
	md := pf.Metadata()
	var lists [][]int64
	var cur []int64
	hasCur := false

	repEnc := rle.Encoding{BitWidth: 1}
	proto := thrift.CompactProtocol{}

	for _, rg := range md.RowGroups {
		col := rg.Columns[colIdx].MetaData
		off := col.DataPageOffset
		end := off + col.TotalCompressedSize
		if col.DictionaryPageOffset > 0 && col.DictionaryPageOffset < off {
			end = col.DictionaryPageOffset + col.TotalCompressedSize
		}

		var valuesRead int64
		for valuesRead < col.NumValues && off < end {
			r := bytes.NewReader(raw[off:])
			var hdr format.PageHeader
			if err := thrift.NewDecoder(proto.NewReader(r)).Decode(&hdr); err != nil {
				return nil, fmt.Errorf("decoding page header at offset %d: %w", off, err)
			}
			headerLen := int64(len(raw[off:])) - int64(r.Len())
			bodyStart := off + headerLen
			bodyEnd := bodyStart + int64(hdr.CompressedPageSize)
			if bodyEnd > int64(len(raw)) {
				return nil, fmt.Errorf("page body exceeds file size at offset %d", off)
			}
			off = bodyEnd

			if hdr.Type != format.DataPageV2 || !hdr.DataPageHeaderV2.Valid {
				return nil, fmt.Errorf("unsupported page type %v in DataPageV2 fallback", hdr.Type)
			}
			v2 := hdr.DataPageHeaderV2.V
			if v2.NumNulls != 0 {
				return nil, fmt.Errorf("DataPageV2 fallback does not support nulls (num_nulls=%d)", v2.NumNulls)
			}
			if v2.Encoding != format.Plain {
				return nil, fmt.Errorf("DataPageV2 fallback only supports PLAIN encoding (got %v)", v2.Encoding)
			}

			body := raw[bodyStart:bodyEnd]
			repLen := int64(v2.RepetitionLevelsByteLength)
			defLen := int64(v2.DefinitionLevelsByteLength)
			if repLen+defLen > int64(len(body)) {
				return nil, fmt.Errorf("invalid level lengths in DataPageV2")
			}

			repLevels, err := repEnc.DecodeLevels(nil, body[:repLen])
			if err != nil {
				return nil, fmt.Errorf("decoding repetition levels: %w", err)
			}
			if len(repLevels) < int(v2.NumValues) {
				return nil, fmt.Errorf("short repetition levels: got %d, want %d", len(repLevels), v2.NumValues)
			}

			valPayload := body[repLen+defLen:]
			isCompressed := !v2.IsCompressed.Valid || v2.IsCompressed.V
			if isCompressed && col.Codec != format.Uncompressed {
				switch col.Codec {
				case format.Zstd:
					zr, err := zstd.NewReader(bytes.NewReader(valPayload))
					if err != nil {
						return nil, fmt.Errorf("creating zstd reader: %w", err)
					}
					valPayload, err = io.ReadAll(zr)
					zr.Close()
					if err != nil {
						return nil, fmt.Errorf("decompressing zstd page: %w", err)
					}
				default:
					return nil, fmt.Errorf("unsupported codec %v in DataPageV2 fallback", col.Codec)
				}
			}

			nVals := int(v2.NumValues)
			if len(valPayload) < nVals*8 {
				return nil, fmt.Errorf("short int64 payload: got %d bytes, want %d", len(valPayload), nVals*8)
			}
			for i := range nVals {
				if repLevels[i] == 0 {
					if hasCur {
						lists = append(lists, cur)
					}
					cur = make([]int64, 0, 100)
					hasCur = true
				}
				v := int64(binary.LittleEndian.Uint64(valPayload[i*8:]))
				cur = append(cur, v)
			}
			valuesRead += int64(nVals)
		}
	}
	if hasCur {
		lists = append(lists, cur)
	}
	return lists, nil
}

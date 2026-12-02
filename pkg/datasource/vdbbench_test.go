package datasource

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestVDBBenchTrainURLs(t *testing.T) {
	t.Run("Cohere1M", func(t *testing.T) {
		ds := newVDBBenchDatasource(Config{}, vdbbenchCohere1MSpec)
		var keys, urls []string
		for k, u := range ds.trainURLs() {
			keys = append(keys, k)
			urls = append(urls, u)
		}
		if len(urls) != 1 {
			t.Fatalf("expected 1 train URL, got %d", len(urls))
		}
		wantKey := "cohere_medium_1m-shuffle_train.parquet"
		wantURL := "https://assets.zilliz.com/benchmark/cohere_medium_1m/shuffle_train.parquet"
		if keys[0] != wantKey || urls[0] != wantURL {
			t.Fatalf("got (%q, %q), want (%q, %q)", keys[0], urls[0], wantKey, wantURL)
		}
	})

	t.Run("Cohere10M", func(t *testing.T) {
		ds := newVDBBenchDatasource(Config{}, vdbbenchCohere10MSpec)
		var urls []string
		for _, u := range ds.trainURLs() {
			urls = append(urls, u)
		}
		if len(urls) != 10 {
			t.Fatalf("expected 10 train URLs, got %d", len(urls))
		}
		if urls[0] != "https://assets.zilliz.com/benchmark/cohere_large_10m/shuffle_train-00-of-10.parquet" {
			t.Fatalf("unexpected first URL: %s", urls[0])
		}
		if urls[9] != "https://assets.zilliz.com/benchmark/cohere_large_10m/shuffle_train-09-of-10.parquet" {
			t.Fatalf("unexpected last URL: %s", urls[9])
		}
	})

	t.Run("LAION100M", func(t *testing.T) {
		ds := newVDBBenchDatasource(Config{}, vdbbenchLAION100MSpec)
		var urls []string
		for _, u := range ds.trainURLs() {
			urls = append(urls, u)
		}
		if len(urls) != 100 {
			t.Fatalf("expected 100 train URLs, got %d", len(urls))
		}
		if urls[0] != "https://assets.zilliz.com/benchmark/laion_large_100m/train-00-of-100.parquet" {
			t.Fatalf("unexpected first URL: %s", urls[0])
		}
		if urls[99] != "https://assets.zilliz.com/benchmark/laion_large_100m/train-99-of-100.parquet" {
			t.Fatalf("unexpected last URL: %s", urls[99])
		}
	})
}

func TestParseVDBBenchParquet(t *testing.T) {
	type trainRow struct {
		ID  int64     `parquet:"id"`
		Emb []float32 `parquet:"emb,list"`
	}

	var trainBuf bytes.Buffer
	tw := parquet.NewGenericWriter[trainRow](&trainBuf)
	if _, err := tw.Write([]trainRow{
		{ID: 42, Emb: []float32{0.5, -1.25, 2.0}},
		{ID: 99, Emb: []float32{1.0, 0.0, -0.5}},
	}); err != nil {
		t.Fatalf("writing train parquet: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("closing train parquet: %v", err)
	}

	rowsSeq, err := parseVDBBenchTrainRows(&MemoryMappedFile{Data: trainBuf.Bytes()}, 3)
	if err != nil {
		t.Fatalf("parseVDBBenchTrainRows: %v", err)
	}
	var got []VDBRow
	for r := range rowsSeq {
		got = append(got, r)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 train rows, got %d", len(got))
	}
	if got[0].ID != 42 || got[0].Vector != "[0.5,-1.25,2]" {
		t.Fatalf("unexpected row 0: %+v", got[0])
	}
	if got[1].ID != 99 || got[1].Vector != "[1,0,-0.5]" {
		t.Fatalf("unexpected row 1: %+v", got[1])
	}

	type testNeighborsRow struct {
		ID        int64   `parquet:"id"`
		Neighbors []int64 `parquet:"neighbors_id,list"`
	}
	var gtBuf bytes.Buffer
	gw := parquet.NewGenericWriter[testNeighborsRow](&gtBuf)
	if _, err := gw.Write([]testNeighborsRow{
		{ID: 0, Neighbors: []int64{42, 99, 7}},
		{ID: 1, Neighbors: []int64{99, 12, 42}},
	}); err != nil {
		t.Fatalf("writing neighbors parquet: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("closing neighbors parquet: %v", err)
	}

	gtMap, err := parseVDBBenchNeighbors(&MemoryMappedFile{Data: gtBuf.Bytes()})
	if err != nil {
		t.Fatalf("parseVDBBenchNeighbors: %v", err)
	}
	if len(gtMap) != 2 || len(gtMap[0]) != 3 || gtMap[0][0] != 42 || gtMap[1][1] != 12 {
		t.Fatalf("unexpected neighbors map: %+v", gtMap)
	}
}

package bench

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource"
)

func TestDefinition(t *testing.T) {
	var count int
	err := filepath.WalkDir("../../benchmarks", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		t.Log(path)
		def, err := ParseDefinition(path)
		if err != nil {
			return errors.Wrapf(err, "parsing definition %q", path)
		}
		t.Logf("%#v\n", def)
		count++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Assert that we found at least one definition to guard against passing
	// even if we didn't look in the right place.
	if count == 0 {
		t.Fatal("no definitions found; is the relative path still correct?")
	}
}

func TestRallyWikipediaDefinition(t *testing.T) {
	def, err := ParseDefinition("../../benchmarks/rally-wikipedia.toml")
	if err != nil {
		t.Fatal(err)
	}
	if def.Duration != 300*time.Second || def.QueryWarmup != 10*time.Second ||
		def.Setup.DocumentCount != 22_986_185 || def.Setup.PinReplicas != 1 ||
		!def.Setup.WaitForIndexing || def.Setup.WaitForCacheHitRatio != 1 {
		t.Fatalf("unexpected Rally setup or timing: %+v", def)
	}
	dir := t.TempDir()
	err = os.WriteFile(filepath.Join(dir, "rally-wikipedia-83fd229-queries.csv"),
		[]byte("query,probability\nCafé: Rally!,1\n"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := def.Init(t.Context(), datasource.Config{CacheDir: dir}); err != nil {
		t.Fatal(err)
	}
	w := def.Workloads.Query["bm25"]
	if !w.Unthrottled || w.Concurrency != 20 {
		t.Fatalf("unexpected load: %+v", w)
	}
	var buf bytes.Buffer
	if err := w.QueryTemplate.Execute(&buf, nil); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := json.Compact(&got, buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	const want = `{"top_k":20,"rank_by":["Sum",[["title","BM25","caf rally "],["content","BM25","caf rally "]]],"include_attributes":[],"consistency":{"level":"eventual"}}`
	if got.String() != want {
		t.Fatalf("got %s, want %s", got.String(), want)
	}
}

func TestComputeRecall(t *testing.T) {
	truth := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	if got := ComputeRecall(truth, truth, 10); got != 1.0 {
		t.Fatalf("perfect recall@10 = %v, want 1.0", got)
	}
	// 4 out of 5 match (with a duplicate in returned that must not double-count).
	returned := []int64{10, 20, 20, 30, 40}
	if got := ComputeRecall(returned, truth, 5); got != 0.8 {
		t.Fatalf("recall@5 with duplicate = %v, want 0.8", got)
	}
	if got := ComputeRecall(nil, truth, 10); got != 0.0 {
		t.Fatalf("empty returned recall@10 = %v, want 0.0", got)
	}
	if got := ComputeRecall(truth, nil, 10); got != 0.0 {
		t.Fatalf("empty truth recall@10 = %v, want 0.0", got)
	}
}

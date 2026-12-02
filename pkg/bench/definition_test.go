package bench

import (
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/pingcap/errors"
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

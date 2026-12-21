package bench

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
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

func TestSequentialWorkloadOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "def.toml")
	src := `
name = "sequential"
sequential = true

[workload.query.zeta]
template = "{}"

[workload.upsert.alpha]
document_template = "{}"
upsert_template = "{}"

[workload.query.beta]
template = "{}"
`
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	def, err := ParseDefinition(path)
	if err != nil {
		t.Fatal(err)
	}
	if !def.Sequential {
		t.Fatal("expected sequential to be set")
	}
	want := []WorkloadRef{
		{Kind: WorkloadKindQuery, Name: "zeta"},
		{Kind: WorkloadKindUpsert, Name: "alpha"},
		{Kind: WorkloadKindQuery, Name: "beta"},
	}
	if !slices.Equal(def.WorkloadOrder, want) {
		t.Fatalf("got workload order %v, want %v", def.WorkloadOrder, want)
	}
}

func TestParallelByDefault(t *testing.T) {
	def, err := ParseDefinition("../../benchmarks/vector-knn-1m-hot.toml")
	if err != nil {
		t.Fatal(err)
	}
	if def.Sequential {
		t.Fatal("expected workloads to run in parallel by default")
	}
	if len(def.WorkloadOrder) != len(def.Workloads.Query)+len(def.Workloads.Upsert) {
		t.Fatalf("workload order %v doesn't cover all workloads", def.WorkloadOrder)
	}
}

func TestInvalidWorkloadFailsAtParse(t *testing.T) {
	for _, tc := range []struct {
		name, src string
	}{
		{"qps", "[workload.query.bad]\nqps = inf"},
		{"wps", "[workload.upsert.bad]\nwps = -1"},
		{"concurrency", "[workload.query.bad]\nconcurrency = -1"},
		{"distribution", `
[workload.query.ok]
template = "{}"

[workload.query.bad]
template = "{}"
query_distribution = "zipf"
`},
		{"active_namespace_pct", `
[workload.query.bad]
template = "{}"
active_namespace_pct = 1.5
`},
		{"pareto_alpha", `
[workload.query.bad]
template = "{}"
query_distribution = "pareto"
query_pareto_alpha = -1.0
`},
		{"upsert_batch_size", `
[workload.upsert.bad]
document_template = "{}"
upsert_template = "{}"
upsert_batch_size = -1
`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "def.toml")
			src := "name = \"invalid\"\nsequential = true\n" + tc.src
			if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := ParseDefinition(path); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

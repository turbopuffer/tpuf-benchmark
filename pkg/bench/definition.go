package bench

import (
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"text/template"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"github.com/turbopuffer/tpuf-benchmark/pkg/datasource"
)

// ParseDefinition parses a benchmark definition from a TOML file.
func ParseDefinition(path string) (*Definition, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading definition file: %w", err)
	}
	var def Definition
	// Default to waiting for indexing.
	def.Setup.WaitForIndexing = true
	if _, err := toml.DecodeFile(path, &def); err != nil {
		return nil, err
	}
	if err := def.validateQueryIterations(); err != nil {
		return nil, err
	}
	def.RawTOML = string(raw)
	def.ensureDefaults()
	return &def, nil
}

// Definition defines a benchmark, including the workload and configuration.
type Definition struct {
	Name                  string        `toml:"name"`
	Duration              time.Duration `toml:"duration,omitempty"`
	QueryWarmup           time.Duration `toml:"query_warmup,omitempty"`
	QueryWarmupIterations int           `toml:"query_warmup_iterations,omitempty"`
	QueryIterations       int           `toml:"query_iterations,omitempty"`
	Namespaces            int           `toml:"namespaces"`
	// Nightly indicates the benchmark should run as part of the nightly suite.
	Nightly     bool            `toml:"nightly,omitempty"`
	Description string          `toml:"description,omitempty"`
	Setup       SetupDefinition `toml:"setup"`
	Workloads   Workloads       `toml:"workload"`

	// RawTOML is the original TOML source text of the definition file.
	RawTOML string `toml:"-"`
}

func (d *Definition) ensureDefaults() {
	d.Namespaces = defaultValue(d.Namespaces, 1)
	if d.QueryIterations == 0 {
		d.Duration = defaultValue(d.Duration, time.Minute*10)
	}
	d.Setup.ensureDefaults()
	for _, w := range d.Workloads.Query {
		w.ensureDefaults()
	}
	for _, w := range d.Workloads.Upsert {
		w.ensureDefaults()
	}
}

func (d *Definition) validateQueryIterations() error {
	if d.QueryIterations < 0 || d.QueryWarmupIterations < 0 || (d.QueryIterations == 0 && d.QueryWarmupIterations != 0) {
		return fmt.Errorf("query_iterations must be positive to use iteration-based warmup")
	}
	if d.QueryIterations == 0 {
		return nil
	}
	if d.Duration != 0 || d.QueryWarmup != 0 || len(d.Workloads.Upsert) != 0 || len(d.Workloads.Query) == 0 {
		return fmt.Errorf("query_iterations requires query-only workloads without duration or query_warmup")
	}
	for name, workload := range d.Workloads.Query {
		if !workload.Unthrottled {
			return fmt.Errorf("query_iterations requires unthrottled queries: %s", name)
		}
		if workload.GroundTruth != "" && (!workload.SkipWarmup || workload.Concurrency != 1) {
			return fmt.Errorf("iteration-based ground truth requires concurrency=1 and skip_warmup=true: %s", name)
		}
	}
	return nil
}

// Workloads matches TOML [workload.query.<name>] nested tables.
type Workloads struct {
	Query  map[string]*QueryWorkload  `toml:"query"`
	Upsert map[string]*UpsertWorkload `toml:"upsert"`
}

// SetupDefinition defines the setup for the benchmark.
type SetupDefinition struct {
	// Datasource is the datasource to use for the benchmark. It determines
	// which functions are available to the templates and where the source data
	// is pulled from.
	Datasource       datasource.Kind `toml:"datasource"`
	DocumentCount    int             `toml:"document_count"`
	DocumentTemplate Template        `toml:"document_template"`
	UpsertTemplate   Template        `toml:"upsert_template"`
	UpsertBatchBytes int             `toml:"upsert_batch_bytes,omitempty"`
	WaitForIndexing  bool            `toml:"wait_for_indexing,omitempty"`
	// PinReplicas, if > 0, pins each namespace with the requested replica count
	// after indexing completes and waits until all replicas are ready.
	PinReplicas int  `toml:"pin_replicas,omitempty"`
	WarmCache   bool `toml:"warm_cache,omitempty"`
	// WaitForCacheHitRatio, if set to a value > 0, configures the benchmark to
	// poll with workload queries after setup until N consecutive queries from
	// each workload report a cache hit ratio >= this threshold.
	WaitForCacheHitRatio float64 `toml:"wait_for_cache_hit_ratio,omitempty"`
	// NamespaceSizeDistribution is the distribution of document counts across
	// the namespaces. Options: "uniform", "lognormal".
	NamespaceSizeDistribution string `toml:"namespace_size_distribution,omitempty"`
	// NamespaceSizeLogNormalMu is the mu parameter for the lognormal distribution
	// of namespace sizes.
	NamespaceSizeLogNormalMu float64 `toml:"namespace_size_lognormal_mu,omitempty"`
	// NamespaceSizeLogNormalSigma is the sigma parameter for the lognormal
	// distribution of namespace sizes.
	NamespaceSizeLogNormalSigma float64 `toml:"namespace_size_lognormal_sigma,omitempty"`
}

func (s *SetupDefinition) ensureDefaults() {
	s.Datasource = defaultValue(s.Datasource, datasource.DatasourceCohereWikipediaEmbeddings)
	s.NamespaceSizeDistribution = defaultValue(s.NamespaceSizeDistribution, "uniform")
	s.NamespaceSizeLogNormalMu = defaultValue(s.NamespaceSizeLogNormalMu, 0)
	s.NamespaceSizeLogNormalSigma = defaultValue(s.NamespaceSizeLogNormalSigma, 0.95)
}

// QueryWorkload defines a query workload.
type QueryWorkload struct {
	Datasource datasource.Kind `toml:"datasource,omitempty"`
	QPS        float64         `toml:"qps"`
	// Unthrottled, if true, sends queries as fast as Concurrency workers allow
	// without rate limiting (useful for max-QPS benchmarks like VectorDBBench).
	Unthrottled bool `toml:"unthrottled,omitempty"`
	Concurrency int  `toml:"concurrency,omitempty"`
	MaxRetries  int  `toml:"max_retries,omitempty"`
	// GroundTruth, if non-empty, loads paired (query vector, ground-truth
	// neighbor IDs) samples from the datasource (e.g. "unfiltered", "1p", "99p")
	// and reports recall@10 and recall@100.
	GroundTruth string `toml:"ground_truth,omitempty"`
	// SkipWarmup, if true, excludes this workload from wait_for_cache_hit_ratio
	// polling (useful for disable_cache cold-read workloads).
	SkipWarmup bool `toml:"skip_warmup,omitempty"`
	// ActiveNamespacePct is the percentage of namespaces that will be queried.
	// Defaults to 1.0 (i.e. all namespaces).
	ActiveNamespacePct float64 `toml:"active_namespace_pct,omitempty"`
	NamespaceRange     []int   `toml:"namespace_range,omitempty"`
	// QueryTemplate is the template to use for querying the namespaces.
	QueryTemplate Template `toml:"template"`
	// QueryDistribution is the distribution of queries across the namespaces.
	// Options: "uniform", "round-robin", "pareto".
	QueryDistribution string `toml:"query_distribution,omitempty"`
	// QueryParetoAlpha is the alpha parameter for the Pareto distribution of
	// queries.
	QueryParetoAlpha float64 `toml:"query_pareto_alpha,omitempty"`

	recallSource datasource.RecallSource `toml:"-"`
}

func (w *QueryWorkload) ensureDefaults() {
	w.Datasource = defaultValue(w.Datasource, datasource.DatasourceRandom)
	w.QPS = defaultValue(w.QPS, 10.0)
	w.Concurrency = defaultValue(w.Concurrency, 8)
	w.MaxRetries = defaultValue(w.MaxRetries, 0)
	w.ActiveNamespacePct = defaultValue(w.ActiveNamespacePct, 1.0)
	w.QueryDistribution = defaultValue(w.QueryDistribution, "uniform")
	w.QueryParetoAlpha = defaultValue(w.QueryParetoAlpha, 1.5)
}

// UpsertWorkload defines an upsert workload.
type UpsertWorkload struct {
	Datasource       datasource.Kind `toml:"datasource,omitempty"`
	WPS              float64         `toml:"wps"`
	Concurrency      int             `toml:"concurrency,omitempty"`
	UpsertBatchSize  int             `toml:"upsert_batch_size,omitempty"`
	DocumentTemplate Template        `toml:"document_template"`
	UpsertTemplate   Template        `toml:"upsert_template"`
}

func (w *UpsertWorkload) ensureDefaults() {
	w.Datasource = defaultValue(w.Datasource, datasource.DatasourceRandom)
	w.WPS = defaultValue(w.WPS, 10.0)
	w.Concurrency = defaultValue(w.Concurrency, 8)
	w.UpsertBatchSize = defaultValue(w.UpsertBatchSize, 1)
}

func defaultValue[T comparable](v, dv T) T {
	var zero T
	if v == zero {
		return dv
	}
	return v
}

// Template holds a text/template.Template so it can be unmarshaled from TOML
// string values (e.g. inline document_template, query template). The raw text
// is stored during TOML decoding; actual parsing is deferred to Init() when the
// full FuncMap is available.
type Template struct {
	*template.Template
	raw string // cleaned template text, set by UnmarshalText
}

// Assert that *Template implements encoding.TextUnmarshaler.
var _ encoding.TextUnmarshaler = (*Template)(nil)

// UnmarshalText implements encoding.TextUnmarshaler so TOML can decode a
// string into a Template. Parsing is deferred to Init() so that the full
// FuncMap (including datasource functions) is available.
func (t *Template) UnmarshalText(text []byte) error {
	t.raw = cleanTemplate(string(text))
	return nil
}

// NewTemplate creates a Template by parsing the given source with the provided
// FuncMap. This is useful for constructing templates outside of the TOML
// definition flow (e.g. the sanity check).
func NewTemplate(src string, funcs template.FuncMap) (Template, error) {
	parsed, err := template.New("").Funcs(funcs).Parse(src)
	if err != nil {
		return Template{}, err
	}
	return Template{Template: parsed}, nil
}

// parse parses the raw template text with the given FuncMap.
func (t *Template) parse(funcs template.FuncMap) error {
	parsed, err := template.New("").Funcs(funcs).Parse(t.raw)
	if err != nil {
		return err
	}
	t.Template = parsed
	return nil
}

// cleanTemplate removes all spaces and newlines from a template file If the
// text is within {{ }}, then it's left as is. This is essentially equivalent to
// minifying the JSON, before it is rendered with actual data.
func cleanTemplate(tmpl string) string {
	var (
		builder  strings.Builder
		inTag    bool
		lastRune rune
	)
	for _, r := range tmpl {
		if (r == '{' || r == '}') && lastRune == r {
			inTag = !inTag
		}
		lastRune = r
		if !inTag && (r == ' ' || r == '\n') {
			continue
		}
		builder.WriteRune(r)
	}
	return builder.String()
}

// Init initializes the benchmark definition's templates and datasources, so
// that the templates are ready to be rendered.
func (d *Definition) Init(ctx context.Context, cfg datasource.Config) error {
	datasources := make(map[datasource.Kind]datasource.Source)
	getDatasource := func(datasourceKind datasource.Kind) datasource.Source {
		ds, ok := datasources[datasourceKind]
		if !ok {
			ds = datasource.Make(ctx, datasourceKind, cfg)
			datasources[datasourceKind] = ds
		}
		return ds
	}
	initTemplates := func(datasourceKind datasource.Kind, tmpls ...*Template) error {
		funcs := makeFuncMap(ctx, getDatasource(datasourceKind))
		for _, tmpl := range tmpls {
			if err := tmpl.parse(funcs); err != nil {
				return err
			}
		}
		return nil
	}

	if err := initTemplates(d.Setup.Datasource,
		&d.Setup.DocumentTemplate,
		&d.Setup.UpsertTemplate); err != nil {
		return fmt.Errorf("parsing setup templates: %w", err)
	}
	for name, workload := range d.Workloads.Query {
		if err := initTemplates(workload.Datasource, &workload.QueryTemplate); err != nil {
			return fmt.Errorf("parsing query workload %q template: %w", name, err)
		}
		if workload.GroundTruth != "" {
			rs, ok := getDatasource(workload.Datasource).(datasource.RecallSource)
			if !ok {
				return fmt.Errorf("query workload %q sets ground_truth=%q, but datasource %q does not support ground truth", name, workload.GroundTruth, workload.Datasource)
			}
			workload.recallSource = rs
		}
	}
	for name, workload := range d.Workloads.Upsert {
		if err := initTemplates(workload.Datasource,
			&workload.DocumentTemplate,
			&workload.UpsertTemplate); err != nil {
			return fmt.Errorf("parsing upsert workload %q templates: %w", name, err)
		}
	}
	return nil
}

func makeFuncMap(ctx context.Context, ds datasource.Source) template.FuncMap {
	funcs := template.FuncMap{
		"N": func(n uint64) []struct{} {
			return make([]struct{}, n)
		},
		"add": func(a, b uint64) uint64 {
			return a + b
		},
		"sub": func(a, b uint64) uint64 {
			return a - b
		},
		"id": datasource.MonotonicIDs(),
		"number_between": func(min, max uint64) uint64 {
			return min + rand.Uint64N(max-min)
		},
		"string_with_cardinality": stringWithCardinality,
		"json": func(s string) string {
			b, _ := json.Marshal(s)
			return string(b)
		},
		"string": func(length uint64) string {
			var builder strings.Builder
			builder.Grow(int(length))
			for range length {
				builder.WriteByte(byte(rand.IntN(26) + 'a'))
			}
			return builder.String()
		},
		"uuid": func() string {
			return uuid.NewString()
		},
		"head_words": func(n uint64, s string) string {
			fields := strings.Fields(s)
			if uint64(len(fields)) < n {
				return strings.Join(fields, " ")
			}
			return strings.Join(fields[:n], " ")
		},
		"random_word": func(s string) string {
			fields := strings.Fields(s)
			if len(fields) == 0 {
				return ""
			}
			return fields[rand.IntN(len(fields))]
		},
		"truncate": func(n uint64, s string) string {
			if uint64(len(s)) <= n {
				return s
			}
			return s[:n]
		},
	}

	for key, fn := range ds.FuncMap(ctx) {
		funcs[key] = fn
	}
	return funcs
}

// stringWithCardinality generates a random string of the given length and
// cardinality. The cardinality is encoded into a string of ascii characters,
// and then padded with zeros to the desired length. Panics if the cardinality
// overflows the length.
func stringWithCardinality(length, cardinality uint64) (string, error) {
	const alphabet = "abcdefghijklmnopqrstuvwxyz"
	if cardinality > uint64(len(alphabet))*length {
		return "", fmt.Errorf(
			"string cardinality %d is too large for length %d",
			cardinality, length)
	}

	var (
		randomValue = rand.IntN(int(cardinality))
		lastChar    = alphabet[randomValue%len(alphabet)]
		numMaxChars = randomValue / len(alphabet)
	)
	ret := make([]byte, length)
	for i := 0; i < numMaxChars; i++ {
		ret[i] = alphabet[len(alphabet)-1]
	}
	ret[numMaxChars] = lastChar
	for i := numMaxChars + 1; i < int(length); i++ {
		ret[i] = '0'
	}
	return string(ret), nil
}

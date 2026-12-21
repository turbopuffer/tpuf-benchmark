package bench

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	md, err := toml.DecodeFile(path, &def)
	if err != nil {
		return nil, err
	}
	def.RawTOML = string(raw)
	def.WorkloadOrder = workloadOrder(md)
	def.ensureDefaults()
	if err := def.validate(); err != nil {
		return nil, err
	}
	return &def, nil
}

// Definition defines a benchmark, including the workload and configuration.
type Definition struct {
	Name       string        `toml:"name"`
	Duration   time.Duration `toml:"duration,omitempty"`
	Namespaces int           `toml:"namespaces"`
	// Nightly indicates the benchmark should run as part of the nightly suite.
	Nightly     bool            `toml:"nightly,omitempty"`
	Description string          `toml:"description,omitempty"`
	Setup       SetupDefinition `toml:"setup"`
	Workloads   Workloads       `toml:"workload"`
	// Sequential runs the workloads one after another, in the order in which
	// they appear in the definition file, each for the full duration. By
	// default, all workloads run in parallel for the duration.
	Sequential bool `toml:"sequential,omitempty"`

	// WorkloadOrder lists the workloads in the order in which they appear in
	// the definition file.
	WorkloadOrder []WorkloadRef `toml:"-"`

	// RawTOML is the original TOML source text of the definition file.
	RawTOML string `toml:"-"`
}

func (d *Definition) ensureDefaults() {
	d.Namespaces = defaultValue(d.Namespaces, 1)
	d.Duration = defaultValue(d.Duration, time.Minute*10)
	d.Setup.ensureDefaults()
	for _, w := range d.Workloads.Query {
		w.ensureDefaults()
	}
	for _, w := range d.Workloads.Upsert {
		w.ensureDefaults()
	}
}

// validate checks the definition upfront, so that a misconfigured workload
// doesn't only surface after earlier workloads have run.
func (d *Definition) validate() error {
	if d.Duration <= 0 || d.Namespaces <= 0 {
		return errors.New("duration and namespaces must be positive")
	}
	if n := len(d.Workloads.Query) + len(d.Workloads.Upsert); len(d.WorkloadOrder) != n {
		return fmt.Errorf("found %d workload(s) in the definition file, but %d were decoded", len(d.WorkloadOrder), n)
	}
	for name, w := range d.Workloads.Query {
		if err := w.validate(); err != nil {
			return fmt.Errorf("query workload %q: %w", name, err)
		}
	}
	for name, w := range d.Workloads.Upsert {
		if err := w.validate(); err != nil {
			return fmt.Errorf("upsert workload %q: %w", name, err)
		}
	}
	return nil
}

// Workloads matches TOML [workload.query.<name>] nested tables.
type Workloads struct {
	Query  map[string]*QueryWorkload  `toml:"query"`
	Upsert map[string]*UpsertWorkload `toml:"upsert"`
}

// WorkloadKind is the kind of a workload: query or upsert.
type WorkloadKind string

const (
	WorkloadKindQuery  WorkloadKind = "query"
	WorkloadKindUpsert WorkloadKind = "upsert"
)

// WorkloadRef identifies a workload of a definition.
type WorkloadRef struct {
	Kind WorkloadKind
	Name string
}

// workloadOrder returns the workloads of a definition in the order in which
// they appear in the TOML file.
func workloadOrder(md toml.MetaData) []WorkloadRef {
	var refs []WorkloadRef
	seen := make(map[WorkloadRef]bool)
	for _, key := range md.Keys() {
		if len(key) != 3 || key[0] != "workload" {
			continue
		}
		ref := WorkloadRef{Kind: WorkloadKind(key[1]), Name: key[2]}
		if ref.Kind != WorkloadKindQuery && ref.Kind != WorkloadKindUpsert {
			continue
		}
		if !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	return refs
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
	WaitForIndexing  bool            `toml:"wait_for_indexing,omitempty"`
	WarmCache        bool            `toml:"warm_cache,omitempty"`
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
	Datasource  datasource.Kind `toml:"datasource,omitempty"`
	QPS         float64         `toml:"qps"`
	Concurrency int             `toml:"concurrency,omitempty"`
	MaxRetries  int             `toml:"max_retries,omitempty"`
	// ActiveNamespacePct is the percentage of namespaces that will be queried.
	// Defaults to 1.0 (i.e. all namespaces).
	ActiveNamespacePct float64 `toml:"active_namespace_pct,omitempty"`
	// QueryTemplate is the template to use for querying the namespaces.
	QueryTemplate Template `toml:"template"`
	// QueryDistribution is the distribution of queries across the namespaces.
	// Options: "uniform", "round-robin", "pareto".
	QueryDistribution string `toml:"query_distribution,omitempty"`
	// QueryParetoAlpha is the alpha parameter for the Pareto distribution of
	// queries.
	QueryParetoAlpha float64 `toml:"query_pareto_alpha,omitempty"`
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

func (w *QueryWorkload) validate() error {
	if !(w.QPS > 0) || math.IsInf(w.QPS, 0) || w.Concurrency <= 0 {
		return errors.New("qps and concurrency must be positive and finite")
	}
	if w.ActiveNamespacePct < 0 || w.ActiveNamespacePct > 1 {
		return errors.New("active_namespace_pct must be between 0 and 1")
	}
	switch w.QueryDistribution {
	case "uniform", "round-robin":
	case "pareto":
		if w.QueryParetoAlpha <= 0 {
			return errors.New("query_pareto_alpha must be greater than 0")
		}
	default:
		return fmt.Errorf("unsupported query distribution: %s", w.QueryDistribution)
	}
	return nil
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

func (w *UpsertWorkload) validate() error {
	if !(w.WPS > 0) || math.IsInf(w.WPS, 0) || w.Concurrency <= 0 {
		return errors.New("wps and concurrency must be positive and finite")
	}
	if w.UpsertBatchSize <= 0 {
		return errors.New("upsert_batch_size must be greater than 0")
	}
	return nil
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
	cfg.DocumentCount = d.Setup.DocumentCount
	type preparedSource interface {
		PreparedFuncs(context.Context) map[string]func() error
	}
	timed := make(map[string]func() error)
	datasources := make(map[datasource.Kind]datasource.Source)
	initTemplates := func(kind datasource.Kind, workload bool, tmpls ...*Template) error {
		ds := datasources[kind]
		if ds == nil {
			ds = datasource.Make(ctx, kind, cfg)
			datasources[kind] = ds
		}
		funcs := makeFuncMap(ctx, ds)
		for _, tmpl := range tmpls {
			if err := tmpl.parse(funcs); err != nil {
				return err
			}
		}
		// Removing a helper from a valid template's function map tells us
		// whether it is called, even inside nested pipelines. Comments and
		// literals must not trigger a dataset download.
		if src, ok := ds.(preparedSource); ok && workload {
			for name, prepare := range src.PreparedFuncs(ctx) {
				fn := funcs[name]
				delete(funcs, name)
				for _, tmpl := range tmpls {
					if _, err := template.New("").Funcs(funcs).Parse(tmpl.raw); err != nil {
						timed[name] = prepare
						break
					}
				}
				funcs[name] = fn
			}
		}
		return nil
	}

	if err := initTemplates(d.Setup.Datasource, false,
		&d.Setup.DocumentTemplate,
		&d.Setup.UpsertTemplate); err != nil {
		return fmt.Errorf("parsing setup templates: %w", err)
	}
	for name, workload := range d.Workloads.Query {
		if err := initTemplates(workload.Datasource, true, &workload.QueryTemplate); err != nil {
			return fmt.Errorf("parsing query workload %q template: %w", name, err)
		}
	}
	for name, workload := range d.Workloads.Upsert {
		if err := initTemplates(workload.Datasource, true,
			&workload.DocumentTemplate,
			&workload.UpsertTemplate); err != nil {
			return fmt.Errorf("parsing upsert workload %q templates: %w", name, err)
		}
	}
	// Parse every template before starting large downloads. Setup-only
	// sources can stay lazy when the namespace is reused.
	for name, prepare := range timed {
		if err := prepare(); err != nil {
			return fmt.Errorf("preparing %s: %w", name, err)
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

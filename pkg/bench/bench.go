package bench

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
	"github.com/turbopuffer/tpuf-benchmark/pkg/runner"
	"github.com/turbopuffer/turbopuffer-go"
	"github.com/turbopuffer/turbopuffer-go/option"
	"golang.org/x/exp/rand"
	"golang.org/x/sync/errgroup"
	"gonum.org/v1/gonum/stat/distuv"
)

// ServiceConfig holds the configuration for accessing turbopuffer.
type ServiceConfig struct {
	APIKey           string
	Endpoint         string
	HostHeader       string
	AllowTLSInsecure bool
}

// NewClient creates a new turbopuffer client with the given configuration.
func (cfg *ServiceConfig) NewClient() turbopuffer.Client {
	transport := &http.Transport{
		// The idle connection timeout for AWS load balancers is 60s, but
		// Go's default is 90s. We need to turn this down to something that's
		// comfortably below the NLB timeout.
		IdleConnTimeout: 45 * time.Second,
	}
	if cfg.AllowTLSInsecure {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}

	tpufOptions := []option.RequestOption{
		option.WithAPIKey(cfg.APIKey),
		option.WithBaseURL(cfg.Endpoint),
		option.WithHTTPClient(&http.Client{
			Transport: transport,
		}),
	}
	if cfg.HostHeader != "" {
		tpufOptions = append(tpufOptions, option.WithHeader("Host", cfg.HostHeader))
	}
	return turbopuffer.NewClient(tpufOptions...)
}

// RuntimeConfig holds all user-provided runtime configuration for running a
// benchmark.
type RuntimeConfig struct {
	NamespacePrefix              string
	NamespaceSetupConcurrency    int
	NamespaceSetupConcurrencyMax int
	IfNonempty                   string
	OutputDir                    string
	WarmCache                    bool
	PurgeCache                   bool
	Duration                     time.Duration
}

func Run(
	ctx context.Context,
	client *turbopuffer.Client,
	def *Definition,
	cfg RuntimeConfig,
	logger *output.Logger,
) error {
	// Validate the output directory before doing any long-running work.
	if cfg.OutputDir != "" {
		if _, err := os.Stat(cfg.OutputDir); err == nil {
			return fmt.Errorf("output directory already exists: %s", cfg.OutputDir)
		}
	}
	if cfg.PurgeCache && (cfg.WarmCache || def.Setup.WarmCache) {
		return fmt.Errorf("cannot set both warm cache and purge cache")
	}

	logger.NextStage(output.StageSettingUpNamespaces)

	// Setup namespaces.
	ingestStart := time.Now()
	namespaces, sizes, err := func() (namespaces []*Namespace, sizes []int, err error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		return setupNamespaces(ctx, client, def, cfg, logger)
	}()
	if err != nil {
		return err
	}
	ingestDuration := time.Since(ingestStart)

	// Wait until all namespaces have been fully indexed.
	var indexedDuration time.Duration
	if def.Setup.WaitForIndexing {
		logger.NextStage(output.StageIndexing)
		task := logger.Task("indexing", len(namespaces))
		if err := waitForIndexing(ctx, task, namespaces...); err != nil {
			return fmt.Errorf("failed to wait for indexing: %w", err)
		}
		indexedDuration = time.Since(ingestStart)
	}

	// Log aggregate namespace stats.
	metadatas, err := forEachNamespace(ctx, namespaces,
		func(ctx context.Context, ns *Namespace) (*turbopuffer.NamespaceMetadata, error) {
			return ns.Metadata(ctx)
		})
	if err != nil {
		return err
	}
	var totalLogicalBytes, totalRowCount int64
	for _, m := range metadatas {
		totalLogicalBytes += m.ApproxLogicalBytes
		totalRowCount += m.ApproxRowCount
	}
	logger.Detailf("aggregate namespace stats: %s logical bytes, %s rows",
		humanize.Bytes(uint64(totalLogicalBytes)),
		humanize.Comma(totalRowCount))

	if cfg.PurgeCache {
		logger.NextStage(output.StagePurgingCache)
		logger.Detailf("purging caches before starting benchmark...")
		if err := purgeCache(ctx, namespaces...); err != nil {
			return fmt.Errorf("failed to purge cache: %w", err)
		}
	}

	if cfg.WarmCache || def.Setup.WarmCache {
		logger.NextStage(output.StageWarmingCache)
		logger.Detailf("warming caches before starting benchmark...")
		_, err := forEachNamespace(ctx, namespaces,
			func(ctx context.Context, ns *Namespace) (struct{}, error) {
				return struct{}{}, ns.WarmCache(ctx)
			})
		if err != nil {
			return fmt.Errorf("failed to warm cache: %w", err)
		}
	}

	if def.Setup.WaitForCacheHitRatio > 0 && len(def.Workloads.Query) > 0 {
		logger.NextStage(output.StageWarmingCache)
		if err := waitForWarmCache(ctx, logger, def.Setup.WaitForCacheHitRatio, def.Workloads.Query, namespaces...); err != nil {
			return err
		}
	}

	logger.NextStage(output.StageBenchmark)
	totalDuration := def.Duration
	if def.Sequential {
		totalDuration *= time.Duration(len(def.WorkloadOrder))
		logger.Detailf("starting benchmark; will run %d workload(s) sequentially for %s each",
			len(def.WorkloadOrder), def.Duration)
	} else {
		logger.Detailf("starting benchmark; will run for %s", def.Duration)
	}
	benchTask := logger.Task("benchmark", int(totalDuration.Seconds()))

	// Start up the reporter, i.e. to log the results of the benchmark
	// to the console periodically and write output files.
	reporter, err := StartReporter(def, cfg.OutputDir, logger)
	if err != nil {
		return fmt.Errorf("failed to start reporter: %w", err)
	}
	reporter.SetIngestResult(totalLogicalBytes, ingestDuration, indexedDuration, def.Setup.WaitForIndexing)
	defer func() {
		if err := reporter.Stop(); err != nil {
			logger.Errorf("failed to stop reporter: %v", err)
		}
	}()

	if err := runWorkloads(ctx, def, namespaces, sizes, reporter, benchTask); err != nil {
		return err
	}
	logger.NextStage(output.StageDone)
	return nil
}

// Each TOML workload has its own rate and concurrency budget. The shared
// runner schedules the requests and drains them before the workload ends.
func runWorkloads(
	ctx context.Context,
	def *Definition,
	namespaces []*Namespace,
	sizes []int,
	reporter *Reporter,
	task *output.TaskProgress,
) error {
	group, ctx := errgroup.WithContext(ctx)
	if def.Sequential {
		group.SetLimit(1)
	}
	for _, ref := range def.WorkloadOrder {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := runWorkload(ctx, def, ref, namespaces, sizes, reporter, task)
			if err != nil {
				return fmt.Errorf("%s workload %q: %w", ref.Kind, ref.Name, err)
			}
			return nil
		})
	}
	return group.Wait()
}

func runWorkload(
	ctx context.Context,
	def *Definition,
	ref WorkloadRef,
	namespaces []*Namespace,
	sizes []int,
	reporter *Reporter,
	task *output.TaskProgress,
) error {
	schedule := runner.Schedule{Duration: def.Duration}
	var request func(context.Context, runner.Arrival) (runner.Sample, error)
	var record func(runner.Sample) error
	switch ref.Kind {
	case WorkloadKindQuery:
		w := def.Workloads.Query[ref.Name]
		selectNamespace, err := querySelector(sizes, w)
		if err != nil {
			return err
		}
		schedule.QueriesPerSecond, schedule.Workers = w.QPS, w.Concurrency
		task.Detailf("query %q: %.2f QPS (%s distribution)", ref.Name, w.QPS, w.QueryDistribution)
		request = func(ctx context.Context, _ runner.Arrival) (runner.Sample, error) {
			i := selectNamespace()
			ns := namespaces[i]
			perf, _, err := ns.Query(ctx, w.MaxRetries, w.QueryTemplate)
			if err != nil {
				return runner.Sample{}, err
			}
			if perf == nil {
				return runner.Sample{}, fmt.Errorf("query namespace %s not found", ns.ID())
			}
			x := querySample(perf)
			x.Namespace = i
			return x, nil
		}
		record = func(x runner.Sample) error {
			return reporter.reportQuery(ref.Name, namespaces[x.Namespace].ID(), sizes[x.Namespace], x)
		}
	case WorkloadKindUpsert:
		w := def.Workloads.Upsert[ref.Name]
		order := rand.Perm(len(namespaces))
		schedule.UpdatesPerSecond, schedule.Workers = w.WPS/float64(w.UpsertBatchSize), w.Concurrency
		task.Detailf("upsert %q: %.2f documents/s in batches of %d", ref.Name, w.WPS, w.UpsertBatchSize)
		request = func(ctx context.Context, a runner.Arrival) (runner.Sample, error) {
			i := order[a.Sequence%len(order)]
			_, size, err := namespaces[i].Upsert(ctx, w.UpsertBatchSize, w.DocumentTemplate, w.UpsertTemplate)
			return runner.Sample{Namespace: i, Bytes: size, Success: err == nil}, err
		}
		record = func(x runner.Sample) error {
			return reporter.reportUpsert(ref.Name, namespaces[x.Namespace].ID(), w.UpsertBatchSize, x)
		}
	default:
		return fmt.Errorf("unknown workload kind %q", ref.Kind)
	}

	reporter.StartWorkload(ref)
	stats, err := runner.Run(ctx, schedule, request, record)
	reporter.finishWorkload(ref, stats)
	task.Detailf("%s %q: %d planned, %d sent, %d skipped (%d busy, %d late) in %s",
		ref.Kind, ref.Name, stats.Planned, stats.Sent, stats.SkippedBusy+stats.SkippedLate,
		stats.SkippedBusy, stats.SkippedLate, stats.Elapsed)
	return err
}

// purgeCache purges the cache of all the given namespaces.
// Used to ensure that the benchmark is as fair as possible, i.e. always starting
// off from a cold cache and having it warm up over time.
func purgeCache(ctx context.Context, namespaces ...*Namespace) error {
	_, err := forEachNamespace(ctx, namespaces,
		func(ctx context.Context, ns *Namespace) (struct{}, error) {
			return struct{}{}, ns.PurgeCache(ctx)
		})
	return err
}

// waitForWarmCache polls with workload queries until each workload reports a
// cache hit ratio >= minCacheHitRatio for consecutiveWarmQueries consecutive
// queries on every namespace.
func waitForWarmCache(ctx context.Context, logger *output.Logger, minCacheHitRatio float64, queryWorkloads map[string]*QueryWorkload, namespaces ...*Namespace) error {
	const consecutiveWarmQueries = 3
	logger.Detailf("waiting for cache hit ratio >= %.2f (%d consecutive queries per workload)...", minCacheHitRatio, consecutiveWarmQueries)
	_, err := forEachNamespace(ctx, namespaces,
		func(ctx context.Context, ns *Namespace) (struct{}, error) {
			const minBackoff = 128 * time.Millisecond
			const maxBackoff = 8 * time.Second

			// Track consecutive passes per workload.
			consecutive := make(map[string]int, len(queryWorkloads))
			for backoff := minBackoff; ; {
				for name, workload := range queryWorkloads {
					if consecutive[name] >= consecutiveWarmQueries {
						continue
					}
					perf, _, err := ns.Query(ctx, 0, workload.QueryTemplate)
					if err != nil {
						return struct{}{}, err
					}
					if perf.CacheHitRatio >= minCacheHitRatio {
						consecutive[name]++
						logger.Detailf("namespace %s workload %s cache_hit_ratio=%.4f (%d/%d)",
							ns.ID(), name, perf.CacheHitRatio, consecutive[name], consecutiveWarmQueries)
						backoff = max(backoff/2, minBackoff)
					} else {
						logger.Detailf("namespace %s workload %s cache_hit_ratio=%.4f < %.2f; resetting and backing off for %s",
							ns.ID(), name, perf.CacheHitRatio, minCacheHitRatio, backoff)
						consecutive[name] = 0
						backoff = min(backoff*2, maxBackoff)
						break
					}
				}
				allDone := true
				for name := range queryWorkloads {
					if consecutive[name] < consecutiveWarmQueries {
						allDone = false
						break
					}
				}
				if allDone {
					return struct{}{}, nil
				}
				select {
				case <-ctx.Done():
					return struct{}{}, ctx.Err()
				case <-time.After(backoff):
				}
			}
		})
	return err
}

// Generates a sorted list of namespace sizes, totalling `total` documents
// across `n` namespaces. The sizes are generated using a lognormal distribution
// with the provided `mu` and `sigma` parameters.
func generateLognormalSizes(n int, total int64, mu, sigma float64) []int {
	ln := distuv.LogNormal{
		Mu:    mu,
		Sigma: sigma,
		Src:   rand.NewSource(42),
	}

	var (
		samples      = make([]float64, n)
		totalSamples float64
	)
	for i := range samples {
		s := ln.Rand()
		samples[i] = s
		totalSamples += s
	}
	slices.Sort(samples)

	sizes := make([]int, n)
	for i := range sizes {
		sizes[i] = int(float64(total) * (samples[i] / totalSamples))
	}

	return sizes
}

// Array of sizes should be sorted
func printSizeDistributionOverview(sizes []int, logger *output.Logger) {
	percentile := func(p float64) int {
		return sizes[int(float64(len(sizes))*p)]
	}

	logger.Detailf("namespace size distribution (across %d namespaces):", len(sizes))
	logger.Detailf("min: %d", sizes[0])
	logger.Detailf("25th percentile: %d", percentile(0.25))
	logger.Detailf("50th percentile: %d", percentile(0.5))
	logger.Detailf("75th percentile: %d", percentile(0.75))
	logger.Detailf("90th percentile: %d", percentile(0.9))
	logger.Detailf("95th percentile: %d", percentile(0.95))
	logger.Detailf("99th percentile: %d", percentile(0.99))
	logger.Detailf("99.9th percentile: %d", percentile(0.999))
	logger.Detailf("max: %d", sizes[len(sizes)-1])

	var sum int64
	for _, s := range sizes {
		sum += int64(s)
	}
	logger.Detailf("total documents across all namespaces: %d", sum)
}

// waitForIndexing waits for a set of namespaces to be indexed. This is useful
// after we've upserted a large number of documents into a namespace, and we
// want to wait until the namespace is fully indexed before starting the
// benchmark.
func waitForIndexing(ctx context.Context, task *output.TaskProgress, namespaces ...*Namespace) error {
	if len(namespaces) == 0 {
		return nil
	}

	pending := slices.Clone(namespaces)
	task.Detailf(
		"waiting for %d namespace(s) to be indexed before starting benchmark",
		len(namespaces),
	)

	for len(pending) > 0 {
		metadatas, err := forEachNamespace(ctx, pending,
			func(ctx context.Context, ns *Namespace) (*turbopuffer.NamespaceMetadata, error) {
				return ns.Metadata(ctx)
			})
		if err != nil {
			return fmt.Errorf("waiting for namespaces to be indexed: %w", err)
		}

		var unindexedBytes uint64
		stillPending := pending[:0]
		for i, m := range metadatas {
			if m.Index.Status != "up-to-date" {
				unindexedBytes += uint64(m.Index.UnindexedBytes)
				stillPending = append(stillPending, pending[i])
			}
		}
		pending = stillPending

		if len(pending) == 0 {
			break
		}
		task.Detailf("%d namespace(s) with %s unindexed data, waiting 10s...",
			len(pending), humanize.Bytes(unindexedBytes))
		task.SetProgression(len(namespaces)-len(pending), "%d namespace(s) with %s unindexed data still indexing",
			len(pending), humanize.Bytes(unindexedBytes))
		time.Sleep(10 * time.Second)
	}
	task.Detailf("all namespaces have been indexed")
	return nil
}

// querySelector chooses from non-empty active namespaces. Access to a
// stateful distribution, such as round robin, is serialized across workers.
func querySelector(sizes []int, queryWorkload *QueryWorkload) (func() int, error) {
	// Randomize the order of the namespaces, i.e.
	// decorrelate the query distribution from the size of the namespace
	indexes := make([]int, 0, len(sizes))
	for i := range sizes {
		if sizes[i] == 0 {
			continue // Don't query zero-sized namespaces
		}
		indexes = append(indexes, i)
	}
	rand.Shuffle(len(indexes), func(i, j int) {
		indexes[i], indexes[j] = indexes[j], indexes[i]
	})

	// It's common that only a subset of the namespaces are active at
	// a given time. Simulate this here by trimming set of namespaces.
	activeNamespaces := int(float64(len(indexes)) * queryWorkload.ActiveNamespacePct)
	if len(indexes) == 0 {
		return nil, fmt.Errorf("no non-empty namespaces to query")
	}
	indexes = indexes[:max(1, activeNamespaces)]

	// Build a query distribution which'll determine how queries are
	// distributed across the namespaces.
	var queryDistribution QueryDistribution
	switch queryWorkload.QueryDistribution {
	case "uniform":
		queryDistribution = NewUniformQueryDistribution(len(indexes))
	case "round-robin":
		queryDistribution = NewRoundRobinQueryDistribution(len(indexes))
	case "pareto":
		queryDistribution = NewParetoQueryDistribution(len(indexes), queryWorkload.QueryParetoAlpha)
	default:
		return nil, fmt.Errorf("unsupported query distribution: %s", queryWorkload.QueryDistribution)
	}

	var mu sync.Mutex
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return indexes[queryDistribution.NextIndex()]
	}, nil
}

package bench

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/turbopuffer/tpuf-benchmark/pkg/output"
	"github.com/turbopuffer/tpuf-benchmark/pkg/runner"
	"github.com/turbopuffer/turbopuffer-go"
)

// benchmarkingData holds structured benchmark report data for display. During
// periodic updates (isCumulative=false), both window and cumulative fields are
// populated. During the final report (isCumulative=true), only the window
// fields are populated with cumulative data.
type benchmarkingData struct {
	runtime      time.Duration
	windowSize   time.Duration
	isCumulative bool

	// Keyed by workload name, each containing per-temperature entries.
	queryReports map[string][]queryReportEntry
	// Keyed by workload name.
	upsertReports map[string]*upsertReportEntry

	// Cumulative data covering the entire benchmark run so far.
	// Populated alongside window data during periodic updates.
	cumulativeQueryReports  map[string][]queryReportEntry
	cumulativeUpsertReports map[string]*upsertReportEntry
}

// queryReportEntry holds report data for one cache temperature tier.
type queryReportEntry struct {
	cacheTemperature string
	count            int
	throughput       float64
	latencies        latencyPercentiles
}

// upsertReportEntry holds report data for upserts.
type upsertReportEntry struct {
	numRequests  int
	numDocuments int64
	totalBytes   int64
	throughput   float64
	latencies    latencyPercentiles
}

// latencyPercentiles holds latency percentile values in milliseconds.
type latencyPercentiles struct {
	Min  int64 `json:"min"`
	P10  int64 `json:"p10"`
	P25  int64 `json:"p25"`
	P50  int64 `json:"p50"`
	P75  int64 `json:"p75"`
	P90  int64 `json:"p90"`
	P95  int64 `json:"p95"`
	P99  int64 `json:"p99"`
	P999 int64 `json:"p999"`
	Max  int64 `json:"max"`
}

// queryWorkloadMetrics holds per-cache-temperature histograms for a single
// named query workload.
type queryWorkloadMetrics struct {
	latencies map[CacheTemperature]*metricsReporter
	combined  *metricsReporter
}

func newQueryWorkloadMetrics() *queryWorkloadMetrics {
	m := &queryWorkloadMetrics{
		latencies: make(map[CacheTemperature]*metricsReporter),
		combined:  newMetricsReporter(),
	}
	for _, temp := range AllCacheTemperatures() {
		m.latencies[temp] = newMetricsReporter()
	}
	return m
}

// upsertWorkloadMetrics holds the histogram and doc/byte counters for a single
// named upsert workload.
type upsertWorkloadMetrics struct {
	latencies       *metricsReporter
	windowDocs      int64
	windowBytes     int64
	cumulativeDocs  int64
	cumulativeBytes int64
}

func newUpsertWorkloadMetrics() *upsertWorkloadMetrics {
	return &upsertWorkloadMetrics{
		latencies: newMetricsReporter(),
	}
}

// metricsReporter keeps separate rolling and cumulative windows.
type metricsReporter struct {
	window, cumulative *runner.Metrics
}

var promHistogramBuckets = prometheus.ExponentialBucketsRange(0.5, 60000, 128)

func newMetricsReporter() *metricsReporter {
	return &metricsReporter{runner.NewStreamingMetrics(), runner.NewStreamingMetrics()}
}

func (m *metricsReporter) record(x runner.Sample) {
	m.window.Record(x)
	m.cumulative.Record(x)
}

func (m *metricsReporter) period(allPeriods bool) *runner.Metrics {
	if allPeriods {
		return m.cumulative
	}
	return m.window
}

// Preserve integer milliseconds in existing reports. Truncate only at output.
func percentiles(m *runner.Metrics) latencyPercentiles {
	return latencyPercentiles{
		Min:  int64(m.Quantile(0)),
		P10:  int64(m.Quantile(.10)),
		P25:  int64(m.Quantile(.25)),
		P50:  int64(m.Quantile(.50)),
		P75:  int64(m.Quantile(.75)),
		P90:  int64(m.Quantile(.90)),
		P95:  int64(m.Quantile(.95)),
		P99:  int64(m.Quantile(.99)),
		P999: int64(m.Quantile(.999)),
		Max:  int64(m.Quantile(1)),
	}
}

// Reporter is used to report on the outcome of a benchmark run
// by printing out the results to the console and a set of output
// files.
type Reporter struct {
	sync.Mutex
	definition      *Definition
	outputDir       string
	printInterval   time.Duration
	firstReportTime time.Time
	lastReportTime  time.Time
	logger          *output.Logger

	// Query metrics: one set of per-temperature histograms per workload name.
	queryMetrics map[string]*queryWorkloadMetrics
	queriesCSV   *csvFile

	// Upsert metrics: one set of counters/histograms per workload name.
	upsertMetrics map[string]*upsertWorkloadMetrics
	upsertsCSV    *csvFile

	// Ingest metrics: populated after the setup phase completes.
	ingestBytes           int64
	ingestDuration        time.Duration
	ingestIndexedDuration time.Duration // zero if wait_for_indexing is false
	waitedForIndexing     bool

	// Each workload drains independently, even when running in parallel.
	workloadSpans map[WorkloadRef]*workloadSpan

	// Prometheus histogram metrics for latency tracking.
	promQueryHist  *prometheus.HistogramVec
	promUpsertHist *prometheus.HistogramVec
}

// StartReporter starts a new reporter.
func StartReporter(def *Definition, outputDir string, logger *output.Logger) (*Reporter, error) {
	var err error
	out := outputDir
	if out == "" {
		if err := os.MkdirAll("results", 0755); err != nil {
			return nil, fmt.Errorf("failed to create results directory: %w", err)
		}
		out, err = os.MkdirTemp("results", def.Name+"_*")
		if err != nil {
			return nil, fmt.Errorf("failed to create output directory: %w", err)
		}
		logger.Detailf("no -output-dir specified, using temporary directory: %s", out)
	} else {
		if _, err := os.Stat(out); err == nil {
			return nil, fmt.Errorf("output directory already exists: %s", out)
		}
		if err := os.MkdirAll(out, 0755); err != nil {
			return nil, fmt.Errorf("failed to create output directory: %w", err)
		}
	}

	r := &Reporter{
		definition:    def,
		outputDir:     out,
		printInterval: 10 * time.Second,
		logger:        logger,
		queryMetrics:  make(map[string]*queryWorkloadMetrics),
		upsertMetrics: make(map[string]*upsertWorkloadMetrics),
		workloadSpans: make(map[WorkloadRef]*workloadSpan),
		promQueryHist: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tpufbench_query_duration_ms",
			Help:    "Client-observed query latency in milliseconds.",
			Buckets: promHistogramBuckets,
		}, []string{"workload", "cache_temperature"}),
		promUpsertHist: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tpufbench_upsert_duration_ms",
			Help:    "Client-observed upsert latency in milliseconds.",
			Buckets: promHistogramBuckets,
		}, []string{"workload"}),
	}
	if err := prometheus.Register(r.promQueryHist); err != nil {
		return nil, err
	}
	if err := prometheus.Register(r.promUpsertHist); err != nil {
		prometheus.Unregister(r.promQueryHist)
		return nil, err
	}

	r.queriesCSV, err = createCSV(out, "queries.csv", []string{
		"workload", "namespace", "size", "cache_temperature",
		"client_duration_ms", "server_duration_ms", "exhaustive_count",
	})
	if err != nil {
		return nil, errors.Join(err, r.close())
	}
	r.upsertsCSV, err = createCSV(out, "upserts.csv", []string{
		"workload", "namespace", "num_documents", "request_bytes", "client_duration_ms",
	})
	if err != nil {
		return nil, errors.Join(err, r.close())
	}

	r.firstReportTime = time.Now()
	r.lastReportTime = r.firstReportTime
	return r, nil
}

type csvFile struct {
	*csv.Writer
	file *os.File
}

func (w *csvFile) close() error {
	if w == nil {
		return nil
	}
	w.Flush()
	return errors.Join(w.Error(), w.file.Close())
}

func createCSV(dir, name string, headers []string) (*csvFile, error) {
	f, err := os.Create(fmt.Sprintf("%s/%s", dir, name))
	if err != nil {
		return nil, fmt.Errorf("failed to create %s: %w", name, err)
	}
	w := csv.NewWriter(f)
	if err := w.Write(headers); err != nil {
		f.Close()
		return nil, fmt.Errorf("failed to write header to %s: %w", name, err)
	}
	return &csvFile{w, f}, nil
}

// getOrCreateQueryMetrics returns the queryWorkloadMetrics for the given
// workload name, creating it if necessary. Must be called with the lock held.
func (r *Reporter) getOrCreateQueryMetrics(workload string) *queryWorkloadMetrics {
	qm, ok := r.queryMetrics[workload]
	if !ok {
		qm = newQueryWorkloadMetrics()
		r.queryMetrics[workload] = qm
	}
	return qm
}

// getOrCreateUpsertMetrics returns the upsertWorkloadMetrics for the given
// workload name, creating it if necessary. Must be called with the lock held.
func (r *Reporter) getOrCreateUpsertMetrics(workload string) *upsertWorkloadMetrics {
	um, ok := r.upsertMetrics[workload]
	if !ok {
		um = newUpsertWorkloadMetrics()
		r.upsertMetrics[workload] = um
	}
	return um
}

// ReportQuery reports the results of a single query.
func (r *Reporter) ReportQuery(
	workload string,
	namespace string,
	size int,
	clientDuration time.Duration,
	performance *turbopuffer.QueryPerformance,
) error {
	x := querySample(performance)
	x.Client = float64(clientDuration) / float64(time.Millisecond)
	return r.reportQuery(workload, namespace, size, x)
}

func querySample(p *turbopuffer.QueryPerformance) runner.Sample {
	return runner.Sample{
		Success: true, Cache: string(p.CacheTemperature),
		Server: float64(p.ServerTotalMs), Exhaustive: p.ExhaustiveSearchCount,
	}
}

func (r *Reporter) reportQuery(workload, namespace string, size int, x runner.Sample) error {
	r.Lock()
	defer r.Unlock()

	temp := CacheTemperature(x.Cache)
	if x.Success && !temp.Valid() {
		return fmt.Errorf("unknown query cache temperature %q", temp)
	}
	qm := r.getOrCreateQueryMetrics(workload)
	qm.combined.record(x)
	if !x.Success {
		return nil
	}
	qm.latencies[temp].record(x)
	r.promQueryHist.WithLabelValues(workload, string(temp)).Observe(x.Client)

	if r.queriesCSV != nil {
		if err := r.queriesCSV.Write([]string{
			workload,
			namespace,
			strconv.FormatInt(int64(size), 10),
			string(temp),
			strconv.FormatInt(int64(x.Client), 10),
			strconv.FormatInt(int64(x.Server), 10),
			strconv.FormatInt(x.Exhaustive, 10),
		}); err != nil {
			return fmt.Errorf("failed to write query to queries.csv: %w", err)
		}
	}

	r.maybePrintReport()
	return nil
}

// ReportUpsert reports the results of a single upsert.
func (r *Reporter) ReportUpsert(
	workload string,
	namespace string,
	numDocuments int,
	totalBytes int,
	clientDuration time.Duration,
) error {
	return r.reportUpsert(workload, namespace, numDocuments, runner.Sample{
		Success: true, Write: true, Bytes: totalBytes,
		Client: float64(clientDuration) / float64(time.Millisecond),
	})
}

func (r *Reporter) reportUpsert(workload, namespace string, numDocuments int, x runner.Sample) error {
	r.Lock()
	defer r.Unlock()

	um := r.getOrCreateUpsertMetrics(workload)
	um.latencies.record(x)
	if !x.Success {
		return nil
	}
	r.promUpsertHist.WithLabelValues(workload).Observe(x.Client)
	totalBytes := x.Bytes
	um.windowDocs += int64(numDocuments)
	um.windowBytes += int64(totalBytes)
	um.cumulativeDocs += int64(numDocuments)
	um.cumulativeBytes += int64(totalBytes)

	if r.upsertsCSV != nil {
		if err := r.upsertsCSV.Write([]string{
			workload,
			namespace,
			strconv.FormatInt(int64(numDocuments), 10),
			strconv.FormatInt(int64(totalBytes), 10),
			strconv.FormatInt(int64(x.Client), 10),
		}); err != nil {
			return fmt.Errorf("failed to write upsert to upserts.csv: %w", err)
		}
	}

	r.maybePrintReport()
	return nil
}

// workloadSpan is the time span over which a workload ran. end is zero while
// the workload is still running.
type workloadSpan struct {
	start, end time.Time
}

// StartWorkload records that the given workload starts running.
func (r *Reporter) StartWorkload(ref WorkloadRef) {
	r.Lock()
	defer r.Unlock()
	r.workloadSpans[ref] = &workloadSpan{start: time.Now()}
}

// EndWorkload records that the given workload stopped running.
func (r *Reporter) EndWorkload(ref WorkloadRef) {
	r.Lock()
	defer r.Unlock()
	if span, ok := r.workloadSpans[ref]; ok {
		span.end = time.Now()
	}
}

// Use the runner's clock for the final rate, including any outstanding requests.
func (r *Reporter) finishWorkload(ref WorkloadRef, stats runner.RunStats) {
	r.Lock()
	defer r.Unlock()
	r.workloadSpans[ref] = &workloadSpan{start: stats.Start, end: stats.Start.Add(stats.Elapsed)}
}

// cumulativeDuration returns the duration over which to compute the
// cumulative throughput of the given workload: the time it ran if known, the
// given benchmark duration otherwise. Must be called with the lock held.
func (r *Reporter) cumulativeDuration(ref WorkloadRef, dur time.Duration) time.Duration {
	span, ok := r.workloadSpans[ref]
	if !ok {
		return dur
	}
	end := span.end
	if end.IsZero() {
		end = time.Now()
	}
	return end.Sub(span.start)
}

// SetIngestResult records the results of the data ingestion (setup) phase.
func (r *Reporter) SetIngestResult(bytes int64, ingestDuration, indexedDuration time.Duration, waitedForIndexing bool) {
	r.Lock()
	defer r.Unlock()
	r.ingestBytes = bytes
	r.ingestDuration = ingestDuration
	r.ingestIndexedDuration = indexedDuration
	r.waitedForIndexing = waitedForIndexing
}

func (r *Reporter) close() error {
	prometheus.Unregister(r.promQueryHist)
	prometheus.Unregister(r.promUpsertHist)
	return errors.Join(r.queriesCSV.close(), r.upsertsCSV.close())
}

// Stop flushes the CSV files and writes the final report.
func (r *Reporter) Stop() error {
	r.Lock()
	defer r.Unlock()

	if err := r.close(); err != nil {
		return fmt.Errorf("closing benchmark output: %w", err)
	}

	dur := time.Since(r.firstReportTime)
	reportData := r.buildReportData(true, dur)
	r.logReport(reportData)

	if r.outputDir != "" {
		finalReport := r.generateJSONReport(reportData)
		f, err := os.Create(fmt.Sprintf("%s/report.json", r.outputDir))
		if err != nil {
			return fmt.Errorf("failed to create report.json: %w", err)
		}
		if err := errors.Join(json.NewEncoder(f).Encode(finalReport), f.Close()); err != nil {
			return fmt.Errorf("failed to write report.json: %w", err)
		}
		r.logger.Detailf("results written to: %s", r.outputDir)
	}
	return nil
}

// buildReportData constructs structured report data for logging.
func (r *Reporter) buildReportData(allPeriods bool, dur time.Duration) benchmarkingData {
	data := benchmarkingData{
		runtime:       time.Since(r.firstReportTime).Round(time.Second),
		windowSize:    r.printInterval,
		isCumulative:  allPeriods,
		queryReports:  make(map[string][]queryReportEntry),
		upsertReports: make(map[string]*upsertReportEntry),
	}

	for workload, qm := range r.queryMetrics {
		dur := dur
		if allPeriods {
			dur = r.cumulativeDuration(WorkloadRef{Kind: WorkloadKindQuery, Name: workload}, dur)
		}
		add := func(temp string, m *runner.Metrics) {
			data.queryReports[workload] = append(data.queryReports[workload], queryReportEntry{
				cacheTemperature: temp, count: m.Success,
				throughput: runner.Throughput(m.Success, dur.Seconds()),
				latencies:  percentiles(m),
			})
		}
		for _, temp := range AllCacheTemperatures() {
			add(string(temp), qm.latencies[temp].period(allPeriods))
		}
		if combined := qm.combined.period(allPeriods); combined.Success > 0 {
			add("combined", combined)
		}
	}

	for workload, um := range r.upsertMetrics {
		m := um.latencies.period(allPeriods)
		if m.Success == 0 {
			continue
		}
		duration, docs, bytes := dur, um.windowDocs, um.windowBytes
		if allPeriods {
			duration = r.cumulativeDuration(WorkloadRef{Kind: WorkloadKindUpsert, Name: workload}, dur)
			docs, bytes = um.cumulativeDocs, um.cumulativeBytes
		}
		data.upsertReports[workload] = &upsertReportEntry{
			numRequests: m.Success, numDocuments: docs, totalBytes: bytes,
			throughput: runner.Throughput(m.Success, duration.Seconds()),
			latencies:  percentiles(m),
		}
	}

	return data
}

// maybePrintReport prints a report if the print interval has elapsed.
// Requires the lock to be held.
func (r *Reporter) maybePrintReport() {
	now := time.Now()
	if time.Since(r.lastReportTime) < r.printInterval {
		return
	}

	windowDur := now.Sub(r.lastReportTime)
	totalDur := now.Sub(r.firstReportTime)
	reportData := r.buildReportData(false, windowDur)

	// Also build cumulative data so both windows are logged.
	cumulativeData := r.buildReportData(true, totalDur)
	reportData.cumulativeQueryReports = cumulativeData.queryReports
	reportData.cumulativeUpsertReports = cumulativeData.upsertReports

	r.logReport(reportData)
	r.lastReportTime = now

	// Advance the reporting window.
	for _, qm := range r.queryMetrics {
		qm.combined.window.Reset()
		for _, m := range qm.latencies {
			m.window.Reset()
		}
	}
	for _, um := range r.upsertMetrics {
		um.latencies.window.Reset()
		um.windowDocs = 0
		um.windowBytes = 0
	}
}

// logReport writes a formatted benchmark report through the logger.
func (r *Reporter) logReport(data benchmarkingData) {
	r.logger.WriteLines(func(p string, w io.Writer) {
		if data.isCumulative {
			fmt.Fprintf(w, "\n%s Cumulative report for the entire benchmark:\n", p)
		} else {
			fmt.Fprintf(w, "\n%s (%s) Report for the last %s:\n", p, data.runtime, data.windowSize)
		}

		logQueryReports(w, p, data.queryReports)
		logUpsertReports(w, p, data.upsertReports)

		// Print cumulative data alongside window data when available.
		if !data.isCumulative && (len(data.cumulativeQueryReports) > 0 || len(data.cumulativeUpsertReports) > 0) {
			fmt.Fprintf(w, "\n%s Cumulative (overall):\n", p)
			logQueryReports(w, p, data.cumulativeQueryReports)
			logUpsertReports(w, p, data.cumulativeUpsertReports)
		}
	})
}

func logQueryReports(w io.Writer, p string, reports map[string][]queryReportEntry) {
	for _, workload := range sortedKeys(reports) {
		fmt.Fprintf(w, "%s   [%s] queries:\n", p, workload)
		for _, qr := range reports[workload] {
			fmt.Fprintf(w, "%s     %s:\n", p, qr.cacheTemperature)
			fmt.Fprintf(w, "%s       count: %d\n", p, qr.count)
			fmt.Fprintf(w, "%s       throughput: %.1f queries/sec\n", p, qr.throughput)
			fmt.Fprintf(w, "%s       latencies: %s\n", p, formatLatencies(qr.latencies))
		}
	}
}

func logUpsertReports(w io.Writer, p string, reports map[string]*upsertReportEntry) {
	for _, workload := range sortedKeys(reports) {
		ur := reports[workload]
		if ur == nil {
			continue
		}
		fmt.Fprintf(w, "%s   [%s] upserts:\n", p, workload)
		fmt.Fprintf(w, "%s     num_requests: %d\n", p, ur.numRequests)
		fmt.Fprintf(w, "%s     num_documents: %d\n", p, ur.numDocuments)
		fmt.Fprintf(w, "%s     total_bytes: %d\n", p, ur.totalBytes)
		fmt.Fprintf(w, "%s     throughput: %.1f requests/sec\n", p, ur.throughput)
		fmt.Fprintf(w, "%s     latencies: %s\n", p, formatLatencies(ur.latencies))
	}
}

func formatLatencies(l latencyPercentiles) string {
	return fmt.Sprintf(
		"min=%dms, p50=%dms, p90=%dms, p99=%dms, p99.9=%dms, max=%dms",
		l.Min, l.P50, l.P90, l.P99, l.P999, l.Max,
	)
}

// sortedKeys returns the keys of a map in sorted order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// generateJSONReport builds the final JSON report from cumulative metrics.
func (r *Reporter) generateJSONReport(data benchmarkingData) map[string]any {
	result := make(map[string]any)

	result["benchmark"] = map[string]any{
		"name":          r.definition.Name,
		"namespaces":    r.definition.Namespaces,
		"duration":      r.definition.Duration.String(),
		"duration_secs": int64(r.definition.Duration.Seconds()),
		"sequential":    r.definition.Sequential,
		"definition":    r.definition.RawTOML,
	}

	ingest := map[string]any{
		"count":                r.definition.Setup.DocumentCount,
		"bytes":                r.ingestBytes,
		"ingest_duration":      r.ingestDuration.String(),
		"ingest_duration_secs": int64(r.ingestDuration.Seconds()),
	}
	if r.waitedForIndexing {
		ingest["indexed_duration"] = r.ingestIndexedDuration.String()
		ingest["indexed_duration_secs"] = int64(r.ingestIndexedDuration.Seconds())
	}
	result["ingest"] = ingest

	if len(data.queryReports) > 0 {
		queries := make(map[string]any)
		for workload, entries := range data.queryReports {
			byTemp := make(map[string]any)
			for _, entry := range entries {
				if entry.count > 0 {
					byTemp[entry.cacheTemperature] = map[string]any{
						"count": entry.count, "throughput": entry.throughput, "latencies": entry.latencies,
					}
				}
			}
			queries[workload] = byTemp
		}
		result["queries"] = queries
	}
	if len(data.upsertReports) > 0 {
		upserts := make(map[string]any)
		for workload, entry := range data.upsertReports {
			upserts[workload] = map[string]any{
				"count": entry.numRequests, "throughput": entry.throughput, "latencies": entry.latencies,
				"num_documents": entry.numDocuments, "total_bytes": entry.totalBytes,
			}
		}
		result["upserts"] = upserts
	}
	return result
}

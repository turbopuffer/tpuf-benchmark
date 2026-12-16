# turbopuffer v3 benchmark suite

These 66 fixed TOMLs measure v3 price:performance across search, analytics,
and indexing. Each runner targets something hard about its workload rather
than repeating the same scaling sweeps for every query shape. The main scale
axis is **documents in a single namespace**: 10M by default, with most runs
at or below 100M total documents.

| Group | Runners | What varies |
| --- | ---: | --- |
| Dense ANN | 13 | Corpus size, pinning, large result sets, selective and anti-correlated filters, concurrent writes, and cache bypass |
| Exact kNN | 2 | Match-all and 1% eligibility |
| BM25 | 14 | Corpus size, pinning, 8/16/32-term inputs, large result sets, multi-field and business signals, prefix lookup, filtering, and concurrent writes |
| Hybrid RRF | 3 | 10M/100M documents and candidate filtering in both retrieval legs |
| Multitenant | 12 | Nine namespace-ladder runs plus high-load hybrid, cold first-touch hybrid, and a single-tenant burst approximation |
| Regex | 4 | Literal pruning, a pattern with no fixed literal, scale, and live filtered log search |
| Fuzzy | 2 | One vs. two edits |
| Lookups | 2 | Recent-items feed and ten-ID batch |
| Analytics | 8 | Ungrouped aggregates, grouping cardinality/selectivity, and web analytics |
| Writes and indexing | 6 | Per-namespace backpressure on/off, three 100M index builds, and tenant onboarding |

The ANN and BM25 ladders go from 10M and 100M unpinned to 1B, 10B, and
100B pinned with 4, 32, and 256 shards respectively. The ANN billion-scale
runs use the same synthetic 96d f16 cosine vectors. Both shapes also have a
pinned 100M saturation probe; its fixed 100K QPS / 1,024 concurrency are offered
load ceilings, not achieved rates. Check whether the client or server saturates
and compare achieved throughput and latency.

The multitenant ladder keeps 10K documents per namespace across 1K, 100K, and
1M namespaces for ANN, BM25, and hybrid. It tests price:performance under
skewed tenant demand, not maximum aggregate write rate: separate tenant WALs
make aggregate write load primarily a router-throughput measurement. Pareto
alpha 1.16 approximates 80/20 popularity; report the observed split. The
dedicated 80/20 hybrid case doubles the ladder's offered load. The first-touch
hybrid case instead uses round robin after `--purge-cache` (no warming and
no per-query bypass); at the default 10 minutes / 1K QPS it schedules at most
600K requests for 1M tenants and does not revisit a tenant.

For the single-tenant burst approximation, run with `--purge-cache` and
without `--warm-cache`. This purges **all** namespaces, not just the burst
tenant; cache use is enabled so it can warm naturally. Start with all 1M
namespaces populated. The `measure` workload offers 5K QPS across all tenants
with Pareto popularity, while `burst` offers 1.5K QPS to a single tenant for the
whole run. The scheduler shuffles the nonempty namespaces once per workload
and truncates the active count: `int(1,000,000 × 0.0000015) = 1`. The burst
tenant is random, fixed for the run, and can also receive background queries.
Both loads start together; this is not an idle-to-burst schedule or a
warm-background control.

For first-minute cache warm-up and latency, sample the per-workload metrics
during that minute; the CSV identifies the burst tenant but has no timestamps.
Compare background throughput and latency with the same 1M-tenant hybrid
ladder run started with `--purge-cache` and setup warming disabled in a local
copy. Use service metrics for 429s; the benchmark logs terminal query errors
but does not count all throttled or retried requests.

Regenerate with `python3 benchmarks/v3/generate.py` and discover with
`go run ./cmd/tpufbench list benchmarks/v3/`. Filenames encode the workload,
total document and namespace counts, shards, pinning, filter, result cap,
consistency, cache, writes, traffic, and any special variant. Unless specified,
queries run for 10 minutes, with k10 where applicable, eventual consistency,
a warm cache, and no live writes. Most single-namespace queries offer 100 QPS
at concurrency 32; exact kNN and analytics start at 10 QPS and concurrency 8.
The cache-bypassed ANN run lasts five minutes. Setup-only runs report ingestion
and time-to-indexed, not steady query or write throughput. All runners are
excluded from nightly execution.

Pinned runners must be seeded, pinned via metadata, and run with the same
namespace prefix and `--if-nonempty=skip-upsert` after replicas are ready.
Write targets of 10 and 32 MB/s are approximated from representative serialized
JSON row sizes and converted to documents/s; use reported bytes and elapsed
time to verify achieved rates, and track errors and backlog separately.

The runner does not automate pinning, enforce the 95% ANN recall target,
control byte rates, measure freshness, reliably count
errors including 429s, or calculate cost per million queries. Collect quality,
billing, and overload measurements separately. Offline validation checks
configuration and template rendering, not API acceptance or measured performance.

# turbopuffer v3 benchmark suite

Measure v3 price:performance across vector, text, filtered search, and analytics
at customer-relevant scales. Each TOML is a fixed runner; none are enrolled in
nightly. Use the emitted latency, throughput, and ingest reports together with
billing/usage and deployment data collected separately.

| Group | Runners | Coverage |
| --- | ---: | --- |
| `scale` | 30 | Nine shapes at three reference points, plus 10B ANN/BM25 and 100B ANN |
| `sweeps` | 36 | Selectivity, result limits, writes with both consistency levels, cache, and pinning at 10M docs |
| `multitenant` | 8 | Uniform vs. Pareto traffic, cold cache, and 100 MB/s writes with both consistency levels for ANN and BM25 |
| `variants` | 9 | BM25 input word counts 1/2/4/8, regex literal lengths, fuzzy edit distances 1/2 |
| `oneoffs` | 16 | Filter correlation, signal boost, type-ahead, log search, ID lookup, group-by, web analytics, backpressure, replica and shard scaling |
| `indexing` | 6 | Setup and wait-for-indexing for ANN, BM25, filter/trigram/sparse, full schema, sharded, and multitenant workloads |
| **Total** | **105** | |

## Grid and naming

- **Scale:** 10M/100M/1B/10B/100B total docs, uniformly split over 1 or 1M
  namespaces, at least 1K docs per namespace. Shards are assigned on creation:
  1 through 100M docs per namespace, then 4/32/256 at 1B/10B/100B per namespace
  (respectively). Provision an org with the appropriate sharding entitlement and
  limits. Pinned is one namespace only: seed it, provision pinning in metadata,
  wait for replicas, then run with the same namespace prefix and
  `--if-nonempty=skip-upsert`.
- **Queries:** dense ANN and exact kNN, sparse kNN, single-field BM25, ANN+BM25
  RRF, regex, fuzzy, timestamp order-by, and aggregates. Ranked result limits
  are 10/1K/10K (also each hybrid leg's limit); ungrouped aggregates don't have a
  result-limit dimension and combine Count, Sum, Avg, Min, Max and p99
  ApproxPercentile in a single request. A uniform uint bucket and `Lt` give nominal 0.1%, 1%,
  10%, 50%, and 90% selectivity, in addition to unfiltered. Exact kNN needs a
  predicate; its unfiltered case uses matching-all `id >= 0`. For regex/fuzzy,
  the bucket is an additional predicate; selectivity is not the text hit rate.
- **Data:** dense grid vectors are 1024d f16 cosine. Setup uses Wikipedia
  embeddings through 100M rows where applicable and MS MARCO for hybrid through
  10M; otherwise vectors are synthetic. At 10B/100B total, they are 96d random
  f16. Text uses MS MARCO, Wikipedia, or synthetic documents. BM25 term variants
  use a fixed vocabulary and `head_words` to avoid short corpus queries.
- **Load:** strong/eventual; sustained uniform or Pareto namespace popularity
  (`alpha = 1.16`, nominal 80/20, only with 1K+ namespaces). Cold bypasses the
  cache and runs for 5m; warm requests cache warming and runs for 10m; hot also
  waits for a 1.0 hit ratio and is excluded at 1M namespaces. Default offered
  QPS/concurrency is 100/32 for one namespace and 5,000/512 for 1M namespaces,
  independent of cache mode. Exact kNN and analytics cap load at
  10/8 for expensive scans unless a one-off specifies a rate.
- **Concurrent writes:** omitted for no writes; 1/10/100 decimal MB/s
  across all namespaces otherwise. 100 MB/s requires 1K+ namespaces to stay
  within the 32 MB/s per-namespace limit. The generator serializes 32
  representative synthetic rows, includes the inter-row comma, rounds the mean
  bytes up, and rounds `target_MBps * 1_000_000 / bytes_per_row` to integer WPS.
  Each TOML records the calculation inputs. This is an offered rate, not a
  measurement of request bytes or a throughput guarantee; compare against
  `upserts.csv` bytes per elapsed second.

The scale baseline is unfiltered, k10 where applicable, eventual, warm, no
writes, and sustained for one namespace or power law otherwise. Every shape
runs at 10M/1ns/unpinned, 1B/1ns/pinned, and 1B/1Mns/unpinned. The pinned
10B and 100B runs test the large-namespace frontier separately.

The focused 10M sweeps cover selectivity and cache for ANN, BM25, and regex;
larger result limits for ANN, exact kNN, and BM25; writes for ANN and BM25; and
a pinned ANN comparison. The 1M-namespace sweeps reuse the ANN and BM25 power-law
baselines. Each comparison changes one dimension, except that write rates run
with both consistency levels. The catalog omits the full cross-product and
uses representative one-offs rather than every planning-table variant.

Names encode shape, total docs, namespace count, shard count, pinning, filter,
k, consistency, cache, writes, traffic, and any shape-specific variant, e.g.
`ann-10m-1ns-1sh-unpinned-unfiltered-k10-eventual-warm-nowrites-sustained`.
`sel0p1` means 0.1%; `kn-a` means no result limit; `na` cache means setup only.

Regenerate and validate from the repository root:

```sh
python3 benchmarks/v3/generate.py
go run ./cmd/tpufbench list benchmarks/v3/
go test ./pkg/bench -run TestV3TemplatesRenderJSON -v
```

The render test parses with the real datasource function maps and renders
external-corpus templates with offline samples. It does not run queries against
an API endpoint, verify matching cardinalities, or download entire datasets.

## Not yet expressible / needs runner work

- Pinning and replica readiness, saturation sweeps (parts of rows 34–35 and
  row 36), burst/ramp/idle timing (parts of 17, and 32), cache-hint lead times
  (30), exact tenant size tier allocation (31), and tenant onboarding (33).
- Write-to-visible or indexed freshness and marker coordination (27);
  mutation mixes with patch/delete (28); backlog gating and recovery (29).
  There is no MB/s controller or reliable structured error/429 accounting.
- The ANN target is **95% recall**, not measured or enforced by this runner.
  Cost-only measurements and cost per million queries require external billing
  data. Setup-only indexing reports end-to-end ingest and time to fully
  indexed; custom batch sizes and shard-scaled writer schedules in rows 37–42
  aren't TOML controls.
- Index rebuild (43), branch/copy (44), client-network placement (45), and BYOC
  provisioning (46) are outside this runner.

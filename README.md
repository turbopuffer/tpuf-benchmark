# tpuf-benchmark

A general purpose tool for benchmarking [turbopuffer](https://turbopuffer.com)
deployments across a wide variety of workloads. Modifications, extensions and
new benchmarks are encouraged; we want you to push turbopuffer to it's limits.
If you find any issues or performance problems, let us know so we can improve
turbopuffer for your specific workload!

### Setup

Requirements:
- Go 1.25 ([install instructions](https://go.dev/doc/install))


First, compile the `tpufbench` command:

```bash
go build -o tpufbench ./cmd/tpufbench
```

Then, you can run an example benchmark:

```bash
TURBOPUFFER_API_KEY=tpuf_myapikey TURBOPUFFER_REGION=gcp-us-central1 ./tpufbench run \
    --warm-cache \
    ./benchmarks/website/vector-1m.toml
```

### Example Usage

To see a list of all available configuration options, run:

```bash
./tpufbench run --help
```

### Running workloads sequentially

By default, all `[workload.*]` tables of a benchmark definition run in parallel
for `duration`. Set `sequential = true` at the top level of the definition to
run them one after another instead, in the order in which they appear in the
file, each for `duration`:

```toml
name = "my_benchmark"
duration = "5m"
sequential = true

[workload.query.knn]
# ...

[workload.query.fts]
# ...
```

Each workload has its own concurrency limit. The CLI uses the shared
[runner](pkg/runner) to schedule queries at `qps` and upsert batches at
`wps / upsert_batch_size` per second. The log counts requests skipped
because all workers were busy or dispatch was late.

Client latency starts at the scheduled arrival and includes request
preparation. Throughput uses each workload’s elapsed time, including
time spent finishing its last requests. A request error after SDK retries
stops the run.

### Public passage vectors

The [100M vector benchmark](benchmarks/vector-100m-512-i8.toml) searches by
example using held-out passages. Set the same datasource on setup and query
workloads. Use document IDs from 1 through `setup.document_count`.

| Datasource | Template functions | Maximum documents | Cache space |
| --- | --- | ---: | ---: |
| `MSMarcoVectors` | `msmarco_document`, `msmarco_query` | 113,504,366 | 208 GB for 100M |
| `WikiQwen3` | `wiki_document`, `wiki_query` | 17,456,815 | 2.43 GB for 1M |

On first use, the reader downloads the required files to `DATASET_CACHE_DIR`
and verifies their SHA-256 checksums. Both sources reserve 8,192 passages
for load queries and another 8,192 for recall probes. Use 1024D f16 for the
original vectors. The example takes the first 512 dimensions and scales
each vector to a peak absolute value of 127 before rounding to int8.

- [Cohere MS MARCO v2.1](https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3/tree/e78737fe92ac1b783211b705c12207ca75fcc9b7/passages_npy) ([Apache 2.0](https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3#license))
- [Sherlock-Comms Qwen3-Embedding-4B vectors](https://huggingface.co/datasets/Sherlock-Comms/wikipedia-en-2026-07-01-qwen3-embed-4b/tree/92699a4a1fb267a0d8c8a6b45259fbb8b1d498b2) from English Wikipedia © its authors. Vectors and adaptations use [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).

Go callers can use [vectorpack](pkg/vectorpack) to read the same data and
[runner](pkg/runner) to upload batches, measure recall, and run fixed-rate
search and update workloads with their own client.

### Reproducing website benchmarks

All benchmarks were run on a c2-standard-30 instance running in GCP
us-central1. The files definining the benchmarks and their parameters are in
`benchmarks/website`.

```bash
TURBOPUFFER_API_KEY=tpuf_myapikey TURBOPUFFER_REGION=gcp-us-central1 ./tpufbench run \
    --warm-cache \
    ./benchmarks/website/vector-1m.toml
```

You can customize these template files with additional parameters to benchmark
different variants of the workload.

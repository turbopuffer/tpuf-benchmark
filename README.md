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

Each workload's throughput is then computed over the time it ran.

The runner schedules requests at a fixed rate. Each workload has its own
concurrency limit. Busy workers skip arrivals and the log reports planned,
sent, and skipped requests. Client latency starts at the scheduled arrival
and includes request preparation. Writes are spaced at `wps / upsert_batch_size`
batches per second. Only whole batches fit in the measurement window.

### Public passage vectors

Set `datasource = "WikiQwen3"` on setup and query workloads. Use cosine distance and the same dimensions and precision throughout. For example, the following template fragments use 512D i8.

```toml
document_template = '''{{ $id := id }}{"id":{{ $id }},"vector":{{ wiki_document $id 512 "i8" }}}'''
template = '''{"rank_by":["vector","ANN",{{ wiki_query 512 "i8" }}],"top_k":10}'''
```

Use IDs from 1 through `setup.document_count` (at most 17,456,815). The reader checks SHA-256 hashes in `DATASET_CACHE_DIR` and downloads missing vector files from Hugging Face on first use. Allow 2.43 GB for 1M documents. An independent bank of 8,192 passage vectors supplies the load queries. This measures similarity search by example. It does not model typed search queries.

[Wikipedia passage embeddings by Sherlock-Comms](https://huggingface.co/datasets/Sherlock-Comms/wikipedia-en-2026-07-01-qwen3-embed-4b/tree/92699a4a1fb267a0d8c8a6b45259fbb8b1d498b2) use Qwen3-Embedding-4B and English Wikipedia text © its authors. The vectors and their adaptations use [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). The reader takes the first 512 or all 1,024 components. For i8 it scales each vector by 127 divided by its largest absolute value and rounds to the nearest integer.

### 100M passage vector benchmark

[vector-100m-512-i8.toml](benchmarks/vector-100m-512-i8.toml) uses `MSMarcoVectors` for both setup and queries. It downloads only the [Cohere MS MARCO v2.1 embedding files](https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3/tree/e78737fe92ac1b783211b705c12207ca75fcc9b7/passages_npy) ([Apache 2.0](https://huggingface.co/datasets/CohereLabs/msmarco-v2.1-embed-english-v3#license)). Allow 208 GB of cache space for 100M documents. A cold cache downloads and verifies all required shards before the first benchmark document is written.

The `msmarco-cohere-v1` split reserves 8,192 passages for load and another 8,192 for recall, leaving 113,504,366 document IDs. Search is by example. The benchmark reports throughput and latency. The reader can also supply disjoint probes for recall evaluation. The 512D configuration takes a prefix of each 1024D vector and quantizes it as above. Use 1024D f16 for the original representation. Existing `CohereMSMarco` workloads with text and TREC queries are unchanged.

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

#!/usr/bin/env python3
"""Generate the v3 benchmark catalog (Python 3.10+, standard library only)."""

from dataclasses import dataclass
import json
from math import ceil
from pathlib import Path
import random
import struct


M = 1_000_000
B = 1_000 * M
CUTOFF = {"unfiltered": None, "sel0p1": 1, "sel1": 10, "sel10": 100}
AGGS = {"count": ["Count"], "sum": ["Sum", "value"], "avg": ["Avg", "value"],
        "minimum": ["Min", "value"], "maximum": ["Max", "value"],
        "percentile": ["ApproxPercentile", "value", 0.99]}
WORDS = (
    "search result vector analytics ranking puffer engine object cloud storage text index query data network cache "
    "document catalog filter database system performance service customer content request event server memory model "
    "stream cluster"
).split()
ROOT = Path(__file__).resolve().parent


class Raw(str):
    """A Go template action or template fragment in a JSON payload."""


def encode(value):
    if isinstance(value, Raw):
        return str(value)
    if isinstance(value, dict):
        fields = ",".join(json.dumps(k) + ":" + encode(v) for k, v in value.items())
        # cleanTemplate mistakes adjacent JSON closing braces for Go delimiters.
        return "{" + fields + ("\t" if fields.endswith("}") else "") + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(encode, value)) + "]"
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def go(expr):
    return Raw("{{ " + expr + " }}")


def quoted(text):
    return go("json " + json.dumps(text, ensure_ascii=False))


def number(limit, low=0):
    return go(f"number_between {low} {limit}")


def words(count):
    return go("json (head_words " + str(count) + " " + json.dumps(" ".join(WORDS)) + ")")


def size_label(n):
    for unit, suffix in ((B, "b"), (M, "m"), (1000, "k")):
        if n >= unit and n % unit == 0:
            return f"{n//unit}{suffix}"
    return str(n)


@dataclass(frozen=True)
class Spec:
    shape: str
    docs: int = 10*M
    ns: int = 1
    pinned: bool = False
    selectivity: str = "unfiltered"
    k: int = 10
    consistency: str = "eventual"
    cache: str = "warm"
    writes: int = 0
    traffic: str = "sustained"
    variant: str = ""
    dims: int = 0
    shards: int = 0
    terms: int = 2
    qps: int = 0
    concurrency: int = 0
    disable_backpressure: bool = False

    @property
    def dimensions(self):
        return self.dims or (96 if self.docs >= 10*B else 1024)

    @property
    def shard_count(self):
        n = self.docs // self.ns
        return self.shards or (1 if n <= 100*M else 4 if n <= B else 32 if n <= 10*B else 256)

    @property
    def name(self):
        return "-".join(filter(None, (
            self.shape, size_label(self.docs), size_label(self.ns) + "ns",
            f"{self.shard_count}sh", "pinned" if self.pinned else "unpinned", self.selectivity,
            f"k{self.k}" if self.k else "kn-a", self.consistency, self.cache,
            f"{self.writes}mbps" if self.writes else "nowrites", self.traffic, self.variant,
        )))


def and_filters(*clauses):
    clauses = [c for c in clauses if c]
    return ["And", clauses] if len(clauses) > 1 else clauses[0] if clauses else None


class Workload:
    def __init__(self, spec):
        self.s = spec
        self.source = "random"
        self.query_source = "random"
        self.row = {"id": go("id")}
        self.schema = {"id": "uint"}
        self.add("bucket", number(1000), "uint")
        self.add("value", number(100_000), "uint")
        self.add("ts", number(2_592_000), "uint")
        cutoff = CUTOFF.get(spec.selectivity)
        self.filters = ["bucket", "Lt", cutoff] if cutoff else None
        self.body = {}
        self.prefix = ""
        self.note = ""
        self.why = ""

    def add(self, name, value, schema):
        self.row[name], self.schema[name] = value, schema

    def vector(self):
        d = self.s.dimensions
        vector = go(f"vector {d}")
        self.add("vector", vector, {"type": f"[{d}]f16", "ann": True})
        return vector

    def text(self, short=False, field="text"):
        vocab = 'one_of ' + " ".join(json.dumps(word) for word in WORDS)
        count = 8 if short else 297
        text = Raw('{{ $text := "" }}{{ range N ' + str(count) + ' }}'
                   '{{ $text = printf "%s%s " $text (' + vocab + ') }}{{ end }}{{ json $text }}')
        self.add(field, text, {"type": "string", "full_text_search": True})

    def pattern_text(self, field="message", glob=False, filterable=False):
        variants = '"error service timeout" "clean request success"'
        if self.s.shape == "fuzzy":
            variants += ' "error service timout"'
        self.add(field, go('json (printf "%s %s %s" (string 80) '
                           f'(one_of {variants}) (string 94))'),
                 {"type": "string", "regex": True, "fuzzy": True, "glob": glob, "filterable": filterable})

    def ranked(self, rank):
        self.body = {"rank_by": rank, "limit": self.s.k}

    def configure(self, shape=None):
        s = self.s
        shape = shape or s.shape
        if shape in ("ann", "knn", "hybrid"):
            vector = self.vector()
            if not s.dims and s.docs <= 100*M:
                self.source = "CohereMSMarco" if shape == "hybrid" and s.docs <= 10*M else "CohereWikipediaEmbeddings"
            if shape == "knn":
                self.filters = self.filters or ["id", "Gte", 0]
            rank = ["vector", "kNN" if shape == "knn" else "ANN", vector]
            if shape == "hybrid":
                self.text()
                if self.source == "CohereMSMarco":
                    self.row["text"] = go("json (text)")
                    self.query_source = self.source
                    self.prefix = "{{ $q := query }}"
                    rank[2] = go(f"$q.Vector {s.dimensions}")
                    text = go(f"json (head_words {s.terms} $q.Text)")
                elif self.source == "CohereWikipediaEmbeddings":
                    self.row["text"] = go("json (text)")
                    text = words(s.terms)
                else:
                    text = words(s.terms)
                self.body = {"queries": [{"rank_by": rank, "limit": s.k},
                                         {"rank_by": ["text", "BM25", text], "limit": s.k}],
                             "rerank_by": ["RRF"], "limit": s.k}
            else:
                self.ranked(rank)
        elif shape == "bm25":
            self.text()
            if s.docs <= 10*M and s.ns == 1:
                self.source = self.query_source = "CohereMSMarco"
                self.row["text"] = go("json (text)")
                query = words(s.terms) if s.variant.startswith("terms") else go(f"json (head_words {s.terms} (full_text_query))")
            else:
                query = words(s.terms)
            self.ranked(["text", "BM25", query])
        elif shape in ("regex", "fuzzy"):
            self.pattern_text()
            if shape == "regex":
                pattern = "^[a-z]+\\s+[a-z]+" if s.variant == "noliteral" else "error service timeout"
                clause = ["message", "Regex", quoted(pattern)]
            else:
                edit = 2 if s.variant.startswith("edit2") else 1
                needle = "error service timeou"
                clause = ["message", "Fuzzy", quoted(needle),
                          {"max_edit_distance": [{"min_query_chars": 3*(edit+1), "distance": edit}]}]
            self.filters = and_filters(self.filters, clause)
            self.ranked(["id", "asc"])
        elif shape == "orderby":
            self.ranked(["ts", "desc"])
        elif shape == "aggregate":
            self.body = {"aggregate_by": AGGS}
        else:
            raise ValueError(shape)
        return self

    def write_body(self, *, setup=False, disable_backpressure=False):
        body = {"upsert_rows": [go(".UpsertBatchPlaceholder")], "schema": self.schema,
                "disable_backpressure": setup or disable_backpressure}
        if "vector" in self.schema:
            body["distance_metric"] = "cosine_distance"
        if setup:
            body["sharding"] = {"num_shards": self.s.shard_count}
        return body

    def query_body(self):
        body = {**self.body, "consistency": {"level": self.s.consistency}}
        if self.s.cache == "cold":
            body["disable_cache"] = True
        if self.filters:
            for query in body.get("queries", [body]):
                query["filters"] = and_filters(query.get("filters"), self.filters)
        return body


def estimated_row_bytes(workload, row):
    """Measure compact JSON over reproducible representative live-write rows."""
    rng = random.Random(42)
    samples = []
    for _ in range(32):
        sample = {}
        for key, value in row.items():
            if key == "vector":
                sample[key] = [float(format(struct.unpack("f", struct.pack("f", rng.random()))[0], ".8g"))
                               for _ in range(workload.s.dimensions)]
            elif isinstance(value, Raw):
                if "number_between" in value:
                    numbers = value.split("number_between ", 1)[1].split()
                    try:
                        low, high = map(int, numbers[:2])
                        sample[key] = rng.randrange(low, high)
                    except ValueError:
                        sample[key] = 0
                elif value == go("id"):
                    sample[key] = rng.getrandbits(64)
                elif "printf" in value and "%s" in value:
                    count = int(value.split("range N ")[1].split()[0]) if "range N " in value else 1
                    sample[key] = " ".join(rng.choices(WORDS, k=count)) + " "
                    if key == "message":
                        sample[key] = "x"*80 + " error service timeout " + "x"*94
                else:
                    sample[key] = "search"
            else:
                sample[key] = value
        samples.append(len(encode(sample).encode()) + 1)  # include inter-row comma
    return ceil(sum(samples) / len(samples))


def toml_template(name, text):
    # Literal strings leave JSON escapes untouched.
    assert "'''" not in text
    return f"{name} = '''\n{text}\n'''"


def write_file(group, workload, *, burst_qps=0):
    s = workload.s
    indexing = s.cache == "na"
    assert s.docs % s.ns == 0 and s.docs // s.ns >= 1000
    assert not s.pinned or s.ns == 1
    assert not s.writes or s.ns == 1
    assert s.traffic != "powerlaw" or s.ns >= 1000
    desc = f"v3 {s.shape}; {s.docs:,} total docs across {s.ns:,} namespaces; {s.shard_count} shard(s) per namespace."
    if "vector" in workload.schema:
        desc += f" {s.dimensions}d f16 cosine vectors; setup datasource {workload.source}."
    if s.pinned:
        desc += (" Before measuring, seed the namespace and configure pinning via metadata "
                 "(pinning config), then wait for the requested replicas to be ready and "
                 "run with --if-nonempty=skip-upsert and the same --namespace-prefix.")
    if workload.note:
        desc += " " + workload.note
    write_row = None
    if s.writes:
        write_row = {**workload.row, "id": number(2**64-1, 2**63)}
        if write_row.get("text") == go("json (text)"):
            # Live writes are synthetic and never open an additional dataset stream.
            previous = workload.row["text"]
            workload.text()
            write_row["text"] = workload.row["text"]
            workload.row["text"] = previous
        row_bytes = estimated_row_bytes(workload, write_row)
        wps = round(s.writes * M / row_bytes)
        desc += f" Offered write target {s.writes} MB/s total: {wps} docs/s at {row_bytes} measured representative JSON bytes/row."
    desc += "\nWhy: " + workload.why
    lines = [f"name = {json.dumps(s.name)}", f"namespaces = {s.ns}",
             f'duration = "{"5m" if s.cache == "cold" else "10m"}"', "nightly = false",
             f"description = {json.dumps(desc)}", "", "[setup]",
             f'datasource = "{workload.source}"', f"document_count = {s.docs:_}", "wait_for_indexing = true"]
    if not indexing and s.cache == "warm":
        lines += ["warm_cache = true"]
    lines += [toml_template("document_template", encode(workload.row)),
              toml_template("upsert_template", encode(workload.write_body(setup=True)))]
    if not indexing:
        qps = s.qps or (100 if s.ns == 1 else 500 if s.ns == 1000 else 5000)
        concurrency = s.concurrency or (32 if s.ns == 1 else 128 if s.ns == 1000 else 512)
        if group in ("knn", "analytics"):
            qps, concurrency = min(qps, 10), min(concurrency, 8)
        distribution = {"powerlaw": "pareto", "roundrobin": "round-robin", "sustained": "uniform"}[s.traffic]
        template = toml_template("template", workload.prefix + encode(workload.query_body()))
        def query(name, qps, concurrency, distribution, *options):
            lines.extend(["", f"[workload.query.{name}]", f'datasource = "{workload.query_source}"',
                          f"qps = {qps}", f"concurrency = {concurrency}",
                          f'query_distribution = "{distribution}"', *options, template])
        pareto = ["query_pareto_alpha = 1.16"] if distribution == "pareto" else []
        query("measure", qps, concurrency, distribution, *pareto)
        if burst_qps:
            assert s.ns == M and s.cache == "firsttouch" and s.traffic == "powerlaw"
            query("burst", burst_qps, 128, "uniform", "active_namespace_pct = 0.0000015")
    if write_row is not None:
        lines += ["", "[workload.upsert.live]", 'datasource = "random"', f"wps = {wps}",
                  f"upsert_batch_size = {min(1000, max(1, wps//4))}", "concurrency = 16",
                  toml_template("document_template", encode(write_row)),
                  toml_template("upsert_template", encode(workload.write_body(disable_backpressure=s.disable_backpressure)))]
    path = ROOT / group / (s.name + ".toml")
    if path in generated:
        raise ValueError(f"duplicate runner: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("# Generated by benchmarks/v3/generate.py; do not edit.\n" + "\n".join(lines) + "\n", encoding="utf-8")
    generated.add(path)


def runner(shape, why, *, base=None, note="", **options):
    w = Workload(Spec(shape, **options))
    if base:
        w.configure(base)
    w.why = why
    w.note = note
    return w


def configured(group, shape, why, **options):
    write_file(group, runner(shape, why, base=shape, **options))


def large_search(shape):
    search = "dense ANN" if shape == "ann" else "single-field BM25"
    configured(shape, shape, f"Establishes the default one-namespace {search} reference.")
    configured(shape, shape, f"Shows how {search} behaves at ten times the default corpus size without pinning.",
               docs=100*M)
    configured(shape, shape, f"Probes maximum achieved {search} throughput on a pinned 100M-document namespace.",
               docs=100*M, pinned=True, qps=100_000, concurrency=1024, variant="maxqps",
               note="High fixed offered load for saturation testing; report achieved QPS and latency, not the configured ceiling.")
    for docs, why in (
        (B, "Introduces pinned shard fan-out at billion-document scale."),
        (10*B, "Tests the next order of magnitude in a single namespace, where shard fan-out can dominate tail latency."),
        (100*B, "Probes the extreme single-namespace size where the slowest shard can dominate a query."),
    ):
        configured(shape, shape, why, docs=docs, pinned=True, dims=96 if shape == "ann" else 0)


def ann():
    large_search("ann")
    for k, why in (
        (1000, "Measures the added candidate and response work for retrieval feeding a downstream reranker."),
        (10000, "Stresses the largest requested ANN result set, beyond ordinary interactive search."),
    ):
        configured("ann", "ann", why, k=k)
    for sel, why in (
        ("sel0p1", "Stresses retrieval when almost all nearest-neighbor candidates are ineligible."),
        ("sel10", "Shows the cost of a common moderate filter against the unfiltered ANN reference."),
    ):
        configured("ann", "ann", why, selectivity=sel)
    w = runner("ann", "Tests when the nearest cluster contains no eligible items, a harder case than a random filter.",
               selectivity="sel1", variant="anticorrelated")
    w.vector()
    w.row["bucket"] = Raw("{{ $bucket := number_between 0 1000 }}{{ $bucket }}")
    w.row["vector"] = Raw('[{{ if lt $bucket 500 }}100{{ else }}-100{{ end }}'
                          '{{ range N 1023 }},{{ number_between 0 2 }}{{ end }}]')
    w.add("label", Raw("{{ if lt $bucket 10 }}1{{ else }}0{{ end }}"), "uint")
    w.ranked(["vector", "ANN", [-100] + [0]*1023])
    w.filters = ["label", "Eq", 1]
    write_file("ann", w)
    configured("ann", "ann", "Measures strong ANN reads while the same namespace ingests a sustained write load.",
               writes=10, consistency="strong")
    configured("ann", "ann", "Exposes storage-read cost by comparing cache-bypassed ANN with the warm reference.",
               cache="cold")


def bm25():
    large_search("bm25")
    for terms, why in (
        (8, "Measures a longer keyword query on the same corpus as the default BM25 reference."),
        (16, "Tests how additional postings lists affect ranking beyond the eight-term query."),
        (32, "Stresses long natural-language-sized queries with 32 distinct input terms."),
    ):
        configured("bm25", "bm25", why, terms=terms, variant=f"terms{terms}")
    configured("bm25", "bm25", "Tests the extra ranking and result work required to feed a downstream reranker.", k=1000)
    w = runner("bm25", "Represents application ranking that mixes field relevance with business signals.",
               variant="multifield-boost")
    w.text(short=True, field="title")
    w.text()
    w.add("stock", go("one_of true false"), "bool")
    w.ranked(["Sum", [
        ["Product", 2, ["title", "BM25", words(2)]],
        ["text", "BM25", words(2)],
        ["Saturate", ["Attribute", "value"], {"midpoint": 100}],
        ["Decay", ["Dist", ["Attribute", "ts"], 2_592_000], {"midpoint": 86_400}],
        ["Product", 2, ["stock", "Eq", True]],
    ]])
    write_file("bm25", w)
    w = runner("bm25", "Represents autocomplete, where the final token is a prefix rather than a whole word.",
               variant="prefix3")
    w.text(short=True)
    w.ranked(["text", "BM25", "sea", {"last_as_prefix": True}])
    write_file("bm25", w)
    configured("bm25", "bm25", "Shows how a selective eligibility filter changes lexical ranking work.", selectivity="sel1")
    configured("bm25", "bm25", "Measures strong lexical reads while upserts change the same namespace's indexed text.",
               writes=10, consistency="strong")


def hybrid_and_tenants():
    configured("hybrid", "hybrid", "Measures candidate retrieval and fusion using paired passage and query embeddings.")
    configured("hybrid", "hybrid", "Checks that two-leg retrieval and fusion remain practical at a larger single-namespace size.",
               docs=100*M)
    configured("hybrid", "hybrid", "Shows the cost of enforcing the same eligibility constraint before fusion in both legs.",
               selectivity="sel10")

    for shape, why in (
        ("ann", "dense retrieval"),
        ("bm25", "lexical retrieval"),
        ("hybrid", "two-leg retrieval and fusion"),
    ):
        for ns in (1000, 100_000, M):
            note = "Nominal 80/20 tenant popularity; measure the observed traffic split."
            configured("multitenant", shape,
                       f"Measures {why} price:performance over {size_label(ns).upper()} tenants with skewed demand and constant per-tenant size.",
                       docs=ns*10_000, ns=ns, dims=96 if shape != "bm25" else 0, traffic="powerlaw",
                       qps=5000, concurrency=512, note=note)
    configured("multitenant", "hybrid",
               "Stress-tests the million-tenant popularity profile at twice the offered load of the namespace ladder.",
               docs=10*B, ns=M, dims=96, traffic="powerlaw", qps=10_000, concurrency=1024, variant="8020-highload",
               note="Nominal 80/20 tenant popularity; measure the observed traffic split.")
    configured("multitenant", "hybrid",
               "Samples first-query latency across the long tail without revisiting a tenant during the default run.",
               docs=10*B, ns=M, dims=96, cache="firsttouch", traffic="roundrobin", qps=1000, concurrency=512,
               note="Run with --purge-cache after indexing, without --warm-cache, and keep the default duration to avoid revisits.")
    w = runner("hybrid", "Shows how a cold tenant warms under sudden concentrated demand and how it affects neighboring tenants.",
               base="hybrid", docs=10*B, ns=M, dims=96, cache="firsttouch", traffic="powerlaw",
               qps=5000, concurrency=512, variant="single-tenant-burst",
               note="Run with --purge-cache and without --warm-cache. Burst load targets one randomly selected tenant from the start.")
    write_file("multitenant", w, burst_qps=1500)


def text_patterns_and_lookups():
    configured("regex", "regex", "Establishes the fast path with a long fixed literal available for indexed pruning.",
               variant="longliteral")
    configured("regex", "regex", "Exposes pattern-evaluation cost when there is no fixed literal for index pruning.",
               variant="noliteral")
    configured("regex", "regex", "Tests long-literal search on a ten-times-larger text corpus.", docs=100*M,
               variant="longliteral")
    w = runner("log-search", "Models live log investigation with combined predicates and concurrent ingest.",
               base="regex", docs=100*M, writes=10, consistency="strong", variant="window24h-service1pct")
    w.add("service", number(100), "uint")
    w.filters = and_filters(w.filters, ["service", "Eq", 7], ["ts", "Gte", 2_592_000 - 86_400])
    w.ranked(["ts", "desc"])
    write_file("regex", w)

    configured("fuzzy", "fuzzy", "Provides a single-typo reference using the same text and query as the two-edit case.",
               variant="edit1")
    configured("fuzzy", "fuzzy", "Shows how a larger edit budget affects candidate generation and verification.",
               variant="edit2")

    configured("lookups", "orderby", "Models a filtered recent-items feed without relevance scoring.",
               docs=100*M, selectivity="sel10")
    w = runner("id-lookup", "Provides a direct-record retrieval reference separate from ranked search.",
               docs=100*M)
    w.filters = ["id", "In", Raw("[{{ id }}{{ range N 9 }},{{ id }}{{ end }}]")]
    w.ranked(["id", "asc"])
    w.body["include_attributes"] = True
    write_file("lookups", w)


def analytics():
    for docs, why in (
        (10*M, "Establishes the ungrouped analytics scan baseline for the default namespace size."),
        (100*M, "Shows how ungrouped scan cost grows without changing the aggregate expressions."),
    ):
        configured("analytics", "aggregate", why, docs=docs, k=0)
    for keys, sel, why in (
        (10, "unfiltered", "Measures grouping overhead when the group state is small."),
        (M, "unfiltered", "Stresses high-cardinality group state while capping response size at 10K groups."),
        (M, "sel10", "Shows whether filtering before high-cardinality grouping reduces work enough to offset predicate cost."),
    ):
        w = runner("group-by", why, docs=100*M, selectivity=sel, k=10000, variant=f"keys{size_label(keys)}")
        w.add("key", number(keys), "uint")
        w.body = {"aggregate_by": {f: AGGS[f] for f in ("count", "sum", "avg")}, "group_by": ["key"], "limit": w.s.k}
        write_file("analytics", w)

    for variant, k, why in (
        ("minute-series", 10000, "Models a one-day time series that groups matching events into minute buckets."),
        ("url-regex-count", 0, "Measures combining URL pattern matching with a count rather than retrieving rows."),
        ("browser-p99", 10000, "Measures tail-percentile calculation per group rather than simple scalar accumulators."),
    ):
        w = runner("web-analytics", why, docs=100*M, k=k, variant=variant)
        w.add("browser", number(12), "uint")
        w.add("duration_ms", number(5000), "uint")
        w.add("minute_bucket", number(43200), "uint")
        w.add("url", go('json (printf "https://%s/page/%d" (one_of "google.com" "example.com") (number_between 0 10000))'),
              {"type": "string", "regex": True})
        if variant == "minute-series":
            w.filters = ["minute_bucket", "Gte", 43200 - 1440]
            w.body = {"aggregate_by": {"count": AGGS["count"]}, "group_by": ["minute_bucket"], "limit": k}
        elif variant == "url-regex-count":
            w.filters = ["url", "Regex", quoted(r"google\.com")]
            w.body = {"aggregate_by": {"count": AGGS["count"]}}
        else:
            w.body = {"aggregate_by": {"p99": ["ApproxPercentile", "duration_ms", 0.99]},
                      "group_by": ["browser"], "limit": k}
        write_file("analytics", w)


def write_and_index():
    for disabled in (False, True):
        why = ("Shows how admitting writes without backpressure affects reads at the same offered load."
               if disabled else "Provides the production backpressure reference at the same per-namespace write target.")
        w = runner("backpressure-ann", why, base="ann", writes=32,
                   consistency="strong", variant="bp-off" if disabled else "bp-on", disable_backpressure=disabled,
                   note="Fixed offered rate; does not stop at a backlog threshold or measure recovery.")
        write_file("writes-indexing", w)

    for shape, docs, ns, why in (
        ("ann", 100*M, 1, "Separates dense ANN build time from serving and secondary-index work."),
        ("bm25", 100*M, 1, "Separates text index build time from serving and vector index work."),
        ("full-schema", 100*M, 1, "Measures the combined cost of building the indexes a mixed-search application needs."),
        ("onboarding", 100*M, 100_000, "Measures provisioning and indexing many small namespaces rather than one large index."),
    ):
        w = runner("index-" + shape, why, docs=docs, ns=ns, cache="na", k=0)
        if shape in ("ann", "bm25"):
            for attribute in ("bucket", "value", "ts"):
                del w.row[attribute]
                del w.schema[attribute]
        if shape != "bm25":
            w.vector()
        if shape != "ann":
            w.text()
        if shape in ("full-schema", "onboarding"):
            w.pattern_text()
            for i in range(10):
                w.add(f"filter{i}", number(1000), "uint")
        write_file("writes-indexing", w)


generated = set()


if __name__ == "__main__":
    ann()
    configured("knn", "knn", "Provides an exact dense search latency reference without an eligibility restriction.")
    configured("knn", "knn", "Measures how a selective filter reduces work for exact nearest-neighbor search.", selectivity="sel1")
    bm25()
    hybrid_and_tenants()
    text_patterns_and_lookups()
    analytics()
    write_and_index()
    for path in ROOT.glob("*/*.toml"):
        if path not in generated and path.read_text(encoding="utf-8").startswith("# Generated by benchmarks/v3/generate.py;"):
            path.unlink()
    for group in sorted({path.parent for path in generated}):
        print(f"{group.name}: {sum(path.parent == group for path in generated)}")
    print(f"total: {len(generated)}")

#!/usr/bin/env python3
"""Generate the v3 benchmark catalog (Python 3.10+, standard library only)."""

from dataclasses import dataclass, replace
from itertools import product
import json
from math import ceil
from pathlib import Path
import random
import struct


M = 1_000_000
B = 1_000 * M
SHAPES = ("ann", "knn", "sparse", "bm25", "hybrid", "regex", "fuzzy", "orderby", "aggregate")
CUTOFF = {"unfiltered": None, "sel0p1": 1, "sel1": 10, "sel10": 100, "sel50": 500, "sel90": 900}
AGGS = {"count": ["Count"], "sum": ["Sum", "value"], "avg": ["Avg", "value"],
        "minimum": ["Min", "value"], "maximum": ["Max", "value"],
        "percentile": ["ApproxPercentile", "value", 0.99]}
WORDS = "search result vector analytics ranking puffer engine object cloud storage text index query data network cache".split()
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
    docs: int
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


def sparse(n):
    # Disjoint groups avoid duplicate keys; every query dimension has possible hits.
    return Raw("{" + ",".join('"d{{ number_between %d %d }}":0.25' % (i*64, (i+1)*64)
                              for i in range(n)) + "}")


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

    def add(self, name, value, schema):
        self.row[name], self.schema[name] = value, schema

    def vector(self):
        d = self.s.dimensions
        vector = go(f"vector {d}")
        self.add("vector", vector, {"type": f"[{d}]f16", "ann": True})
        return vector

    def text(self, short=False):
        vocab = 'one_of ' + " ".join(json.dumps(word) for word in WORDS)
        count = 8 if short else 297
        text = Raw('{{ $text := "" }}{{ range N ' + str(count) + ' }}'
                   '{{ $text = printf "%s%s " $text (' + vocab + ') }}{{ end }}{{ json $text }}')
        self.add("text", text, {"type": "string", "full_text_search": True})

    def pattern_text(self, field="message", glob=False, filterable=False):
        self.add(field, go('json (printf "%s %s %s" (string 80) '
                           '(one_of "error service timeout" "clean request success") (string 94))'),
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
        elif shape == "sparse":
            self.add("sparse", sparse(100), {"type": "{}f16", "sparse_knn": {"distance_metric": "dot_product"}})
            self.ranked(["sparse", "SparseKNN", sparse(30)])
        elif shape == "bm25":
            self.text()
            if s.docs <= 10*M:
                self.source = self.query_source = "CohereMSMarco"
                self.row["text"] = go("json (text)")
                query = words(s.terms) if s.variant.startswith("terms") else go(f"json (head_words {s.terms} (full_text_query))")
            else:
                query = words(s.terms)
            self.ranked(["text", "BM25", query])
        elif shape in ("regex", "fuzzy"):
            self.pattern_text()
            if shape == "regex":
                pattern = {"shortliteral": "err", "noliteral": "^[a-z]+\\s+[a-z]+",
                           }.get(s.variant, "error service timeout")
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

    def write_body(self, backpressure=True):
        body = {"upsert_rows": [go(".UpsertBatchPlaceholder")], "schema": self.schema,
                "disable_backpressure": not backpressure}
        if "vector" in self.schema:
            body["distance_metric"] = "cosine_distance"
        # Explicitly configure setup; avoid introducing sharding on live writes.
        if not backpressure or self.s.shard_count > 1:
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
            elif key == "sparse":
                sample[key] = {f"d{i*64+32}": 0.25 for i in range(100)}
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


def write_file(group, workload):
    s = workload.s
    indexing = s.cache == "na"
    assert s.docs % s.ns == 0 and s.docs // s.ns >= 1000
    assert not s.pinned or s.ns == 1
    assert s.cache != "hot" or s.ns < M
    assert s.writes != 100 or s.ns >= 1000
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
    lines = [f"name = {json.dumps(s.name)}", f"namespaces = {s.ns}",
             f'duration = "{"5m" if s.cache == "cold" else "10m"}"', "nightly = false",
             f"description = {json.dumps(desc)}", "", "[setup]",
             f'datasource = "{workload.source}"', f"document_count = {s.docs:_}", "wait_for_indexing = true"]
    if not indexing and s.cache in ("warm", "hot"):
        lines += ["warm_cache = true"]
    if s.cache == "hot":
        lines += ["wait_for_cache_hit_ratio = 1.0"]
    lines += [toml_template("document_template", encode(workload.row)),
              toml_template("upsert_template", encode(workload.write_body(backpressure=False)))]
    if not indexing:
        qps = s.qps or (100 if s.ns == 1 else 500 if s.ns == 1000 else 5000)
        concurrency = s.concurrency or (32 if s.ns == 1 else 128 if s.ns == 1000 else 512)
        if s.shape.split("-")[0] in ("knn", "aggregate", "group", "web") and not s.qps:
            qps, concurrency = min(qps, 10), min(concurrency, 8)
        lines += ["", "[workload.query.measure]", f'datasource = "{workload.query_source}"',
                  f"qps = {qps}", f"concurrency = {concurrency}",
                  f'query_distribution = "{"pareto" if s.traffic == "powerlaw" else "uniform"}"']
        if s.traffic == "powerlaw":
            lines += ["query_pareto_alpha = 1.16"]
        lines += [toml_template("template", workload.prefix + encode(workload.query_body()))]
    if write_row is not None:
        lines += ["", "[workload.upsert.live]", 'datasource = "random"', f"wps = {wps}",
                  f"upsert_batch_size = {min(1000, max(1, wps//4))}", "concurrency = 16",
                  toml_template("document_template", encode(write_row)),
                  toml_template("upsert_template", encode(workload.write_body(backpressure=not s.disable_backpressure)))]
    path = ROOT / group / (s.name + ".toml")
    if path in generated:
        raise ValueError(f"duplicate runner: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("# Generated by benchmarks/v3/generate.py; do not edit.\n" + "\n".join(lines) + "\n", encoding="utf-8")
    generated.add(path)


def core():
    for shape in SHAPES:
        for docs, ns, pinned in ((10*M, 1, False), (B, 1, True), (B, M, False)):
            spec = Spec(shape, docs, ns, pinned, k=0 if shape == "aggregate" else 10,
                        traffic="powerlaw" if ns == M else "sustained")
            write_file("scale", Workload(spec).configure())
    for shape, docs in (("ann", 10*B), ("bm25", 10*B), ("ann", 100*B)):
        write_file("scale", Workload(Spec(shape, docs, pinned=True)).configure())

    for shape in ("ann", "bm25", "regex"):
        ref = Spec(shape, 10*M)
        for selectivity in CUTOFF:
            if selectivity != "unfiltered":
                write_file("sweeps", Workload(replace(ref, selectivity=selectivity)).configure())
        for cache in ("cold", "hot"):
            write_file("sweeps", Workload(replace(ref, cache=cache)).configure())
    for shape, k in product(("ann", "knn", "bm25"), (1000, 10000)):
        write_file("sweeps", Workload(Spec(shape, 10*M, k=k)).configure())
    for shape, writes, consistency in product(("ann", "bm25"), (1, 10), ("strong", "eventual")):
        write_file("sweeps", Workload(Spec(shape, 10*M, writes=writes, consistency=consistency)).configure())
    write_file("sweeps", Workload(Spec("ann", 10*M, pinned=True)).configure())

    for shape in ("ann", "bm25"):
        ref = Spec(shape, B, M, traffic="powerlaw")
        for spec in (replace(ref, traffic="sustained"), replace(ref, cache="cold"),
                     replace(ref, writes=100, consistency="strong"), replace(ref, writes=100)):
            write_file("multitenant", Workload(spec).configure())

    for terms in (1, 2, 4, 8):
        write_file("variants", Workload(Spec("bm25", 10*M, terms=terms, variant=f"terms{terms}")).configure())
    for variant in ("longliteral", "shortliteral", "noliteral"):
        write_file("variants", Workload(Spec("regex", 10*M, variant=variant)).configure())
    for edit in (1, 2):
        write_file("variants", Workload(Spec("fuzzy", 10*M, variant=f"edit{edit}-len20")).configure())


def oneoff(row, shape, docs=10*M, base=None, **opts):
    workload = Workload(Spec(shape, docs, **opts))
    if base:
        workload.configure(base)
    workload.note = f"Planning table row {row}."
    return workload


def oneoffs():
    for correlation in ("correlated", "anticorrelated"):
        w = oneoff(10, "ann-correlation", selectivity="sel10", variant=correlation)
        w.vector()
        # Opposite first-axis clusters with a shared component in the other dimensions.
        w.row["vector"] = Raw('[{{ if lt $bucket 500 }}100{{ else }}-100{{ end }}'
                              '{{ range N 1023 }},{{ number_between 0 2 }}{{ end }}]')
        w.row["bucket"] = Raw('{{ $bucket := number_between 0 1000 }}{{ $bucket }}')
        w.add("label", Raw("{{ if lt $bucket " + str(CUTOFF[w.s.selectivity]) + " }}1{{ else }}0{{ end }}"), "uint")
        # Use the same label distribution while flipping the query's cluster.
        w.ranked(["vector", "ANN", [100 if correlation == "correlated" else -100] + [0]*1023])
        w.filters = ["label", "Eq", 1]
        write_file("oneoffs", w)

    w = oneoff(16, "bm25-boost", variant="all")
    w.text()
    w.add("stock", go("one_of true false"), "bool")
    w.ranked(["Sum", [
        ["text", "BM25", words(2)],
        ["Saturate", ["Attribute", "value"], {"midpoint": 100}],
        ["Decay", ["Dist", ["Attribute", "ts"], 2_592_000], {"midpoint": 86_400}],
        ["Product", 2, ["stock", "Eq", True]],
    ]])
    write_file("oneoffs", w)

    w = oneoff(17, "bm25-prefix", variant="prefix3")
    w.text(short=True)
    w.ranked(["text", "BM25", "sea", {"last_as_prefix": True}])
    write_file("oneoffs", w)

    w = oneoff(20, "log-search", 100*M, base="regex", k=100, writes=10, consistency="strong",
               variant="window86400s-service1pct")
    w.add("service", number(100), "uint")
    w.filters = and_filters(w.filters, ["service", "Eq", 7], ["ts", "Gte", 2_592_000 - 86_400])
    w.ranked(["ts", "desc"])
    write_file("oneoffs", w)

    w = oneoff(23, "id-lookup", 100*M, k=10, consistency="strong")
    w.filters = ["id", "In", Raw("[{{ id }}{{ range N 9 }},{{ id }}{{ end }}]")]
    w.ranked(["id", "asc"])
    w.body["include_attributes"] = True
    write_file("oneoffs", w)

    w = oneoff(25, "group-by", 100*M, selectivity="sel10", k=10000, variant="key1000")
    w.add("key", number(1000), "uint")
    w.add("tags", [number(1000), number(1000, 500)], "[]uint")
    w.body = {"aggregate_by": {f: AGGS[f] for f in ("count", "sum", "avg")}, "group_by": ["key"], "limit": w.s.k}
    write_file("oneoffs", w)
    web_analytics()

    for disabled in (False, True):
        w = oneoff(29, "backpressure-ann", base="ann", selectivity="sel10", writes=32, consistency="strong",
                   variant="disabledbp" if disabled else "enabledbp", disable_backpressure=disabled)
        w.note += " Fixed offered throughput; the runner does not wait for a backlog threshold or measure recovery."
        write_file("oneoffs", w)
    for replicas in (1, 2, 4, 8):
        w = oneoff(34, "replica-ann", 100*M, base="ann", pinned=True, cache="hot",
                   variant=f"{replicas}replicas", qps=4000, concurrency=256)
        w.note += f" Configure exactly {replicas} replica(s); fixed offered load is not a saturation search."
        write_file("oneoffs", w)
    for shards in (2, 8):
        w = oneoff(35, "shard-ann", B, base="ann", shards=shards, pinned=True, cache="hot", qps=100)
        write_file("oneoffs", w)


def web_analytics():
    w = oneoff(26, "web-analytics", 100*M, k=10000, variant="query10")
    for name, cardinality in (("user_id", 10*M), ("counter_id", 1000), ("region_id", 10000),
                              ("os", 8), ("browser", 12), ("resolution_width", 3840), ("duration_ms", 5000)):
        w.add(name, number(cardinality), "uint")
    # Timestamps are minute ticks in this synthetic event stream.
    w.row["ts"] = Raw("{{ $minute := number_between 0 43200 }}{{ $minute }}")
    w.add("minute_bucket", Raw("{{ $minute }}"), "uint")
    w.add("url", go('json (printf "https://%s/page/%d" (one_of "google.com" "example.com") (number_between 0 10000))'),
          {"type": "string", "glob": True, "regex": True})
    w.add("referer", go('json (one_of "" "https://example.com/")'), "string")
    w.add("search_phrase", go('json (one_of "" "find an index" "vector search" "analytics")'), "string")
    w.add("is_refresh", go("one_of true false"), "bool")
    w.body = {"aggregate_by": {"avg": ["Avg", "duration_ms"], "p99": ["ApproxPercentile", "duration_ms", 0.99]},
              "group_by": ["browser"], "limit": w.s.k}
    write_file("oneoffs", w)


def indexing():
    def index(row, shape, docs, ns=1, **options):
        return oneoff(row, "index-" + shape, docs, ns=ns, cache="na", k=0, **options)

    def filters(workload):
        for i in range(10):
            workload.add(f"filter{i}", number(1000), "uint")

    def full_schema(workload):
        workload.vector()
        workload.text()
        workload.pattern_text()
        filters(workload)

    w = index(37, "ann", 100*M, dims=768, variant="768d-f16")
    w.vector()
    write_file("indexing", w)
    w = index(38, "bm25", 100*M)
    w.text()
    write_file("indexing", w)
    w = index(39, "filter-trigram-sparse", 100*M)
    w.configure("sparse")
    w.pattern_text(glob=True, filterable=True)
    filters(w)
    write_file("indexing", w)
    for row, shape, docs, ns, shards in ((40, "full-schema", 100*M, 1, 1),
            (41, "sharded", B, 1, 8),
            (42, "multitenant", 10*B, M, 1)):
        w = index(row, shape, docs, ns, shards=shards)
        full_schema(w)
        write_file("indexing", w)


generated = set()


if __name__ == "__main__":
    core()
    oneoffs()
    indexing()
    for path in ROOT.glob("*/*.toml"):
        if path not in generated and path.read_text(encoding="utf-8").startswith("# Generated by benchmarks/v3/generate.py;"):
            path.unlink()
    for group in sorted({path.parent for path in generated}):
        print(f"{group.name}: {sum(path.parent == group for path in generated)}")
    print(f"total: {len(generated)}")

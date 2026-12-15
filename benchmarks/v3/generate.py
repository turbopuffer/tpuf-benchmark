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
SIZES = (M, 10*M, 100*M, B, 10*B, 100*B)
CUTOFF = {"unfiltered": None, "sel0p1": 1, "sel1": 10, "sel10": 100, "sel50": 500, "sel90": 900}
AGGS = {"count": ["Count"], "sum": ["Sum", "value"], "avg": ["Avg", "value"],
        "minmax": ["Min", "value"], "percentile": ["ApproxPercentile", "value", 0.99]}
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
    dtype: str = "f16"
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


def aggregates(mode=""):
    if mode == "minmax":
        return {"minimum": ["Min", "value"], "maximum": ["Max", "value"]}
    if mode:
        return {mode: AGGS[mode]}
    return {**AGGS, "maximum": ["Max", "value"]}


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
        if self.s.dtype == "i8":
            integer = "{{ $x := number_between 0 256 }}{{ if lt $x 128 }}-{{ sub 128 $x }}{{ else }}{{ sub $x 128 }}{{ end }}"
            vector = Raw("[" + integer + "{{ range N " + str(d-1) + " }}," + integer + "{{ end }}]")
        elif d > 1024:
            # The runner's random source only generates 1024 values per call.
            value = '{{ printf "0.%06d" (number_between 0 1000000) }}'
            vector = Raw("[" + value + "{{ range N " + str(d-1) + " }}," + value + "{{ end }}]")
        else:
            vector = go(f"vector {d}")
        self.add("vector", vector, {"type": f"[{d}]{self.s.dtype}", "ann": True})
        return vector

    def text(self, field="text", tokenizer=None, short=False, custom=None):
        opts = True if tokenizer is None else tokenizer
        if custom is None:
            vocab = 'one_of ' + " ".join(json.dumps(word) for word in WORDS)
            count = 8 if short else 297
            custom = Raw('{{ $text := "" }}{{ range N ' + str(count) + ' }}'
                         '{{ $text = printf "%s%s " $text (' + vocab + ') }}{{ end }}{{ json $text }}')
        self.add(field, custom, {"type": "string", "full_text_search": opts})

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
            self.body = {"aggregate_by": aggregates(s.variant)}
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
        desc += f" {s.dimensions}d {s.dtype} cosine vectors; setup datasource {workload.source}."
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
        for docs, ns, pinned in product(SIZES, (1, 1000, M), (False, True)):
            if docs // ns < 1000 or (pinned and ns != 1):
                continue
            base = Spec(shape, docs, ns, pinned, traffic="powerlaw" if ns > 1 else "sustained")
            if shape == "aggregate":
                for fn in AGGS:
                    write_file("scale", Workload(replace(base, k=0, variant=fn)).configure())
            else:
                write_file("scale", Workload(base).configure())
        for ref in (Spec(shape, 10*M), Spec(shape, B, M, traffic="powerlaw"), Spec(shape, B, pinned=True)):
            if shape == "aggregate":
                ref = replace(ref, k=0)
            variants = [replace(ref, selectivity=f) for f in CUTOFF if f != "unfiltered"]
            if shape != "aggregate":
                variants += [replace(ref, k=k) for k in (1000, 10000)]
            else:
                # No top_k for ungrouped aggregates; keep a combined baseline.
                variants += [ref]
            variants += [replace(ref, cache=c) for c in ("cold", "hot") if c != "hot" or ref.ns < M]
            if ref.ns == M:
                variants += [replace(ref, traffic="sustained")]
            variants += [replace(ref, consistency="strong")]
            variants += [replace(ref, writes=w, consistency=c)
                         for w, c in product((1, 10, 100), ("strong", "eventual"))
                         if w != 100 or ref.ns >= 1000]
            for spec in variants:
                write_file("sweeps", Workload(spec).configure())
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
    emit = lambda w: write_file("oneoffs", w)
    for sel, k, correlation in product(("sel1", "sel10"), (10, 1000), ("correlated", "anticorrelated")):
        w = oneoff(10, "ann-correlation", k=k, selectivity=sel, variant=correlation)
        w.vector()
        # Opposite first-axis clusters with a shared component in the other dimensions.
        w.row["vector"] = Raw('[{{ if lt $bucket 500 }}100{{ else }}-100{{ end }}'
                              '{{ range N 1023 }},{{ number_between 0 2 }}{{ end }}]')
        w.row["bucket"] = Raw('{{ $bucket := number_between 0 1000 }}{{ $bucket }}')
        w.add("label", Raw("{{ if lt $bucket " + str(CUTOFF[sel]) + " }}1{{ else }}0{{ end }}"), "uint")
        # Use the same label distribution while flipping the query's cluster.
        w.ranked(["vector", "ANN", [100 if correlation == "correlated" else -100] + [0]*1023])
        w.filters = ["label", "Eq", 1]
        emit(w)

    for op in ("eq", "in10", "range", "containsany", "containsalltokens", "and3", "or3"):
        w = oneoff(11, "ann-operator", base="ann", selectivity="sel10", variant=op)
        w.add("label", go("number_between 0 10"), "uint")
        w.add("tags", [go("number_between 0 10")], "[]uint")
        w.add("token", Raw('{{ if lt (number_between 0 10) 1 }}"target"{{ else }}"other"{{ end }}'),
              {"type": "string", "full_text_search": True})
        eq, bound = ["label", "Eq", 0], ["bucket", "Lt", 100]
        w.filters = {"eq": eq, "in10": ["bucket", "In", list(range(10))],
                     "range": and_filters(["bucket", "Gte", 400], ["bucket", "Lt", 500]),
                     "containsany": ["tags", "ContainsAny", [0]],
                     "containsalltokens": ["token", "ContainsAllTokens", "target"],
                     "and3": and_filters(["bucket", "Lt", 400], ["ts", "Lt", 1_296_000], ["value", "Lt", 50_000]),
                     "or3": ["Or", [["bucket", "Lt", 34], ["ts", "Lt", 88_128], ["value", "Lt", 3400]]]}[op]
        if op == "in10":
            w.add("band", go("number_between 0 100"), "uint")
            w.filters[0] = "band"
        emit(w)
    for dims, dtype, k in product((256, 768, 1536, 3072), ("f32", "f16", "i8"), (10, 1000)):
        emit(oneoff(12, "ann-vector", base="ann", dims=dims, dtype=dtype, k=k, variant=f"{dims}d-{dtype}"))
    for k, payload in product((10, 1000, 10000), ("idonly", "five", "allscalars", "allvector")):
        w = oneoff(13, "ann-payload", base="ann", k=k, variant=payload)
        for i in range(8):
            w.add(f"scalar{i}", number(100_000), "uint")
        w.body["include_attributes"] = {"idonly": False, "five": ["bucket", "value", "ts", "scalar0", "scalar1"],
                                         "allscalars": [n for n in w.row if n not in ("id", "vector")],
                                         "allvector": list(n for n in w.row if n != "id")}[payload]
        emit(w)
    for mode in ("embed", "vector"):
        w = oneoff(14, "ann-query-input", base="ann", dims=2048, variant=mode)
        w.note += " Compares query paths on synthetic vectors, not retrieval quality or the same precomputed embedding."
        if mode == "embed":
            w.body["rank_by"][2] = ["Embed", words(4), {"model": "nvidia/nemotron-3-embed-8b"}]
        emit(w)

    for sel, k, n, op in product(("unfiltered", "sel10"), (10, 1000), (2, 4), ("Sum", "Max")):
        w = oneoff(15, "bm25-multifield", selectivity=sel, k=k, variant=f"{n}fields-{op.lower()}")
        fields = [f"text{i}" for i in range(n)]
        for field in fields:
            w.text(field, short=field != "text0")
        w.ranked([op, [["Product", i+1, [field, "BM25", words(2)]] for i, field in enumerate(fields)]])
        emit(w)
    for k, signal in product((10, 1000), ("popularity", "recency", "instock", "all")):
        w = oneoff(16, "bm25-boost", k=k, variant=signal)
        w.text()
        w.add("stock", go("one_of true false"), "bool")
        boosts = {"popularity": ["Saturate", ["Attribute", "value"], {"midpoint": 100}],
                  "recency": ["Decay", ["Dist", ["Attribute", "ts"], 2_592_000], {"midpoint": 86_400}],
                  "instock": ["Product", 2, ["stock", "Eq", True]]}
        w.ranked(["Sum", [["text", "BM25", words(2)]] +
                  (list(boosts.values()) if signal == "all" else [boosts[signal]])])
        emit(w)
    for n in (1, 2, 3, 5):
        w = oneoff(17, "bm25-prefix", variant=f"prefix{n}")
        w.text(short=True)
        w.ranked(["text", "BM25", "search"[:n], {"last_as_prefix": True}])
        emit(w)
    for k, n, mode in product((10, 1000), (2, 3, 5), ("bm25", "filteronly")):
        w = oneoff(18, "bm25-phrase", k=k, variant=f"{n}tokens-{mode}")
        w.text()
        w.filters = ["text", "ContainsTokenSequence", words(n)]
        w.ranked(["text", "BM25", words(n)] if mode == "bm25" else ["id", "asc"])
        emit(w)
    for mode in ("wordv4", "stemmed", "smartcn", "kuromoji", "pretokenized"):
        w = oneoff(19, "bm25-tokenizer", variant=mode)
        tokenizer = {"wordv4": "word_v4", "stemmed": "word_v4", "pretokenized": "pre_tokenized_array"}.get(mode, mode)
        opts = {"tokenizer": tokenizer}
        if mode == "stemmed":
            opts.update(language="english", stemming=True, remove_stopwords=True)
        if mode == "pretokenized":
            w.add("text", WORDS, {"type": "[]string", "full_text_search": opts})
        elif mode in ("smartcn", "kuromoji"):
            phrase = "搜索引擎 数据 索引" if mode == "smartcn" else "検索 エンジン インデックス"
            w.text(tokenizer=opts, custom=quoted(phrase * 30))
        else:
            w.text(tokenizer=opts)
        query = WORDS[:2] if mode == "pretokenized" else quoted(phrase) if mode in ("smartcn", "kuromoji") else words(2)
        w.ranked(["text", "BM25", query])
        emit(w)

    for window, c, writes in product((3600, 86400, 604800), ("strong", "eventual"), (0, 10)):
        w = oneoff(20, "log-search", 100*M, base="regex", k=100, writes=writes, consistency=c, variant=f"window{window}s-service1pct")
        w.add("service", number(100), "uint")
        w.filters = and_filters(w.filters, ["service", "Eq", 7], ["ts", "Gte", 2_592_000-window])
        w.ranked(["ts", "desc"])
        emit(w)
    for mode, freq, pattern in product(("Glob", "IGlob"), (1, 100), ("prefix", "suffix", "infix")):
        w = oneoff(21, "glob", 100*M, k=100, variant=f"{mode.lower()}-{freq}bps-{pattern}")
        match = {"prefix": "markerbody", "suffix": "bodymarker", "infix": "bodymarkerbody"}[pattern]
        w.add("url", Raw('{{ if lt (number_between 0 10000) ' + str(freq) + ' }}' +
                         encode(match) + '{{ else }}"unmatched"{{ end }}'),
              {"type": "string", "glob": True})
        w.filters = ["url", mode, {"prefix": "marker*", "suffix": "*marker", "infix": "*marker*"}[pattern]]
        w.ranked(["id", "asc"])
        emit(w)
    for candidates in (50, 100, 200):
        w = oneoff(22, "hybrid-model-rerank", base="hybrid", variant=f"{candidates}candidates")
        for leg in w.body["queries"]:
            leg["limit"] = candidates
            leg["include_attributes"] = ["text"]
        w.body["rerank_by"] = {"model": "zeroentropy/zerank-2", "attribute": "text", "query": go("$q.Text | json")}
        w.note += " Model reranks the union of ANN and BM25 candidates directly; chaining RRF and model reranking is unsupported."
        emit(w)
    for k, c, writes in product((1, 10, 100, 1000), ("strong", "eventual"), (0, 10)):
        w = oneoff(23, "id-lookup", 100*M, k=k, consistency=c, writes=writes)
        ids = Raw("[{{ id }}{{ range N " + str(k-1) + " }},{{ id }}{{ end }}]")
        w.filters = ["id", "Eq", go("id")] if k == 1 else ["id", "In", ids]
        w.ranked(["id", "asc"])
        w.body["include_attributes"] = True
        emit(w)
    for k in (1, 3, 10):
        w = oneoff(24, "ann-diversify", base="ann", k=100, variant=f"percategory{k}")
        w.add("category", number(1000), "uint")
        w.body["limit"] = {"total": 100, "per": {"attributes": ["category"], "limit": k}}
        w.body["include_attributes"] = ["category"]
        emit(w)
    for docs, pinned, sel, k, c, cache, key in product(
            (M, 10*M, 100*M, B), (False, True), ("unfiltered", "sel10"), (100, 10000),
            ("strong", "eventual"), ("cold", "warm"), ("10", "1000", "100000", "composite", "foreach")):
        w = oneoff(25, "group-by", docs, pinned=pinned, selectivity=sel, k=k, consistency=c, cache=cache, variant=f"key{key}")
        w.add("key", number(int(key) if key.isdigit() else 1000), "uint")
        w.add("tags", [number(1000), number(1000, 500)], "[]uint")
        groups = ["key", "bucket"] if key == "composite" else [{"tag": ["ForEachUnique", "tags"]}] if key == "foreach" else ["key"]
        w.body = {"aggregate_by": {f: AGGS[f] for f in ("count", "sum", "avg")}, "group_by": groups, "limit": k}
        emit(w)
    web_analytics(emit)
    for shape, c, disabled in product(("ann", "bm25"), ("strong", "eventual"), (False, True)):
        w = oneoff(29, "backpressure-" + shape, base=shape, selectivity="sel10", writes=32, consistency=c,
                   variant="disabledbp" if disabled else "enabledbp", disable_backpressure=disabled)
        w.note += " Fixed offered throughput; the runner does not wait for a backlog threshold or measure recovery."
        emit(w)
    for shape, replicas in product(("ann", "bm25"), (1, 2, 4, 8)):
        w = oneoff(34, "replica-" + shape, 100*M, base=shape, pinned=True, cache="hot",
                   variant=f"{replicas}replicas", qps=4000, concurrency=256)
        w.note += f" Configure exactly {replicas} replica(s); fixed offered load is not a saturation search."
        emit(w)
    for shape, shards, sel, c in product(("ann", "bm25"), (2, 4, 8, 32, 64), ("unfiltered", "sel1"), ("strong", "eventual")):
        w = oneoff(35, "shard-" + shape, B, base=shape, shards=shards, pinned=True, selectivity=sel,
                   consistency=c, cache="hot", qps=100)
        emit(w)
    indexing()


def web_analytics(emit):
    count = {"count": AGGS["count"]}
    day = ["ts", "Gte", 43_200-1_440]
    counter = ["counter_id", "Eq", 7]
    shapes = (
        (count, [], None, 0),
        (count, [], counter, 0),
        ({"sum": ["Sum", "resolution_width"], "avg": ["Avg", "resolution_width"]}, [], None, 0),
        ({"min": ["Min", "ts"], "max": ["Max", "ts"]}, [], None, 0),
        (count, ["region_id"], None, 10000),
        (count, ["user_id"], None, 10000),
        (count, ["os", "browser"], None, 10000),
        (count, ["search_phrase"], ["search_phrase", "NotEq", ""], 10000),
        (count, ["minute_bucket"], day, 10000),
        ({"avg": ["Avg", "duration_ms"], "p99": ["ApproxPercentile", "duration_ms", 0.99]}, ["browser"], None, 10000),
        (count, [], ["url", "Glob", "*google*"], 0),
        (count, ["region_id"], ["url", "Regex", quoted(r"google\.com")], 10000),
        (count, ["url"], and_filters(day, counter, ["is_refresh", "Eq", True]), 10000),
        ({}, [], counter, 10),
    )
    for (i, (metrics, group, condition, k)), c, cache in product(
            enumerate(shapes, 1), ("strong", "eventual"), ("cold", "warm")):
        w = oneoff(26, "web-analytics", 100*M, k=k, consistency=c, cache=cache, variant=f"query{i:02}")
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
        if metrics:
            w.body = {"aggregate_by": metrics}
            if group:
                w.body.update(group_by=group, limit=k)
        else:
            w.ranked(["ts", "desc"])
        w.filters = condition
        emit(w)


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

    for (docs, shards), (dims, dtype) in product(((10*M, 1), (100*M, 1), (B, 2)),
                                                ((768, "f16"), (1536, "f32"), (256, "i8"))):
        w = index(37, "ann", docs, shards=shards, dims=dims, dtype=dtype, variant=f"{dims}d-{dtype}")
        w.vector()
        write_file("indexing", w)
    for docs in (10*M, 100*M):
        w = index(38, "bm25", docs)
        w.text()
        write_file("indexing", w)
    w = index(39, "filter-trigram-sparse", 100*M)
    w.configure("sparse")
    w.pattern_text(glob=True, filterable=True)
    filters(w)
    write_file("indexing", w)
    for row, shape, docs, ns, shards in ((40, "full-schema", 100*M, 1, 1),
            (41, "sharded", B, 1, 2), (41, "sharded", B, 1, 8), (41, "sharded", B, 1, 32),
            (42, "multitenant", 10*B, M, 1)):
        w = index(row, shape, docs, ns, shards=shards)
        full_schema(w)
        write_file("indexing", w)


generated = set()


if __name__ == "__main__":
    core()
    oneoffs()
    for path in ROOT.glob("*/*.toml"):
        if path not in generated and path.read_text(encoding="utf-8").startswith("# Generated by benchmarks/v3/generate.py;"):
            path.unlink()
    for group in sorted({path.parent for path in generated}):
        print(f"{group.name}: {sum(path.parent == group for path in generated)}")
    print(f"total: {len(generated)}")

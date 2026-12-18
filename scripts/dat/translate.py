"""Translate Delta Acceptance Tests (DAT) workload specs into DuckDB sqllogictest files.

A DAT corpus (https://github.com/delta-incubator/dat, workload-generator) is a tree of workloads:

    <workload>/delta/                          the table under test
    <workload>/table_info.json                 schema, protocol (absent for some corrupt tables)
    <workload>/specs/<spec>.json               one test each; "type" is read, snapshot, write, cdf, ...
    <workload>/expected/<spec>/expected_data/  the rows Spark read, as Parquet

translate_spec() turns one spec into the text of one self-contained .test file, which refers to the
corpus through {DAT_WORKLOADS_PATH}. The same text is the test and the reproduction of a failure.
Only the standard library is used, so any test runner or script can import it.
"""

from __future__ import annotations

import csv
import json
import os
import re
from dataclasses import dataclass, field
from typing import Optional

ENV = "DAT_WORKLOADS_PATH"

# Spec types translate_spec handles (write specs are write.py's). The others are reported as unsupported.
SUPPORTED = {"read", "snapshot"}


@dataclass
class KnownFailure:
    """An entry of known_failures.tsv: the spec still runs (except mode skip), and must fail the way described."""

    spec_id: str
    # "error": the query fails with an error containing `expect`; "succeeds": an error spec (an invalid table)
    # reads without an error; "rows": the rows differ from Spark's (at least one row in the diff); "skip": not run
    mode: str
    expect: str
    reason: str


def load_known_failures(path: Optional[str]) -> dict[str, KnownFailure]:
    out: dict[str, KnownFailure] = {}
    if not path or not os.path.exists(path):
        return out
    with open(path, newline="") as f:
        rows = (line for line in f if line.strip() and not line.startswith("#"))
        for row in csv.reader(rows, delimiter="\t", quoting=csv.QUOTE_NONE):
            spec_id, mode, expect, reason = (row + ["", "", "", ""])[:4]
            if mode not in ("error", "succeeds", "rows", "skip"):
                raise ValueError(f"known_failures: {spec_id}: unknown mode {mode!r}")
            if mode == "error" and not expect:
                raise ValueError(f"known_failures: {spec_id}: mode error needs the expected error text")
            if spec_id in out:
                raise ValueError(f"known_failures: {spec_id} is listed twice")
            out[spec_id] = KnownFailure(spec_id, mode, expect, reason)
    return out


# --- Spark SQL predicates -> DuckDB SQL ---------------------------------------------------------
#
# A predicate is cut into literals and the rest first: string literals and `quoted identifiers` are swapped for
# placeholders, every rewrite then runs on the rest only, and the placeholders come back last (identifiers as
# "double-quoted"). So a rewrite never touches the inside of a literal, and a parenthesis inside one cannot
# unbalance a function's arguments. What cannot be cut safely (a double-quoted string, a backslash escape, an
# unterminated literal, an unclosed argument list of a call it rewrites) raises Unsupported; other functions
# pass through unchanged.

_TOKEN_REWRITES = [
    (re.compile(r"<=>"), " IS NOT DISTINCT FROM "),
    (re.compile(r"\bTIMESTAMP_NTZ(\s*)(?=\x00)", re.I), r"TIMESTAMP\1"),
    (re.compile(r"\bTIMESTAMP_LTZ(\s*)(?=\x00)", re.I), r"TIMESTAMPTZ\1"),
    (re.compile(r"\bAS\s+BYTE\b", re.I), "AS TINYINT"),
    (re.compile(r"\bAS\s+SHORT\b", re.I), "AS SMALLINT"),
    (re.compile(r"\bAS\s+LONG\b", re.I), "AS BIGINT"),
    (re.compile(r"\bAS\s+STRING\b", re.I), "AS VARCHAR"),
]


def _protect(pred: str) -> tuple[str, list[str]]:
    """Replace '...' literals and `...` identifiers with \x00N\x00; return the text and the originals."""
    out, saved, i = [], [], 0
    while i < len(pred):
        c = pred[i]
        if c in "'`":
            j = i + 1
            while True:
                if j >= len(pred):
                    raise Unsupported(f"unterminated {c} in predicate {pred!r}")
                if pred[j] == c:
                    if j + 1 < len(pred) and pred[j + 1] == c:  # doubled quote = escaped
                        j += 2
                        continue
                    break
                if c == "'" and pred[j] == "\\":
                    raise Unsupported(f"backslash escape in predicate {pred!r}")
                j += 1
            body = pred[i + 1:j].replace(c * 2, c)
            saved.append(_lit(body) if c == "'" else _q(body))
            out.append(f"\x00{len(saved) - 1}\x00")
            i = j + 1
        elif c == '"':
            raise Unsupported(f"double-quoted string in predicate {pred!r}")
        else:
            out.append(c)
            i += 1
    return "".join(out), saved


def _restore(text: str, saved: list[str]) -> str:
    return re.sub(r"\x00(\d+)\x00", lambda m: saved[int(m.group(1))], text)


def _call_args(text: str, start: int) -> tuple[list[str], int]:
    """The comma-separated arguments of the call whose '(' is at `start`, and the index after its ')'."""
    depth, args, cur = 0, [], start + 1
    for i in range(start, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                args.append(text[cur:i].strip())
                return args, i + 1
        elif text[i] == "," and depth == 1:
            args.append(text[cur:i].strip())
            cur = i + 1
    raise Unsupported("unbalanced parentheses in predicate")


def _rewrite_calls(text: str) -> str:
    """Spark functions DuckDB spells differently, with balanced arguments (inner calls first)."""
    def fn(name, args):
        n = name.lower()
        if n == "size" and len(args) == 1:
            return f"len({args[0]})"
        if n == "datediff" and len(args) == 2:  # Spark datediff(end, start) counts days from start to end
            return f"datediff('day', {args[1]}, {args[0]})"
        if n == "date_add" and len(args) == 2:
            return f"CAST(({args[0]}) + to_days(CAST({args[1]} AS INTEGER)) AS DATE)"
        if n == "date_sub" and len(args) == 2:
            return f"CAST(({args[0]}) - to_days(CAST({args[1]} AS INTEGER)) AS DATE)"
        if n == "trunc" and len(args) == 2:  # Spark trunc(date, fmt) returns a DATE
            return f"CAST(date_trunc({args[1]}, {args[0]}) AS DATE)"
        return None

    rx = re.compile(r"\b(size|datediff|date_add|date_sub|trunc)\s*\(", re.I)
    pos = 0
    while True:
        m = rx.search(text, pos)
        if not m:
            return text
        args, end = _call_args(text, m.end() - 1)
        args = [_rewrite_calls(a) for a in args]
        rep = fn(m.group(1), args)
        if rep is None:
            pos = m.end()
            continue
        text = text[:m.start()] + rep + text[end:]
        pos = m.start() + len(rep)


_LIKE = re.compile(r'(\x00\d+\x00|[A-Za-z_][A-Za-z0-9_]*)(\s+(?:NOT\s+)?I?LIKE\b)', re.I)


def spark_predicate_to_duckdb(pred: str, fields: Optional[dict] = None) -> str:
    text, saved = _protect(pred)
    for rx, rep in _TOKEN_REWRITES:
        text = rx.sub(rep, text)
    text = _rewrite_calls(text)
    if fields:
        # Spark casts a non-string operand of LIKE to string; DuckDB does not.
        def like(m):
            ident = m.group(1)
            name = _restore(ident, saved)
            name = name[1:-1].replace('""', '"') if name.startswith('"') else name
            t = fields.get(name)
            if isinstance(t, str) and t != "string" and not t.startswith(("varchar", "char")):
                return f"CAST({ident} AS VARCHAR){m.group(2)}"
            return m.group(0)
        text = _LIKE.sub(like, text)
    return _restore(text, saved)


# --- Delta types --------------------------------------------------------------------------------


def _fix_expected(expr: str, delta_type) -> Optional[str]:
    """An expression over the expected Parquet that renders like delta_scan's output, or None if
    `expr` already does. The expected files are written by Spark, which differs from the Delta schema:

    - `timestamp` (an instant) is INT96, read by DuckDB as a naive TIMESTAMP; delta_scan returns
      TIMESTAMP WITH TIME ZONE. The test runs with TimeZone=UTC, so the cast is exact.
    - `interval year to month` is INT32 months, `interval day to second` INT64 microseconds.
    - `void` fields are left out, at any depth; they come back as NULL.
    Structs, arrays and maps are rebuilt only when something inside them needs a fix.
    """
    if delta_type == "timestamp":
        return f"CAST({expr} AS TIMESTAMPTZ)"
    if delta_type == "interval year to month":
        return f"CAST(to_months({expr}) AS INTERVAL_YEAR_MONTH)"
    if delta_type == "interval day to second":
        return f"CAST(to_microseconds({expr}) AS INTERVAL_DAY_TIME)"
    if delta_type == "void":
        return "NULL"
    if not isinstance(delta_type, dict):
        return None
    kind = delta_type.get("type")
    if kind == "struct":
        parts, changed = [], False
        for f in delta_type.get("fields", []):
            sub = _fix_expected(f"{expr}.{_q(f['name'])}", f["type"])
            if f["type"] == "void":
                sub = "NULL"
            changed |= sub is not None
            parts.append(f"{_q(f['name'])} := {sub if sub is not None else expr + '.' + _q(f['name'])}")
        if not changed:
            return None
        return f"CASE WHEN {expr} IS NULL THEN NULL ELSE struct_pack({', '.join(parts)}) END"
    if kind == "array":
        sub = _fix_expected("x", delta_type.get("elementType"))
        return None if sub is None else f"list_transform({expr}, lambda x: {sub})"
    if kind == "map":
        k = _fix_expected("e.key", delta_type.get("keyType"))
        v = _fix_expected("e.value", delta_type.get("valueType"))
        if k is None and v is None:
            return None
        return (f"map_from_entries(list_transform(map_entries({expr}), "
                f"lambda e: struct_pack(key := {k or 'e.key'}, value := {v or 'e.value'})))")
    return None


def _typed_null(delta_type) -> str:
    """A NULL of the DuckDB type delta_scan returns for `delta_type`, VOID included at any depth."""
    if delta_type == "void":
        return "NULL"
    if isinstance(delta_type, dict) and delta_type.get("type") == "struct" and _has_void(delta_type):
        return "struct_pack(" + ", ".join(f"{_q(f['name'])} := {_typed_null(f['type'])}"
                                          for f in delta_type["fields"]) + ")"
    if isinstance(delta_type, dict) and delta_type.get("type") == "array" and _has_void(delta_type):
        return f"[{_typed_null(delta_type['elementType'])}]"
    if _has_void(delta_type):
        raise Unsupported("VOID inside a map")
    return f"CAST(NULL AS {duckdb_type(delta_type, read=True)})"


def _has_void(delta_type) -> bool:
    if delta_type == "void":
        return True
    if not isinstance(delta_type, dict):
        return False
    return any(_has_void(f["type"]) for f in delta_type.get("fields", [])) or any(
        _has_void(delta_type[k]) for k in ("elementType", "keyType", "valueType") if k in delta_type)


def _types_check(query: str, spec: dict, fields: dict, label: str) -> list[str]:
    """Column names and types of the scan, against the Delta schema mapped to DuckDB types.

    Both sides go through DESCRIBE, so DuckDB renders the expected types the same way as the actual ones. A
    column whose type has no DuckDB spelling here is checked by name only. Empty when the schema is unknown.
    """
    names = spec.get("columns") or list(fields)
    if not names:
        return []
    exprs, name_only = [], []
    for n in names:
        if n not in fields:
            raise Unsupported(f"column {n} is not in the schema")
        try:
            exprs.append(f"{_typed_null(fields[n])} AS {_q(n)}")
        except Unsupported:
            exprs.append(f"NULL AS {_q(n)}")
            name_only.append(n)
    col_type = "column_type"
    if name_only:
        col_type = f"CASE WHEN column_name IN ({', '.join(_lit(n) for n in name_only)}) THEN '?' ELSE column_type END"
    lbl = f"{label}__types"
    return [f"query II nosort {lbl}", f"SELECT column_name, {col_type} FROM (DESCRIBE {query})", "----", "",
            f"query II nosort {lbl}", f"SELECT column_name, {col_type} FROM (DESCRIBE SELECT {', '.join(exprs)})",
            "----", ""]


def _norm(expr: str, delta_type) -> Optional[str]:
    """`expr` in a form that compares by value under EXCEPT ALL as DAT asks, or None if it already does:
    a map compares as its entries sorted (key order does not matter), a variant by its JSON text."""
    if delta_type == "variant":
        return f"CAST({expr} AS VARCHAR)"
    if not isinstance(delta_type, dict):
        return None
    kind = delta_type.get("type")
    if kind == "map":
        k = _norm("e.key", delta_type.get("keyType")) or "e.key"
        v = _norm("e.value", delta_type.get("valueType")) or "e.value"
        return f"list_sort(list_transform(map_entries({expr}), lambda e: struct_pack(key := {k}, value := {v})))"
    if kind == "array":
        sub = _norm("x", delta_type.get("elementType"))
        return None if sub is None else f"list_transform({expr}, lambda x: {sub})"
    if kind == "struct":
        parts, changed = [], False
        for f in delta_type.get("fields", []):
            sub = _norm(f"{expr}.{_q(f['name'])}", f["type"])
            changed |= sub is not None
            parts.append(f"{_q(f['name'])} := {sub or expr + '.' + _q(f['name'])}")
        if not changed:
            return None
        return f"CASE WHEN {expr} IS NULL THEN NULL ELSE struct_pack({', '.join(parts)}) END"
    return None


def diff_sql(actual: str, expected: str, names: list, fields: dict) -> str:
    """The rows in one side and not the other, as a bag (duplicates count), with their side in `dat_diff`.

    EXCEPT ALL compares typed values, so NULL and the string 'NULL' differ, as do '' and NULL.
    """
    if names:
        cols = []
        for n in names:
            nn = _norm(_q(n), fields.get(n))
            cols.append(f"{nn} AS {_q(n)}" if nn else _q(n))
        proj = ", ".join(cols)
    else:
        proj = "*"
    a = f"SELECT {proj} FROM ({actual})"
    e = f"SELECT {proj} FROM ({expected})"
    both = (f"SELECT 'only in delta_scan' AS dat_diff, * FROM (({a}) EXCEPT ALL ({e})) "
            f"UNION ALL SELECT 'only in expected' AS dat_diff, * FROM (({e}) EXCEPT ALL ({a}))")
    # Two columns whatever the table: the side, and the whole row as text (for the failure message).
    return f"SELECT dat_d.dat_diff, CAST(dat_d AS VARCHAR) FROM ({both}) dat_d"


def _expected_sql(expected_glob: str, spec: dict, fields: dict) -> str:
    """SELECT over the expected Parquet, shaped like the delta_scan side.

    Explicit projection (in schema or `columns` order) when the schema is known for the version read;
    VOID columns, which Spark leaves out of the expected files, come back as NULL.
    """
    src = f"read_parquet({_lit(expected_glob)})"
    cols = spec.get("columns")
    if cols:
        names = cols
    elif fields:
        names = list(fields)
    else:
        return f"SELECT * FROM {src}"
    out = []
    for n in names:
        fixed = _fix_expected(_q(n), fields.get(n))
        out.append(f"{fixed} AS {_q(n)}" if fixed is not None else _q(n))
    return f"SELECT {', '.join(out)} FROM {src}"


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


# --- Delta types as DuckDB types ---

_PRIMITIVE = {
    "integer": "INTEGER", "long": "BIGINT", "short": "SMALLINT", "byte": "TINYINT", "float": "FLOAT",
    "double": "DOUBLE", "string": "VARCHAR", "binary": "BLOB", "boolean": "BOOLEAN", "date": "DATE",
    "timestamp": "TIMESTAMPTZ", "timestamp_ntz": "TIMESTAMP", "variant": "VARIANT",
}


_READ_ONLY = {
    "interval year to month": "INTERVAL_YEAR_MONTH", "interval day to second": "INTERVAL_DAY_TIME",
}


class Unsupported(Exception):
    pass


def duckdb_type(delta_type, read: bool = False) -> str:
    """The DuckDB type for a Delta schema type: DDL for a write, or with read=True what delta_scan returns
    (which adds Spark's interval types, as the delta extension's INTERVAL_YEAR_MONTH/INTERVAL_DAY_TIME)."""
    if isinstance(delta_type, str):
        if read and delta_type in _READ_ONLY:
            return _READ_ONLY[delta_type]
        if delta_type in _PRIMITIVE:
            return _PRIMITIVE[delta_type]
        m = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", delta_type)
        if m:
            return f"DECIMAL({m.group(1)}, {m.group(2)})"
        raise Unsupported(f"type {delta_type}")
    kind = delta_type.get("type")
    if kind == "struct":
        return "STRUCT(" + ", ".join(f"{_q(f['name'])} {duckdb_type(f['type'], read)}"
                                     for f in delta_type["fields"]) + ")"
    if kind == "array":
        return duckdb_type(delta_type["elementType"], read) + "[]"
    if kind == "map":
        return f"MAP({duckdb_type(delta_type['keyType'], read)}, {duckdb_type(delta_type['valueType'], read)})"
    raise Unsupported(f"type {kind}")


# --- translation --------------------------------------------------------------------------------


@dataclass
class Translated:
    spec_id: str  # "<workload>/<spec name>"
    spec_type: str
    disposition: str  # run | expected-error | known-failure | unsupported | skipped
    note: str = ""
    text: Optional[str] = None  # the .test content when disposition is run/expected-error/known-failure
    tags: list[str] = field(default_factory=list)


def _schema_fields(table_info: Optional[dict]) -> dict[str, object]:
    if not table_info or "schema" not in table_info:
        return {}
    return {f["name"]: f["type"] for f in table_info["schema"].get("fields", [])}


def _version_at_timestamp(table_dir: str, ts: str) -> Optional[int]:
    """The latest version committed at or before `ts` (UTC), by in-commit timestamp, else file mtime.

    Only used to pick the schema that the expected side is shaped by; the engine resolves the
    timestamp itself.
    """
    import datetime
    try:
        want = datetime.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        return None
    want_ms = want.timestamp() * 1000
    log = os.path.join(table_dir, "_delta_log")
    best = None
    for name in sorted(os.listdir(log)) if os.path.isdir(log) else []:
        if not re.fullmatch(r"\d{20}\.json", name):
            continue
        p = os.path.join(log, name)
        when = int(os.path.getmtime(p) * 1000)  # Spark keeps milliseconds
        try:
            with open(p) as f:
                for line in f:
                    if '"inCommitTimestamp"' in line:
                        ict = json.loads(line).get("commitInfo", {}).get("inCommitTimestamp")
                        if ict is not None:
                            when = ict
                        break
        except (OSError, ValueError):
            pass
        if when <= want_ms:
            best = int(name[:20])
    return best


def _schema_at_version(table_dir: str, version: int) -> Optional[dict[str, object]]:
    """The schema of the last metaData action in the JSON commits up to `version`, if they have one."""
    log = os.path.join(table_dir, "_delta_log")
    found = None
    for v in range(version + 1):
        p = os.path.join(log, f"{v:020d}.json")
        if not os.path.exists(p):
            continue
        try:
            with open(p) as f:
                for line in f:
                    line = line.strip()
                    if '"metaData"' not in line:
                        continue
                    md = json.loads(line).get("metaData")
                    if md and md.get("schemaString"):
                        found = json.loads(md["schemaString"])
        except (OSError, ValueError):
            return None
    if found is None:
        return None
    return {f["name"]: f["type"] for f in found.get("fields", [])}


def _latest_version(table_dir: str) -> Optional[int]:
    log = os.path.join(table_dir, "_delta_log")
    vs = [int(n[:20]) for n in os.listdir(log) if re.fullmatch(r"\d{20}\.json", n)] if os.path.isdir(log) else []
    return max(vs) if vs else None


def _expected_files(workload_dir: str, spec_name: str) -> list[str]:
    d = os.path.join(workload_dir, "expected", spec_name, "expected_data")
    if not os.path.isdir(d):
        return []
    return sorted(f for f in os.listdir(d) if f.endswith(".parquet") and f[0] not in "._")


def _scan_source(rel_table: str, spec: dict, alias: str) -> tuple[list[str], str]:
    """Statements to run first, and the FROM source, for the spec's time travel."""
    path = f"{{{ENV}}}/{rel_table}"
    if "timestamp" in spec:
        setup = [f"ATTACH {_lit(path)} AS {alias} (TYPE delta, READ_ONLY)"]
        return setup, f"{alias} AT (TIMESTAMP => TIMESTAMPTZ {_lit(spec['timestamp'])})"
    args = [_lit(path)]
    if "version" in spec:
        args.append(f"version := {int(spec['version'])}")
    return [], f"delta_scan({', '.join(args)})"


def translate_spec(corpus: str, workload: str, spec_file: str,
                   known: Optional[dict[str, KnownFailure]] = None, name_prefix: str = "dat") -> Translated:
    """Translate one spec. `name_prefix` is the directory the .test files go to (for `# name:`)."""
    known = known or {}
    wdir = os.path.join(corpus, workload)
    spec_name = spec_file[:-5] if spec_file.endswith(".json") else spec_file
    spec_id = f"{workload}/{spec_name}"
    with open(os.path.join(wdir, "specs", spec_file)) as f:
        spec = json.load(f)
    stype = spec.get("type", "?")
    unsupported = None
    if stype not in SUPPORTED:
        unsupported = f"spec type {stype}"
    elif stype == "snapshot" and "error" not in spec:
        unsupported = "snapshot success specs need protocol/metadata from SQL"
    if unsupported:
        if spec_id in known:
            raise ValueError(f"known_failures: {spec_id} is not generated ({unsupported}); remove its entry")
        return Translated(spec_id, stype, "unsupported", unsupported)

    kf = known.get(spec_id)
    if kf and kf.mode == "skip":
        return Translated(spec_id, stype, "skipped", kf.reason)
    if kf and (kf.mode == "succeeds") != ("error" in spec):
        raise ValueError(f"known_failures: {spec_id}: mode {kf.mode} does not fit a spec "
                         f"{'with' if 'error' in spec else 'without'} an expected error")

    table_info = None
    ti_path = os.path.join(wdir, "table_info.json")
    if os.path.exists(ti_path):
        with open(ti_path) as f:
            table_info = json.load(f)
    fields = _schema_fields(table_info)
    version = spec.get("version")
    if version is None and "timestamp" in spec:
        version = _version_at_timestamp(os.path.join(wdir, "delta"), spec["timestamp"])
    if version is None and not fields:
        version = _latest_version(os.path.join(wdir, "delta"))
    if version is not None:
        fields = _schema_at_version(os.path.join(wdir, "delta"), int(version)) or fields

    setup, source = _scan_source(f"{workload}/delta", spec, "dat_table")
    if stype == "snapshot":
        # Building the snapshot is what fails; a scan with no rows builds it.
        query = f"SELECT * FROM {source} LIMIT 0"
    else:
        cols = spec.get("columns")
        projection = ", ".join(_q(c) for c in cols) if cols else "*"
        query = f"SELECT {projection} FROM {source}"
        if spec.get("predicate"):
            try:
                query += f" WHERE {spark_predicate_to_duckdb(spec['predicate'], fields)}"
            except Unsupported as e:
                return Translated(spec_id, stype, "unsupported", f"predicate: {e}")

    lines = header(name_prefix, spec_id, f"DAT {stype} spec {spec_id} (generated by scripts/dat; do not edit)", kf)
    lines += [
        "require parquet",
        "",
        "require icu",
        "",
        "require delta",
        "",
        f"require-env {ENV}",
        "",
        "statement ok",
        "SET TimeZone='UTC'",
        "",
    ]
    for s in setup:
        lines += ["statement ok", s, ""]
    lines.append(f"# spec: {json.dumps({k: v for k, v in spec.items() if k not in ('expected',)}, sort_keys=True)}")
    if "expected" in spec:
        lines.append(f"# expected: {json.dumps(spec['expected'], sort_keys=True)}")
    lines.append("")

    def statement_error(sql: str, expect: str = "") -> list[str]:
        out = ["statement error", sql, "----"]
        if expect:
            out.append(expect)
        return out + [""]

    if kf and kf.mode == "error":
        lines += statement_error(query, kf.expect)
        return Translated(spec_id, stype, "known-failure", kf.reason, "\n".join(lines))

    if "error" in spec:
        code = spec["error"].get("errorCode", "")
        if kf and kf.mode == "succeeds":
            lines += ["statement ok", query, ""]
            return Translated(spec_id, stype, "known-failure", kf.reason, "\n".join(lines))
        lines.append(f"# Spark error class: {code}")
        lines += statement_error(query)
        return Translated(spec_id, stype, "expected-error", code, "\n".join(lines))

    # A read spec with expected rows.
    expected_glob = f"{{{ENV}}}/{workload}/expected/{spec_name}/expected_data/*.parquet"
    try:
        checks = read_checks(spec_id, query, spec, fields, expected_glob, _expected_files(wdir, spec_name),
                             rows_mode=bool(kf and kf.mode == "rows"))
    except Unsupported as e:
        return Translated(spec_id, stype, "unsupported", str(e))
    lines += checks
    return Translated(spec_id, stype, "known-failure" if kf else "run", kf.reason if kf else "", "\n".join(lines))


def read_checks(spec_id: str, query: str, spec: dict, fields: dict, expected_glob: str, files: list,
                rows_mode: bool = False) -> list[str]:
    """The checks of one read spec on `query`: row count, column names and types, rows as a bag diff.

    With rows_mode (a known failure "rows") only the types are checked as usual, and the rows must still differ.
    """
    exp = spec.get("expected") or {}
    rows = int(exp.get("rowCount", 0))
    if rows and not files:
        raise ValueError(f"{spec_id}: rowCount {rows} but no expected_data Parquet")
    label = re.sub(r"[^A-Za-z0-9_]", "_", spec_id.split("/")[-1])
    out = []
    if not rows_mode:
        out += ["query I", f"SELECT count(*) FROM ({query})", "----", str(rows), ""]
    out += _types_check(query, spec, fields, label)
    if not files:
        if rows_mode:
            raise ValueError(f"{spec_id}: known failure mode rows needs expected rows")
        return out
    diff = diff_sql(query, _expected_sql(expected_glob, spec, fields), spec.get("columns") or list(fields), fields)
    if rows_mode:
        return out + ["# known failure: the rows must still differ from the expected ones", "query I",
                      f"SELECT count(*) > 0 FROM ({diff})", "----", "true", ""]
    return out + ["# rows in one side only (none expected)", "query II", diff, "----", ""]


def header(name_prefix: str, spec_id: str, description: str, known: Optional[KnownFailure]) -> list[str]:
    """The file header. `# group:` is the workload (the file's directory), as DuckDB's test formatter wants."""
    lines = [f"# name: {name_prefix}/{spec_id}.test", f"# description: {description}",
             f"# group: [{spec_id.split('/')[0]}]", ""]
    if known:
        lines += [f"# known failure ({known.mode}): {known.reason}", ""]
    return lines


def iter_specs(corpus: str):
    for workload in sorted(os.listdir(corpus)):
        sdir = os.path.join(corpus, workload, "specs")
        if not os.path.isdir(sdir):
            continue
        for spec_file in sorted(os.listdir(sdir)):
            if spec_file.endswith(".json"):
                yield workload, spec_file

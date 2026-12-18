"""Translate DAT write workloads into DuckDB sqllogictest files.

A write workload carries `specs/<name>_write.json`, a list of commits to replay into a fresh table, and the same
read/snapshot specs as any workload. Here the replay runs through duckdb-delta's own write path, into
`{TEMP_DIR}`, and the directory's read specs then run against the table *we* wrote:

    ATTACH '{TEMP_DIR}/dat_w' AS w (TYPE delta)
    CREATE TABLE w.w (...) [PARTITIONED BY (...)] [WITH ('delta.x' = 'y', ...)]     -- create_table
    INSERT INTO w.w BY NAME SELECT ... FROM read_parquet([...])                      -- insert, one commit each
    -- the log: commit files 0 .. n-1; at version 0 the partition columns, each declared property, and the
    --   table feature a property needs
    -- each read spec: count, column types, and the rows as a bag diff, from w.w [AT (VERSION => v)]

Not checked yet from the DAT write contract: file stats and row tracking, and the snapshot specs as a whole. Operations duckdb-delta cannot write (update,
delete, evolve_schema, replace_table, update_properties, low-level commit), and a schema this replay cannot
reproduce exactly (column comments, field metadata, nested NOT NULL), make the whole workload "unsupported";
it is reported, not failed. Timestamp reads are skipped: our commit times are not Spark's.
"""

from __future__ import annotations

import json
import os
import re
from typing import Optional

import translate as t

SUPPORTED_OPS = {"create_table", "insert"}

Unsupported = t.Unsupported
duckdb_type = t.duckdb_type


def _check_nested(delta_type, where: str):
    """Refuse what DuckDB DDL cannot say inside a nested type: field metadata, NOT NULL elements or fields."""
    if not isinstance(delta_type, dict):
        return
    kind = delta_type.get("type")
    if kind == "struct":
        for f in delta_type["fields"]:
            if f.get("metadata"):
                raise Unsupported(f"metadata on nested field {where}.{f['name']}")
            if f.get("nullable") is False:
                raise Unsupported(f"NOT NULL nested field {where}.{f['name']}")
            _check_nested(f["type"], f"{where}.{f['name']}")
    elif kind == "array":
        if delta_type.get("containsNull") is False:
            raise Unsupported(f"array of NOT NULL elements in {where}")
        _check_nested(delta_type["elementType"], where)
    elif kind == "map":
        if delta_type.get("valueContainsNull") is False:
            raise Unsupported(f"map of NOT NULL values in {where}")
        _check_nested(delta_type["keyType"], where)
        _check_nested(delta_type["valueType"], where)


def create_table_sql(table: str, commit: dict) -> str:
    cols = []
    for f in commit["schema"]["fields"]:
        if f.get("metadata"):
            # A column comment or other field metadata would be dropped by CREATE TABLE here.
            raise Unsupported(f"column metadata {sorted(f['metadata'])}")
        _check_nested(f["type"], f["name"])
        col = f"{t._q(f['name'])} {duckdb_type(f['type'])}"
        if f.get("nullable") is False:
            col += " NOT NULL"
        cols.append(col)
    sql = f"CREATE TABLE {table} ({', '.join(cols)})"
    if commit.get("partitionColumns"):
        sql += " PARTITIONED BY (" + ", ".join(t._q(c) for c in commit["partitionColumns"]) + ")"
    if commit.get("properties"):
        sql += " WITH (" + ", ".join(f"{t._lit(k)} = {t._lit(v)}" for k, v in sorted(commit["properties"].items())) + ")"
    return sql


def insert_sql(table: str, fields: dict, files: list[str]) -> str:
    """INSERT the bundled Parquet (Spark's encoding: INT96 timestamps, ...) in the table's own types."""
    src = "read_parquet([" + ", ".join(t._lit(f) for f in files) + "])"
    cols = []
    for name, dtype in fields.items():
        if dtype == "void":
            continue
        fixed = t._fix_expected(t._q(name), dtype)
        cols.append(f"{fixed} AS {t._q(name)}" if fixed is not None else t._q(name))
    return f"INSERT INTO {table} BY NAME SELECT {', '.join(cols)} FROM {src}"


# Table properties a CREATE TABLE may declare, and the table feature each needs. A legacy protocol (no feature
# lists) has the feature from this writer version on.
_PROPERTY_FEATURES = {
    "delta.appendOnly": ("appendOnly", 2),
    "delta.enableChangeDataFeed": ("changeDataFeed", 4),
    "delta.columnMapping.mode": ("columnMapping", 5),
    "delta.enableDeletionVectors": ("deletionVectors", None),
    "delta.enableTypeWidening": ("typeWidening", None),
    "delta.checkpointPolicy": ("v2Checkpoint", None),
}


def _log_checks(rel: str, commits: list) -> list[str]:
    """What the replay wrote to its own log, beyond the rows: the commit files, and from version 0 the
    partition columns, the declared properties and the table features they need.

    DAT compares a replay portably: only the keys the spec declared, and a protocol at least as strong as
    Spark's. Rows alone would not notice a lost PARTITIONED BY or WITH (...).
    """
    log = f"{{TEMP_DIR}}/{rel}/_delta_log"
    v0 = f"read_json_objects('{log}/00000000000000000000.json')"
    create = commits[0]
    names = [f"{v:020d}.json" for v in range(len(commits))]
    out = ["# one commit per operation: versions 0 .. n-1", "query I",
           f"SELECT string_agg(parse_filename(file), ',' ORDER BY file) FROM glob('{log}/*.json')", "----",
           ",".join(names), ""]
    out += ["# partition columns", "query I",
            f"SELECT json_extract(json, '$.metaData.partitionColumns')::VARCHAR FROM {v0} "
            f"WHERE json_exists(json, '$.metaData')", "----",
            json.dumps(create.get("partitionColumns") or [], separators=(",", ":")), ""]
    props = create.get("properties") or {}
    for k, v in sorted(props.items()):
        # Typed comparison inside SQL: a missing key is NULL, so the IS NOT DISTINCT FROM gives false.
        path = t._lit("$.metaData.configuration." + json.dumps(k, ensure_ascii=False))
        out += [f"# declared property {k}", "query I",
                f"SELECT json_extract_string(json, {path}) IS NOT DISTINCT FROM {t._lit(v)} FROM {v0} "
                f"WHERE json_exists(json, '$.metaData')", "----", "true", ""]
        feature = _PROPERTY_FEATURES.get(k)
        if not feature or (k == "delta.checkpointPolicy" and v != "v2") or v.lower() in ("false", "none"):
            continue
        name, legacy = feature
        legacy_ok = f" OR (NOT json_exists(json, '$.protocol.writerFeatures') AND " \
                    f"json_extract(json, '$.protocol.minWriterVersion')::INTEGER >= {legacy})" if legacy else ""
        out += [f"# property {k} needs the table feature {name}", "query I",
                f"SELECT coalesce(list_contains(json_extract_string(json, '$.protocol.writerFeatures[*]'), "
                f"{t._lit(name)}), false){legacy_ok} FROM {v0} WHERE json_exists(json, '$.protocol')",
                "----", "true", ""]
    return out


def translate_write_workload(corpus: str, workload: str, known: Optional[dict] = None,
                             name_prefix: str = "dat") -> t.Translated:
    known = known or {}
    wdir = os.path.join(corpus, workload)
    spec_id = f"{workload}/{workload}_write"
    with open(os.path.join(wdir, "specs", f"{workload}_write.json")) as f:
        spec = json.load(f)
    commits = spec["commits"]
    kf = known.get(spec_id)
    if kf and kf.mode == "skip":
        return t.Translated(spec_id, "write", "skipped", kf.reason)
    if kf and kf.mode == "succeeds":
        raise ValueError(f"known_failures: {spec_id}: mode succeeds does not fit a write workload")
    ops = [c["operation"] for c in commits]
    bad = sorted(set(ops) - SUPPORTED_OPS)
    if bad:
        return t.Translated(spec_id, "write", "unsupported", "operations " + ", ".join(bad))
    if ops[0] != "create_table" or ops.count("create_table") != 1:
        return t.Translated(spec_id, "write", "unsupported", "not a single leading create_table")

    table = "w.w"
    rel = "dat_w"
    try:
        create = create_table_sql(table, commits[0])
    except Unsupported as e:
        return t.Translated(spec_id, "write", "unsupported", str(e))
    fields = {f["name"]: f["type"] for f in commits[0]["schema"]["fields"]}

    lines = t.header(name_prefix, spec_id,
                     f"DAT write workload {workload}: replayed by duckdb-delta, read back (generated by scripts/dat; "
                     f"do not edit)", kf)
    lines += [
        "require parquet", "", "require icu", "", "require json", "", "require delta", "",
        f"require-env {t.ENV}", "",
        "statement ok", "SET TimeZone='UTC'", "",
        "statement ok", f"ATTACH '{{TEMP_DIR}}/{rel}' AS w (TYPE delta)", "",
    ]

    # The replay: one commit per operation.
    steps = [create]
    for i, c in enumerate(commits[1:], start=1):
        files = [f"{{{t.ENV}}}/{workload}/{p}" for p in c.get("dataFiles", [])]
        if not files:
            return t.Translated(spec_id, "write", "unsupported", f"commit {i}: insert without data files")
        steps.append(insert_sql(table, fields, files))
    for i, sql in enumerate(steps):
        lines.append(f"# commit {i}: {commits[i]['operation']}")
        if kf and kf.mode == "error" and i == len(steps) - 1:
            lines += ["statement error", sql, "----", kf.expect, ""]
            return t.Translated(spec_id, "write", "known-failure", kf.reason, "\n".join(lines))
        lines += ["statement ok", sql, ""]
    lines += _log_checks(rel, commits)

    # Read specs of the directory, against our table.
    reads = 0
    rows_mode = bool(kf and kf.mode == "rows")
    diffs = []
    for spec_file in sorted(os.listdir(os.path.join(wdir, "specs"))):
        with open(os.path.join(wdir, "specs", spec_file)) as f:
            rs = json.load(f)
        if rs.get("type") != "read" or "error" in rs or "timestamp" in rs:
            continue
        name = spec_file[:-5]
        src = table if "version" not in rs else f"{table} AT (VERSION => {int(rs['version'])})"
        cols = rs.get("columns")
        proj = ", ".join(t._q(c) for c in cols) if cols else "*"
        query = f"SELECT {proj} FROM {src}"
        glob = f"{{{t.ENV}}}/{workload}/expected/{name}/expected_data/*.parquet"
        try:
            if rs.get("predicate"):
                query += f" WHERE {t.spark_predicate_to_duckdb(rs['predicate'], fields)}"
            checks = t.read_checks(f"{workload}/{name}", query, rs, fields, glob, t._expected_files(wdir, name))
        except Unsupported as e:
            return t.Translated(spec_id, "write", "unsupported", f"read spec {name}: {e}")
        lines.append(f"# read spec {name}: {json.dumps({k: v for k, v in rs.items() if k != 'expected'}, sort_keys=True)}")
        if rows_mode:
            # Keep the types checks; the counts and row diffs of all read specs go into one "still differs".
            lines += t._types_check(query, rs, fields, re.sub(r"[^A-Za-z0-9_]", "_", name))
            if t._expected_files(wdir, name):
                diffs.append(t.diff_sql(query, t._expected_sql(glob, rs, fields), cols or list(fields), fields))
        else:
            lines += checks
        reads += 1
    if rows_mode:
        if not diffs:
            raise ValueError(f"{spec_id}: known failure mode rows needs expected rows")
        total = " + ".join(f"(SELECT count(*) FROM ({d}))" for d in diffs)
        lines += ["# known failure: the rows read back must still differ", "query I", f"SELECT {total} > 0",
                  "----", "true", ""]
    disp = "known-failure" if kf else "run"
    return t.Translated(spec_id, "write", disp, f"{len(commits)} commits, {reads} read specs", "\n".join(lines))

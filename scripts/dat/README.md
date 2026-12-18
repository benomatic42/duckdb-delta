# Delta Acceptance Tests (DAT) for duckdb-delta

[DAT](https://github.com/delta-incubator/dat) publishes a corpus of Delta tables with specs (JSON) and
the results Spark got for them (Parquet). This directory turns each spec into one sqllogictest file.

| file | what |
| - | - |
| `corpus.json` | the pinned corpus: release, asset, sha256 |
| `translate.py` | a read or error spec -> `.test` text; no dependencies beyond the standard library |
| `write.py` | a write workload -> `.test` text: replay into a fresh table, then read back |
| `dat_tests.py` | `fetch` (download, verify, unpack) and `generate` (one `.test` per spec, plus `manifest.tsv`) |
| `known_failures.tsv` | specs duckdb-delta fails today, and how |
| `test_translate.py` | unit tests: `python3 -m unittest discover -s scripts/dat` (`make dat_tests` runs them) |

```sh
make test_release     # fetches the corpus once, regenerates test/sql/dat/generated/, runs everything
make dat_tests        # only fetch and generate
# or only these:
DAT_WORKLOADS_PATH=$PWD/build/dat/v0.0.8 build/release/test/unittest 'test/sql/dat/generated/*'
```

A `DAT_WORKLOADS_PATH` set by the caller names a corpus to use instead of the pinned one (for example one
generated locally with DAT's `workload-generator`), and nothing is fetched. `SKIP_TESTS=1` skips it all.

What a spec becomes:

- `read`: the scan (`delta_scan(path, version := v)`, or `ATTACH ... AT (TIMESTAMP => ...)`) with the
  spec's projection and predicate. The test checks the row count, the column names and types against the
  Delta schema at that version, and the rows against the expected Parquet as a bag (`EXCEPT ALL` both ways;
  a map compares by its entries in any order). The predicate is Spark SQL; `translate.py` rewrites the
  constructs DuckDB spells differently, outside string literals, and reports a predicate it cannot
  translate as unsupported. The expected side is reshaped where Spark's files differ from the Delta
  schema: INT96 timestamps, intervals as integers, VOID columns left out.
- `read`/`snapshot` with `error`: `statement error` (any error; Spark's error class is in a comment).
- `write`, when it holds only `create_table` and `insert`: `CREATE TABLE` from the structured schema,
  one `INSERT` per commit from the bundled Parquet. The test checks the log it wrote (commit files
  `0 .. n-1`; at version 0 the partition columns, each declared property, and the table feature a property
  needs), then runs the directory's read specs against the table duckdb-delta wrote. File stats and row
  tracking are not checked yet. Other operations, and a schema
  this replay cannot reproduce exactly (column comments, field metadata, nested NOT NULL), are
  "unsupported" in `manifest.tsv`.
- `snapshot` with `expected`, `cdf`, `checkpoint`, `crc`: not generated yet ("unsupported").

`known_failures.tsv` modes: `error` (the query must fail with the given text), `succeeds` (an error spec
whose invalid table duckdb-delta reads), `rows` (the rows must still differ from Spark's), `skip` (not
run; give the reason). All but `skip` still run, so a fix turns the test red until its line goes.

A generated file is self-contained, so a failing one is its own reproduction: run it with
`unittest`, or copy it next to a fix. To move to a new release, update `corpus.json`, regenerate, run,
and update `known_failures.tsv`.

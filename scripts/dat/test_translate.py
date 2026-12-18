"""Unit tests for the DAT translator: python3 -m unittest discover -s scripts/dat"""

import unittest

import translate as t


class PredicateTest(unittest.TestCase):
    def check(self, spark, duck, fields=None):
        self.assertEqual(t.spark_predicate_to_duckdb(spark, fields), duck)

    def test_identifiers_and_operators(self):
        self.check("`c d` = 10", '"c d" = 10')
        self.check("a <=> 1", "a  IS NOT DISTINCT FROM  1")

    def test_literals_and_casts(self):
        self.check("ts >= TIMESTAMP_NTZ'2024-06-01 00:00:00'", "ts >= TIMESTAMP'2024-06-01 00:00:00'")
        self.check("CAST(a AS BYTE) = 1", "CAST(a AS TINYINT) = 1")

    def test_functions(self):
        self.check("datediff(d, DATE'2024-01-01') > 100", "datediff('day', DATE'2024-01-01', d) > 100")
        self.check("trunc(d, 'MONTH') = DATE'2024-03-01'", "CAST(date_trunc('MONTH', d) AS DATE) = DATE'2024-03-01'")
        self.check("size(tags) > 2", "len(tags) > 2")

    def test_literals_are_not_rewritten(self):
        self.check("s = '`id`' AND a <=> 1", "s = '`id`' AND a  IS NOT DISTINCT FROM  1")
        self.check("s = 'size(' OR s = 'AS STRING'", "s = 'size(' OR s = 'AS STRING'")
        self.check("name = 'it''s'", "name = 'it''s'")

    def test_nested_calls(self):
        self.check("datediff(date_add(d, 1), d) = 1",
                   "datediff('day', d, CAST((d) + to_days(CAST(1 AS INTEGER)) AS DATE)) = 1")

    def test_untranslatable_is_refused(self):
        for p in ['s = "x"', "s = 'open", "s = 'a\\'b'"]:
            with self.assertRaises(t.Unsupported):
                t.spark_predicate_to_duckdb(p)

    def test_like_on_non_string_casts(self):
        self.check("a LIKE 'x%'", "CAST(a AS VARCHAR) LIKE 'x%'", {"a": "long"})
        self.check("s LIKE 'x%'", "s LIKE 'x%'", {"s": "string"})


class ExpectedShapeTest(unittest.TestCase):
    def test_plain_types_need_nothing(self):
        self.assertIsNone(t._fix_expected('"a"', "integer"))

    def test_timestamp_and_interval(self):
        self.assertEqual(t._fix_expected('"ts"', "timestamp"), 'CAST("ts" AS TIMESTAMPTZ)')
        self.assertEqual(t._fix_expected('"p"', "interval year to month"),
                         'CAST(to_months("p") AS INTERVAL_YEAR_MONTH)')

    def test_void_inside_struct_is_rebuilt(self):
        st = {"type": "struct", "fields": [{"name": "label", "type": "string"}, {"name": "v", "type": "void"}]}
        self.assertEqual(t._fix_expected('"info"', st),
                         'CASE WHEN "info" IS NULL THEN NULL ELSE struct_pack("label" := "info"."label", "v" := NULL) END')


class TypesTest(unittest.TestCase):
    def test_read_types(self):
        self.assertEqual(t.duckdb_type("timestamp", read=True), "TIMESTAMPTZ")
        self.assertEqual(t.duckdb_type("interval day to second", read=True), "INTERVAL_DAY_TIME")
        self.assertEqual(t.duckdb_type({"type": "array", "elementType": "decimal(10,2)"}), "DECIMAL(10, 2)[]")

    def test_types_check(self):
        with self.assertRaises(t.Unsupported):
            t._types_check("SELECT 1", {"columns": ["x"]}, {"a": "integer"}, "l")
        self.assertEqual(t._types_check("SELECT 1", {}, {}, "l"), [])
        st = {"type": "struct", "fields": [{"name": "a", "type": "integer"}, {"name": "v", "type": "void"}]}
        check = "\n".join(t._types_check("SELECT 1", {}, {"s": st}, "l"))
        self.assertIn('struct_pack("a" := CAST(NULL AS INTEGER), "v" := NULL) AS "s"', check)
        check = "\n".join(t._types_check("SELECT 1", {}, {"c": "char(5)", "a": "integer"}, "l"))
        self.assertIn("WHEN column_name IN ('c') THEN '?'", check)


class DiffTest(unittest.TestCase):
    def test_maps_compare_by_sorted_entries(self):
        m = {"type": "map", "keyType": "string", "valueType": "integer"}
        sql = t.diff_sql("A", "E", ["m"], {"m": m})
        self.assertIn('list_sort(list_transform(map_entries("m"), lambda e: struct_pack(key := e.key, value := e.value)))', sql)
        self.assertIn("EXCEPT ALL", sql)


class KnownFailuresTest(unittest.TestCase):
    def load(self, text):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".tsv", delete=False) as f:
            f.write(text)
        return t.load_known_failures(f.name)

    def test_modes(self):
        kf = self.load('# comment\na/b\terror\tboom\twhy\nc/d\trows\t\twhy "quoted"\n')
        self.assertEqual(kf["a/b"].expect, "boom")
        self.assertEqual(kf["c/d"].reason, 'why "quoted"')

    def test_refused(self):
        for bad in ["a/b\tmaybe\t\t\n", "a/b\terror\t\twhy\n", "a/b\trows\t\tx\na/b\trows\t\ty\n"]:
            with self.assertRaises(ValueError):
                self.load(bad)


class FetchTest(unittest.TestCase):
    def test_workload_of_release_names(self):
        import dat_tests
        self.assertEqual(dat_tests._workload_of("./reads_basic/specs/x.json"), "reads_basic")
        self.assertEqual(dat_tests._workload_of("reads_basic/delta"), "reads_basic")
        self.assertEqual(dat_tests._workload_of("./"), "")


class WriteTest(unittest.TestCase):
    def test_create_table(self):
        import write
        c = {"schema": {"type": "struct", "fields": [
                {"name": "id", "type": "integer", "nullable": False, "metadata": {}},
                {"name": "p", "type": "string", "nullable": True, "metadata": {}}]},
             "partitionColumns": ["p"], "properties": {"delta.appendOnly": "true"}}
        self.assertEqual(write.create_table_sql("w.w", c),
                         """CREATE TABLE w.w ("id" INTEGER NOT NULL, "p" VARCHAR) PARTITIONED BY ("p") """
                         """WITH ('delta.appendOnly' = 'true')""")

    def test_what_create_table_cannot_say_is_unsupported(self):
        import write
        comment = {"schema": {"type": "struct", "fields": [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {"comment": "x"}}]}}
        nested = {"schema": {"type": "struct", "fields": [{"name": "s", "nullable": True, "metadata": {}, "type": {
            "type": "struct", "fields": [{"name": "a", "type": "integer", "nullable": False, "metadata": {}}]}}]}}
        for c in (comment, nested):
            with self.assertRaises(t.Unsupported):
                write.create_table_sql("w.w", c)

    def test_log_checks(self):
        import write
        checks = "\n".join(write._log_checks("dat_w", [
            {"operation": "create_table", "partitionColumns": ["p"], "properties": {"delta.columnMapping.mode": "name"}},
            {"operation": "insert"}]))
        self.assertIn("00000000000000000000.json,00000000000000000001.json", checks)
        self.assertIn('["p"]', checks)
        self.assertIn("'columnMapping'", checks)

    def test_property_checks_are_typed_and_escaped(self):
        import write
        checks = "\n".join(write._log_checks("dat_w", [
            {"operation": "create_table", "properties": {"user.owner's note": "", "k": "NULL"}}]))
        self.assertIn("""'$.metaData.configuration."user.owner''s note"') IS NOT DISTINCT FROM ''""", checks)
        self.assertIn("IS NOT DISTINCT FROM 'NULL'", checks)
        # DuckDB's JSON path does not decode \\u escapes: a non-ASCII key must stay literal.
        checks = "\n".join(write._log_checks("dat_w", [{"operation": "create_table", "properties": {"user.café": "x"}}]))
        self.assertIn('configuration."user.café"', checks)


if __name__ == "__main__":
    unittest.main()

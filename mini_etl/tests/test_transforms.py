from datetime import date
import unittest

from mini_etl.transforms import (
    add_constants, cast_date, clean_string, deduplicate, evaluate, explode, filter_rows,
    lookup, pad, replace_text, select_rename, slice_rows,
)


class TransformTests(unittest.TestCase):
    def test_safe_formula(self):
        self.assertEqual(evaluate("concat(right(text(year, '04d'), 2), code)", {"year": 2024, "code": "00001234"}), "2400001234")
        with self.assertRaises(ValueError):
            evaluate("__import__('os').system('true')", {})

    def test_pad_slice_and_select_rename(self):
        rows = pad([{"id": 1234, "name": "A"}], {"field": "id", "width": 8, "char": "0", "side": "left"})
        rows = slice_rows(rows, {"field": "id", "outputs": {"prefix": {"start": 0, "end": 2}}})
        rows = select_rename(rows, {"rename": {"name": "label"}, "select": ["id", "prefix", "label"]})
        self.assertEqual(rows, [{"id": "00001234", "prefix": "00", "label": "A"}])

    def test_date_cast_routes_invalid_rows(self):
        good, rejected = cast_date(
            [{"birthday": "2024-02-29"}, {"birthday": "2023-02-29"}],
            {"field": "birthday", "format": "yyyy-MM-dd"}, "fixture",
        )
        self.assertEqual(good[0]["birthday"], date(2024, 2, 29))
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["source_name"], "fixture")

    def test_filter_and_deduplicate(self):
        clean, rejected = filter_rows(
            [{"key": "a", "score": 1}, {"key": "b", "score": 0}],
            {"condition": "score > 0", "reject": {"source_name": "fixture", "raw_data": "$key", "reason": "not positive"}},
        )
        self.assertEqual(len(clean), 1)
        self.assertEqual(rejected[0]["raw_data"], "b")
        unique = deduplicate(
            [{"id": "x", "rank": 1}, {"id": "x", "rank": 2}],
            {"keys": ["id"], "sort": [{"field": "rank", "order": "desc"}]},
        )
        self.assertEqual(unique, [{"id": "x", "rank": 2}])

    def test_constants_and_string_cleanup(self):
        rows = add_constants([{"name": "  ada "}], {"values": {"team": "etl"}})
        result = clean_string(rows, {"fields": {"name": {"trim": True, "case": "upper"}}})
        self.assertEqual(result, [{"name": "ADA", "team": "etl"}])

    def test_replace_text_decimal_comma(self):
        rows = replace_text([{"grade": "12,5"}], {"fields": {"grade": {"decimal_comma": True}}})
        self.assertEqual(rows[0]["grade"], "12.5")
        self.assertEqual(evaluate("value(grade)", rows[0]), 12.5)

    def test_explode_nested_arrays_and_composite_lookup(self):
        flattened = explode(
            [{"enseignants_modules": [{"teacher_code": "T1", "modules": [
                {"module_code": "M1"}, {"module_code": "M2"}]}]}],
            {"path": "enseignants_modules[].modules[]"},
        )
        self.assertEqual([(row["teacher_code"], row["module_code"]) for row in flattened], [("T1", "M1"), ("T1", "M2")])
        accepted, rejected = lookup(
            [{"year": "2024-2025", "semester": "S1"}, {"year": "2025-2026", "semester": "S2"}],
            {"input_keys": ["year", "semester"], "lookup_keys": ["academic_year", "semester"],
             "output_key": "term_key", "value_column": "term_key",
             "rows": [{"academic_year": "2024-2025", "semester": "S1", "term_key": 7}]},
        )
        self.assertEqual(accepted, [{"year": "2024-2025", "semester": "S1", "term_key": 7}])
        self.assertEqual(len(rejected), 1)


if __name__ == "__main__":
    unittest.main()

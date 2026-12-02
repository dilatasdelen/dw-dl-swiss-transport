"""Local conversion/manifest checks; no AWS, Spark or database connection."""

from pathlib import Path as _RepoPath
import sys as _repo_sys

_repo_sys.path.insert(
    0, str(_RepoPath(__file__).resolve().parents[2] / "src" / "processing" / "database")
)

import unittest
from datetime import datetime, timezone
from glue_load_small_summaries_v2 import (
    convert_value,
    values_equal,
    MANIFEST,
    DATASETS,
    MAX_ROWS,
)


class LoaderChecks(unittest.TestCase):
    def test_manifest_excludes_large_outputs(self):
        self.assertEqual(set(DATASETS), set(MANIFEST["outputs"]))
        self.assertEqual(sum(v["rows"] for v in MANIFEST["outputs"].values()), 118572)
        self.assertLess(118572, MAX_ROWS)
        for value in MANIFEST["outputs"].values():
            self.assertTrue(
                value["path"].startswith("s3://datavault-v2/gold/analysis_integration/")
            )
            self.assertIn("/attempt=", value["path"])
            self.assertTrue(value["group_key"])

    def test_lossy_integer_and_overflow_rejected(self):
        for value, kind in [
            (2.5, "int8"),
            (2**63, "int8"),
            (2**31, "int4"),
            (True, "int8"),
        ]:
            with self.assertRaises(ValueError):
                convert_value(value, kind)
        self.assertEqual(convert_value(2**53 + 1, "int8"), 2**53 + 1)

    def test_timestamp_offsets_preserve_instant(self):
        self.assertEqual(
            convert_value("2026-11-30T22:00:00+01:00", "timestamptz"),
            datetime(2026, 11, 30, 21, tzinfo=timezone.utc),
        )
        with self.assertRaises(ValueError):
            convert_value("2026-11-30T22:00:00", "timestamptz")

    def test_null_and_nonfinite_metrics(self):
        self.assertIsNone(convert_value(None, "float8"))
        for value in [float("nan"), float("inf"), -float("inf")]:
            with self.assertRaises(ValueError):
                convert_value(value, "float8")
        self.assertFalse(values_equal(None, 0, "int8"))
        self.assertTrue(values_equal(0.1, 0.1 + 1e-14, "float8"))
        self.assertFalse(values_equal(0.1, 0.11, "float8"))


class BulkTransferChecks(unittest.TestCase):
    def test_csv_preserves_null_empty_quotes_newlines_and_unicode(self):
        from glue_load_small_summaries_v2 import copy_csv_chunks

        row = {
            "null": None,
            "empty": "",
            "literal": "\\N",
            "text": 'Zürich,"Stop"\nnext',
            "flag": False,
            "number": 2**53 + 1,
        }
        encoded = "".join(copy_csv_chunks([row], list(row)))
        self.assertEqual(
            encoded, ',"","\\N","Zürich,""Stop""\nnext","false","9007199254740993"\n'
        )

    def test_chunks_do_not_split_a_csv_record(self):
        from glue_load_small_summaries_v2 import copy_csv_chunks

        chunks = list(
            copy_csv_chunks([{"value": "a\nb"}, {"value": "c"}], ["value"], max_chars=5)
        )
        self.assertEqual(chunks, ['"a\nb"\n', '"c"\n'])
        with self.assertRaises(ValueError):
            list(copy_csv_chunks([{"value": "\x00"}], ["value"]))

    def test_bulk_verification_detects_changed_missing_duplicate_and_null_keys(self):
        import csv
        import io
        import json
        from datetime import date
        from glue_load_small_summaries_v2 import verify_json_csv

        columns = [
            ("key", "text"),
            ("count", "int8"),
            ("rate", "float8"),
            ("day", "date"),
            ("created", "timestamptz"),
            ("label", "text"),
        ]
        source = {
            "key": None,
            "count": 2**53 + 1,
            "rate": 0.125,
            "day": date(2026, 11, 30),
            "created": datetime(2026, 11, 30, 21, tzinfo=timezone.utc),
            "label": 'Zürich,"Stop"\n\\N',
        }
        expected = {(None,): source}

        def payload(rows):
            out = io.StringIO(newline="")
            writer = csv.writer(out)
            for row in rows:
                writer.writerow(
                    [json.dumps(row, default=lambda value: value.isoformat())]
                )
            return out.getvalue()

        self.assertEqual(
            verify_json_csv(payload([source]), columns, expected, ["key"]), 1
        )
        for rows in [
            [],
            [source, source],
            [{**source, "count": 2**53 + 2}],
            [{**source, "key": ""}],
            [{**source, "rate": 0.5}],
        ]:
            with self.assertRaises(ValueError):
                verify_json_csv(payload(rows), columns, expected, ["key"])


if __name__ == "__main__":
    unittest.main()

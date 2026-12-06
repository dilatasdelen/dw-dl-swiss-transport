from pathlib import Path as _RepoPath
import sys as _repo_sys

_repo_sys.path.insert(
    0, str(_RepoPath(__file__).resolve().parents[2] / "src" / "processing" / "database")
)

import csv
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from glue_load_persistence_bucket_v2 import CONFIG, VerificationLedger, json_default


class FullBucketChecks(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.columns = [
            ("key", "text"),
            ("n", "int8"),
            ("label", "text"),
            ("rate", "float8"),
            ("day", "date"),
            ("created", "timestamptz"),
            ("flag", "bool"),
        ]
        self.row = {
            "key": None,
            "n": 2**53 + 1,
            "label": 'Zürich,"Stop"\n\\N',
            "rate": 0.125,
            "day": date(2026, 12, 1),
            "created": datetime(2026, 12, 1, 14, tzinfo=timezone.utc),
            "flag": None,
        }
        self.ledger = VerificationLedger(
            Path(self.directory.name) / "ledger.sqlite", self.columns, ["key"]
        )
        self.ledger.add(self.row)

    def tearDown(self):
        self.ledger.close()
        self.directory.cleanup()

    def payload(self, rows):
        path = Path(self.directory.name) / "verify.csv"
        with path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            for row in rows:
                writer.writerow(
                    [json.dumps(row, default=json_default, ensure_ascii=False)]
                )
        return path

    def test_all_values_can_be_verified_repeatedly(self):
        path = self.payload([self.row])
        self.assertEqual(self.ledger.verify_csv(path), 1)
        self.assertEqual(self.ledger.verify_csv(path), 1)

    def test_changed_missing_duplicate_and_null_key_mismatch_rejected(self):
        for rows in [
            [],
            [self.row, self.row],
            [{**self.row, "key": ""}],
            [{**self.row, "n": 2**53 + 2}],
            [{**self.row, "rate": 0.5}],
            [{**self.row, "flag": False}],
        ]:
            with self.assertRaises(ValueError):
                self.ledger.verify_csv(self.payload(rows))

    def test_duplicate_source_rejected(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.ledger.add(self.row)

    def test_pinned_scope_and_bucket_hash_keys(self):
        self.assertEqual(len(CONFIG["paths"]), 32)
        self.assertEqual(CONFIG["full_rows"], 17174568)
        self.assertNotIn("weather_scope", CONFIG["hash_keys"])
        self.assertNotIn("bucket_id", CONFIG["hash_keys"])
        self.assertIn("weather_scope", CONFIG["grain_keys"])
        self.assertTrue(set(CONFIG["grain_keys"]).issubset(dict(CONFIG["columns"])))
        self.assertFalse(
            set(CONFIG["excluded_columns"]).intersection(dict(CONFIG["columns"]))
        )
        for bucket, path in enumerate(CONFIG["paths"]):
            self.assertIn(f"/bucket_{bucket:02d}/", path)

    def test_reserved_glue_runtime_argument(self):
        from glue_load_persistence_bucket_v2 import optional_runtime_argument

        self.assertEqual(
            optional_runtime_argument(
                ["job.py", "--JOB_RUN_ID", "jr_123"], "JOB_RUN_ID"
            ),
            "jr_123",
        )
        self.assertEqual(
            optional_runtime_argument(["job.py", "--JOB_RUN_ID=jr_123"], "JOB_RUN_ID"),
            "jr_123",
        )
        self.assertIsNone(optional_runtime_argument(["job.py"], "JOB_RUN_ID"))
        self.assertIsNone(
            optional_runtime_argument(
                ["job.py", "--JOB_RUN_ID", "--BUCKET_ID", "0"], "JOB_RUN_ID"
            )
        )


if __name__ == "__main__":
    unittest.main()

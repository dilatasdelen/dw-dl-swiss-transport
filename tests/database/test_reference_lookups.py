from pathlib import Path as _RepoPath
import sys as _repo_sys

_repo_sys.path.insert(
    0, str(_RepoPath(__file__).resolve().parents[2] / "src" / "processing" / "database")
)

import hashlib
import io
import sqlite3
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch
import glue_load_reference_lookups as loader


class SourceS3:
    def __init__(self, body):
        self.body = body
        self.etag = '"pin"'

    def head_object(self, **kwargs):
        return {"ETag": self.etag, "ContentLength": len(self.body)}

    def get_object(self, **kwargs):
        if kwargs["IfMatch"] != self.etag:
            raise ValueError("Source changed")
        if "Range" in kwargs:
            start, end = map(int, kwargs["Range"].split("=")[1].split("-"))
            return {"Body": io.BytesIO(self.body[start : end + 1])}
        return {"Body": io.BytesIO(self.body)}

    def pin(self):
        return {
            "bucket": "bucket",
            "key": "reference",
            "etag": self.etag,
            "bytes": len(self.body),
            "version_id": None,
            "sha256": hashlib.sha256(self.body).hexdigest(),
        }


class ReferenceLookupChecks(unittest.TestCase):
    def test_pinned_scope_totals_and_usable_grains(self):
        self.assertEqual(len(loader.MANIFEST["versions"]), 6)
        self.assertEqual(
            sum(x["rows"] for x in loader.MANIFEST["stations"].values()), 630343
        )
        self.assertEqual(
            sum(x["rows"] for x in loader.MANIFEST["routes"].values()), 31129
        )
        for version in loader.MANIFEST["versions"]:
            for kind in ("stations", "routes"):
                item = loader.MANIFEST[kind][version]
                self.assertIn("feed_version=" + version + "/", item["source"]["key"])
                self.assertTrue(item["source"]["etag"])
        self.assertEqual(
            loader.TABLES["station_lookup"]["keys"],
            ["reference_feed_version", "stop_id"],
        )
        self.assertEqual(
            loader.TABLES["gtfs_route_lookup"]["keys"],
            ["reference_feed_version", "route_id"],
        )

    def test_range_route_read_preserves_ids_and_blank_labels(self):
        buffer = io.BytesIO()
        headers = loader.MANIFEST["routes"]["20261104"]["headers"]
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(
                "routes.txt", ",".join(headers) + "\n001,07,S1,,,109\n002,08,S2,,,109\n"
            )
        s3 = SourceS3(buffer.getvalue())
        manifest = {
            "versions": ["20261104"],
            "routes": {
                "20261104": {
                    "source": s3.pin(),
                    "rows": 2,
                    "zip_member": "routes.txt",
                    "headers": headers,
                }
            },
        }
        with patch.object(loader, "MANIFEST", manifest):
            rows = list(loader.route_rows(s3))
        self.assertEqual(rows[0]["route_id"], "001")
        self.assertEqual(rows[0]["agency_id"], "07")
        self.assertEqual(rows[0]["route_long_name"], "")
        self.assertEqual(rows[0]["reference_feed_version"], "20261104")

    def test_modified_source_and_wrong_sha_rejected(self):
        s3 = SourceS3(b"parquet fixture")
        pin = s3.pin()
        s3.etag = '"changed"'
        with self.assertRaises(ValueError):
            loader.check_pin(s3, pin, verify_sha=True)
        s3.etag = pin["etag"]
        pin["sha256"] = "bad"
        with self.assertRaises(ValueError):
            loader.check_pin(s3, pin, verify_sha=True)

    def test_station_source_version_alias_and_checks(self):
        raw = {
            ("feed_version" if column == "reference_feed_version" else column): None
            for column, _ in loader.TABLES["station_lookup"]["columns"]
        }
        raw.update(feed_version="20261104", stop_id="001", stop_name="Stop")

        class Row:
            def asDict(self):
                return dict(raw)

        class Frame:
            columns = list(raw)

            def toLocalIterator(self, **kwargs):
                return iter([Row()])

        class Read:
            def parquet(self, path):
                return Frame()

        class Spark:
            read = Read()

        s3 = SourceS3(b"parquet fixture")
        manifest = {
            "versions": ["20261104"],
            "stations": {"20261104": {"source": s3.pin(), "rows": 1}},
        }
        with patch.object(loader, "MANIFEST", manifest):
            rows = list(loader.station_rows(Spark(), s3))
            self.assertEqual(rows[0]["reference_feed_version"], "20261104")
            self.assertNotIn("feed_version", rows[0])
            raw["feed_version"] = "20261107"
            with self.assertRaises(ValueError):
                list(loader.station_rows(Spark(), s3))

    def test_unique_keys_remain_versioned(self):
        columns = loader.TABLES["gtfs_route_lookup"]["columns"]
        keys = loader.TABLES["gtfs_route_lookup"]["keys"]
        with tempfile.TemporaryDirectory() as directory:
            ledger = loader.VerificationLedger(
                Path(directory) / "ledger", columns, keys
            )
            row = {column: "" for column, _ in columns}
            row.update(reference_feed_version="20261104", route_id="001")
            ledger.add(row)
            ledger.add({**row, "reference_feed_version": "20261107"})
            with self.assertRaises(sqlite3.IntegrityError):
                ledger.add(row)
            ledger.close()


if __name__ == "__main__":
    unittest.main()

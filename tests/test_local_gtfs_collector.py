"""Exercise the local collector without HTTP, credentials, dotenv or AWS."""

import importlib.util
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]


def load_collector(http):
    spec = importlib.util.spec_from_file_location(
        "local_collector_under_test", ROOT / "src/ingestion/gtfs_rt_ingest.py"
    )
    module = importlib.util.module_from_spec(spec)
    with patch.dict(
        sys.modules,
        {
            "requests": http,
            "dotenv": SimpleNamespace(load_dotenv=lambda: None),
        },
    ):
        spec.loader.exec_module(module)
    return module


class LocalCollectorTests(unittest.TestCase):
    def test_missing_token_does_not_make_a_request_or_create_output(self):
        http = SimpleNamespace(get=Mock())
        collector = load_collector(http)
        with tempfile.TemporaryDirectory() as folder:
            destination = Path(folder) / "not-created"
            with patch.dict(os.environ, {}, clear=True):
                with self.assertRaisesRegex(RuntimeError, "GTFS_RT_API_KEY"):
                    collector.fetch_gtfs_rt(destination)
            self.assertFalse(destination.exists())
        http.get.assert_not_called()

    def test_token_is_resolved_at_call_time_and_request_has_a_timeout(self):
        response = Mock(content=b"protobuf fixture")
        http = SimpleNamespace(get=Mock(return_value=response))
        collector = load_collector(http)
        with tempfile.TemporaryDirectory() as folder:
            with patch.dict(os.environ, {"GTFS_RT_API_KEY": "test-token"}):
                result = collector.fetch_gtfs_rt(folder)
            self.assertEqual(Path(result).read_bytes(), b"protobuf fixture")
        response.raise_for_status.assert_called_once_with()
        self.assertEqual(http.get.call_args.kwargs["timeout"], 45)
        self.assertEqual(
            http.get.call_args.kwargs["headers"], {"Authorization": "Bearer test-token"}
        )

    def test_failed_http_response_is_not_written(self):
        response = Mock()
        response.raise_for_status.side_effect = RuntimeError("HTTP failure")
        collector = load_collector(SimpleNamespace(get=Mock(return_value=response)))
        with tempfile.TemporaryDirectory() as folder:
            destination = Path(folder) / "not-created"
            with patch.dict(os.environ, {"GTFS_RT_API_KEY": "test-token"}):
                with self.assertRaisesRegex(RuntimeError, "HTTP failure"):
                    collector.fetch_gtfs_rt(destination)
            self.assertFalse(destination.exists())


if __name__ == "__main__":
    unittest.main()

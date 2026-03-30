import pytest
from unittest.mock import MagicMock, patch, call
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from loaders.minio_loader import MinIOLoader
from datetime import datetime


SAMPLE_DATA = [
    {"title": "Book A", "price": 9.99, "rating": 4, "source": "test"},
    {"title": "Book B", "price": 14.50, "rating": 3, "source": "test"},
]


class TestObjectKeyBuilder:
    def setup_method(self):
        self.loader = MinIOLoader(
            endpoint="localhost:9000",
            access_key="test", secret_key="test"
        )

    def test_key_contains_source(self):
        key = self.loader._build_object_key("books_toscrape", "bronze", "json",
                                             ts=datetime(2024, 1, 15, 14, 30, 22))
        assert "books_toscrape" in key

    def test_key_contains_date_parts(self):
        key = self.loader._build_object_key("test_src", "bronze", "json",
                                             ts=datetime(2024, 6, 20, 10, 0, 0))
        assert "2024" in key
        assert "06" in key
        assert "20" in key

    def test_key_contains_extension(self):
        key_json    = self.loader._build_object_key("src", "bronze", "json")
        key_parquet = self.loader._build_object_key("src", "silver", "parquet")
        assert key_json.endswith(".json")
        assert key_parquet.endswith(".parquet")

    def test_different_timestamps_give_different_keys(self):
        key1 = self.loader._build_object_key("src", "bronze", "json",
                                              ts=datetime(2024, 1, 1, 10, 0, 0))
        key2 = self.loader._build_object_key("src", "bronze", "json",
                                              ts=datetime(2024, 1, 1, 11, 0, 0))
        assert key1 != key2


class TestMinIOLoaderUpload:

    @patch("loaders.minio_loader.MinIOLoader.client", new_callable=lambda: property(
        lambda self: self._mock_client if hasattr(self, "_mock_client") else None
    ))
    def test_ensure_bucket_creates_if_missing(self):
        loader = MinIOLoader(endpoint="localhost:9000", access_key="a", secret_key="b")
        mock_client = MagicMock()
        mock_client.bucket_exists.return_value = False
        loader._client = mock_client

        loader.ensure_bucket("test-bucket")
        mock_client.make_bucket.assert_called_once_with("test-bucket")

    def test_ensure_bucket_skips_if_exists(self):
        loader = MinIOLoader(endpoint="localhost:9000", access_key="a", secret_key="b")
        mock_client = MagicMock()
        mock_client.bucket_exists.return_value = True
        loader._client = mock_client

        loader.ensure_bucket("existing-bucket")
        mock_client.make_bucket.assert_not_called()

    def test_upload_json_calls_put_object(self):
        loader = MinIOLoader(endpoint="localhost:9000", access_key="a", secret_key="b")
        mock_client = MagicMock()
        mock_client.bucket_exists.return_value = True
        loader._client = mock_client

        path = loader.upload_json(SAMPLE_DATA, source="test_src", bucket="bronze")

        assert mock_client.put_object.called
        call_args = mock_client.put_object.call_args
        assert call_args.kwargs["bucket_name"] == "bronze"
        assert "test_src" in call_args.kwargs["object_name"]
        assert call_args.kwargs["content_type"] == "application/json"
        assert path.startswith("s3://bronze/")

    def test_upload_json_returns_s3_path(self):
        loader = MinIOLoader(endpoint="localhost:9000", access_key="a", secret_key="b")
        mock_client = MagicMock()
        mock_client.bucket_exists.return_value = True
        loader._client = mock_client

        path = loader.upload_json(SAMPLE_DATA, source="books", bucket="bronze")
        assert path.startswith("s3://")
        assert "bronze" in path
        assert "books" in path

    def test_upload_empty_list(self):
        loader = MinIOLoader(endpoint="localhost:9000", access_key="a", secret_key="b")
        mock_client = MagicMock()
        mock_client.bucket_exists.return_value = True
        loader._client = mock_client

        path = loader.upload_json([], source="empty_src", bucket="bronze")
        assert path is not None


class TestMinIOLoaderConfig:
    def test_endpoint_strips_http(self):
        loader = MinIOLoader(endpoint="http://minio:9000")
        assert loader.endpoint == "minio:9000"

    def test_endpoint_strips_https(self):
        loader = MinIOLoader(endpoint="https://minio:9000")
        assert loader.endpoint == "minio:9000"

    def test_default_values(self):
        loader = MinIOLoader()
        assert loader.secure is False

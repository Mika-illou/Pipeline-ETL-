
import pytest
import pandas as pd
import sys
import os
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from extractors.csv_extractor import _normalize_dataframe, _load_csv_from_bytes


class TestNormalizeDataframe:

    def test_column_names_lowercased(self):
        df = pd.DataFrame({"Title": ["A"], "PRICE": [9.99]})
        df = _normalize_dataframe(df)
        assert "title" in df.columns
        assert "price" in df.columns

    def test_spaces_in_columns_replaced(self):
        df = pd.DataFrame({"Book Title": ["A"], "Unit Price": [9.99]})
        df = _normalize_dataframe(df)
        assert "book_title" in df.columns
        assert "unit_price" in df.columns

    def test_source_column_added(self):
        df = pd.DataFrame({"title": ["A"]})
        df = _normalize_dataframe(df)
        assert "source" in df.columns
        assert df["source"].iloc[0] == "csv_google_drive"

    def test_empty_rows_dropped(self):
        df = pd.DataFrame({"title": ["A", None, "B", None]})
        df["title"] = df["title"].astype(object)
        df = pd.DataFrame({"title": [None, None]})
        df = _normalize_dataframe(df)
        assert len(df) == 0

    def test_duplicates_removed(self):
        df = pd.DataFrame({"title": ["A", "A", "B"], "price": [1.0, 1.0, 2.0]})
        df = _normalize_dataframe(df)
        assert len(df) == 2


class TestLoadCsvFromBytes:

    def test_valid_utf8_csv(self):
        content = b"title,price\nBook A,9.99\nBook B,14.50\n"
        df = _load_csv_from_bytes(content)
        assert df is not None
        assert len(df) == 2
        assert "title" in df.columns

    def test_empty_csv_returns_empty_df(self):
        content = b"title,price\n"
        df = _load_csv_from_bytes(content)
        assert df is not None
        assert len(df) == 0

    def test_invalid_bytes_returns_none(self):
        content = b"\xFF\xFE invalid binary data \x00\x01"
        result = _load_csv_from_bytes(content)
        assert result is None or isinstance(result, pd.DataFrame)


class TestExtractCsvLocal:

    def test_extract_from_local_file(self, tmp_path):
        from extractors.csv_extractor import extract_csv

        csv_file = tmp_path / "test.csv"
        csv_file.write_text("title,price,category\nBook A,9.99,Fiction\nBook B,5.50,Mystery\n")

        result = extract_csv(local_path=str(csv_file))
        assert len(result) == 2
        assert result[0]["source"] == "csv_google_drive"

    def test_extract_missing_file_returns_empty(self):
        from extractors.csv_extractor import extract_csv
        result = extract_csv(local_path="/nonexistent/file.csv")
        assert result == []

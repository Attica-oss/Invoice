"""Tests for the Google Sheets loading and caching interface."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import sleep
from unittest.mock import Mock

import polars as pl
import pytest

from src.sources import google_sheets as source


@pytest.fixture(autouse=True)
def reset_cache():
    source.clear_sheet_cache()
    yield
    source.clear_sheet_cache()


def test_shared_cache(monkeypatch):
    frame = pl.LazyFrame({"value": [1]})
    scanner = Mock(return_value=frame)

    monkeypatch.setattr(
        source,
        "_scan_google_sheet",
        scanner,
    )

    first = source.load_sheet(
        sheet_id="test",
        sheet_name="Data",
    )

    second = source.load_gsheet_data("test", "Data")

    assert first is second
    scanner.assert_called_once()


def test_concurrent_loading(monkeypatch):
    frame = pl.LazyFrame({"value": [1]})
    barrier = Barrier(4)

    def download(*args, **kwargs):
        sleep(0.05)
        return frame

    scanner = Mock(side_effect=download)

    monkeypatch.setattr(
        source,
        "_scan_google_sheet",
        scanner,
    )

    def load():
        barrier.wait(timeout=5)
        return source.load_sheet("Data", sheet_id="test")

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(load) for _ in range(4)]
        results = [future.result(timeout=5) for future in futures]

    assert all(result is frame for result in results)
    scanner.assert_called_once()


def test_cache_refresh(monkeypatch):
    scanner = Mock(
        side_effect=[
            pl.LazyFrame({"value": [1]}),
            pl.LazyFrame({"value": [2]}),
        ]
    )

    monkeypatch.setattr(
        source,
        "_scan_google_sheet",
        scanner,
    )

    first = source.load_sheet("Data", sheet_id="test")

    source.clear_sheet_cache()

    second = source.load_sheet("Data", sheet_id="test")

    assert first is not second
    assert scanner.call_count == 2


def test_failed_download_can_retry(monkeypatch):
    frame = pl.LazyFrame({"value": [1]})

    scanner = Mock(
        side_effect=[
            RuntimeError("Download failed"),
            frame,
        ]
    )

    monkeypatch.setattr(
        source,
        "_scan_google_sheet",
        scanner,
    )

    with pytest.raises(RuntimeError):
        source.load_sheet("Data", sheet_id="test")

    result = source.load_sheet("Data", sheet_id="test")

    assert result is frame
    assert scanner.call_count == 2


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"sheet_id": ""},
        {"url": ""},
        {"sheet_id": "test", "url": "test"},
        {"sheet_id": "test", "timeout": 0},
    ],
)
def test_invalid_sheet_reference(kwargs):
    with pytest.raises(ValueError):
        source.load_sheet("Data", **kwargs)

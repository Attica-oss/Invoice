"""Load Google Sheets and Excel sources as Polars LazyFrames."""

from __future__ import annotations

import logging
import platform
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Lock
from time import perf_counter

import polars as pl
from scan_google_sheet import scan_google_sheet as _scan_google_sheet

from data_source.excel_file_path import ExcelFiles

_TIMEOUT = 300


logger = logging.getLogger(__name__)


# ==========================================================
# REQUEST MODEL
# ==========================================================


@dataclass(frozen=True, slots=True)
class SheetRequest:
    """Unique identity of a Google Sheets request."""

    sheet_name: str
    sheet_id: str | None
    url: str | None
    query: str | None
    parse_dates: bool
    timeout: int | None


# ==========================================================
# CACHE
# ==========================================================

_sheet_cache: dict[SheetRequest, Future[pl.LazyFrame]] = {}
_cache_lock = Lock()


def _load_cached(request: SheetRequest) -> pl.LazyFrame:
    """Share one in-flight download per request and cache successes."""

    with _cache_lock:
        future = _sheet_cache.get(request)
        is_owner = future is None

        if future is None:
            future = Future()
            _sheet_cache[request] = future

    if not is_owner:
        logger.debug(
            "Reusing sheet request: %s",
            request.sheet_name,
        )
        return future.result()

    started = perf_counter()

    logger.debug(
        "Loading Google Sheet: %s",
        request.sheet_name,
    )

    try:
        frame = _scan_google_sheet(
            request.sheet_name,
            sheet_id=request.sheet_id,
            url=request.url,
            query=request.query,
            parse_dates=request.parse_dates,
            timeout=request.timeout,
        )

    except BaseException as exc:
        # Notify waiting threads even if the owner is interrupted.
        # Do not remove a newer entry created after a cache clear.
        with _cache_lock:
            if _sheet_cache.get(request) is future:
                del _sheet_cache[request]

        future.set_exception(exc)
        raise

    future.set_result(frame)

    logger.debug(
        "Loaded Google Sheet %s in %.2fs",
        request.sheet_name,
        perf_counter() - started,
    )

    return frame


def clear_sheet_cache() -> None:
    """Invalidate cached requests without cancelling active downloads."""

    with _cache_lock:
        _sheet_cache.clear()

    logger.debug("Google Sheets cache cleared")


# ==========================================================
# GOOGLE SHEETS
# ==========================================================


def load_sheet(
    sheet_name: str,
    sheet_id: str | None = None,
    url: str | None = None,
    *,
    query: str | None = None,
    parse_dates: bool = True,
    timeout: int | None = _TIMEOUT,
) -> pl.LazyFrame:
    """Load a Google Sheet using an ID or URL and cache the result."""

    if not sheet_name.strip():
        raise ValueError("sheet_name must not be empty.")

    if (sheet_id is None) == (url is None):
        raise ValueError("Provide exactly one of sheet_id or url.")

    if sheet_id is not None and not sheet_id.strip():
        raise ValueError("sheet_id must not be empty.")

    if url is not None and not url.strip():
        raise ValueError("url must not be empty.")

    if timeout is not None and timeout <= 0:
        raise ValueError("timeout must be greater than zero.")

    return _load_cached(
        SheetRequest(
            sheet_name=sheet_name,
            sheet_id=sheet_id,
            url=url,
            query=query,
            parse_dates=parse_dates,
            timeout=timeout,
        )
    )


def load_gsheet_data(
    sheet_id: str,
    sheet_name: str,
    query: str | None = None,
    *,
    parse_dates: bool = True,
    timeout: int | None = _TIMEOUT,
) -> pl.LazyFrame:
    """Backward-compatible positional API for existing datasets."""

    return load_sheet(
        sheet_name=sheet_name,
        sheet_id=sheet_id,
        query=query,
        parse_dates=parse_dates,
        timeout=timeout,
    )


# ==========================================================
# EXCEL
# ==========================================================


def is_windows() -> bool:
    """Return whether the application is running on Windows."""

    return platform.system() == "Windows"


def load_excel(file_path: ExcelFiles) -> pl.LazyFrame:
    """Load an Excel source; preserve Windows-only behaviour."""

    file, sheet = file_path.value

    if not is_windows():
        logger.warning(
            "Skipping Excel read for %s (%s): not running on Windows",
            file,
            sheet,
        )
        return pl.LazyFrame()

    started = perf_counter()

    frame = pl.read_excel(
        source=file,
        sheet_name=sheet,
    ).lazy()

    logger.debug(
        "Loaded Excel sheet %s in %.2fs",
        sheet,
        perf_counter() - started,
    )

    return frame

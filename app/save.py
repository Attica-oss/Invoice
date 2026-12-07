"""Export registered datasets to CSV files concurrently."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import polars as pl

from all_dataframes.all_dataframes import (
    EXCEL_BACKED_NAMES,
    bin_dispatch_dataframes,
    emr_dataframes,
    invoice_dataframes,
    miscellaneous_dataframes,
    netlist_dataframes,
    operations_dataframes,
    shore_handling_dataframes,
    stuffing_dataframes,
    transport_dataframes,
    washing_dataframe,
)
from app.logger import logger
from data_source.make_dataset import is_windows

# ==========================================================
# CONFIGURATION
# ==========================================================

OUTPUT_DIR = Path.home() / "Invoice" / "csv"

MAX_WORKERS = min(4, os.cpu_count() or 4)

WINDOWS_ONLY_REASON = "Excel-backed source unavailable on this OS (Windows-only)"


# ==========================================================
# TYPE DEFINITIONS
# ==========================================================

type FrameSource = pl.LazyFrame | Callable[[], pl.LazyFrame]
type Frame = Mapping[str, FrameSource]


# ==========================================================
# DATASET REGISTRY
# ==========================================================

df_dict: dict[str, Frame] = {
    "emr": emr_dataframes,
    "invoice": invoice_dataframes,
    "washing": washing_dataframe,
    "operations": operations_dataframes,
    "netlist": netlist_dataframes,
    "bin_dispatch": bin_dispatch_dataframes,
    "shore_handling": shore_handling_dataframes,
    "stuffing": stuffing_dataframes,
    "transport": transport_dataframes,
    "miscellaneous": miscellaneous_dataframes,
}


# ==========================================================
# RESULT MODELS
# ==========================================================


@dataclass(frozen=True, slots=True)
class SaveResult:
    """Result of an individual dataset export."""

    name: str
    path: Path
    duration: float = 0.0
    error: Exception | None = None
    skip_reason: str | None = None

    @property
    def success(self) -> bool:
        return self.error is None and self.skip_reason is None

    @property
    def skipped(self) -> bool:
        return self.skip_reason is not None

    @property
    def failed(self) -> bool:
        return self.error is not None


@dataclass(frozen=True, slots=True)
class SaveSummary:
    """Summary of a batch export."""

    category: str
    results: tuple[SaveResult, ...]
    duration: float

    @property
    def successes(self) -> list[SaveResult]:
        return [result for result in self.results if result.success]

    @property
    def failures(self) -> list[SaveResult]:
        return [result for result in self.results if result.failed]

    @property
    def skipped(self) -> list[SaveResult]:
        return [result for result in self.results if result.skipped]

    @property
    def total(self) -> int:
        return len(self.results)


# ==========================================================
# HELPER FUNCTIONS
# ==========================================================


def resolve_frame(source: FrameSource) -> pl.LazyFrame:
    """Resolve a LazyFrame or a callable returning a LazyFrame."""

    frame = source() if callable(source) else source

    if not isinstance(frame, pl.LazyFrame):
        msg = f"Expected Polars LazyFrame, received {type(frame).__name__}"
        raise TypeError(msg)

    return frame


def get_all_frames() -> dict[str, FrameSource]:
    """Combine all categories and prevent duplicate dataset names."""

    frames: dict[str, FrameSource] = {}
    owners: dict[str, str] = {}

    for category, datasets in df_dict.items():
        for name, source in datasets.items():
            if name in frames:
                msg = (
                    f"Duplicate dataset '{name}' found in "
                    f"'{owners[name]}' and '{category}'"
                )
                raise ValueError(msg)

            frames[name] = source
            owners[name] = category

    return frames


# ==========================================================
# INDIVIDUAL CSV EXPORT
# ==========================================================


def save_to_csv(
    name: str,
    source: FrameSource,
    output_dir: Path = OUTPUT_DIR,
) -> SaveResult:
    """Export a dataset using atomic file replacement."""

    started = perf_counter()
    path = output_dir / f"{name}.csv"

    temp_path = output_dir / f".{name}.{uuid4().hex}.tmp.csv"

    # Skip Windows-only datasets before resolving the source.
    if name in EXCEL_BACKED_NAMES and not is_windows():
        logger.info(
            "Skipped %s: %s",
            name,
            WINDOWS_ONLY_REASON,
        )

        return SaveResult(
            name=name,
            path=path,
            skip_reason=WINDOWS_ONLY_REASON,
        )

    try:
        output_dir.mkdir(parents=True, exist_ok=True)

        lf = resolve_frame(source)

        # Stream the dataset into a temporary file.
        lf.sink_csv(temp_path)

        # Replace the existing CSV only after a successful export.
        temp_path.replace(path)

        duration = perf_counter() - started

        logger.info(
            "Wrote %s -> %s (%.2fs)",
            name,
            path,
            duration,
        )

        return SaveResult(
            name=name,
            path=path,
            duration=duration,
        )

    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Failed writing %s -> %s",
            name,
            path,
        )

        return SaveResult(
            name=name,
            path=path,
            duration=perf_counter() - started,
            error=exc,
        )

    finally:
        # Remove incomplete temporary files.
        try:
            temp_path.unlink(missing_ok=True)

        except OSError:
            logger.warning(
                "Unable to remove temporary file: %s",
                temp_path,
            )


# ==========================================================
# CONCURRENT EXPORT
# ==========================================================


def _save_many(
    frames: Frame,
    *,
    output_dir: Path = OUTPUT_DIR,
    max_workers: int = MAX_WORKERS,
) -> tuple[SaveResult, ...]:
    """Export multiple datasets concurrently."""

    if max_workers < 1:
        msg = "max_workers must be greater than zero"
        raise ValueError(msg)

    if not frames:
        return ()

    results: list[SaveResult] = []

    with ThreadPoolExecutor(
        max_workers=min(max_workers, len(frames)),
        thread_name_prefix="csv-export",
    ) as pool:
        futures = {
            pool.submit(
                save_to_csv,
                name,
                source,
                output_dir,
            ): name
            for name, source in frames.items()
        }

        for future in as_completed(futures):
            name = futures[future]

            try:
                result = future.result()

            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Unexpected worker failure: %s",
                    name,
                )

                result = SaveResult(
                    name=name,
                    path=output_dir / f"{name}.csv",
                    error=exc,
                )

            results.append(result)

    return tuple(sorted(results, key=lambda result: result.name))


# ==========================================================
# REPORTING
# ==========================================================


def log_summary(summary: SaveSummary) -> None:
    """Log the results of a batch export."""

    logger.info(
        "Export completed for '%s' | "
        "Total: %d | Success: %d | Failed: %d | "
        "Skipped: %d | Duration: %.2fs",
        summary.category,
        summary.total,
        len(summary.successes),
        len(summary.failures),
        len(summary.skipped),
        summary.duration,
    )

    for result in summary.skipped:
        logger.info(
            "Skipped: %s | %s",
            result.name,
            result.skip_reason,
        )

    for result in summary.failures:
        logger.error(
            "Failed: %s | %s",
            result.name,
            result.error,
        )


# ==========================================================
# PUBLIC INTERFACE
# ==========================================================


def save_df_to_csv(
    category: str | None = "all",
    *,
    output_dir: Path = OUTPUT_DIR,
    max_workers: int = MAX_WORKERS,
) -> SaveSummary | None:
    """Export datasets belonging to a category or all categories."""

    started = perf_counter()

    category = (category or "").strip().lower()

    if category == "all":
        frames = get_all_frames()

    elif category in df_dict:
        frames = df_dict[category]

    else:
        logger.error(
            "Invalid dataframe option: %s. Available options: %s",
            category,
            ", ".join([*df_dict, "all"]),
        )
        return None

    logger.info(
        "Processing category '%s' (%d datasets)",
        category,
        len(frames),
    )

    results = _save_many(
        frames,
        output_dir=output_dir,
        max_workers=max_workers,
    )

    summary = SaveSummary(
        category=category,
        results=results,
        duration=perf_counter() - started,
    )

    log_summary(summary)

    return summary

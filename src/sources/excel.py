import logging
import platform
from time import perf_counter

import polars as pl

# from data_source.excel_file_path import ExcelFiles
from invoice import ExcelFiles

logger = logging.getLogger(__name__)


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

"""Miscellaneous Activity"""

import polars as pl
from scan_google_sheet import scan_google_sheet

from core import _to_f64

# from data_source.make_dataset import load_gsheet_data
from data_source.sheet_ids import (
    ALL_CCCS_DATA_SHEET_NAME,
    MISC_SHEET_ID,
)
from type_casting.dates import CURRENT_YEAR, DayName


# Miscellaneous Main Sheet clean up
def miscellaneous() -> pl.LazyFrame:
    """Miscellaneous main sheet"""
    return (
        scan_google_sheet(sheet_id=MISC_SHEET_ID, sheet_name=ALL_CCCS_DATA_SHEET_NAME)
        .filter(pl.col("date").dt.year().eq(CURRENT_YEAR))
        .select(
            pl.col("day_name").cast(dtype=DayName.enum_dtype()),
            pl.col("date"),
            pl.col("movement_type"),
            pl.col("customer"),
            pl.col("origin"),
            pl.col("vessel"),
            pl.col("storage_type"),
            pl.col("service").alias("operation_type"),
            _to_f64("total_tonnage").alias("total_tonnage"),
            pl.col("bins_in").cast(pl.Utf8).str.replace("", "0").cast(pl.Int64),
            pl.col("bins_out")
            .cast(pl.Utf8)
            .str.strip_chars("-")
            .replace("", "0")
            .cast(pl.Int64)
            * -1,
            _to_f64("static_loader").alias("static_loader"),
            _to_f64("overtime_tonnage").alias("overtime_tonnage"),
        )
    )

"""Cross Stuffing"""

import polars as pl
from scan_google_sheet import scan_google_sheet

from core import _to_f64

# from data_source.make_dataset import load_gsheet_data
from data_source.sheet_ids import (
    CROSS_STUFFING_SHEET_NAME,
    MISC_SHEET_ID,
)
from type_casting.dates import CURRENT_YEAR, DayName


def _cross_stuffing() -> pl.LazyFrame:
    """Cross stuffing sheet"""
    return (
        scan_google_sheet(MISC_SHEET_ID, CROSS_STUFFING_SHEET_NAME)
        .with_columns(storage_type=pl.lit("Dry", dtype=pl.Utf8))
        .filter(pl.col("date").dt.year().eq(CURRENT_YEAR))
        .select(
            pl.col("day_name").cast(dtype=DayName.enum_dtype()),
            pl.col("vessel_client"),
            pl.col("date"),
            pl.col("origin"),  # .cast(dtype=containers_enum)
            pl.col("destination"),
            pl.col("start_time"),
            pl.col("end_time"),
            pl.col("storage_type"),
            _to_f64("total_tonnage").round(3).alias("total_tonnage"),
            _to_f64("overtime_tonnage").round(3).alias("overtime_tonnage"),
            pl.col("is_origin_empty"),
            pl.col("service"),
            pl.col("invoiced"),
        )
    )

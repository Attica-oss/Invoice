"""Cross Stuffing"""

import polars as pl
from scan_google_sheet import scan_google_sheet

from core import _to_f64, add_day_name

# from data_source.make_dataset import load_gsheet_data
from data_source.sheet_ids import (
    CCCS_STUFFING_SHEET_NAME,
    MISC_SHEET_ID,
)
from type_casting import CURRENT_YEAR, containers_enum


def cccs_container_stuffing() -> pl.LazyFrame:
    """Container stuffing at the cold store"""
    return (
        scan_google_sheet(MISC_SHEET_ID, CCCS_STUFFING_SHEET_NAME)
        .filter(pl.col("date").dt.year().eq(CURRENT_YEAR))
        .with_columns(storage_type=pl.lit("Dry", dtype=pl.Utf8))
        .select(
            add_day_name(pl.col("date")),
            pl.col("date"),
            pl.col("container_number").cast(dtype=containers_enum),
            pl.col("customer"),
            pl.col("service"),
            pl.col("storage_type"),
            _to_f64("total_tonnage").alias("total_tonnage"),
            _to_f64("overtime_tonnage").alias("overtime_tonnage"),
            pl.col("invoiced"),
        )
    )

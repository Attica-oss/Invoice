"""By Catch Transfer"""

import polars as pl
from scan_google_sheet import scan_google_sheet

from core import _to_f64, add_day_name

# from data_source.make_dataset import load_gsheet_data
from data_source.sheet_ids import (
    IPHS_TRUCK_SHEET_NAME,
    MISC_SHEET_ID,
)
from invoice import sheet_config
from type_casting.dates import CURRENT_YEAR, DayName


def by_catch_transfer() -> pl.LazyFrame:
    """by catch transfer sheet"""
    return (
        scan_google_sheet(sheet_id=sheet_config.MISC_SHEET_ID, sheet_name=IPHS_TRUCK_SHEET_NAME)
        .filter(
            pl.col("date")
            .dt.year()
            .eq(CURRENT_YEAR)
            .and_(pl.col("operation_type").eq("Transfer of By-catch"))
        )
        .with_columns(add_day_name(pl.col("date")))
        .select(
            pl.col("day_name").cast(dtype=DayName.enum_dtype()),
            pl.col("date"),
            pl.col("movement_type"),
            pl.col("customer"),
            pl.col("vessel"),
            pl.col("operation_type"),
            pl.col("storage").alias("storage_type"),
            _to_f64("total_tonnage").round(3).alias("total_tonnage"),
            _to_f64("overtime_tonnage").round(3).alias("overtime_tonnage"),
        )
    )

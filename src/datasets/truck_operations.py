"""Via skiff transfer to cold store"""

import polars as pl
from scan_google_sheet import scan_google_sheet

from core import _to_f64, add_day_name
from invoice import sheet_config
from type_casting.dates import CURRENT_YEAR, DayName


def truck_operations() -> pl.LazyFrame:
    """Via skiff transfer sheet"""
    return (
        scan_google_sheet(
            sheet_id=sheet_config.MISC_SHEET_ID,
            sheet_name=sheet_config.IPHS_TRUCK_SHEET_NAME,
        )
        .filter(pl.col("date").dt.year().eq(CURRENT_YEAR))
        .select(
            add_day_name(pl.col("date")),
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


def via_skiff_to_cold_store() -> pl.LazyFrame:
    """Transfer from external to cold store via skiff and truck"""
    return truck_operations().filter(
        pl.col("operation_type").eq("Truck to CCCS via Skiff")
    )


def by_catch_transfer() -> pl.LazyFrame:
    """by catch transfer sheet"""
    return truck_operations().filter(
        pl.col("operation_type").eq("Transfer of By-catch")
    )

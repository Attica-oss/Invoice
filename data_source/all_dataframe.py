"""All the dataframe call and clean up"""

import polars as pl
from scan_google_sheet import scan_google_sheet

# from data_source.make_dataset import load_gsheet_data
from data_source.sheet_ids import (
    ALL_CCCS_DATA_SHEET_NAME,
    CCCS_STUFFING_SHEET_NAME,
    CROSS_STUFFING_SHEET_NAME,
    IPHS_TRUCK_SHEET_NAME,
    MISC_SHEET_ID,
)
from type_casting.containers import containers_enum
from type_casting.dates import CURRENT_YEAR, DayName, add_day_name


def _to_f64(column: str) -> pl.Expr:
    """Normalize mixed/blank numeric cells to Float64 with 0 fallback."""
    return (
        pl.col(column)
        .cast(pl.Utf8)
        .str.strip_chars()
        .replace("", None)
        .cast(pl.Float64, strict=False)
        .fill_null(0.0)
    )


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


def by_catch_transfer() -> pl.LazyFrame:
    """by catch transfer sheet"""
    return (
        scan_google_sheet(sheet_id=MISC_SHEET_ID, sheet_name=IPHS_TRUCK_SHEET_NAME)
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


def cccs_container_stuffing() -> pl.LazyFrame:
    """CCCS container stuffing dataframe clean up"""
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


def via_skiff_transfer() -> pl.LazyFrame:
    """Via skiff transfer sheet"""
    return (
        scan_google_sheet(MISC_SHEET_ID, IPHS_TRUCK_SHEET_NAME)
        .filter(
            pl.col("date")
            .dt.year()
            .eq(CURRENT_YEAR)
            .and_(pl.col("operation_type").eq("Truck to CCCS via Skiff"))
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

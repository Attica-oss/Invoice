"""CCCS Container Stuffing dataset with per-service overtime pricing."""

from __future__ import annotations

from functools import lru_cache

import polars as pl

from data_source.make_dataset import load_sheet as scan_google_sheet
from data_source.sheet_ids import CCCS_STUFFING_SHEET_NAME, MISC_SHEET_ID
from datasets.price import get_price
from type_casting import (
    CURRENT_YEAR,
    SPECIAL_DAYS,
    CastToNumbers,
    Numbers,
    OvertimePerc,
    add_day_name,
    containers_enum,
)

CCCS_STUFFING_SERVICES: tuple[str, ...] = (
    "Shore Crane & Fishloader",
    "Shore Crane & Fishloader (by catch)",
    "Static Loader",
    "Container Stuffing by Hand",
    "Container Stuffing with Forklift",
)


@lru_cache(maxsize=1)
def cccs_stuffing_price() -> pl.LazyFrame:
    return get_price(list(CCCS_STUFFING_SERVICES)).sort("service", "date").lazy()


@lru_cache(maxsize=1)
def cccs_stuffing() -> pl.LazyFrame:

    is_special = pl.col("day_name").cast(pl.String).is_in(SPECIAL_DAYS)

    normal_multiplier = (
        pl.when(is_special)
        .then(OvertimePerc.overtime_150)
        .otherwise(OvertimePerc.normal_hour)
    )

    overtime_multiplier = (
        pl.when(is_special)
        .then(OvertimePerc.overtime_200)
        .otherwise(OvertimePerc.overtime_150)
    )

    normal_tonnage = pl.col("total_tonnage") - pl.col("overtime_tonnage")

    unit_price = pl.col("unit_price")

    is_full_overtime = (pl.col("overtime_tonnage") == pl.col("total_tonnage")) & (
        pl.col("total_tonnage") > 0
    )

    adjusted_unit_price = (
        pl.when(is_full_overtime)
        .then(unit_price * overtime_multiplier)
        .otherwise(unit_price * normal_multiplier)
    )

    # overtime_unit_price = (
    #     pl.when(pl.col("overtime_tonnage") > 0)
    #     .then(unit_price * overtime_multiplier)
    #     .otherwise(None)
    # )

    total_price = pl.col("unit_price") * (
        normal_tonnage * normal_multiplier
        + pl.col("overtime_tonnage") * overtime_multiplier
    )

    return (
        scan_google_sheet(sheet_id=MISC_SHEET_ID, sheet_name=CCCS_STUFFING_SHEET_NAME)
        .filter(pl.col("date").dt.year().eq(CURRENT_YEAR))
        .select(
            add_day_name(pl.col("date")),
            pl.col("date"),
            pl.col("container_number").cast(containers_enum),
            pl.col("customer"),
            pl.col("service"),
            pl.lit("Dry", dtype=pl.Utf8).alias("storage_type"),
            CastToNumbers("total_tonnage")
            .to_numbers(Numbers.FLOAT64)
            .alias("total_tonnage"),
            CastToNumbers("overtime_tonnage")
            .to_numbers(Numbers.FLOAT64)
            .alias("overtime_tonnage"),
            pl.col("invoiced"),
        )
        .sort("service", "date")
        .join_asof(
            cccs_stuffing_price(),
            by="service",
            on="date",
            strategy="backward",
        )
        .with_columns(
            total_price=total_price.cast(pl.Decimal(scale=4)),
            unit_price=adjusted_unit_price.cast(pl.Decimal(scale=2)),

        )
    )


CCCS_STUFFING_DATASET = cccs_stuffing().select(
    pl.all().exclude(["service_type", "storage_type"])
)

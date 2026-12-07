"""Dates functions"""

import polars as pl

from type_casting import DayName, public_holiday


def add_day_name(date_column: pl.Expr) -> pl.Expr:
    """Gets the day name based on a date and include PH"""
    return (
        pl.when(date_column.is_in(public_holiday().implode()))
        .then(pl.lit("PH"))
        .otherwise(date_column.dt.to_string(format="%a"))
        .cast(dtype=DayName.enum_dtype())
        .alias("day_name")
    )

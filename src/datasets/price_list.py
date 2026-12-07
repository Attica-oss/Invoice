from functools import lru_cache

import polars as pl
from scan_google_sheet import scan_google_sheet

from invoice import sheet_config


@lru_cache(maxsize=1, typed=True)
def price_table() -> pl.LazyFrame:
    """
    Load + clean the price sheet once (small table → keep in memory).
    """
    lf: pl.LazyFrame = scan_google_sheet(
        sheet_id=sheet_config.MASTER_ID,
        sheet_name=sheet_config.PRICE_SHEET_NAME,
        parse_dates=True,
        timeout=300,
    )

    # A blank EndingDate marks the currently-active price. The 0.3.0 Rust
    # parser types an all-blank/date-like column as Date (blanks -> null),
    # where the old pure-Python parser left it Utf8 (blanks -> ""). Cast to
    # Utf8 first so the "is it blank" test works whichever way it inferred.
    ending_blank = (
        pl.col("EndingDate").cast(pl.Utf8, strict=False).replace("", None).is_null()
    )
    return lf.filter(ending_blank).select(
        pl.col("Service").alias("service"),
        pl.col("Class").alias("service_type"),
        pl.col("StartingDate").alias("date"),
        pl.col("Price").alias("unit_price").cast(pl.Float64),
    )

import polars as pl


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

import marimo

__generated_with = "0.25.1"
app = marimo.App(width="columns")

with app.setup:
    import marimo as mo
    import polars as pl
    from datasets.cccs_stuffing import cccs_stuffing
    from dataframe.miscellaneous import via_skiff_transfer
    from dataframe.miscellaneous import _dispatch_to_cargo,cross_stuffing
    from dataframe.stuffing import coa

    from dataframe.transport import transfer,shore_crane
    dispatch_to_cargo = _dispatch_to_cargo


@app.cell
def _():
    cold_store_stuffing_df = cross_stuffing
    return (cold_store_stuffing_df,)


@app.cell(hide_code=True)
def _(cold_store_stuffing_df):
    _df = mo.sql(
        f"""
        FROM cold_store_stuffing_df
        WHERE MONTH(date) = 9
        """
    )
    return


@app.cell
def _():
    _df = mo.sql(
        f"""
        FROM transfer
        """
    )
    return


@app.cell(hide_code=True)
def _():
    _df = mo.sql(
        f"""
        FROM shore_crane
        WHERE MONTH(date) = 9
        """
    )
    return


@app.cell(hide_code=True)
def _():
    _df = mo.sql(
        f"""
        FROM coa
        """
    )
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

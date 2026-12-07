import marimo

__generated_with = "0.25.1"
app = marimo.App(width="columns")

with app.setup:
    import marimo as mo

    from dataframe.miscellaneous import (
        _dispatch_to_cargo,
        cross_stuffing,
    )
    dispatch_to_cargo = _dispatch_to_cargo


@app.cell
def _():
    cold_store_stuffing_df = cross_stuffing
    return (cold_store_stuffing_df,)


@app.cell(hide_code=True)
def _(cold_store_stuffing_df):
    _df = mo.sql(
        """
        FROM cold_store_stuffing_df
        WHERE MONTH(date) = 9
        """
    )


@app.cell
def _():
    _df = mo.sql(
        """
        FROM transfer
        """
    )


@app.cell(hide_code=True)
def _():
    _df = mo.sql(
        """
        FROM shore_crane
        WHERE MONTH(date) = 9
        """
    )


@app.cell(hide_code=True)
def _():
    _df = mo.sql(
        """
        FROM coa
        """
    )


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

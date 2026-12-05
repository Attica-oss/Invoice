import marimo

__generated_with = "0.25.1"
app = marimo.App(width="columns")

with app.setup:
    import polars as pl
    import marimo as mo

    from dataframe.shore_handling import forklift_salt
    from datasets.forklift_salt import forklift_salt


@app.cell
def _():
    fs = forklift_salt()
    return (fs,)


@app.cell(hide_code=True)
def _(fs):
    _df = mo.sql(
        f"""
        FROm fs
        """
    )
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

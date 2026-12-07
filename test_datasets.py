
# ruff: noqa

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="columns")

with app.setup:
    from datasets import CCCS_STUFFING_DATASET


@app.cell
def _(cccs_stuffing_dataset, mo):
    _df = mo.sql(
        f"""
        FROM CCCS_STUFFING_DATASET
        """
    )


@app.cell
def _():
    import marimo as mo

    return (mo,)


if __name__ == "__main__":
    app.run()

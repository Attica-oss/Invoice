import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full")

with app.setup:
    import polars as pl

    import marimo as mo
    import scan_google_sheet as sc


@app.cell
def _(scan_google_sheet):
    scan_google_sheet(url="https://docs.google.com/spreadsheets/d/1L9qkq9WlIa2j5DcvoLvxkqYogRg76S-e8OxAIyLruAE/edit?gid=656582295#gid=656582295",sheet_name="ContainerGateIn")
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

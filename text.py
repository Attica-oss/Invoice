import marimo

__generated_with = "0.25.1"
app = marimo.App(width="columns")

with app.setup:
    import marimo as mo
    from type_casting.customers import customers,enum_vessel,shipper,enum_customer


@app.cell
def _():
    enum_customer()
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

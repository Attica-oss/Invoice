import marimo

__generated_with = "0.25.2"
app = marimo.App(width="columns")


@app.cell
def _():
    import main

    return (main,)


@app.cell
def _(main):
    main.main()
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

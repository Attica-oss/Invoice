import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full")

with app.setup:
    import polars as pl
    import marimo as mo
    from dataframe.miscellaneous import cccs_stuffing,dispatch_to_cargo,truck_to_cccs,cross_stuffing,truck_to_cccs_via_skiff
    from dataframe.netlist import _cccs_record


    from dataframe.bin_dispatch import full_scows
    from type_casting.dates import public_holiday

    cccs_from_vessel_via_truck = _cccs_record()

    ph = public_holiday().to_frame()


@app.cell
def _():
    customers_list:list[str] = ["ECHEBASTAR","OCEAN BASKET","IOT","INPESCA","AMIRANTE","ISLAND CATCH"]
    return (customers_list,)


@app.cell
def _():
    month_options = {
        "Jan 2026": "2026-01-01",
        "Feb 2026": "2026-02-01",
        "Mar 2026": "2026-03-01",
        "Apr 2026": "2026-04-01",
        "May 2026": "2026-05-01",
        "Jun 2026": "2026-06-01",
        "Jul 2026": "2026-07-01",
        "Aug 2026": "2026-08-01",
        "Sep 2026": "2026-09-01",
        "Oct 2026": "2026-10-01",
        "Nov 2026": "2026-11-01",
        "Dec 2026": "2026-12-01",
    }

    month_selector = mo.ui.dropdown(
        options=month_options, label="Select invoice month"
    )
    return (month_selector,)


@app.cell
def _(customers_list: list[str], month_selector):
    customer_selection = mo.ui.dropdown(options=customers_list,label="Select customer")

    mo.vstack([month_selector,customer_selection])
    return (customer_selection,)


@app.cell(hide_code=True)
def _(customer_selection, month_selector):
    _df = mo.sql(
        f"""
        WITH
            main AS (
                FROM
                    cccs_stuffing
                SELECT
                    day_name,
                    date,
                    service,
                    SUM(total_tonnage::DECIMAL) AS total_tonnage,
                    SUM(overtime_tonnage::DECIMAL) AS overtime_tonnage
                WHERE
                    customer = '{customer_selection.value}'
                    AND date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
                GROUP BY ALL
                ORDER BY
                    date
            ),
            add_unit_price AS (
                FROM
                    main
                SELECT
                    *,
                    CASE
                        WHEN '{customer_selection.value}' NOT IN ('OCEAN BASKET', 'AMIRANTE', 'ISLAND CATCH') THEN 3.5
                        ELSE 0
                    END AS movement_price,
                    CASE
                        WHEN service = 'Static Loader' THEN 3.0
                        WHEN service = 'Shore Crane & Fishloader' THEN 1.5
                        ELSE 0
                    END AS stuffing_method_price
            ),add_total_price AS (
        FROM
            add_unit_price
        SELECT
            *,
            CASE
                WHEN day_name IN ('Sun', 'PH') THEN (
                    (total_tonnage - overtime_tonnage) * (movement_price + stuffing_method_price) * 1.5
                ) + (
                    overtime_tonnage * (movement_price + stuffing_method_price) * 2.0
                )
                ELSE (
                    (total_tonnage - overtime_tonnage) * (movement_price + stuffing_method_price) * 1.0
                ) + (
                    overtime_tonnage * (movement_price + stuffing_method_price) * 1.5
                )
            END AS total_price)


        FROM add_total_price
        SELECT day_name,date,total_tonnage,overtime_tonnage,service,ROUND(total_price,2) AS total_price
        """
    )
    return


@app.cell(hide_code=True)
def _(customer_selection, month_selector):
    _df = mo.sql(
        f"""
        WITH
            main AS (
                FROM
                    dispatch_to_cargo
                SELECT
                    day_name,
                    date,
                    operation_type AS service,
                    SUM(total_tonnage::DECIMAL) AS total_tonnage,
                    SUM(overtime_tonnage::DECIMAL) AS overtime_tonnage
                WHERE
                    customer LIKE '%{customer_selection.value}%'
                    AND date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
                GROUP BY ALL
                ORDER BY
                    date
            ),
            add_unit_price AS (
                FROM
                    main
                SELECT
                    *,
                    CASE
                        WHEN '{customer_selection.value}' NOT IN ('OCEAN BASKET', 'AMIRANTE', 'ISLAND CATCH') THEN 3.5
                        ELSE 0
                    END AS movement_price
            ),
            add_total_price AS (
                FROM
                    add_unit_price
                SELECT
                    *,
                    CASE
                        WHEN day_name IN ('Sun', 'PH') THEN (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.5
                        ) + (overtime_tonnage * (movement_price) * 2.0)
                        ELSE (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.0
                        ) + (overtime_tonnage * (movement_price) * 1.5)
                    END AS total_price
            )
        FROM
            add_total_price
        SELECT
            day_name,
            date,
            total_tonnage,
            overtime_tonnage,
            service,
            ROUND(total_price, 2) AS total_price
        """
    )
    return


@app.cell(hide_code=True)
def _(customer_selection, month_selector):
    _df = mo.sql(
        f"""
        WITH
            main AS (
                FROM
                    cccs_from_vessel_via_truck
                SELECT
                    CASE
                        WHEN date IN (
                            FROM
                                ph
                        ) THEN 'PH'
                        ELSE STRFTIME(date, '%a')
                    END AS day_name,
                    date,
                    vessel,
                    SUM(total_tonnage::DECIMAL) AS total_tonnage,
                    SUM(overtime_tonnage::DECIMAL) AS overtime_tonnage
                WHERE
                    CONTAINS(destination, '{customer_selection.value}')
                    AND date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
                GROUP BY ALL
            ),
            add_unit_price AS (
                FROM
                    main
                SELECT
                    *,
                    CASE
                        WHEN '{customer_selection.value}' NOT IN ('OCEAN BASKET', 'AMIRANTE', 'ISLAND CATCH') THEN 3.5
                        ELSE 0
                    END AS movement_price
            ),
            add_total_price AS (
                FROM
                    add_unit_price
                SELECT
                    *,
                    CASE
                        WHEN day_name IN ('Sun', 'PH') THEN (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.5
                        ) + (overtime_tonnage * (movement_price) * 2.0)
                        ELSE (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.0
                        ) + (overtime_tonnage * (movement_price) * 1.5)
                    END AS total_price
            )
        FROM
            add_total_price
        SELECT
            day_name,
            date,
            vessel,
            total_tonnage,
            overtime_tonnage,
            ROUND(total_price, 2) AS total_price
        ORDER BY date
        """
    )
    return


@app.cell(hide_code=True)
def _(customer_selection, month_selector):
    _df = mo.sql(
        f"""
        FROM truck_to_cccs_via_skiff
         WHERE
                    CONTAINS(customer, '{customer_selection.value}')
                    AND date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
        """
    )
    return


@app.cell(hide_code=True)
def _(month_selector):
    _df = mo.sql(
        f"""
        FROM
            full_scows
        SELECT 
            day_name,
            date,
            overtime,
            num_of_scows,
            tonnage,
            total_price
        WHERE
            date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
        """
    )
    return


@app.cell
def _(customer_selection, month_selector):
    _df = mo.sql(
        f"""
        WITH
            main AS (
                FROM
                    cross_stuffing
                SELECT
                    day_name,
                    date,
                    vessel_client AS vessel,
                    SUM(total_tonnage::DECIMAL) AS total_tonnage,
                    SUM(overtime_tonnage::DECIMAL) AS overtime_tonnage,
                WHERE
                    service = 'Unstuffing to CCCS'
                    AND CONTAINS(invoiced, '{customer_selection.value}')
                    AND date BETWEEN '{month_selector.value}'::DATE AND LAST_DAY('{month_selector.value}'::DATE)
                GROUP BY ALL
                ORDER BY
                    date
            ),
            add_unit_price AS (
                FROM
                    main
                SELECT
                    *,
                    CASE
                        WHEN '{customer_selection.value}' NOT IN ('OCEAN BASKET', 'AMIRANTE', 'ISLAND CATCH') THEN 3.5
                        ELSE 0
                    END AS movement_price
            ),
            add_total_price AS (
                FROM
                    add_unit_price
                SELECT
                    *,
                    CASE
                        WHEN day_name IN ('Sun', 'PH') THEN (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.5
                        ) + (overtime_tonnage * (movement_price) * 2.0)
                        ELSE (
                            (total_tonnage - overtime_tonnage) * (movement_price) * 1.0
                        ) + (overtime_tonnage * (movement_price) * 1.5)
                    END AS total_price
            )
        FROM
            add_total_price
        SELECT
            day_name,
            date,
            vessel,
            total_tonnage,
            overtime_tonnage,
            ROUND(total_price, 2) AS total_price
        ORDER BY
            date
        """
    )
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

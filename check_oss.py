import marimo

__generated_with = "0.25.2"
app = marimo.App(width="columns")

with app.setup:
    import polars as pl

    from datasets import net_list,coa

    import marimo as mo


@app.cell
def _():
    electricity = coa()
    return (electricity,)


@app.cell
def _():
    nl = net_list()
    return (nl,)


@app.cell
def _():
    select_report = mo.ui.dropdown(
        label="Select Line",
        options=[
            "ACILA",
            "ADAMAS",
            "AFFINIS",
            "ALAKRANA",
            "ALAKRANTXU",
            "ALBACAN",
            "ALBACORA CUATRO",
            "ALBACORA UNO",
            "ALBATUN DOS",
            "ALBATUN TRES",
            "ALPHA GOLD No. 66",
            "ALTARRI",
            "ARCHANDA",
            "ARTZA",
            "ARWA",
            "ASIAN MARINE REEFER",
            "ATERPE ALAI",
            "AURIGA",
            "AVEL VAD",
            "AVUNDA REEFER",
            "BERNICA",
            "BETI AURRERA",
            "BLUE OCEAN",
            "BOYANG CAPELLA",
            "CAP SAINT VINCENT",
            "CAP SAINTE MARIE",
            "CAPE CORAL",
            "DOLOMIEU",
            "DONIENE",
            "DRACO",
            "EGALABUR",
            "ELAI ALAI",
            "EUSKADI ALAI",
            "FRANCHE TERRE",
            "FU KUO No. 8",
            "GALERNA DOS",
            "GALERNA LAU",
            "GALERNA TRES",
            "GEVRED",
            "GLENAN",
            "GOLDEN FULL No. 168",
            "GREEN AUSTEVOLL",
            "GREEN BODO",
            "GREENSEA BERMEO",
            "GUAYATUNA UNO",
            "HAIZEA BOST",
            "HAIZEA HIRU",
            "HAIZEA LAU",
            "HAIZEA SEI",
            "HAWWA",
            "HSIANG PERNG No. 212",
            "INDO PRINCE",
            "INTERTUNA TRES",
            "ITSAS TXORI",
            "IZAR ARGIA",
            "HAI YANG 26",
            "IZARO",
            "IZURDIA",
            "JAI ALAI",
            "JANVIER LOUIS RAPHAEL",
            "JO WEN",
            "KERSAINT",
            "LAYLA",
            "MAN AN",
            "MERCURY",
            "NF DAFA No. 8",
            "NF EASTERN STAR",
            "NF INDIAN TUNA No. 9",
            "NF SEA GLORY No. 16",
            "NF TUNA PEAK",
            "NF TUNA PEAK No. 1",
            "NO. 121 DONGWON",
            "NOUR",
            "ORANGE SEA",
            "ORANGE SPIRIT",
            "ORANGE STREAM",
            "ORANGE STRAIT",
            "PACIFIC STAR",
            "PENDRUC",
            "PLAYA DE ANZORAS",
            "PLAYA DE ARITZATXU",
            "PLAYA DE AZKORRI",
            "PLAYA DE LAIDA",
            "PLAYA DE RIS",
            "SALGIR",
            "SIERRA LARA",
            "SIERRA LAUREL",
            "SIERRA LEYRE",
            "SIERRA LYRE",
            "SIN HUA FONG",
            "TANG SHAN 122",
            "TORRE ITALIA",
            "TREVIGNON",
            "TXORI ARGI",
            "TXORI AUNDI",
            "TXORI BAT",
            "TXORI BERRI",
            "TXORI BI",
            "TXORI GORRI",
            "TXORI TOKI",
            "TXORI ZURI",
            "VASCO",
            "WOENFULL No. 668",
            "YI FENG",
            "YI FENG 3",
            "ZAYN",
        ],
        value="PACIFIC STAR",
        searchable=True,
    )




    start_date = mo.ui.date(label="start date")
    end_date = mo.ui.date(label="end date")
    return end_date, select_report, start_date


@app.cell
def _(end_date, select_report, start_date):



    mo.vstack([select_report,start_date,end_date])
    return


@app.cell(hide_code=True)
def _(nl, select_report):
    _df = mo.sql(
        f"""
        FROM nl
            SELECT date,MAX(date::DATE + end_time::TIME) AS date,STRING_AGG(vessel,', ') AS vessels,UPPER(destination) AS cargo,SUM(total_tonnage)::DECIMAL AS total_tonnage
        WHERE UPPER(destination) = '{select_report.value}'
        GROUP BY ALL
        ORDER BY date
        """
    )
    return


@app.cell(hide_code=True)
def _(nl, select_report):
    _df = mo.sql(
        f"""
        FROM nl
        SELECT date,MAX(date::DATE + end_time::TIME) AS date,vessel,SUM(total_tonnage)::DECIMAL AS total_tonnage
            WHERE vessel = '{select_report.value}'
        GROUP BY ALL
        ORDER BY date
        """
    )
    return


@app.cell(hide_code=True)
def _(nl, select_report):
    _df = mo.sql(
        f"""
        FROM nl
        SELECT date,vessel,service,SUM(total_tonnage)::DECIMAL AS total_tonnage
            WHERE vessel = '{select_report.value}'
        GROUP BY ALL
            HAVING service LIKE '%OSS%'
        ORDER BY date
        """
    )
    return


@app.cell(hide_code=True)
def _(end_date, nl, select_report, start_date):
    _df = mo.sql(
        f"""
        FROM
            nl 
        SELECT MIN(date::DATE + start_time::TIME) AS start_date, MAX(date::DATE + end_time::TIME) AS end_date
        WHERE
            vessel = '{select_report.value}'
            AND date BETWEEN '{start_date.value}' AND '{end_date.value}'
        AND service LIKE '%OSS%'
        """
    )
    return


@app.cell(hide_code=True)
def _(electricity):
    _df = mo.sql(
        f"""
        FROM electricity
        """
    )
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()

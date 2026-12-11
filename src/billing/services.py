import polars as pl

from src.datasets.price_list import price_table
from type_casting import PolarsEnum


class ServiceType(PolarsEnum):
    """Types of service"""

    berth_dues = "Berth Dues"
    bin_dispatch = "Bin Dispatch"
    by_catch = "By Catch"
    cold_store = "CCCS"
    cold_store_stuffing = "Cold Store Stuffing"
    cross_stuffing = "Cross Stuffing"
    depot = "Depot"
    electricity = "Electricity"
    vessel_unloading = "Net List"
    pre_trip_inspection = "PTI"
    salt = "Salt"
    stevedoring = "Stevedoring"
    transfer = "Transfer"


def get_price_by_type(service_type: ServiceType) -> pl.LazyFrame:
    """Filter the price table by ServiceType"""
    return price_table().filter(pl.col("service_type").eq(service_type))


def get_price(services: list[str] | None = None) -> pl.DataFrame:
    """Get the price table, optionally filtered by a list of services."""
    df = price_table()
    if services is None:
        return df.collect()
    return df.filter(pl.col("service").is_in(services)).collect()

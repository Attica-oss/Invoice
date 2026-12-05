"""
dates.py: Module for handling date and time-related operations and calculations.

This module provides utilities for working with dates, including:
- Custom Year class for year validation
- Enums for months and day names
- Functions for date range calculations
- Weekly table generation
- Public holiday calculations
- Month name to number conversions
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from enum import Enum
from typing import Literal

import polars as pl
from dateutil.relativedelta import relativedelta
from duckdb import dtype

from .polars_enum import PolarsEnum

MonthName = Literal[
    "JANUARY",
    "FEBRUARY",
    "MARCH",
    "APRIL",
    "MAY",
    "JUNE",
    "JULY",
    "AUGUST",
    "SEPTEMBER",
    "OCTOBER",
    "NOVEMBER",
    "DECEMBER",
]

# Maximum Time
UPPER_BOUND_SPECIAL_DAY: time = time(16, 0, 0)
UPPER_BOUND: time = time(17, 0, 0)
MIDNIGHT: time = time(0, 0, 0)
LOWER_BOUND: time = time(7, 59, 59)
NULL_DURATION: pl.Expr = pl.duration(days=0, hours=0, minutes=0, seconds=0)
# Preferred name. NULL_DURATION is kept as a backwards-compatible alias --
# both are a zero-length duration.
ZERO_DURATION: pl.Expr = NULL_DURATION


class Year(int):
    """
    Represents a year with validation for a specific range.
    """

    min_year: int = 2000
    max_year: int = 3000

    def __new__(cls, value):
        """
        Custom constructor to validate the year value.

        Args:
            value (int): The year value to be validated.

        Raises:
            ValueError: If the year is outside the valid range.
        """
        if not Year.min_year <= value <= Year.max_year:
            raise ValueError(f"Year must be between {Year.min_year} - {Year.max_year}")
        return super().__new__(cls, value)

    @staticmethod
    def date_range_for_a_year(year: int) -> tuple[date, date]:
        """
        Calculates the start and end date of a given year, returning a tuple containing
        (start_date, end_date) or None if the year is invalid.

        Args:
            year (Year): The year for which to calculate the date range.

        Returns:
            tuple[date, date] | None: A tuple containing the start and end date for the year,
                                    or None if the year is invalid.
        """
        start_of_year: date = date(year, 1, 1)
        end_of_year: date = date(year, 12, 31)
        return start_of_year, end_of_year


# Constants
CURRENT_DATE: date = datetime.now(tz=UTC).date()
CURRENT_YEAR: Year = Year(CURRENT_DATE.year)
START_OF_YEAR: date = Year.date_range_for_a_year(CURRENT_YEAR)[0]
END_OF_YEAR: date = Year.date_range_for_a_year(CURRENT_YEAR)[1]


class Month(Enum):
    """
    Enum representing months with their corresponding numbers.

    This enum provides a mapping between month names and their numerical representations.
    It also includes class methods for conversion between names and numbers.
    """

    JANUARY = 1
    FEBRUARY = 2
    MARCH = 3
    APRIL = 4
    MAY = 5
    JUNE = 6
    JULY = 7
    AUGUST = 8
    SEPTEMBER = 9
    OCTOBER = 10
    NOVEMBER = 11
    DECEMBER = 12

    @classmethod
    def from_name(cls, name: MonthName) -> Month:
        """Convert a month name to a Month enum member."""
        return cls[name.upper()]

    @classmethod
    def from_number(cls, number: int) -> Month:
        """Convert a month number to a Month enum member."""
        return cls(number)

    @classmethod
    def to_number(cls, name: MonthName) -> int:
        """Convert a month name to its corresponding number."""
        return cls[name].value


class DayName(PolarsEnum):
    """
    Enum representing day names including PH (Public Holiday).

    This enum provides a standardized way to represent days of the week
    and public holidays in the system.
    """

    PH = "PH"
    SUN = "Sun"
    MON = "Mon"
    TUE = "Tue"
    WED = "Wed"
    THU = "Thu"
    FRI = "Fri"
    SAT = "Sat"

    @classmethod
    def special_days(cls) -> list[DayName]:
        return [cls.SUN, cls.PH]

    @classmethod
    def implode(cls) -> list[str]:
        return [day.value for day in cls.special_days()]


# List of special days
SPECIAL_DAYS: list[DayName] = DayName.special_days()


def create_weekly_table(year: Year) -> pl.DataFrame:
    """
    Creates a weekly table for a given year.

    This function takes a Year object and generates a Polars DataFrame containing
    a weekly breakdown for the year. The DataFrame includes columns for:

    - date: The date for each day within the year.
    - day_of_year: The day of the year (cumulative count starting from 1).
    - week_num: The corresponding week number for each date.
    - start_date: The starting date of the week (minimum date within the week).
    - end_date: The ending date of the week (maximum date within the week).

    Args:
        year (Year): The Year object representing the year for which to create the weekly table.

    Returns:
        pl.DataFrame: A Polars DataFrame containing the weekly breakdown information.
    """

    start, end = Year.date_range_for_a_year(year)

    return (
        pl.datetime_range(start=start, end=end, interval="1d", eager=True)
        .dt.date()
        .alias("date")
        .to_frame()
        .with_columns(day_of_year=pl.col("date").cum_count().add(1))
        .with_columns(
            week_num=pl.when(pl.col("date").dt.weekday() == 0)
            .then(pl.col("day_of_year"))
            .otherwise(pl.col("day_of_year").floordiv(7) + 1)
            .cast(pl.Int32)
        )
        .filter(pl.col("date") >= start)
        .group_by("week_num")
        .agg(
            pl.col("date").min().alias("start_date"),
            pl.col("date").max().alias("end_date"),
        )
        .sort(by="week_num")
    )


def month_range(month_name: MonthName, year: Year = CURRENT_YEAR) -> tuple[date, date]:
    """
    Calculates the start and end date of a given month within a specified year.

    This function takes a MonthName enum member and an optional Year object.
    If no year is provided, the current year is used.

    Args:
        month_number (MonthName): The enum member representing the month (e.g., MonthName.JANUARY).
        year (Year, optional): The Year object representing the year (defaults to current year).

    Returns:
        tuple[date, date]: A tuple containing the start and end date of the month.
    """
    month_number: int = Month.to_number(month_name)

    start_of_month = date(year, month_number, 1)
    end_of_month = start_of_month + relativedelta(months=1, days=-1)
    return (start_of_month, end_of_month)


# To move these functions to the date module
def get_monthly_range(month: MonthName) -> int:
    """Turns a month name to it's corresponding month number"""
    return Month.to_number(month)


def get_2_months_range(month: str) -> tuple[date, date]:
    """Include previous month"""
    start = month_range(month)[0] + relativedelta(months=-1)
    end = month_range(month)[1]
    return start, end


# ---------------------------------------------------------------------------#
#                               DATE FUNCTION                               #
# ---------------------------------------------------------------------------#


def date_string_to_date(date_string: str) -> date:
    """Converts a date string in YYYY-MM-DD format to a date object."""
    return date.fromisoformat(date_string)


def stop_over_date_range(start_date: date, end_date: date) -> tuple[date, date]:
    """
    Makes a tuple of start and end date for a stop over.
    """
    return start_date, end_date


NEW_FIXED_HOLIDAY_START: int = 2026
NEW_FIXED_HOLIDAY_MONTH: int = 2
NEW_FIXED_HOLIDAY_DAY: int = 1


def __get_public_holidays(year: int) -> list[date]:
    """Calculates the public holidays for a given year."""
    holidays: set[date] = set()

    fixed_holidays = {
        date(year, 1, 1),
        date(year, 1, 2),
        date(year, 5, 1),
        date(year, 6, 18),
        date(year, 6, 29),
        date(year, 8, 15),
        date(year, 11, 1),
        date(year, 12, 8),
        date(year, 12, 25),
    }

    if year >= NEW_FIXED_HOLIDAY_START:
        fixed_holidays.add(date(year, NEW_FIXED_HOLIDAY_MONTH, NEW_FIXED_HOLIDAY_DAY))

    holidays |= fixed_holidays

    # One-time holidays (only add for that year)
    one_time = {
        2025: {
            date(2025, 10, 11),
            date(2025, 10, 13),
            date(2025, 10, 27),
        },
        2026: {
            date(2026, 6, 30),
        },
    }
    holidays |= one_time.get(year, set())

    # Easter calculation (same logic you had)
    a = year % 19
    b = year // 100
    c = year % 100
    d = (19 * a + b - b // 4 - ((b - (b + 8) // 25 + 1) // 3) + 15) % 30
    e = (32 + 2 * (b % 4) + 2 * (c // 4) - d - (c % 4)) % 7
    f = d + e - 7 * ((a + 11 * d + 22 * e) // 451) + 114
    month = f // 31
    day = f % 31 + 1

    easter = date(year, month, day)
    holidays |= {
        easter,  # Easter Sunday
        easter + timedelta(days=1),  # Easter Monday
        easter - timedelta(days=1),  # Holy Saturday
        easter - timedelta(days=2),  # Good Friday
        easter + timedelta(days=60),  # Corpus Christi
    }

    # Monday-after if fixed holiday is Sunday
    for h in fixed_holidays:
        if h.weekday() == 6:  # Sunday
            holidays.add(h + timedelta(days=1))

    return sorted(holidays)


def public_holiday(year: int = CURRENT_YEAR) -> pl.Series:
    """
    Docstring for public_holiday

    :param year: Description
    :type year: int
    :return: Description
    :rtype: Series
    """
    prev_year, next_year = year - 1, year + 1
    all_days = (
        __get_public_holidays(prev_year)
        + __get_public_holidays(year)
        + __get_public_holidays(next_year)
    )
    # extra safety: unique again across years
    return pl.Series(sorted(set(all_days)))


@pl.api.register_expr_namespace("days")
class Days:
    """Creates the days name space"""

    def __init__(self, expr: pl.Expr) -> None:
        self._expr = expr

    def add_day_name(self) -> pl.Expr:
        """adds a day name to a dataframe"""
        return (
            (
                pl.when(self._expr.is_in(public_holiday().implode()))
                .then(pl.lit("PH"))
                .otherwise(self._expr.dt.to_string(format="%a"))
            )
            .cast(dtype=DayName.enum_dtype())
            .alias("day_name")
        )


# stand alone day name function
#
def add_day_name(date_column: pl.Expr) -> pl.Expr:
    """Gets the day name based on a date and include PH"""
    return (
        pl.when(date_column.is_in(public_holiday().implode()))
        .then(pl.lit("PH"))
        .otherwise(date_column.dt.to_string(format="%a"))
        .cast(dtype=DayName.enum_dtype())
        .alias("day_name")
    )


# ---------------------------------------------------------------------------#
#                               TIME FUNCTION                               #
# ---------------------------------------------------------------------------#


type FrameT = pl.DataFrame | pl.LazyFrame


def duration_to_hhmm(
    df: FrameT,
    duration_columns: str | list[str] | None = None,
) -> FrameT:
    """Convert Duration columns to "HH:MM" strings.

    Hours are *total* hours, so values of 24 h and above render correctly
    (e.g. ``26:45``) -- the previous ``str.to_time`` cast broke on any
    total >= 24 h. Nulls stay null. Negative durations render with a
    leading minus (e.g. ``-01:30``); if you see one, upstream interval
    logic is wrong.

    Args:
        df: DataFrame or LazyFrame.
        duration_columns: Column name(s) to convert. If None, converts
            every Duration column in the schema.

    Returns:
        Same frame type, with the selected columns as Utf8 strings.
    """
    schema = df.collect_schema()

    if duration_columns is None:
        duration_columns = [
            name for name, dtype in schema.items() if isinstance(dtype, pl.Duration)
        ]
    elif isinstance(duration_columns, str):
        duration_columns = [duration_columns]

    missing = [c for c in duration_columns if c not in schema]
    if missing:
        raise ValueError(f"duration_to_hhmm: columns not in frame: {missing}")

    if not duration_columns:
        return df

    def hhmm_expr(col: str) -> pl.Expr:
        total_minutes = pl.col(col).dt.total_minutes()
        sign = pl.when(total_minutes < 0).then(pl.lit("-")).otherwise(pl.lit(""))
        magnitude = total_minutes.abs()
        hours = magnitude.floordiv(60).cast(pl.Utf8).str.zfill(2)
        minutes = magnitude.mod(60).cast(pl.Utf8).str.zfill(2)
        # when/then propagates null for null inputs automatically.
        return (sign + hours + pl.lit(":") + minutes).alias(col)

    return df.with_columns([hhmm_expr(col) for col in duration_columns])

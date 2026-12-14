"""Data-quality primitives: row-level rules (quarantine) and dataset-level assertions (fail fast)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


class DataQualityError(AssertionError):
    pass


def split_valid_invalid(df: DataFrame, rules: dict[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Split rows by named rules. A rule is a boolean Column that must be TRUE for a valid row.

    NULL counts as a failure. Invalid rows keep all columns plus `_failed_rules` (array of names),
    so nothing is silently dropped and every rejection is explainable.
    """
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    flagged = df.withColumn(
        "_failed_rules", F.filter(F.array(*checks), lambda x: x.isNotNull())
    )
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    invalid = flagged.filter(F.size("_failed_rules") > 0)
    return valid, invalid


def assert_unique(df: DataFrame, cols: list[str], table: str) -> None:
    dupes = df.groupBy(*cols).count().filter("count > 1").count()
    if dupes:
        raise DataQualityError(f"{table}: {dupes} duplicate key(s) on {cols}")


def assert_not_null(df: DataFrame, cols: list[str], table: str) -> None:
    for c in cols:
        n = df.filter(F.col(c).isNull()).count()
        if n:
            raise DataQualityError(f"{table}: {n} NULL(s) in required column '{c}'")


def assert_non_empty(df: DataFrame, table: str) -> None:
    if df.limit(1).count() == 0:
        raise DataQualityError(f"{table}: table is empty")

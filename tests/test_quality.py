import pytest
from pyspark.sql import functions as F

from olist_pipeline.quality import (
    DataQualityError,
    assert_not_null,
    assert_unique,
    split_valid_invalid,
)


def test_split_valid_invalid_names_failed_rules(spark):
    df = spark.createDataFrame([(1, 10), (2, -1), (None, 5)], "id int, v int")
    valid, invalid = split_valid_invalid(
        df, {"id_present": F.col("id").isNotNull(), "v_positive": F.col("v") > 0}
    )
    assert valid.count() == 1
    bad = {r["v"]: r["_failed_rules"] for r in invalid.collect()}
    assert bad[-1] == ["v_positive"]
    assert bad[5] == ["id_present"]


def test_assert_unique_raises_on_duplicates(spark):
    df = spark.createDataFrame([(1,), (1,)], "id int")
    with pytest.raises(DataQualityError):
        assert_unique(df, ["id"], "t")


def test_assert_not_null_raises(spark):
    df = spark.createDataFrame([(None,)], "id int")
    with pytest.raises(DataQualityError):
        assert_not_null(df, ["id"], "t")

import pytest

from olist_pipeline.config import Settings
from olist_pipeline.sample_data import generate_sample_dataset
from olist_pipeline.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    # parquet locally: Delta's jars come from Maven at runtime. Delta is the default in real runs.
    session = get_spark("olist-tests", table_format="parquet", shuffle_partitions=2)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample_raw_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("raw")
    generate_sample_dataset(d, n_orders=400, seed=7)
    return d


@pytest.fixture()
def settings(tmp_path, sample_raw_dir):
    return Settings(raw_dir=sample_raw_dir, base_dir=tmp_path / "lake", table_format="parquet")


@pytest.fixture(scope="session")
def built_lake(spark, sample_raw_dir, tmp_path_factory):
    """Run Bronze -> Silver -> Gold once for the whole session."""
    from olist_pipeline.bronze import run_bronze
    from olist_pipeline.gold import run_gold
    from olist_pipeline.silver import run_silver

    s = Settings(raw_dir=sample_raw_dir, base_dir=tmp_path_factory.mktemp("lake"), table_format="parquet")
    run_bronze(spark, s)
    stats = run_silver(spark, s)
    run_gold(spark, s)
    return s, stats

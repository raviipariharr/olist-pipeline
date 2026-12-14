import pandas as pd
import pytest

from olist_pipeline.extract import (
    SOURCE_FILES,
    MissingSourceError,
    file_checksum,
    list_source_files,
    read_raw_csv,
)


def test_list_source_files_finds_all(sample_raw_dir):
    assert set(list_source_files(sample_raw_dir)) == set(SOURCE_FILES)


def test_list_source_files_raises_when_missing(tmp_path):
    with pytest.raises(MissingSourceError):
        list_source_files(tmp_path)


def test_checksum_is_stable_and_content_sensitive(tmp_path):
    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    a.write_text("x\n1\n")
    b.write_text("x\n2\n")
    assert file_checksum(a) == file_checksum(a)
    assert file_checksum(a) != file_checksum(b)


def test_raw_read_keeps_strings_and_multiline_reviews(spark, sample_raw_dir):
    path = list_source_files(sample_raw_dir)["order_reviews"]
    df = read_raw_csv(spark, path)
    assert {f.dataType.simpleString() for f in df.schema.fields} == {"string"}
    assert df.count() == len(pd.read_csv(path))  # multiline comments must not split rows

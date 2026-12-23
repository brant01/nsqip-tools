"""Tests for the builder module."""
from unittest.mock import patch

import pytest

import nsqip_tools


def test_build_parquet_dataset_validates_inputs(tmp_path):
    """Test that build_parquet_dataset validates inputs correctly."""
    # Test invalid dataset type
    with pytest.raises(ValueError, match="Invalid dataset_type"):
        nsqip_tools.build_parquet_dataset(
            data_dir=tmp_path,
            dataset_type="invalid"  # type: ignore
        )

    # Test non-existent directory
    fake_path = tmp_path / "does_not_exist"
    with pytest.raises(ValueError, match="does not exist"):
        nsqip_tools.build_parquet_dataset(
            data_dir=fake_path,
            dataset_type="adult"
        )


def test_build_parquet_dataset_creates_output_dir(tmp_path):
    """Test that build_parquet_dataset creates output directory if needed."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    # Create a dummy text file
    (data_dir / "nsqip_test.txt").write_text("col1\tcol2\nval1\tval2")

    output_dir = tmp_path / "output"

    # Mock the actual parquet creation to avoid needing real data
    with patch('nsqip_tools.builder.create_parquet_from_text'):
        with patch('nsqip_tools.builder.apply_transformations'):
            with patch('nsqip_tools.builder._verify_case_counts'):
                result = nsqip_tools.build_parquet_dataset(
                    data_dir=data_dir,
                    output_dir=output_dir,
                    dataset_type="adult",
                    generate_dictionary=False
                )

    assert output_dir.exists()


def test_expected_case_counts():
    """Test that expected case counts are defined correctly."""
    from nsqip_tools.constants import EXPECTED_CASE_COUNTS

    # Check structure
    assert "adult" in EXPECTED_CASE_COUNTS
    assert "pediatric" in EXPECTED_CASE_COUNTS

    # Check some known values
    assert EXPECTED_CASE_COUNTS["adult"]["2021"] == 983851
    assert EXPECTED_CASE_COUNTS["pediatric"]["2022"] == 146331

    # Check 2005/2006 combined year
    adult = EXPECTED_CASE_COUNTS["adult"]
    assert adult["2005"] + adult["2006"] == 152490


def _write_puf(path, year, rows):
    header = "CASEID\tOPERYR\tAGE\tCPT\tOPTIME\tIMMUNO_CAT"
    path.write_text("\n".join([header, *rows]).replace("{y}", str(year)))


def test_build_end_to_end(tmp_path):
    """Build two synthetic years and check the result can be queried."""
    _write_puf(tmp_path / "acs_nsqip_puf21.txt", 2021,
               ["1\t{y}\t90+\t69930\t120\tA, B", "2\t{y}\t45\t69930\t-99\t"])
    _write_puf(tmp_path / "acs_nsqip_puf22.txt", 2022,
               ["3\t{y}\t60\t42415\t95.5\tNULL"])

    result = nsqip_tools.build_parquet_dataset(tmp_path)

    df = nsqip_tools.load_data(result["parquet_dir"]).sort("CASEID").collect()
    assert df["AGE_AS_INT"].to_list() == [90, 45, 60]
    assert df["OPTIME"].to_list() == [120.0, None, 95.5]
    assert df["ALL_CPT_CODES"].to_list() == [["69930"], ["69930"], ["42415"]]
    assert df["HAS_FREE_FLAP"].to_list() == [False, False, False]
    # No work RVU columns in these files, so no total rather than a false 0
    assert "WORK_RVU_TOTAL" not in df.columns
    assert result["dictionary"].exists()
    assert "Transforming adult_2021.parquet" in result["log"].read_text()


def test_build_fails_when_a_year_fails(tmp_path):
    """A year that cannot be converted must not be skipped quietly."""
    _write_puf(tmp_path / "acs_nsqip_puf21.txt", 2021, ["1\t{y}\t45\t69930\t1\t"])
    _write_puf(tmp_path / "acs_nsqip_puf21_copy.txt", 2021,
               ["2\t{y}\t45\t69930\t1\t"])
    with pytest.raises(RuntimeError, match="1 of 2 files failed.*puf21_copy"):
        nsqip_tools.build_parquet_dataset(tmp_path)

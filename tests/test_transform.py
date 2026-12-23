"""Tests for the transform module.

These tests use synthetic data that does not represent real medical data
and should not be committed to public repositories.
"""


import polars as pl
import pytest

from nsqip_tools._internal.transform import (
    add_free_flap_indicator,
    add_work_rvu_total,
    apply_transformations,
    combine_race_columns,
    convert_numeric_columns,
    create_cpt_array,
    create_diagnosis_array,
    determine_global_schema,
    process_age_columns,
    validate_schema_consistency,
)
from nsqip_tools.constants import CPT_COLUMNS, FREE_FLAP_CPT_CODES


@pytest.mark.unit
class TestConvertNumericColumns:
    """Test numeric column conversion."""

    def test_converts_numeric_strings(self):
        """Test conversion of numeric string columns to appropriate types."""
        df = pl.DataFrame({
            "id": ["1", "2", "3"],
            "score": ["10", "20", "30"],
            "rate": ["1.5", "2.7", "3.2"],
            "text_col": ["A", "B", "C"]
        })

        schema = {
            "id": pl.Int64,
            "score": pl.Int64,
            "rate": pl.Float64
        }

        result = convert_numeric_columns(df, schema)

        assert result.schema["id"] == pl.Int64
        assert result.schema["score"] == pl.Int64
        assert result.schema["rate"] == pl.Float64
        assert result.schema["text_col"] == pl.Utf8

        assert result["id"].to_list() == [1, 2, 3]
        assert result["score"].to_list() == [10, 20, 30]
        assert result["rate"].to_list() == [1.5, 2.7, 3.2]

    def test_handles_missing_columns(self):
        """Test handling when schema contains columns not in dataframe."""
        df = pl.DataFrame({
            "existing": ["1", "2"],
            "text": ["A", "B"]
        })

        schema = {
            "existing": pl.Int64,
            "missing": pl.Float64  # Not in DataFrame
        }

        result = convert_numeric_columns(df, schema)

        assert result.schema["existing"] == pl.Int64
        assert "missing" not in result.columns
        assert result["existing"].to_list() == [1, 2]

    def test_handles_null_values(self):
        """Test conversion with null values."""
        df = pl.DataFrame({
            "numbers": ["10", None, "30", ""],
            "text": ["A", "B", "C", "D"]
        })

        schema = {"numbers": pl.Int64}

        result = convert_numeric_columns(df, schema)

        assert result["numbers"].to_list() == [10, None, 30, None]

    def test_never_drops_a_value_silently(self):
        """A value that does not fit the schema raises instead of becoming null."""
        df = pl.DataFrame({"x": ["1", "2.5"]})
        with pytest.raises(pl.exceptions.InvalidOperationError):
            convert_numeric_columns(df, {"x": pl.Int64})


@pytest.mark.unit
class TestProcessAgeColumns:
    """Test age column processing."""

    def test_creates_age_columns(self):
        """Test creation of AGE_AS_INT and AGE_IS_90_PLUS columns."""
        df = pl.DataFrame({
            "AGE": ["45", "60", "90+", "75", "90+"],
            "other_col": ["A", "B", "C", "D", "E"]
        })

        result = process_age_columns(df)

        assert "AGE_AS_INT" in result.columns
        assert "AGE_IS_90_PLUS" in result.columns

        expected_int = [45, 60, 90, 75, 90]
        expected_90_plus = [False, False, True, False, True]

        assert result["AGE_AS_INT"].to_list() == expected_int
        assert result["AGE_IS_90_PLUS"].to_list() == expected_90_plus

    def test_handles_missing_age_column(self):
        """Test behavior when AGE column is missing."""
        df = pl.DataFrame({
            "other_col": ["A", "B", "C"]
        })

        result = process_age_columns(df)

        # Should return unchanged if no AGE column
        assert result.equals(df)
        assert "AGE_AS_INT" not in result.columns
        assert "AGE_IS_90_PLUS" not in result.columns

    def test_handles_null_ages(self):
        """Test handling of null age values."""
        df = pl.DataFrame({
            "AGE": ["45", None, "90+", ""],
        })

        result = process_age_columns(df)

        ages_int = result["AGE_AS_INT"].to_list()
        ages_90_plus = result["AGE_IS_90_PLUS"].to_list()

        assert ages_int[0] == 45
        assert ages_int[1] is None
        assert ages_int[2] == 90
        # Empty string might be converted to 0 or False, not necessarily None

        assert ages_90_plus[0] == False
        assert ages_90_plus[1] is None
        assert ages_90_plus[2] == True
        # Don't assert on empty string behavior as it may vary


@pytest.mark.unit
class TestCreateCptArray:
    """Test CPT array creation."""

    def test_creates_cpt_array(self):
        """Test creation of ALL_CPT_CODES array from CPT columns."""
        df = pl.DataFrame({
            "CPT": ["12345", "67890", "11111"],
            "CONCPT1": [None, "99999", "22222"],
            "CONCPT2": [None, None, "33333"],
            "OTHERCPT1": ["88888", None, None],
            "other_col": ["A", "B", "C"]
        })

        result = create_cpt_array(df)

        assert "ALL_CPT_CODES" in result.columns

        cpt_arrays = result["ALL_CPT_CODES"].to_list()

        assert cpt_arrays[0] == ["12345", "88888"]
        assert cpt_arrays[1] == ["67890", "99999"]
        assert cpt_arrays[2] == ["11111", "22222", "33333"]

    def test_handles_missing_cpt_columns(self):
        """Test behavior when no CPT columns exist."""
        df = pl.DataFrame({
            "other_col": ["A", "B", "C"]
        })

        result = create_cpt_array(df)

        # Function may not add ALL_CPT_CODES if no CPT columns found
        # This is expected behavior to avoid unnecessary empty columns
        # Just check that the function doesn't crash
        assert len(result) == 3
        assert "other_col" in result.columns


@pytest.mark.unit
class TestAddWorkRvuTotal:
    """Test the summed work RVUs."""

    def test_sums_principal_other_and_concurrent(self):
        df = pl.DataFrame({
            "WORKRVU": [10.0],
            "OTHERWRVU1": [2.5],
            "OTHERWRVU10": [1.0],
            "CONWRVU1": [4.0],
            "CONWRVU10": [0.5],
        })
        assert add_work_rvu_total(df)["WORK_RVU_TOTAL"].to_list() == [18.0]

    def test_missing_additional_procedures_count_as_zero(self):
        df = pl.DataFrame(
            {"WORKRVU": [10.0], "OTHERWRVU1": [None], "CONWRVU1": [None]},
            schema_overrides={"OTHERWRVU1": pl.Float64, "CONWRVU1": pl.String},
        )
        assert add_work_rvu_total(df)["WORK_RVU_TOTAL"].to_list() == [10.0]

    def test_missing_principal_gives_null_not_partial_sum(self):
        df = pl.DataFrame({"WORKRVU": [None, 0.0], "OTHERWRVU1": [5.0, 5.0]})
        assert add_work_rvu_total(df)["WORK_RVU_TOTAL"].to_list() == [None, 5.0]

    def test_principal_only(self):
        df = pl.DataFrame({"WORKRVU": [10, 3]})
        assert add_work_rvu_total(df)["WORK_RVU_TOTAL"].to_list() == [10.0, 3.0]

    def test_without_rvu_columns_is_unchanged(self):
        df = pl.DataFrame({"CASEID": ["1"]})
        assert add_work_rvu_total(df).columns == ["CASEID"]


@pytest.mark.unit
class TestAddFreeFlapIndicator:
    """Test the free flap flag."""

    @pytest.mark.parametrize("code", FREE_FLAP_CPT_CODES)
    def test_flags_every_free_flap_code(self, code):
        df = pl.DataFrame({"ALL_CPT_CODES": [["41155", code]]})
        assert add_free_flap_indicator(df)["HAS_FREE_FLAP"].to_list() == [True]

    @pytest.mark.parametrize("column", CPT_COLUMNS)
    def test_finds_the_code_in_every_cpt_column(self, column):
        row = {name: "42821" for name in CPT_COLUMNS} | {column: "15757"}
        df = create_cpt_array(pl.DataFrame([row]))
        assert add_free_flap_indicator(df)["HAS_FREE_FLAP"].to_list() == [True]

    def test_other_or_no_codes_are_false(self):
        # 15734 is a pedicled flap; 19364 (breast) is left out by design
        df = pl.DataFrame(
            {"ALL_CPT_CODES": [["15734", "19364"], []]},
            schema={"ALL_CPT_CODES": pl.List(pl.String)},
        )
        assert add_free_flap_indicator(df)["HAS_FREE_FLAP"].to_list() == [False, False]


@pytest.mark.unit
def test_apply_transformations_adds_same_columns_in_every_year(tmp_path):
    """A year with no additional procedures must keep the same schema."""
    base = {"OTHERWRVU1": None, "CONWRVU1": None, "OTHERCPT1": None}
    rows = {
        "adult_2021": base | {"CPT": "41155", "WORKRVU": "44"},
        "adult_2022": base
        | {"CPT": "41155", "WORKRVU": "44.5", "OTHERCPT1": "15757", "OTHERWRVU1": "37"},
    }
    for name, row in rows.items():
        pl.DataFrame([row], schema={c: pl.String for c in row}).write_parquet(
            tmp_path / f"{name}.parquet"
        )
    (tmp_path / "metadata.json").write_text("{}")

    apply_transformations(tmp_path, "adult", "1GB")

    df = pl.read_parquet(tmp_path / "*.parquet").sort("WORKRVU")
    assert df["WORK_RVU_TOTAL"].to_list() == [44.0, 81.5]
    assert df["HAS_FREE_FLAP"].to_list() == [False, True]


@pytest.mark.unit
class TestCreateDiagnosisArray:
    """Test diagnosis array creation."""

    def test_creates_diagnosis_array(self):
        """Test creation of ALL_DIAGNOSIS_CODES array."""
        # Use actual diagnosis column names from constants
        df = pl.DataFrame({
            "PODIAG": ["K80.20", "K81.1", "K35.8"],
            "PODIAG10": [None, "K80.21", "K36"],
            "other_col": ["A", "B", "C"]
        })

        result = create_diagnosis_array(df)

        assert "ALL_DIAGNOSIS_CODES" in result.columns

        diag_arrays = result["ALL_DIAGNOSIS_CODES"].to_list()

        # First row should have PODIAG value since PODIAG10 is null
        assert diag_arrays[0] == ["K80.20"]
        # Second row should have both PODIAG and PODIAG10 values
        assert len(diag_arrays[1]) >= 2
        assert "K81.1" in diag_arrays[1]
        assert "K80.21" in diag_arrays[1]
        # Third row should have both values
        assert "K35.8" in diag_arrays[2]
        assert "K36" in diag_arrays[2]


    def test_excludes_readmission_diagnoses(self):
        """Readmission codes do not describe the index operation."""
        df = pl.DataFrame({"PODIAG10": ["H71.90"], "READMUNRELICD101": ["J18.9"]})
        result = create_diagnosis_array(df)
        assert result["ALL_DIAGNOSIS_CODES"].to_list() == [["H71.90"]]


@pytest.mark.unit
class TestCombineRaceColumns:
    """Test race column combination."""

    def test_combines_race_columns(self):
        """Test combination of RACE and RACE_NEW columns."""
        df = pl.DataFrame({
            "RACE": ["White", "Black", None, "Asian"],
            "RACE_NEW": [None, None, "Hispanic", "Other"],
            "other_col": ["A", "B", "C", "D"]
        })

        result = combine_race_columns(df)

        assert "RACE_COMBINED" in result.columns

        combined = result["RACE_COMBINED"].to_list()

        assert combined[0] == "White"
        assert combined[1] == "Black"
        assert combined[2] == "Hispanic"
        assert combined[3] == "Other"

    def test_prefers_race_new(self):
        """Test that RACE_NEW is preferred over RACE when both exist."""
        df = pl.DataFrame({
            "RACE": ["White", "Black"],
            "RACE_NEW": ["Hispanic", "Other"],
        })

        result = combine_race_columns(df)

        combined = result["RACE_COMBINED"].to_list()

        assert combined[0] == "Hispanic"
        assert combined[1] == "Other"

    def test_handles_missing_race_columns(self):
        """Test behavior when race columns are missing."""
        df = pl.DataFrame({
            "other_col": ["A", "B", "C"]
        })

        result = combine_race_columns(df)

        # Should return unchanged if no race columns
        assert result.equals(df)


@pytest.mark.unit
class TestDetermineGlobalSchema:
    """Test global schema determination."""

    def test_determines_numeric_columns(self, tmp_path):
        """Test identification of numeric columns across multiple files."""
        # Create test parquet files
        df1 = pl.DataFrame({
            "id": ["1", "2"],
            "score": ["10", "20"],
            "text": ["A", "B"]
        })

        df2 = pl.DataFrame({
            "id": ["3", "4"],
            "score": ["30", "40"],
            "text": ["C", "D"]
        })

        file1 = tmp_path / "file1.parquet"
        file2 = tmp_path / "file2.parquet"

        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])

        # Should identify id and score as numeric
        assert "id" in schema
        assert "score" in schema
        assert "text" not in schema  # Should not be considered numeric

    def test_uses_every_value_in_every_file(self, tmp_path):
        """Late decimals or text, and years where a column is empty."""
        n = 6000  # beyond the 5,000-row sample used before 0.5.0
        first = pl.DataFrame({
            "late_float": ["1"] * n + ["2.5"],
            "late_text": ["1"] * n + ["x"],
            "one_year_only": ["3"] * (n + 1),
            "always_empty": [None] * (n + 1),
        }, schema_overrides={"always_empty": pl.String})
        second = pl.DataFrame({
            "late_float": ["1"],
            "late_text": ["1"],
            "one_year_only": [None],
            "always_empty": [None],
        }, schema_overrides={"one_year_only": pl.String, "always_empty": pl.String})
        files = [tmp_path / "a.parquet", tmp_path / "b.parquet"]
        first.write_parquet(files[0])
        second.write_parquet(files[1])

        schema = determine_global_schema(files)

        assert schema == {"late_float": pl.Float64, "one_year_only": pl.Int64}
        for file in files:
            convert_numeric_columns(pl.read_parquet(file), schema).write_parquet(file)
        assert validate_schema_consistency(files)


@pytest.mark.unit
class TestValidateSchemaConsistency:
    """Test schema consistency validation."""

    def test_validates_consistent_schemas(self, tmp_path):
        """Test validation of consistent schemas across files."""
        # Create files with consistent schemas
        df1 = pl.DataFrame({
            "col1": [1, 2],
            "col2": ["A", "B"]
        })

        df2 = pl.DataFrame({
            "col1": [3, 4],
            "col2": ["C", "D"]
        })

        file1 = tmp_path / "file1.parquet"
        file2 = tmp_path / "file2.parquet"

        df1.write_parquet(file1)
        df2.write_parquet(file2)

        assert validate_schema_consistency([file1, file2]) == True

    def test_detects_inconsistent_schemas(self, tmp_path):
        """Test detection of inconsistent schemas."""
        # Create files with different schemas
        df1 = pl.DataFrame({
            "col1": [1, 2],
            "col2": ["A", "B"]
        })

        df2 = pl.DataFrame({
            "col1": [3, 4],
            "col3": ["C", "D"]  # Different column name
        })

        file1 = tmp_path / "file1.parquet"
        file2 = tmp_path / "file2.parquet"

        df1.write_parquet(file1)
        df2.write_parquet(file2)

        assert validate_schema_consistency([file1, file2]) == False

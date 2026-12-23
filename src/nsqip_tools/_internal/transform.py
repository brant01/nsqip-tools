"""Transformation functions for NSQIP data using Polars."""
import json
import logging
from collections.abc import Mapping
from pathlib import Path

import polars as pl

from ..constants import (
    ADDITIONAL_WORK_RVU_COLUMNS,
    AGE_AS_INT_FIELD,
    AGE_FIELD,
    AGE_IS_90_PLUS_FIELD,
    AGE_NINETY_PLUS,
    ALL_CPT_CODES_FIELD,
    ALL_DIAGNOSIS_CODES_FIELD,
    COMMA_SEPARATED_COLUMNS,
    CPT_COLUMNS,
    DIAGNOSIS_COLUMNS,
    FREE_FLAP_CPT_CODES,
    HAS_FREE_FLAP_FIELD,
    NEVER_NUMERIC,
    PRINCIPAL_WORK_RVU_COLUMN,
    RACE_COMBINED_FIELD,
    RACE_FIELD,
    RACE_NEW_FIELD,
    WORK_RVU_TOTAL_FIELD,
)

logger = logging.getLogger(__name__)

# Columns read at once when choosing types, to limit memory on wide files
_SCHEMA_BATCH_SIZE = 25


def apply_transformations(parquet_dir: Path, dataset_type: str, memory_limit: str) -> None:
    """Apply all standard transformations to parquet files.

    Args:
        parquet_dir: Directory containing parquet files
        dataset_type: Type of dataset ("adult" or "pediatric")
        memory_limit: Memory limit for operations (not used in Polars version)
    """
    logger.info(f"Applying transformations to parquet files in {parquet_dir}")

    # First, determine global schema by examining all files
    parquet_files = sorted(parquet_dir.glob("*.parquet"))
    logger.info("Determining global schema for consistent data types...")
    global_schema = determine_global_schema(parquet_files)
    logger.info(f"Global schema determined for {len(global_schema)} numeric columns")

    # Process each parquet file with consistent schema
    for parquet_file in parquet_files:
        logger.info(f"Transforming {parquet_file.name}")

        # Read the parquet file
        df = pl.read_parquet(parquet_file)

        # Apply transformations
        df = convert_numeric_columns(df, global_schema)
        df = process_age_columns(df)
        df = create_cpt_array(df)
        df = create_diagnosis_array(df)
        df = split_comma_separated_columns(df)
        df = combine_race_columns(df)
        df = add_work_rvu_total(df)
        df = add_free_flap_indicator(df)

        # Write back to parquet
        df.write_parquet(parquet_file)
        logger.info(f"Completed transformations for {parquet_file.name}")

    # Update metadata
    metadata_path = parquet_dir / "metadata.json"
    with open(metadata_path) as f:
        metadata = json.load(f)

    metadata["transformations_applied"] = True
    metadata["transformation_version"] = "3.1"

    with open(metadata_path, 'w') as f:
        json.dump(metadata, f, indent=2)

    # Validate schema consistency after transformations
    logger.info("Validating schema consistency across all files...")
    schema_valid = validate_schema_consistency(parquet_files)

    if schema_valid:
        logger.info("✅ All transformations complete - schema validation passed")
        metadata["schema_validation"] = "passed"
    else:
        logger.warning("⚠️  Transformations complete but schema validation failed")
        metadata["schema_validation"] = "failed"

    # Update metadata with validation result
    with open(metadata_path, 'w') as f:
        json.dump(metadata, f, indent=2)


def determine_global_schema(
    parquet_files: list[Path],
) -> dict[str, type[pl.DataType]]:
    """Find the numeric type, if any, that fits each column in every file.

    Every value is checked, not a sample, so a column gets the same type in all
    years. Columns with any non-numeric value, and columns that are empty in
    every file, stay as strings and are left out of the result.

    Args:
        parquet_files: List of parquet files to analyze

    Returns:
        Dictionary mapping column names to Int64 or Float64
    """
    # Per column: number of values, and how many fail to parse as each type
    totals: dict[str, list[int]] = {}

    for parquet_file in parquet_files:
        lf = pl.scan_parquet(parquet_file)
        columns = [
            name
            for name, dtype in lf.collect_schema().items()
            if name not in NEVER_NUMERIC and (dtype == pl.String or dtype.is_numeric())
        ]
        counts: dict[str, int] = {}
        for start in range(0, len(columns), _SCHEMA_BATCH_SIZE):
            exprs = []
            for col in columns[start : start + _SCHEMA_BATCH_SIZE]:
                text = _blank_to_null(col)
                exprs += [
                    text.count().alias(f"{col}|n"),
                    text.cast(pl.Int64, strict=False).count().alias(f"{col}|int"),
                    text.cast(pl.Float64, strict=False).count().alias(f"{col}|float"),
                ]
            counts |= lf.select(exprs).collect().row(0, named=True)

        for col in columns:
            n = counts[f"{col}|n"]
            running = totals.setdefault(col, [0, 0, 0])
            running[0] += n
            running[1] += n - counts[f"{col}|int"]
            running[2] += n - counts[f"{col}|float"]

    schema: dict[str, type[pl.DataType]] = {}
    for col, (n, not_int, not_float) in totals.items():
        if n == 0:
            continue
        if not_int == 0:
            schema[col] = pl.Int64
        elif not_float == 0:
            schema[col] = pl.Float64
    return schema


def _blank_to_null(col: str) -> pl.Expr:
    """Column as stripped text, with empty strings as null."""
    text = pl.col(col).cast(pl.String).str.strip_chars()
    return pl.when(text != "").then(text)


def validate_schema_consistency(parquet_files: list[Path]) -> bool:
    """Validate that all parquet files have consistent schemas after transformation.

    Args:
        parquet_files: List of parquet files to validate

    Returns:
        True if schemas are consistent, False otherwise
    """
    logger = logging.getLogger(__name__)

    if not parquet_files:
        return True

    # Get reference schema from first file
    try:
        reference_schema = pl.scan_parquet(parquet_files[0]).collect_schema()
        logger.info(f"Using {parquet_files[0].name} as reference schema")
    except Exception as e:
        logger.error(f"Could not read reference file {parquet_files[0]}: {e}")
        return False

    # Check all other files against reference
    inconsistencies = []
    for parquet_file in parquet_files[1:]:
        try:
            schema = pl.scan_parquet(parquet_file).collect_schema()

            # Check for column differences
            ref_cols = set(reference_schema.names())
            file_cols = set(schema.names())

            if ref_cols != file_cols:
                missing_in_file = ref_cols - file_cols
                extra_in_file = file_cols - ref_cols
                inconsistencies.append(f"{parquet_file.name}: missing columns {missing_in_file}, extra columns {extra_in_file}")
                continue

            # Check for type differences
            for col in ref_cols:
                ref_type = reference_schema[col]
                file_type = schema[col]
                if ref_type != file_type:
                    inconsistencies.append(f"{parquet_file.name}: column {col} has type {file_type}, expected {ref_type}")

        except Exception as e:
            inconsistencies.append(f"{parquet_file.name}: could not read schema - {e}")

    if inconsistencies:
        logger.error("Schema inconsistencies found:")
        for inconsistency in inconsistencies:
            logger.error(f"  - {inconsistency}")
        return False

    logger.info(f"Schema validation passed for {len(parquet_files)} files")
    return True


def convert_numeric_columns(
    df: pl.DataFrame, global_schema: Mapping[str, type[pl.DataType]]
) -> pl.DataFrame:
    """Cast columns to the numeric types found by ``determine_global_schema``.

    Args:
        df: Input DataFrame
        global_schema: Column names mapped to target data types

    Returns:
        DataFrame with numeric columns converted

    Raises:
        polars.exceptions.InvalidOperationError: If a value does not fit the
            target type. The cast is strict so that no value is lost silently.
    """
    return df.with_columns(
        [
            _blank_to_null(col).cast(dtype, strict=True).alias(col)
            for col, dtype in global_schema.items()
            if col in df.columns and col not in NEVER_NUMERIC
        ]
    )


def process_age_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Process age columns to add integer age and 90+ indicator.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with age columns added
    """
    if AGE_FIELD not in df.columns:
        return df

    # AGE is numeric when a file has no "90+" values
    age = pl.col(AGE_FIELD).cast(pl.String)
    is_90_plus = age == AGE_NINETY_PLUS
    df = df.with_columns(
        pl.when(is_90_plus)
        .then(90)
        .otherwise(age.cast(pl.Int64, strict=False))
        .alias(AGE_AS_INT_FIELD),
        is_90_plus.alias(AGE_IS_90_PLUS_FIELD),
    )

    logger.info(f"Added {AGE_AS_INT_FIELD} and {AGE_IS_90_PLUS_FIELD} columns")
    return df


def create_cpt_array(df: pl.DataFrame) -> pl.DataFrame:
    """Create array of all CPT codes from individual CPT columns.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with CPT array column added
    """
    # Find CPT columns that exist in this dataset
    cpt_cols = [col for col in CPT_COLUMNS if col in df.columns]

    if not cpt_cols:
        logger.warning("No CPT columns found")
        return df

    # Create array of non-null CPT codes
    df = df.with_columns(
        pl.concat_list([pl.col(col) for col in cpt_cols])
        .list.drop_nulls()
        .alias(ALL_CPT_CODES_FIELD)
    )

    logger.info(f"Created {ALL_CPT_CODES_FIELD} from {len(cpt_cols)} CPT columns")
    return df


def create_diagnosis_array(df: pl.DataFrame) -> pl.DataFrame:
    """Create array of all diagnosis codes from individual diagnosis columns.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with diagnosis array column added
    """
    # Find diagnosis columns that exist
    diag_cols = [col for col in DIAGNOSIS_COLUMNS if col in df.columns]

    if not diag_cols:
        logger.warning("No diagnosis columns found")
        return df

    # Create array of non-null diagnosis codes
    df = df.with_columns(
        pl.concat_list([pl.col(col) for col in diag_cols])
        .list.drop_nulls()
        .alias(ALL_DIAGNOSIS_CODES_FIELD)
    )

    logger.info(f"Created {ALL_DIAGNOSIS_CODES_FIELD} from {len(diag_cols)} diagnosis columns")
    return df


def add_work_rvu_total(df: pl.DataFrame) -> pl.DataFrame:
    """Add the summed work RVUs of every procedure in the operation.

    Concurrent procedures may belong to another surgeon or team, so the total
    describes the operation rather than one surgeon. It is a plain sum, without
    multiple-procedure payment reductions.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with the total added; null where the principal procedure has
        no work RVU, because a partial sum would look like a complete one
    """
    if PRINCIPAL_WORK_RVU_COLUMN not in df.columns:
        logger.warning("No %s column found", PRINCIPAL_WORK_RVU_COLUMN)
        return df

    # Columns that are empty in every year are still strings at this point
    principal = pl.col(PRINCIPAL_WORK_RVU_COLUMN).cast(pl.Float64)
    additional = [
        pl.col(col).cast(pl.Float64).fill_null(0.0)
        for col in ADDITIONAL_WORK_RVU_COLUMNS
        if col in df.columns
    ]
    # "+" keeps a missing principal value null; sum_horizontal would skip it
    df = df.with_columns(
        (principal + pl.sum_horizontal(pl.lit(0.0), *additional)).alias(
            WORK_RVU_TOTAL_FIELD
        )
    )
    logger.info(
        f"Created {WORK_RVU_TOTAL_FIELD} from {len(additional) + 1} work RVU columns"
    )
    return df


def add_free_flap_indicator(df: pl.DataFrame) -> pl.DataFrame:
    """Flag operations where any CPT code is a microvascular free flap.

    Args:
        df: Input DataFrame, after ``create_cpt_array``

    Returns:
        DataFrame with the free flap flag added
    """
    if ALL_CPT_CODES_FIELD not in df.columns:
        logger.warning("No %s column found", ALL_CPT_CODES_FIELD)
        return df

    df = df.with_columns(
        pl.col(ALL_CPT_CODES_FIELD)
        .list.eval(pl.element().is_in(FREE_FLAP_CPT_CODES))
        .list.any()
        .alias(HAS_FREE_FLAP_FIELD)
    )
    logger.info(f"Created {HAS_FREE_FLAP_FIELD}")
    return df


def split_comma_separated_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Split comma-separated columns into arrays.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with comma-separated columns converted to arrays
    """
    for col in COMMA_SEPARATED_COLUMNS:
        if col in df.columns:
            new_col = f"{col}_ARRAY"
            df = df.with_columns(
                pl.col(col)
                .str.split(",")
                .list.eval(pl.element().str.strip_chars())
                .alias(new_col)
            )
            logger.info(f"Split {col} into {new_col}")

    return df


def combine_race_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Combine RACE and RACE_NEW columns into RACE_COMBINED.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with combined race column
    """
    if RACE_FIELD not in df.columns and RACE_NEW_FIELD not in df.columns:
        return df

    if RACE_FIELD in df.columns and RACE_NEW_FIELD in df.columns:
        # Use RACE_NEW if available, otherwise RACE
        df = df.with_columns(
            pl.coalesce([pl.col(RACE_NEW_FIELD), pl.col(RACE_FIELD)])
            .alias(RACE_COMBINED_FIELD)
        )
        logger.info(f"Created {RACE_COMBINED_FIELD} from {RACE_NEW_FIELD} and {RACE_FIELD}")
    elif RACE_NEW_FIELD in df.columns:
        df = df.with_columns(pl.col(RACE_NEW_FIELD).alias(RACE_COMBINED_FIELD))
        logger.info(f"Created {RACE_COMBINED_FIELD} from {RACE_NEW_FIELD}")
    else:
        df = df.with_columns(pl.col(RACE_FIELD).alias(RACE_COMBINED_FIELD))
        logger.info(f"Created {RACE_COMBINED_FIELD} from {RACE_FIELD}")

    return df

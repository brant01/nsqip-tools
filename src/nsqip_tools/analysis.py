"""Analysis functions for NSQIP data.

Common utilities for NSQIP data analysis using Polars.
These functions complement NSQIPQuery for frequent analysis patterns.

Supports both adult and pediatric NSQIP datasets.
Functions automatically detect dataset type and preserve DataFrame/LazyFrame types.
"""

import logging
import warnings
from pathlib import Path
from typing import Literal, TypeVar

import polars as pl

logger = logging.getLogger(__name__)

# Type variable to preserve DataFrame or LazyFrame type
FrameType = TypeVar("FrameType", pl.DataFrame, pl.LazyFrame)

RENAL_COLUMNS: tuple[str, ...] = ("RENAINSF", "OPRENAFL")

# Occurrence fields in the ACS "serious complication" composite (return to the
# OR is handled separately because it is coded Yes/No).
SERIOUS_COMPLICATION_COLUMNS: tuple[str, ...] = (
    "CDARREST",
    "CDMI",
    "OUPNEUMO",
    *RENAL_COLUMNS,
    "PULEMBOL",
    "OTHDVT",
    "OTHVT",  # pediatric name for venous thrombosis
    "WNDINFD",
    "ORGSPCSSI",
    "OTHSYSEP",
    "OTHSESHOCK",
    "REINTUB",
    "URNINFEC",
    "DEHIS",
)


def _get_columns(df: pl.DataFrame | pl.LazyFrame) -> list[str]:
    """Get column names without triggering Polars PerformanceWarning on LazyFrames."""
    if isinstance(df, pl.LazyFrame):
        return df.collect_schema().names()
    return df.columns


def detect_dataset_type(
    df: pl.DataFrame | pl.LazyFrame,
    dataset_type: Literal["adult", "pediatric"] | None = None,
) -> Literal["adult", "pediatric"]:
    """Detect whether dataset is adult or pediatric NSQIP.

    Args:
        df: Polars DataFrame or LazyFrame
        dataset_type: If provided, uses this instead of auto-detection

    Returns:
        "adult" or "pediatric"

    Raises:
        ValueError: If dataset type cannot be determined
    """
    if dataset_type is not None:
        return dataset_type

    columns = _get_columns(df)

    if "AGE_DAYS" in columns:
        return "pediatric"
    elif "AGE_AS_INT" in columns or "AGE" in columns:
        return "adult"
    else:
        raise ValueError(
            "Cannot determine dataset type (adult vs pediatric). "
            "No age columns found. "
            "Please specify dataset_type='adult' or dataset_type='pediatric'"
        )


def calculate_composite_ssi(
    df: FrameType,
    dataset_type: Literal["adult", "pediatric"] | None = None,
) -> FrameType:
    """Calculate composite SSI (Surgical Site Infection) outcome.

    Creates ANY_SSI binary indicator from SSI complication text fields.

    Args:
        df: Polars DataFrame or LazyFrame with SSI variables
        dataset_type: Force "adult" or "pediatric" (auto-detects if None)

    Returns:
        Same type as input with added ANY_SSI column (0/1)

    Example:
        >>> df = calculate_composite_ssi(df)
        >>> ssi_rate = df.filter(pl.col("ANY_SSI") == 1).count()
    """
    ssi_vars = ["SUPINFEC", "WNDINFD", "ORGSPCSSI"]

    columns = _get_columns(df)
    ssi_cols = [col for col in ssi_vars if col in columns]

    if not ssi_cols:
        raise ValueError(f"No SSI columns found. Expected: {ssi_vars}")

    return df.with_columns(
        _any_positive(ssi_cols, "No Complication").cast(pl.Int8).alias("ANY_SSI")
    )


def _any_positive(columns: list[str], negative: str) -> pl.Expr:
    """True if any column holds something other than ``negative``.

    Missing values count as "not positive". Occurrences are matched on "not negative" because NSQIP has reworded several
    positive labels between years.
    """
    return pl.any_horizontal(
        [(pl.col(c) != negative).fill_null(False) for c in columns]
    )


def _warn_if_renal_definition_changes(df: pl.DataFrame | pl.LazyFrame) -> None:
    """Warn when a DataFrame spans the 2021 change in the renal variables."""
    if isinstance(df, pl.LazyFrame) or "OPERYR" not in df.columns:
        return
    years = df["OPERYR"].cast(pl.Int32, strict=False).drop_nulls().unique().to_list()
    if any(y >= 2021 for y in years) and len(years) > 1:
        warnings.warn(
            "RENAINSF is blank in the 2021 adult PUF and uses a broader definition "
            "from 2022 (rate rises about tenfold). SERIOUS_MORBIDITY is not "
            "comparable across these years; consider include_renal=False.",
            UserWarning,
            stacklevel=3,
        )


def calculate_serious_morbidity(
    df: FrameType,
    dataset_type: Literal["adult", "pediatric"] | None = None,
    include_renal: bool = True,
) -> FrameType:
    """Calculate the ACS "serious complication" composite.

    Follows the definition used by the ACS NSQIP Surgical Risk Calculator
    (https://riskcalculator.facs.org/RiskCalculator/about.html): cardiac arrest,
    MI, pneumonia, progressive renal insufficiency, acute renal failure, PE, DVT,
    return to the OR, deep incisional SSI, organ/space SSI, sepsis or septic
    shock, unplanned intubation, UTI and wound disruption. Superficial SSI,
    stroke, prolonged ventilation, readmission and death are not part of it.

    The definition was written for adult data. For pediatric data the same
    components are used where the file has them.

    Comparing years: RENAINSF is blank in the 2021 adult PUF and has a broader
    definition from 2022. Use ``include_renal=False`` for trends across 2021.

    Args:
        df: Polars DataFrame or LazyFrame
        dataset_type: Force "adult" or "pediatric" (auto-detects if None)
        include_renal: Include RENAINSF and OPRENAFL in the composite

    Returns:
        Same type as input with added SERIOUS_MORBIDITY column (0/1, or null
        when every component is missing)

    Raises:
        ValueError: If none of the component columns are present
    """
    ds_type = detect_dataset_type(df, dataset_type)
    columns = _get_columns(df)

    occurrences = [c for c in SERIOUS_COMPLICATION_COLUMNS if c in columns]
    if not include_renal:
        occurrences = [c for c in occurrences if c not in RENAL_COLUMNS]
    # RETURNOR covers every adult year; REOPERATION1 starts in 2012.
    return_to_or = [
        c for c in ("RETURNOR", "REOPERATION1", "REOPERATION") if c in columns
    ]

    components = occurrences + return_to_or
    if not components:
        raise ValueError(f"No complication columns found in {ds_type} dataset")

    if include_renal and "RENAINSF" in columns:
        _warn_if_renal_definition_changes(df)

    positive = _any_positive(occurrences, "No Complication") if occurrences else None
    returned = _any_positive(return_to_or, "No") if return_to_or else None
    if positive is None:
        combined = returned
    elif returned is None:
        combined = positive
    else:
        combined = positive | returned
    assert combined is not None  # components is non-empty

    all_missing = pl.all_horizontal([pl.col(c).is_null() for c in components])
    return df.with_columns(
        pl.when(all_missing)
        .then(None)
        .otherwise(combined.cast(pl.Int8))
        .alias("SERIOUS_MORBIDITY")
    )


def filter_by_age(
    df: FrameType,
    min_age: float | None = None,
    max_age: float | None = None,
    dataset_type: Literal["adult", "pediatric"] | None = None,
) -> FrameType:
    """Filter cases by age range (in years).

    Args:
        df: Polars DataFrame or LazyFrame
        min_age: Minimum age in years
        max_age: Maximum age in years
        dataset_type: Force "adult" or "pediatric" (auto-detects if None)

    Returns:
        Filtered DataFrame or LazyFrame

    Example:
        >>> elderly = filter_by_age(df, min_age=65)
        >>> infants = filter_by_age(df, max_age=1)
    """
    ds_type = detect_dataset_type(df, dataset_type)

    if ds_type == "adult":
        age_col = "AGE_AS_INT"
        if min_age is not None:
            df = df.filter(pl.col(age_col) >= min_age)
        if max_age is not None:
            df = df.filter(pl.col(age_col) <= max_age)
    else:
        if min_age is not None:
            df = df.filter(pl.col("AGE_DAYS") >= (min_age * 365.25))
        if max_age is not None:
            df = df.filter(pl.col("AGE_DAYS") <= (max_age * 365.25))

    return df


def create_age_groups(
    df: FrameType,
    custom_bins: list[float] | None = None,
    dataset_type: Literal["adult", "pediatric"] | None = None,
) -> FrameType:
    """Create age group categories for analysis.

    Bins include their lower edge and exclude their upper edge, so a
    65-year-old is in "65-79" and an 18-year-old in "18-39". Ages below the
    first custom bin are null.

    Args:
        df: Polars DataFrame or LazyFrame
        custom_bins: Custom age bins in years. If None, uses standard groupings.
        dataset_type: Force "adult" or "pediatric" (auto-detects if None)

    Returns:
        Same type as input with added AGE_GROUP column
    """
    ds_type = detect_dataset_type(df, dataset_type)
    breaks: list[float]
    labels: list[str]

    if ds_type == "adult":
        if custom_bins is None:
            # Polars cut() takes inner breakpoints only
            breaks = [18, 40, 65, 80]
            labels = ["<18", "18-39", "40-64", "65-79", "80+"]
        else:
            # custom_bins are full boundaries; extract inner breakpoints
            breaks = custom_bins[1:-1]
            labels = []
            for i in range(len(custom_bins) - 1):
                if i == len(custom_bins) - 2:
                    labels.append(f"{int(custom_bins[i])}+")
                else:
                    lo = int(custom_bins[i])
                    hi = int(custom_bins[i + 1] - 1)
                    labels.append(f"{lo}-{hi}")

        age_col = "AGE_AS_INT"
        lowest = custom_bins[0] if custom_bins else None

    else:
        if custom_bins is None:
            # Inner breakpoints in days. 31 keeps day 30 in "1-30d".
            breaks = [1, 31, *(y * 365.25 for y in (1, 2, 5, 12, 18))]
            labels = [
                "<1d",
                "1-30d",
                "1mo-1y",
                "1-2y",
                "2-5y",
                "5-12y",
                "12-18y",
                "18+y",
            ]
        else:
            bins_days = [b * 365.25 for b in custom_bins]
            breaks = bins_days[1:-1]
            labels = []
            for i in range(len(custom_bins) - 1):
                if custom_bins[i] < 1:
                    if custom_bins[i + 1] <= 30 / 365.25:
                        labels.append(
                            f"{int(custom_bins[i] * 365.25)}"
                            f"-{int(custom_bins[i + 1] * 365.25)}d"
                        )
                    else:
                        labels.append(
                            f"{int(custom_bins[i] * 12)}"
                            f"-{int(custom_bins[i + 1] * 12)}mo"
                        )
                else:
                    if i == len(custom_bins) - 2:
                        labels.append(f"{int(custom_bins[i])}+y")
                    else:
                        labels.append(
                            f"{int(custom_bins[i])}-{int(custom_bins[i + 1] - 1)}y"
                        )

        age_col = "AGE_DAYS"
        lowest = custom_bins[0] * 365.25 if custom_bins else None

    age = pl.col(age_col)
    if lowest is not None:
        age = pl.when(age >= lowest).then(age)
    return df.with_columns(
        age.cut(breaks, labels=labels, left_closed=True).alias("AGE_GROUP")
    )


def clean_asa_class(df: FrameType) -> FrameType:
    """Clean ASA class to simple 1-5 categories.

    Handles different text formats in adult vs pediatric datasets.

    Args:
        df: Polars DataFrame or LazyFrame

    Returns:
        Same type as input with added ASA_SIMPLE column
    """
    if "ASACLAS" not in _get_columns(df):
        raise ValueError("ASACLAS column not found")

    asa_expr = pl.col("ASACLAS").str.extract(r"(\d)", 1).alias("ASA_SIMPLE")

    return df.with_columns(asa_expr)


def calculate_bmi(df: FrameType) -> FrameType:
    """Calculate BMI from height and weight if not already present.

    Args:
        df: Polars DataFrame or LazyFrame

    Returns:
        Same type as input with BMI column added (if HEIGHT and WEIGHT exist)
    """
    columns = _get_columns(df)
    if "BMI" in columns:
        return df

    if "HEIGHT" in columns and "WEIGHT" in columns:
        # BMI = weight(kg) / height(m)^2
        # NSQIP stores height in inches and weight in pounds
        bmi_expr = (
            (pl.col("WEIGHT") * 0.453592) / ((pl.col("HEIGHT") * 0.0254) ** 2)
        ).alias("BMI")

        return df.with_columns(bmi_expr)
    else:
        return df


def standardize_sex(df: FrameType) -> FrameType:
    """Standardize sex/gender coding to M/F.

    Handles different capitalizations between adult and pediatric. The
    "non-binary" category in recent files becomes "N".

    Args:
        df: Polars DataFrame or LazyFrame

    Returns:
        Same type as input with SEX_STANDARD column
    """
    if "SEX" not in _get_columns(df):
        return df

    sex_expr = pl.col("SEX").str.to_uppercase().str.slice(0, 1).alias("SEX_STANDARD")

    return df.with_columns(sex_expr)


def get_surgery_year(df: FrameType) -> FrameType:
    """Extract surgery year as integer.

    Args:
        df: Polars DataFrame or LazyFrame

    Returns:
        Same type as input with SURGERY_YEAR column
    """
    columns = _get_columns(df)
    year_col = "OPERYR" if "OPERYR" in columns else "ADMYR"

    if year_col in columns:
        year_expr = pl.col(year_col).cast(pl.Int32).alias("SURGERY_YEAR")
        return df.with_columns(year_expr)
    else:
        return df


def elective_expr(columns: list[str]) -> pl.Expr:
    """Boolean expression that is true for elective cases.

    NSQIP changed how it records urgency, so each case uses the most specific
    field available: CASETYPE == "Elective" (adult 2021 on, pediatric), then
    ELECTSURG == "Yes" (adult 2011-2020), then EMERGNCY == "No" (adult before
    2011). Before 2011 "elective" can therefore only mean "not an emergency",
    which is broader than in later years.

    Args:
        columns: Column names available in the dataset

    Raises:
        ValueError: If none of the three fields are present
    """
    rules = [("CASETYPE", "Elective"), ("ELECTSURG", "Yes"), ("EMERGNCY", "No")]
    available = [pl.col(col) == value for col, value in rules if col in columns]
    if not available:
        raise ValueError(
            "No urgency field found. Expected CASETYPE, ELECTSURG or EMERGNCY"
        )
    return pl.coalesce(available)


def filter_elective_cases(df: FrameType) -> FrameType:
    """Filter to elective cases, excluding urgent and emergency cases.

    See ``elective_expr`` for the field used in each period. Cases whose status
    is unknown or missing are dropped.

    Args:
        df: Polars DataFrame or LazyFrame

    Returns:
        Filtered DataFrame or LazyFrame
    """
    return df.filter(elective_expr(_get_columns(df)))


def create_outcome_summary(
    df: pl.DataFrame,
    group_var: str | None = None,
    dataset_type: Literal["adult", "pediatric"] | None = None,
) -> pl.DataFrame:
    """Create a summary table of common outcomes.

    Note: This function requires a collected DataFrame (not LazyFrame)
    because it needs to calculate percentages.

    Args:
        df: Polars DataFrame with outcome variables
        group_var: Optional grouping variable (e.g., "SURGERY_YEAR", "ASA_SIMPLE")
        dataset_type: Force "adult" or "pediatric" (auto-detects if None)

    Returns:
        Summary DataFrame with counts and rates. Total counts cases with a
        recorded value for that outcome, and the rate is null when there are none.

    Example:
        >>> summary = create_outcome_summary(df.collect())
        >>> yearly = create_outcome_summary(df.collect(), group_var="SURGERY_YEAR")
    """
    if isinstance(df, pl.LazyFrame):
        raise TypeError(
            "create_outcome_summary requires a DataFrame. Call .collect() first."
        )

    ds_type = detect_dataset_type(df, dataset_type)

    outcomes = [
        ("SUPINFEC", "Superficial Incisional SSI", "Superficial SSI"),
        ("WNDINFD", "Deep Incisional SSI", "Deep SSI"),
        ("ORGSPCSSI", "Organ/Space SSI", "Organ Space SSI"),
        ("OUPNEUMO", "Pneumonia", "Pneumonia"),
        ("URNINFEC", "Urinary Tract Infection", "UTI"),
    ]

    if ds_type == "adult":
        outcomes.extend(
            [
                ("READMISSION1", "Yes", "Readmission"),
                ("REOPERATION1", "Yes", "Reoperation"),
            ]
        )
    else:
        outcomes.extend(
            [
                ("READMISSION1", "Yes", "Readmission"),
                ("REOPERATION", "Yes", "Reoperation"),
            ]
        )

    outcomes = [o for o in outcomes if o[0] in df.columns]
    if group_var is not None and group_var not in df.columns:
        group_var = None
    groups = df[group_var].unique().sort().to_list() if group_var else [None]

    results: list[dict] = []
    for group in groups:
        subset = (
            df.filter(pl.col(group_var).eq_missing(group))
            if group_var
            else df
        )
        for col, positive_val, display_name in outcomes:
            # Not every outcome is collected every year, so the denominator is
            # the cases with a recorded value.
            recorded = subset[col].drop_nulls()
            n_positive = int((recorded == positive_val).sum())
            n_total = len(recorded)
            row = {group_var: group} if group_var else {}
            row |= {
                "Outcome": display_name,
                "N": n_positive,
                "Total": n_total,
                "Rate (%)": (
                    round(n_positive / n_total * 100, 2) if n_total else None
                ),
            }
            results.append(row)

    return pl.DataFrame(results, infer_schema_length=None)


def export_for_stats(
    df: pl.DataFrame,
    output_path: str | Path,
    format: Literal["csv", "parquet", "stata"] = "csv",
    include_vars: list[str] | None = None,
) -> None:
    """Export data for statistical analysis in other software.

    Converts string outcomes to binary numeric for easier analysis.

    Args:
        df: Polars DataFrame to export
        output_path: Path to save file
        format: Export format
        include_vars: List of variables to include (None = all)

    Example:
        >>> export_for_stats(
        ...     df,
        ...     "analysis_data.csv",
        ...     include_vars=["AGE_AS_INT", "SEX", "ASA_SIMPLE", "ANY_SSI"]
        ... )
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if include_vars:
        df = df.select([col for col in include_vars if col in df.columns])

    binary_conversions = {
        "SUPINFEC": ("Superficial Incisional SSI", "SUPINFEC_BINARY"),
        "WNDINFD": ("Deep Incisional SSI", "WNDINFD_BINARY"),
        "ORGSPCSSI": ("Organ/Space SSI", "ORGSPCSSI_BINARY"),
        "OUPNEUMO": ("Pneumonia", "PNEUMO_BINARY"),
        "URNINFEC": ("Urinary Tract Infection", "UTI_BINARY"),
    }

    for col, (positive_val, new_col) in binary_conversions.items():
        if col in df.columns:
            df = df.with_columns(
                (pl.col(col) == positive_val).cast(pl.Int8).alias(new_col)
            )

    if format == "csv":
        df.write_csv(output_path)
    elif format == "parquet":
        df.write_parquet(output_path)
    elif format == "stata":
        try:
            df.to_pandas().to_stata(output_path)
        except ImportError:
            raise ImportError(
                "Stata export requires pandas. Install with: uv add pandas pyreadstat"
            ) from None

    logger.info("Data exported to: %s", output_path)
    logger.info("Shape: %s", df.shape)
    logger.info("Variables: %s", ", ".join(df.columns))

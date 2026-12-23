# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0] - 2026-12-22

Rebuild parquet datasets to get the new columns.

### Added
- `WORK_RVU_TOTAL`: sum of `WORKRVU`, `OTHERWRVU1-10` and `CONWRVU1-10`, null when
  `WORKRVU` is missing. Before 0.5.0 this column was a placeholder that was always 0
- `HAS_FREE_FLAP`: true when any CPT code is a microvascular free flap (codes in
  `constants.FREE_FLAP_CPT_CODES`). The list is meant for head and neck research
  and leaves out breast (19364), omental (49906) and osteocutaneous metatarsal
  and great toe (20972, 20973) flaps. Before 0.5.0 it was always false

## [0.5.0] - 2026-12-22

Results can change from 0.4.0. Rebuild parquet datasets to get the build fixes;
the analysis and query fixes also apply to existing datasets.

### Fixed
- `calculate_serious_morbidity()` raised on real adult data because it compared
  text-coded occurrences with a number
- `create_age_groups()` put ages at each cutoff in the group below (65 was in
  "40-64"); ages below the first custom bin are now null
- `filter_elective_cases()` and `NSQIPQuery.filter_elective()` looked for an
  `EMERGENT` column that the PUF does not have
- `NSQIPQuery` filters no longer modify the query they are called on; reusing a
  base query used to stack the filters silently
- `filter_active_variables()` raised on string `OPERYR`; `filter_by_year()` now
  also accepts integer `OPERYR`; `filter_by_age()` supports pediatric data
- CPT filtering without `ALL_CPT_CODES` ignored concurrent and other procedures
- A text file that fails to convert now stops the build instead of being skipped
- Column types are based on every value rather than the first 5,000 rows, so a
  column has the same type in every year
- Data dictionary generation failed when files had different column orders

### Changed
- `SERIOUS_MORBIDITY` follows the ACS Surgical Risk Calculator "serious
  complication" definition: adds PE, DVT, sepsis, septic shock, unplanned
  intubation and wound disruption; no longer counts stroke or readmission.
  Warns when years span the 2021 renal definition change; use
  `include_renal=False` for trends
- "Elective" excludes urgent cases: `CASETYPE` from 2021, `ELECTSURG` for
  2011-2020, and non-emergency (`EMERGNCY`) before 2011
- `create_outcome_summary()` leaves missing values out of the denominator
- `ALL_DIAGNOSIS_CODES` covers the index operation only: adds `PODIAG_OTHER` and
  `PODIAG_OTHER10`, drops readmission diagnoses
- Data dictionary files are named after the dataset type
- Expected case counts updated through adult 2022 and pediatric 2023

### Removed
- `WORK_RVU_TOTAL` (always 0), `HAS_FREE_FLAP` and `HAS_ANY_FLAP` (always false).
  Use `WORKRVU`, `CONWRVU*` and `OTHERWRVU*`

## [0.4.0] - 2026-02-23

### Added
- New `analysis` module with 12 functions promoted from clinical-db-analysis:
  - `detect_dataset_type()` - auto-detect adult vs pediatric datasets
  - `calculate_composite_ssi()` - ANY_SSI binary indicator
  - `calculate_serious_morbidity()` - composite morbidity indicator
  - `create_age_groups()` - standard age categorization
  - `clean_asa_class()` - extract numeric ASA 1-5
  - `calculate_bmi()` - BMI from HEIGHT/WEIGHT
  - `standardize_sex()` - normalize to M/F
  - `get_surgery_year()` - extract year integer
  - `filter_by_age()` - filter by age range (standalone)
  - `filter_elective_cases()` - filter non-emergency cases
  - `create_outcome_summary()` - summary table with rates
  - `export_for_stats()` - export for R/Stata/SAS
- `NSQIPQuery.filter_by_age()` - fluent age range filtering
- `NSQIPQuery.filter_elective()` - fluent elective case filtering
- `NSQIPQuery.columns` property - list column names from schema
- `NSQIPQuery.count()` - row count without full collect
- `NSQIPQuery.sample()` - random sample as DataFrame
- `NSQIPQuery.describe()` - dict with row count, column count, path
- `NSQIPQuery.__repr__()` - readable string representation

### Changed
- Rename internal `_lazy_frame` attribute to `_lf` (idiomatic Polars convention)
- GitHub repo renamed from `nsqip_tools` to `nsqip-tools`
- Migrate pytest config from `pytest.ini` to `pyproject.toml`
- Add `UP` (pyupgrade) to ruff lint rules

## [0.3.0] - 2026-01-22

### Fixed
- Replace bare `except:` clauses with `except Exception:` for proper error handling
- Remove `logging.basicConfig()` from module import to avoid overriding user config

### Added
- `py.typed` marker for PEP 561 type hint support
- Project documentation (CLAUDE.md, CONTRIBUTING.md)
- Cross-platform path configuration in `.env.example`

## [0.2.3] - 2025-01-03

### Changed
- Pre-PyPI release preparation
- Updated environment configuration and dependencies

### Added
- Comprehensive test suite with unit and integration tests
- Environment variable configuration (`NSQIP_DATA_DIR`, `NSQIP_OUTPUT_DIR`, `NSQIP_MEMORY_LIMIT`)
- `.env` file support via python-dotenv

## [0.2.2] - 2024-12-XX

### Fixed
- Version mismatch by implementing dynamic version reading from pyproject.toml

## [0.2.1] - 2024-12-XX

### Fixed
- Enforce consistent schemas during parquet creation across all files
- Schema mismatch errors when loading multiple parquet files
- `filter_by_cpt()` empty column name bug

### Added
- LazyFrame delegation to `NSQIPQuery` class for seamless Polars integration

## [0.2.0] - 2024-12-XX

### Changed
- Complete migration from DuckDB to Polars/Parquet architecture
- Simplified query interface by removing redundant convenience methods

### Added
- Auto-detection of dataset type from filenames
- Improved directory organization for network drive workflows
- Type safety improvements throughout

### Fixed
- Nested directory issues in parquet creation

## [0.1.0] - 2024-XX-XX

### Added
- Initial release
- NSQIP text file to parquet conversion
- Basic query interface with CPT and diagnosis code filtering
- Data dictionary generation (CSV, Excel, HTML)
- Memory-efficient processing with configurable limits

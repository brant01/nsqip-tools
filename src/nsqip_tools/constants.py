"""Constants and configuration for NSQIP Tools.

This module contains variable type definitions, column names, and other
constants used throughout the package.
"""

# Variables that should always be treated as strings (not numeric)
# These are non-code fields that look numeric but are actually categorical
STRING_VARIABLES: set[str] = {
    # Identifiers
    "CASEID",

    # Year/Date fields (categorical, not continuous)
    "OPERYR",
    "ADMYR",
    "ADMSYR",
    "ADMQTR",
    "PUFYEAR",
    "YRDEATH",
    "HDISDT",

    # Training year (categorical levels)
    "PGY",
}

# CPT code columns - these are procedure codes that must remain strings
CPT_COLUMNS: list[str] = [
    "CPT",
    *[f"CONCPT{i}" for i in range(1, 11)],  # CONCPT1 through CONCPT10
    *[f"OTHERCPT{i}" for i in range(1, 11)],  # OTHERCPT1 through OTHERCPT10
]

# Postoperative diagnosis columns (ICD-9 and ICD-10) for the index operation
DIAGNOSIS_COLUMNS: list[str] = [
    "PODIAG",
    "PODIAG10",
    "PODIAG_OTHER",
    "PODIAG_OTHER10",
]

# Codes recorded for a later readmission or reoperation. Kept as strings, but not
# part of ALL_DIAGNOSIS_CODES because they do not describe the index operation.
SUBSEQUENT_EVENT_CODE_COLUMNS: list[str] = [
    *[
        f"READM{kind}ICD{version}{i}"
        for kind in ("REL", "UNREL")
        for version in ("9", "10")
        for i in range(1, 6)
    ],
    "REOPORCPT1",
    "REOPORICD91",
    "REOPORICD101",
    "REOPOR1ICD101",
    "REOPOR2CPT1",
    "REOPOR2ICD91",
    "REOPOR2ICD101",
]

# All columns that should never be converted to numeric
# This is the union of all the above categories
NEVER_NUMERIC: set[str] = (
    STRING_VARIABLES
    | set(CPT_COLUMNS)
    | set(DIAGNOSIS_COLUMNS)
    | set(SUBSEQUENT_EVENT_CODE_COLUMNS)
)

# Columns that contain comma-separated values
# (a tuple, so derived columns are created in the same order in every run)
COMMA_SEPARATED_COLUMNS: tuple[str, ...] = (
    "ANESTHES_OTHER",
    "IMMUNO_CAT",
    "OP_APPROACH",
)

# Special handling for age field
AGE_FIELD: str = "AGE"
AGE_NINETY_PLUS: str = "90+"
AGE_AS_INT_FIELD: str = "AGE_AS_INT"
AGE_IS_90_PLUS_FIELD: str = "AGE_IS_90_PLUS"

# Special handling for race fields
RACE_FIELD: str = "RACE"
RACE_NEW_FIELD: str = "RACE_NEW"
RACE_COMBINED_FIELD: str = "RACE_COMBINED"

# Dataset naming convention
DATASET_NAME_TEMPLATE: str = "{dataset_type}_nsqip_parquet"

# Supported dataset types
DATASET_TYPES: set[str] = {"adult", "pediatric"}

# Array column names created during transformation
ALL_CPT_CODES_FIELD: str = "ALL_CPT_CODES"
ALL_DIAGNOSIS_CODES_FIELD: str = "ALL_DIAGNOSIS_CODES"

# Work RVUs for the principal, other and concurrent procedures
PRINCIPAL_WORK_RVU_COLUMN: str = "WORKRVU"
ADDITIONAL_WORK_RVU_COLUMNS: list[str] = [
    *[f"OTHERWRVU{i}" for i in range(1, 11)],
    *[f"CONWRVU{i}" for i in range(1, 11)],
]
WORK_RVU_TOTAL_FIELD: str = "WORK_RVU_TOTAL"

# CPT codes for microvascular free tissue transfer, chosen for head and neck
# reconstruction. Breast (19364), omental (49906) and osteocutaneous metatarsal
# and great toe (20972, 20973) free flaps are deliberately left out.
SOFT_TISSUE_FREE_FLAP_CPT_CODES: list[str] = [
    "15756",  # Free muscle or myocutaneous flap
    "15757",  # Free skin flap
    "15758",  # Free fascial flap
    "15842",  # Free muscle flap for facial paralysis
    "43496",  # Free jejunum transfer
]
BONE_FREE_FLAP_CPT_CODES: list[str] = [
    "20955",  # Fibula
    "20956",  # Iliac crest
    "20957",  # Metatarsal
    "20962",  # Other bone
    "20969",  # Osteocutaneous, other than iliac crest, metatarsal or great toe
    "20970",  # Osteocutaneous, iliac crest
]
FREE_FLAP_CPT_CODES: list[str] = [
    *SOFT_TISSUE_FREE_FLAP_CPT_CODES,
    *BONE_FREE_FLAP_CPT_CODES,
]
HAS_FREE_FLAP_FIELD: str = "HAS_FREE_FLAP"

# Expected case counts by year for data verification
EXPECTED_CASE_COUNTS: dict[str, dict[str, int]] = {
    "adult": {
        # Released as one 2005/2006 file with 152,490 cases
        "2005": 33930,
        "2006": 118560,
        "2007": 211407,
        "2008": 271368,
        "2009": 336190,
        "2010": 363431,
        "2011": 442149,
        "2012": 543885,
        "2013": 651940,
        # The file has 750,937 unique CASEIDs; ACS guides print 750,397
        "2014": 750937,
        "2015": 885502,
        "2016": 1000393,
        "2017": 1028713,
        "2018": 1020511,
        "2019": 1076441,
        "2020": 902968,
        "2021": 983851,
        "2022": 1011899,
    },
    "pediatric": {
        "2012": 51008,
        "2013": 63387,
        "2014": 68838,
        "2015": 84056,
        "2016": 101887,
        "2017": 113922,
        "2018": 119486,
        "2019": 132881,
        "2020": 128395,
        "2021": 141843,
        "2022": 146331,
        "2023": 151466,
    }
}

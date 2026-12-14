# AI-generated (Claude Opus 5.5): this whole module (with stated exceptions), but based on tests previously
# for ColumnClassifier
import logging
import math
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
import duckdb
import numpy as np
import polars as pl
import pytest
from _duckdb import DuckDBPyConnection
from duckdb.sqltypes import BIGINT
from duckdb.sqltypes import DATE
from data_pipeline.column_cleaner import APPROX_SD
from data_pipeline.column_cleaner import KEY_POLICY
from data_pipeline.column_cleaner import N_SIGMA
from data_pipeline.column_cleaner import CleaningPolicy
from data_pipeline.column_cleaner import CleaningReport
from data_pipeline.column_cleaner import ColumnCleaner
from data_pipeline.column_cleaner import ColumnProfile
from data_pipeline.column_cleaner import ColumnType
from data_pipeline.column_cleaner import make_note_policy
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.silver import MAX_FRAC_DROP_MISSING_KEYS
from data_pipeline.silver import SilverConfig
from data_pipeline.silver import clean_date_columns
from data_pipeline.silver import clean_key_columns
from data_pipeline.silver import clean_note_columns
from .conftest import TestData
from .conftest import make_column_meta

DIGIT_IDS = [f"{i:09d}" for i in range(1, 21)]


ALNUM_IDS = [f"AB{i:06d}" for i in range(1, 21)]


NUMERIC_IDS = [float(i) for i in range(1, 21)]


CODES = [f"{i:04d}" for i in range(1, 21)]


MISSING_KEY_CONFIG = SilverConfig(primary_key={"person": "KEY"}, event_name="event", apply_event_date="01-01")

NOTE_POLICY = make_note_policy()
NOTE_POLICY_DETECT = make_note_policy(detect_missing=True)


def make_key_relation(con: DuckDBPyConnection, columns: dict[str, list]) -> duckdb.DuckDBPyRelation:
    """Create a relation from lists of key values."""
    return con.from_arrow(pl.DataFrame(columns, strict=False).to_arrow())


def column_type(rel: duckdb.DuckDBPyRelation, column: str) -> str:
    """DuckDB type of a column, as a string."""
    return str(rel.types[rel.columns.index(column)])


def clean_keys(
    rel: duckdb.DuckDBPyRelation, col_meta: list[SavColumnMeta], primary_key_columns: list[str]
) -> tuple[duckdb.DuckDBPyRelation, CleaningReport]:
    """Clean key columns as clean_key_columns does, without its checks on the report."""
    policies = {meta.variable: KEY_POLICY for meta in col_meta}
    return ColumnCleaner(rel, col_meta, policies, drop_rows_columns=primary_key_columns).run()


def clean_notes(
    rel: duckdb.DuckDBPyRelation, col_meta: list[SavColumnMeta], policy: CleaningPolicy = NOTE_POLICY
) -> tuple[duckdb.DuckDBPyRelation, CleaningReport]:
    """Clean NOTE attributes, all with the same policy."""
    return ColumnCleaner(rel, col_meta, {meta.variable: policy for meta in col_meta}).run()


class TestKeyColumns:
    """Class for testing the cleaning of key columns: the removal of missing values, and the types."""

    @pytest.mark.parametrize(
        ("values", "value_labels", "expected_missing", "expected_type"),
        [
            ([*NUMERIC_IDS, None], None, [("NULL", 1)], "BIGINT"),
            ([*NUMERIC_IDS, math.nan], None, [("NaN", 1)], "BIGINT"),
            ([*NUMERIC_IDS, 999999999.0], None, [("999999999.0", 1)], "BIGINT"),
            ([*NUMERIC_IDS, 999999999.0], {"999999999": "onbekend"}, [("999999999.0", 1)], "BIGINT"),
            ([*NUMERIC_IDS, -1.0], {-1: "onbekend"}, [("-1.0", 1)], "BIGINT"),
            ([*DIGIT_IDS, "000000000"], {"000000000": "onbekend"}, [("'000000000'", 1)], "BIGINT"),
            ([*DIGIT_IDS, "", "   "], None, [("'   '", 1), ("''", 1)], "BIGINT"),
            ([*DIGIT_IDS, "-", "ONBEKEND", "-"], None, [("'-'", 2), ("'ONBEKEND'", 1)], "BIGINT"),
            ([*ALNUM_IDS, None, "", "-"], None, [("''", 1), ("'-'", 1), ("NULL", 1)], "VARCHAR"),
            ([*ALNUM_IDS, "99999999", "ONBEKEND"], None, [("'99999999'", 1), ("'ONBEKEND'", 1)], "VARCHAR"),
            (["A", "B", "-"], {"A": "A", "B": "B"}, [("'-'", 1)], "ENUM('A', 'B')"),
        ],
        ids=[
            "numeric_null",
            "numeric_nan",
            "numeric_placeholder",
            "numeric_labelled_placeholder",
            "numeric_labelled_code",
            "digit_strings_labelled_code",
            "digit_strings_blank",
            "digit_strings_markers",
            "alphanumeric_null_blank_dash",
            "alphanumeric_placeholder_word",
            "labelled_category_with_missing_label",
        ],
    )
    def test_drop_missing_primary_key(
        self,
        db_con: DuckDBPyConnection,
        values: list,
        value_labels: dict | None,
        expected_missing: list[tuple[str, int]],
        expected_type: str,
    ):
        """Test that missing primary key values are reported and their rows dropped."""
        rel = make_key_relation(db_con, {"KEY": values})
        col_meta = [make_column_meta("KEY", value_labels)]

        result, report = clean_keys(rel, col_meta, ["KEY"])

        n_expected = sum(n for _, n in expected_missing)
        assert report.n_rows == len(values)
        assert report.n_rows_dropped == n_expected
        assert report.top_missing_values["KEY"] == expected_missing, "Wrong missing values reported"
        assert result.shape[0] == len(values) - n_expected, "Rows with a missing key should be dropped"
        assert column_type(result, "KEY") == expected_type, "The key should get the type of its valid values"

    @pytest.mark.parametrize(
        ("values", "value_labels", "expected_type"),
        [
            ([*NUMERIC_IDS, 100000.0, 9999.0], None, "BIGINT"),
            ([*(f"{i:03d}" for i in range(1, 21)), "999"], None, "BIGINT"),
            (["ABC", "DEF", "GHI", "JKL"], None, "VARCHAR"),
            ([f"{i}.5" for i in range(1, 21)], None, "VARCHAR"),
            ([" -7 ", "+8", *DIGIT_IDS], None, "BIGINT"),
            ([*DIGIT_IDS, "AA", "BB", "CC", "DD", "EE"], None, "VARCHAR"),
            (["R", "B", "R"], {"R": "person", "B": "company"}, "ENUM('B', 'R')"),
            (["1", "2", "-", "1"], {"1": "a", "2": "b", "-": "unknown"}, "ENUM('-', '1', '2')"),
            (["'s-Gravenhage", "Utrecht"], {"'s-Gravenhage": "a", "Utrecht": "b"}, "ENUM('''s-Gravenhage', 'Utrecht')"),
            # labels are categories, even if some values have no label
            ([*CODES, "0021"], dict.fromkeys(CODES, "name"), "BIGINT"),
            ([*NUMERIC_IDS, 21.0], dict.fromkeys(range(1, 21), "name"), "BIGINT"),
            (["R", "R", "R", "X"], {"R": "person"}, "VARCHAR"),
            # 10 labels for 20 unlabelled values, although only 2 of the labelled values occur
            ([*DIGIT_IDS, "000000101", "000000102"], {f"{i:09d}": "name" for i in range(101, 111)}, "BIGINT"),
        ],
        ids=[
            "nines_shorter_than_ids",
            "too_few_nines",
            "letter_codes",
            "decimal_strings",
            "signed_integers_with_spaces",
            "many_codes_without_digits",
            "categorical",
            "labelled_category_without_letters",
            "categorical_with_quote",
            "labelled_codes_and_undeclared_code",
            "numeric_labelled_codes_and_undeclared_code",
            "category_and_undeclared_code",
            "mostly_absent_labels",
        ],
    )
    def test_keep_valid_keys(
        self, db_con: DuckDBPyConnection, values: list, value_labels: dict | None, expected_type: str
    ):
        """Test that valid key values, including all-nines and letter-only values, are kept."""
        rel = make_key_relation(db_con, {"KEY": values})
        col_meta = [make_column_meta("KEY", value_labels)]

        result, report = clean_keys(rel, col_meta, ["KEY"])

        assert not report.has_missing, f"No value should be missing: {report.top_missing_values}"
        assert result.shape[0] == len(values)
        assert column_type(result, "KEY") == expected_type

    def test_composite_and_secondary_keys(self, db_con: DuckDBPyConnection):
        """Test that a missing part of a composite key drops the row, and a missing secondary key becomes NULL."""
        rel = db_con.sql("""
            SELECT * FROM (VALUES
                ('000000001', 'R', 'AB000001'),
                (NULL, 'R', 'AB000002'),
                ('000000003', NULL, 'AB000003'),
                ('000000004', 'R', '-')
            ) t(K1, K2, SEC)
        """)
        col_meta = [
            make_column_meta("K1", None),
            make_column_meta("K2", {"R": "person", "B": "company"}),
            make_column_meta("SEC", None),
        ]

        result, report = clean_keys(rel, col_meta, ["K1", "K2"])

        # K1 is cast to BIGINT, K2 to an ENUM and SEC is kept as VARCHAR
        assert result.order("K1").fetchall() == [(1, "R", "AB000001"), (4, "R", None)]
        assert report.n_rows_dropped == 2  # noqa: PLR2004
        assert report.n_missing == {"K1": 1, "K2": 1, "SEC": 1}

    def test_secondary_key_with_undeclared_code(self, db_con: DuckDBPyConnection):
        """Test that one code without a value label does not set the labelled codes of a secondary key to NULL."""
        codes = [*CODES[:-1], "0021"]
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS, "SEC": codes})
        # fewer labels than distinct codes, so that the key is not categorical
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", dict.fromkeys(CODES[:-1], "name"))]

        result, report = clean_keys(rel, col_meta, ["KEY"])

        assert not report.has_missing, f"No value should be missing: {report.top_missing_values}"
        assert result.order("KEY").select("SEC").fetchall() == [(int(code),) for code in codes]

    def test_enum_key_without_null_member(self, db_con: DuckDBPyConnection):
        """Test that a categorical secondary key with missing values does not get a 'None' member."""
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS, "SEC": [*(["R", "B"] * 9), "R", ""]})
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", {"R": "entity1", "B": "entity2"})]

        result, _ = clean_keys(rel, col_meta, ["KEY"])

        assert column_type(result, "SEC") == "ENUM('B', 'R')"

    def test_all_missing_labelled_key_is_not_categorical(self, db_con: DuckDBPyConnection):
        """Test that a labelled secondary key whose values are all missing is not cast to an ENUM without members."""
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS, "SEC": [""] * len(DIGIT_IDS)})
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", {"R": "person"})]

        result, _ = clean_keys(rel, col_meta, ["KEY"])

        assert result.select("SEC").fetchall() == [(None,)] * len(DIGIT_IDS)
        assert column_type(result, "SEC") == "BIGINT"

    def test_report_summary(self):
        """Test the summary of the report."""
        report = CleaningReport(
            drop_rows_columns=["K1"],
            n_missing={"K1": 3, "K2": 12, "SEC": 0},
            top_missing_values={"K1": [("NULL", 2), ("''", 1)], "K2": [("'-'", 10)]},
            column_types={},
            n_rows=200,
            n_rows_dropped=3,
        )
        assert str(report) == (
            "Dropped 3 of 200 rows (1.5%) with a missing value in K1.\n"
            "  K1 (rows dropped), 3 missing: NULL (2), '' (1)\n"
            "  K2 (set to NULL), 12 missing: '-' (10), ..."
        )

    def test_report_summary_with_stats_rows(self):
        """Test that the summary says in how many rows the missing values are counted, if not in the cleaned rows."""
        report = CleaningReport(
            drop_rows_columns=["K1"],
            n_missing={"K1": 30},
            top_missing_values={"K1": [("''", 30)]},
            column_types={},
            n_rows=200,
            n_rows_dropped=3,
            n_stats_rows=2_000,
        )
        assert str(report) == (
            "Dropped 3 of 200 rows (1.5%) with a missing value in K1.\n"
            "Missing values in the 2,000 rows used for the statistics:\n"
            "  K1 (rows dropped), 30 missing: '' (30)"
        )

    @pytest.mark.parametrize(
        ("n_with_digit", "n_unlabelled", "expected"),
        [(9, 10, True), (8, 10, False), (5, 5, True), (0, 0, False)],
        ids=["at_threshold", "below_threshold", "all_with_digit", "empty"],
    )
    def test_is_numbered(self, n_with_digit: int, n_unlabelled: int, expected: bool):
        """Test when a VARCHAR column counts as numbered, at MIN_FRAC_DIGIT_VALUES = 0.9."""
        profile = ColumnProfile(
            make_column_meta("KEY", None), "VARCHAR", KEY_POLICY, n_with_digit=n_with_digit, n_unlabelled=n_unlabelled
        )
        assert profile.is_numbered == expected

    @pytest.mark.parametrize(
        ("n_labels", "n_unlabelled", "expected"),
        [(1, 10, True), (1, 9, False), (2, 20, True), (20, 1, False), (1, 0, False), (0, 10, False)],
        ids=["at_threshold", "above_threshold", "two_labels", "mostly_labelled", "all_labelled", "no_labels"],
    )
    def test_labels_are_missing(self, n_labels: int, n_unlabelled: int, expected: bool):
        """Test when value labels declare missing values, at MAX_FRAC_MISSING_LABELS = 0.1."""
        value_labels = dict.fromkeys(range(n_labels), "label")
        profile = ColumnProfile(make_column_meta("KEY", value_labels), "VARCHAR", KEY_POLICY, n_unlabelled=n_unlabelled)
        assert profile.labels_are_missing == expected

    def test_clean_key_columns_logs_report(self, db_con: DuckDBPyConnection, caplog: pytest.LogCaptureFixture):
        """Test that dropped rows are reported in the log."""
        rel = make_key_relation(db_con, {"KEY": [*DIGIT_IDS, "", ""]})
        col_meta = [make_column_meta("KEY", None)]

        with caplog.at_level(logging.WARNING, logger="data_pipeline.silver"):
            result = clean_key_columns(rel, rel, MISSING_KEY_CONFIG, col_meta)

        assert result.shape[0] == len(DIGIT_IDS)
        assert "KEY (rows dropped), 2 missing: '' (2)" in caplog.text

    def test_clean_key_columns_raises_above_max_frac(self, db_con: DuckDBPyConnection):
        """Test that dropping too many rows raises an error."""
        n_missing = math.ceil(len(DIGIT_IDS) * (MAX_FRAC_DROP_MISSING_KEYS)) + 2
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS + [""] * n_missing})

        with pytest.raises(RuntimeError, match="missing primary key"):
            clean_key_columns(rel, rel, MISSING_KEY_CONFIG, [make_column_meta("KEY", None)])

    def test_clean_key_columns_follows_full_table(self, db_con: DuckDBPyConnection, caplog: pytest.LogCaptureFixture):
        """Test that the types and missing values of the keys are computed on the whole file, not the filtered rows."""
        full = make_key_relation(db_con, {"KEY": [*DIGIT_IDS, "AB000021", ""], "SEC": ["R"] * 20 + ["B", "B"]})
        rel = full.filter("SEC = 'R'")
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", {"R": "entity1", "B": "entity2"})]

        with caplog.at_level(logging.WARNING, logger="data_pipeline.silver"):
            result = clean_key_columns(rel, full, MISSING_KEY_CONFIG, col_meta)

        assert result.shape[0] == len(DIGIT_IDS)
        assert column_type(result, "KEY") == "VARCHAR", "The filtered rows are all integers, but the file is not"
        assert column_type(result, "SEC") == "ENUM('B', 'R')", "The ENUM has the members of the whole file"
        assert "Dropped 0 of 20 rows (0.0%)" in caplog.text
        assert "Missing values in the 22 rows used for the statistics:" in caplog.text


# AI-edited (Claude Opus 5.5): renamed types, and support for string columns
@dataclass
class ColumnConfig:
    """Configuration for creating one column of test data.

    Closely ties into conftest.TestData.

    Arguments
    ---------
    attribute_type: The note attribute type to generate.
    value_label_keys:
        The value label keys to for the .sav metadata.
        For continuous variables,
        this is used to inject missing values in the .sav meaning.
        For categorical variables, it is the modalities to draw from.
    frac_to_corrupt:
        For continuous variables: the fraction of rows to corrupt.
        Ignored for categorical variables.
    generation_func:
        Function to generate the data.
        Needs to be None for categorical variables as a default is used.
        For continuous and string, needs to be a function using `TestData`. If not given,
        rng.random is used for continuous, and `TestData.make_alphanumeric_identifiers`
        for string.
    expected_attr_type:
        Expected note attribute type. Defaults to the `attribute_type`.
    """

    attribute_type: ColumnType
    value_label_keys: list[str | float | int | None] | None
    frac_to_corrupt: float | None = None
    generation_func: Callable | None = None
    expected_attr_type: ColumnType | None = None

    def __post_init__(self):
        if self.attribute_type == ColumnType.CATEGORICAL and self.generation_func is not None:
            msg = "Custom generation functions are only supported for continuous columns."
            raise NotImplementedError(msg)

        if self.attribute_type == ColumnType.CONTINUOUS and self.generation_func is None:
            self.generation_func = lambda td: td.rng.random(td.sample_size).astype(np.float64)

        if self.attribute_type == ColumnType.STRING and self.generation_func is None:
            self.generation_func = lambda td: td.make_alphanumeric_identifiers()

        self.expected_attr_type = self.expected_attr_type or self.attribute_type


# AI-edited (Claude Opus 5.5): moved from TestColumnClassifier, and use of ColumnCleaner
class TestNoteColumns(TestData):
    """Test the classification and cleaning of NOTE attributes."""

    # AI-edited (Claude Opus 5.5): renamed types, support for string columns, use of make_column_meta, and no None
    # categories
    def generate_input_data(
        self, con: DuckDBPyConnection, input_dict: dict[str, ColumnConfig]
    ) -> tuple[duckdb.DuckDBPyRelation, list[SavColumnMeta]]:
        """Generate input data along metadata."""
        data_dict = {}
        metadata = []
        for col, config in input_dict.items():
            if config.attribute_type == ColumnType.CATEGORICAL:
                if config.value_label_keys is None or None in config.value_label_keys:
                    msg = "For categorical columns, value_label_keys are necessary, and cannot be None"
                    raise RuntimeError(msg)
                # filtering on None, which is never there, tells mypy that the categories are not None
                data_dict[col] = self.make_categorical([key for key in config.value_label_keys if key is not None])

            elif config.attribute_type in {ColumnType.CONTINUOUS, ColumnType.STRING}:
                assert config.generation_func is not None
                col_array = config.generation_func(self)
                if config.value_label_keys:
                    frac_to_corrupt = 0.05 if config.frac_to_corrupt is None else config.frac_to_corrupt
                    col_array = self.corrupt(
                        col_array, inject=config.value_label_keys, size=int(frac_to_corrupt * self.sample_size)
                    )

                data_dict[col] = col_array

            current_labels = None
            if config.value_label_keys:
                current_labels = dict.fromkeys(config.value_label_keys, "")  # label value unused in this function

            metadata.append(make_column_meta(col, current_labels))

        rel = con.from_arrow(pl.DataFrame(data_dict).to_arrow())

        return rel, metadata

    # AI-edited (Claude Opus 5.5): renamed types and classifier, and the cases from string_ids onwards
    @pytest.mark.parametrize(
        ("input_dict"),
        [
            {
                "col_a": ColumnConfig(ColumnType.CATEGORICAL, ["class_a", "class_b", "missing"]),
                "col_b": ColumnConfig(ColumnType.CATEGORICAL, ["class_a", "class_b", "missing"]),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CONTINUOUS, None),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CONTINUOUS, [99999.0, 99998.0]),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CATEGORICAL, ["class_a", "class_b", "missing"]),
                "col_c": ColumnConfig(ColumnType.CATEGORICAL, list(range(100))),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CATEGORICAL, ["class_a", "class_b", "missing"]),
                "col_c": ColumnConfig(ColumnType.CATEGORICAL, list(range(1_000))),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CATEGORICAL, ["class_a", "class_b", "missing"]),
                "col_c": ColumnConfig(ColumnType.CATEGORICAL, list(range(10_000))),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CONTINUOUS, list(range(10_000)), 0.5),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.CONTINUOUS, [None], 1),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(
                    ColumnType.CONTINUOUS,
                    [777, 888, 999],
                    frac_to_corrupt=0,
                    generation_func=lambda td: td.rng.binomial(n=1, p=0.5, size=td.sample_size),
                    expected_attr_type=ColumnType.CATEGORICAL,
                ),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.STRING, None),
            },
            {
                "col_a": ColumnConfig(ColumnType.CONTINUOUS, None),
                "col_b": ColumnConfig(ColumnType.STRING, ["-1"]),
            },
            {
                "col_a": ColumnConfig(
                    ColumnType.CONTINUOUS,
                    None,
                    generation_func=lambda td: td.make_identifiers(),
                ),
                "col_b": ColumnConfig(
                    ColumnType.CONTINUOUS,
                    None,
                    generation_func=lambda td: np.where(
                        td.rng.random(td.sample_size) < 0.05,  # noqa: PLR2004
                        "",
                        td.rng.random(td.sample_size).astype(str),
                    ),
                ),
            },
        ],
        ids=[
            "categorical_only",
            "continuous_only",
            "continuous_only_with_value_labels",
            "100_categories",
            "1k_categories",
            "10k_categories",
            "continuous_with_many_value_labels",
            "continuous_all_missing",
            "continuous_col_with_few_modalities",
            "string_ids",
            "string_with_value_labels",
            "numeric_strings_with_blanks",
        ],
    )
    def test_classify_columns(self, db_con: DuckDBPyConnection, input_dict: dict[str, ColumnConfig]):
        """Test the classification of NOTE attributes."""
        rel, col_meta = self.generate_input_data(db_con, input_dict)
        result = clean_notes(rel, col_meta)[1].column_types
        for col, config in input_dict.items():
            expected_type = config.expected_attr_type
            assert result[col] == expected_type, f"event attribute {col} incorrectly classified"

    # AI-generated (Claude Opus 5.5)
    def test_classify_all_nan_or_null(self, db_con: DuckDBPyConnection):
        """Test that a numeric column with value labels and only NaN and NULL values is continuous."""
        rel = db_con.sql("SELECT CASE WHEN i % 2 = 0 THEN 'nan'::DOUBLE END AS x FROM range(1000) t(i)")
        result = clean_notes(rel, [make_column_meta("x", {99: "missing"})])[1].column_types
        assert result == {"x": ColumnType.CONTINUOUS}

    # AI-generated (Claude Opus 5.5)
    def test_classify_empty_relation(self, db_con: DuckDBPyConnection):
        """Test that classifying a relation without rows does not fail."""
        rel = db_con.sql("SELECT 1.0::DOUBLE AS x, 'a'::VARCHAR AS y WHERE false")
        col_meta = [make_column_meta("x", {99: "missing"}), make_column_meta("y", None)]
        result = clean_notes(rel, col_meta)[1].column_types
        assert result == {"x": ColumnType.CONTINUOUS, "y": ColumnType.CONTINUOUS}

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        "value_labels",
        [None, {"265621593600.0": "unknown"}],
        ids=["no_labels", "with_labels"],
    )
    @pytest.mark.parametrize(
        "duckdb_type",
        [
            "DATE",
            "TIME",
            "TIME_NS",
            "TIME WITH TIME ZONE",
            "TIMESTAMP",
            "TIMESTAMP_S",
            "TIMESTAMP_MS",
            "TIMESTAMP_NS",
            "TIMESTAMP WITH TIME ZONE",
        ],
    )
    def test_classify_temporal(self, db_con: DuckDBPyConnection, duckdb_type: str, value_labels: dict | None):
        """Test that date and time columns are temporal, also if there are as many labels as distinct values."""
        rel = db_con.sql(f"SELECT CAST(NULL AS {duckdb_type}) AS x")
        cleaned, report = clean_notes(rel, [make_column_meta("x", value_labels)])
        assert report.column_types == {"x": ColumnType.TEMPORAL}
        assert cleaned.types == rel.types, "Temporal attributes should keep their type"

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("duckdb_type", "n_labels", "n_valid", "has_non_numeric", "expected_type"),
        [
            ("DOUBLE", None, 10, False, ColumnType.CONTINUOUS),
            ("VARCHAR", None, 10, True, ColumnType.STRING),
            ("DOUBLE", 3, 3, False, ColumnType.CATEGORICAL),
            ("DOUBLE", 3, 4, False, ColumnType.CONTINUOUS),
            ("VARCHAR", 3, 4, True, ColumnType.STRING),
            ("VARCHAR", 3, 2, True, ColumnType.CATEGORICAL),
            ("DOUBLE", 3, 0, False, ColumnType.CONTINUOUS),
            ("DATE", 3, 3, False, ColumnType.TEMPORAL),
        ],
        ids=[
            "no_labels",
            "no_labels_non_numeric",
            "within_labels",
            "more_values_than_labels",
            "more_values_than_labels_non_numeric",
            "categorical_non_numeric",
            "all_missing",
            "temporal_within_labels",
        ],
    )
    def test_column_type(
        self, duckdb_type: str, n_labels: int | None, n_valid: int, has_non_numeric: bool, expected_type: ColumnType
    ):
        """Test the classification rule on precomputed statistics."""
        value_labels = None if n_labels is None else dict.fromkeys(range(n_labels), "label")
        profile = ColumnProfile(
            make_column_meta("x", value_labels),
            duckdb_type,
            NOTE_POLICY,
            n_valid=n_valid,
            has_non_numeric=has_non_numeric,
        )
        assert profile.column_type == expected_type

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("duckdb_type", "n_labels", "approx_n_valid", "expected"),
        [
            ("DOUBLE", None, 1, False),
            ("DOUBLE", 10, None, True),
            ("DOUBLE", 10, 10, True),
            # error margin: 10 * (1 + N_SIGMA * APPROX_SD) = 17.8
            ("DOUBLE", 10, math.floor(10 * (1 + N_SIGMA * APPROX_SD)), True),
            ("DOUBLE", 10, math.ceil(10 * (1 + N_SIGMA * APPROX_SD)), False),
            ("DATE", 10, None, False),
        ],
        ids=["no_labels", "not_estimated", "as_many_as_labels", "within_margin", "above_margin", "temporal"],
    )
    def test_may_be_categorical(self, duckdb_type: str, n_labels: int | None, approx_n_valid: int, expected: bool):
        """Test that only an approximate count far above the number of labels rules out a categorical column."""
        value_labels = None if n_labels is None else dict.fromkeys(range(n_labels), "label")
        profile = ColumnProfile(
            make_column_meta("x", value_labels), duckdb_type, NOTE_POLICY, approx_n_valid=approx_n_valid, n_valid=3
        )
        assert profile.may_be_categorical == expected
        assert (profile.column_type == ColumnType.CATEGORICAL) == expected

    # AI-generated (Claude Opus 5.5)
    def test_only_possibly_categorical_columns_are_grouped(
        self, db_con: DuckDBPyConnection, monkeypatch: pytest.MonkeyPatch
    ):
        """Test that columns that the approximate count rules out as categorical are not grouped on their values.

        Their labelled values and NaN still become NULL if they are continuous.
        """
        rel = db_con.sql(
            "SELECT CASE WHEN i % 10 = 0 THEN 99.0 WHEN i % 10 = 1 THEN 'nan'::DOUBLE ELSE i + 1000 END AS AMOUNT, "
            "CASE WHEN i % 10 = 0 THEN ' 99' ELSE CAST(i + 1000 AS VARCHAR) END AS AMOUNT_STR, "
            "CASE WHEN i % 10 = 0 THEN '-1' ELSE 'AB' || i END AS ID_LAB, "
            "'AB' || i AS ID, "
            "(i % 3)::DOUBLE AS CAT "
            "FROM range(1000) t(i)"
        )
        col_meta = [
            make_column_meta("AMOUNT", {99: "unknown"}),
            make_column_meta("AMOUNT_STR", {"99": "unknown"}),
            make_column_meta("ID_LAB", {"-1": "unknown"}),
            make_column_meta("ID", None),
            make_column_meta("CAT", {0: "a", 1: "b", 2: "c"}),
        ]
        grouped = []
        distinct_values = ColumnCleaner.distinct_values

        def spy(cleaner: ColumnCleaner, column: str) -> duckdb.DuckDBPyRelation:
            grouped.append(column)
            return distinct_values(cleaner, column)

        monkeypatch.setattr(ColumnCleaner, "distinct_values", spy)

        result, report = clean_notes(rel, col_meta)

        assert grouped == ["CAT"]
        assert report.column_types == {
            "AMOUNT": ColumnType.CONTINUOUS,
            "AMOUNT_STR": ColumnType.CONTINUOUS,
            "ID_LAB": ColumnType.STRING,
            "ID": ColumnType.STRING,
            "CAT": ColumnType.CATEGORICAL,
        }
        assert result.types == ["DOUBLE", "DOUBLE", "VARCHAR", "VARCHAR", "DOUBLE"]
        counts = result.aggregate("count(AMOUNT), count(AMOUNT_STR), count(ID_LAB), count(ID), count(CAT)")
        assert counts.fetchall()[0] == (800, 900, 1000, 1000, 1000), "NaN and labels of continuous columns are NULL"

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("policy", "expected_strings", "expected_numbers"),
        [
            (NOTE_POLICY, [*ALNUM_IDS, "", "-", "ONBEKEND"], [*NUMERIC_IDS, 999999.0, 1.0, 2.0]),
            (NOTE_POLICY_DETECT, [*ALNUM_IDS, None, None, None], [*NUMERIC_IDS, None, 1.0, 2.0]),
        ],
        ids=["detection_off", "detection_on"],
    )
    def test_detect_missing_is_optional(
        self, db_con: DuckDBPyConnection, policy: CleaningPolicy, expected_strings: list, expected_numbers: list
    ):
        """Test that blanks, words in numbered columns and placeholders are only missing with detection on."""
        rel = make_key_relation(
            db_con, {"S": [*ALNUM_IDS, "", "-", "ONBEKEND"], "X": [*NUMERIC_IDS, 999999.0, 1.0, 2.0]}
        )
        col_meta = [make_column_meta("S", None), make_column_meta("X", None)]

        result, report = clean_notes(rel, col_meta, policy)

        assert report.column_types == {"S": ColumnType.STRING, "X": ColumnType.CONTINUOUS}
        assert [row[0] for row in result.select("S").fetchall()] == expected_strings
        assert [row[0] for row in result.select("X").fetchall()] == expected_numbers

    # AI-generated (Claude Opus 5.5)
    def test_labelled_values_of_continuous_attributes_are_missing(self, db_con: DuckDBPyConnection):
        """Test that labelled values become NULL in a continuous attribute, but are kept in a categorical one."""
        rel = make_key_relation(db_con, {"CONT": [*NUMERIC_IDS, 99.0], "CAT": [*([1.0, 2.0] * 10), 99.0]})
        col_meta = [make_column_meta("CONT", {99: "unknown"}), make_column_meta("CAT", {1: "a", 2: "b", 99: "c"})]

        result, report = clean_notes(rel, col_meta)

        assert report.column_types == {"CONT": ColumnType.CONTINUOUS, "CAT": ColumnType.CATEGORICAL}
        assert result.types == ["DOUBLE", "DOUBLE"]
        assert [row[0] for row in result.select("CONT").fetchall()] == [*NUMERIC_IDS, None]
        assert [row[0] for row in result.select("CAT").fetchall()] == [*([1.0, 2.0] * 10), 99.0]

    # AI-generated (Kimi K3)
    @pytest.mark.parametrize(
        ("values", "value_labels", "expected_type"),
        [
            ([0.1, 0.2, 99.0, 0.3], None, ColumnType.CONTINUOUS),
            (
                [1.0, 2.0, 99.0, 1.0],
                {1: "one", 2: "two", 99: "unknown"},
                ColumnType.CATEGORICAL,
            ),
        ],
        ids=["continuous", "categorical"],
    )
    def test_custom_missing(
        self,
        db_con: DuckDBPyConnection,
        values: list[float],
        value_labels: dict | None,
        expected_type: ColumnType,
    ):
        """Test that a custom missing value becomes NULL in either column type."""
        rel = make_key_relation(db_con, {"X": values})
        cbs_missing_value = 99
        config = SilverConfig(
            primary_key={"person": "KEY"},
            event_name="event",
            custom_missing={"X": [cbs_missing_value]},
        )

        result, column_types = clean_note_columns(rel, rel, config, [make_column_meta("X", value_labels)])

        assert column_types == {"X": expected_type}
        assert result.select("X").fetchall() == [(None if value == cbs_missing_value else value,) for value in values]

    # AI-generated (Claude Opus 5.5)
    def test_nan_is_not_a_category(self, db_con: DuckDBPyConnection):
        """Test that NaN is missing, and does not count as a value of a categorical attribute."""
        rel = make_key_relation(db_con, {"CAT": [1.0, 2.0, math.nan, 1.0]})

        result, report = clean_notes(rel, [make_column_meta("CAT", {1: "a", 2: "b"})])

        assert report.column_types == {"CAT": ColumnType.CATEGORICAL}
        assert [row[0] for row in result.fetchall()] == [1.0, 2.0, None, 1.0]

    # AI-edited (Claude Opus 5.5): refactor of hand-written test
    def test_categorical_with_missing_label(self, db_con: DuckDBPyConnection):
        """Test that an unlabelled "-" is a value of a string attribute, unless detection makes it missing."""
        rel = make_key_relation(db_con, {"CAT": ["A", "B", "-", "A"]})
        col_meta = [make_column_meta("CAT", {"A": "A", "B": "B"})]

        # without detection, "-" is a third value for two labels, so the attribute is a string
        result, report = clean_notes(rel, col_meta)
        assert report.column_types == {"CAT": ColumnType.STRING}
        assert [row[0] for row in result.fetchall()] == ["A", "B", "-", "A"]

        # with detection, "-" is missing, so the two values left fit the labels and the attribute is categorical
        result, report = clean_notes(rel, col_meta, NOTE_POLICY_DETECT)
        assert report.column_types == {"CAT": ColumnType.CATEGORICAL}
        assert result.types == ["VARCHAR"], "Categorical attributes keep their type"
        assert [row[0] for row in result.fetchall()] == ["A", "B", None, "A"]

    # AI-generated (Claude Opus 5.5)
    def test_types_follow_stats_relation(self, db_con: DuckDBPyConnection):
        """Test that the type is decided on the relation of the statistics, such as the whole bronze file."""
        full = make_key_relation(db_con, {"S": ["1", "2", "AB3"]})
        rel = full.filter("S <> 'AB3'")

        result, report = ColumnCleaner(rel, [make_column_meta("S", None)], {"S": NOTE_POLICY}, stats_rel=full).run()

        assert report.column_types == {"S": ColumnType.STRING}
        assert result.types == ["VARCHAR"], "A string attribute stays VARCHAR, even if the filtered rows are numeric"

    # AI-generated (Claude Opus 5.5)
    def test_clean_note_columns_rejects_unknown_columns(self, db_con: DuckDBPyConnection):
        """Test that a column in detect_missing_cols that is not a NOTE attribute raises an error."""
        rel = make_key_relation(db_con, {"X": NUMERIC_IDS})
        config = SilverConfig(
            primary_key={"person": "KEY"}, event_name="event", apply_event_date="01-01", detect_missing_cols=["NOPE"]
        )
        with pytest.raises(ValueError, match="NOPE"):
            clean_note_columns(rel, rel, config, [make_column_meta("X", None)])


@pytest.mark.parametrize(
    ("date_types", "date_fmt"),
    [(int, "YYYYMMDD"), (str, "YYYYMMDD"), (str, "YYYY-MM-DD")],
    ids=["integer", "string", "string-with-dash"],
)
@pytest.mark.parametrize(
    ("corrupted_column", "missing_rows_are_valid"),
    [("END_DATE", True), ("START_DATE", False)],
    ids=["missing_in_attr_col", "missing_in_event_time_col"],
)
class TestDateCols(TestData):
    """Test cleaning of time columns."""

    date_type_mapping: Mapping[str, str] = {
        "YYYYMMDD": "%Y%m%d",
        "YYYY-MM-DD": "%Y-%m-%d",
    }

    def _make_date_col(self, date_fmt: str, date_types: type) -> np.ndarray:
        dates = pl.Series(self.random_dates().astype(str))
        if date_fmt == "YYYYMMDD":
            dates = dates.str.replace_all("-", "")
        return np.array(dates).astype(date_types)

    def test_clean_date_cols(
        self,
        db_con: duckdb.DuckDBPyConnection,
        corrupted_column: str,
        missing_rows_are_valid: bool,
        date_types: type,
        date_fmt: str,
    ) -> None:
        """Test cleaning of date columns.

        Test case is inspired by partnership file, which records one partnership
        per row, with end and start date. The test config is for extracting the
        start event. Here, missing rows are valid for the end date, but not
        for the start date column.
        """
        data_dict = {
            "PERSON": self.make_identifiers().astype(np.int64),
            "START_DATE": self._make_date_col(date_fmt, date_types),
            "END_DATE": self._make_date_col(date_fmt, date_types),
        }

        date_length = len(date_fmt)
        cbs_missing = "8" * date_length
        missing_values: list[str | int] = [int(cbs_missing)] if date_types is int else [cbs_missing, "-" * date_length]

        if date_types is int:
            # another missing value as CBS might use it
            # not custom missing, but detected by column cleaner
            missing_values.append(99999999)

        data_dict[corrupted_column] = self.corrupt(
            x=data_dict[corrupted_column],
            inject=missing_values,
            size=int(0.2 * self.sample_size),
            valid=missing_rows_are_valid,
        )

        rel = db_con.from_arrow(pl.DataFrame(data_dict).to_arrow())

        config_for_start_event = SilverConfig(
            primary_key={"person": "PERSON"},
            event_name="partnership",
            date_cols=["START_DATE", "END_DATE"],
            event_date_col="START_DATE",
            date_col_fmt=self.date_type_mapping[date_fmt],
            custom_missing={corrupted_column: [cbs_missing]},
        )
        col_meta = [
            make_column_meta("START_DATE", None),
            make_column_meta("END_DATE", None),
        ]
        output = clean_date_columns(rel, rel, config_for_start_event, col_meta)
        assert output.shape[0] == self.validity_mask.sum(), "Handles missing rows incorrectly."
        assert output.types == [BIGINT, DATE, DATE], "Returns incorrect column types."

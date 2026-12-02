# AI-generated (Claude Opus 5.5): this whole module
import logging
import math
import duckdb
import polars as pl
import pytest
from _duckdb import DuckDBPyConnection
from data_pipeline.key_columns import KeyColumnCleaner
from data_pipeline.key_columns import KeyColumnProfile
from data_pipeline.key_columns import MissingKeyReport
from data_pipeline.silver import MAX_FRAC_DROP_MISSING_KEYS
from data_pipeline.silver import SilverConfig
from data_pipeline.silver import clean_key_columns
from .conftest import make_column_meta

DIGIT_IDS = [f"{i:09d}" for i in range(1, 21)]


ALNUM_IDS = [f"AB{i:06d}" for i in range(1, 21)]


NUMERIC_IDS = [float(i) for i in range(1, 21)]


CODES = [f"{i:04d}" for i in range(1, 21)]


MISSING_KEY_CONFIG = SilverConfig(primary_key={"person": "KEY"}, event_name="event", apply_event_time="01-01")


def make_key_relation(con: DuckDBPyConnection, columns: dict[str, list]) -> duckdb.DuckDBPyRelation:
    """Create a relation from lists of key values."""
    return con.from_arrow(pl.DataFrame(columns, strict=False).to_arrow())


def column_type(rel: duckdb.DuckDBPyRelation, column: str) -> str:
    """DuckDB type of a column, as a string."""
    return str(rel.types[rel.columns.index(column)])


class TestKeyColumnCleaner:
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

        result, report = KeyColumnCleaner(rel, col_meta, ["KEY"]).run()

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

        result, report = KeyColumnCleaner(rel, col_meta, ["KEY"]).run()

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

        result, report = KeyColumnCleaner(rel, col_meta, ["K1", "K2"]).run()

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

        result, report = KeyColumnCleaner(rel, col_meta, ["KEY"]).run()

        assert not report.has_missing, f"No value should be missing: {report.top_missing_values}"
        assert result.order("KEY").select("SEC").fetchall() == [(int(code),) for code in codes]

    def test_enum_key_without_null_member(self, db_con: DuckDBPyConnection):
        """Test that a categorical secondary key with missing values does not get a 'None' member."""
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS, "SEC": [*(["R", "B"] * 9), "R", ""]})
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", {"R": "entity1", "B": "entity2"})]

        result, _ = KeyColumnCleaner(rel, col_meta, ["KEY"]).run()

        assert column_type(result, "SEC") == "ENUM('B', 'R')"

    def test_all_missing_labelled_key_is_not_categorical(self, db_con: DuckDBPyConnection):
        """Test that a labelled secondary key whose values are all missing is not cast to an ENUM without members."""
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS, "SEC": [""] * len(DIGIT_IDS)})
        col_meta = [make_column_meta("KEY", None), make_column_meta("SEC", {"R": "person"})]

        result, _ = KeyColumnCleaner(rel, col_meta, ["KEY"]).run()

        assert result.select("SEC").fetchall() == [(None,)] * len(DIGIT_IDS)
        assert column_type(result, "SEC") == "BIGINT"

    def test_report_summary(self):
        """Test the summary of the report."""
        report = MissingKeyReport(
            primary_key_columns=["K1"],
            n_rows=200,
            n_rows_dropped=3,
            n_missing={"K1": 3, "K2": 12, "SEC": 0},
            top_missing_values={"K1": [("NULL", 2), ("''", 1)], "K2": [("'-'", 10)]},
        )
        assert str(report) == (
            "Dropped 3 of 200 rows (1.5%) with a missing primary key.\n"
            "  K1 (rows dropped), 3 missing: NULL (2), '' (1)\n"
            "  K2 (set to NULL), 12 missing: '-' (10), ..."
        )

    @pytest.mark.parametrize(
        ("n_with_digit", "n_unlabelled", "expected"),
        [(9, 10, True), (8, 10, False), (5, 5, True), (0, 0, False)],
        ids=["at_threshold", "below_threshold", "all_with_digit", "empty"],
    )
    def test_is_numbered(self, n_with_digit: int, n_unlabelled: int, expected: bool):
        """Test when a VARCHAR key counts as numbered, at MIN_FRAC_DIGIT_KEY_VALUES = 0.9."""
        profile = KeyColumnProfile(
            make_column_meta("KEY", None), "VARCHAR", n_with_digit=n_with_digit, n_unlabelled=n_unlabelled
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
        profile = KeyColumnProfile(make_column_meta("KEY", value_labels), "VARCHAR", n_unlabelled=n_unlabelled)
        assert profile.labels_are_missing == expected

    def test_clean_key_columns_logs_report(self, db_con: DuckDBPyConnection, caplog: pytest.LogCaptureFixture):
        """Test that dropped rows are reported in the log."""
        rel = make_key_relation(db_con, {"KEY": [*DIGIT_IDS, "", ""]})
        col_meta = [make_column_meta("KEY", None)]

        with caplog.at_level(logging.WARNING, logger="data_pipeline.silver"):
            result = clean_key_columns(rel, MISSING_KEY_CONFIG, col_meta)

        assert result.shape[0] == len(DIGIT_IDS)
        assert "KEY (rows dropped), 2 missing: '' (2)" in caplog.text

    def test_clean_key_columns_raises_above_max_frac(self, db_con: DuckDBPyConnection):
        """Test that dropping too many rows raises an error."""
        n_missing = math.ceil(len(DIGIT_IDS) * (MAX_FRAC_DROP_MISSING_KEYS)) + 2
        rel = make_key_relation(db_con, {"KEY": DIGIT_IDS + [""] * n_missing})

        with pytest.raises(RuntimeError, match="missing primary key"):
            clean_key_columns(rel, MISSING_KEY_CONFIG, [make_column_meta("KEY", None)])

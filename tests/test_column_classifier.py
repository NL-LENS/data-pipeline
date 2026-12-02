from collections.abc import Callable
from dataclasses import dataclass
import math
import duckdb
import numpy as np
import polars as pl
import pytest
from _duckdb import DuckDBPyConnection
from data_pipeline.column_classifier import INTEGER_PATTERN, N_SIGMA, APPROX_SD
from data_pipeline.column_classifier import ColumnClassifier
from data_pipeline.column_classifier import ColumnStats
from data_pipeline.column_classifier import ColumnType
from data_pipeline.schemas import SavColumnMeta
from .conftest import TestData
from .conftest import make_column_meta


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


class TestColumnClassifier(TestData):
    """Test the column classification."""

    # AI-edited (Claude Opus 5.5): renamed types, support for string columns, and use of make_column_meta
    def generate_input_data(
        self, con: DuckDBPyConnection, input_dict: dict[str, ColumnConfig]
    ) -> tuple[duckdb.DuckDBPyRelation, list[SavColumnMeta]]:
        """Generate input data along metadata."""
        data_dict = {}
        metadata = []
        for col, config in input_dict.items():
            if config.attribute_type == ColumnType.CATEGORICAL:
                if config.value_label_keys is None:
                    msg = "For categorical columns, value_label_keys are necessary"
                    raise RuntimeError(msg)
                data_dict[col] = self.make_categorical(config.value_label_keys)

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
        """Test the ColumnClassifier with the default numeric pattern."""
        rel, col_meta = self.generate_input_data(db_con, input_dict)
        classifier = ColumnClassifier(rel, col_meta)
        result = classifier.run()
        for col, config in input_dict.items():
            expected_type = config.expected_attr_type
            assert result[col] == expected_type, f"event attribute {col} incorrectly classified"

    # AI-generated (Claude Opus 5.5)
    def test_classify_with_integer_pattern(self, db_con: DuckDBPyConnection):
        """Test that only integer strings are numeric when using the integer pattern, as for keys."""
        input_dict = {
            "int_strings": ColumnConfig(ColumnType.CONTINUOUS, None, generation_func=lambda td: td.make_identifiers()),
            "decimal_strings": ColumnConfig(
                ColumnType.CONTINUOUS,
                None,
                generation_func=lambda td: td.rng.random(td.sample_size).astype(str),
                expected_attr_type=ColumnType.STRING,
            ),
            "alphanumeric_strings": ColumnConfig(ColumnType.STRING, None),
            "categorical_strings": ColumnConfig(ColumnType.CATEGORICAL, ["R", "not_R"]),
        }
        rel, col_meta = self.generate_input_data(db_con, input_dict)
        result = ColumnClassifier(rel, col_meta, numeric_pattern=INTEGER_PATTERN).run()
        for col, config in input_dict.items():
            assert result[col] == config.expected_attr_type, f"column {col} incorrectly classified"

    # AI-generated (Claude Opus 5.5)
    def test_classify_all_nan_or_null(self, db_con: DuckDBPyConnection):
        """Test that a numeric column with value labels and only NaN and NULL values is continuous."""
        rel = db_con.sql("SELECT CASE WHEN i % 2 = 0 THEN 'nan'::DOUBLE END AS x FROM range(1000) t(i)")
        result = ColumnClassifier(rel, [make_column_meta("x", {99: "missing"})]).run()
        assert result == {"x": ColumnType.CONTINUOUS}

    # AI-generated (Claude Opus 5.5)
    def test_classify_empty_relation(self, db_con: DuckDBPyConnection):
        """Test that classifying a relation without rows does not fail."""
        rel = db_con.sql("SELECT 1.0::DOUBLE AS x, 'a'::VARCHAR AS y WHERE false")
        col_meta = [make_column_meta("x", {99: "missing"}), make_column_meta("y", None)]
        result = ColumnClassifier(rel, col_meta).run()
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
        result = ColumnClassifier(rel, [make_column_meta("x", value_labels)]).run()
        assert result == {"x": ColumnType.TEMPORAL}

    @pytest.mark.parametrize(
        ("stats", "expected_type"),
        [
            (ColumnStats(n_labels=None), ColumnType.CONTINUOUS),
            (ColumnStats(n_labels=None, has_non_numeric=True), ColumnType.STRING),
            (ColumnStats(n_labels=3, approx_distinct=3, exact_distinct=3), ColumnType.CATEGORICAL),
            (ColumnStats(n_labels=3, approx_distinct=4, exact_distinct=4), ColumnType.CONTINUOUS),
            (ColumnStats(n_labels=3, approx_distinct=4, exact_distinct=4, has_non_numeric=True), ColumnType.STRING),
            (ColumnStats(n_labels=3, approx_distinct=50), ColumnType.CONTINUOUS),
            (
                ColumnStats(n_labels=3, approx_distinct=2, exact_distinct=2, has_non_numeric=True),
                ColumnType.CATEGORICAL,
            ),
            (ColumnStats(n_labels=3, exact_distinct=3, is_temporal=True), ColumnType.TEMPORAL),
        ],
        ids=[
            "no_labels",
            "no_labels_non_numeric",
            "within_labels",
            "more_values_than_labels",
            "more_values_than_labels_non_numeric",
            "no_exact_count",
            "categorical_non_numeric",
            "temporal_within_labels",
        ],
    )
    def test_column_stats_classify(self, stats: ColumnStats, expected_type: ColumnType):
        """Test the classification rule on precomputed statistics."""
        assert stats.classify() == expected_type

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("stats", "expected"),
        [
            (ColumnStats(n_labels=None, approx_distinct=1), False),
            (ColumnStats(n_labels=10, approx_distinct=10), True),
            # error margin: 10 * (1 + N_SIGMA * APPROX_SD) = 17.8
            (ColumnStats(n_labels=10, approx_distinct=math.floor(10 * (1 + N_SIGMA * APPROX_SD))), True),
            (ColumnStats(n_labels=10, approx_distinct=math.ceil(10 * (1 + N_SIGMA * APPROX_SD))), False),
            (ColumnStats(n_labels=10, approx_distinct=1, all_missing=True), False),
            (ColumnStats(n_labels=10, is_temporal=True), False),
        ],
        ids=["no_labels", "equal_to_labels", "within_margin", "beyond_margin", "all_missing", "temporal"],
    )
    def test_column_stats_needs_exact_count(self, stats: ColumnStats, expected: bool):
        """Test which columns need an exact distinct count."""
        assert stats.needs_exact_count == expected

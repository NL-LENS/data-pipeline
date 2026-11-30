"""Classify columns as continuous, categorical, string or temporal.

For approx_count_distinct, see
- DuckDB implements https://arxiv.org/pdf/1702.01284, see
https://github.com/duckdb/duckdb/blob/2666f35707b758621f7b4e6e9694be35b41c10b5/src/include/duckdb/common/types/hyperloglog.hpp#L25
- Basic algorithm has ~= 2% error margin
    - https://en.wikipedia.org/wiki/HyperLogLog
    - https://algo.inria.fr/flajolet/Publications/FlFuGaMe07.pdf
- As reported in the discussion here https://github.com/duckdb/duckdb/issues/20916,
the error varies depending on the registers used in the algorithm. For few registers (64), the
theoretical error is 13%. In some tests, the implementation had an average error
of 3%.
"""

from dataclasses import dataclass
from enum import StrEnum
from _duckdb import DuckDBPyRelation
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.duckdb_base import DUCKDB_TEMPORAL_TYPES
from data_pipeline.schemas import SavColumnMeta

N_SIGMA = 6


APPROX_SD = 0.13


# AI-generated (Claude Opus 5.5)
NUMERIC_PATTERN = r"\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\s*"
r"""Regular expression selecting VARCHAR values that are numbers, used for NOTE attributes.

The pattern is matched against the whole value with DuckDB's ``regexp_full_match``,
so it needs no anchors. In order, a matching value consists of:

- ``\s*``: optional leading whitespace;
- ``[+-]?``: an optional sign;
- ``(\d+\.?\d*|\.\d+)``: digits, optionally followed by a decimal point and more
  digits (``12``, ``12.``, ``12.5``), or a decimal point followed by digits (``.5``);
- ``([eE][+-]?\d+)?``: an optional exponent in scientific notation (``e-05``, ``E3``);
- ``\s*``: optional trailing whitespace.

Matches, for instance, ``"42"``, ``" -3.14 "``, ``"+.5"``, ``"1.2e-05"`` and ``"000123"``.
Does not match ``""``, ``"AB123"``, ``"12,5"`` (decimal comma), ``"1_000"``, ``"nan"``,
``"inf"``, ``"0x1F"`` or ``"2003-04-05"``.

See :py:class:`~data_pipeline.column_classifier.ColumnClassifier`.
"""


# AI-generated (Claude Opus 5.5)
INTEGER_PATTERN = r"\s*[+-]?\d+\s*"
r"""Regular expression selecting VARCHAR values that are integers, used for primary and secondary keys.

The pattern is matched against the whole value with DuckDB's ``regexp_full_match``,
so it needs no anchors. In order, a matching value consists of:

- ``\s*``: optional leading whitespace;
- ``[+-]?``: an optional sign;
- ``\d+``: one or more digits;
- ``\s*``: optional trailing whitespace.

Matches, for instance, ``"42"``, ``" -7 "`` and ``"000123456"``. Leading zeros are
lost once such a key is cast to BIGINT. Does not match ``""``, ``"12.5"``, ``"1E3"`` or
``"AB123"``, so key columns with such values are kept as VARCHAR instead of being
rounded or failing the cast to BIGINT.

See :py:class:`~data_pipeline.column_classifier.ColumnClassifier`.
"""


# AI-edited (Claude Opus 5.5): renamed from NoteAttributeType, added STRING and extended the docstring
class ColumnType(StrEnum):
    """Encodes types of columns: note attributes as well as primary and secondary keys.

    - continuous: numeric column. Keys are cast to BIGINT, note attributes to DOUBLE.
    - categorical: column whose values match the declared categories. Keys are cast to ENUM.
    - string: VARCHAR column with non-numeric values, for instance alphanumeric
      identifiers. Kept as VARCHAR.
    - temporal: date, time or timestamp column. Note attributes keep their DuckDB type;
      not supported for keys.
    """

    CONTINUOUS = "continuous"
    CATEGORICAL = "categorical"
    STRING = "string"
    TEMPORAL = "temporal"


# AI-generated (Claude Opus 5.5)
@dataclass
class ColumnStats:
    """Statistics of one column, from which :py:class:`ColumnClassifier` derives its type.

    Parameters
    ----------
    n_labels
        Number of value labels declared in the .sav metadata, or None if the
        column has none.
    approx_distinct
        Approximate count of distinct values. Only computed for columns with value labels.
    all_missing
        True if the column is numeric and all its values are NaN or NULL.
        Only computed for columns with value labels.
    has_non_numeric
        True if the column is VARCHAR and at least one value that is neither NULL
        nor blank does not match the numeric pattern of the classifier.
    exact_distinct
        Exact count of distinct values. Only computed if
        :py:attr:`~data_pipeline.column_classifier.ColumnStats.needs_exact_count` is True.
    is_temporal
        True if the column has a date, time or timestamp type. No other statistics are
        computed for such columns.
    """

    n_labels: int | None
    approx_distinct: int = 0
    all_missing: bool = False
    has_non_numeric: bool = False
    exact_distinct: int | None = None
    is_temporal: bool = False

    @property
    def needs_exact_count(self) -> bool:
        """True if only the exact distinct count can decide whether the column is categorical.

        This is the case for non-temporal columns with value labels that are not
        all missing, and whose approximate distinct count is within the error margin
        of the number of value labels.
        """
        if self.is_temporal or self.n_labels is None or self.all_missing:
            return False
        return self.approx_distinct <= self.n_labels * (1 + N_SIGMA * APPROX_SD)

    def classify(self) -> ColumnType:
        """Return the type of the column."""
        if self.is_temporal:
            return ColumnType.TEMPORAL
        if self.n_labels is not None and self.exact_distinct is not None and self.exact_distinct <= self.n_labels:
            return ColumnType.CATEGORICAL
        if self.has_non_numeric:
            return ColumnType.STRING
        return ColumnType.CONTINUOUS


# AI-edited (Claude Opus 5.5): rewritten from the hand-written AttributeClassifier
class ColumnClassifier:
    """Classifier for columns: primary/secondary keys and event attributes.

    Parameters
    ----------
    rel
        Relation with the data to operate on.
    col_meta
        Metadata of the columns in `rel` to classify.
    numeric_pattern
        Regular expression that non-blank values of a VARCHAR column must fully
        match for the column to be considered numeric. Defaults to
        :py:data:`~data_pipeline.column_classifier.NUMERIC_PATTERN` (decimals, optionally
        in scientific notation).
        For key columns, use :py:data:`~data_pipeline.column_classifier.INTEGER_PATTERN`.

    Notes
    -----
    A column with a date, time or timestamp type in DuckDB is classified as temporal,
    regardless of its values and value labels. Hence, its type does not depend on
    which labels a file happens to declare.

    Any other column is classified as categorical if all of the following hold:
        - it has value labels in the .sav metadata.
        - its approximate count of distinct values is at most the number of value
        labels plus :py:data:`~data_pipeline.column_classifier.N_SIGMA` standard deviations.
        The standard deviation is assumed to be :py:data:`~data_pipeline.column_classifier.APPROX_SD`
        of the number of value labels, which is conservative.
        - it is not a numeric column whose values are all NaN or NULL. Such columns
        hold variables that were not measured but retroactively added to the design schema.
        - its exact count of distinct values is at most the number of value labels.

    Of the remaining columns, a column is classified as string if it is of VARCHAR type and at least
    one value that is neither NULL nor blank does not match `numeric_pattern`, for
    instance alphanumeric identifiers such as "AB12345". Otherwise, it is
    classified as continuous.

    The statistics are computed with two queries: one aggregate with the approximate
    distinct counts, the missingness and the string check of all columns, and one
    exact distinct count for only the columns that the first query cannot decide.
    See :py:class:`~data_pipeline.column_classifier.ColumnStats`.
    """

    def __init__(self, rel: DuckDBPyRelation, col_meta: list[SavColumnMeta], numeric_pattern: str = NUMERIC_PATTERN):
        self.rel = rel
        self.col_meta = col_meta
        self.numeric_pattern = numeric_pattern

    def run(self) -> dict[str, str]:
        """Classify the columns.

        Returns
        -------
        dict[str, str]
            Mapping of column names to their :py:class:`~data_pipeline.column_classifier.ColumnType`.
        """
        stats = self.profile()
        self.count_exact_distinct(stats)
        return {col: col_stats.classify() for col, col_stats in stats.items()}

    def profile(self) -> dict[str, ColumnStats]:
        """Compute the statistics of all columns, except the exact distinct counts, in one query."""
        col_types = dict(zip(self.rel.columns, self.rel.types, strict=True))
        stats = {
            meta.variable: ColumnStats(
                n_labels=None if meta.value_labels is None else len(meta.value_labels),
                is_temporal=col_types[meta.variable] in DUCKDB_TEMPORAL_TYPES,
            )
            for meta in self.col_meta
        }

        queries: list[str] = []
        targets: list[tuple[str, str]] = []  # (column, ColumnStats field) filled by each query
        for col, col_stats in stats.items():
            if col_stats.is_temporal:
                continue
            if col_stats.n_labels is not None:
                queries.append(f"approx_count_distinct({col})")
                targets.append((col, "approx_distinct"))
                if col_types[col] in DUCKDB_NUMERIC_TYPES:
                    # count(*) with FILTER returns 0, not NULL, when all values are NULL or there are no rows
                    queries.append(f"count(*) FILTER (WHERE NOT isnan({col})) = 0")
                    targets.append((col, "all_missing"))
            if col_types[col] == "VARCHAR":
                queries.append(
                    f"bool_or(NOT regexp_full_match({col}, '{self.numeric_pattern}') AND trim({col}) <> '') IS TRUE"
                )
                targets.append((col, "has_non_numeric"))

        if len(queries) == 0:
            return stats

        # an aggregate without groups returns exactly one row
        values = self.rel.aggregate(", ".join(queries)).fetchall()[0]
        for (col, attr), value in zip(targets, values, strict=True):
            setattr(stats[col], attr, value)
        return stats

    def count_exact_distinct(self, stats: dict[str, ColumnStats]) -> None:
        """Add the exact distinct count to the columns that need it, in one query."""
        cols = [col for col, col_stats in stats.items() if col_stats.needs_exact_count]
        if len(cols) == 0:
            return

        values = self.rel.aggregate(", ".join(f"COUNT(DISTINCT {col})" for col in cols)).fetchall()[0]
        for col, n_distinct in zip(cols, values, strict=True):
            stats[col].exact_distinct = n_distinct

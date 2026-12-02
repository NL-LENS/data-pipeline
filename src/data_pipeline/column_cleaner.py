# AI-generated (Claude Opus 5.5): this whole module, except where marked otherwise. Merged from the
# modules key_columns and column_classifier; the column classification was rewritten from the
# hand-written AttributeClassifier. N_SIGMA and APPROX_SD are hand-written, see their marker.
"""Clean columns: set their missing values to NULL, and cast them to their types.

Primary and secondary keys, and event attributes (NOTE columns), are cleaned by
:py:class:`ColumnCleaner`, each kind of column following its :py:class:`CleaningPolicy`.
"""

import math
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from enum import StrEnum
from _duckdb import DuckDBPyRelation
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.duckdb_base import DUCKDB_TEMPORAL_TYPES
from data_pipeline.schemas import SavColumnMeta

MIN_FRAC_DIGIT_VALUES = 0.9
"""Smallest fraction of distinct values with a digit for a VARCHAR column to count as numbered.

In a numbered column, such as a key with values ``"000012345"`` or ``"AB012345"``, values
without any digit, such as ``"ONBEKEND"``, mark missing values. See :py:class:`ColumnCleaner`.
"""


MIN_PLACEHOLDER_DIGITS = 4
"""Smallest number of nines in a placeholder code for a missing value, such as ``9999`` or ``999999999``.

Shorter codes, such as ``99``, are too often valid values. See :py:class:`ColumnCleaner`.
"""


MAX_FRAC_MISSING_LABELS = 0.1
"""Largest number of value labels of a column, as a fraction of its distinct unlabelled values,
for the labels to declare missing values.

Identifiers have many distinct values, of which only a few, such as ``999999999``, have a label.
A key with more labels has labels for its categories, such as municipality codes, even if
some of its values have no label. See :py:class:`ColumnCleaner`.
"""


# Hand-written, formerly in the module silver. AI-edited (Claude Opus 5.5): the docstrings, from the notes on
# approx_count_distinct there
N_SIGMA = 6
"""Number of standard deviations by which an approximate count of distinct values must exceed the
number of value labels to rule out a categorical column.

:py:class:`ColumnCleaner` does not list the distinct values of such a column, see
:py:attr:`ColumnProfile.may_be_categorical`. The standard deviation is taken as
:py:data:`APPROX_SD` of the number of value labels, which is conservative: a column with at most
as many distinct values as labels has an estimate with at most that standard deviation.
"""


APPROX_SD = 0.13
"""Relative standard deviation of DuckDB's ``approx_count_distinct``.

DuckDB implements HyperLogLog after https://arxiv.org/pdf/1702.01284, see
https://github.com/duckdb/duckdb/blob/2666f35707b758621f7b4e6e9694be35b41c10b5/src/include/duckdb/common/types/hyperloglog.hpp#L25.
The basic algorithm has an error of about 2%, see https://en.wikipedia.org/wiki/HyperLogLog and
https://algo.inria.fr/flajolet/Publications/FlFuGaMe07.pdf. As reported in
https://github.com/duckdb/duckdb/issues/20916, the error depends on the number of registers in
the algorithm: for few registers (64), the theoretical error is 13%. In some tests, the
implementation had an average error of 3%.
"""


MAX_LISTED_MISSING_VALUES = 1000
"""Largest number of distinct missing values of a column that are filtered as a list.

:py:class:`ColumnCleaner` lists the missing values of each column once, and filters on that
list, which is much faster than its rules. For a column with more distinct missing values,
it filters on the rules instead.
"""


LETTER_OR_DIGIT_PATTERN = r"[\pL\pN]"
"""Regular expression selecting values with at least one letter or digit, in any script.

Matched with DuckDB's ``regexp_matches``, which looks for the pattern anywhere in the value.
Matches ``"A"``, ``"é"`` and ``"12"``; does not match ``""``, ``"   "``, ``"-"`` or ``"?."``.
"""


INTEGER_PATTERN = r"\s*[+-]?\d+\s*"
r"""Regular expression selecting VARCHAR values that are integers, used for keys.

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

See :py:data:`KEY_POLICY`.
"""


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

See :py:data:`NOTE_POLICY`.
"""


# AI-edited (Claude Opus 5.5): renamed from NoteAttributeType, added STRING and TEMPORAL, and extended the docstring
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


@dataclass(frozen=True)
class CleaningPolicy:
    """How :py:class:`ColumnCleaner` cleans one kind of column.

    Parameters
    ----------
    kind
        Name of the kind of column, used in error messages, such as ``"key"``.
    detect_missing
        Whether rules 2 to 5 of :py:class:`ColumnCleaner` mark missing values. Rule 1,
        NULL and NaN, always applies.
    numeric_pattern
        Regular expression that all values of a VARCHAR column that are neither missing
        nor blank must fully match for the column to be continuous rather than string.
    labels_missing_if_continuous
        Whether all labelled values of a continuous column are missing, by rule 6 of
        :py:class:`ColumnCleaner`. For NOTE attributes, value labels describe categories in a
        categorical column, and declare missing values in a continuous one.
    continuous_cast
        SQL template that casts a value of a continuous column, with ``{}`` for the value.
    enum_categorical
        Whether a categorical column is cast to an ENUM of its values. Otherwise, it keeps
        its type.
    allow_temporal
        Whether the column may be a date, time or timestamp, which keeps its values and type.
        Otherwise, such a column raises an error.
    """

    kind: str
    detect_missing: bool
    numeric_pattern: str
    labels_missing_if_continuous: bool
    continuous_cast: str
    enum_categorical: bool
    allow_temporal: bool


KEY_POLICY = CleaningPolicy(
    kind="key",
    detect_missing=True,
    numeric_pattern=INTEGER_PATTERN,
    labels_missing_if_continuous=False,
    continuous_cast="CAST({} AS BIGINT)",
    enum_categorical=True,
    allow_temporal=False,
)
"""Policy for primary and secondary keys: all rules, cast to BIGINT, an ENUM or VARCHAR."""


NOTE_POLICY = CleaningPolicy(
    kind="NOTE attribute",
    detect_missing=False,
    numeric_pattern=NUMERIC_PATTERN,
    labels_missing_if_continuous=True,
    continuous_cast="TRY_CAST({} AS DOUBLE)",
    enum_categorical=False,
    allow_temporal=True,
)
"""Policy for NOTE attributes: NULL, NaN and the labelled values of continuous columns are missing.

Continuous attributes are cast to DOUBLE, which represents all integers up to 2**53 exactly.
FLOAT only does so up to 2**24, and would for instance change the date 20150131 to 20150132.
"""


NOTE_POLICY_DETECT = replace(NOTE_POLICY, detect_missing=True)
"""Policy for NOTE attributes whose missing values are also detected by rules 2 to 5."""


@dataclass
class ColumnProfile:
    """A column, profiled by :py:class:`ColumnCleaner`.

    Holds the statistics from which the cleaner decides which values of the column are
    missing and the type of the column, the missing values it finds, and the SQL for these
    decisions. See the rules in :py:class:`ColumnCleaner`.

    Parameters
    ----------
    meta
        Metadata of the column.
    duckdb_type
        DuckDB type of the column, such as ``"VARCHAR"`` or ``"DOUBLE"``.
    policy
        How the column is cleaned.
    n_unlabelled
        Number of distinct unlabelled values that rules 1 and 2 do not mark as missing.
        Only computed if the policy detects missing values.
    n_with_digit
        Number of distinct unlabelled VARCHAR values with a digit. Only computed if the
        policy detects missing values.
    max_length
        Length of the longest unlabelled value with a digit that is not all nines,
        or None if the column has no such value. Only computed if the policy detects
        missing values.
    approx_n_valid
        Approximate number of distinct values that are neither NULL nor NaN, from DuckDB's
        ``approx_count_distinct``. Only computed for a column with value labels whose policy
        does not detect missing values; None otherwise.
    missing_values
        The missing values, with NULL as None, and their number of rows. None until
        :py:meth:`ColumnCleaner.find_missing` has listed them, and for columns whose
        values are not listed, see :py:attr:`needs_values`.
    n_valid
        Number of distinct values that are not missing, by the rules.
    has_non_numeric
        Whether a VARCHAR value that is neither missing, by the rules, nor blank does not
        match the numeric pattern of the policy.
    smallest_valid_values
        The smallest values that are not missing, in ascending order, at most as many as the
        value labels: all of them, the members of the ENUM, if the column is categorical.
        Only computed if the policy casts categorical columns to an ENUM. None if the column
        has no value labels or no values that are not missing.
    """

    meta: SavColumnMeta
    duckdb_type: str
    policy: CleaningPolicy
    n_unlabelled: int = 0
    n_with_digit: int = 0
    max_length: int | None = None
    approx_n_valid: int | None = None
    missing_values: dict | None = None
    n_valid: int = 0
    has_non_numeric: bool = False
    smallest_valid_values: list | None = None

    @property
    def name(self) -> str:
        """Name of the column."""
        return self.meta.variable

    @property
    def n_labels(self) -> int | None:
        """Number of value labels in the metadata, or None if the column has none."""
        return None if self.meta.value_labels is None else len(self.meta.value_labels)

    @property
    def is_varchar(self) -> bool:
        """Whether the column is VARCHAR."""
        return self.duckdb_type == "VARCHAR"

    @property
    def is_float(self) -> bool:
        """Whether the column is floating point, and so can hold NaN."""
        return self.duckdb_type in {"FLOAT", "DOUBLE"}

    @property
    def is_temporal(self) -> bool:
        """Whether the column is a date, time or timestamp."""
        return self.duckdb_type in DUCKDB_TEMPORAL_TYPES

    @property
    def may_be_categorical(self) -> bool:
        """Whether the column may be categorical, as far as its approximate count of distinct values tells.

        It may if it has value labels and is not a date, time or timestamp, unless its approximate
        number of distinct values that are not missing, if computed, is above its number of labels
        by more than :py:data:`N_SIGMA` standard deviations of :py:data:`APPROX_SD` of that number.
        """
        if self.is_temporal or self.n_labels is None:
            return False
        return self.approx_n_valid is None or self.approx_n_valid <= self.n_labels * (1 + N_SIGMA * APPROX_SD)

    @property
    def needs_values(self) -> bool:
        """Whether the distinct values of the column are listed, by a query that groups on them.

        This query takes memory in proportion to the number of distinct values, so it only runs
        if the policy detects missing values, which needs their list, or if the column may be
        categorical, which needs their exact number, see :py:attr:`may_be_categorical`. The
        missing values of the other columns are NULL, NaN and, if the policy says so for a
        continuous column, the labelled values.
        Dates, times and timestamps keep all their values.
        """
        if self.is_temporal:
            return False
        return self.policy.detect_missing or self.may_be_categorical

    @property
    def is_numbered(self) -> bool:
        """Whether the column is VARCHAR and nearly all its values have a digit (rule 3)."""
        return (
            self.is_varchar and self.n_unlabelled > 0 and self.n_with_digit >= MIN_FRAC_DIGIT_VALUES * self.n_unlabelled
        )

    @property
    def labels_are_missing(self) -> bool:
        """Whether the value labels declare missing values (rule 5), rather than categories.

        Counts all labels in the metadata, whether or not their values occur in the column.
        """
        n_labels = self.n_labels or 0
        return 0 < n_labels <= MAX_FRAC_MISSING_LABELS * self.n_unlabelled

    @property
    def column_type(self) -> ColumnType:
        """Type of the column once its missing values are NULL.

        - temporal if the column is a date, time or timestamp, whatever its values and labels;
        - categorical if it has value labels and at most as many distinct values that are not
          missing as value labels. This number is only counted exactly if the approximate count
          does not rule it out, see :py:attr:`may_be_categorical`. A column whose values are all
          missing is not categorical, since an ENUM needs a member; such columns hold variables
          that were not measured but retroactively added to the design schema;
        - string if a VARCHAR value that is neither missing nor blank does not match the
          numeric pattern of the policy, such as ``"AB012345"``;
        - continuous otherwise.
        """
        if self.is_temporal:
            return ColumnType.TEMPORAL
        if self.n_labels is not None and self.may_be_categorical and 0 < self.n_valid <= self.n_labels:
            return ColumnType.CATEGORICAL
        if self.has_non_numeric:
            return ColumnType.STRING
        return ColumnType.CONTINUOUS

    @property
    def labelled_values_are_missing(self) -> bool:
        """Whether all labelled values are missing, because the policy says so for a continuous column."""
        return self.policy.labels_missing_if_continuous and self.column_type == ColumnType.CONTINUOUS

    @property
    def cleaned(self) -> str:
        """SQL expression for the column with its missing values set to NULL, cast to its type.

        Continuous columns are cast as the policy says, and categorical columns to an ENUM of
        their values if the policy says so. Other columns keep their type.
        """
        value = self.name
        if self.missing_values is None or any(missing is not None for missing in self.missing_values):
            value = f"CASE WHEN {self.is_missing} THEN NULL ELSE {self.name} END"
        column_type = self.column_type
        if column_type == ColumnType.CONTINUOUS:
            return self.policy.continuous_cast.format(value)
        if column_type == ColumnType.CATEGORICAL and self.policy.enum_categorical:
            members = ", ".join(_sql_string(str(member)) for member in self.smallest_valid_values or [])
            return f"CAST({value} AS ENUM({members}))"
        return value

    def text(self, column: str) -> str:
        """Return SQL for the value as text: trimmed if VARCHAR, else as an integer (NULL if not integral)."""
        if self.is_varchar:
            return f"trim({column})"
        return f"CAST(TRY_CAST({column} AS BIGINT) AS VARCHAR)"

    def is_labelled(self, column: str) -> str:
        """Return a SQL condition that is true for a value in the value labels; never NULL."""
        labels = self.meta.value_labels or {}
        if self.is_varchar:
            literals = [_sql_string(str(label).strip()) for label in labels]
        else:
            literals = [repr(value) for value in _finite_floats(labels)]
        if len(literals) == 0:
            return "FALSE"
        target = self.text(column) if self.is_varchar else column
        return f"coalesce({target} IN ({', '.join(literals)}), FALSE)"

    def profile_queries(self, column: str) -> list[tuple[str, str]]:
        """Return pairs of the attribute to set and the SQL that computes it over the distinct values in `column`."""
        unlabelled = f"NOT {self.is_labelled(column)}"
        # trimming does not change whether a value has a digit, so VARCHAR checks the raw value
        has_digit = f"regexp_matches({column if self.is_varchar else self.text(column)}, '[0-9]')"
        if self.is_varchar:
            not_missing = f"regexp_matches({column}, '{LETTER_OR_DIGIT_PATTERN}')"
        elif self.is_float:
            not_missing = f"NOT isnan({column})"
        else:
            not_missing = f"{column} IS NOT NULL"

        queries = [("n_unlabelled", f"count(*) FILTER (WHERE {not_missing} AND {unlabelled})")]
        if self.is_varchar:
            queries.append(("n_with_digit", f"count(*) FILTER (WHERE {has_digit} AND {unlabelled})"))
        queries.append(
            (
                "max_length",
                (
                    f"max(length({self.text(column)})) FILTER (WHERE {has_digit} "
                    f"AND NOT regexp_full_match({self.text(column)}, '9+') AND {unlabelled})"
                ),
            )
        )
        return queries

    def row_queries(self, column: str) -> list[tuple[str, str]]:
        """Return pairs of the attribute to set and the SQL that computes it over all rows of `column`.

        For a column whose policy does not detect missing values. Before its type is known, its
        missing values are NULL and NaN, so its approximate number of distinct values that are
        not missing needs no list of its distinct values, and takes little memory however many
        there are. Only computed for a column with value labels.
        """
        if self.n_labels is None:
            return []
        valid = f"{column} IS NOT NULL AND NOT {self.matches_rules(column)}"
        return [("approx_n_valid", f"approx_count_distinct({column}) FILTER (WHERE {valid})")]

    def is_non_numeric(self, column: str) -> str:
        """Return a SQL condition that is true for a VARCHAR value that is neither blank nor numeric, by the policy."""
        return f"NOT regexp_full_match({column}, '{self.policy.numeric_pattern}') AND trim({column}) <> ''"

    def matches_rules(self, column: str) -> str:
        """Return a SQL condition that is true for a non-NULL value that the rules mark as missing; never NULL."""
        nan = f"isnan({column})" if self.is_float else "FALSE"  # rule 1
        if not self.policy.detect_missing:
            return f"coalesce({nan}, FALSE)"

        rules = []
        if self.is_varchar:
            rules.append(f"NOT regexp_matches({column}, '{LETTER_OR_DIGIT_PATTERN}')")  # rule 2
            if self.is_numbered:
                rules.append(f"NOT regexp_matches({column}, '[0-9]')")  # rule 3
        if self.max_length is not None:  # rule 4
            rules.append(
                f"(regexp_full_match({self.text(column)}, '9{{{MIN_PLACEHOLDER_DIGITS},}}') "
                f"AND length({self.text(column)}) >= {self.max_length})"
            )
        unlabelled_rules = " OR ".join(rules) if len(rules) > 0 else "FALSE"
        if self.labels_are_missing:  # rule 5
            condition = f"{self.is_labelled(column)} OR {unlabelled_rules}"
        else:
            condition = f"NOT {self.is_labelled(column)} AND ({unlabelled_rules})"
        return f"coalesce({nan} OR ({condition}), FALSE)"

    def valid_queries(self, column: str, is_missing: str) -> list[tuple[str, str]]:
        """Return pairs of the attribute to set and the SQL that computes it over the distinct values in `column`.

        Only values that are not missing, as the boolean column `is_missing` marks them, count.
        """
        valid = f"NOT {is_missing}"
        queries = [("n_valid", f"count(*) FILTER (WHERE {valid})")]
        if self.is_varchar:
            has_non_numeric = f"(bool_or({self.is_non_numeric(column)}) FILTER (WHERE {valid})) IS TRUE"
            queries.append(("has_non_numeric", has_non_numeric))
        n_labels = self.n_labels or 0
        if self.policy.enum_categorical and n_labels > 0:
            # the n smallest values, a cheap aggregate, hold all values of a categorical column
            queries.append(("smallest_valid_values", f"min({column}, {n_labels}) FILTER (WHERE {valid})"))
        return queries

    @property
    def is_missing(self) -> str:
        """SQL condition that is true for a missing value of the column; never NULL.

        Once the missing values are listed, compares with the list instead of evaluating the rules.
        Only valid after :py:meth:`ColumnCleaner.find_missing`, since it depends on the type.
        """
        listable = self.is_varchar or self.duckdb_type in DUCKDB_NUMERIC_TYPES
        if self.missing_values is None or not listable or len(self.missing_values) > MAX_LISTED_MISSING_VALUES:
            conditions = [f"{self.name} IS NULL", self.matches_rules(self.name)]
            if self.labelled_values_are_missing:
                conditions.append(self.is_labelled(self.name))
            return f"({' OR '.join(conditions)})"

        conditions = [f"{self.name} IS NULL"]
        if self.is_float:
            conditions.append(f"isnan({self.name})")
        literals = [
            _sql_string(value) if self.is_varchar else repr(value)
            for value in self.missing_values
            if value is not None and not (isinstance(value, float) and math.isnan(value))
        ]
        if len(literals) > 0:
            conditions.append(f"{self.name} IN ({', '.join(literals)})")
        return f"({' OR '.join(conditions)})"


def _sql_string(value: str) -> str:
    """Quote a string as a SQL literal."""
    return "'" + value.replace("'", "''") + "'"


def _finite_floats(labels: dict) -> list[float]:
    """Value labels that are finite numbers, as floats; other labels cannot match a numeric column."""
    floats = []
    for label in labels:
        try:
            value = float(label)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            floats.append(value)
    return floats


def _value_counts(rows: list[dict] | None) -> dict:
    """Map each value of a list of ``{'value': ..., 'n': ...}`` structs to its number of rows."""
    return {row["value"]: row["n"] for row in rows or []}


def _format_value(value: object) -> str:
    """Show a value in a report: NULL, NaN, or its Python representation."""
    if value is None:
        return "NULL"
    if isinstance(value, float) and math.isnan(value):
        return "NaN"
    return repr(value)


@dataclass
class CleaningReport:
    """Missing values and types found by :py:class:`ColumnCleaner`.

    Parameters
    ----------
    drop_rows_columns
        Columns in which a missing value drops the row, such as those of the primary key.
    n_missing
        For each column, the number of rows with a missing value, counted in the relation
        the statistics are computed on, before any row is dropped. Columns whose distinct
        values are not listed are not counted, see :py:attr:`ColumnProfile.needs_values`.
    top_missing_values
        For each column, its most frequent missing values with their number of rows.
        Values are shown as ``NULL``, ``NaN`` or their Python representation, such as
        ``''`` or ``999999999.0``.
    column_types
        For each column, its type.
    n_rows
        Number of rows before dropping, or None if no column drops rows.
    n_rows_dropped
        Number of rows dropped for a missing value in `drop_rows_columns`.
    """

    drop_rows_columns: list[str]
    n_missing: dict[str, int]
    top_missing_values: dict[str, list[tuple[str, int]]]
    column_types: dict[str, ColumnType]
    n_rows: int | None = None
    n_rows_dropped: int = 0

    @property
    def has_missing(self) -> bool:
        """Whether any column has a missing value."""
        return any(n > 0 for n in self.n_missing.values())

    @property
    def frac_dropped(self) -> float:
        """Fraction of rows dropped for a missing value in `drop_rows_columns`."""
        return 0.0 if not self.n_rows else self.n_rows_dropped / self.n_rows

    def __str__(self) -> str:
        """Summarise the dropped rows and the missing values of each column."""
        lines = []
        if self.n_rows is not None:
            lines.append(
                f"Dropped {self.n_rows_dropped:,} of {self.n_rows:,} rows ({self.frac_dropped:.1%}) "
                f"with a missing value in {', '.join(self.drop_rows_columns)}."
            )
        for col, n_missing in self.n_missing.items():
            if n_missing == 0:
                continue
            action = "rows dropped" if col in self.drop_rows_columns else "set to NULL"
            top_values = self.top_missing_values[col]
            values = ", ".join(f"{value} ({n:,})" for value, n in top_values)
            if sum(n for _, n in top_values) < n_missing:
                values += ", ..."
            lines.append(f"  {col} ({action}), {n_missing:,} missing: {values}")
        return "\n".join(lines)


class ColumnCleaner:
    """Clean columns by setting their missing values to NULL and casting them to their types.

    Each column follows a :py:class:`CleaningPolicy`: :py:data:`KEY_POLICY` for primary and
    secondary keys, and :py:data:`NOTE_POLICY` or :py:data:`NOTE_POLICY_DETECT` for NOTE
    attributes. Rows with a missing value in any of `drop_rows_columns`, such as those of
    the primary key, are dropped.

    Parameters
    ----------
    rel
        Relation with the columns to clean.
    col_meta
        Metadata of the columns to clean.
    policies
        Policy of each column in `col_meta`, by name.
    drop_rows_columns
        Names of the columns in which a missing value drops the row, all of which must be
        in `col_meta`.
    stats_rel
        Relation on which the statistics, missing values and types are computed, such as
        the whole bronze file, if not `rel`. Must have the columns of `col_meta`, with the
        same types as in `rel`.

    Notes
    -----
    Values without a value label are judged one by one, and so are all values of a column
    without value labels. Such a value is missing if it is:

    1. NULL, or NaN in a floating-point column.

    If the policy detects missing values, also if it is:

    2. a VARCHAR value without any letter or digit, such as ``""``, ``"   "`` or ``"-"``;
    3. a VARCHAR value without any digit, such as ``"ONBEKEND"``, in a numbered column: one
       where at least :py:data:`MIN_FRAC_DIGIT_VALUES` of the distinct values have a
       digit, such as ``"000012345"`` or ``"AB012345"``;
    4. a placeholder code of at least :py:data:`MIN_PLACEHOLDER_DIGITS` nines, such as
       ``999999999``, that is at least as long as the longest other value with a digit,
       so that ``9999`` is kept among identifiers of 7 digits.

    Labelled values are judged together, by what the labels of their column describe: either
    missing values, such as ``-1`` for "unknown", or categories, as for RINPERSOONS or
    municipality codes. So either all labelled values of a column are missing, or all are kept,
    whatever rules 2 to 4 would say about each of them. They are all missing:

    5. if the policy detects missing values and the column has few value labels: at most
       :py:data:`MAX_FRAC_MISSING_LABELS` of its number of distinct unlabelled values. Such
       labels declare missing values, see :py:class:`~data_pipeline.schemas.SavColumnMeta`.
       A column with more labels keeps them, even if some of its values have no label: a
       single value without a label must not turn all categories into missing values;
    6. if the policy says so for a continuous column, as for NOTE attributes, see
       :py:attr:`CleaningPolicy.labels_missing_if_continuous`. In a categorical or string
       column, they are kept.

    Rule 5 applies before the type of the column is decided, and rule 6 after it: the type
    follows from the values that rules 1 to 5 do not mark as missing, labelled values included,
    see :py:attr:`ColumnProfile.column_type`. Only a column with value labels can be categorical.

    Rule 1 covers the missing values that SPSS declares, since pyreadstat reads them as NULL.
    Rules 3 and 4 are heuristics for undeclared markers. The report lists the most frequent
    missing values of each column, so that wrongly removed values can be spotted.

    Continuous columns are cast as the policy says, and categorical columns to an ENUM of their
    values if the policy says so. Date, time and timestamp columns keep their values and type,
    if the policy allows them.

    The statistics are computed on the distinct values of each column, with their number of rows:
    if the policy detects missing values, one query profiles the column for rules 3 to 5, and one
    lists its missing values and counts its other values for its type. Grouping on the distinct
    values takes memory in proportion to their number, so a column with value labels whose policy
    does not detect missing values is first profiled in one query over all its rows, that estimates
    its number of distinct values with DuckDB's ``approx_count_distinct``, see
    :py:meth:`ColumnProfile.row_queries`. Only if it may then be categorical is it grouped on its
    distinct values, to count them exactly, see :py:attr:`ColumnProfile.needs_values`. Otherwise,
    as for a column without value labels whose policy does not detect missing values, it is
    cleaned without a list of its missing values, and the report does not count these.
    Another query counts the rows to drop. The returned relation compares each column with its
    list of missing values, which is much faster than the rules, so that later steps do not
    evaluate them.
    """

    n_reported_values: int = 10
    """Number of most frequent missing values reported for each column."""

    def __init__(
        self,
        rel: DuckDBPyRelation,
        col_meta: list[SavColumnMeta],
        policies: Mapping[str, CleaningPolicy],
        drop_rows_columns: Sequence[str] = (),
        stats_rel: DuckDBPyRelation | None = None,
    ):
        self.rel = rel
        self.col_meta = col_meta
        self.policies = policies
        self.drop_rows_columns = list(drop_rows_columns)
        self.stats_rel = rel if stats_rel is None else stats_rel

    def run(self) -> tuple[DuckDBPyRelation, CleaningReport]:
        """Return the relation with the columns cleaned and cast, and the report of what was removed.

        Raises
        ------
        RuntimeError
            If a column is a date, time or timestamp, which its policy does not allow.
        """
        columns = self.profile()
        self.find_missing(columns)
        report = self.report(columns)

        select = [f"{columns[col].cleaned} AS {col}" if col in columns else col for col in self.rel.columns]
        rel = self.rel.select(", ".join(select))
        if len(self.drop_rows_columns) > 0:
            rel = rel.filter(" AND ".join(f"{col} IS NOT NULL" for col in self.drop_rows_columns))
        return rel, report

    def distinct_values(self, column: str) -> DuckDBPyRelation:
        """Relation of the distinct values of `column`, as ``value``, with their number of rows, as ``n``."""
        return self.stats_rel.aggregate(f"{column} AS value, count(*) AS n", column)

    def profile(self) -> dict[str, ColumnProfile]:
        """Profile the columns, except dates, times and timestamps.

        Each column whose policy detects missing values is profiled for rules 3 to 5, in one
        query over its distinct values. Each other column is profiled in one query over all its
        rows, see :py:meth:`ColumnProfile.row_queries`. A query per column reads only that column:
        a single query over all columns would read them all at once, which takes much more memory.

        Raises
        ------
        RuntimeError
            If a column is a date, time or timestamp, which its policy does not allow.
        """
        col_types = dict(zip(self.stats_rel.columns, self.stats_rel.types, strict=True))
        columns = {
            meta.variable: ColumnProfile(meta, str(col_types[meta.variable]), self.policies[meta.variable])
            for meta in self.col_meta
        }
        for column in columns.values():
            if column.is_temporal and not column.policy.allow_temporal:
                msg = (
                    f"Column {column.name} is a date, time or timestamp, and cannot be used as a "
                    f"{column.policy.kind}. Check the config."
                )
                raise RuntimeError(msg)

        for column in columns.values():
            if column.is_temporal:
                continue
            if column.policy.detect_missing:
                rel, queries = self.distinct_values(column.name), column.profile_queries("value")
            else:
                rel, queries = self.stats_rel, column.row_queries(column.name)
            if len(queries) == 0:
                continue
            # an aggregate without groups returns exactly one row
            values = rel.aggregate(", ".join(query for _, query in queries)).fetchall()[0]
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(column, field_name, value)
        return columns

    def find_missing(self, columns: dict[str, ColumnProfile]) -> None:
        """List the missing values of each column, and count its other values for its type.

        Runs one query over the distinct values of each column that needs them, see
        :py:attr:`ColumnProfile.needs_values`. Dates, times and timestamps keep all their values.
        The other columns are cleaned without a list: their missing values are NULL, NaN and,
        if the policy says so for a continuous column, the labelled values. For such a column
        that is VARCHAR, one query looks for a non-numeric value, and stops at the first one.
        """
        for column in columns.values():
            if not column.needs_values:
                column.missing_values = {} if column.is_temporal else None
                if column.is_varchar:
                    valid = f"{column.name} IS NOT NULL AND NOT {column.matches_rules(column.name)}"
                    non_numeric = f"{valid} AND {column.is_non_numeric(column.name)}"
                    found = self.stats_rel.select(column.name).filter(non_numeric).limit(1).fetchall()
                    column.has_non_numeric = len(found) > 0
                continue
            flagged = self.distinct_values(column.name).select(
                f"value, n, (value IS NULL OR {column.matches_rules('value')}) AS is_missing"
            )
            queries = column.valid_queries("value", "is_missing")
            missing_list = "list({'value': value, 'n': n}) FILTER (WHERE is_missing)"
            labelled_list = "NULL"
            if column.policy.labels_missing_if_continuous:
                labelled = f"NOT is_missing AND {column.is_labelled('value')}"
                labelled_list = f"list({{'value': value, 'n': n}}) FILTER (WHERE {labelled})"
            aggregates = ", ".join([missing_list, labelled_list, *(query for _, query in queries)])
            missing, labelled_values, *values = flagged.aggregate(aggregates).fetchall()[0]
            column.missing_values = _value_counts(missing)
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(column, field_name, value)
            if column.labelled_values_are_missing:
                column.missing_values |= _value_counts(labelled_values)

    def report(self, columns: dict[str, ColumnProfile]) -> CleaningReport:
        """Report the missing values and type of each column, and count the rows to drop."""
        n_rows = None
        n_rows_dropped = 0
        if len(self.drop_rows_columns) > 0:
            dropped = " OR ".join(columns[col].is_missing for col in self.drop_rows_columns)
            n_rows, n_rows_dropped = self.rel.aggregate(f"count(*), count(*) FILTER (WHERE {dropped})").fetchall()[0]

        n_missing = {}
        top_missing_values = {}
        for column in columns.values():
            counts = [(_format_value(value), n) for value, n in (column.missing_values or {}).items()]
            counts.sort(key=lambda value_count: (-value_count[1], value_count[0]))
            n_missing[column.name] = sum(n for _, n in counts)
            top_missing_values[column.name] = counts[: self.n_reported_values]

        return CleaningReport(
            drop_rows_columns=self.drop_rows_columns,
            n_missing=n_missing,
            top_missing_values=top_missing_values,
            column_types={column.name: column.column_type for column in columns.values()},
            n_rows=n_rows,
            n_rows_dropped=n_rows_dropped,
        )

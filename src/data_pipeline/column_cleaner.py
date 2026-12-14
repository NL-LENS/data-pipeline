# AI-generated (Claude Opus 5.5): this whole module, except where marked otherwise. The column classification
# was rewritten from the hand-written AttributeClassifier. N_SIGMA and APPROX_SD are hand-written, see their marker.
"""Clean columns: set their missing values to NULL, and cast them to their types.

Primary and secondary keys, and event attributes (NOTE columns), are cleaned by
:py:class:`ColumnCleaner`, each kind of column following its :py:class:`CleaningPolicy`.

This module encodes specificities of the CBS data, such as:

- The metadata do not report whether a column is categorical, continuous or a string, so this is inferred from its
  values and value labels. A column with labels and at most as many distinct values as labels is categorical.
  Date, time and timestamp columns are temporal.
- Value labels either declare missing values or name categories. In a continuous NOTE attribute, they declare missing
  values, and in a categorical or string one they name categories. In keys, and the NOTE attributes in
  ``detect_missing_cols``, they declare missing values if the column has few of them, see
  :py:data:`MAX_FRAC_MISSING_LABELS`.
- Missing values are not always declared: Blanks such as ``""`` or ``"-"``, words such as ``"ONBEKEND"`` among
  identifiers, and codes such as ``"999999999"``. These are only detected in keys and in ``detect_missing_cols``.
- Key columns can be entirely numeric or alphanumeric. By default, integer keys are cast to BIGINT,
  categorical keys to an ENUM, and other keys stay VARCHAR. Rows with a missing primary key are dropped.
"""

import math
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from _duckdb import DuckDBPyRelation
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.duckdb_base import DUCKDB_TEMPORAL_TYPES
from data_pipeline.schemas import SavColumnMeta

MIN_FRAC_DIGIT_VALUES = 0.9
"""Smallest fraction of the distinct values of a VARCHAR column that contain a digit, for the column to be numbered.

In a numbered column, a value without any digit is missing (rule 3 of :py:class:`ColumnCleaner`).
For example, in a key column with the identifiers ``"000000001"`` to ``"000010000"`` and the
value ``"ONBEKEND"``, nearly all distinct values contain a digit, so ``"ONBEKEND"`` is missing.
In a column of place names, such as ``"Amsterdam"``, few values contain a digit, so the values
without one are kept.
"""


MIN_PLACEHOLDER_DIGITS = 4
"""Smallest number of nines in a placeholder code for a missing value, such as ``9999`` or ``999999999``.

Shorter codes, such as ``99``, are too often valid values, such as an age. See rule 4 of
:py:class:`ColumnCleaner`.
"""

# Handwritten docstring
MAX_FRAC_MISSING_LABELS = 0.1
"""Largest number of value labels per distinct unlabelled value for which the labels declare missing values.

Value labels either declare a few missing values, or name the categories of a column. A column
whose policy detects missing values tells them apart by their number (rule 5 of
:py:class:`ColumnCleaner`). For example:

- a key column with 50,000 distinct identifiers of which two have the labels ``{999999999: "Onbekend",
  -1: "Niet van toepassing"}`` has less than 0.1 times 49998 labels. Therefore, missing labels are assumed
  to declare missing values, so ``999999999`` and ``-1`` are treated as missing.
- a key column with 348 distinct identifiers of which 345 have labels has more than 0.1 times 3 labels.
  Therefore, they name categories, unlabelled identifiers are not treated as missing.
"""


# Hand-written, formerly in the module silver. AI-edited (Claude Opus 5.5): the docstrings, from the notes on
# approx_count_distinct there
N_SIGMA = 6
"""Margin, in standard deviations, by which an estimated number of distinct values must exceed the
number of value labels to rule out a categorical column.

A categorical column has at most as many distinct values as value labels. Counting the distinct
values exactly takes memory in proportion to their number, so :py:class:`ColumnCleaner` first
estimates it with DuckDB's ``approx_count_distinct``. It only counts them exactly if the estimate
is at most the number of labels plus this margin, see :py:attr:`ColumnProfile.may_be_categorical`.

The standard deviation is taken as :py:data:`APPROX_SD` times the number of labels. That is
conservative: if the column were categorical, it would have at most as many distinct values as
labels, so the standard deviation of its estimate would be at most that much. For example, with
10 labels, the margin is ``6 * 0.13 * 10 = 7.8``, and a column estimated to have more than 17.8
distinct values is not categorical.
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
"""Largest number of distinct missing values of a column that are set to NULL by comparing with their list.

:py:class:`ColumnCleaner` lists the distinct missing values of each column once. It then compares
each value with that list, as in ``RINPERSOON IN ('', 'ONBEKEND', '999999999')``, which is much
faster than evaluating the rules on each row. A column with more distinct missing values
evaluates the rules instead, see :py:attr:`ColumnProfile.is_missing`.
"""


LETTER_OR_DIGIT_PATTERN = r"[\pL\pN]"
"""Regular expression selecting values with at least one letter or digit, in any script.

Matched with DuckDB's ``regexp_matches``, which looks for the pattern anywhere in the value.
Matches ``"A"``, ``"é"`` and ``"12"``, but not ``""``, ``"   "``, ``"-"`` or ``"?."``.
"""


INTEGER_PATTERN = r"\s*[+-]?\d+\s*"
r"""Regular expression selecting VARCHAR values that are integers, used for keys.

The pattern is matched against the whole value with DuckDB's ``regexp_full_match``,
so it needs no anchors. In order, a matching value consists of:

- ``\s*``: optional leading whitespace,
- ``[+-]?``: an optional sign,
- ``\d+``: one or more digits,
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

- ``\s*``: optional leading whitespace,
- ``[+-]?``: an optional sign,
- ``(\d+\.?\d*|\.\d+)``: digits, optionally followed by a decimal point and more
  digits (``12``, ``12.``, ``12.5``), or a decimal point followed by digits (``.5``),
- ``([eE][+-]?\d+)?``: an optional exponent in scientific notation (``e-05``, ``E3``),
- ``\s*``: optional trailing whitespace.

Matches, for instance, ``"42"``, ``" -3.14 "``, ``"+.5"``, ``"1.2e-05"`` and ``"000123"``.
Does not match ``""``, ``"AB123"``, ``"12,5"`` (decimal comma), ``"1_000"``, ``"nan"``,
``"inf"``, ``"0x1F"`` or ``"2003-04-05"``.

See :py:data:`NOTE_POLICY`.
"""


# AI-edited (Claude Opus 5.5): renamed from NoteAttributeType, added STRING and TEMPORAL, and extended the docstring
class ColumnType(StrEnum):
    """Type of a column, a NOTE attribute or a primary or secondary key, once its missing values are NULL.

    - continuous: numeric column, or VARCHAR column whose values are all numbers, such as
      amounts or ``"000012345"``.
    - categorical: column with value labels and at most as many distinct values as labels,
      such as ``1`` and ``2`` with the labels ``{1: "Man", 2: "Vrouw"}``. Keys are cast to an
      ENUM of their values. NOTE attributes keep their type.
    - string: VARCHAR column with a non-numeric value, for instance alphanumeric identifiers
      such as ``"AB012345"``. Kept as VARCHAR.
    - temporal: date, time or timestamp column. NOTE attributes keep their values and DuckDB
      type. A key raises an error.

    See :py:attr:`ColumnProfile.column_type`.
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
        Whether missing values are detected beyond NULL and NaN, by rules 2 to 5 of
        :py:class:`ColumnCleaner`: blank strings, words in numbered columns, all-nines codes,
        and labelled values if the column has few labels. Rule 1 (NULL and NaN are missing values)
        always applies.
    numeric_pattern
        Regular expression for the numeric values of a VARCHAR column. Unless it is
        categorical, the column is continuous if all its values that are neither missing nor
        blank fully match it, and string otherwise. With :py:data:`INTEGER_PATTERN`, a key with
        the value ``"12.5"`` or ``"AB123"`` is a string.
    labels_missing_if_continuous
        Whether all labelled values of a continuous column are missing, by rule 6 of
        :py:class:`ColumnCleaner`. For NOTE attributes, value labels name the categories of a
        categorical column, such as ``{1: "Man", 2: "Vrouw"}``, and declare missing values in a
        continuous one, such as ``{99999999: "Onbekend"}`` for an income.
    cast_sql:
        SQL template that casts a value of a continuous or date column,
        with ``{}`` for the values. Examples: ``"CAST({} AS BIGINT)"``
        or ``"strptime({}::VARCHAR, '{}')::DATE"``
    enum_categorical
        Whether a categorical column is cast to an ENUM of its values, such as
        ``ENUM('B', 'R')`` for RINPERSOONS. Otherwise, it keeps its type.
    allow_temporal
        Whether the column may be a date, time or timestamp, which keeps its values and type.
        Otherwise, such a column raises an error.
    custom_missing:
        If given, denotes values that are missing. Overrides any result from the
        cleaner's heuristics for that column. If given, `detect_missing` must
        be True.
    date_fmt:
        If given, converts the column to a duckdb DATE type, using this format
        for casting. Passed to the formatting function calling `cast`.

    Raises
    ------
    RuntimeError:
        If custom_missing is set without setting detect_missing.
    """

    kind: str
    detect_missing: bool
    numeric_pattern: str
    labels_missing_if_continuous: bool
    cast_sql: str
    enum_categorical: bool
    allow_temporal: bool
    custom_missing: list[str | int] | None = None
    date_fmt: str | None = None

    def __post_init__(self):
        if self.custom_missing and not self.detect_missing:
            msg = "Passing custom_missing requires setting detect_missing = True"
            raise RuntimeError(msg)


KEY_POLICY = CleaningPolicy(
    kind="key",
    detect_missing=True,
    numeric_pattern=INTEGER_PATTERN,
    labels_missing_if_continuous=False,
    cast_sql="CAST({} AS BIGINT)",
    enum_categorical=True,
    allow_temporal=False,
)
"""Policy for primary and secondary keys.

All rules detect missing values. A continuous key is cast to BIGINT, a categorical key to an
ENUM, and a string key is kept as VARCHAR. A key that is a date, time or timestamp raises an error.
"""


def make_note_policy(detect_missing: bool = False, custom_missing: list[str | int] | None = None) -> CleaningPolicy:
    """Create cleaning policy for NOTE attributes.

    Only NULL, NaN and the labelled values of continuous attributes are missing.

    Parameters
    ----------
    detect_missing:
        Boolean indicating whether missing values should be auto-detected.
        If True, but missing values are also detected by rules 2 to 5 of
        :py:class:`ColumnCleaner`. For example, in a column of postcodes such
        as ``"1234AB"``, the values ``""`` and ``"ONBEKEND"`` become NULL.
    custom_missing:
        None, or a list of values (string or integer) indicating missing values for this
        column. If given, `detect_missing` needs to be True.

    Returns
    -------
    A cleaning policy.

    Details
    -------
    Continuous columns are cast to DOUBLE, which represents all integers up to 2**53 exactly.
    FLOAT only does so up to 2**24, and would for instance change the date 20150131 to 20150132.
    Categorical and string attributes keep their type, and so do dates, times and timestamps.

    See Also
    --------
    :py:class:`ColumnCleaner`

    """
    return CleaningPolicy(
        kind="NOTE attribute",
        detect_missing=detect_missing,
        numeric_pattern=NUMERIC_PATTERN,
        labels_missing_if_continuous=True,
        cast_sql="TRY_CAST({} AS DOUBLE)",
        enum_categorical=False,
        allow_temporal=True,
        custom_missing=custom_missing,
    )


def make_date_policy(date_fmt: str, custom_missing: list[str | int] | None) -> CleaningPolicy:
    """Return cleaning policy for dates.

    Parameters
    ----------
    date_fmt:
        Format of date values. See py:class:`data_pipeline.silver.SilverConfig`.
    custom_missing:
        None, or a list of values (string or integer) indicating missing values for this
        column. If given, `detect_missing` needs to be True.

    Returns
    -------
    A cleaning policy.

    Details
    -------
    The policy automatically detects missing values, using :py:data:`INTEGER_PATTERN`
    as teh numeric pattern.

    See Also
    --------
    :py:class:`ColumnCleaner`

    """
    return CleaningPolicy(
        kind="DATE column",
        detect_missing=True,
        numeric_pattern=INTEGER_PATTERN,
        labels_missing_if_continuous=False,
        cast_sql="strptime({}::VARCHAR, '{}')::DATE",
        enum_categorical=False,
        allow_temporal=True,
        custom_missing=custom_missing,
        date_fmt=date_fmt,
    )


@dataclass
class ColumnProfile:
    """Statistics of a column, from which :py:class:`ColumnCleaner` decides its missing values and type.

    The cleaner fills in the fields in two steps, following the rules in :py:class:`ColumnCleaner`:

    1. :py:meth:`ColumnCleaner.profile` computes what the rules need before the missing values
       are known: `n_unlabelled`, `n_with_digit` and `max_length` if the policy detects missing
       values, or else `approx_n_valid` for a column with value labels.
    2. :py:meth:`ColumnCleaner.find_missing` lists the missing values in `missing_values`, counts
       the rows in `n_rows`, and computes what decides the type from the other values: `n_valid`,
       `has_non_numeric` and `smallest_valid_values`.

    The methods that take a `column` return SQL on the column of that name, which is either the
    column itself or ``value`` in the relation of its distinct values, see
    :py:meth:`ColumnCleaner.distinct_values`.

    Parameters
    ----------
    meta
        Metadata of the column.
    duckdb_type
        DuckDB type of the column, such as ``"VARCHAR"`` or ``"DOUBLE"``.
    policy
        How the column is cleaned.
    n_unlabelled
        Number of distinct values without a value label that are neither NULL, NaN nor, in a
        VARCHAR column, without any letter or digit (rules 1 and 2). Only computed if the
        policy detects missing values.
    n_with_digit
        Number of distinct VARCHAR values without a value label that contain a digit, which
        decides whether the column is numbered (rule 3). Only computed if the policy detects
        missing values.
    max_length
        Length of the longest value without a value label that contains a digit and is not
        all nines, such as 9 for ``"000012345"``, or None if there is no such value. A
        placeholder code of nines must be at least this long (rule 4). Only computed if the
        policy detects missing values.
    approx_n_valid
        Estimated number of distinct values that are neither NULL nor NaN, from DuckDB's
        ``approx_count_distinct``, which can rule out a categorical column without listing its
        values, see :py:attr:`may_be_categorical`. Only computed for a column with value labels
        whose policy does not detect missing values. None otherwise.
    missing_values
        The distinct missing values, with NULL as None, mapped to their number of rows, such
        as ``{"": 2, "ONBEKEND": 1, None: 5}``. None until :py:meth:`ColumnCleaner.find_missing`
        has listed them, and for a column whose values are not listed, see :py:attr:`needs_values`.
    n_rows
        Number of rows in which the distinct values are counted, as the sum of their counts. Only
        computed with `missing_values`, and None otherwise.
    n_valid
        Number of distinct values that are not missing.
    has_non_numeric
        Whether the column is VARCHAR and has a value that is neither missing, blank nor numeric
        by the pattern of the policy, such as ``"AB012345"``. Such a column is a string, unless
        it is categorical.
    smallest_valid_values
        The smallest distinct values that are not missing, in ascending order, at most as many as
        the value labels. If the column is categorical, these are all its values, the members of
        its ENUM, such as ``["B", "R"]``. Only computed if the policy casts categorical columns
        to an ENUM. None if the column has no value labels or no values that are not missing.

    Examples
    --------
    A key column RINPERSOON with the identifiers ``"000000001"`` to ``"000010000"`` and the
    values ``""``, ``"ONBEKEND"`` and ``"999999999"``, without value labels, has these statistics:

    - `n_unlabelled` is 10,002: all values but ``""``, which has no letter or digit.
    - `n_with_digit` is 10,001: all of these but ``"ONBEKEND"``, so the column is numbered.
    - `max_length` is 9, the length of the identifiers.

    Its `missing_values` are then ``""``, ``"ONBEKEND"`` and ``"999999999"``, and `n_valid` is
    10,000.
    """

    meta: SavColumnMeta
    duckdb_type: str
    policy: CleaningPolicy
    n_unlabelled: int = 0
    n_with_digit: int = 0
    max_length: int | None = None
    approx_n_valid: int | None = None
    missing_values: dict | None = None
    n_rows: int | None = None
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
        """Whether the column may be categorical, as far as the estimate of its number of distinct values tells.

        A column may only be categorical if it has value labels and is not a date, time or
        timestamp. If its number of distinct values was estimated, see :py:attr:`approx_n_valid`,
        the estimate must also be at most its number of labels plus a margin of
        :py:data:`N_SIGMA` standard deviations. With 10 labels, for instance, a column estimated
        to have more than 17.8 distinct values is not categorical. Otherwise,
        :py:attr:`column_type` decides from the exact count.
        """
        if self.is_temporal or self.n_labels is None:
            return False
        return self.approx_n_valid is None or self.approx_n_valid <= self.n_labels * (1 + N_SIGMA * APPROX_SD)

    @property
    def needs_values(self) -> bool:
        """Whether the cleaner lists the distinct values of the column, with a query that groups on them.

        Grouping takes memory in proportion to the number of distinct values, so they are only
        listed if needed:

        - If the policy detects missing values, to apply rules 3 to 5 to each of them.
        - If the column may be categorical, to count them exactly, see
          :py:attr:`may_be_categorical`.

        Without the list, the missing values of a column are NULL, NaN and, if the policy says
        so for a continuous column, the labelled values (rules 1 and 6). Dates, times and
        timestamps keep all their values, so they need no list either.
        """
        if self.is_temporal:
            return False
        return self.policy.detect_missing or self.may_be_categorical

    @property
    def is_numbered(self) -> bool:
        """Whether values without a digit are missing (rule 3), see :py:data:`MIN_FRAC_DIGIT_VALUES`.

        True if the column is VARCHAR and at least that fraction of its distinct values without
        a value label contain a digit, such as identifiers ``"000012345"`` or ``"AB012345"``.
        """
        return (
            self.is_varchar and self.n_unlabelled > 0 and self.n_with_digit >= MIN_FRAC_DIGIT_VALUES * self.n_unlabelled
        )

    @property
    def labels_are_missing(self) -> bool:
        """Whether the value labels declare missing values (rule 5), rather than categories.

        True if the column has at most :py:data:`MAX_FRAC_MISSING_LABELS` value labels per
        distinct value without a label: 2 labels among 50,000 identifiers, for instance. Counts
        all labels in the metadata, whether or not their values occur in the column.
        """
        n_labels = self.n_labels or 0
        return 0 < n_labels <= MAX_FRAC_MISSING_LABELS * self.n_unlabelled

    @property
    def column_type(self) -> ColumnType:
        """Type of the column once its missing values are NULL.

        - Temporal if the column is a date, time or timestamp, whatever its values and labels.
        - Categorical if it has value labels and at most as many distinct values that are not
          missing as labels, such as ``1``, ``2`` and ``9`` with the labels ``{1: "Man",
          2: "Vrouw", 9: "Onbekend"}``. The distinct values are only counted exactly if their
          estimate does not rule this out, see :py:attr:`may_be_categorical`. A column whose
          values are all missing is not categorical, since an ENUM needs a member. Such columns
          hold variables that were not measured but retroactively added to the design schema.
        - String if a VARCHAR value that is neither missing nor blank does not match the
          numeric pattern of the policy, such as ``"AB012345"``.
        - Continuous otherwise, such as amounts, or VARCHAR values such as ``"000012345"``.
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
        """Whether all labelled values are missing (rule 6), because the policy says so for a continuous column.

        For example, in a continuous NOTE attribute of incomes, ``99999999`` with the label
        ``"Onbekend"`` is missing. In a categorical one, labelled values are kept.
        """
        return self.policy.labels_missing_if_continuous and self.column_type == ColumnType.CONTINUOUS

    @property
    def cleaned(self) -> str:
        """SQL expression for the column with its missing values set to NULL, cast to its type.

        Continuous columns are cast as the policy says, and categorical columns to an ENUM of
        their values if the policy says so.
        Columns with a policy that specifies `date_fmt` are cast according to the policy's
        `cast` attribute. Other columns keep their type.
        For example, for the key column RINPERSOON of the example in :py:class:`ColumnProfile`::

            CAST(CASE WHEN (RINPERSOON IS NULL OR RINPERSOON IN ('', 'ONBEKEND', '999999999'))
                 THEN NULL ELSE RINPERSOON END AS BIGINT)
        """
        value = self.name
        if self.missing_values is None or any(missing is not None for missing in self.missing_values):
            value = f"CASE WHEN {self.is_missing} THEN NULL ELSE {self.name} END"
        column_type = self.column_type
        if self.policy.date_fmt is not None:
            return self.policy.cast_sql.format(value, self.policy.date_fmt)
        if column_type == ColumnType.CONTINUOUS:
            return self.policy.cast_sql.format(value)
        if column_type == ColumnType.CATEGORICAL and self.policy.enum_categorical:
            members = ", ".join(_sql_string(str(member)) for member in self.smallest_valid_values or [])
            return f"CAST({value} AS ENUM({members}))"
        return value

    def text(self, column: str) -> str:
        """Return SQL for the value as text, to match it with patterns of digits in rules 3 and 4.

        A VARCHAR value is trimmed. A numeric value is rounded to an integer, so that
        ``999999999.0`` becomes ``'999999999'`` and ``12.5`` becomes ``'12'``. It is NULL if it
        is NaN or does not fit in a BIGINT.
        """
        if self.is_varchar:
            return f"trim({column})"
        return f"CAST(TRY_CAST({column} AS BIGINT) AS VARCHAR)"

    def _value_literals(self, values: list[str | int]) -> list[str]:
        if self.is_varchar:
            return [_sql_string(str(v).strip()) for v in values]
        return [repr(v) for v in _finite_floats(values)]

    def is_labelled(self, column: str) -> str:
        """Return a SQL condition, never NULL, that is true for a value with a value label.

        A VARCHAR value is trimmed before it is compared with the labels. For example, for a
        numeric column with the labels ``{1: "Man", 2: "Vrouw", 9: "Onbekend"}``::

            coalesce(value IN (1.0, 2.0, 9.0), FALSE)
        """
        values = self.meta.value_labels or {}
        literals = self._value_literals(list(values.keys()))
        if len(literals) == 0:
            return "FALSE"
        target = self.text(column) if self.is_varchar else column
        return f"coalesce({target} IN ({', '.join(literals)}), FALSE)"

    def is_custom_missing(self, column: str) -> str:
        """Return a SQL condition indicating whether a value is in a set of custom missing values."""
        if not self.policy.custom_missing:
            return "FALSE"

        literals = self._value_literals(self.policy.custom_missing)
        if not literals:
            return "FALSE"

        target = self.text(column) if self.is_varchar else column
        return f"coalesce({target} IN ({', '.join(literals)}), FALSE)"

    def profile_queries(self, column: str) -> list[tuple[str, str]]:
        """Return the queries that profile the column for rules 3 to 5, over its distinct values.

        Each query is a pair of the field to set and the SQL aggregate that computes it, such as
        ``("n_unlabelled", "count(*) FILTER (WHERE ...)")``, for `n_unlabelled`, `n_with_digit`
        (VARCHAR only) and `max_length`. :py:meth:`ColumnCleaner.profile` runs them together on
        :py:meth:`ColumnCleaner.distinct_values`, whose column `column` holds the distinct values.
        """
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
        """Return the query that estimates the number of distinct values of the column, over all its rows.

        The query is a pair, as in :py:meth:`profile_queries`, for `approx_n_valid`. It is only
        returned for a column with value labels, and only used if the policy does not detect
        missing values. Until the type of such a column is known, its only missing values are
        NULL and NaN, so the estimate needs no list of its distinct values, and takes little
        memory however many there are. For example, for a DOUBLE column INKOMEN::

            [("approx_n_valid", "approx_count_distinct(INKOMEN) FILTER (WHERE INKOMEN IS NOT NULL "
                                "AND NOT coalesce(isnan(INKOMEN), FALSE))")]
        """
        if self.n_labels is None:
            return []
        valid = f"{column} IS NOT NULL AND NOT {self.matches_rules(column)}"
        return [("approx_n_valid", f"approx_count_distinct({column}) FILTER (WHERE {valid})")]

    def is_non_numeric(self, column: str) -> str:
        """Return a SQL condition that is true for a VARCHAR value that is neither blank nor numeric.

        Numeric values fully match the pattern of the policy. With :py:data:`NUMERIC_PATTERN`,
        the condition is true for ``"AB012345"`` and ``"12,5"``, and false for ``"   "``,
        ``" 12.5 "`` and ``"000123"``. It is NULL for NULL.
        """
        return f"NOT regexp_full_match({column}, '{self.policy.numeric_pattern}') AND trim({column}) <> ''"

    def matches_rules(self, column: str) -> str:
        """Return a SQL condition that is true for a value that rules 1 to 5 mark as missing, other than NULL.

        The condition is false for NULL, rather than NULL, so that its negation is also never
        NULL. The callers test for NULL with ``IS NULL``. Without detection by the policy, only
        NaN matches. Rule 6 is left out, since it depends on the type, see :py:attr:`is_missing`.
        """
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
        return f"coalesce({nan} OR {self.is_custom_missing(column)} OR ({condition}), FALSE)"

    def valid_queries(self, column: str, is_missing: str) -> list[tuple[str, str]]:
        """Return the queries that compute, from the values that are not missing, what decides the type.

        Each query is a pair, as in :py:meth:`profile_queries`, for `n_valid`, `has_non_numeric`
        (VARCHAR only) and `smallest_valid_values` (only if the policy casts categorical columns
        to an ENUM). :py:meth:`ColumnCleaner.find_missing` runs them over the distinct values in
        `column`, next to the boolean column `is_missing`, which marks the missing values.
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
        """SQL condition, never NULL, that is true for a missing value of the column.

        Once the missing values are listed, compares each value with the list instead of
        evaluating the rules, such as
        ``(RINPERSOON IS NULL OR RINPERSOON IN ('', 'ONBEKEND', '999999999'))``. Without a list,
        or with more than :py:data:`MAX_LISTED_MISSING_VALUES` missing values, it evaluates the
        rules. Only valid after :py:meth:`ColumnCleaner.find_missing`, since rule 6 depends on
        the type.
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


def _finite_floats(labels: list) -> list[float]:
    """Value labels that are finite numbers, as floats, since other labels cannot match a numeric column."""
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
        For each column, the number of rows with a missing value, counted in `stats_rel` of
        the cleaner, before any row is dropped. Zero for a column whose distinct values are not
        listed, since its missing values are not counted, see
        :py:attr:`ColumnProfile.needs_values`.
    top_missing_values
        For each column, its most frequent missing values, at most
        :py:attr:`ColumnCleaner.n_reported_values`, with their number of rows, such as
        ``[("''", 2), ("'ONBEKEND'", 1)]``. Values are shown as ``NULL``, ``NaN`` or their
        Python representation, such as ``''`` or ``999999999.0``.
    column_types
        For each column, its type.
    n_rows
        Number of rows of the cleaned relation before dropping, or None if no column drops rows.
    n_rows_dropped
        Number of rows dropped for a missing value in `drop_rows_columns`.
    n_stats_rows
        Number of rows of `stats_rel` of the cleaner, in which the missing values are counted,
        or None if `stats_rel` is the cleaned relation. It is summed from the distinct values of a
        column whose missing values are listed, so it is also None if there is no such column, in
        which case no missing value is counted.

    Examples
    --------
    Printed, the report on a primary key RINPERSOON and a secondary key BEID reads::

        Dropped 4 of 10,004 rows (0.0%) with a missing value in RINPERSOON.
          RINPERSOON (rows dropped), 4 missing: '' (2), '999999999' (1), 'ONBEKEND' (1)
          BEID (set to NULL), 3 missing: NULL (2), '-' (1)

    If the missing values are counted in another relation, such as the whole bronze file while
    the cleaned rows are filtered, a line says in how many rows::

        Dropped 4 of 1,000 rows (0.4%) with a missing value in RINPERSOON.
        Missing values in the 10,004 rows used for the statistics:
          RINPERSOON (rows dropped), 40 missing: '' (20), '999999999' (10), 'ONBEKEND' (10)
    """

    drop_rows_columns: list[str]
    n_missing: dict[str, int]
    top_missing_values: dict[str, list[tuple[str, int]]]
    column_types: dict[str, ColumnType]
    n_rows: int | None = None
    n_rows_dropped: int = 0
    n_stats_rows: int | None = None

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
        if self.n_stats_rows is not None and self.has_missing:
            lines.append(f"Missing values in the {self.n_stats_rows:,} rows used for the statistics:")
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
        Relation on which the statistics, missing values and types are computed, if not `rel`.
        Must have the columns of `col_meta`, with the same types as in `rel`. For example, NOTE
        attributes are cleaned in the filtered rows of a bronze file, but their types are
        computed on the whole file, so that the filter cannot change them.

    Notes
    -----
    Values without a value label are judged one by one, and so are all values of a column
    without value labels. Such a value is missing if it is:

    1. NULL, or NaN in a floating-point column.

    If the policy detects missing values, also if it is:

    2. A VARCHAR value without any letter or digit, such as ``""``, ``"   "`` or ``"-"``.
    3. A VARCHAR value without any digit, such as ``"ONBEKEND"``, in a numbered column: one
       where at least :py:data:`MIN_FRAC_DIGIT_VALUES` of the distinct values have a
       digit, such as ``"000012345"`` or ``"AB012345"``.
    4. A placeholder code of at least :py:data:`MIN_PLACEHOLDER_DIGITS` nines, such as
       ``999999999``, that is at least as long as the longest other value with a digit,
       so that ``9999`` is kept among identifiers of 7 digits.

    Labelled values are judged together, by what the labels of their column describe: either
    missing values, such as ``-1`` for "unknown", or categories, as for RINPERSOONS or
    municipality codes. So either all labelled values of a column are missing, or all are kept,
    whatever rules 2 to 4 would say about each of them. They are all missing:

    5. If the policy detects missing values and the column has few value labels: at most
       :py:data:`MAX_FRAC_MISSING_LABELS` of its number of distinct unlabelled values. Such
       labels declare missing values, see :py:class:`~data_pipeline.schemas.SavColumnMeta`.
       A column with more labels keeps them, even if some of its values have no label: a
       single value without a label must not turn all categories into missing values.
    6. If the policy says so for a continuous column, as for NOTE attributes, see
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

    The cleaner runs these queries, each of which reads a single column:

    - :py:meth:`profile`: if the policy detects missing values, one query over the distinct
      values of the column computes what rules 3 to 5 need. Otherwise, for a column with value
      labels, one query over all its rows estimates its number of distinct values with DuckDB's
      ``approx_count_distinct``, see :py:meth:`ColumnProfile.row_queries`.
    - :py:meth:`find_missing`: one query over the distinct values lists the missing values, and
      computes from the other values what decides the type. Grouping on the distinct values
      takes memory in proportion to their number, so this query only runs if the policy detects
      missing values, or if the column may be categorical by its estimate, see
      :py:attr:`ColumnProfile.needs_values`. Other columns are cleaned without a list of their
      missing values, and the report does not count these. If such a column is VARCHAR, one
      query looks for a non-numeric value, and stops at the first one.
    - :py:meth:`report`: one query counts the rows to drop, if any column drops rows.

    The returned relation compares each column with its list of missing values, which is much
    faster than the rules, so that later steps do not evaluate them.

    Examples
    --------
    A primary key RINPERSOON, with :py:data:`KEY_POLICY`, holds the identifiers ``"000000001"``
    to ``"000010000"`` and the values ``""``, ``"ONBEKEND"`` and ``"999999999"``, without value
    labels. Its missing values are:

    - ``""``, by rule 2, since it has no letter or digit.
    - ``"ONBEKEND"``, by rule 3, since nearly all other values have a digit.
    - ``"999999999"``, by rule 4, since it is all nines and as long as the identifiers.

    Its other values are all integers, so the column is continuous: the rows with a missing
    value are dropped, and the column is cast to BIGINT. See :py:class:`ColumnProfile` for its
    statistics, and :py:class:`CleaningReport` for the report.

    Two NOTE attributes, with :py:data:`NOTE_POLICY`, have value labels:

    - GESLACHT holds ``1.0``, ``2.0``, ``9.0``, NULL and NaN, with the labels ``{1.0: "Man",
      2.0: "Vrouw", 9.0: "Onbekend"}``. NULL and NaN are missing, by rule 1. The other 3 values
      are as many as the labels, so the column is categorical, and ``9.0`` is kept by rule 6.
    - INKOMEN holds amounts and ``99999999.0``, with the label ``{99999999.0: "Onbekend"}``. It
      has more distinct values than labels, so it is continuous, and ``99999999.0`` is missing
      by rule 6.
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
        column_profiles = self.profile()
        self.find_missing(column_profiles)
        report = self.report(column_profiles)

        select = [
            f"{column_profiles[col].cleaned} AS {col}" if col in column_profiles else col for col in self.rel.columns
        ]
        rel = self.rel.select(", ".join(select))
        if len(self.drop_rows_columns) > 0:
            rel = rel.filter(" AND ".join(f"{col} IS NOT NULL" for col in self.drop_rows_columns))
        return rel, report

    def distinct_values(self, column: str) -> DuckDBPyRelation:
        """Relation of the distinct values of `column`, as ``value``, with their number of rows, as ``n``.

        Computed on `stats_rel`. For example, a column with the values ``"A"``, ``"B"``, ``"A"``
        and NULL gives the rows ``("A", 2)``, ``("B", 1)`` and ``(NULL, 1)``, in any order.
        """
        return self.stats_rel.aggregate(f"{column} AS value, count(*) AS n", column)

    def profile(self) -> dict[str, ColumnProfile]:
        """Return the profile of each column, by name, with the statistics that the rules need.

        A column whose policy detects missing values is profiled for rules 3 to 5, in one query
        over its distinct values, see :py:meth:`ColumnProfile.profile_queries`. Any other column
        with value labels has its number of distinct values estimated, in one query over all its
        rows, see :py:meth:`ColumnProfile.row_queries`. Dates, times and timestamps are not
        profiled. Each query reads only its column: a single query over all columns would read
        them all at once, which takes much more memory.

        Raises
        ------
        RuntimeError
            If a column is a date, time or timestamp, which its policy does not allow.
        """
        col_types = dict(zip(self.stats_rel.columns, self.stats_rel.types, strict=True))
        column_profiles = {
            meta.variable: ColumnProfile(meta, str(col_types[meta.variable]), self.policies[meta.variable])
            for meta in self.col_meta
        }
        for column in column_profiles.values():
            if column.is_temporal and not column.policy.allow_temporal:
                msg = (
                    f"Column {column.name} is a date, time or timestamp, and cannot be used as a "
                    f"{column.policy.kind}. Check the config."
                )
                raise RuntimeError(msg)

        for column in column_profiles.values():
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
        return column_profiles

    def find_missing(self, column_profiles: dict[str, ColumnProfile]) -> None:
        """List the missing values of each column, and count its other values for its type.

        Runs one query over the distinct values of each column that needs them, see
        :py:attr:`ColumnProfile.needs_values`, which also sums their counts into the number of rows
        of `stats_rel`. Dates, times and timestamps keep all their values.
        The other columns are cleaned without a list: their missing values are NULL, NaN and,
        if the policy says so for a continuous column, the labelled values. For such a column
        that is VARCHAR, one query looks for a non-numeric value, and stops at the first one.
        """
        for column in column_profiles.values():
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
            aggregates = ", ".join([missing_list, labelled_list, "sum(n)", *(query for _, query in queries)])
            missing, labelled_values, column.n_rows, *values = flagged.aggregate(aggregates).fetchall()[0]
            column.missing_values = _value_counts(missing)
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(column, field_name, value)
            if column.labelled_values_are_missing:
                column.missing_values |= _value_counts(labelled_values)

    def report(self, columns: dict[str, ColumnProfile]) -> CleaningReport:
        """Report the missing values and type of each column, and count the rows to drop.

        If `stats_rel` is not `rel`, the report also gives its number of rows, in which the missing
        values are counted. It is taken from :py:meth:`find_missing`, which counts the rows of
        `stats_rel` for each column whose missing values it lists, so no query counts them here.
        """
        n_rows = None
        n_rows_dropped = 0
        if len(self.drop_rows_columns) > 0:
            dropped = " OR ".join(columns[col].is_missing for col in self.drop_rows_columns)
            n_rows, n_rows_dropped = self.rel.aggregate(f"count(*), count(*) FILTER (WHERE {dropped})").fetchall()[0]
        n_stats_rows = None
        if self.stats_rel is not self.rel:
            n_stats_rows = next((column.n_rows for column in columns.values() if column.n_rows is not None), None)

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
            n_stats_rows=n_stats_rows,
        )

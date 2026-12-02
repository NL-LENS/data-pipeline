# AI-generated (Claude Opus 5.5): this whole module
"""Clean primary and secondary key columns: remove their missing values and cast them to their types."""

import math
from dataclasses import dataclass
from _duckdb import DuckDBPyRelation
from data_pipeline.column_classifier import ColumnStats
from data_pipeline.column_classifier import ColumnType
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.duckdb_base import DUCKDB_TEMPORAL_TYPES
from data_pipeline.schemas import SavColumnMeta

MIN_FRAC_DIGIT_KEY_VALUES = 0.9
"""Smallest fraction of distinct values with a digit for a VARCHAR key to count as a numbered key.

In a numbered key, such as ``"000012345"`` or ``"AB012345"``, values without any digit,
such as ``"ONBEKEND"``, mark missing values. See :py:class:`KeyColumnCleaner`.
"""


MIN_PLACEHOLDER_DIGITS = 4
"""Smallest number of nines in a placeholder code for a missing key, such as ``9999`` or ``999999999``.

Shorter codes, such as ``99``, are too often valid values. See :py:class:`KeyColumnCleaner`.
"""


MAX_FRAC_MISSING_LABELS = 0.1
"""Largest number of value labels of a key, as a fraction of its distinct unlabelled values,
for the labels to declare missing values.

Identifiers have many distinct values, of which only a few, such as ``999999999``, have a label.
A key with more labels has labels for its categories, such as municipality codes, even if
some of its values have no label. See :py:class:`KeyColumnCleaner`.
"""


MAX_LISTED_MISSING_VALUES = 1000
"""Largest number of distinct missing values of a key column that are filtered as a list.

:py:class:`KeyColumnCleaner` lists the missing values of each key column once, and filters
on that list, which is much faster than its rules. For a column with more distinct missing
values, it filters on the rules instead.
"""


LETTER_OR_DIGIT_PATTERN = r"[\pL\pN]"
"""Regular expression selecting values with at least one letter or digit, in any script.

Matched with DuckDB's ``regexp_matches``, which looks for the pattern anywhere in the value.
Matches ``"A"``, ``"é"`` and ``"12"``; does not match ``""``, ``"   "``, ``"-"`` or ``"?."``.
"""


INTEGER_PATTERN = r"\s*[+-]?\d+\s*"
r"""Regular expression selecting VARCHAR key values that are integers.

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

See :py:class:`KeyColumnCleaner`.
"""


@dataclass
class KeyColumnProfile:
    """A primary or secondary key column, profiled by :py:class:`KeyColumnCleaner`.

    Holds the statistics from which the cleaner decides which values of the column are
    missing and the type of the column, the missing values it finds, and the SQL for these
    decisions. See the rules in :py:class:`KeyColumnCleaner`.

    Parameters
    ----------
    meta
        Metadata of the column.
    duckdb_type
        DuckDB type of the column in bronze, such as ``"VARCHAR"`` or ``"DOUBLE"``.
    n_unlabelled
        Number of distinct unlabelled values that rules 1 and 2 do not mark as missing.
    n_with_digit
        Number of distinct unlabelled VARCHAR values with a digit.
    max_length
        Length of the longest unlabelled value with a digit that is not all nines,
        or None if the column has no such value.
    missing_values
        The missing values, with NULL as None, and their number of rows;
        None until :py:meth:`KeyColumnCleaner.find_missing` has listed them.
    n_valid
        Number of distinct values that are not missing.
    has_non_integer
        Whether a VARCHAR value that is not missing, nor blank, does not match
        :py:data:`INTEGER_PATTERN`.
    smallest_valid_values
        The smallest values that are not missing, in ascending order, at most as many as the
        value labels: all of them, the members of the ENUM, if the column is categorical.
        None if the column has no value labels or no values that are not missing.
    """

    meta: SavColumnMeta
    duckdb_type: str
    n_unlabelled: int = 0
    n_with_digit: int = 0
    max_length: int | None = None
    missing_values: dict | None = None
    n_valid: int = 0
    has_non_integer: bool = False
    smallest_valid_values: list | None = None

    @property
    def name(self) -> str:
        """Name of the column."""
        return self.meta.variable

    @property
    def is_varchar(self) -> bool:
        """Whether the column is VARCHAR."""
        return self.duckdb_type == "VARCHAR"

    @property
    def is_float(self) -> bool:
        """Whether the column is floating point, and so can hold NaN."""
        return self.duckdb_type in {"FLOAT", "DOUBLE"}

    @property
    def is_numbered(self) -> bool:
        """Whether the column is a VARCHAR key whose values nearly all have a digit (rule 3)."""
        return (
            self.is_varchar
            and self.n_unlabelled > 0
            and self.n_with_digit >= MIN_FRAC_DIGIT_KEY_VALUES * self.n_unlabelled
        )

    @property
    def labels_are_missing(self) -> bool:
        """Whether the value labels declare missing values (rule 5), rather than categories.

        Counts all labels in the metadata, whether or not their values occur in the column.
        """
        n_labels = len(self.meta.value_labels or {})
        return 0 < n_labels <= MAX_FRAC_MISSING_LABELS * self.n_unlabelled

    @property
    def column_type(self) -> ColumnType:
        """Type of the column once its missing values are NULL.

        Follows the rule in :py:meth:`~data_pipeline.column_classifier.ColumnStats.classify`.
        A column whose values are all missing is not categorical, since an ENUM needs a member.
        """
        stats = ColumnStats(
            n_labels=None if self.meta.value_labels is None else len(self.meta.value_labels),
            all_missing=self.n_valid == 0,
            has_non_numeric=self.has_non_integer,
            exact_distinct=None if self.n_valid == 0 else self.n_valid,
        )
        return stats.classify()

    @property
    def cleaned(self) -> str:
        """SQL expression for the column with its missing values set to NULL, cast to its type.

        Categorical columns are cast to an ENUM of their values, string columns to VARCHAR,
        and continuous columns to BIGINT.
        """
        value = f"CASE WHEN {self.is_missing} THEN NULL ELSE {self.name} END"
        column_type = self.column_type
        if column_type == ColumnType.CATEGORICAL:
            members = ", ".join(_sql_string(str(member)) for member in self.smallest_valid_values or [])
            return f"CAST({value} AS ENUM({members}))"
        if column_type == ColumnType.STRING:
            return f"CAST({value} AS VARCHAR)"
        return f"CAST({value} AS BIGINT)"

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

    def matches_rules(self, column: str) -> str:
        """Return a SQL condition that is true for a non-NULL value that the rules mark as missing; never NULL."""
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
        nan = f"isnan({column}) OR " if self.is_float else ""  # rule 1
        return f"coalesce({nan}({condition}), FALSE)"

    def valid_queries(self, column: str, is_missing: str) -> list[tuple[str, str]]:
        """Return pairs of the attribute to set and the SQL that computes it over the distinct values in `column`.

        Only values that are not missing, as the boolean column `is_missing` marks them, count.
        """
        valid = f"NOT {is_missing}"
        queries = [("n_valid", f"count(*) FILTER (WHERE {valid})")]
        if self.is_varchar:
            non_integer = f"NOT regexp_full_match({column}, '{INTEGER_PATTERN}') AND trim({column}) <> ''"
            queries.append(("has_non_integer", f"(bool_or({non_integer}) FILTER (WHERE {valid})) IS TRUE"))
        n_labels = len(self.meta.value_labels or {})
        if n_labels > 0:
            # the n smallest values, a cheap aggregate, hold all values of a categorical column
            queries.append(("smallest_valid_values", f"min({column}, {n_labels}) FILTER (WHERE {valid})"))
        return queries

    @property
    def is_missing(self) -> str:
        """SQL condition that is true for a missing value of the column; never NULL.

        Once the missing values are listed, compares with the list instead of evaluating the rules.
        """
        listable = self.is_varchar or self.duckdb_type in DUCKDB_NUMERIC_TYPES
        if self.missing_values is None or not listable or len(self.missing_values) > MAX_LISTED_MISSING_VALUES:
            return f"({self.name} IS NULL OR {self.matches_rules(self.name)})"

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


def _format_key_value(value: object) -> str:
    """Show a key value in a report: NULL, NaN, or its Python representation."""
    if value is None:
        return "NULL"
    if isinstance(value, float) and math.isnan(value):
        return "NaN"
    return repr(value)


@dataclass
class MissingKeyReport:
    """Missing values found in the key columns by :py:class:`KeyColumnCleaner`.

    Parameters
    ----------
    primary_key_columns
        Columns of the primary key; a missing value in any of them drops the row.
    n_rows
        Number of rows before dropping.
    n_rows_dropped
        Number of rows dropped for a missing primary key.
    n_missing
        For each key column, the number of rows with a missing value, counted before
        any row is dropped.
    top_missing_values
        For each key column, its most frequent missing values with their number of rows.
        Values are shown as ``NULL``, ``NaN`` or their Python representation, such as
        ``''`` or ``999999999.0``.
    """

    primary_key_columns: list[str]
    n_rows: int
    n_rows_dropped: int
    n_missing: dict[str, int]
    top_missing_values: dict[str, list[tuple[str, int]]]

    @property
    def has_missing(self) -> bool:
        """Whether any key column has a missing value."""
        return any(n > 0 for n in self.n_missing.values())

    @property
    def frac_dropped(self) -> float:
        """Fraction of rows dropped for a missing primary key."""
        return 0.0 if self.n_rows == 0 else self.n_rows_dropped / self.n_rows

    def __str__(self) -> str:
        """Summarise the dropped rows and the missing values of each key column."""
        lines = [
            (
                f"Dropped {self.n_rows_dropped:,} of {self.n_rows:,} rows ({self.frac_dropped:.1%}) "
                "with a missing primary key."
            )
        ]
        for col, n_missing in self.n_missing.items():
            if n_missing == 0:
                continue
            action = "rows dropped" if col in self.primary_key_columns else "set to NULL"
            top_values = self.top_missing_values[col]
            values = ", ".join(f"{value} ({n:,})" for value, n in top_values)
            if sum(n for _, n in top_values) < n_missing:
                values += ", ..."
            lines.append(f"  {col} ({action}), {n_missing:,} missing: {values}")
        return "\n".join(lines)


class KeyColumnCleaner:
    """Cleaner of primary and secondary key columns: removes their missing values and casts them to their types.

    Rows with a missing value in any primary key column are dropped, and missing
    values in secondary key columns are set to NULL. Each key column is then cast to
    BIGINT, an ENUM or VARCHAR.

    Parameters
    ----------
    rel
        Relation with the key columns.
    col_meta
        Metadata of the primary and secondary key columns.
    primary_key_columns
        Names of the primary key columns, all of which must be in `col_meta`.

    Notes
    -----
    A key value is missing if it is:

    1. NULL, or NaN in a floating-point column;
    2. a VARCHAR value without any letter or digit, such as ``""``, ``"   "`` or ``"-"``;
    3. a VARCHAR value without any digit, such as ``"ONBEKEND"``, in a numbered key: one
       where at least :py:data:`MIN_FRAC_DIGIT_KEY_VALUES` of the distinct values have a
       digit, such as ``"000012345"`` or ``"AB012345"``;
    4. a placeholder code of at least :py:data:`MIN_PLACEHOLDER_DIGITS` nines, such as
       ``999999999``, that is at least as long as the longest other value with a digit,
       so that ``9999`` is kept among identifiers of 7 digits;
    5. a labelled value, if the key has few value labels: at most
       :py:data:`MAX_FRAC_MISSING_LABELS` of its number of distinct unlabelled values.
       Such labels declare missing values, see :py:class:`~data_pipeline.schemas.SavColumnMeta`.

    Value labels take precedence: rules 2 to 4 skip labelled values. Hence, all labelled values
    are kept if the key has more labels, since these describe categories, as for RINPERSOONS or
    municipality codes. This does not depend on whether every category has a label: a single
    value without a label must not turn all categories into missing values.

    Rule 1 covers the missing values that SPSS declares, since pyreadstat reads them as NULL.
    Rules 3 and 4 are heuristics for undeclared markers. The report lists the most frequent
    missing values of each column, so that wrongly removed values can be spotted.

    The type of a key column follows from its values that are not missing, by the rule in
    :py:meth:`~data_pipeline.column_classifier.ColumnStats.classify`, which also types the
    NOTE attributes:

    - categorical, cast to an ENUM of its values, if it has value labels and at most as many
      distinct values as value labels;
    - string, kept as VARCHAR, if it is VARCHAR and a value that is not blank does not match
      :py:data:`INTEGER_PATTERN`, such as ``"AB012345"`` or ``"12.5"``;
    - continuous, cast to BIGINT, otherwise.

    A key whose values are all missing is not categorical, since an ENUM needs a member.

    The rules are evaluated on the distinct values of each key column, with their number of
    rows: one query profiles the column for rules 3 to 5, and one lists its missing values and
    counts its other values for its type. Another query counts the rows to drop. The returned
    relation compares each key with its list of missing values, which is much faster than the
    rules, so that later steps do not evaluate them.
    """

    n_reported_values: int = 10
    """Number of most frequent missing values reported for each column."""

    def __init__(self, rel: DuckDBPyRelation, col_meta: list[SavColumnMeta], primary_key_columns: list[str]):
        self.rel = rel
        self.col_meta = col_meta
        self.primary_key_columns = primary_key_columns

    def run(self) -> tuple[DuckDBPyRelation, MissingKeyReport]:
        """Return the relation without missing key values and with the keys cast, and the report of what was removed."""
        keys = self.profile()
        self.find_missing(keys)
        report = self.report(keys)

        select = [f"{keys[col].cleaned} AS {col}" if col in keys else col for col in self.rel.columns]
        rel = self.rel.select(", ".join(select))
        if len(self.primary_key_columns) > 0:
            rel = rel.filter(" AND ".join(f"{col} IS NOT NULL" for col in self.primary_key_columns))
        return rel, report

    def distinct_values(self, column: str) -> DuckDBPyRelation:
        """Relation of the distinct values of `column`, as ``value``, with their number of rows, as ``n``."""
        return self.rel.aggregate(f"{column} AS value, count(*) AS n", column)

    def profile(self) -> dict[str, KeyColumnProfile]:
        """Profile each key column for rules 3 to 5, in one query over its distinct values.

        Raises
        ------
        RuntimeError
            If a key column is a date, time or timestamp.
        """
        col_types = dict(zip(self.rel.columns, self.rel.types, strict=True))
        keys = {meta.variable: KeyColumnProfile(meta, str(col_types[meta.variable])) for meta in self.col_meta}
        for key in keys.values():
            if key.duckdb_type in DUCKDB_TEMPORAL_TYPES:
                msg = f"Column {key.name} is a date, time or timestamp, and cannot be used as a key. Check the config."
                raise RuntimeError(msg)

        for key in keys.values():
            queries = key.profile_queries("value")
            values = self.distinct_values(key.name).aggregate(", ".join(query for _, query in queries)).fetchall()[0]
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(key, field_name, value)
        return keys

    def find_missing(self, keys: dict[str, KeyColumnProfile]) -> None:
        """List the missing values of each key column, and count its other values for its type.

        Runs one query over the distinct values of each key column.
        """
        for key in keys.values():
            flagged = self.distinct_values(key.name).select(
                f"value, n, (value IS NULL OR {key.matches_rules('value')}) AS is_missing"
            )
            queries = key.valid_queries("value", "is_missing")
            missing_list = "list({'value': value, 'n': n}) FILTER (WHERE is_missing)"
            aggregates = ", ".join([missing_list, *(query for _, query in queries)])
            missing, *values = flagged.aggregate(aggregates).fetchall()[0]
            key.missing_values = {row["value"]: row["n"] for row in missing or []}
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(key, field_name, value)

    def report(self, keys: dict[str, KeyColumnProfile]) -> MissingKeyReport:
        """Report the missing values of each key column, and count the rows to drop."""
        primary_missing = " OR ".join(keys[col].is_missing for col in self.primary_key_columns) or "FALSE"
        n_rows, n_rows_dropped = self.rel.aggregate(f"count(*), count(*) FILTER (WHERE {primary_missing})").fetchall()[
            0
        ]

        n_missing = {}
        top_missing_values = {}
        for key in keys.values():
            counts = [(_format_key_value(value), n) for value, n in (key.missing_values or {}).items()]
            counts.sort(key=lambda value_count: (-value_count[1], value_count[0]))
            n_missing[key.name] = sum(n for _, n in counts)
            top_missing_values[key.name] = counts[: self.n_reported_values]

        return MissingKeyReport(
            primary_key_columns=self.primary_key_columns,
            n_rows=n_rows,
            n_rows_dropped=n_rows_dropped,
            n_missing=n_missing,
            top_missing_values=top_missing_values,
        )

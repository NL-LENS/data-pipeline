"""Detect missing values in primary and secondary key columns."""

import math
from dataclasses import dataclass
from dataclasses import field
from _duckdb import DuckDBPyRelation
from data_pipeline.column_classifier import INTEGER_PATTERN
from data_pipeline.column_classifier import ColumnClassifier
from data_pipeline.column_classifier import ColumnType
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.schemas import SavColumnMeta

MIN_FRAC_DIGIT_KEY_VALUES = 0.9
"""Smallest fraction of distinct values with a digit for a VARCHAR key to count as a numbered key.

In a numbered key, such as ``"000012345"`` or ``"AB012345"``, values without any digit,
such as ``"ONBEKEND"``, mark missing values. See :py:class:`MissingKeyDetector`.
"""


MIN_PLACEHOLDER_DIGITS = 4
"""Smallest number of nines in a placeholder code for a missing key, such as ``9999`` or ``999999999``.

Shorter codes, such as ``99``, are too often valid values. See :py:class:`MissingKeyDetector`.
"""


MAX_LISTED_MISSING_VALUES = 1000
"""Largest number of distinct missing values of a key column that are filtered as a list.

:py:class:`MissingKeyDetector` lists the missing values of each key column once, and filters
on that list, which is much faster than its rules. For a column with more distinct missing
values, it filters on the rules instead.
"""


LETTER_OR_DIGIT_PATTERN = r"[\pL\pN]"
"""Regular expression selecting values with at least one letter or digit, in any script.

Matched with DuckDB's ``regexp_matches``, which looks for the pattern anywhere in the value.
Matches ``"A"``, ``"é"`` and ``"12"``; does not match ``""``, ``"   "``, ``"-"`` or ``"?."``.
"""


@dataclass
class KeyColumnProfile:
    """A primary or secondary key column, profiled by :py:class:`MissingKeyDetector`.

    Holds the statistics from which the detector decides which values of the column are
    missing, the missing values it finds, and the SQL for these decisions.
    See the rules in :py:class:`MissingKeyDetector`.

    Parameters
    ----------
    meta
        Metadata of the column.
    duckdb_type
        DuckDB type of the column in bronze, such as ``"VARCHAR"`` or ``"DOUBLE"``.
    n_with_digit
        Number of distinct unlabelled VARCHAR values with a digit.
    n_without_digit
        Number of distinct unlabelled VARCHAR values with a letter but no digit.
    max_length
        Length of the longest unlabelled value with a digit that is not all nines,
        or None if the column has no such value.
    missing_values
        The missing values, with NULL as None, and their number of rows;
        None until :py:meth:`MissingKeyDetector.find_missing` has listed them.
    labelled_values
        The values of the column that have a value label, and their number of rows.
    labels_are_missing
        Whether the value labels declare missing values (rule 5), rather than categories.
    """

    meta: SavColumnMeta
    duckdb_type: str
    n_with_digit: int = 0
    n_without_digit: int = 0
    max_length: int | None = None
    missing_values: dict | None = None
    labelled_values: dict = field(default_factory=dict)
    labels_are_missing: bool = False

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
        n_distinct = self.n_with_digit + self.n_without_digit
        return self.is_varchar and n_distinct > 0 and self.n_with_digit >= MIN_FRAC_DIGIT_KEY_VALUES * n_distinct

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
        queries = []
        if self.is_varchar:
            has_letter_or_digit = f"regexp_matches({column}, '{LETTER_OR_DIGIT_PATTERN}')"
            queries += [
                ("n_with_digit", f"count(*) FILTER (WHERE {has_digit} AND {unlabelled})"),
                (
                    "n_without_digit",
                    f"count(*) FILTER (WHERE {has_letter_or_digit} AND NOT {has_digit} AND {unlabelled})",
                ),
            ]
        queries.append(
            (
                "max_length",
                f"max(length({self.text(column)})) FILTER (WHERE {has_digit} "
                f"AND NOT regexp_full_match({self.text(column)}, '9+') AND {unlabelled})",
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
    """Missing values found in the key columns by :py:class:`MissingKeyDetector`.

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
            f"Dropped {self.n_rows_dropped:,} of {self.n_rows:,} rows ({self.frac_dropped:.1%}) "
            "with a missing primary key."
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


class MissingKeyDetector:
    """Detector of missing values in primary and secondary key columns.

    Rows with a missing value in any primary key column are dropped, and missing
    values in secondary key columns are set to NULL.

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
    5. a labelled value, if the key has value labels but is not categorical: the value
       labels of such a column declare its missing values.
       See :py:class:`~data_pipeline.schemas.SavColumnMeta`.

    Value labels take precedence: rules 2 to 4 skip labelled values, so the categories of
    a categorical key such as RINPERSOONS are kept. Whether a key is categorical is decided by
    :py:class:`~data_pipeline.column_classifier.ColumnClassifier` on the values that remain after rules 1 to 4.

    Rule 1 covers the missing values that SPSS declares, since pyreadstat reads them as NULL.
    Rules 3 and 4 are heuristics for undeclared markers. The report lists the most frequent
    missing values of each column, so that wrongly removed values can be spotted.

    The rules are evaluated on the distinct values of each key column, with their number of
    rows: one query profiles the column for rules 3 and 4, and one lists its missing values.
    :py:class:`~data_pipeline.column_classifier.ColumnClassifier` then decides which labelled
    keys are categorical, and one query counts the rows to drop. The returned relation compares
    each key with its list of missing values, which is much faster than the rules, so that
    later steps do not evaluate them.
    """

    n_reported_values: int = 10
    """Number of most frequent missing values reported for each column."""

    def __init__(self, rel: DuckDBPyRelation, col_meta: list[SavColumnMeta], primary_key_columns: list[str]):
        self.rel = rel
        self.col_meta = col_meta
        self.primary_key_columns = primary_key_columns

    def run(self) -> tuple[DuckDBPyRelation, MissingKeyReport]:
        """Return the relation without missing key values, and the report of what was removed."""
        keys = self.profile()
        self.find_missing(keys)
        self.decide_labels(keys)
        report = self.report(keys)

        select = [
            f"CASE WHEN {keys[col].is_missing} THEN NULL ELSE {col} END AS {col}" if col in keys else col
            for col in self.rel.columns
        ]
        rel = self.rel.select(", ".join(select))
        if len(self.primary_key_columns) > 0:
            rel = rel.filter(" AND ".join(f"{col} IS NOT NULL" for col in self.primary_key_columns))
        return rel, report

    def distinct_values(self, column: str) -> DuckDBPyRelation:
        """Relation of the distinct values of `column`, as ``value``, with their number of rows, as ``n``."""
        return self.rel.aggregate(f"{column} AS value, count(*) AS n", column)

    def profile(self) -> dict[str, KeyColumnProfile]:
        """Profile each key column for rules 3 and 4, in one query over its distinct values."""
        col_types = dict(zip(self.rel.columns, self.rel.types, strict=True))
        keys = {meta.variable: KeyColumnProfile(meta, str(col_types[meta.variable])) for meta in self.col_meta}

        for key in keys.values():
            queries = key.profile_queries("value")
            values = self.distinct_values(key.name).aggregate(", ".join(query for _, query in queries)).fetchall()[0]
            for (field_name, _), value in zip(queries, values, strict=True):
                setattr(key, field_name, value)
        return keys

    def find_missing(self, keys: dict[str, KeyColumnProfile]) -> None:
        """List the values of each key column that rules 1 to 4 mark as missing, and its labelled values."""
        for key in keys.values():
            rows = (
                self.distinct_values(key.name)
                .select(
                    f"value, n, {key.is_labelled('value')} AS labelled, "
                    f"value IS NULL OR {key.matches_rules('value')} AS missing"
                )
                .filter("labelled OR missing")
                .fetchall()
            )
            key.missing_values = {value: n for value, n, _, missing in rows if missing}
            key.labelled_values = {value: n for value, n, labelled, _ in rows if labelled}

    def decide_labels(self, keys: dict[str, KeyColumnProfile]) -> None:
        """Mark the labelled values of each key that is not categorical as missing (rule 5)."""
        labelled = [key for key in keys.values() if key.meta.value_labels]
        if len(labelled) == 0:
            return

        cleaned = self.rel.select(
            ", ".join(f"CASE WHEN {key.is_missing} THEN NULL ELSE {key.name} END AS {key.name}" for key in labelled)
        )
        cols_to_type = ColumnClassifier(cleaned, [key.meta for key in labelled], numeric_pattern=INTEGER_PATTERN).run()
        for key in labelled:
            if cols_to_type[key.name] != ColumnType.CATEGORICAL:
                key.labels_are_missing = True
                key.missing_values = (key.missing_values or {}) | key.labelled_values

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

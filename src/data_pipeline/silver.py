"""Build silver data.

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

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from enum import StrEnum
from itertools import filterfalse
from pathlib import Path
from typing import Self
import duckdb
from _duckdb import DuckDBPyRelation
from data_pipeline import silver_schema
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.schemas import SavMetaTable
from data_pipeline.schemas import SilverMetaRecord
from data_pipeline.schemas import SourceManifest
from data_pipeline.silver_schema import NoteColumn
from data_pipeline.silver_schema import PrimaryKeyColumn
from data_pipeline.silver_schema import SecondaryKeyColumn

logger = logging.getLogger(__name__)


N_SIGMA = 6
APPROX_SD = 0.13

MAX_FRAC_DROP_DATE_CONVERSION = 0.2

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

See :py:class:`~data_pipeline.silver.ColumnClassifier`.
"""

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

See :py:class:`~data_pipeline.silver.ColumnClassifier`.
"""


class ColumnType(StrEnum):
    """Encodes types of columns: note attributes as well as primary and secondary keys.

    - continuous: numeric column. Keys are cast to BIGINT, note attributes to FLOAT.
    - categorical: column whose values match the declared categories. Keys are cast to ENUM.
    - string: VARCHAR column with non-numeric values, for instance alphanumeric
      identifiers. Kept as VARCHAR.
    """

    CONTINUOUS = "continuous"
    CATEGORICAL = "categorical"
    STRING = "string"


@dataclass(frozen=True)
class Filter:
    """Mapping of silver entity column to constituting bronze columns.

    Parameters
    ----------
    column
        Column to filter.
    value
        Filter to apply.
    """

    column: str
    value: str

    @classmethod
    def from_dict(cls, input_dict: dict[str, str]) -> Self:
        """Instantiate from dictionary."""
        column, value = next(iter(input_dict.items()))
        return cls(column, value)


class SilverConfig:
    """Config for silver processing.

    Parameters
    ----------
    primary_key
        One-entry dictionary where key is the entity type from the entity
        vocabulary and the values is a string or a list of strings of
        column names in bronze that constitute the key.
        The bronze columns are cast to 64-bit integer, to ENUM for short
        categorical columns such as RINPERSOONS, or kept as VARCHAR for
        string columns such as alphanumeric identifiers.
        See :py:class:`~data_pipeline.silver.ColumnClassifier`.
    event_name
        The name of the event.
    filter_col
        Dictionary mapping bronze columns that should be filtered on having
        the corresponding value.
        A common use case is filtering on people in GBA, ie `RINPERSOONS="R"`.
        Currently only supports filtering on one column of string type, and
        filtering on one value.
        The filter column is dropped after filtering.
    time_cols
        List of column names in bronze that are timestamps.
    drop_cols
        List of column names in bronze to be dropped. A common use case
        are identifier columns that are not used in silver.
    secondary_keys
        Dictionary where keys are entity types from the entity vocabulary.
        Values are a string or a list of strings of constituting
        columns from bronze.
        The bronze columns are cast to 64-bit integer, to ENUM for short
        categorical columns such as RINPERSOONS, or kept as VARCHAR for
        string columns such as alphanumeric identifiers.
        The order of the dictionary entries as well as the
        bronze column in the values determines the order
        in the resulting `RELATIONS` column.
    event_time_col
        Column name in bronze identifying the time of the event.
    event_time_col_fmt
        Format of event_time_col in the bronze data (after converting to string).
        Follows the duckdb spec: https://duckdb.org/docs/lts/sql/functions/dateformat#format-specifiers
    apply_event_time
        If given, creates a new column referring to event time. Must match
        the format '%m-%d'. The currently only supported case
        is to define the month and day, and an event column is created from the
        year field in the metadata of the bronze field.


    Notes
    -----
    Columns are dropped in silver as follows:
        - drop_cols
        - time_cols that are not event_time_col.
        - the filter_col column.

    The config supports two uses of event time data:
        - using an existing column as the event time column. Requires specifying
        `event_time_col` and `event_time_col_fmt`.
        - applying a new column. Requires specifying `apply_event_time` and
        setting `event_time_col=None` and `time_cols=None`. The latter assumes that
        the bronze file does not have any time column that needs to be dropped
        in silver.

    These constraints are currently not enforced by the config.

    The configuration is responsible for creating unique primary keys.
    For instance, this can be achieved by filtering on `RINPERSOONS`, dropping the column,
    and specifying only `RINPERSOON` as the primary key.
    Alternatively, the primary key can be defined as `["RINPERSOON", "RINPERSOONS"]`,
    in which case `RINPERSOONS` does not have to be dropped.

    See Also
    --------
    :py:data:`~data_pipeline.silver_schema.ENTITY_COLUMNS`
    :py:func:`~data_pipeline.silver.convert_to_silver`.

    """

    # TODO: refactor with the configuration file
    def __init__(  # noqa: PLR0913, PLR0917
        self,
        primary_key: dict[str, list[str] | str],
        event_name: str,
        secondary_keys: dict[str, list[str] | str] | None = None,
        filter_col: dict[str, str] | None = None,
        time_cols: list[str] | None = None,
        event_time_col: str | None = None,
        event_time_col_fmt: str | None = "%Y-%m-%d",
        apply_event_time: str | None = None,
        drop_cols: list[str] | None = None,
    ):

        self.event_name = event_name
        self.time_cols = time_cols or []
        self.event_time_col = event_time_col
        self.event_time_col_fmt = event_time_col_fmt
        self.apply_event_time = apply_event_time
        self.drop_cols = drop_cols or []
        # TODO for config validation: dictionaries can only have 1 entry!
        # TODO for config validation: in the dict, also the values need to be unique!
        self.filter_col = Filter.from_dict(filter_col) if filter_col else None
        self.primary_key = PrimaryKeyColumn.from_dict(primary_key)
        self.secondary_keys = SecondaryKeyColumn.from_dict(secondary_keys)

    @property
    def bronze_primary_key_columns(self) -> list[str]:
        """Name of the columns in the bronze file used for the primary key in silver."""
        return list(self.primary_key.entity.bronze_columns)

    @property
    def bronze_secondary_key_columns(self) -> list[str]:
        """Name of columns in the bronze file used for the secondary key in silver."""
        return self.secondary_keys.bronze_columns or []

    @property
    def silver_primary_key_column(self) -> str:
        """Name of the column in the bronze file used for the primary key in silver."""
        return self.primary_key.silver_column

    @property
    def cols_to_drop(self) -> list[str]:
        """Columns to drop from the table."""
        drop_cols = self.drop_cols.copy()
        drop_cols += filterfalse(lambda x: x == self.event_time_col, self.time_cols)

        if self.filter_col:
            drop_cols += [self.filter_col.column]
        return drop_cols

    @property
    def event_idx_columns(self) -> list[Sequence[str] | str]:
        """List of columns defining an event."""
        if self.event_time_col:
            return [self.bronze_primary_key_columns, self.event_time_col]
        return [self.bronze_primary_key_columns, silver_schema.TIME_COLUMN]

    @property
    def has_event_col(self) -> bool:
        """Return True if event_time_col is defined."""
        return self.event_time_col is not None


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
        :py:attr:`~data_pipeline.silver.ColumnStats.needs_exact_count` is True.
    """

    n_labels: int | None
    approx_distinct: int = 0
    all_missing: bool = False
    has_non_numeric: bool = False
    exact_distinct: int | None = None

    @property
    def needs_exact_count(self) -> bool:
        """True if only the exact distinct count can decide whether the column is categorical.

        This is the case for columns with value labels that are not all missing,
        and whose approximate distinct count is within the error margin of the
        number of value labels.
        """
        if self.n_labels is None or self.all_missing:
            return False
        return self.approx_distinct <= self.n_labels * (1 + N_SIGMA * APPROX_SD)

    def classify(self) -> ColumnType:
        """Return the type of the column."""
        if self.n_labels is not None and self.exact_distinct is not None and self.exact_distinct <= self.n_labels:
            return ColumnType.CATEGORICAL
        if self.has_non_numeric:
            return ColumnType.STRING
        return ColumnType.CONTINUOUS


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
        :py:data:`~data_pipeline.silver.NUMERIC_PATTERN` (decimals, optionally
        in scientific notation).
        For key columns, use :py:data:`~data_pipeline.silver.INTEGER_PATTERN`.

    Notes
    -----
    A column is classified as categorical if all of the following hold:
        - it has value labels in the .sav metadata.
        - its approximate count of distinct values is at most the number of value
        labels plus :py:data:`~data_pipeline.silver.N_SIGMA` standard deviations.
        The standard deviation is assumed to be :py:data:`~data_pipeline.silver.APPROX_SD`
        of the number of value labels, which is conservative.
        - it is not a numeric column whose values are all NaN or NULL. Such columns
        hold variables that were not measured but retroactively added to the design schema.
        - its exact count of distinct values is at most the number of value labels.

    Any other column is classified as string if it is of VARCHAR type and at least
    one value that is neither NULL nor blank does not match `numeric_pattern`, for
    instance alphanumeric identifiers such as "AB12345". Otherwise, it is
    classified as continuous.

    The statistics are computed with two queries: one aggregate with the approximate
    distinct counts, the missingness and the string check of all columns, and one
    exact distinct count for only the columns that the first query cannot decide.
    See :py:class:`~data_pipeline.silver.ColumnStats`.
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
            Mapping of column names to their :py:class:`~data_pipeline.silver.ColumnType`.
        """
        stats = self.profile()
        self.count_exact_distinct(stats)
        return {col: col_stats.classify() for col, col_stats in stats.items()}

    def profile(self) -> dict[str, ColumnStats]:
        """Compute the statistics of all columns, except the exact distinct counts, in one query."""
        col_types = dict(zip(self.rel.columns, self.rel.types, strict=True))
        stats = {
            meta.variable: ColumnStats(n_labels=None if meta.value_labels is None else len(meta.value_labels))
            for meta in self.col_meta
        }

        queries: list[str] = []
        targets: list[tuple[str, str]] = []  # (column, ColumnStats field) filled by each query
        for col, col_stats in stats.items():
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
        for (col, field), value in zip(targets, values, strict=True):
            setattr(stats[col], field, value)
        return stats

    def count_exact_distinct(self, stats: dict[str, ColumnStats]) -> None:
        """Add the exact distinct count to the columns that need it, in one query."""
        cols = [col for col, col_stats in stats.items() if col_stats.needs_exact_count]
        if len(cols) == 0:
            return

        values = self.rel.aggregate(", ".join(f"COUNT(DISTINCT {col})" for col in cols)).fetchall()[0]
        for col, n_distinct in zip(cols, values, strict=True):
            stats[col].exact_distinct = n_distinct


def define_event_time_column(
    rel: DuckDBPyRelation, config: SilverConfig, file_record: FileMetaRecord
) -> DuckDBPyRelation:
    """Define the event-time column of data in a relation."""
    if config.has_event_col:
        rel_with_original_event_time = rel.select(config.event_time_col).limit(10)
        nrow_start = rel.shape[0]
        rel = rel.select(f"""* EXCLUDE({config.event_time_col}),
                         try_strptime({config.event_time_col}, '{config.event_time_col_fmt}')::DATE
                         AS {config.event_time_col}""")
        rel = rel.filter(f"{config.event_time_col} IS NOT NULL")
        nrow_end = rel.shape[0]
        if nrow_end <= (1 - MAX_FRAC_DROP_DATE_CONVERSION) * nrow_start:
            msg = (
                f"Date-casting reduced the number of rows by more "
                f"than {MAX_FRAC_DROP_DATE_CONVERSION * 100}%. Occurred in: {config.event_time_col} to DATE "
                f"with date format '{config.event_time_col_fmt}' \n"
                f"Here is a sample of what {config.event_time_col} looks like "
                f"in the bronze data:\n {rel_with_original_event_time.pl()}"
            )
            raise RuntimeError(msg)
    else:
        # TODO: task for config validation
        year = file_record.ref_period.year  # type: ignore[union-attr]
        year_col = f"{year}-{config.apply_event_time}"
        rel = rel.select(f"""*, '{year_col}'::DATE AS {silver_schema.TIME_COLUMN}""")

    return rel


def make_event_table(rel: DuckDBPyRelation, config: SilverConfig, attribute_cols: list[str]) -> DuckDBPyRelation:
    """Transform a relation into the event-table format.

    Parameters
    ----------
    rel
        Relation with the table to process.
    config
        The configuration class.
    attribute_cols
        Column names of event attributes.
    """
    note_column = NoteColumn(attribute_cols)
    note_query = note_column.event_table_query()

    relations_query = config.secondary_keys.event_table_query()
    primary_key_query = config.primary_key.event_table_query()

    time_colname_query = (
        f"{config.event_time_col} AS {silver_schema.TIME_COLUMN}" if config.has_event_col else silver_schema.TIME_COLUMN
    )
    event_col_query = f"'{config.event_name}' AS {silver_schema.EVENT_COLUMN}"
    rel = rel.select(f"{primary_key_query}, {event_col_query}, {time_colname_query}, {relations_query}, {note_query}")
    return rel.order(
        f"{config.silver_primary_key_column}, {silver_schema.TIME_COLUMN}, {silver_schema.RELATION_COLUMN}"
    )


def cleanse_continuous(rel: DuckDBPyRelation, attr_col_meta: list[SavColumnMeta]) -> DuckDBPyRelation:
    """Cast to FLOAT and replace NULLs as per metadata if required.

    Assumes that the column values as well as the declared value labels
    in the metadata are castable to float.

    Parameters
    ----------
    rel
        Relation with the data to operate on.
    attr_col_meta
        Metadata of columns to process.

    Raises
    ------
    ValueError
        If value labels of column metadata are not castable to float.
    duckdb.BinderException
        If the column is non-numeric but the column value label keys are float.
    """
    for col_meta in attr_col_meta:
        attr_name = col_meta.variable
        if col_meta.value_labels is None:
            logger.debug("No value labels declared for %s", attr_name)
            if rel.select(attr_name).types[0] not in DUCKDB_NUMERIC_TYPES:
                logger.debug("Casting %s to FLOAT", attr_name)
                rel = rel.select(f"* EXCLUDE {attr_name}, TRY_CAST({attr_name} AS FLOAT) AS {attr_name}")
            continue

        missing_values = [float(x) for x in col_meta.value_labels]

        # According to Kimi, the IN statement here fails if
        # missing_values is float but the column attr_name is non-numeric.
        rel = rel.select(f"""
           * EXCLUDE {attr_name},
            CASE WHEN
               {attr_name} IN {missing_values} THEN NULL::FLOAT
               ELSE {attr_name}::FLOAT
            END AS {attr_name}
        """)
    return rel


def convert_nans_to_null(rel: DuckDBPyRelation, attr_col_meta: list[SavColumnMeta]) -> DuckDBPyRelation:
    """Convert NaNs in continuous columns to NULL."""
    for col_meta in attr_col_meta:
        attr_name = col_meta.variable

        rel = rel.select(f"""
           * EXCLUDE {attr_name},
            CASE WHEN
               isnan({attr_name}) THEN NULL
               ELSE {attr_name}
            END AS {attr_name}
        """)

    return rel


def run_filter(rel: DuckDBPyRelation, config: SilverConfig) -> DuckDBPyRelation:
    """Filter columns in rel based on the configuration.

    Only works for VARCHAR columns.
    """
    if config.filter_col is None:
        return rel

    query = f"{config.filter_col.column} = '{config.filter_col.value}'"
    return rel.filter(query)


def cast_identifier_columns(
    rel: DuckDBPyRelation, config: SilverConfig, design_lookup: dict, sav_meta_table: SavMetaTable
) -> DuckDBPyRelation:
    """Cast all identifiers required for silver to BIGINT, ENUM or VARCHAR.

    String identifiers, for instance alphanumeric codes, are kept as VARCHAR.
    Identifiers whose values are integers stored as strings are cast to BIGINT.
    See :py:class:`~data_pipeline.silver.ColumnClassifier`.
    """
    columns_to_cast = config.bronze_primary_key_columns
    if config.bronze_secondary_key_columns is not None:
        columns_to_cast += config.bronze_secondary_key_columns

    key_cols_meta = [
        SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
        for col in columns_to_cast
    ]
    cols_to_type = ColumnClassifier(rel, key_cols_meta, numeric_pattern=INTEGER_PATTERN).run()

    cast_query = []
    for column, type_ in cols_to_type.items():
        if type_ == ColumnType.CONTINUOUS:
            cast_query += [f"CAST({column} AS BIGINT) AS {column}"]
        elif type_ == ColumnType.CATEGORICAL:
            value_labels = rel.select(column).distinct().order(column).fetchall()
            value_labels_str: list[str] = [f"'{x[0]}'" for x in value_labels]
            cast_query += [f"CAST({column} as ENUM({','.join(value_labels_str)})) AS {column}"]  # type: ignore[arg-type]
        elif type_ == ColumnType.STRING:
            cast_query += [f"CAST({column} AS VARCHAR) AS {column}"]
    full_query = f"* EXCLUDE({','.join(cols_to_type.keys())}), {','.join(cast_query)}"
    return rel.select(full_query)


def convert_to_silver(
    source_manifest: SourceManifest, source_path: Path, source_filename: Path, dest_path: Path, config: SilverConfig
) -> SilverMetaRecord:
    """Convert bronze data to silver.

    The resulting parquet file has the following schema:

    .. list-table::
       :header-rows: 1

       * - Column
         - DuckDB type
         - Description
       * - ``ENTITY_ID``
         - ``BIGINT``, ``ENUM`` or ``VARCHAR``
         - Unique entity identifier. Can be persons, companies or other. Needs to be one
         of the entities in :py:data:`~data_pipeline.silver_schema.ENTITY_COLUMNS`.
         String identifiers, such as alphanumeric codes, are ``VARCHAR``; composite
         keys are a ``STRUCT`` of these types.
       * - ``EVENT``
         - ``VARCHAR``
         - Name of the event. Is the same for all rows in the file.
       * - ``DATE``
         - ``DATE``
         - Event date.
       * - ``RELATIONS``
         - ``STRUCT``
         - Key relating to other entities.
       * - ``NOTE``
         - ``STRUCT``
         - Event attributes; field names and types are inherited from the
           bronze columns (continuous fields are ``FLOAT``, string fields are ``VARCHAR``).

    For example, a row may look like
    ``{PERSON_ID: 12345, DATE: 2025-06-04, RELATIONS: {DWELLING_ID: 3}, NOTE: {attr1: 10, attr2: "Amsterdam"}}``.

    The mapping of columns in bronze to columns in silver is defined
    in the SilverConfig.
    No column for the event type is created; this should be specified
    in the location where the file is stored, using hive partitioning.

    The function processes data, using the column configuration from :py:class:`~data_pipeline.silver.SilverConfig`:
        1. Drops rows based on filter_col in the configuration
        2. Drops columns per the configuration
        3. All columns that are not dropped, used for timestamps, or primary/secondar
        keys, become NOTE attributes. The type of the attribute -- continuous, categorical
        or string -- is inferred from the column's distribution and cardinality, compared to
        the one declared in the metadata, and from whether string values are numeric.
        See :py:class:`~data_pipeline.silver.ColumnClassifier`.
        4. In continuous NOTE attributes, declared missing values are converted to NULL.
        String NOTE attributes are kept as is.

    The output table is ordered by:
        - primary key declared in the config
        - time column
        - keys of the secondary keys dictionary declared in the config

    Parameters
    ----------
    source_manifest
        Manifest with the source metadata.
    source_path
        Path to the original .sav file.
    source_filename
        Name of the original .sav file.
    dest_path
        Path where to save the silver file.
    config
        The silver processing configuration.

    Returns
    -------
    SilverMetaRecord
        Metadata record for the created silver file.

    Notes
    -----
    The function assumes that:
        - the columns declared as primary or secondary keys that are classified
        as integer or categorical can be cast to BIGINT or ENUM without error.
        Key columns with non-integer string values are kept as VARCHAR.
        - the file metadata have a non-NULL `ref_period` if the config defines
        a new event time column.
    """
    design_lookup = {"source_path": source_path, "source_filename": source_filename}
    file_record = FileMetaRecord.from_table(design_lookup, table=source_manifest)
    sav_meta_table = SavMetaTable(db_file=source_manifest.db_file)

    con = duckdb.connect()

    rel = con.read_parquet(file_record.bronze_path)  # type: ignore[arg-type]
    rel = run_filter(rel, config)
    rel = define_event_time_column(rel, config, file_record)
    rel = cast_identifier_columns(rel, config, design_lookup, sav_meta_table)

    if len(config.cols_to_drop) > 0:
        rel = rel.select(f"* EXCLUDE ({','.join(config.cols_to_drop)})")

    columns = rel.columns
    attribute_columns = filterfalse(
        lambda col: (
            col in config.event_idx_columns
            or col in config.bronze_primary_key_columns
            or col in config.bronze_secondary_key_columns
        ),
        columns,
    )
    attribute_columns_meta = [
        SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
        for col in attribute_columns
    ]

    # Use the full table to avoid any accidental misclassification
    full_table_rel = con.read_parquet(file_record.bronze_path)  # type: ignore[arg-type]
    classifier = ColumnClassifier(full_table_rel, attribute_columns_meta)
    cols_to_attr_type = classifier.run()

    continuous_col_meta = [m for m in attribute_columns_meta if cols_to_attr_type[m.variable] == ColumnType.CONTINUOUS]
    rel = cleanse_continuous(rel, continuous_col_meta)
    rel = convert_nans_to_null(rel, continuous_col_meta)
    rel = make_event_table(rel, config, list(cols_to_attr_type.keys()))

    rel.to_parquet(str(dest_path))
    con.close()
    # NOTE: see docs for potential speedups: https://duckdb.org/docs/lts/clients/python/relational_api#write_parquet
    # for instance, the `per_thread_output` option
    # Also consider adding a memory limit to the connection if necessary

    # TODO: config validation should take care of the typing errors here
    return SilverMetaRecord(
        silver_path=dest_path.parent,
        file_name=Path(dest_path.name),
        bronze_path=Path(file_record.bronze_path),  # type: ignore[arg-type]
        bronze_primary_key_cols=config.bronze_primary_key_columns,
        bronze_secondary_key_cols=config.secondary_keys.to_dict(),
        bronze_event_time_col=config.event_time_col if config.has_event_col else config.apply_event_time,  # type: ignore[arg-type]
        bronze_cols_dropped=config.cols_to_drop,
        last_modified=datetime.now(UTC),
        event_note_types=cols_to_attr_type,
    )


# Todo
# create quarantine table?

"""Build silver data."""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from itertools import filterfalse
from pathlib import Path
from typing import Self
import duckdb
from _duckdb import DuckDBPyRelation
from data_pipeline import silver_schema
from data_pipeline.column_classifier import INTEGER_PATTERN
from data_pipeline.column_classifier import ColumnClassifier
from data_pipeline.column_classifier import ColumnType
from data_pipeline.duckdb_base import DUCKDB_NUMERIC_TYPES
from data_pipeline.missing_keys import MissingKeyDetector
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.schemas import SavMetaTable
from data_pipeline.schemas import SilverMetaRecord
from data_pipeline.schemas import SourceManifest
from data_pipeline.silver_schema import NoteColumn
from data_pipeline.silver_schema import PrimaryKeyColumn
from data_pipeline.silver_schema import SecondaryKeyColumn

logger = logging.getLogger(__name__)


MAX_FRAC_DROP_DATE_CONVERSION = 0.2


# AI-generated (Claude Opus 5.5)
MAX_FRAC_DROP_MISSING_KEYS = 0.2
"""Largest fraction of rows that :py:func:`drop_missing_keys` may drop for a missing primary key.

A larger fraction suggests that the configuration names the wrong key columns, or that
:py:class:`~data_pipeline.missing_keys.MissingKeyDetector` takes valid values for missing ones.
"""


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


# AI-edited (Claude Opus 5.5): types of the primary and secondary keys in the docstring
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
        See :py:class:`~data_pipeline.column_classifier.ColumnClassifier`.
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
    """Cast to DOUBLE and replace NULLs as per metadata if required.

    Assumes that the column values as well as the declared value labels
    in the metadata are castable to float.

    DOUBLE represents all integers up to 2**53 exactly. FLOAT only does so up to
    2**24, and would for instance change the date 20150131 to 20150132.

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
                logger.debug("Casting %s to DOUBLE", attr_name)
                rel = rel.select(f"* EXCLUDE {attr_name}, TRY_CAST({attr_name} AS DOUBLE) AS {attr_name}")
            continue

        missing_values = [float(x) for x in col_meta.value_labels]

        # According to Kimi, the IN statement here fails if
        # missing_values is float but the column attr_name is non-numeric.
        rel = rel.select(f"""
           * EXCLUDE {attr_name},
            CASE WHEN
               {attr_name} IN {missing_values} THEN NULL::DOUBLE
               ELSE {attr_name}::DOUBLE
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


# AI-generated (Claude Opus 5.5)
def drop_missing_keys(
    rel: DuckDBPyRelation, config: SilverConfig, key_cols_meta: list[SavColumnMeta]
) -> DuckDBPyRelation:
    """Drop rows with a missing primary key, and set missing secondary keys to NULL.

    Missing values are detected with :py:class:`~data_pipeline.missing_keys.MissingKeyDetector`, and reported
    in the log as a warning.

    Parameters
    ----------
    rel
        Relation with the bronze data.
    config
        The silver processing configuration.
    key_cols_meta
        Metadata of the primary and secondary key columns.

    Raises
    ------
    RuntimeError
        If more than :py:data:`MAX_FRAC_DROP_MISSING_KEYS` of the rows would be dropped.
    """
    rel, report = MissingKeyDetector(rel, key_cols_meta, config.bronze_primary_key_columns).run()
    if report.frac_dropped > MAX_FRAC_DROP_MISSING_KEYS:
        msg = (
            f"Rows with a missing primary key are more than {MAX_FRAC_DROP_MISSING_KEYS:.0%} of the rows. "
            f"Check the key columns in the config, or the values below.\n{report}"
        )
        raise RuntimeError(msg)
    if report.has_missing:
        logger.warning("Missing values in key columns.\n%s", report)
    return rel


# AI-edited (Claude Opus 5.5): new signature and docstring, VARCHAR keys, and no NULL in the ENUM members
def cast_identifier_columns(rel: DuckDBPyRelation, key_cols_meta: list[SavColumnMeta]) -> DuckDBPyRelation:
    """Cast all identifiers required for silver to BIGINT, ENUM or VARCHAR.

    String identifiers, for instance alphanumeric codes, are kept as VARCHAR.
    Identifiers whose values are integers stored as strings are cast to BIGINT.
    See :py:class:`~data_pipeline.column_classifier.ColumnClassifier`.
    Assumes that missing key values are NULL, as :py:func:`drop_missing_keys` leaves them.

    Parameters
    ----------
    rel
        Relation with the key columns.
    key_cols_meta
        Metadata of the primary and secondary key columns.

    Raises
    ------
    RuntimeError
        If a key column is a date, time or timestamp.
    """
    cols_to_type = ColumnClassifier(rel, key_cols_meta, numeric_pattern=INTEGER_PATTERN).run()

    cast_query = []
    for column, type_ in cols_to_type.items():
        if type_ == ColumnType.CONTINUOUS:
            cast_query += [f"CAST({column} AS BIGINT) AS {column}"]
        elif type_ == ColumnType.CATEGORICAL:
            value_labels = rel.select(column).filter(f"{column} IS NOT NULL").distinct().order(column).fetchall()
            value_labels_str: list[str] = [f"'{x[0]}'" for x in value_labels]
            cast_query += [f"CAST({column} as ENUM({','.join(value_labels_str)})) AS {column}"]  # type: ignore[arg-type]
        elif type_ == ColumnType.STRING:
            cast_query += [f"CAST({column} AS VARCHAR) AS {column}"]
        elif type_ == ColumnType.TEMPORAL:
            msg = f"Column {column} is a date, time or timestamp, and cannot be used as a key. Check the config."
            raise RuntimeError(msg)
    full_query = f"* EXCLUDE({','.join(cols_to_type.keys())}), {','.join(cast_query)}"
    return rel.select(full_query)


# AI-edited (Claude Opus 5.5): metadata and missing values of the keys, use of ColumnClassifier, and the docstring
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
         keys are a ``STRUCT`` of these types. Never NULL, nor has a NULL field.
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
           bronze columns (continuous fields are ``DOUBLE``, string fields are ``VARCHAR``,
           temporal fields are for instance ``DATE`` or ``TIMESTAMP``).

    For example, a row may look like
    ``{PERSON_ID: 12345, DATE: 2025-06-04, RELATIONS: {DWELLING_ID: 3}, NOTE: {attr1: 10, attr2: "Amsterdam"}}``.

    The mapping of columns in bronze to columns in silver is defined
    in the SilverConfig.
    No column for the event type is created; this should be specified
    in the location where the file is stored, using hive partitioning.

    The function processes data, using the column configuration from :py:class:`~data_pipeline.silver.SilverConfig`:
        1. Drops rows based on filter_col in the configuration
        2. Drops rows with a missing primary key, such as NULL, ``""`` or a placeholder
        code, and sets missing secondary keys to NULL. The dropped values are reported
        in the log. See :py:class:`~data_pipeline.missing_keys.MissingKeyDetector`.
        3. Drops columns per the configuration
        4. All columns that are not dropped, used for timestamps, or primary/secondar
        keys, become NOTE attributes. Date, time and timestamp columns are temporal
        attributes. For other columns, the type of the attribute -- continuous, categorical
        or string -- is inferred from the column's distribution and cardinality, compared to
        the one declared in the metadata, and from whether string values are numeric.
        See :py:class:`~data_pipeline.column_classifier.ColumnClassifier`.
        5. In continuous NOTE attributes, declared missing values are converted to NULL.
        String and temporal NOTE attributes are kept as is. This includes temporal values
        with a value label, such as 9999-12-31, since the label may not declare a missing
        value but, for instance, an ongoing spell. Such labels are reported in the log.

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

    Raises
    ------
    RuntimeError
        If too many rows have a missing primary key, see :py:func:`drop_missing_keys`,
        if a key column is a date, time or timestamp, or if too many event times cannot
        be converted to dates.

    Notes
    -----
    The function assumes that:
        - the primary and secondary key columns that are classified as integer
        or categorical can be cast to BIGINT or ENUM without error, once their
        missing values are NULL. Key columns with non-integer string values are
        kept as VARCHAR.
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

    key_cols_meta = [
        SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
        for col in config.bronze_primary_key_columns + config.bronze_secondary_key_columns
    ]
    rel = drop_missing_keys(rel, config, key_cols_meta)
    rel = cast_identifier_columns(rel, key_cols_meta)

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

    for col_meta in attribute_columns_meta:
        if cols_to_attr_type[col_meta.variable] == ColumnType.TEMPORAL and col_meta.value_labels:
            # the keys of the labels are the numbers stored by SPSS, not dates or times
            logger.warning(
                "%s is a date, time or timestamp; its labelled values are kept. Value labels, as stored by SPSS: %s",
                col_meta.variable,
                col_meta.value_labels,
            )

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

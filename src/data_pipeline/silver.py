"""Build silver data."""

import logging
from collections.abc import Mapping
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
from data_pipeline.column_cleaner import KEY_POLICY
from data_pipeline.column_cleaner import ColumnCleaner
from data_pipeline.column_cleaner import ColumnType
from data_pipeline.column_cleaner import make_date_policy
from data_pipeline.column_cleaner import make_note_policy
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
"""Largest fraction of rows that :py:func:`clean_key_columns` may drop for a missing primary key.

A larger fraction suggests that the configuration names the wrong key columns, or that
:py:class:`~data_pipeline.column_cleaner.ColumnCleaner` takes valid values for missing ones.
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


# AI-edited (Claude Opus 5.5): types of the primary and secondary keys in the docstring, and detect_missing_cols
class SilverConfig:
    """Config for silver processing.

    Parameters
    ----------
    primary_key
        One-entry dictionary where key is the entity type from the entity
        vocabulary and the values is a string or a list of strings of
        column names in bronze that constitute the key.
        Once their missing values are NULL, the bronze columns are cast to an
        ENUM if they are categorical, such as RINPERSOONS with the values "R" and
        "B", kept as VARCHAR if they hold strings other than integers, such as
        alphanumeric identifiers, and cast to 64-bit integer otherwise.
        See :py:class:`~data_pipeline.column_cleaner.ColumnCleaner`.
    event_name
        The name of the event.
    filter_col
        Dictionary mapping bronze columns that should be filtered on having
        the corresponding value.
        A common use case is filtering on people in GBA, ie `RINPERSOONS="R"`.
        Currently only supports filtering on one column of string type, and
        filtering on one value.
        The filter column is dropped after filtering.
    date_cols
        List of column names in bronze that are dates.
    drop_cols
        List of column names in bronze to be dropped. A common use case
        are identifier columns that are not used in silver.
    secondary_keys
        Dictionary where keys are entity types from the entity vocabulary.
        Values are a string or a list of strings of constituting
        columns from bronze.
        Once their missing values are NULL, the bronze columns are cast to an
        ENUM if they are categorical, such as RINPERSOONS with the values "R" and
        "B", kept as VARCHAR if they hold strings other than integers, such as
        alphanumeric identifiers, and cast to 64-bit integer otherwise.
        The order of the dictionary entries as well as the
        bronze column in the values determines the order
        in the resulting `RELATIONS` column.
    event_date_col
        Column name in bronze identifying the date of the event.
    date_col_fmt
        Format of all date columns declared in `date_cols` in the bronze data (after converting to string).
        Follows the duckdb spec: https://duckdb.org/docs/lts/sql/functions/dateformat#format-specifiers
    apply_event_date
        If given, creates a new column referring to event date. Must match
        the format '%m-%d'. The currently only supported case
        is to define the month and day, and an event column is created from the
        year field in the metadata of the bronze field.
    detect_missing_cols
        List of column names in bronze of NOTE attributes whose missing values are detected
        as for keys: blank or punctuation-only strings, words without digits in numbered
        columns (such as ``"ONBEKEND"``), all-nines placeholder codes (such as ``999999``),
        and labelled values if the column has few value labels become NULL. In other NOTE
        attributes, only NULL, NaN and the labelled values of continuous attributes are
        missing. For example, with ``detect_missing_cols=["POSTCODE"]``, the values ``""``
        and ``"ONBEKEND"`` in a column of postcodes such as ``"1234AB"`` become NULL.
        See :py:data:`~data_pipeline.column_cleaner.NOTE_POLICY_DETECT`.
    custom_missing
        Declare custom missings values per column. Mapping of key-value pairs, where
        keys are column names in the bronze file, and values is a list of missingness
        indicator, such as 88888888.


    Notes
    -----
    Columns are dropped in silver as follows:
        - drop_cols
        - the filter_col column.

    The config supports two uses of event date data:
        - using an existing column as the column. Requires specifying
        `event_date_col`, `date_cols` and `date_col_fmt`.
        In this case, it is assumed that all columns in `date_cols` are convertible
        with the same `date_col_fmt`.
        - applying a new column. Requires specifying `apply_event_date` and
        setting `event_date_col=None` and `date_cols=None`. The latter assumes that
        the bronze file does not have any time column that needs to be dropped
        in silver. Assumes there are no other columns to be casted to DATE.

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
        primary_key: Mapping[str, list[str] | str],
        event_name: str,
        secondary_keys: Mapping[str, list[str] | str] | None = None,
        filter_col: dict[str, str] | None = None,
        date_cols: list[str] | None = None,
        event_date_col: str | None = None,
        date_col_fmt: str | None = "%Y-%m-%d",
        apply_event_date: str | None = None,
        drop_cols: list[str] | None = None,
        detect_missing_cols: list[str] | None = None,
        custom_missing: dict[str, list[str | int]] | None = None,
    ):
        self.event_name = event_name
        self.date_cols = date_cols or []
        self.event_date_col = event_date_col
        self.date_col_fmt = date_col_fmt
        self.apply_event_date = apply_event_date
        self.drop_cols = drop_cols or []
        self.detect_missing_cols = detect_missing_cols or []
        # TODO for config validation: dictionaries can only have 1 entry!
        # TODO for config validation: in the dict, also the values need to be unique!
        self.filter_col = Filter.from_dict(filter_col) if filter_col else None
        self.primary_key = PrimaryKeyColumn.from_dict(dict(primary_key))
        secondary_keys = dict(secondary_keys) if secondary_keys else None
        self.secondary_keys = SecondaryKeyColumn.from_dict(secondary_keys)
        self.custom_missing = {} if custom_missing is None else custom_missing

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

        if self.filter_col:
            drop_cols += [self.filter_col.column]
        return drop_cols

    @property
    def event_idx_columns(self) -> list[Sequence[str] | str]:
        """List of columns defining an event."""
        if self.event_date_col:
            return [self.bronze_primary_key_columns, self.event_date_col]
        return [self.bronze_primary_key_columns, silver_schema.TIME_COLUMN]

    @property
    def has_event_col(self) -> bool:
        """Return True if event_date_col is defined."""
        return self.event_date_col is not None

    @property
    def declared_date_cols(self) -> list[str]:
        """Return all columns convertible to DATE."""
        if not self.event_date_col:
            return []
        if not self.date_cols:
            return [self.event_date_col]
        return [self.event_date_col, *self.date_cols]

    @property
    def note_attributes_as_dates(self) -> list[str]:
        """Return note attributes that are of type DATE."""
        if not self.date_cols:
            return []
        return [col for col in self.date_cols if col != self.event_date_col]


def make_event_table(
    rel: DuckDBPyRelation,
    config: SilverConfig,
    attribute_cols: list[str],
    file_record: FileMetaRecord,
) -> DuckDBPyRelation:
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

    if not config.has_event_col:
        # TODO: task for config validation
        year = file_record.ref_period.year  # type: ignore[union-attr]
        year_col = f"{year}-{config.apply_event_date}"
        rel = rel.select(f"""*, '{year_col}'::DATE AS {silver_schema.TIME_COLUMN}""")
        time_colname_query = silver_schema.TIME_COLUMN
    else:
        time_colname_query = f"{config.event_date_col} AS {silver_schema.TIME_COLUMN}"

    event_col_query = f"'{config.event_name}' AS {silver_schema.EVENT_COLUMN}"
    rel = rel.select(f"{primary_key_query}, {event_col_query}, {time_colname_query}, {relations_query}, {note_query}")
    return rel.order(
        f"{config.silver_primary_key_column}, {silver_schema.TIME_COLUMN}, {silver_schema.RELATION_COLUMN}"
    )


def run_filter(rel: DuckDBPyRelation, config: SilverConfig) -> DuckDBPyRelation:
    """Filter columns in rel based on the configuration.

    Only works for VARCHAR columns.
    """
    if config.filter_col is None:
        return rel

    query = f"{config.filter_col.column} = '{config.filter_col.value}'"
    return rel.filter(query)


# AI-generated (Claude Opus 5.5)
def clean_key_columns(
    rel: DuckDBPyRelation,
    full_table_rel: DuckDBPyRelation,
    config: SilverConfig,
    key_cols_meta: list[SavColumnMeta],
) -> DuckDBPyRelation:
    """Drop rows with a missing primary key, set missing secondary keys to NULL, and cast the keys to their types.

    Missing values are detected with :py:class:`~data_pipeline.column_cleaner.ColumnCleaner`, following
    :py:data:`~data_pipeline.column_cleaner.KEY_POLICY`, and reported in the log as a warning. The cleaner
    also casts each key to BIGINT, an ENUM or VARCHAR: string identifiers, such as alphanumeric codes,
    are kept as VARCHAR, and integers stored as strings are cast to BIGINT. Missing values and types
    are computed on the whole bronze file, so that filtering rows cannot change the type of a key,
    nor the members of its ENUM. The fraction of dropped rows is computed on `rel`.

    Parameters
    ----------
    rel
        Relation with the rows to clean, which go on to silver. In :py:func:`convert_to_silver`,
        these are the rows of the bronze file that pass `filter_col` of the config and have a
        valid event date. The rows with a missing primary key are dropped from it, and its keys
        are set to NULL where missing and cast.
    full_table_rel
        Relation with all rows of the bronze file, before any row is filtered or dropped. It is
        only read, to find the missing values and types of the keys, so that these do not depend
        on which rows `rel` holds. Must have the key columns, with the same types as in `rel`.
    config
        The silver processing configuration.
    key_cols_meta
        Metadata of the primary and secondary key columns.

    Returns
    -------
    DuckDBPyRelation
        `rel` without the rows with a missing primary key, and with the keys cleaned: missing
        secondary keys are NULL, and each key is BIGINT, an ENUM or VARCHAR. The other columns
        are unchanged.

    Raises
    ------
    RuntimeError
        If more than :py:data:`MAX_FRAC_DROP_MISSING_KEYS` of the rows would be dropped,
        or if a key column is a date, time or timestamp.
    """
    policies = {meta.variable: KEY_POLICY for meta in key_cols_meta}
    cleaner = ColumnCleaner(
        rel, key_cols_meta, policies, drop_rows_columns=config.bronze_primary_key_columns, stats_rel=full_table_rel
    )
    rel, report = cleaner.run()
    if report.frac_dropped > MAX_FRAC_DROP_MISSING_KEYS:
        msg = (
            f"Rows with a missing primary key are more than {MAX_FRAC_DROP_MISSING_KEYS:.0%} of the rows. "
            f"Check the key columns in the config, or the values below.\n{report}"
        )
        raise RuntimeError(msg)
    if report.has_missing:
        logger.warning("Missing values in key columns.\n%s", report)
    return rel


def clean_date_columns(
    rel: DuckDBPyRelation,
    full_table_rel: DuckDBPyRelation,
    config: SilverConfig,
    col_meta: list[SavColumnMeta],
) -> DuckDBPyRelation:
    """Clean date columns.

    Missing values found with :py:class:`~data_pipeline.column_cleaner.ColumnCleaner`,
    following :py:func:`~data_pipeline.column_cleaner.make_date_policy` for all
    date columns in the config.
    Missing values are computed on the whole bronze file, so that
    filtering rows cannot change the type of an attribute.
    The config further defines the datetime format to apply to all columns,
    and values declared as custom missing are converted to NULL.

    Parameters
    ----------
    rel
        Relation with the rows to clean, which go on to silver. In :py:func:`convert_to_silver`,
        these are the rows of the bronze file that pass `filter_col` of the config, have a valid
        event date and do not miss their primary key, without the columns in `cols_to_drop`. Its
        NOTE attributes are set to NULL where missing and cast.
    full_table_rel
        Relation with all rows of the bronze file, before any row is filtered or dropped. It is
        only read, to find the missing values and types of the NOTE attributes, so that these do
        not depend on which rows `rel` holds. Must have the NOTE attributes, with the same types
        as in `rel`.
    config
        The silver processing configuration.
    cols_meta
        Metadata of the columns to be processed.

    Returns
    -------
    DuckDBPyRelation
        The relation with all date columns cleaned.
    """
    if config.event_date_col is None or config.date_col_fmt is None:
        raise ValueError  # TODO: task for config validation

    policies = {
        meta.variable: make_date_policy(config.date_col_fmt, config.custom_missing.get(meta.variable, None))
        for meta in col_meta
    }
    cleaner = ColumnCleaner(
        rel, col_meta, policies, drop_rows_columns=[config.event_date_col], stats_rel=full_table_rel
    )
    rel, report = cleaner.run()
    if report.frac_dropped > MAX_FRAC_DROP_DATE_CONVERSION:
        msg = (
            f"Date-casting reduced the number of rows by more "
            f"than {MAX_FRAC_DROP_DATE_CONVERSION * 100}%. Occurred in: {config.event_date_col} to DATE "
            f"with date format '{config.date_col_fmt}' \n"
            f"Here is a sample of what {config.event_date_col} looks like "
            f"in the bronze data:\n {full_table_rel.select(f'{config.event_date_col}').limit(10).pl()}"
        )
        raise RuntimeError(msg)
    return rel


# AI-generated (Claude Opus 5.5)
def clean_note_columns(
    rel: DuckDBPyRelation,
    full_table_rel: DuckDBPyRelation,
    config: SilverConfig,
    attribute_columns_meta: list[SavColumnMeta],
) -> tuple[DuckDBPyRelation, dict[str, ColumnType]]:
    """Set missing values of NOTE attributes to NULL, and cast the attributes to their types.

    Missing values and types are found with :py:class:`~data_pipeline.column_cleaner.ColumnCleaner`,
    following :py:data:`~data_pipeline.column_cleaner.NOTE_POLICY`, or
    :py:data:`~data_pipeline.column_cleaner.NOTE_POLICY_DETECT` for the attributes in
    `detect_missing_cols` of the config. They are computed on the whole bronze file, so that
    filtering rows cannot change the type of an attribute. Labelled values of date, time and
    timestamp attributes are kept, and their labels reported in the log as a warning.

    Parameters
    ----------
    rel
        Relation with the rows to clean, which go on to silver. In :py:func:`convert_to_silver`,
        these are the rows of the bronze file that pass `filter_col` of the config, have a valid
        event date and do not miss their primary key, without the columns in `cols_to_drop`. Its
        NOTE attributes are set to NULL where missing and cast.
    full_table_rel
        Relation with all rows of the bronze file, before any row is filtered or dropped. It is
        only read, to find the missing values and types of the NOTE attributes, so that these do
        not depend on which rows `rel` holds. Must have the NOTE attributes, with the same types
        as in `rel`.
    config
        The silver processing configuration.
    attribute_columns_meta
        Metadata of the NOTE attributes.

    Returns
    -------
    tuple[DuckDBPyRelation, dict[str, ColumnType]]
        The relation with the NOTE attributes cleaned, and the type of each attribute.

    Raises
    ------
    ValueError
        If a column in `detect_missing_cols` of the config is not a NOTE attribute.
    """
    column_names = [meta.variable for meta in attribute_columns_meta]
    unknown = sorted(set(config.detect_missing_cols) - set(column_names))
    if len(unknown) > 0:
        msg = f"Columns in detect_missing_cols are not NOTE attributes: {', '.join(unknown)}. Check the config."
        raise ValueError(msg)

    policies = {}
    for col in column_names:
        detect_missing = col in config.detect_missing_cols or col in config.custom_missing
        policies[col] = make_note_policy(detect_missing, config.custom_missing.get(col, None))

    rel, report = ColumnCleaner(rel, attribute_columns_meta, policies, stats_rel=full_table_rel).run()
    if report.has_missing:
        logger.debug("Missing values in NOTE attributes.\n%s", report)

    for col_meta in attribute_columns_meta:
        if report.column_types[col_meta.variable] == ColumnType.TEMPORAL and col_meta.value_labels:
            # the keys of the labels are the numbers stored by SPSS, not dates or times
            logger.warning(
                "%s is a date, time or timestamp; its labelled values are kept. Value labels, as stored by SPSS: %s",
                col_meta.variable,
                col_meta.value_labels,
            )
    return rel, report.column_types


# AI-edited (Claude Opus 5.5): metadata and missing values of the keys and NOTE attributes, event_note_types as
# strings, and the docstring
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
         String identifiers, such as alphanumeric codes, are ``VARCHAR``. Composite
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
         - Event attributes. Field names and types are inherited from the
           bronze columns (continuous fields are ``DOUBLE``, string fields are ``VARCHAR``,
           temporal fields are for instance ``DATE`` or ``TIMESTAMP``).

    For example, a row may look like
    ``{PERSON_ID: 12345, DATE: 2025-06-04, RELATIONS: {DWELLING_ID: 3}, NOTE: {attr1: 10, attr2: "Amsterdam"}}``.

    The mapping of columns in bronze to columns in silver is defined
    in the SilverConfig.

    The function processes data, using the column configuration from :py:class:`~data_pipeline.silver.SilverConfig`:
        1. Drops rows based on filter_col in the configuration
        2. Drops rows with a missing primary key, such as NULL, ``""`` or a placeholder
        code, and sets missing secondary keys to NULL. The dropped values are reported
        in the log. The keys are cast to BIGINT, ENUM or VARCHAR, from their remaining values
        in the whole bronze file. See :py:func:`clean_key_columns`.
        3. Drops columns per the configuration
        4. All columns that are not dropped, used for timestamps, or primary/secondary
        keys, become NOTE attributes. Their types are inferred from their values and value
        labels. Date, time and timestamp columns are temporal. Columns with value labels and at
        most as many distinct values as labels, such as ``1`` and ``2`` with the labels
        ``{1: "Man", 2: "Vrouw"}``, are categorical. VARCHAR columns with a non-numeric value,
        such as ``"AB012345"``, are string. All other columns are continuous.
        5. In NOTE attributes, NULL and NaN are missing, as well as the labelled values of
        continuous attributes, such as ``99999999`` with the label ``"Onbekend"`` in a column of
        incomes. Missing values are set to NULL, and continuous attributes are cast to DOUBLE. For
        the attributes in `detect_missing_cols` of the config, missing values are also
        detected as for keys. Temporal NOTE attributes are kept as is. This includes temporal
        values with a value label, such as 9999-12-31, since the label may not declare a
        missing value but, for instance, an ongoing spell. Such labels are reported in the log.
        See :py:func:`clean_note_columns`.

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
        If too many rows have a missing primary key, see :py:func:`clean_key_columns`,
        if a key column is a date, time or timestamp, or if too many event dates cannot
        be converted to dates.
    ValueError
        If a column in `detect_missing_cols` of the config is not a NOTE attribute.

    Notes
    -----
    The function assumes that:
        - the primary and secondary key columns that are classified as integer
        or categorical can be cast to BIGINT or ENUM without error, once their
        missing values are NULL. Key columns with non-integer string values are
        kept as VARCHAR.
        - the file metadata have a non-NULL `ref_period` if the config defines
        a new event date column.
    """
    design_lookup = {"source_path": source_path, "source_filename": source_filename}
    file_record = FileMetaRecord.from_table(design_lookup, table=source_manifest)
    sav_meta_table = SavMetaTable(db_file=source_manifest.db_file)

    con = duckdb.connect()

    rel = con.read_parquet(file_record.bronze_path)  # type: ignore[arg-type]
    rel = run_filter(rel, config)

    # Use the full table to avoid any accidental misclassification
    full_table_rel = con.read_parquet(file_record.bronze_path)  # type: ignore[arg-type]

    key_cols_meta = [
        SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
        for col in config.bronze_primary_key_columns + config.bronze_secondary_key_columns
    ]
    rel = clean_key_columns(rel, full_table_rel, config, key_cols_meta)

    if len(config.cols_to_drop) > 0:
        rel = rel.select(f"* EXCLUDE ({','.join(config.cols_to_drop)})")

    if config.declared_date_cols:
        date_cols_meta = [
            SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
            for col in config.declared_date_cols
        ]
        rel = clean_date_columns(rel, full_table_rel, config, date_cols_meta)

    columns = rel.columns
    attribute_columns = filterfalse(
        lambda col: (
            col in config.event_idx_columns
            or col in config.bronze_primary_key_columns
            or col in config.bronze_secondary_key_columns
            or col in config.declared_date_cols
        ),
        columns,
    )
    attribute_columns_meta = [
        SavColumnMeta.from_table(lookup=design_lookup | {"variable": col}, table=sav_meta_table)
        for col in attribute_columns
    ]

    rel, cols_to_attr_type = clean_note_columns(rel, full_table_rel, config, attribute_columns_meta)

    note_attribute_columns = [*cols_to_attr_type.keys(), *config.note_attributes_as_dates]
    rel = make_event_table(rel, config, note_attribute_columns, file_record)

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
        bronze_event_time_col=config.event_date_col if config.has_event_col else config.apply_event_date,  # type: ignore[arg-type]
        bronze_cols_dropped=config.cols_to_drop,
        last_modified=datetime.now(UTC),
        event_note_types={col: str(attr_type) for col, attr_type in cols_to_attr_type.items()},
    )


# Todo
# create quarantine table?

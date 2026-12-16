"""Read files, store metadata and save as Parquet."""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from itertools import filterfalse
from pathlib import Path
import duckdb
import polars as pl
import pyarrow.parquet as pq
import pyreadstat
from tqdm import tqdm
from data_pipeline.metadata import dataset_name
from data_pipeline.metadata import get_file_stats
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.schemas import SavMetaTable
from data_pipeline.schemas import SourceManifest
from data_pipeline.utils import quote_identifier

DEFAULT_CHUNKSIZE = 1_000_000

logger = logging.getLogger(__name__)


def _select_column_subset(all_columns: list[str], keep_cols: list[str], source_file: Path | str) -> list[str]:
    """Select a subset of columns from a reference list."""
    n_col_max = 20
    cols_to_load = []
    keep_cols = list(filterfalse(lambda x: "-" in x, keep_cols))  # filter entries like "01-01"
    upper_columns = [col.upper() for col in all_columns]
    column_dict = dict(zip(upper_columns, all_columns, strict=True))
    for col in keep_cols:
        if col in column_dict:
            cols_to_load.append(column_dict[col])
        else:
            msg = f"Columns {col} not found in dataset {source_file}"
            raise RuntimeError(msg)

    n_selected_cols = len(cols_to_load)
    remaining_cols = list(set(all_columns) - set(cols_to_load))
    n_additional_cols = max(0, min(len(remaining_cols), n_col_max - n_selected_cols))
    cols_to_load += remaining_cols[:n_additional_cols]
    return cols_to_load


@dataclass
class BronzeConfig:
    """Config for bronze processing.

    Arguments
    ---------
    source_filename_contains:
        String to fuzzy-search the file names for.
    source_path_glob:
        Glob for filtering file paths. See https://duckdb.org/docs/stable/sql/functions/pattern_matching#glob.
    start_year:
        First year for the reference period.
    end_year:
        Last year of the reference period.
    keep_vars:
        If given, only process those variables and discard the rest.
    chunk_size:
        Chunk size for processing the .sav files. Defaults to :py:const:`DEFAULT_CHUNKSIZE`.
        If set to -1, the file is loaded into memory in full, and no chunking
        is used.
    num_processes:
        Number of processes for reading each chunk of the .sav files.
        Defaults to 1, i.e. no multiprocessing.
    include_undated:
        Whether to also process files without a reference period, such as files
        whose name has no year. Defaults to False.

    Notes
    -----
    For the reference period, `start_year` and `end_year` are both included.
    `source_filename_contains` and `source_path_glob` are applied together.
    They can be omitted by using `""`.
    Path globs match the entire path, so use, for example,
    `*SPOLIS*` to match paths containing `SPOLIS`.
    Within the datasets matched by `source_filename_contains` and `source_path_glob`,
    only the highest version within `source_path`, dataset name and `ref_period` is used.
    See :py:func:`select_latest_versions`.
    Files without read permission are ignored.
    `keep_vars` and the option to set chunk_size=-1 are
    temporary work-arounds that may be removed in a later version.
    """

    source_filename_contains: str
    source_path_glob: str
    start_year: int
    end_year: int
    keep_vars: list[str] | None = None
    chunk_size: int = DEFAULT_CHUNKSIZE
    num_processes: int = 1
    include_undated: bool = False  # AI-generated (Claude Opus 5.5)

    def __post_init__(self):  # TODO for config validation
        if self.chunk_size != -1 and not self.chunk_size > 0:
            msg = f"Chunk size must be > 0 or -1 but was {self.chunk_size}"
            raise ValueError(msg)


def read_sav_meta(file: Path | str) -> pyreadstat.metadata_container:
    """Read metadata from .sav file."""
    _, meta = pyreadstat.read_sav(
        file,
        metadataonly=True,
        output_format="polars",
    )
    return meta


def parse_sav_meta(source_path: Path, source_filename: Path | str) -> Sequence[SavColumnMeta]:
    """Extract table metadata from a sav file.

    Arguments
    ---------
    source_file: file whose data to parse.

    Returns
    -------
    A list of SaveColumnMeta instances, each referring to
    one column in the `.sav` file, to be written to a database.
    """
    sav_metadata: list[SavColumnMeta] = []

    meta = read_sav_meta(Path(source_path) / source_filename)
    schema = meta.readstat_variable_types

    for var_name, readstat_type in schema.items():
        record = SavColumnMeta(
            source_path=Path(source_path),
            source_filename=Path(source_filename),
            variable=var_name.upper(),
            original_variable=var_name,
            readstat_type=readstat_type,
            description=meta.column_names_to_labels.get(var_name),
            value_labels=meta.variable_value_labels.get(var_name),
        )
        sav_metadata.append(record)

    return sav_metadata


def stream_to_bronze(
    source_file: Path | str,
    dest_file: Path | str,
    config: BronzeConfig,
    n_rows: int | None = None,
) -> None:
    """Stream a source .sav file to bronze Parquet.

    Parameters
    ----------
    source_file : Path or str
        Path to the source file.
    dest_file : Path or str
        Path to the output Parquet file.
    config: BronzeConfig.
        BronzeConfig with more parameters.
    n_rows : int or None
        Number of rows to read from the start of the file. Defaults
        to `None`, in which cas all rows are read.
    """
    # NOTE: uses a work-around with a while loop + offsets + row_limit
    # instead of pyreadstat.read_file_in_chunks.
    # Reason: the latter passes pyreadstat.read_sav with output_format=`pandas`
    # for reading metadata, but leading to an implicit pandas runtime
    # dependency.
    meta = read_sav_meta(source_file)
    total_rows = meta.number_rows or 0
    if n_rows is not None:
        total_rows = min(total_rows, n_rows)

    vars_to_load = (
        None if config.keep_vars is None else _select_column_subset(meta.column_names, config.keep_vars, source_file)
    )

    if config.chunk_size == -1:
        logger.info("Using workaround: loading file into memory.")
        table, _ = pyreadstat.read_sav(source_file, usecols=vars_to_load, row_limit=total_rows, output_format="polars")
        table.columns = [col.upper() for col in table.columns]
        pq.write_table(table.to_arrow(), dest_file)
        return

    # Read sample table for the schema; convert to upper
    sample_table, _ = pyreadstat.read_sav(source_file, usecols=vars_to_load, output_format="polars", row_limit=1000)
    sample_table.columns = [col.upper() for col in sample_table.columns]
    parquet_schema = sample_table.to_arrow().schema

    with pq.ParquetWriter(dest_file, parquet_schema) as writer:
        for offset in tqdm(range(0, total_rows, config.chunk_size), unit="chunk", desc=Path(source_file).name):
            row_limit = min(config.chunk_size, total_rows - offset)
            chunk = _read_sav_chunk(source_file, offset, row_limit, config.num_processes, vars_to_load)

            chunk.columns = [col.upper() for col in chunk.columns]
            table = chunk.to_arrow()
            writer.write_table(table)


def _read_sav_chunk(
    source_file: Path | str, row_offset: int, row_limit: int, num_processes: int, vars_to_load: list[str] | None
) -> pl.DataFrame:
    """Read `row_limit` rows from `row_offset`, optionally with multiprocessing."""
    if num_processes == 1:
        chunk, _ = pyreadstat.read_sav(
            source_file, usecols=vars_to_load, row_offset=row_offset, row_limit=row_limit, output_format="polars"
        )
        return chunk
    # NOTE: pyreadstat splits the rows evenly across the processes. A process that
    # gets 0 rows passes `row_limit=0` to `read_sav`, which reads until the end of
    # the file. Never use more processes than rows to avoid duplicated rows.
    chunk, _ = pyreadstat.read_file_multiprocessing(
        pyreadstat.read_sav,
        source_file,
        num_processes=min(num_processes, row_limit),
        row_offset=row_offset,
        row_limit=row_limit,
        usecols=vars_to_load,
        output_format="polars",
    )
    return chunk


def write_column_metadata_to_db(db_file: Path | str, source_path: Path, source_filename: Path | str) -> None:
    """Parse table metadata and add to/replace in database."""
    sav_column_meta = parse_sav_meta(source_path, source_filename)

    table = SavMetaTable(db_file)
    table.create_from_record(sav_column_meta[0])
    lookup = {"source_path": Path(source_path), "source_filename": Path(source_filename)}
    # Adds or replaces
    table.replace_many(lookup, sav_column_meta)


def ingest_source(
    source_manifest: SourceManifest,
    source_path: Path,
    source_filename: Path,
    dest_file: Path | str,
    config: BronzeConfig,
) -> None:
    """Ingest a source file from raw to bronze.

    The function does 3 things:
        - Process .sav file into bronze parquet.
        - Update the file metadata in the database.
        - Adds or replaces the schema metadata in the database.

    Arguments
    ---------
    source_manifest:
        SourceManifest object to be used.
    source_path:
        Path to the folder of `source_filename`.
    source_filename:
        Name of the .sav file to read.
    dest_file:
        The full path to the .parquet file to write.
    config:
        BronzeConfig whose fields are used for processing the
        .sav file.

    Raises
    ------
    DuckDB errors (TBD) if source_manifest table does not exist or
    when the specified .sav file is not in the database.
    """
    logger.info("Ingesting %s/%s", source_path, source_filename)

    lookup = {"source_path": source_path, "source_filename": source_filename}
    file_metadata = FileMetaRecord.from_table(lookup=lookup, table=source_manifest)

    full_path_to_sav_file = source_path / source_filename
    stream_to_bronze(full_path_to_sav_file, dest_file, config)

    # Update file metadata
    last_modified, file_size_mb = get_file_stats(full_path_to_sav_file)

    file_metadata.ingested_at = datetime.now(UTC)
    file_metadata.bronze_path = Path(dest_file).absolute()
    file_metadata.last_modified = last_modified
    file_metadata.file_size = file_size_mb

    source_manifest.update(file_metadata)

    # Create table metadata
    write_column_metadata_to_db(source_manifest.db_file, source_path, source_filename)
    logger.info("Done.")


# AI-generated (Claude Opus 5.5)
def select_latest_versions(
    files: Sequence[tuple[str, str, datetime | None, int | None]],
) -> list[tuple[str, str]]:
    """Keep the highest version of each dataset per folder and reference period.

    Files are versions of one dataset if they share their folder, their reference
    period and their :py:func:`~data_pipeline.metadata.dataset_name`. A file without
    a version ranks below any version. Of two files with the same rank, the first
    is kept, with a warning.

    Parameters
    ----------
    files
        Rows of ``(source_path, source_filename, ref_period, version)``.

    Returns
    -------
    list[tuple[str, str]]
        ``(source_path, source_filename)`` of the selected files, in the order in
        which their datasets first appear in `files`.

    Examples
    --------
    >>> files = [
    ...     ("G:/NCO", "NCOMBO2024DEF.sav", None, None),
    ...     ("G:/NCO", "NCOVO2024DEF.sav", None, None),
    ...     ("G:/INPA", "INPA2024TABV1.sav", None, 1),
    ...     ("G:/INPA", "INPA2024TABV2.sav", None, 2),
    ... ]
    >>> select_latest_versions(files)
    [('G:/NCO', 'NCOMBO2024DEF.sav'), ('G:/NCO', 'NCOVO2024DEF.sav'), ('G:/INPA', 'INPA2024TABV2.sav')]
    """
    latest: dict[tuple[str, str, datetime | None], tuple[str, str, int]] = {}
    for source_path, source_filename, ref_period, version in files:
        key = (source_path, dataset_name(source_filename), ref_period)
        rank = -1 if version is None else version
        if key not in latest or rank > latest[key][2]:
            latest[key] = (source_path, source_filename, rank)
        elif rank == latest[key][2]:
            logger.warning(
                "%s and %s in %s look like the same version of one dataset; only %s is used.",
                latest[key][1],
                source_filename,
                source_path,
                latest[key][1],
            )
    return [(path, filename) for path, filename, _ in latest.values()]


def build(
    db_file: Path,
    config: BronzeConfig,
    dest_dir: Path,
) -> None:
    """Build a set of bronze datasets.

    Arguments
    ---------
    db_file:
        Path to the database with metadata.
    config:
        The BronzeConfig for this design.
    dest_dir:
        Destination directory to save the processed files to. The resulting
        filename is replicated from the filename of the source, with `.sav`
        replaced by `.parquet`. If it does not exist, it is created, including
        all parents.

    Notes
    -----
    This function is currently experimental. Datasets without a reference period
    are ignored, unless `include_undated` of the config is set.
    """
    source_manifest = SourceManifest(db_file=db_file)

    with duckdb.connect(db_file) as con:
        # TODO: not sure yet what's the best way to query multiple
        # records in the tables. Plain sql for now.
        con.sql("SET TIMEZONE='UTC'")
        filename_contains_param = f"%{config.source_filename_contains}%"
        path_glob_param = config.source_path_glob or "*"
        start_year_param = f"{config.start_year}-01-01"
        end_year_param = f"{config.end_year}-12-31"
        # AI-edited (Claude Opus 5.5): undated files, and the latest version is selected in Python
        # ruff: disable[S608]
        sql = f"""
           SELECT source_path, source_filename, ref_period, version
           FROM {quote_identifier(source_manifest.table_name)}
           WHERE
              source_filename LIKE ?
              AND source_path GLOB ?
              AND (ref_period BETWEEN ? AND ? OR (? AND ref_period IS NULL))
              AND read_access
           ORDER BY source_path, source_filename
        """
        # ruff: enable[S608]
        params = (
            filename_contains_param,
            path_glob_param,
            start_year_param,
            end_year_param,
            config.include_undated,
        )
        datasets_to_process = select_latest_versions(con.execute(sql, params).fetchall())

    if not datasets_to_process:
        logger.warning(
            "No readable source files in the manifest matched filename %r, path %r, and reference years %s to %s"
            " (undated files included: %s).",
            config.source_filename_contains,
            config.source_path_glob,
            config.start_year,
            config.end_year,
            config.include_undated,
        )
        return

    dest_dir.mkdir(exist_ok=True, parents=True)
    for source_path, source_filename in datasets_to_process:
        dest_filename = dest_dir / Path(source_filename).with_suffix(".parquet").name
        ingest_source(source_manifest, Path(source_path), Path(source_filename), dest_filename, config)

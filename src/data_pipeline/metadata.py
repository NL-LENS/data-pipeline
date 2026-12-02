"""Module to read metadata on files of raw data in a location.

The module assumes that all raw data are in one root directory.

Notes
-----
`parse_filename` extracts the reference period, version, and layout match
together. `extract_ref_period` and `extract_version` provide access to the
individual values.
"""

import logging
import re
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from pathlib import Path
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SourceManifest
from data_pipeline.utils import filter_list

RAW_DATA_FILE_TYPES = [".sav"]

# AI NOTE: regex built and updated by LLM.
# Patterns are tried in order against the whole filename stem.
FILENAME_PATTERNS = {
    # 131209 SECMBUS 2011V2.sav (annual) or 140328 VRLSRGPERSONENTAB 200501V1.sav (monthly).
    "release_date_prefix": re.compile(
        r"\d{6}\s+\D+\s+(?P<year>\d{4})(?P<month>\d{2})?V(?P<version>\d+)", re.IGNORECASE
    ),
    # INPA2024TABV2.sav (annual) or SPOLIS200905V12.sav (monthly).
    "period_before_version": re.compile(
        r"(?!\d{6}\s)"  # Release-date prefixes have their own rule.
        r"(?!.*\d{4}\s*-\s*\d{4})"  # A year range does not give a single reference period.
        r"(?:[A-Z][^.]*?)?(?<!\d)(?P<year>\d{4})(?P<month>\d{2})?[^.]*?V(?P<version>\d+)",
        re.IGNORECASE,
    ),
    # VRLGBAOVERLIJDENTABV2026091.sav (September 2026, revision 1).
    "period_in_version": re.compile(r"[A-Z][^.]*V(?P<year>\d{4})(?P<month>\d{2})(?P<version>\d)", re.IGNORECASE),
    # VERDACHTEN2015.sav (annual, without a version suffix).
    "unversioned_annual": re.compile(r"[A-Z](?:[A-Z0-9_-]*[A-Z])?(?<!V)(?P<year>\d{4})", re.IGNORECASE),
}


def parse_filename(filename: str) -> tuple[datetime | None, int | None, bool]:
    """Return the reference period, version, and whether a filename pattern matched.

    Standard versioned names contain a four-digit year, an optional two-digit
    month, and optional intervening text before the `V` and its version digits.
    For names with a six-digit release date prefix, use the period after the
    dataset name. A `VYYYYMMn` suffix supplies the reference month and
    single-digit revision when no period appears before the suffix.
    An unversioned dataset code ending in a letter followed directly by four
    year digits has an annual reference period.

    Reference periods are represented as midnight UTC on the first day of
    the month, or January 1 for annual files. Months must be `01` through `12`.
    A recognized layout with an invalid date returns `None` for the period.
    Without a matching layout, both values are `None` and the flag is `False`.

    Examples
    --------
    >>> period, version, recognized = parse_filename("INPA2024TABV2.sav")
    >>> period.isoformat(), version, recognized
    ('2024-01-01T00:00:00+00:00', 2, True)
    >>> period, version, recognized = parse_filename("VRLGBAOVERLIJDENTABV2026091.sav")
    >>> period.isoformat(), version, recognized
    ('2026-09-01T00:00:00+00:00', 1, True)
    >>> parse_filename("SOMEBUSV20241.sav")
    (None, None, False)
    """
    stem = Path(filename).stem
    for pattern in FILENAME_PATTERNS.values():
        match = pattern.fullmatch(stem)
        if match is None:
            continue

        fields = match.groupdict()
        version_digits = fields.get("version")
        version = int(version_digits) if version_digits else None
        year, month = int(match["year"]), int(fields.get("month") or 1)
        try:
            ref_period = datetime(year, month, 1, tzinfo=UTC)
        except ValueError:
            ref_period = None
        return ref_period, version, True
    return None, None, False


def extract_ref_period(x: str) -> datetime | None:
    """Return the reference period parsed from a source filename."""
    ref_period, _, _ = parse_filename(x)
    return ref_period


def extract_version(x: str) -> int | None:
    """Return the version parsed from a source filename."""
    _, version, _ = parse_filename(x)
    return version


def collect_file_info(root_dir: Path | str, exclude_dir: list | None = None) -> Sequence[FileMetaRecord]:
    """Collect info on files in a root directory.

    Arguments
    ---------
    root_dir: root directory to traverse, given as absolute path.
    exclude_dir: List of strings indicating directory names with matching
    substrings to drop.

    Returns
    -------
    A list of records, where each record is a FileMetaRecord container
    of metadata.

    Notes
    -----
    This assumes the account running this function represents the users accessing
    the data later on.
    """
    data: list[FileMetaRecord] = []
    for root, dirs, files in Path(root_dir).walk():
        if exclude_dir is not None:
            dirs[:] = filter_list(dirs, exclude_dir)

        files[:] = [f for f in files if Path(f).suffix.lower() in RAW_DATA_FILE_TYPES]

        for file in files:
            full_path = root / file
            last_modified, file_size_mb = get_file_stats(full_path)
            ref_period, version, pattern_recognized = parse_filename(file)

            record = FileMetaRecord(
                source_filename=Path(file),
                source_path=root,
                ref_period=ref_period,
                version=version,
                filename_pattern_recognized=pattern_recognized,
                read_access=check_read_access(full_path),
                last_modified=last_modified,
                file_size=file_size_mb,
            )
            data.append(record)

    return data


def check_read_access(filepath: Path) -> bool:
    """Check if user has read access to `filepath`."""
    try:
        with filepath.open("rb"):
            return True
    except PermissionError:
        return False


def get_file_stats(filepath: Path) -> tuple[datetime, float]:
    """File statistics from stat().

    Returns
    -------
    tuple:
        First entry is last modification time, second entry is file size in MB.
    """
    file_stats = filepath.stat()
    last_modified = datetime.fromtimestamp(file_stats.st_mtime, tz=UTC)
    file_size_mb = file_stats.st_size * 1e-6
    return (last_modified, file_size_mb)


def create_manifest(file_metadata: Sequence[FileMetaRecord], db_file: Path | str) -> None:
    """Initialize 'manifest', a table with metadata about the source files.

    Arguments
    ---------
    file_metadata: list with metadata on files in raw storage.
    db_file: path to the database.

    """
    if len(file_metadata) == 0:
        return

    table = SourceManifest(db_file)
    table.create_from_record(file_metadata[0])
    table.insert_many(file_metadata)


def run_init(root_dir: Path, db_file: Path, exclude_dir: list[str] | None = None) -> None:
    """Parse file metadata and create database file."""
    logger = logging.getLogger(__name__)
    file_metadata = collect_file_info(root_dir, exclude_dir)
    create_manifest(file_metadata, db_file)
    logger.info("Created %s with file metadata in %s", str(root_dir), str(db_file))

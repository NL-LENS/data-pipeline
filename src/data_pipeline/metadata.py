"""Module to read metadata on files of raw data in a location.

The module assumes that all raw data are in one root directory.

Notes
-----
`parse_filename` extracts the reference period, version, and layout match.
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

# AI-generated (Claude Opus 5.5)
# Manifest columns that `init` sets from the files on disk. Rerunning `init` updates
# them for files already in the manifest.
MANIFEST_FILE_COLUMNS = (
    "read_access",
    "last_modified",
    "file_size",
    "ref_period",
    "version",
    "filename_pattern_recognized",
)

# AI NOTE: regex built and updated by LLM.
# Patterns are tried in order against the whole filename stem.
_REFERENCE_YEAR = r"(?P<year>(?:18|19|20)\d{2})"
_SINGLE_PERIOD = r"(?!.*\d{4}\s*-\s*\d{4})"
FILENAME_PATTERNS = {
    # 131209 SECMBUS 2011V2.sav, 140930 EIGENDOMWOZTAB1995V1.sav,
    # 090603_RIO_B8322_1995V1.SAV, or 140328 VRLSRGPERSONENTAB 200501V1.sav.
    "release_date_prefix": re.compile(
        rf"{_SINGLE_PERIOD}"
        r"\d{6}[ _-]+[A-Z][^.]*?(?<!\d)"
        rf"{_REFERENCE_YEAR}"
        r"(?P<month>\d{2})?V(?P<version>\d+)",
        re.IGNORECASE,
    ),
    # TVLQ22021_totaal_V2.sav (April 2021, revision 2).
    "tvl_quarter": re.compile(rf"TVLQ(?P<quarter>[1-4]){_REFERENCE_YEAR}_TOTAAL_V(?P<version>\d+)", re.IGNORECASE),
    # DRT_BEID_20233V2.sav (July 2023, revision 2).
    "drt_quarter": re.compile(rf"DRT_BEID_{_REFERENCE_YEAR}(?P<quarter>[1-4])V(?P<version>\d+)", re.IGNORECASE),
    # INPA2024TABV2.sav (annual) or SPOLIS200905V12.sav (monthly).
    "period_before_version": re.compile(
        r"(?!\d{6}[ _-])"  # Release-date prefixes have their own rule.
        rf"{_SINGLE_PERIOD}"
        r"(?:[A-Z][^.]*?)?(?<!\d)"
        rf"{_REFERENCE_YEAR}"
        r"(?:(?P<month>\d{2})(?:\d{2})?)?(?!\d)[^.]*?V(?P<version>\d+)",
        re.IGNORECASE,
    ),
    # SPOLISLONGBAANTABV20241.sav (annual) or VRLGBAOVERLIJDENTABV2026091.sav (monthly).
    "period_in_version": re.compile(
        rf"{_SINGLE_PERIOD}[A-Z][^.]*V{_REFERENCE_YEAR}(?P<month>\d{{2}})?(?P<version>\d)",
        re.IGNORECASE,
    ),
    # EBBCPB2012n.SAV (annual, without a numeric version).
    "ebb_annual": re.compile(rf"EBB[A-Z]*{_REFERENCE_YEAR}N", re.IGNORECASE),
    # VERDACHTEN2015.sav or NCOVO2024DEF.sav (annual, without a version suffix).
    # AI-edited (Claude Opus 5.5): the optional DEF suffix, which marks a final (definitief) release.
    "unversioned_annual": re.compile(rf"[A-Z](?:[A-Z0-9_-]*[A-Z])?(?<!V){_REFERENCE_YEAR}(?:DEF)?", re.IGNORECASE),
}

# AI-generated (Claude Opus 5.5)
_RELEASE_DATE_PREFIX = re.compile(r"^\d{6}[ _-]+")
_VERSION_SUFFIX = re.compile(r"_?V\d+$", re.IGNORECASE)


def parse_filename(filename: str) -> tuple[datetime | None, int | None, bool]:
    """Extract metadata from a source filename.

    Parameters
    ----------
    filename : str
        Source filename, including its extension if present.

    Returns
    -------
    ref_period : datetime or None
        Midnight UTC on the first day of the month or quarter, or January 1
        for annual files. Returns None if no valid date can be parsed.
    version : int or None
        Numeric revision, or None for unversioned or unrecognized filenames.
    recognized : bool
        Whether the filename matches a supported layout, even if its date
        is invalid.

    Notes
    -----
    Standard versioned names contain a four-digit year, an optional two-digit
    month, and optional intervening text before the ``V`` and its version digits.
    For names with a six-digit release date prefix, use the period after the
    dataset name. A ``VYYYYn`` or ``VYYYYMMn`` suffix supplies the reference year
    or month and single-digit revision when no period appears before the suffix.
    An unversioned dataset code ending in a letter followed directly by four
    year digits, optionally followed by ``DEF``, has an annual reference period.

    Years must be between 1800 and 2099 and months must be 01 through 12.

    Examples
    --------
    >>> period, version, recognized = parse_filename("INPA2024TABV2.sav")
    >>> period.isoformat(), version, recognized
    ('2024-01-01T00:00:00+00:00', 2, True)
    >>> period, version, recognized = parse_filename("VRLGBAOVERLIJDENTABV2026091.sav")
    >>> period.isoformat(), version, recognized
    ('2026-09-01T00:00:00+00:00', 1, True)
    >>> parse_filename("SOMEBUSV421.sav")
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
        quarter = fields.get("quarter")
        month = (int(quarter) - 1) * 3 + 1 if quarter else int(fields.get("month") or 1)
        try:
            ref_period = datetime(int(match["year"]), month, 1, tzinfo=UTC)
        except ValueError:
            ref_period = None
        return ref_period, version, True
    return None, None, False


# AI-generated (Claude Opus 5.5)
def dataset_name(filename: str) -> str:
    """Return the name of the dataset a source file is a version of.

    The name is the filename stem in upper case, without a six-digit release-date
    prefix and without a version suffix. Files in one folder with the same dataset
    name and reference period are versions of the same file.

    Parameters
    ----------
    filename : str
        Source filename, including its extension if present.

    Returns
    -------
    str
        The dataset name.

    Examples
    --------
    >>> dataset_name("INPA2024TABV2.sav")
    'INPA2024TAB'
    >>> dataset_name("131209 SECMBUS 2011V2.sav")
    'SECMBUS 2011'
    >>> dataset_name("NCOVO2024DEF.sav")
    'NCOVO2024DEF'
    """
    stem = _RELEASE_DATE_PREFIX.sub("", Path(filename).stem)
    return _VERSION_SUFFIX.sub("", stem).upper()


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


# AI-edited (Claude Opus 5.5): update the manifest if it exists
def create_manifest(file_metadata: Sequence[FileMetaRecord], db_file: Path | str) -> None:
    """Create or update 'manifest', a table with metadata about the source files.

    Arguments
    ---------
    file_metadata: list with metadata on files in raw storage.
    db_file: path to the database.

    Notes
    -----
    New files are added. For files already in the manifest, only the columns in
    :py:const:`MANIFEST_FILE_COLUMNS` are updated, so the columns that bronze sets,
    such as `bronze_path` and `ingested_at`, are kept. Files that no longer exist
    stay in the manifest.
    """
    if len(file_metadata) == 0:
        return

    table = SourceManifest(db_file)
    table.create_from_record(file_metadata[0])
    table.upsert_many(file_metadata, update_columns=MANIFEST_FILE_COLUMNS)


def run_init(root_dir: Path, db_file: Path, exclude_dir: list[str] | None = None) -> None:
    """Parse file metadata and create database file."""
    logger = logging.getLogger(__name__)
    file_metadata = collect_file_info(root_dir, exclude_dir)
    create_manifest(file_metadata, db_file)
    logger.info("Created %s with file metadata in %s", str(root_dir), str(db_file))

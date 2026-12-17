import sys
from collections.abc import Sequence
from datetime import UTC
from datetime import date
from datetime import datetime
from pathlib import Path
from typing import ClassVar
from unittest import mock
import duckdb
import pytest
from data_pipeline.metadata import RAW_DATA_FILE_TYPES
from data_pipeline.metadata import collect_file_info
from data_pipeline.metadata import create_manifest
from data_pipeline.metadata import dataset_name
from data_pipeline.metadata import filter_list
from data_pipeline.metadata import parse_filename
from data_pipeline.metadata import run_init
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.schemas import SavMetaTable
from data_pipeline.schemas import SourceManifest


@pytest.fixture
def db_file(tmp_path: Path) -> Path:
    """Provide fixture for database."""
    db_file = tmp_path / "test_db.duckdb"
    con = duckdb.connect(db_file)
    con.close()
    return db_file


@pytest.fixture
def file_metadata() -> Sequence[FileMetaRecord]:
    """Sample file metadata for writing to db."""
    record0 = FileMetaRecord(
        source_path=Path("data0/"),
        source_filename=Path("file0.dta"),
        read_access=False,
        last_modified=datetime(2013, 2, 15, tzinfo=UTC),
        file_size=120.9,
        ref_period=datetime(2012, 1, 1, tzinfo=UTC),
        version=2,
        filename_pattern_recognized=False,
    )
    record1 = FileMetaRecord(
        source_path=Path("data1/"),
        source_filename=Path("file1.sav"),
        read_access=True,
        last_modified=datetime(2017, 2, 15, tzinfo=UTC),
        file_size=5000.42,
        ref_period=datetime(2015, 1, 1, tzinfo=UTC),
        version=4,
        filename_pattern_recognized=False,
    )

    return [record0, record1]


def test_filter_list():
    """Test filter_list."""
    list_in = ["some_dir", "another_dir", "Maatwerk", "geconverteerde Daten", "Geconverteerde Data"]
    expected = ["some_dir", "another_dir"]
    output = filter_list(list_in, ["maatwerk", "geconverteerde"])
    assert set(expected) == set(output)


class TestCollectFileInfo:
    """Test metadata collection."""

    path_list: ClassVar = [
        Path("data0/file_a.sav"),
        Path("data0/file_b.dta"),
        Path("data1/file_c.sav"),
        Path("data1/file_d.sas7bdat"),
        Path("data1/file_e.xlsx"),
        Path("data2/file_f.SAV"),
        Path("data2/file_g.SaV"),
    ]
    paths_without_access: ClassVar = [Path("data1/file_c.sav")]

    @pytest.fixture(scope="session")
    def data_source_dir(self, tmp_path_factory: pytest.TempPathFactory) -> Path:
        """Fixture for data source directory.

        Creates root directory with subdirectories and files with and
        without read permissions.
        """
        root_dir = tmp_path_factory.mktemp(Path(__file__).stem)

        for path in self.path_list:
            filepath, file = (root_dir / path).parent, path.name
            filepath.mkdir(exist_ok=True)
            (filepath / file).write_text("hello")
            if path in self.paths_without_access:
                # https://github.com/pytest-dev/pytest/issues/10679
                (filepath / file).chmod(0o066)
                # Two differences relative to CBS environment:
                # (1) Here we change *owner* permissions while
                # on CBS, users face *group* permissions.
                # (2) Permission systems on POSIX and Windows differ
                # and it's not worth simulating an entire Windows
                # permission system for this test.

        return root_dir

    def test_metadata(self, data_source_dir: Path) -> None:
        """Test reading of file metadata.

        Only test things that are not already covered in other unit tests
        and/or by the type checker.
        """
        file_metadata = collect_file_info(data_source_dir)

        expected_time_bound = datetime.now(UTC)
        for file in file_metadata:
            assert file.last_modified.tzinfo == UTC, "Wrong time zone"
            assert file.last_modified <= expected_time_bound, "Wrong access times"

        expected_metadata = [
            (data_source_dir / x.parent, Path(x.name))
            for x in self.path_list
            if x.suffix.lower() in RAW_DATA_FILE_TYPES
        ]
        assert len(file_metadata) == len(expected_metadata), "Incorrect number of files parsed."

        parsed_metadata = [(f.source_path, f.source_filename) for f in file_metadata]

        assert set(parsed_metadata) == set(expected_metadata)

    @pytest.mark.xfail(sys.platform == "win32", reason="tests cannot manipulate ACLs on windows")
    def test_read_access(self, data_source_dir: Path) -> None:
        """Test read access is parsed correctly."""
        file_metadata = collect_file_info(data_source_dir)
        expected_metadata = [
            (data_source_dir / x.parent, Path(x.name), x not in self.paths_without_access)
            for x in self.path_list
            if x.suffix.lower() in RAW_DATA_FILE_TYPES
        ]
        parsed_metadata = [(f.source_path, f.source_filename, f.read_access) for f in file_metadata]

        assert set(parsed_metadata) == set(expected_metadata)


class TestParseFilename:
    """Test filename parsing and how its results are stored in the manifest."""

    @pytest.mark.parametrize(
        ("test_input", "expected"),
        [
            ("INPATAB2015V3.sav", datetime(2015, 1, 1, tzinfo=UTC)),
            ("SPOLIS200905V12.sav", datetime(2009, 5, 1, tzinfo=UTC)),
            ("SPOLIS200913V2.sav", None),
            ("INPA2024TABV2.sav", datetime(2024, 1, 1, tzinfo=UTC)),
            ("INPA2024TABX.sav", None),  # no "V" in string -> current assumption on file names
            ("SOMEOTHERTAB2015LONGERSTRINGV5.sav", datetime(2015, 1, 1, tzinfo=UTC)),
            ("SOMEBUSV421.sav", None),
            ("GBAHUISHOUDENSBUS2014.sav", datetime(2014, 1, 1, tzinfo=UTC)),
            ("VERDACHTEN2015.sav", datetime(2015, 1, 1, tzinfo=UTC)),
            ("NCOVORUG2007.SAV", datetime(2007, 1, 1, tzinfo=UTC)),
            ("NCOVO2024DEF.sav", datetime(2024, 1, 1, tzinfo=UTC)),
            ("NCOACHTERGRONDVARIABEL2024DEF.sav", datetime(2024, 1, 1, tzinfo=UTC)),
            ("NCOACHTERGRONDSTABIEL.sav", None),
            ("DATASET202401.sav", None),
            ("DATASET1993-2008.sav", None),
            ("GBAHUISHOUDENS2015BUSV1.sav", datetime(2015, 1, 1, tzinfo=UTC)),
            ("140328 VRLSRGPERSONENTAB 200501V1.sav", datetime(2005, 1, 1, tzinfo=UTC)),
            ("111020 POLISIKOBUS 200602V1.sav", datetime(2006, 2, 1, tzinfo=UTC)),
            ("140301 VRLSRGPERSONENTAB 200513V1.sav", None),
        ],
    )
    def test_extracts_ref_period(self, test_input: str, expected: datetime | None) -> None:
        """Test the reference period returned by parse_filename."""
        ref_period, _, _ = parse_filename(test_input)
        assert ref_period == expected

    @pytest.mark.parametrize(
        ("test_input", "expected"),
        [
            ("INPATAB2015V3.sav", 3),
            ("SPOLIS200905V12.sav", 12),
            ("SPOLIS200913V2.sav", 2),
            ("SPOLIS2009VX.sav", None),
            ("INPA2024TABV2.sav", 2),
            ("INPA2024TABX.sav", None),
            ("SOMEOTHERTAB2015LONGERSTRINGTABV5.sav", 5),
            ("SOMEBUSV421.sav", None),
            ("140328 VRLSRGPERSONENTAB 200501V1.sav", 1),
        ],
    )
    def test_extracts_version(self, test_input: str, expected: int | None) -> None:
        """Test the version returned by parse_filename."""
        _, version, _ = parse_filename(test_input)
        assert version == expected

    def test_manifest_filename_pattern(self, db_file: Path, tmp_path: Path) -> None:
        """Store the filename layout match independently of valid date or version values."""
        expected = [
            ("GBAHUISHOUDENSBUS2014.sav", True, date(2014, 1, 1), None),
            ("VERDACHTEN2015.sav", True, date(2015, 1, 1), None),
            ("NCOVORUG2007.SAV", True, date(2007, 1, 1), None),
            ("NCOVO2024DEF.sav", True, date(2024, 1, 1), None),
            ("NCOACHTERGRONDSTABIEL.sav", False, None, None),
            ("INPATAB2015V3.sav", True, date(2015, 1, 1), 3),
            ("INPATAB2025V2026091.sav", True, date(2025, 1, 1), 2026091),
            ("inpatab2016v3.SaV", True, date(2016, 1, 1), 3),
            ("SOMEBUSV2024.sav", False, None, None),
            ("SOMEBUSV421.sav", False, None, None),
            ("SPOLISLONGBAANTABV20241.sav", True, date(2024, 1, 1), 1),
            ("ZELFSTANDIGENMNDBEDRAGBUSV20251.sav", True, date(2025, 1, 1), 1),
            ("EBBCPB2012n.SAV", True, date(2012, 1, 1), None),
            ("ebbNWLeiding2020n.SAV", True, date(2020, 1, 1), None),
            ("131209 SECMBUS 2011V2.sav", True, date(2011, 1, 1), 2),
            ("140930 EIGENDOMWOZTAB1995V1.sav", True, date(1995, 1, 1), 1),
            ("090603_RIO_B8322_1995V1.SAV", True, date(1995, 1, 1), 1),
            ("TVLQ22021_totaal_V2.sav", True, date(2021, 4, 1), 2),
            ("DRT_BEID_20233V2.sav", True, date(2023, 7, 1), 2),
            ("VNGrealisatie_LASD_161011_LifeEventsbestand_V1.SAV", False, None, None),
            ("100901 KLEMS PS_C_Delfstoffenwinning_1993-2008V1.sav", False, None, None),
            ("ENERGIESUBSIDIESWONINGEN2021-2025V1.sav", False, None, None),
            ("VRLGBAOVERLIJDENTABV2026091.sav", True, date(2026, 9, 1), 1),
            ("VRLGBAHUISHOUDENSBUSV2025121.sav", True, date(2025, 12, 1), 1),
            ("VRLGBAOVERLIJDENTABV2026132.sav", True, None, 2),
            ("SPOLIS200913V2.sav", True, None, 2),
            ("lookup.sav", False, None, None),
        ]
        for filename, *_ in expected:
            (tmp_path / filename).touch()

        run_init(tmp_path, db_file)

        with duckdb.connect(db_file, read_only=True) as con:
            rows = con.sql(
                "SELECT source_filename, filename_pattern_recognized, ref_period::DATE, version FROM source_manifest"
            ).fetchall()
        assert set(rows) == set(expected)

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("test_input", "expected"),
        [
            ("INPA2024TABV2.sav", "INPA2024TAB"),
            ("inpa2024tabv3.SAV", "INPA2024TAB"),
            ("INPAEXTRA2024TABV2.sav", "INPAEXTRA2024TAB"),
            ("131209 SECMBUS 2011V2.sav", "SECMBUS 2011"),
            ("120918 SECMBUS 2011V1.sav", "SECMBUS 2011"),
            ("090603_RIO_B8322_1995V1.SAV", "RIO_B8322_1995"),
            ("SPOLISLONGBAANTABV20241.sav", "SPOLISLONGBAANTAB"),
            ("TVLQ22021_totaal_V2.sav", "TVLQ22021_TOTAAL"),
            ("NCOVO2024DEF.sav", "NCOVO2024DEF"),
            ("NCOMBO2024DEF.sav", "NCOMBO2024DEF"),
            ("NCOACHTERGRONDSTABIEL.sav", "NCOACHTERGRONDSTABIEL"),
            ("VERDACHTEN2015.sav", "VERDACHTEN2015"),
        ],
    )
    def test_dataset_name(self, test_input: str, expected: str) -> None:
        """Versions of one dataset share a name, and different datasets do not."""
        assert dataset_name(test_input) == expected


def test_create_manifest(db_file: Path | str, file_metadata: Sequence[FileMetaRecord]) -> None:
    """Test manifest creation."""
    create_manifest(file_metadata, db_file)

    with duckdb.connect(db_file) as con:
        expected_name = "source_manifest"
        count = con.execute(f"SELECT COUNT(*) FROM {expected_name}").fetchone()[0]  # noqa: S608
        assert count == len(file_metadata), "Incorrect number of rows"


# AI-generated (Claude Opus 5.5)
def test_run_init_twice(db_file: Path, tmp_path: Path) -> None:
    """Rerunning init adds new files and updates known ones, keeping the columns set by bronze."""
    root_dir = tmp_path / "raw"
    root_dir.mkdir()
    known_file = root_dir / "INPA2015TABV1.sav"
    known_file.write_bytes(b"x")
    run_init(root_dir, db_file)

    # Simulate a bronze run: record the bronze file and the column metadata of the file
    manifest = SourceManifest(db_file)
    lookup = {"source_path": root_dir, "source_filename": Path(known_file.name)}
    ingested = FileMetaRecord.from_table(lookup=lookup, table=manifest)
    ingested.bronze_path = tmp_path / "bronze" / "INPA2015TABV1.parquet"
    ingested.ingested_at = datetime(2026, 1, 1, tzinfo=UTC)
    manifest.update(ingested)
    column_meta = SavColumnMeta(
        source_path=root_dir,
        source_filename=Path(known_file.name),
        variable="RINPERSOON",
        original_variable="rinpersoon",
        readstat_type="string",
        description=None,
    )
    sav_meta = SavMetaTable(db_file)
    sav_meta.create_from_record(column_meta)
    sav_meta.insert(column_meta)

    # The known file changes and a new file arrives
    known_file.write_bytes(b"x" * 1000)
    (root_dir / "INPA2016TABV1.sav").touch()
    run_init(root_dir, db_file)

    rerun = FileMetaRecord.from_table(lookup=lookup, table=manifest)
    assert rerun.file_size > ingested.file_size, "File size of a known file not updated."
    assert rerun.bronze_path == ingested.bronze_path, "bronze_path of a known file not kept."
    assert rerun.ingested_at == ingested.ingested_at, "ingested_at of a known file not kept."
    with duckdb.connect(db_file, read_only=True) as con:
        filenames = con.sql("SELECT source_filename FROM source_manifest ORDER BY source_filename").fetchall()
    assert filenames == [("INPA2015TABV1.sav",), ("INPA2016TABV1.sav",)], "New file not added."


@mock.patch("data_pipeline.metadata.collect_file_info")
@mock.patch("data_pipeline.metadata.create_manifest")
def test_run_init(patched_create_manifest: mock.Mock, patched_collect_file_info: mock.Mock):
    """Test run_init calls correct functions."""
    root_dir = Path("path/to/root_dir")
    db_file = Path("db_file.db")
    run_init(root_dir, db_file)
    patched_collect_file_info.assert_called_once_with(root_dir, None)
    patched_create_manifest.assert_called_once()

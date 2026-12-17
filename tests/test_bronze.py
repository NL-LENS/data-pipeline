import json
import os
import sys
import typing
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest import mock
import duckdb
import numpy as np
import polars as pl
import pyreadstat
import pytest
from polars.testing import assert_frame_equal
from data_pipeline.bronze import DEFAULT_CHUNKSIZE
from data_pipeline.bronze import BronzeConfig
from data_pipeline.bronze import build
from data_pipeline.bronze import ingest_source
from data_pipeline.bronze import select_latest_versions
from data_pipeline.bronze import stream_to_bronze
from data_pipeline.bronze import write_column_metadata_to_db
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SourceManifest
from .conftest import TestData

skip_multiprocessing = pytest.mark.skipif(
    os.getenv("SKIP_MULTIPROCESSING_TESTS") == "1",
    reason="Multiprocessing disabled by SKIP_MULTIPROCESSING_TESTS=1",
)


class TestBronzeConfig:
    """Test for creating a bronze config object."""

    source_filename_contains: str = r"foo"
    source_path_glob: str = r"bar"
    start_year: int = 2000
    end_year: int = 2001

    def test_chunk_size_default(self):
        """Test that default chunk size matches constant."""
        config = BronzeConfig(
            source_filename_contains=self.source_filename_contains,
            source_path_glob=self.source_path_glob,
            start_year=self.start_year,
            end_year=self.end_year,
        )
        assert config.chunk_size == DEFAULT_CHUNKSIZE

    @pytest.mark.parametrize("chunk_size", [-1, 1, 5, 10, 10_000, 1_000_000])
    def test_chunk_size_valid(self, chunk_size: int):
        """Test that valid chunk sizes pass."""
        config = BronzeConfig(
            source_filename_contains=self.source_filename_contains,
            source_path_glob=self.source_path_glob,
            start_year=self.start_year,
            end_year=self.end_year,
            chunk_size=chunk_size,
        )
        assert config.chunk_size == chunk_size

    @pytest.mark.parametrize("chunk_size", [-5, 0])
    def test_chunk_size_error(self, chunk_size: int):
        """Test that invalid chunk sizes raise a value error."""
        with pytest.raises(ValueError, match="> 0 or -1"):
            BronzeConfig(
                source_filename_contains=self.source_filename_contains,
                source_path_glob=self.source_path_glob,
                start_year=self.start_year,
                end_year=self.end_year,
                chunk_size=chunk_size,
            )


class TestBronze(TestData):
    """Test conversion from source to bronze."""

    file_in: Path = Path("file_in.sav")
    missing_file: Path = Path("missing_file.sav")
    file_out: str = "file_out.parquet"
    size_file_in: float = 4.68
    sav_column_labels: typing.ClassVar[dict[str, str]] = {
        "person_id": "Person identifier",
        "date": "Reference date of the event",
        "wage": "Hourly wage",
        "sector": "Economic sector",
        "null_col": "Column added later to the schema.",
    }
    variable_value_labels: typing.ClassVar[dict[str, dict[str | int | float, str]]] = {
        "sector": {"1": "sector a", "2": "sector b", "3": "sector c", "99": "missing"},
        "wage": {9999999999.0: "missing", 9999999998.0: "also missing"},
    }

    @pytest.fixture
    def sav_file(self, tmp_path: Path) -> Path:
        """Path to sav file."""
        return tmp_path / self.file_in

    @pytest.fixture
    def bronze_config(self) -> BronzeConfig:
        """Config instance for tests."""
        return BronzeConfig(source_filename_contains="", source_path_glob="", start_year=2000, end_year=2001)

    @pytest.fixture
    def metadata_db(self, db_file: Path, tmp_path: Path):
        """Set up database with file data."""
        file_record1 = FileMetaRecord(
            source_path=tmp_path,
            source_filename=self.file_in,
            read_access=True,
            last_modified=datetime(2025, 4, 25, tzinfo=UTC),
            file_size=self.size_file_in,
            ref_period=None,
            version=None,
            filename_pattern_recognized=False,
        )
        file_record2 = FileMetaRecord(
            source_path=tmp_path,
            source_filename=self.missing_file,
            read_access=True,
            last_modified=datetime(2023, 10, 15, tzinfo=UTC),
            file_size=10.5,
            ref_period=None,
            version=None,
            filename_pattern_recognized=False,
        )
        table = SourceManifest(db_file=db_file)
        table.create_from_record(file_record1)
        table.insert_many([file_record1, file_record2])

    @pytest.fixture
    def sav_test_data(self, sav_file: Path) -> pl.DataFrame:
        """Create .sav and return corresponding dataframe.

        The dataframe has column types that are reverse-engineered from SPOLIS and INPATAB examples.

        Covers the most general case that the tool currently handles.
        User missing values are coded as "Null" in the .sav file, and specified
        via the missing_ranges, see for details:
            https://github.com/Roche/pyreadstat#missing-values for user-defined mising values.

        For numeric values, a value label can also indicate a missing value, but they
        are stored as-is in the .sav file.
        """
        data_dict = {
            "person_id": self.make_identifiers(1_000_000_000).astype(str),  # person IDs are coded as strings
            "date": self.random_dates().astype(str),  # sav files store dates as str
            "wage": self.rng.random(size=self.sample_size).astype(np.float64),
            "sector": self.make_categorical(["1", "2", "3"], [0.2, 0.4, 0.4]),
            "null_col": self.make_null_col(),
        }
        # NOTE/TODO: types when writing to sav are complicated
        # See here https://github.com/Roche/pyreadstat#variable-type-conversion
        # Q: When reading real-world files, are they all floats and not int?
        # Check in CBS and update test as necessary
        # According to events_bottom_up, we need to deal with string, float64 and 32, int 8 to 32
        # but probably should be int 16 to 64?

        user_missing_ranges = {
            "sector": [{"hi": "98", "lo": "98"}],
            "wage": [{"lo": 100, "hi": 110}],  # 110 is included upper bound
        }

        possible_missing_values = {
            "sector": [*(self.variable_value_labels["sector"].keys())],
            "wage": [
                *(self.variable_value_labels["wage"].keys()),
                *(np.arange(100, 111)),
            ],  # allow 110 for the included upper bound
        }

        for column, missing_value in possible_missing_values.items():
            data_dict[column] = self.corrupt(x=data_dict[column], inject=missing_value, size=500)

        data = pl.DataFrame(data_dict)
        pyreadstat.write_sav(
            data,
            str(sav_file),
            column_labels=self.sav_column_labels,
            variable_value_labels=self.variable_value_labels,
            missing_ranges=user_missing_ranges,
        )

        # when sav data are read with user_missing = True, the columns
        # defined in missing_ranges are automatically converted to Null
        # and meta.user_missing is an empty dictionary.
        # We add this example here for completeness, but the assumed workflow
        # is to read with user_missing = False and ignore `meta.missing_ranges`
        return data.with_columns(
            pl.when(pl.col("sector") == "y").then(None).otherwise(pl.col("sector")).alias("sector"),
            pl.when(pl.col("wage").is_in(np.arange(100, 111).astype(np.float64)))
            .then(None)
            .otherwise(pl.col("wage"))
            .alias("wage"),
        )

    @pytest.mark.parametrize(
        "read_options",
        [
            {"chunk_size": 9_999, "num_processes": 1, "n_rows": None},
            pytest.param(
                {"chunk_size": 9_999, "num_processes": 2, "n_rows": None},
                marks=skip_multiprocessing,
            ),
            # The last chunk has 1 row, fewer than the number of processes
            pytest.param(
                {"chunk_size": 1_000, "num_processes": 3, "n_rows": 2_001},
                marks=skip_multiprocessing,
            ),
            # chunk_size=-1 reads the whole file into memory and writes it at once
            {"chunk_size": -1, "num_processes": 1, "n_rows": None},
            {"chunk_size": -1, "num_processes": 1, "n_rows": 2_001},
        ],
        ids=["single_process", "multiprocessing", "multiprocessing_n_rows", "in_memory", "in_memory_n_rows"],
    )
    def test_stream_to_bronze(
        self,
        sav_test_data: tuple[pl.DataFrame, Path],
        sav_file: Path,
        tmp_path: Path,
        bronze_config: BronzeConfig,
        read_options: dict,
    ) -> None:
        """Test stream_to_bronze function."""
        expected_data = sav_test_data

        # The null_col is completely missing in the underlying .sav file, and
        # read as pl.Null column
        expected_data = expected_data.with_columns(pl.lit(None).alias("null_col"))
        expected_data.columns = [col.upper() for col in expected_data.columns]
        file_path_out = tmp_path / self.file_out
        for option in ["chunk_size", "num_processes"]:
            setattr(bronze_config, option, read_options.get(option))

        stream_to_bronze(sav_file, file_path_out, bronze_config, n_rows=read_options["n_rows"])
        if read_options["n_rows"]:
            expected_data = expected_data.head(read_options["n_rows"])

        result = pl.read_parquet(file_path_out)
        (
            assert_frame_equal(
                expected_data,
                result,
            ),
            "Original data is not equal the processed data.",
        )

    @pytest.mark.usefixtures("metadata_db")
    @pytest.mark.usefixtures("sav_test_data")
    def test_write_column_metadata_to_db(self, sav_file: Path, db_file: Path) -> None:
        """Test that .sav file metadata are correctly written to the database."""
        write_column_metadata_to_db(db_file, source_path=sav_file.parent, source_filename=sav_file.name)

        with duckdb.connect(db_file) as con:
            data = con.sql("SELECT variable, original_variable, description from sav_meta").fetchall()
            value_labels = con.sql("SELECT original_variable, value_labels from sav_meta").fetchall()

        assert len(data) == len(self.sav_column_labels), "Incorrect number of variables recorded."

        expected_data = []
        for column_name, label in self.sav_column_labels.items():
            column_name_upper = column_name.upper()
            expected_data.append((column_name_upper, column_name, label))

        assert data == expected_data, "Variable name and description incorrectly recorded."

        for column_name, labels in value_labels:
            exp_labels = self.variable_value_labels.get(column_name, None)
            if not exp_labels:
                assert labels is None, "value label not None"
                continue

            # reading JSON from duckdb returns a dict[str, str]
            # so need to update the expectation here
            expected_labels = {}
            for value, label in exp_labels.items():
                expected_labels[str(value)] = label
            assert expected_labels == json.loads(labels), "value label incorrectly recorded."

    @pytest.mark.usefixtures("metadata_db")
    @pytest.mark.usefixtures("sav_test_data")
    @mock.patch("data_pipeline.bronze.stream_to_bronze")
    @mock.patch("data_pipeline.bronze.write_column_metadata_to_db")
    def test_ingest_source(
        self,
        mock_write_column_metadata_to_db: mock.Mock,
        mock_stream_to_bronze: mock.Mock,
        bronze_config: BronzeConfig,
        db_file: Path,
        tmp_path: Path,
    ) -> None:
        """Integration test for ingest_source function."""
        dest_file = tmp_path / self.file_out
        source_manifest = SourceManifest(db_file=db_file)
        ingest_source(
            source_manifest=source_manifest,
            source_path=tmp_path,
            config=bronze_config,
            source_filename=self.file_in,
            dest_file=dest_file,
        )

        source_manifest = SourceManifest(db_file=db_file)
        lookup = {"source_path": tmp_path, "source_filename": self.file_in}
        file_meta_record = FileMetaRecord.from_table(table=source_manifest, lookup=lookup)

        assert file_meta_record.bronze_path == dest_file, "Bronze path not recorded."
        assert file_meta_record.file_size > self.size_file_in, "File size not updated."
        assert file_meta_record.version is None, "version modified when it should not."
        assert file_meta_record.ref_period is None, "ref period modified when it should not."
        mock_stream_to_bronze.assert_called_once_with(tmp_path / self.file_in, dest_file, bronze_config)
        mock_write_column_metadata_to_db.assert_called_once_with(db_file, tmp_path, self.file_in)

    @pytest.mark.usefixtures("metadata_db")
    @mock.patch("data_pipeline.bronze.stream_to_bronze")
    # We don't mock write_column_metadata_to_db because that is where replacement is done
    def test_ingest_source_twice(  # noqa: PLR0913, PLR0917
        self,
        mock_stream_to_bronze: mock.Mock,
        sav_test_data: pl.DataFrame,
        sav_file: Path,
        bronze_config: BronzeConfig,
        db_file: Path,
        tmp_path: Path,
    ) -> None:
        """Ingesting a file again replaces its column metadata and updates the manifest."""
        source_manifest = SourceManifest(db_file=db_file)
        lookup = {"source_path": tmp_path, "source_filename": self.file_in}
        ingest_args = {
            "source_manifest": source_manifest,
            "source_path": tmp_path,
            "source_filename": self.file_in,
            "dest_file": tmp_path / self.file_out,
            "config": bronze_config,
        }
        ingest_source(**ingest_args)
        first_ingest = FileMetaRecord.from_table(lookup=lookup, table=source_manifest)

        # The same file is delivered again, with fewer columns
        pyreadstat.write_sav(sav_test_data.select("person_id", "wage"), str(sav_file))
        ingest_source(**ingest_args)
        second_ingest = FileMetaRecord.from_table(lookup=lookup, table=source_manifest)

        with duckdb.connect(db_file, read_only=True) as con:
            variables = con.execute(
                "SELECT variable FROM sav_meta WHERE source_filename = ? ORDER BY variable",
                [str(self.file_in)],
            ).fetchall()

        assert variables == [("PERSON_ID",), ("WAGE",)], "Column metadata of the old file not replaced."
        assert second_ingest.ingested_at > first_ingest.ingested_at, "Manifest not updated on the second run."
        assert second_ingest.file_size < first_ingest.file_size, "File size not updated on the second run."
        assert mock_stream_to_bronze.call_count == 2  # noqa: PLR2004


class TestBuild(TestData):
    """Test bronze build."""

    @pytest.fixture
    def metadata_db(self, tmp_path: Path, db_file: Path):
        """Database with file metadata."""
        file_record1 = FileMetaRecord(
            source_path=tmp_path,
            source_filename=Path("SPOLISBUS2020.sav"),
            read_access=True,
            last_modified=datetime(2025, 4, 25, tzinfo=UTC),
            file_size=10.34,
            ref_period=datetime(2020, 1, 1, tzinfo=UTC),
            version=3,
            filename_pattern_recognized=True,
        )
        file_record2 = FileMetaRecord(
            source_path=tmp_path,
            source_filename=Path("SPOLISBUS2021.sav"),
            read_access=True,
            last_modified=datetime(2025, 6, 25, tzinfo=UTC),
            file_size=10.35,
            ref_period=datetime(2021, 1, 1, tzinfo=UTC),
            version=2,
            filename_pattern_recognized=True,
        )
        file_record3 = FileMetaRecord(
            source_path=tmp_path,
            source_filename=Path("SPOLISBUS2022.sav"),
            read_access=True,
            last_modified=datetime(2023, 9, 1, tzinfo=UTC),
            file_size=10.8,
            ref_period=datetime(2022, 1, 1, tzinfo=UTC),
            version=2,
            filename_pattern_recognized=True,
        )

        table = SourceManifest(db_file=db_file)
        table.create_from_record(file_record1)
        table.insert_many([file_record1, file_record2, file_record3])

    @pytest.mark.usefixtures("metadata_db")
    @mock.patch("data_pipeline.bronze.ingest_source")
    def test_build(self, mock_ingest_source: mock.Mock, db_file: Path, tmp_path: Path):
        """Test bronze build."""
        dest_dir = tmp_path / "processed"
        config = BronzeConfig(source_filename_contains="SPOLIS", source_path_glob="", start_year=2020, end_year=2021)
        build(db_file, config, dest_dir)

        expected_calls = 2
        assert mock_ingest_source.call_count == expected_calls, "Ingest source not called as expected."

    # AI-generated (Kimi K3)
    @pytest.mark.usefixtures("metadata_db")
    @mock.patch("data_pipeline.bronze.ingest_source")
    def test_build_source_path_glob_matches_multiple_datasets(
        self, mock_ingest_source: mock.Mock, db_file: Path, tmp_path: Path
    ):
        """Test that source path globbing selects all matching reference years."""
        path_glob = f"*{tmp_path.stem}"
        config = BronzeConfig(
            source_filename_contains="SPOLIS", source_path_glob=path_glob, start_year=2020, end_year=2021
        )
        build(db_file, config, tmp_path / "processed")

        expected_calls = 2  # called for 2020 and 2021
        assert mock_ingest_source.call_count == expected_calls, "Source path glob did not match as expected."

    # AI-generated (Kimi K3)
    @mock.patch("data_pipeline.bronze.ingest_source")
    def test_build_filters_source_path_with_glob(self, mock_ingest_source: mock.Mock, db_file: Path, tmp_path: Path):
        """Test that source path globbing excludes partial directory name matches."""
        matching_path = tmp_path / "SPOLIS"
        records = [
            FileMetaRecord(
                source_path=tmp_path / directory,
                source_filename=Path(f"{directory}BUS2020.sav"),
                read_access=True,
                last_modified=datetime(2025, 4, 25, tzinfo=UTC),
                file_size=10.34,
                ref_period=datetime(2020, 1, 1, tzinfo=UTC),
                version=3,
                filename_pattern_recognized=True,
            )
            for directory in ("SPOLIS", "NIETSPOLIS")
        ]
        source_manifest = SourceManifest(db_file=db_file)
        source_manifest.create_from_record(records[0])
        source_manifest.insert_many(records)

        path_glob = r"**\\SPOLIS" if sys.platform == "win32" else "**/SPOLIS"
        config = BronzeConfig(source_filename_contains="", source_path_glob=path_glob, start_year=2020, end_year=2020)
        build(db_file, config, tmp_path / "processed")

        ingested_paths = [call.args[1] for call in mock_ingest_source.call_args_list]
        assert ingested_paths == [matching_path], "Source path glob did not exclude NIETSPOLIS."

    # AI-generated (Claude Opus 5.5)
    @staticmethod
    def _make_manifest(db_file: Path, files: list[tuple[Path, str, datetime | None, int | None]]) -> None:
        """Create a manifest with the given source path, file name, reference period and version."""
        records = [
            FileMetaRecord(
                source_path=source_path,
                source_filename=Path(source_filename),
                read_access=True,
                last_modified=datetime(2025, 4, 25, tzinfo=UTC),
                file_size=1.0,
                ref_period=ref_period,
                version=version,
                filename_pattern_recognized=ref_period is not None,
            )
            for source_path, source_filename, ref_period, version in files
        ]
        source_manifest = SourceManifest(db_file=db_file)
        source_manifest.create_from_record(records[0])
        source_manifest.insert_many(records)

    # AI-generated (Claude Opus 5.5)
    @mock.patch("data_pipeline.bronze.ingest_source")
    def test_build_keeps_every_dataset_in_a_folder(self, mock_ingest_source: mock.Mock, db_file: Path, tmp_path: Path):
        """Test that datasets sharing a folder and year are all ingested, each in its latest version."""
        year = datetime(2024, 1, 1, tzinfo=UTC)
        self._make_manifest(
            db_file,
            [
                (tmp_path / "NCOV8", "NCOVO2024DEF.sav", year, None),
                (tmp_path / "NCOV8", "NCOMBO2024DEF.sav", year, None),
                (tmp_path / "INPATAB", "INPA2024TABV1.sav", year, 1),
                (tmp_path / "INPATAB", "INPA2024TABV2.sav", year, 2),
                (tmp_path / "INPATAB", "INPAEXTRA2024TABV1.sav", year, 1),
            ],
        )
        config = BronzeConfig(source_filename_contains="", source_path_glob="", start_year=2024, end_year=2024)
        build(db_file, config, tmp_path / "processed")

        ingested = {call.args[2].name for call in mock_ingest_source.call_args_list}
        assert ingested == {"NCOVO2024DEF.sav", "NCOMBO2024DEF.sav", "INPA2024TABV2.sav", "INPAEXTRA2024TABV1.sav"}

    # AI-generated (Claude Opus 5.5)
    @pytest.mark.parametrize(
        ("include_undated", "expected"),
        [
            (False, {"NCOVO2024DEF.sav"}),
            (True, {"NCOVO2024DEF.sav", "NCOACHTERGRONDSTABIEL.sav"}),
        ],
    )
    @mock.patch("data_pipeline.bronze.ingest_source")
    def test_build_include_undated(
        self, mock_ingest_source: mock.Mock, db_file: Path, tmp_path: Path, include_undated: bool, expected: set[str]
    ):
        """Test that files without a reference period are ingested only on request."""
        self._make_manifest(
            db_file,
            [
                (tmp_path / "NCOV8", "NCOVO2024DEF.sav", datetime(2024, 1, 1, tzinfo=UTC), None),
                (tmp_path / "NCOV8", "NCOVO2023DEF.sav", datetime(2023, 1, 1, tzinfo=UTC), None),
                (tmp_path / "NCOV8", "NCOACHTERGRONDSTABIEL.sav", None, None),
            ],
        )
        config = BronzeConfig(
            source_filename_contains="",
            source_path_glob="",
            start_year=2024,
            end_year=2024,
            include_undated=include_undated,
        )
        build(db_file, config, tmp_path / "processed")

        ingested = {call.args[2].name for call in mock_ingest_source.call_args_list}
        assert ingested == expected


# AI-generated (Claude Opus 5.5)
class TestSelectLatestVersions:
    """Test the selection of the latest version of each dataset."""

    def test_versions_and_periods(self):
        """Keep the highest version per folder, dataset and reference period, in order of appearance."""
        y2023, y2024 = datetime(2023, 1, 1, tzinfo=UTC), datetime(2024, 1, 1, tzinfo=UTC)
        files = [
            ("G:/SECM", "120918 SECMBUS 2011V1.sav", y2023, 1),
            ("G:/SECM", "131209 SECMBUS 2011V2.sav", y2023, 2),
            ("G:/INPA", "INPA2024TABV2.sav", y2024, 2),
            ("G:/INPA", "INPA2024TABV1.sav", y2024, 1),
            ("G:/INPA", "INPA2023TABV1.sav", y2023, 1),
            ("G:/OTHER", "INPA2024TABV1.sav", y2024, 1),
        ]
        assert select_latest_versions(files) == [
            ("G:/SECM", "131209 SECMBUS 2011V2.sav"),
            ("G:/INPA", "INPA2024TABV2.sav"),
            ("G:/INPA", "INPA2023TABV1.sav"),
            ("G:/OTHER", "INPA2024TABV1.sav"),
        ]

    def test_version_ranks_above_no_version(self):
        """A file without a version ranks below any version of the same dataset."""
        files = [("G:/X", "X2015V1.sav", None, 1), ("G:/X", "X2015.sav", None, None)]
        assert select_latest_versions(files) == [("G:/X", "X2015V1.sav")]

    def test_same_rank_keeps_first_and_warns(self, caplog: pytest.LogCaptureFixture):
        """Of two files with the same rank, keep the first and warn."""
        files = [("G:/X", "X2015V1.sav", None, 1), ("G:/X", "x2015v1.SAV", None, 1)]
        assert select_latest_versions(files) == [("G:/X", "X2015V1.sav")]
        assert "same version" in caplog.text

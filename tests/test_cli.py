import subprocess
import sys
from pathlib import Path
from unittest.mock import patch
import polars as pl
import pyreadstat
import pytest
from polars.testing import assert_frame_equal
import data_pipeline.cli
from data_pipeline.bronze import DEFAULT_CHUNKSIZE
from data_pipeline.bronze import BronzeConfig


@pytest.mark.parametrize(
    "lens_command",
    [["lens", "--help"], ["lens", "init", "--help"], ["lens", "build", "bronze", "--help"]],
    ids=["base", "init", "build"],
)
def test_cli_can_be_called(lens_command: list[str]) -> None:
    """Test that --help works for the main and for subcommands."""
    result = subprocess.run(lens_command, check=True)  # noqa: S603
    assert result.returncode == 0


@pytest.mark.parametrize(
    ("exclude_dir", "expected_arg"),
    [
        ([], None),
        (["--exclude_dir", "string1", "string2"], ["string1", "string2"]),
    ],
    ids=["no_exclude_dir", "two_exclude_dir"],
)
def test_cli_init(exclude_dir: list, expected_arg: list | None, monkeypatch: pytest.MonkeyPatch):
    """Test that init calls run_init."""
    base_cmd = ["lens", "init", "--root", "/path/to/data/root/", "--db_file", "/path/to/db.db"]
    cli_cmd = base_cmd + exclude_dir
    monkeypatch.setattr(sys, "argv", cli_cmd)
    with patch("data_pipeline.cli.run_init") as init_patch:
        data_pipeline.cli.cli_main()
        init_patch.assert_called_once_with(Path("/path/to/data/root"), Path("/path/to/db.db"), expected_arg)


@pytest.mark.parametrize(
    ("chunk_size", "expected_chunk_size"),
    [([], DEFAULT_CHUNKSIZE), (["--chunk_size", "1_000_000"], 1_000_000)],
    ids=["default_chunk_size", "custom_chunk_size"],
)
@pytest.mark.parametrize(
    ("num_processes", "expected_num_processes"),
    [([], 1), (["--num_processes", "4"], 4)],
    ids=["default_num_processes", "four_processes"],
)
def test_cli_build(
    num_processes: list[str],
    expected_num_processes: int,
    chunk_size: list[str],
    expected_chunk_size: int,
    monkeypatch: pytest.MonkeyPatch,
):
    """Test that build bronze calls build_bronze with the right config."""
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lens",
            "build",
            "bronze",
            "--db_file",
            "/path/to/db.db",
            "--ref_period",
            "2020",
            "2021",
            "--source_filename_contains",
            "SPOLIS",
            "--source_path_glob",
            "*/raw/*",
            "--dest_dir",
            "path/to/processed/data",
            *chunk_size,
            *num_processes,
        ],
    )
    with patch("data_pipeline.cli.build_bronze") as build_bronze_patch:
        data_pipeline.cli.cli_main()
        config = BronzeConfig(
            start_year=2020,
            end_year=2021,
            source_filename_contains="SPOLIS",
            source_path_glob="*/raw/*",
            chunk_size=expected_chunk_size,
            num_processes=expected_num_processes,
        )
        build_bronze_patch.assert_called_once_with(
            Path("/path/to/db.db"),
            config,
            Path("path/to/processed/data"),
        )


def test_cli_init_and_build_bronze(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run init and build bronze from the CLI, without mocks and with the default options."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    data = pl.DataFrame({"RINPERSOON": ["000000001", "000000002", "000000003"], "INCOME": [1.0, 2.0, 3.0]})
    pyreadstat.write_sav(data, raw_dir / "INPA2020TABV1.sav")
    db_file = tmp_path / "lens.duckdb"
    dest_dir = tmp_path / "bronze"

    monkeypatch.setattr(sys, "argv", ["lens", "init", "--root", str(raw_dir), "--db_file", str(db_file)])
    data_pipeline.cli.cli_main()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lens",
            "build",
            "bronze",
            "--db_file",
            str(db_file),
            "--ref_period",
            "2020",
            "2020",
            "--dest_dir",
            str(dest_dir),
        ],
    )
    data_pipeline.cli.cli_main()

    assert_frame_equal(pl.read_parquet(dest_dir / "INPA2020TABV1.parquet"), data)

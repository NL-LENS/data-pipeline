"""CLI for data pipeline."""

import argparse
import importlib.metadata
import logging
from pathlib import Path
from data_pipeline.bronze import DEFAULT_CHUNKSIZE
from data_pipeline.bronze import BronzeConfig
from data_pipeline.bronze import build as build_bronze
from data_pipeline.metadata import run_init

version_string = importlib.metadata.version("data_pipeline")


def cli_main() -> None:
    """CLI function for running data pipeline."""
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command")
    parser.add_argument("--version", action="version", version=f"%(prog)s {version_string}")

    init_parser = subparsers.add_parser("init")
    init_parser.add_argument("--root", type=Path, help="Data root directory.")
    init_parser.add_argument("--db_file", type=Path, help="Path to the database file to be created.")
    init_parser.add_argument(
        "--exclude_dir", nargs="*", help="Exclude directories whose names contain any of the provided strings here."
    )

    build_parser = subparsers.add_parser("build")
    build_parser.add_argument("color", choices=["bronze"], type=str, help="Which color layer to build")
    build_parser.add_argument("--db_file", type=Path, help="Path to the database file with metadata.")
    build_parser.add_argument(
        "--source_filename_contains", type=str, help="Filters source_filename on matching substrings", default=""
    )
    build_parser.add_argument(
        "--source_path_glob",
        type=str,
        help="Glob for filtering source_path; an empty string matches all paths",
        default="",
    )
    build_parser.add_argument(
        "--ref_period", nargs=2, help="Start and end year (both included) of reference to process."
    )
    build_parser.add_argument("--dest_dir", type=Path, help="Path to the processed bronze data.")
    build_parser.add_argument(
        "--chunk_size",
        type=int,
        help="Number of rows to process per chunk (default: %(default)s).",
        default=DEFAULT_CHUNKSIZE,
    )
    build_parser.add_argument(
        "--num_processes", type=int, help="Number of processes for reading each chunk.", default=1
    )
    build_parser.add_argument(
        "--include_undated",
        action="store_true",
        help="Also process files without a reference period, such as files whose name has no year.",
    )

    all_subparsers = [init_parser, build_parser]
    for p in all_subparsers:
        p.add_argument(
            "-v", dest="verbose", action="count", default=0, help="Set verbosity: -v for INFO, -vv for DEBUG"
        )

    args = parser.parse_args()

    log_level = 10 * (2 - args.verbose)  # logging.INFO = 20, logging.DEBUG = 10
    logging.basicConfig(level=log_level)

    match args.command:
        case "init":
            run_init(args.root, args.db_file, args.exclude_dir)
        case "build":
            if args.color == "bronze":
                start_year = int(min(args.ref_period))
                end_year = int(max(args.ref_period))
                config = BronzeConfig(
                    source_filename_contains=args.source_filename_contains,
                    source_path_glob=args.source_path_glob,
                    start_year=start_year,
                    end_year=end_year,
                    chunk_size=args.chunk_size,
                    num_processes=args.num_processes,
                    include_undated=args.include_undated,
                )
                build_bronze(args.db_file, config, args.dest_dir)
            else:
                raise NotImplementedError

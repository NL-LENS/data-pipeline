import argparse
import logging
from pathlib import Path
import duckdb
from silver_configurations import event_dict
from silver_configurations import filename_patterns
from tqdm import tqdm
from data_pipeline.schemas import SourceManifest
from data_pipeline.silver import convert_to_silver
from data_pipeline.utils import quote_identifier

logging.basicConfig(level=logging.DEBUG)

DATA_URL = Path("H:/LENS/data")
start_year = 2010
end_year = 2026


def main() -> None:
    """Process silver files."""
    db_file = DATA_URL / "lens.duckdb"
    silver_dir = DATA_URL / "silver"

    source_manifest = SourceManifest(db_file)

    parser = argparse.ArgumentParser(description="build silver event files")
    parser.add_argument(
        "--event", nargs="+", choices=event_dict, metavar="EVENT", help="Events to build. Defaults to all events."
    )
    args = parser.parse_args()
    selected_events = args.event or list(event_dict)

    with duckdb.connect(db_file, read_only=True) as con:
        con.sql("SET TIMEZONE='UTC'")
        for event in selected_events:
            design, config = event_dict[event]
            design_regex_param = f"%{design}%"
            # AI-edited (Claude Opus 5.5): filename pattern, for folders with more than one dataset
            filename_pattern_param = filename_patterns.get(event, ".*")
            start_year_param = f"{start_year}-01-01"
            end_year_param = f"{end_year}-12-31"

            # ruff: disable[S608]
            sql = f"""
                SELECT source_path, source_filename, ref_period
                FROM {quote_identifier(source_manifest.table_name)}
                WHERE
                    ingested_at IS NOT NULL
                    AND source_path LIKE ?
                    AND regexp_full_match(source_filename, ?)
                    AND ref_period BETWEEN ? AND ?
            """
            # ruff: enable[S608]
            params = (design_regex_param, filename_pattern_param, start_year_param, end_year_param)

            datasets_to_process = con.execute(sql, params).fetchall()
            for source_path, source_filename, ref_period in tqdm(datasets_to_process, desc=f"Creating {event}"):
                year = ref_period.year
                dest_path = silver_dir / event / f"{year}.parquet"
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                _ = convert_to_silver(
                    source_manifest=source_manifest,
                    source_path=Path(source_path),
                    source_filename=Path(source_filename),
                    dest_path=dest_path,
                    config=config,
                )


if __name__ == "__main__":
    main()

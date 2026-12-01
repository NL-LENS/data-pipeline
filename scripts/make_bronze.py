from pathlib import Path
from typing import Any
import yaml
from data_pipeline.bronze import BronzeConfig
from data_pipeline.bronze import build

base_url = Path("H:/LENS/data/")
bronze_url = base_url / "bronze"
db_file = base_url / "lens.duckdb"

bronze_url.mkdir(parents=True, exist_ok=True)


def load_config() -> dict[str, Any]:
    """Load a silver configuration file."""
    config_file = "configs/silver_config.yaml"
    with Path(config_file).open("r") as stream:
        return yaml.safe_load(stream)


def extract_variables(config_dict: dict[str, Any]) -> list[str]:
    """Extract variables declared in a config."""
    out = []
    out += config_dict["PRIMARY_IDS"]
    out += config_dict["SECONDARY_IDS"]
    out += config_dict["TIME_VARIABLES"]

    return out


def process_event_files(silver_config: dict[str, Any]) -> None:
    """Process files that record events not in a single file."""
    event_files = [
        "HOOGSTEOPLTAB",
        "INHATAB",
        "GABHUISHOUDENSBUS",
        "GBAPERSOONTAB",
        "INPATAB",
        "VEHTAB",
        "EIGENDOMTAB",
        "GBASCHEIDINGENMASSATAB",
        "SPOLISBUS",
    ]
    # TODO: check why this is not detected - reference period?
    todo_even_files = [  # noqa: F841
        "SECMBUS",
    ]

    start_year = 2010
    end_year = 2014

    for event in event_files:
        keep_vars = extract_variables(silver_config[event])
        config = BronzeConfig(
            source_filename_regex="",
            source_path_regex=event,
            start_year=start_year,
            end_year=end_year,
            keep_vars=keep_vars,
            chunk_size=500_000,
        )
        event_url = bronze_url / f"{event}"
        build(db_file, config, event_url)


def process_longitudinal_events(silver_config: dict[str, Any]) -> None:
    """Process longitudinal event files."""
    longitudinal_events = {
        "GBAADRESOBJECTBUS": 2025,
        "VSLGWBTAB": 2025,
        "KINDOUDERTAB": 2025,
        "GBAVERBINTENISPARTNERBUS": 2025,
    }

    todo_events = {  # noqa: F841
        "GBAOVERLIJDENTAB": 2026  # TODO: does not have a reference preiod. title: VRLGBAOVERLIJDENTABV2026091.sav
    }

    for event, ref_year in longitudinal_events.items():
        keep_vars = extract_variables(silver_config[event])
        config = BronzeConfig(
            source_filename_regex="",
            source_path_regex=event,
            start_year=ref_year,
            end_year=ref_year,
            keep_vars=keep_vars,
            chunk_size=500_000,
        )

        event_url = bronze_url / f"{event}"

        build(db_file, config, event_url)


def main() -> None:
    """Process bronze files."""
    silver_config = load_config()
    silver_datasets = silver_config["datasets"]

    process_event_files(silver_config=silver_datasets)
    process_longitudinal_events(silver_config=silver_datasets)


if __name__ == "__main__":
    main()

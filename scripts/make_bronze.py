from pathlib import Path
from typing import Any
import yaml
from data_pipeline.bronze import BronzeConfig
from data_pipeline.bronze import build

YEARLY_FILES = {
    "HOOGSTEOPLTAB": "**\\\\HOOGSTEOPLTAB",
    "INHATAB": "**\\\\INHATAB",
    "GBAPERSOONTAB": "**\\\\GBAPERSOONTAB\\\\**",
    "INPATAB": "**\\\\INPATAB",
    "VEHTAB": "**\\\\VEHTAB",
    "EIGENDOMTAB": "**\\\\EIGENDOMTAB",
    "GBASCHEIDINGENMASSATAB": "**\\\\GBASCHEIDINGENMASSTAB\\\\**",
    "SPOLISBUS": "**\\\\SPOLISBUS",
}

# TODO: check latest years
CUMULATIVE_FILES = {
    "VRLGBAPERSOONTAB": 2026,
    "GBAADRESOBJECTBUS": 2025,
    "VSLGWBTAB": 2026,
    "KINDOUDERTAB": 2025,
    "GBAVERBINTENISPARTNERBUS": 2025,
    "GBAHUISHOUDENSBUS": 2025,
    "VRLGBAOVERLIJDENTAB": 2026,
    "SECMBUS": 2024,
}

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


def process_yearly_files(silver_config: dict[str, Any]) -> None:
    """Process yearly files."""
    start_year = 2010
    end_year = 2014

    big_files = ["SPOLISBUS"]

    for event, path_glob in YEARLY_FILES.items():
        if event in big_files:
            keep_vars = extract_variables(silver_config[event])
            chunk_size = -1
        else:
            keep_vars = None
            chunk_size = 1_000_000

        config = BronzeConfig(
            source_filename_contains="",
            source_path_glob=path_glob,
            start_year=start_year,
            end_year=end_year,
            keep_vars=keep_vars,
            chunk_size=chunk_size,
        )
        event_url = bronze_url / f"{event}"
        build(db_file, config, event_url)


def process_cumulative_files(silver_config: dict[str, Any]) -> None:
    """Process longitudinal event files."""
    for event, ref_year in CUMULATIVE_FILES.items():
        big_files: list[str] = []

        if event in big_files:
            keep_vars = extract_variables(silver_config[event])
            chunk_size = -1
        else:
            keep_vars = None
            chunk_size = 1_000_000

        config = BronzeConfig(
            source_filename_contains="",
            source_path_glob=f"**\\\\{event}",
            start_year=ref_year,
            end_year=ref_year,
            keep_vars=keep_vars,
            chunk_size=chunk_size,
        )

        event_url = bronze_url / f"{event}"
        build(db_file, config, event_url)


def main() -> None:
    """Process bronze files."""
    silver_config = load_config()
    silver_datasets = silver_config["datasets"]

    process_yearly_files(silver_config=silver_datasets)
    process_cumulative_files(silver_config=silver_datasets)


if __name__ == "__main__":
    main()

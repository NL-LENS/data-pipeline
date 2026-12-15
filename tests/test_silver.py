from collections.abc import Callable
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from pathlib import Path
from typing import ClassVar
import duckdb
import duckdb.sqltypes
import numpy as np
import polars as pl
import polars.testing
import pyreadstat
import pytest
from _duckdb import DuckDBPyConnection
from duckdb.sqltypes import DATE
from duckdb.sqltypes import VARCHAR
from data_pipeline import silver_schema
from data_pipeline.bronze import BronzeConfig
from data_pipeline.bronze import ingest_source
from data_pipeline.column_cleaner import ColumnType
from data_pipeline.metadata import run_init
from data_pipeline.schemas import FileMetaRecord
from data_pipeline.schemas import SavColumnMeta
from data_pipeline.schemas import SavMetaTable
from data_pipeline.schemas import SourceManifest
from data_pipeline.silver import SilverConfig
from data_pipeline.silver import clean_key_columns
from data_pipeline.silver import clean_note_columns
from data_pipeline.silver import convert_to_silver
from data_pipeline.silver import make_event_table
from .conftest import TestData
from .conftest import make_column_meta


def get_struct_fields_and_types(
    rel: duckdb.DuckDBPyRelation, column: str
) -> tuple[list[str], list[duckdb.sqltypes.DuckDBPyType | int | list[str]]]:
    """Get the fields and types from a struct column in a DuckDBPyRelation."""
    fields_and_types = rel.select(column).types[0].children
    fields = [x[0] for x in fields_and_types]
    types = [x[1] for x in fields_and_types]
    return fields, types


config_with_existing_time_col = SilverConfig(
    primary_key={"person": "RINPERSOON"},
    event_name="income",
    filter_col={"RINPERSOONS": "R"},
    date_cols=["TIME1", "TIME2"],
    drop_cols=["IRRELEVANT_ID"],
    event_date_col="TIME1",
)


config_without_existing_time_col = SilverConfig(
    primary_key={"person": "RINPERSOON"},
    event_name="income",
    filter_col={"RINPERSOONS": "R"},
    drop_cols=["IRRELEVANT_ID"],
    apply_event_date="01-01",
)


config_with_composite_primary_key = SilverConfig(
    primary_key={"person": ["RINPERSOON", "RINPERSOONS"]},
    event_name="income",
    date_cols=["TIME1", "TIME2"],
    drop_cols=["IRRELEVANT_ID"],
    event_date_col="TIME1",
)


# the following writes IRRELEVANT_ID and TIME2 to NOTE; just for testing
# TODO: this test should be refactored eventually
config_without_dropping_cols = SilverConfig(
    primary_key={"person": ["RINPERSOON", "RINPERSOONS"]},
    event_name="income",
    date_cols=["TIME1"],
    event_date_col="TIME1",
)


# AI-generated (Claude Opus 5.5)
config_with_string_primary_key = SilverConfig(
    primary_key={"person": "ALNUM_ID"},
    event_name="income",
    filter_col={"RINPERSOONS": "R"},
    drop_cols=["IRRELEVANT_ID", "RINPERSOON"],
    apply_event_date="01-01",
)


# AI-generated (Claude Opus 5.5)
config_with_string_secondary_key = SilverConfig(
    primary_key={"person": "RINPERSOON"},
    event_name="income",
    filter_col={"RINPERSOONS": "R"},
    secondary_keys={"school": "ALNUM_ID"},
    drop_cols=["IRRELEVANT_ID"],
    apply_event_date="01-01",
)


# AI-edited (Claude Opus 5.5): expected_relations_type, and the cases with string keys
@pytest.mark.parametrize(
    ("config", "expected_primary_key_type", "expected_relations_type"),
    [
        (config_with_existing_time_col, "bigint", "integer"),
        (config_without_existing_time_col, "bigint", "integer"),
        (
            config_with_composite_primary_key,
            "struct",
            "integer",
        ),
        (
            config_without_dropping_cols,
            "struct",
            "integer",
        ),
        (config_with_string_primary_key, "varchar", "integer"),
        (config_with_string_secondary_key, "bigint", "struct"),
    ],
    ids=[
        "use_existing_time_col",
        "make_new_time_col",
        "primary_key_with_enum",
        "no_columns_to_drop",
        "string_primary_key",
        "string_secondary_key",
    ],
)
class TestSilver(TestData):
    """Class for testing bronze->silver conversion."""

    bronze_ref_year: int = 2024

    # AI-generated (Claude Opus 5.5): the declarations below describe the bronze data that
    # create_bronze_data makes, so that test_convert_to_silver needs no column names of its own.
    # Markers for missing values, by key column
    key_missing_markers: ClassVar[dict[str, tuple[str, ...]]] = {
        "RINPERSOON": ("", "   ", "-", "ONBEKEND", "999999999"),
        "ALNUM_ID": ("", "-", "99999999"),
    }
    # DuckDB type of the key columns in silver
    key_types: ClassVar[dict[str, str]] = {
        "RINPERSOON": "BIGINT",
        "RINPERSOONS": "ENUM('R', 'not_R')",
        "ALNUM_ID": str(VARCHAR),
    }
    # Attributes with non-numeric strings, which are kept as VARCHAR in NOTE
    string_attributes: ClassVar[frozenset[str]] = frozenset({"ALNUM_ID"})
    # Checks of the fraction of NULLs in NOTE attributes, given the missing values injected in bronze
    note_null_frac_checks: ClassVar[dict[str, Callable[[float], bool]]] = {
        "CONTINUOUS_ATTR1": lambda x: x > 0,
        "CONTINUOUS_ATTR2": lambda x: x > 0,
        "CONTINUOUS_ATTR3_NO_MISSING": lambda x: x == 0,
        "ORDINAL_ATTR_AS_STR_W_EMPTY": lambda x: x > 0,
        "ORDINAL_ATTR_AS_STR": lambda x: x == 0,
        "NULL_COL": lambda x: x == 1,
    }

    @pytest.fixture
    def input_paths(self, tmp_path: Path) -> dict[str, Path]:
        """Create dictionary with paths, used as inputs for tests."""
        return {
            "source_path": Path("/path/to/raw/data"),
            "source_filename": Path("raw_file.sav"),
            "bronze_file": tmp_path / "bronze.parquet",
        }

    # AI-edited (Claude Opus 5.5): ALNUM_ID column, markers for missing keys, and the type of validity_mask
    def create_bronze_data(self, input_paths: dict[str, Path], config: SilverConfig) -> None:
        """Bronze data used is input for silver.

        Arguments
        ---------
        input_paths:
            Input paths for bronze data; normally the `input_paths` fixture.
        config:
            Silver config with information whether the user defines a event time
            column or whether it's taken from the bronze data.
        """
        data_dict = {
            "RINPERSOON": self.make_identifiers(),
            "RINPERSOONS": self.make_categorical(["R"], [1]),
            "IRRELEVANT_ID": self.make_identifiers(),
            "ALNUM_ID": self.make_alphanumeric_identifiers(),
            "CONTINUOUS_ATTR1": self.make_continuous(),
            "CONTINUOUS_ATTR2": self.make_continuous(),
            "CAT_ATTR1": self.make_categorical(["a", "b", "c", "missing"], [0.1, 0.6, 0.2, 0.1]),
            "CAT_ATTR2": self.make_categorical(["x", "y", "missing"], [0.2, 0.75, 0.05]),
            "CONTINUOUS_ATTR3_NO_MISSING": self.make_continuous(),
            # for instance: "financial independence"
            "ORDINAL_ATTR_AS_STR": self.make_categorical(list(range(10))).astype(str),
            "ORDINAL_ATTR_AS_STR_W_EMPTY": self.make_categorical(["1", "2", ""]).astype(str),
            "NULL_COL": self.make_null_col(),
        }

        data_dict["CONTINUOUS_ATTR1"] = self.corrupt(
            x=data_dict["CONTINUOUS_ATTR1"], inject=[99999], size=int(0.02 * self.sample_size)
        )

        data_dict["CONTINUOUS_ATTR2"] = self.corrupt(
            x=data_dict["CONTINUOUS_ATTR2"],
            inject=[99998.0, 99997.0],
            probs=[1 / 3, 2 / 3],
            size=int(0.03 * self.sample_size),
        )

        # missing-key markers: rows are dropped only where the column is the primary key
        for col, markers in self.key_missing_markers.items():
            data_dict[col] = self.corrupt(
                x=data_dict[col],
                inject=list(markers),
                size=int(0.02 * self.sample_size),
                valid=col not in config.bronze_primary_key_columns,
            )

        rinpersoons_valid = "RINPERSOONS" in config.bronze_primary_key_columns
        data_dict["RINPERSOONS"] = self.corrupt(
            x=data_dict["RINPERSOONS"], inject=["not_R"], size=int(0.05 * self.sample_size), valid=rinpersoons_valid
        )

        if config.event_date_col:
            data_dict |= {
                "TIME1": self.random_dates().astype(str),
                "TIME2": self.random_dates().astype(str),
            }

            data_dict["TIME1"] = self.corrupt(
                x=data_dict["TIME1"], inject=["--------"], size=int(0.02 * self.sample_size), valid=False
            )

        data = pl.DataFrame(data_dict)
        data.write_parquet(input_paths["bronze_file"])

    # AI-edited (Claude Opus 5.5): metadata of ALNUM_ID
    @pytest.fixture
    def metadata_db(self, db_file: Path, input_paths: dict[str, Path]) -> None:
        """Metadata corresponding to the bronze data."""
        source_path = input_paths["source_path"]
        source_filename = input_paths["source_filename"]

        file_record = FileMetaRecord(
            source_path=source_path,
            source_filename=source_filename,
            read_access=True,
            last_modified=datetime(2025, 4, 25, tzinfo=UTC),
            file_size=1_000,
            ref_period=datetime(self.bronze_ref_year, 1, 1, tzinfo=UTC),
            version=None,
            bronze_path=input_paths["bronze_file"],
            filename_pattern_recognized=False,
        )
        table = SourceManifest(db_file=db_file)
        table.create_from_record(file_record)
        table.insert(file_record)

        rinpersoon_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="RINPERSOON",
            original_variable="Rinpersoon",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        rinpersoons_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="RINPERSOONS",
            original_variable="Rinpersoons",
            readstat_type="str",
            description="",
            value_labels={"R": "valid", "not_R": "not valid"},
        )

        irrelevant_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="IRRELEVANT_ID",
            original_variable="irrelevant_id",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        alnum_id_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="ALNUM_ID",
            original_variable="alnum_id",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        time1_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="TIME1",
            original_variable="TIME1",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        time2_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="TIME2",
            original_variable="TIME2",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        continuous1_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="CONTINUOUS_ATTR1",
            original_variable="continuous_attr1",
            readstat_type="double",
            description="",
            value_labels={99999: "missing"},
        )

        continuous2_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="CONTINUOUS_ATTR2",
            original_variable="continuous_attr2",
            readstat_type="double",
            description="",
            value_labels={99998: "missing", 99997: "also_missing"},
        )

        continuous3_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="CONTINUOUS_ATTR3_NO_MISSING",
            original_variable="continuous_attr3",
            readstat_type="double",
            description="",
            value_labels=None,
        )

        ordinal_attr_as_str_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="ORDINAL_ATTR_AS_STR",
            original_variable="continuous_attr4",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        ordinal_attr_as_str_w_empty_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="ORDINAL_ATTR_AS_STR_W_EMPTY",
            original_variable="continuous_attr5",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        cat1_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="CAT_ATTR1",
            original_variable="cat_attr1",
            readstat_type="str",
            description="",
            value_labels={"a": "means_a", "b": "means_b", "c": "means_c", "missing": "missing"},
        )

        cat2_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="CAT_ATTR2",
            original_variable="cat_attr2",
            readstat_type="str",
            description="",
            value_labels={"x": "means_x", "y": "means_y", "missing": "missing"},
        )

        null_col_meta = SavColumnMeta(
            source_path=source_path,
            source_filename=source_filename,
            variable="NULL_COL",
            original_variable="null_col",
            readstat_type="str",
            description="",
            value_labels=None,
        )

        table = SavMetaTable(db_file=db_file)
        table.create_from_record(rinpersoon_meta)

        column_list = [
            rinpersoon_meta,
            rinpersoons_meta,
            irrelevant_meta,
            alnum_id_meta,
            time1_meta,
            time2_meta,
            continuous1_meta,
            continuous2_meta,
            cat1_meta,
            cat2_meta,
            continuous3_meta,
            ordinal_attr_as_str_meta,
            ordinal_attr_as_str_w_empty_meta,
            null_col_meta,
        ]
        table.insert_many(column_list)

    # AI-edited (Claude Opus 5.5): expected_relations_type, checks of string and missing values, and column names
    # taken from the config, silver_schema and the declarations of the bronze data
    @pytest.mark.usefixtures("metadata_db")
    def test_convert_to_silver(  # noqa: PLR0913, PLR0917, C901, PLR0915
        # https://github.com/NL-LENS/data-pipeline/issues/133
        self,
        db_con: DuckDBPyConnection,
        db_file: Path,
        input_paths: dict[str, Path],
        tmp_path: Path,
        config: SilverConfig,
        expected_primary_key_type: str,
        expected_relations_type: str,
    ):
        """Test conversion of bronze to silver."""
        self.create_bronze_data(input_paths, config)
        dest_path = tmp_path / "silver.parquet"

        source_manifest = SourceManifest(db_file)

        _ = convert_to_silver(
            source_manifest=source_manifest,
            source_path=input_paths["source_path"],
            source_filename=input_paths["source_filename"],
            dest_path=dest_path,
            config=config,
        )

        rel = db_con.read_parquet(dest_path)
        bronze_df = pl.read_parquet(input_paths["bronze_file"])
        expected_df = bronze_df.filter(self.validity_mask == 1)

        if config.event_date_col:
            event_time = pl.col(config.event_date_col).str.to_date(config.date_col_fmt)
        else:
            event_time = pl.lit(f"{self.bronze_ref_year}-{config.apply_event_date}").str.to_date()
        expected_df = expected_df.with_columns(event_time.alias(silver_schema.TIME_COLUMN))

        # cast the primary key columns to their types in silver, so that the rows sort as in silver
        primary_key_dtype = rel.select(config.silver_primary_key_column).pl().dtypes[0]
        if isinstance(primary_key_dtype, pl.Struct):
            primary_key_dtypes = [field.dtype for field in primary_key_dtype.fields]
        else:
            primary_key_dtypes = [primary_key_dtype]
        expected_df = expected_df.with_columns(
            pl.col(col).cast(dtype)
            for col, dtype in zip(config.bronze_primary_key_columns, primary_key_dtypes, strict=True)
        ).sort(by=[*config.bronze_primary_key_columns, silver_schema.TIME_COLUMN])

        expected_columns = [
            config.silver_primary_key_column,
            silver_schema.EVENT_COLUMN,
            silver_schema.TIME_COLUMN,
            silver_schema.RELATION_COLUMN,
            silver_schema.NOTE_COLUMN,
        ]
        assert rel.columns == expected_columns, "Incorrect columns"

        expected_types = [expected_primary_key_type, "varchar", "date", expected_relations_type, "struct"]
        col_types = [t.id for t in rel.types]
        assert col_types == expected_types, "Wrong column types"

        if config.secondary_keys.entities is not None:
            fields, types = get_struct_fields_and_types(rel, silver_schema.RELATION_COLUMN)
            expected_relation_fields = [
                silver_schema.ENTITY_COLUMNS[entity.type_] for entity in config.secondary_keys.entities
            ]
            assert fields == expected_relation_fields, "Wrong relation fields"

            # each relation field is one bronze column: composite secondary keys are not tested here
            secondary_key_columns = config.bronze_secondary_key_columns
            expected_relation_types = [self.key_types[col] for col in secondary_key_columns]
            assert [str(t) for t in types] == expected_relation_types, "Wrong relation types"

            # missing secondary keys become NULL, and their rows are kept
            for field, col in zip(fields, secondary_key_columns, strict=True):
                n_null = rel.filter(f"{silver_schema.RELATION_COLUMN}.{field} IS NULL").shape[0]
                n_markers = expected_df.filter(pl.col(col).is_in(self.key_missing_markers[col])).height
                assert n_null == n_markers > 0, f"Missing values of {col} should be NULL in {field}"

        assert expected_df.shape[0] == rel.shape[0], "Wrong number of rows"

        pl.testing.assert_frame_equal(
            expected_df.select(silver_schema.TIME_COLUMN), rel.select(silver_schema.TIME_COLUMN).pl()
        )

        # all bronze columns that are not keys, dropped or the event time are NOTE attributes
        non_note_columns = {
            *config.bronze_primary_key_columns,
            *config.bronze_secondary_key_columns,
            *config.cols_to_drop,
        }
        if config.event_date_col:
            non_note_columns.add(config.event_date_col)
        expected_fields = set(bronze_df.columns) - non_note_columns

        fields, types = get_struct_fields_and_types(rel, silver_schema.NOTE_COLUMN)
        assert expected_fields == set(fields), "Note has incorrect fields."

        # non-numeric string attributes are kept as VARCHAR
        note_types = dict(zip(fields, types, strict=True))
        for col in self.string_attributes & expected_fields:
            assert note_types[col] == VARCHAR, f"String attribute {col} should be {VARCHAR}"

        date_cols_in_note = [col for col in config.date_cols if col != config.event_date_col]
        if date_cols_in_note:
            for col in date_cols_in_note:
                assert note_types[col] == DATE, f"Declared time attribute {col} should be {DATE}"

        for col, comparison_func in self.note_null_frac_checks.items():
            if col not in expected_fields:
                continue
            avg_null = (
                rel.select(f"CASE WHEN {silver_schema.NOTE_COLUMN}.{col} IS NULL THEN 1 ELSE 0 END AS X")
                .aggregate("mean(X)")
                .fetchall()[0][0]
            )
            assert comparison_func(avg_null), f"Missing values incorrectly coded for {col}"
            assert note_types[col] == "DOUBLE", f"Continuous attribute {col} should be DOUBLE"


@pytest.mark.parametrize(
    ("dtype", "value_labels", "expected"),
    [
        (pl.String, None, [20150131.0, 100000001.0, 100000002.0, 100000003.0]),
        (pl.Float64, {"100000002": "missing"}, [20150131.0, 100000001.0, None, 100000003.0]),
    ],
    ids=["numeric_string", "numeric_with_value_labels"],
)
# AI-edited (Claude Opus 5.5): calls clean_note_columns instead of the removed cleanse_continuous
def test_clean_note_columns_keeps_large_integers(
    db_con: DuckDBPyConnection,
    dtype: type[pl.DataType],
    value_labels: dict[str, str] | None,
    expected: list[float | None],
):
    """Integers above 2**24, which 32-bit floats round, keep their exact value."""
    values = pl.Series("ATTR", [20150131, 100000001, 100000002, 100000003]).cast(dtype)
    rel = db_con.from_arrow(values.to_frame().to_arrow())
    config = SilverConfig(primary_key={"person": "KEY"}, event_name="event", apply_event_date="01-01")

    result, _ = clean_note_columns(rel, rel, config, [make_column_meta("ATTR", value_labels)])

    assert result.types == ["DOUBLE"], "Continuous attribute should be DOUBLE"
    assert [row[0] for row in result.fetchall()] == expected, "Values changed"


def test_clean_key_columns_rejects_temporal_key(db_con: DuckDBPyConnection):
    """A date key raises an error, rather than being left out of the result."""
    rel = db_con.sql("SELECT DATE '2000-01-01' AS DATE_KEY, 1 AS ATTR")
    config = SilverConfig(primary_key={"person": "DATE_KEY"}, event_name="event", apply_event_date="01-01")
    with pytest.raises(RuntimeError, match="DATE_KEY"):
        clean_key_columns(rel, rel, config, [make_column_meta("DATE_KEY", None)])


class TestTemporalAttributes(TestData):
    """Test date and time attributes from a .sav file, through bronze, to silver."""

    source_filename: Path = Path("DESIGN2024V1.sav")
    attributes: tuple[str, ...] = ("DATE_ATTR", "DATETIME_ATTR", "TIME_ATTR", "LABELLED_DATE_ATTR")

    @pytest.fixture
    def bronze_data(self, db_file: Path, tmp_path: Path) -> pl.DataFrame:
        """Write and ingest a .sav file with date and time columns, and return the bronze data."""
        n_rows = 100
        dates = [date(1980, 1, 1) + timedelta(days=i) for i in range(n_rows)]

        # pyreadstat writes wrong label keys for columns of dates. Hence, write the numbers that
        # SPSS stores, which are seconds since 1582-10-14, and declare the column format as date.
        spss_seconds = [(d - date(1582, 10, 14)).total_seconds() for d in [*dates[1:], date(9999, 12, 31)]]

        data = pl.DataFrame(
            {
                "RINPERSOON": [f"{i:09d}" for i in range(1, n_rows + 1)],
                "DATE_ATTR": [None, *dates[1:]],
                "DATETIME_ATTR": [datetime.combine(d, time(12, 30)) for d in dates],
                "TIME_ATTR": [time(i % 24, 15) for i in range(n_rows)],
                "LABELLED_DATE_ATTR": spss_seconds,
            }
        )
        pyreadstat.write_sav(
            data,
            tmp_path / self.source_filename,
            variable_format={"LABELLED_DATE_ATTR": "DATE11"},
            variable_value_labels={"LABELLED_DATE_ATTR": {spss_seconds[-1]: "unknown"}},
        )

        bronze_file = tmp_path / "bronze.parquet"
        run_init(tmp_path, db_file)
        # ingest_source only reads the options for streaming from the config, so the search fields are unused
        config = BronzeConfig(source_filename_contains="", source_path_glob="", start_year=2024, end_year=2024)
        ingest_source(SourceManifest(db_file), tmp_path, self.source_filename, bronze_file, config)
        return pl.read_parquet(bronze_file)

    def test_temporal_attributes_are_kept(
        self, bronze_data: pl.DataFrame, db_file: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ):
        """Date and time attributes keep their values and types, also if they have value labels."""
        expected = bronze_data.select(self.attributes)
        assert all(dtype.is_temporal() for dtype in expected.dtypes), "Bronze should have date and time columns"

        dest_path = tmp_path / "silver.parquet"
        silver_meta = convert_to_silver(
            source_manifest=SourceManifest(db_file),
            source_path=tmp_path,
            source_filename=self.source_filename,
            dest_path=dest_path,
            config=SilverConfig(primary_key={"person": "RINPERSOON"}, event_name="event", apply_event_date="01-01"),
        )

        # both are ordered by RINPERSOON, which is unique
        result = pl.read_parquet(dest_path).select(silver_schema.NOTE_COLUMN).unnest(silver_schema.NOTE_COLUMN)
        pl.testing.assert_frame_equal(result.select(self.attributes), expected)

        assert silver_meta.event_note_types == dict.fromkeys(self.attributes, ColumnType.TEMPORAL)
        assert "LABELLED_DATE_ATTR" in caplog.text, "Ignored value labels should be logged"
        assert "TIME_ATTR" not in caplog.text, "Columns without value labels should not be logged"


class TestMakeEventTable(TestData):
    """Class for testing making the event table."""

    @pytest.fixture
    def file_record(self) -> FileMetaRecord:
        """FileMetaRecord for test."""
        return FileMetaRecord(
            source_path=Path("some/path"),
            source_filename=Path("file.sav"),
            read_access=True,
            last_modified=datetime(2025, 4, 25, tzinfo=UTC),
            file_size=1_000,
            ref_period=datetime(2024, 1, 1, tzinfo=UTC),
            version=None,
            bronze_path=Path("something"),
            filename_pattern_recognized=False,
        )

    @pytest.mark.parametrize(
        ("secondary_key_config", "expected_col_type_secondary_key"),
        [
            ({"school": "SCHOOLID", "dwelling": "RINOBJECTNR"}, "struct"),
            (None, "integer"),
        ],
        ids=["2_relations", "no_relations"],
    )
    @pytest.mark.parametrize(
        ("has_event_attrs", "expected_col_type_note"),
        [(True, "struct"), (False, "integer")],
        ids=["with_note_attrs", "no_note_attrs"],
    )
    def test_make_event_table(  # noqa: PLR0913, PLR0917
        self,
        db_con: DuckDBPyConnection,
        secondary_key_config: dict[str, list[str] | str],
        expected_col_type_secondary_key: str,
        has_event_attrs: bool,
        expected_col_type_note: str,
        file_record: FileMetaRecord,
    ):
        """Test make_event_table function."""
        data_dict = {
            "PERSON": self.make_identifiers().astype(np.int64),
            "SCHOOLID": self.make_identifiers(500).astype(np.int64),
            "RINOBJECTNR": self.make_identifiers(300_000).astype(np.int64),
            "TIME1": self.random_dates(),
        }
        attribute_cols = []

        if has_event_attrs:
            attribute_dict = {
                "ATTR1": self.make_continuous(),
                "ATTR2": self.make_categorical(["a", "b", "c", "missing"], [0.1, 0.6, 0.2, 0.1]),
            }
            data_dict |= attribute_dict
            attribute_cols = list(attribute_dict.keys())

        config = SilverConfig(
            primary_key={"person": "PERSON"},
            event_name="income",
            date_cols=["TIME1"],
            secondary_keys=secondary_key_config,
            event_date_col="TIME1",
        )

        rel = db_con.from_arrow(pl.DataFrame(data_dict).to_arrow())

        result = make_event_table(rel, config, attribute_cols, file_record)
        expected_columns = [
            silver_schema.ENTITY_COLUMNS["person"],
            silver_schema.EVENT_COLUMN,
            silver_schema.TIME_COLUMN,
            silver_schema.RELATION_COLUMN,
            silver_schema.NOTE_COLUMN,
        ]
        assert result.columns == expected_columns, "Incorrect columns"
        expected_types = ["bigint", "varchar", "date", expected_col_type_secondary_key, expected_col_type_note]
        col_types = [t.id for t in result.types]
        assert col_types == expected_types, "Wrong column types"

        ordered_result = result.order(
            f"{silver_schema.ENTITY_COLUMNS['person']}, {silver_schema.TIME_COLUMN}, {silver_schema.RELATION_COLUMN}"
        )
        pl.testing.assert_frame_equal(ordered_result.pl(), result.pl())

        if expected_col_type_note == "struct":
            fields, types = get_struct_fields_and_types(result, silver_schema.NOTE_COLUMN)
            assert set(fields) == set(attribute_cols), "Wrong attribute columns"

        if expected_col_type_secondary_key == "struct":
            fields, types = get_struct_fields_and_types(result, silver_schema.RELATION_COLUMN)

            assert fields == [silver_schema.ENTITY_COLUMNS["school"], silver_schema.ENTITY_COLUMNS["dwelling"]], (
                f"wrong fields for {silver_schema.RELATION_COLUMN} column"
            )
            assert types == [duckdb.sqltypes.DuckDBPyType(int), duckdb.sqltypes.DuckDBPyType(int)], (
                f"wrong types for {silver_schema.RELATION_COLUMN} column"
            )
        else:
            rows_with_null_relations = result.filter(f"{silver_schema.RELATION_COLUMN} IS NULL")
            assert rows_with_null_relations.shape[0] == rel.shape[0], (
                f"Not all rows of {silver_schema.RELATION_COLUMN} are NULL"
            )

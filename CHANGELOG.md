# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Script `scripts/make_education_spells.py`, which builds `EDUCATION_START` and `EDUCATION_END`
  events from the bronze files of NCO, at school-year precision.
- Option `include_undated` in `BronzeConfig`, and `--include_undated` in `lens build bronze`, to also
  ingest files without a reference period, such as `NCOACHTERGRONDSTABIEL.sav`.
- Silver configurations for yearly NCO enrolment events, one per school type (`ENROLMENT_PO`, `ENROLMENT_SO`,
  `ENROLMENT_VO`, `ENROLMENT_VAVO`, `ENROLMENT_MBO`, `ENROLMENT_HBO`, `ENROLMENT_WO`), dated 1 October.
- `filename_patterns` in `scripts/silver_configurations.py`, used by `scripts/make_silver.py` to select
  the files of one dataset in a folder that holds several, such as the NCO folder.

### Removed

### Changed

### Fixed
- `build` keeps the latest version of each dataset, instead of one file per folder and reference
  period. Datasets that share a folder and year, such as the NCO files, are all ingested.
- File names with a year followed by `DEF`, such as `NCOVO2024DEF.sav`, get an annual reference period.

## [0.1.0] - 2026-12-15

### Added
- Another entity column, `"fiscal_company"`, is supported, mapping to `FISCAL_COMPANY_ID`.
- Scripts to run on the RA, in `scripts/`.
- Option to specify `custom_missing` values per dataset and per column. This is applied
  to any columns, except those declared as primary or secondary keys.
- Option to read `.sav` files with multiprocessing in `stream_to_bronze`, `BronzeConfig`
  and the CLI (`--num_processes`), via [PR #40](https://github.com/NL-LENS/data-pipeline/pull/40).
  The default is no multiprocessing.
- Script `scripts/benchmark_bronze.py` to benchmark chunk sizes and numbers of processes.
- Options to restrict bronze to subset of variables with `keep_vars`, and to process the `.sav`
  file fully in-memory, by setting `chunk_size=-1`. See [#113](https://github.com/NL-LENS/data-pipeline/pull/113)
  If fewer than 20 variables are requested with `keep_vars`, additional
  variables from the source `.sav` file are selected, to a total of 20 columns.
  Their order is unspecified.
  These are temporary work-arounds that may be removed in the future.
- String columns, such as alphanumeric identifiers, can be used as primary and secondary keys
  in silver. They are detected automatically and kept as `VARCHAR`; keys with integer values
  are still cast to `BIGINT`, and short categorical keys to `ENUM`.
- Rows with a missing primary key are dropped in silver, and missing secondary keys are set
  to NULL. `ColumnCleaner` finds NULL and NaN, blank or punctuation-only strings,
  words without digits in numbered keys (such as `"ONBEKEND"`), all-nines placeholder codes
  (such as `999999999`), and labelled values if the key has few value labels: at most one for
  every 10 distinct unlabelled values (`MAX_FRAC_MISSING_LABELS`). With more labels, as for
  municipality codes, the labels are categories and their values are kept. The most frequent
  missing values are reported in the log, and `convert_to_silver` raises an error if more than
  20% of the rows would be dropped (`MAX_FRAC_DROP_MISSING_KEYS`). As for NOTE attributes, the
  missing values and types of the keys are computed on the whole bronze file, so that
  `filter_col` cannot change them; the fraction of dropped rows is computed on the filtered rows.
- Option `detect_missing_cols` in `SilverConfig`: NOTE attributes whose missing values are
  detected as for keys. Off by default, so that only NULL, NaN and the labelled values of
  continuous attributes are missing.
- The source manifest records `filename_pattern_recognized`, which indicates whether a filename
  matches a supported CBS layout.
- `DuckDBTable.replace_many` replaces the rows that match a lookup with new records, and
  `DuckDBTable.upsert_many` inserts records or updates the given columns of the rows whose
  primary key exists. Both run in one transaction, so a failure leaves the table unchanged.

### Removed
- `define_event_time_column` has been removed.
- `AttributeClassifier` is removed. `ColumnCleaner`, in the new module
  `data_pipeline.column_cleaner`, classifies both NOTE attributes and keys, sets their missing
  values to NULL and casts them, following a `CleaningPolicy` for each kind of column.
  `N_SIGMA` and `APPROX_SD` have moved
  from `data_pipeline.silver` to `data_pipeline.column_cleaner`. NOTE attributes with value labels
  are still ruled out as categorical by an approximate count of their distinct values, but in one
  query per column, which reads only that column, instead of one query over all of them. Only the
  columns that may be categorical are then grouped on their distinct values, one at a time, to
  count them exactly. Keys, and NOTE attributes in `detect_missing_cols`, are always grouped, which
  takes memory in proportion to their number of distinct values.
- `cast_identifier_columns` is removed: `clean_key_columns`, which drops the rows with a missing
  primary key, also casts the key columns to `BIGINT`, `ENUM` or `VARCHAR`.
- `cleanse_continuous` and `convert_nans_to_null` are removed: `clean_note_columns` sets NULL,
  NaN and the labelled values of continuous NOTE attributes to NULL, and casts continuous
  attributes to `DOUBLE`.
- `extract_ref_period` and `extract_version` were removed. Use the first and second values
  returned by `parse_filename`, respectively.

### Changed
- `--exclude_dir` in the CLI is now matching case-insensitively.
- A required `file_record` argument has been added to `make_event_table`.
- `SilverConfig` accepts `Mapping` objects for primary and secondary keys.
- The bronze source path filter now uses glob patterns. `BronzeConfig.source_path_glob` and the CLI option
  `--source_path_glob` replace `source_path_regex` and `--source_path_regex`, respectively. An empty string still
  disables the path filter. The argument `source_filename_regex` was renamed to `source_filename_contains`,
  which is a more precise description of what it does.
- Processing of date columns
  - The fields in the configuration file have changed from `*time*` to `*date*`.
  - Declared date columns are not dropped anymore but instead cast to `DATE`.
- `NoteAttributeType` is renamed to `ColumnType`, since it now also applies to primary and
  secondary keys, and has moved from `data_pipeline.silver` to `data_pipeline.column_cleaner`.
  `ColumnType` has a new member `ColumnType.STRING` for VARCHAR columns with non-numeric values.
- NOTE attributes with non-numeric string values are kept as `VARCHAR` in silver
  and recorded as `"string"` in `event_note_types`. Before, they were cast to `FLOAT`,
  which turned non-numeric values into NULL.
- Columns with value labels whose values are all missing (NULL or NaN) are now continuous;
  before, they were classified as categorical.
- The default chunk size for reading `.sav` files is now 1,000,000 rows (was 100,000).
- `ingest_source` and `stream_to_bronze` take a `BronzeConfig` instead of `chunk_size`.
   In `stream_to_bronze`, an optional `n_rows` argument has been added
  (default: `None`, in which case all rows are read).
- `lens init` recognizes more CBS filename layouts, including quarterly files, and matches
  `.sav` extensions case-insensitively.
- The schema of the meta database has changed, requiring a re-build of existing meta databases and processed files.
- `lens build bronze` logs a warning when no readable source files match the filters.
- `time_cols` are not dropped anymore by default if they are not an event time column. Columns
   to be dropped need to be specified with the `drop_cols` argument

### Fixed
- Classifying the columns of a relation without rows no longer fails with a `TypeError`.
- Integer keys with blank strings no longer fail to cast to `BIGINT`: the blanks are missing values.
- Categorical keys with NULL values no longer get a `'None'` member in their `ENUM`, and a
  labelled key whose values are all missing is not categorical, since an `ENUM` needs a member.
- Members of categorical keys with a quote, such as `'s-Gravenhage`, are escaped in their `ENUM`.
- Continuous NOTE attributes are cast to `DOUBLE` instead of `FLOAT`, which changed integers
  above 2^24 (16,777,216), such as the date `20150131` to `20150132`, and merged distinct
  identifiers. Existing silver files with such values need to be rebuilt from bronze.
- Date, time and timestamp columns in NOTE keep their values and DuckDB type. Before, all their
  values became NULL, or `convert_to_silver` failed if the column had few value labels. They have
  the new type `ColumnType.TEMPORAL`, recorded as `"temporal"` in `event_note_types`, also if they
  have many value labels (before: `"categorical"`). Values with a value label, such as 9999-12-31,
  are kept, and the labels are reported in the log. Existing silver files with such columns need
  to be rebuilt from bronze.
- Using a date, time or timestamp column as a key raises an error that names the column.
- A labelled numeric NOTE attribute with NaN values is no longer classified as continuous
  because NaN counted as one more distinct value. All its labelled values, possibly the whole
  column, then became NULL. NaN is now missing in all NOTE attributes, and is set to NULL in
  categorical attributes too.
- NOTE attributes of numeric strings with value labels no longer fail with a `BinderException`
  when their labelled values are set to NULL.
- Rebuilding bronze for a file that was ingested before no longer fails with a duplicate key
  error in `sav_meta`. The column metadata of the file is replaced, so columns that are no
  longer in the file are removed.
- Rerunning `lens init` on an existing database no longer fails with a duplicate key error. New
  files are added, and files already in the manifest get their file information updated while
  keeping `bronze_path` and `ingested_at`. Files that no longer exist stay in the manifest.


## [0.0.1] - 2026-11-11

### Added
- Added `BronzeConfig` class, via [PR #75](https://github.com/NL-LENS/data-pipeline/pull/75)
  - The class be used for passing parameters to `build_bronze`
  - The CLI arguments changed: from `source_regex` to `source_filename_regex`,
  and additional flag `source_path_regex` was added.
- Silver format changed, and `SilverConfig` fields have changed, via [PR #73](https://github.com/NL-LENS/data-pipeline/pull/73)
- Function to convert from bronze to silver (no CLI), via [PR #44](https://github.com/NL-LENS/data-pipeline/pull/44)
- CLI for `init` and `build bronze`, via [PR #26](https://github.com/NL-LENS/data-pipeline/pull/26).
- Feature for processing `.sav` files to parquet, via [PR #22](https://github.com/NL-LENS/data-pipeline/pull/22).
- Feature for collecting metadata, via [PR #13](https://github.com/NL-LENS/data-pipeline/pull/13).



[0.0.1]: https://github.com/NL-LENS/data-pipeline/releases/tag/v0.0.1
[0.1.0]: https://github.com/NL-LENS/data-pipeline/releases/tag/v0.1.0

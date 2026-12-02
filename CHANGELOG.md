# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Option to read `.sav` files with multiprocessing in `stream_to_bronze`, `BronzeConfig`
  and the CLI (`--num_processes`), via [PR #40](https://github.com/NL-LENS/data-pipeline/pull/40).
  The default is no multiprocessing.
- Option `n_rows` in `stream_to_bronze` to read only the first rows of a file.
- Script `scripts/benchmark_bronze.py` to benchmark chunk sizes and numbers of processes.
- Options to restrict bronze to subset of variables with `keep_vars`, and to process the `.sav`
  file fully in-memory, by setting `chunk_size=-1`. See [#113](https://github.com/NL-LENS/data-pipeline/pull/113)
  These are temporary work-arounds that may be removed in the future.
- String columns, such as alphanumeric identifiers, can be used as primary and secondary keys
  in silver. They are detected automatically and kept as `VARCHAR`; keys with integer values
  are still cast to `BIGINT`, and short categorical keys to `ENUM`.
- Rows with a missing primary key are dropped in silver, and missing secondary keys are set
  to NULL. `KeyColumnCleaner` finds NULL and NaN, blank or punctuation-only strings,
  words without digits in numbered keys (such as `"ONBEKEND"`), all-nines placeholder codes
  (such as `999999999`), and labelled values if the key has few value labels: at most one for
  every 10 distinct unlabelled values (`MAX_FRAC_MISSING_LABELS`). With more labels, as for
  municipality codes, the labels are categories and their values are kept. The most frequent
  missing values are reported in the log, and `convert_to_silver` raises an error if more than
  20% of the rows would be dropped (`MAX_FRAC_DROP_MISSING_KEYS`).

### Removed
- `cast_identifier_columns` is removed: `clean_key_columns`, which drops the rows with a missing
  primary key, also casts the key columns to `BIGINT`, `ENUM` or `VARCHAR`. `KeyColumnCleaner`
  decides their types in the same query over their distinct values in which it lists their
  missing values, with the rule in `ColumnStats.classify`, instead of classifying them in
  separate queries over all rows.
  `ColumnClassifier` is now only used for NOTE attributes, and `INTEGER_PATTERN` has moved to
  `data_pipeline.key_columns`.

### Changed
- `AttributeClassifier` is renamed to `ColumnClassifier`, and `NoteAttributeType` to `ColumnType`,
  since both now also apply to primary and secondary keys. `ColumnType` has a new member
  `ColumnType.STRING` for VARCHAR columns with non-numeric values.
- NOTE attributes with non-numeric string values are kept as `VARCHAR` in silver
  and recorded as `"string"` in `event_note_types`. Before, they were cast to `FLOAT`,
  which turned non-numeric values into NULL.
- `ColumnClassifier` now computes its statistics in one profiling query plus one exact
  distinct count for the undecided columns, and applies the rule in `ColumnStats.classify`.
  The `assign_on_*` step methods and the unused `assign_remaining` are removed.
  Numeric columns with value labels that contain only NaN and NULL values are now
  continuous; before, they were classified as categorical.
- `ColumnClassifier`, `ColumnType` and the constants `N_SIGMA` and `APPROX_SD` have moved from
  `data_pipeline.silver` to the new module `data_pipeline.column_classifier`. The cleaning of
  key columns, with the detection of missing keys, is in the new module `data_pipeline.key_columns`.
- The default chunk size for reading `.sav` files is now 500,000 rows (was 100,000).
- `ingest_source` takes a `BronzeConfig` instead of `chunk_size`.

### Fixed
- `ColumnClassifier` no longer fails with a `TypeError` on a relation without rows.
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

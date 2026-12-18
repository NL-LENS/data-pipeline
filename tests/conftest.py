from collections.abc import Generator
from collections.abc import Sequence
from pathlib import Path
import duckdb
import numpy as np
import numpy.typing as npt
import pytest
from data_pipeline.schemas import SavColumnMeta


# AI-edited (Claude Opus 5.5): extracted from TestClassifyAttributes.generate_input_data
def make_column_meta(variable: str, value_labels: dict | None) -> SavColumnMeta:
    """Create column metadata for classifier tests; only the variable and value labels matter."""
    return SavColumnMeta(
        variable=variable,
        value_labels=value_labels,
        # -- same for all
        source_path=Path("some/path"),
        source_filename=Path("file.sav"),
        original_variable="some_var",
        readstat_type="not_a_real_type",
        description="",
    )


@pytest.fixture
def db_con() -> Generator[duckdb.DuckDBPyConnection]:
    """Open temporary duckdb connection for duration of the test."""
    con = duckdb.connect()
    yield con
    con.close()


class TestData:
    """Base class for creating test data frames."""

    sample_size: int = 100_000
    seed: int = 1234

    @pytest.fixture(autouse=True)
    def _setup(self) -> None:
        """Make setup for tests."""
        self.rng: np.random._generator.Generator = np.random.default_rng(self.seed)
        self.invalid_idx: list[np.ndarray] = []

    def make_identifiers(self, max_id: int = 1_000_000, size: int | None = None) -> np.ndarray:
        """Create an array of identifiers in string format.

        Parameters
        ----------
        max_id:
            The maximum identifier drawn. Using a lower number
            leads to more repeated identifiers.
        size:
            The number of ids to make; if not given, self.sample_size is used.
        """
        ids = list(self.rng.integers(1, max_id, size=size or self.sample_size))
        ids = [f"{x:09d}" for x in ids]
        return np.array(ids)

    # AI-generated (Claude Opus 5.5)
    def make_alphanumeric_identifiers(self, max_id: int = 1_000_000, size: int | None = None) -> np.ndarray:
        """Create an array of alphanumeric identifiers, such as "AB012345".

        Each identifier has two uppercase letters followed by zero-padded digits.

        Parameters
        ----------
        max_id:
            The maximum number drawn for the digits. Using a lower number
            leads to more repeated identifiers.
        size:
            The number of ids to make; if not given, self.sample_size is used.
        """
        sample_size = size or self.sample_size
        letters = self.rng.choice(list("ABCDEFGHIJKLMNOPQRSTUVWXYZ"), size=(sample_size, 2))
        numbers = self.rng.integers(1, max_id, size=sample_size)
        ids = [f"{a}{b}{x:06d}" for (a, b), x in zip(letters, numbers, strict=True)]
        return np.array(ids)

    # AI-edited (Claude Opus 5.5): type of categories, which may be floats, as numeric value labels are
    def make_categorical(self, categories: Sequence[str | float | int], probs: list[float] | None = None) -> np.ndarray:
        """Make a categorical array.

        Each category is guaranteed to be sampled at least once.
        """
        guaranteed = np.array(list(set(categories)))
        remaining = self.sample_size - guaranteed.shape[0]
        if remaining < 0:
            msg = "Too many categories for this sample size."
            raise RuntimeError(msg)

        sampled = self.rng.choice(categories, p=probs, size=remaining)
        return np.concatenate([guaranteed, sampled])

    def make_null_col(self, dtype: npt.DTypeLike = np.float64) -> np.ndarray:
        """Create a column of NULLs.

        Represents columns that were not available when the data were collected
        and were added later to the schema of a design.
        """
        return np.array([None] * self.sample_size, dtype=dtype)

    def make_continuous(self) -> np.ndarray:
        """Make a continuous array."""
        return self.rng.random(size=self.sample_size).astype(np.float64)

    def make_normal(self, loc: float, scale: float, size: int | None = None) -> np.ndarray:
        """Make normal distribution."""
        return self.rng.normal(loc, scale, size or self.sample_size)

    def corrupt(
        self, x: np.ndarray, inject: list, size: int, valid: bool = True, probs: list[float] | None = None
    ) -> np.ndarray:
        """Corrupt an array with a value.

        Arguments
        ---------
        x:
            array to modify
        inject:
            List of values to inject, chosen randomly according to `probs`.
        size:
            Number of rows to corrupt. Should be no larger than `x`.
        valid:
            If True, the rows with the corrupted data are expected
            to be modified in silver.
            If False, the rows with the corrupted data
            are expected to be dropped in silver.
        probs:
            If given, probabilities for the respective elements in `inject`.
            Defaults to equal probabilities.
        """
        missing_idx = self.rng.choice(np.arange(self.sample_size), size, replace=False)
        x[missing_idx] = self.rng.choice(inject, size, p=probs)
        if not valid:
            self.invalid_idx.append(missing_idx)
        return x

    @pytest.fixture
    def db_file(self, tmp_path: Path) -> Path:
        """File for metadata database."""
        return tmp_path / "metadata.db"

    def random_dates(self, size: int | None = None) -> np.ndarray:
        """Generate a set of random dates."""
        start_date = np.datetime64("2000-02-13")
        end_date = np.datetime64("2025-12-25")
        day_range = (end_date - start_date).item().days

        sample_size = size or self.sample_size
        dates = np.repeat(start_date, sample_size)
        int_deltas = self.rng.integers(1, day_range, sample_size)
        time_deltas = np.array(int_deltas, dtype=np.timedelta64)

        return dates + time_deltas

    @property
    def n_invalid(self) -> int:
        """Number of invalid rows."""
        return 0 if not self.invalid_idx else np.unique(np.concatenate(self.invalid_idx)).size

    @property
    def validity_mask(self) -> np.ndarray:
        """Boolean mask of valid indexes."""
        mask = np.ones(self.sample_size, dtype=bool)
        if self.invalid_idx:
            mask[np.unique(np.concatenate(self.invalid_idx))] = False
        return mask

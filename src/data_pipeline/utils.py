import math
import re
from collections.abc import Iterable
from itertools import filterfalse
from types import UnionType
from typing import Union
from typing import get_args
from typing import get_origin
from duckdb.sqltypes import DuckDBPyType

_VALID_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

WINDOWS_FILESYSTEM = True


def make_insert_params(data: list | tuple) -> str:
    """Create SQL query parameters for inserting `data`."""
    n_columns = len(data)
    return ",".join(["?"] * n_columns)


def where_query_params(column_names: Iterable[str]) -> str:
    """Parameterize SQL string for WHERE query."""
    where = [f"{col} = ?" for col in column_names]
    return " AND ".join(where)


def set_statement(column_names: Iterable[str]) -> str:
    """CREATE parameterized SET statement for an UPDATE query."""
    set_stmt = [f"{col} = ?" for col in column_names]
    return f"SET {', '.join(set_stmt)}"


def quote_identifier(name: str) -> str:
    """Validate and safely quote a SQL identifier.

    To avoid SQL injection risks, validate them against a regex and quote them.

    Raises
    ------
    ValueError if the identifier does not match a conservative allowlist.
    """
    # AI NOTE: suggested and built by LLM.
    if not _VALID_IDENTIFIER.match(name):
        msg = f"Invalid SQL identifier: {name!r}"
        raise ValueError(msg)
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def filter_list(list_in: list, drop_patterns: list) -> list:
    """Filter a list x and drop based on substring matches.

    Arguments
    --------
    list_in: The list to process.
    drop_patterns: A list of patterns to drop. Elements in `list_in` that
    contain a substring matching any of the `drop_patterns` are dropped.
    If :py:const:`WINDOWS_FILESYSTEM` is True, matching ignores case.

    Returns
    -------
    The modified list.

    Details
    -------
    Case-sensitivity depends on both whether the filesystem is Windows and whether
    the OS is Windows. This can lead to difficult edge cases.
    The current implementation effectively assumes a Windows filesystem and a
    Windows OS.
    """
    if WINDOWS_FILESYSTEM:
        patterns = [y.lower() for y in drop_patterns]
        return list(filterfalse(lambda x: any(y in x.lower() for y in patterns), list_in))

    return list(filterfalse(lambda x: any(y in x.lower() for y in drop_patterns), list_in))


def is_optional(field: type | str) -> bool:
    """Check if a type is optional."""
    # https://stackoverflow.com/questions/56832881/check-if-a-field-is-typing-optional
    return is_union(field) and type(None) in get_args(field)


def is_union(field: type | str) -> bool:
    """Check if a type is a UnionType."""
    return get_origin(field) is UnionType or get_origin(field) is Union


def _sql_numeric_list(values: list[float], sql_type: DuckDBPyType) -> str:
    """Render a list of Python floats as a SQL value list.

    This should be used for passing Python lists to the relational
    DuckDB API.

    Example
    -------
    [1.0, 2.0] -> 1.0::FLOAT, 2.0::FLOAT
    """
    expected_types = [DuckDBPyType("FLOAT"), DuckDBPyType("DOUBLE")]
    if sql_type not in expected_types:
        msg = f"Wrong type, needs to be in {expected_types}."
        raise TypeError(msg)

    parts = []
    for v in values:
        f = float(v)
        if math.isnan(f) or math.isinf(f):
            # repr(float) gives 'nan'/'inf'/'-inf', which are not SQL literals,
            # but the strings cast to DOUBLE.
            parts.append(f"'{f}'::{sql_type}")
        else:
            parts.append(f"{f!r}::{sql_type}")
    return ", ".join(parts)

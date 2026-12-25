"""Existing-store SQLite reads without initialization or migration."""

import sqlite3
from collections.abc import Iterator, Set
from contextlib import closing, contextmanager
from pathlib import Path
from stat import S_ISREG


class ReadSchemaError(ValueError):
    """The local store does not contain a supported schema."""


@contextmanager
def read_sqlite(
    path: Path, *, version_query: str, versions: Set[str]
) -> Iterator[sqlite3.Connection]:
    if not S_ISREG(path.stat().st_mode):
        raise OSError("Store must be a regular file.")
    with closing(
        sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=1.0)
    ) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA trusted_schema = OFF")
        conn.execute("BEGIN")
        version = conn.execute(version_query).fetchone()
        if version is None or version[0] not in versions:
            raise ReadSchemaError("Unsupported store schema.")
        yield conn

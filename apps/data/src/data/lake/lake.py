from collections.abc import Generator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self

import dataframely as dy
import duckdb
import polars as pl

from .settings import LakeSettings
from .table import LakeTable


class Lake:
    """A DuckLake connection, attached as `lake` and set as the default database.

    Every statement's result is read in full, so DuckDB never holds an unfinished result.
    """

    def __init__(self, settings: LakeSettings | None = None) -> None:
        settings = settings or LakeSettings()
        _make_local_dirs(settings)
        self._con = duckdb.connect()
        self.execute("SET TimeZone = 'UTC'")
        self.execute(
            f"ATTACH {_quote('ducklake:' + settings.catalog)} AS lake "
            f"(DATA_PATH {_quote(settings.data_path)})"
        )
        self.execute("USE lake")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._con.close()

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        self._con.execute(sql, params).fetchall()

    def query(self, sql: str, params: Sequence[Any] | None = None) -> pl.DataFrame:
        relation = self._con.sql(sql, params=params)
        if relation is None:
            raise ValueError("query() needs a statement that returns rows")
        return relation.pl()

    @contextmanager
    def transaction(self) -> Generator[None]:
        self._con.begin()
        try:
            yield
        except BaseException:
            self._con.rollback()
            raise
        self._con.commit()

    def create[S: dy.Schema](self, table: LakeTable[S]) -> None:
        """Create `table` from its schema if missing: types, NOT NULL, partitioning."""
        schema_name, table_name = table.name.split(".")
        exists = self.query(
            "SELECT 1 FROM duckdb_tables() "
            "WHERE database_name = 'lake' AND schema_name = ? AND table_name = ?",
            [schema_name, table_name],
        )
        if not exists.is_empty():
            return
        with self.transaction(), self._registered(table.schema.create_empty()) as empty:
            self.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
            self.execute(f"CREATE TABLE {table.name} AS SELECT * FROM {empty}")
            for name, column in table.schema.columns().items():
                if not column.nullable:
                    self.execute(
                        f'ALTER TABLE {table.name} ALTER COLUMN "{name}" SET NOT NULL'
                    )
            if table.partition_by:
                self.execute(
                    f"ALTER TABLE {table.name} SET PARTITIONED BY ({table.partition_by})"
                )

    def append[S: dy.Schema](self, table: LakeTable[S], rows: pl.DataFrame) -> None:
        """Validate `rows` against the table's schema, then append them in one commit."""
        if rows.is_empty():
            return
        valid = table.schema.validate(rows, cast=True)
        with self._registered(valid) as source:
            self.execute(f"INSERT INTO {table.name} BY NAME SELECT * FROM {source}")

    @contextmanager
    def _registered(self, frame: pl.DataFrame) -> Generator[str]:
        """Expose `frame` to SQL under a temporary name."""
        name = "_frame"
        self._con.register(name, frame)
        try:
            yield name
        finally:
            self._con.unregister(name)


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _make_local_dirs(settings: LakeSettings) -> None:
    if settings.catalog.startswith("sqlite:"):
        Path(settings.catalog.removeprefix("sqlite:")).parent.mkdir(
            parents=True, exist_ok=True
        )
    if "://" not in settings.data_path:
        Path(settings.data_path).mkdir(parents=True, exist_ok=True)

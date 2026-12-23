"""The lake: a folder of Delta tables named `schema.table`."""

from dataclasses import dataclass

import dataframely as dy
from deltalake import DeltaTable
from pydantic_settings import BaseSettings, SettingsConfigDict


class LakeSettings(BaseSettings):
    """Read from `LAKE_*`. `root` is a folder or bucket, e.g. `s3://bucket/lake`."""

    model_config = SettingsConfigDict(env_prefix="LAKE_", frozen=True)

    root: str


@dataclass(frozen=True)
class Table[S: dy.Schema]:
    name: str
    schema: type[S]
    partition_by: str | None = None


def _uri(name: str) -> str:
    """`bronze.tba` is stored at `{root}/bronze/tba`."""
    schema, table = name.split(".")
    return f"{LakeSettings().root.rstrip('/')}/{schema}/{table}"


def create(table: Table) -> None:
    """Create if missing. Only call from setup: parallel creates conflict."""
    DeltaTable.create(
        _uri(table.name),
        schema=table.schema.create_empty().schema,
        partition_by=table.partition_by,
        mode="ignore",
    )


def table(table: Table) -> DeltaTable:
    """A snapshot of an existing table, to read or write with Polars."""
    return DeltaTable(_uri(table.name))

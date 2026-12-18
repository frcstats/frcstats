from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg

from data.lake import Lake
from data.sources.tba import TBAClient


class TBAResource(dg.ConfigurableResource):
    """A TBA client per use, configured from `TBA_*` environment variables."""

    @contextmanager
    def client(self) -> Generator[TBAClient]:
        with TBAClient() as client:
            yield client


class LakeResource(dg.ConfigurableResource):
    """A DuckLake connection per use, configured from `LAKE_*` environment variables."""

    @contextmanager
    def connect(self) -> Generator[Lake]:
        with Lake() as lake:
            yield lake


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"tba": TBAResource(), "lake": LakeResource()})

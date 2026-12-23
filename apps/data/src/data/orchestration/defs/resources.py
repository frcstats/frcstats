from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg

from data.sources.tba import TBAClient


class TBAResource(dg.ConfigurableResource):
    """A TBA client per use, configured from `TBA_*` environment variables."""

    @contextmanager
    def client(self) -> Generator[TBAClient]:
        with TBAClient() as client:
            yield client


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"tba": TBAResource()})

from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg

from data.sources.tba import TBAClient, TBAError, TBATransientError


class TBAResource(dg.ConfigurableResource):
    """A TBA client per use, configured from `TBA_*` environment variables."""

    @contextmanager
    def client(self) -> Generator[TBAClient]:
        try:
            with TBAClient() as client:
                yield client
        except TBATransientError:
            raise
        except TBAError as exc:
            raise dg.Failure(str(exc), allow_retries=False) from exc


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"tba": TBAResource()})

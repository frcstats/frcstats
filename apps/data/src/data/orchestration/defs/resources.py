from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg

from data.sources.tba import TBAClient, TBATransientError

TBA_RETRY_POLICY = dg.RetryPolicy(
    max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
)


class TBAResource(dg.ConfigurableResource):
    """A TBA client per use, configured from `TBA_*` environment variables."""

    @contextmanager
    def client(self) -> Generator[TBAClient]:
        """For use inside an asset; only a `TBATransientError` retries the asset."""
        try:
            with TBAClient() as client:
                yield client
        except TBATransientError as exc:
            attempt = dg.AssetExecutionContext.get().retry_number + 1
            delay = TBA_RETRY_POLICY.calculate_delay(attempt)
            raise dg.RetryRequested(
                max_retries=TBA_RETRY_POLICY.max_retries,
                seconds_to_wait=max(delay, exc.retry_after or 0),
            ) from exc
        except Exception as exc:
            raise dg.Failure(str(exc), allow_retries=False) from exc


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"tba": TBAResource()})

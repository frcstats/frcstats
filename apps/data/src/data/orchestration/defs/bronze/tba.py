from collections import Counter
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime

import dagster as dg

from data.pipeline.bronze import tba as bronze
from data.sources.tba import TBAClient, TBATransientError

from ...partitions import seasons


class SeasonConfig(dg.Config):
    ongoing_only: bool = False


@contextmanager
def _tba_client(
    context: dg.AssetExecutionContext, retry: bool = True
) -> Generator[TBAClient]:
    """Retries the asset on transient errors only, waiting as long as TBA asks."""
    try:
        with TBAClient() as client:
            yield client
    except TBATransientError as exc:
        if not retry:
            raise
        raise dg.RetryRequested(
            max_retries=3,
            seconds_to_wait=max(300 * 2**context.retry_number, exc.retry_after or 0),
        ) from exc


def _metadata(counts: Counter[int]) -> dict[str, int]:
    return {
        "requests": counts.total(),
        "changed": counts[200],
        "not_modified": counts[304],
        "not_found": counts[404],
    }


@dg.asset(
    key=["bronze", "tba", "teams"],
    group_name="bronze",
    pool="tba",
    kinds={"deltalake"},
)
def tba_teams(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """TBA `/teams/{page}`, every page."""
    with _tba_client(context) as client:
        counts = bronze.fetch_teams(client)
    return dg.MaterializeResult(metadata=_metadata(counts))


@dg.asset(
    key=["bronze", "tba", "season"],
    group_name="bronze",
    pool="tba",
    kinds={"deltalake"},
    partitions_def=seasons,
)
def tba_season(
    context: dg.AssetExecutionContext, config: SeasonConfig
) -> dg.MaterializeResult:
    """A season's events and districts, and each event's teams, matches and results."""
    season = int(context.partition_key)
    ongoing_on = datetime.now(UTC).date() if config.ongoing_only else None
    # A live sync runs again within a minute, so it does not need to retry.
    with _tba_client(context, retry=not config.ongoing_only) as client:
        counts, events = bronze.fetch_season(client, season, ongoing_on)
    return dg.MaterializeResult(metadata=_metadata(counts) | {"events": events})

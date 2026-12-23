import json
from collections import Counter

import dagster as dg

from data.pipeline.bronze import tba as bronze
from data.sources.tba import Endpoint

from ...partitions import FIRST_SEASON, seasons
from ..resources import TBAResource


def _metadata(counts: Counter[int]) -> dict[str, int]:
    return {
        "requests": counts.total(),
        "changed": counts[200],
        "not_modified": counts[304],
        "not_found": counts[404],
    }


@dg.asset(
    key=["bronze", "tba", "status"],
    group_name="bronze",
    pool="tba",
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
    kinds={"deltalake"},
)
def tba_status(tba: TBAResource) -> dg.MaterializeResult:
    """TBA `/status`."""
    with tba.client() as client:
        counts = bronze.fetch_status(client)
    return dg.MaterializeResult(metadata=_metadata(counts))


@dg.asset(
    key=["bronze", "tba", "teams"],
    group_name="bronze",
    pool="tba",
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
    kinds={"deltalake"},
)
def tba_teams(tba: TBAResource) -> dg.MaterializeResult:
    """TBA `/teams/{page}`, every page."""
    with tba.client() as client:
        counts = bronze.fetch_teams(client)
    return dg.MaterializeResult(metadata=_metadata(counts))


@dg.asset(
    key=["bronze", "tba", "events"],
    group_name="bronze",
    pool="tba",
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
    kinds={"deltalake"},
    partitions_def=seasons,
)
def tba_events(
    context: dg.AssetExecutionContext, tba: TBAResource
) -> dg.MaterializeResult:
    """TBA `/events/{year}` and `/districts/{year}` for one season."""
    season = int(context.partition_key)
    with tba.client() as client:
        counts = bronze.fetch_events(client, season)
    return dg.MaterializeResult(metadata=_metadata(counts))


@dg.asset(
    key=["bronze", "tba", "event_details"],
    group_name="bronze",
    pool="tba",
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
    kinds={"deltalake"},
    partitions_def=seasons,
    deps=[tba_events],
)
def tba_event_details(
    context: dg.AssetExecutionContext, tba: TBAResource
) -> dg.MaterializeResult:
    """Each event's teams, matches, rankings, alliances and awards for one season."""
    season = int(context.partition_key)
    with tba.client() as client:
        counts, events = bronze.fetch_event_details(client, season)
    return dg.MaterializeResult(metadata=_metadata(counts) | {"events": events})


tba_season = dg.define_asset_job(
    "tba_season", selection=[tba_events, tba_event_details], partitions_def=seasons
)


@dg.sensor(
    job=tba_season,
    minimum_interval_seconds=60 * 60 * 24,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def tba_seasons(
    context: dg.SensorEvaluationContext, tba: TBAResource
) -> dg.SensorResult | dg.SkipReason:
    """Add a `seasons` partition through TBA's max_season, and run each season once."""
    with tba.client() as client:
        res = client.get(Endpoint.STATUS.path())
    if res.body is None:
        return dg.SkipReason(f"/status returned {res.status}")

    max_season = int(json.loads(res.body)["max_season"])

    keys = [str(s) for s in range(FIRST_SEASON, max_season + 1)]
    existing = set(
        seasons.get_partition_keys(dynamic_partitions_store=context.instance)
    )
    new = [key for key in keys if key not in existing]

    return dg.SensorResult(
        dynamic_partitions_requests=[seasons.build_add_request(new)] if new else [],
        run_requests=[dg.RunRequest(run_key=key, partition_key=key) for key in keys],
    )

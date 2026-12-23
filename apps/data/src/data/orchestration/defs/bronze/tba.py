import json
from collections import Counter
from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg

from data.pipeline.bronze import tba as bronze
from data.sources.tba import Endpoint, TBAClient, TBASettings, TBATransientError

from ...partitions import FIRST_SEASON, seasons


@contextmanager
def _tba_client(context: dg.AssetExecutionContext) -> Generator[TBAClient]:
    """Retries the asset on transient errors only, waiting as long as TBA asks."""
    try:
        with TBAClient() as client:
            yield client
    except TBATransientError as exc:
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
def tba_season(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """A season's events and districts, and each event's teams, matches and results."""
    season = int(context.partition_key)
    with _tba_client(context) as client:
        counts, events = bronze.fetch_season(client, season)
    return dg.MaterializeResult(metadata=_metadata(counts) | {"events": events})


season_sync = dg.define_asset_job("season_sync", selection=[tba_season])


@dg.sensor(
    job=season_sync,
    minimum_interval_seconds=60 * 60 * 2,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def tba_seasons(
    context: dg.SensorEvaluationContext,
) -> dg.SensorResult | dg.SkipReason:
    """Add a `seasons` partition through TBA's max_season, and run each until it succeeds."""
    with TBAClient(TBASettings(timeout_s=10, max_retries=0)) as client:
        res = client.get(Endpoint.STATUS.path())
    if res.body is None:
        return dg.SkipReason(f"/status returned {res.status}")

    max_season = int(json.loads(res.body)["max_season"])

    keys = [str(s) for s in range(FIRST_SEASON, max_season + 1)]

    run_requests = []
    for key in keys:
        latest = context.instance.get_runs(
            dg.RunsFilter(job_name=season_sync.name, tags={"dagster/partition": key}),
            limit=1,
        )

        failed = latest and latest[0].status == dg.DagsterRunStatus.FAILURE
        run_key = f"{key}-{latest[0].run_id}" if failed else key
        run_requests.append(dg.RunRequest(run_key=run_key, partition_key=key))

    return dg.SensorResult(
        dynamic_partitions_requests=[seasons.build_add_request(keys)],
        run_requests=run_requests,
    )

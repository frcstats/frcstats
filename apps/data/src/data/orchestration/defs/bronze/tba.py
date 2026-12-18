import dagster as dg

from data.pipeline.bronze import tba as bronze
from data.sources.tba import Endpoint

from ...partitions import seasons
from ..resources import LakeResource, TBAResource


@dg.asset(
    key=["bronze", "tba", "status"],
    group_name="bronze",
    pool="tba",
    kinds={"ducklake"},
)
def tba_status(tba: TBAResource, lake: LakeResource) -> dg.MaterializeResult:
    """TBA `/status`."""
    with tba.client() as client, lake.connect() as db:
        counts = bronze.fetch(client, db, [bronze.request(Endpoint.STATUS)])
    return dg.MaterializeResult(
        metadata={
            "requests": counts.total(),
            "changed": counts[200],
            "not_modified": counts[304],
            "not_found": counts[404],
        }
    )


@dg.asset(
    key=["bronze", "tba", "teams"],
    group_name="bronze",
    pool="tba",
    kinds={"ducklake"},
)
def tba_teams(tba: TBAResource, lake: LakeResource) -> dg.MaterializeResult:
    """TBA `/teams/{page}`, every page."""
    with tba.client() as client, lake.connect() as db:
        counts = bronze.fetch_teams(client, db)
    return dg.MaterializeResult(
        metadata={
            "requests": counts.total(),
            "changed": counts[200],
            "not_modified": counts[304],
            "not_found": counts[404],
        }
    )


@dg.asset(
    key=["bronze", "tba", "events"],
    group_name="bronze",
    pool="tba",
    kinds={"ducklake"},
    partitions_def=seasons,
)
def tba_events(
    context: dg.AssetExecutionContext, tba: TBAResource, lake: LakeResource
) -> dg.MaterializeResult:
    """TBA `/events/{year}` and `/districts/{year}` for one season."""
    season = int(context.partition_key)
    with tba.client() as client, lake.connect() as db:
        counts = bronze.fetch(client, db, bronze.season_requests(season))
    return dg.MaterializeResult(
        metadata={
            "requests": counts.total(),
            "changed": counts[200],
            "not_modified": counts[304],
            "not_found": counts[404],
        }
    )


@dg.asset(
    key=["bronze", "tba", "event"],
    group_name="bronze",
    pool="tba",
    kinds={"ducklake"},
    partitions_def=seasons,
    deps=[tba_events],
)
def tba_event(
    context: dg.AssetExecutionContext, tba: TBAResource, lake: LakeResource
) -> dg.MaterializeResult:
    """Each event's teams, matches, rankings, alliances and awards for one season."""
    season = int(context.partition_key)
    with tba.client() as client, lake.connect() as db:
        keys = bronze.event_keys(db, season)
        counts = bronze.fetch(client, db, bronze.event_requests(season, keys))
    return dg.MaterializeResult(
        metadata={
            "requests": counts.total(),
            "changed": counts[200],
            "not_modified": counts[304],
            "not_found": counts[404],
            "events": len(keys),
        }
    )


tba_season = dg.define_asset_job(
    "tba_season", selection=[tba_events, tba_event], partitions_def=seasons
)

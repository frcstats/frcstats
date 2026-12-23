"""When TBA syncs. Season jobs also run every asset downstream of `tba_season`."""

from datetime import UTC, datetime

import dagster as dg

from data.pipeline.bronze import tba as bronze

from ..partitions import seasons
from .bronze.tba import SeasonConfig, tba_season, tba_teams

season_sync = dg.define_asset_job(
    "season_sync",
    selection=dg.AssetSelection.assets(tba_season).downstream(),
)

live_sync = dg.define_asset_job(
    "live_sync",
    selection=dg.AssetSelection.assets(tba_season).downstream(),
    config=dg.RunConfig(ops={"bronze__tba__season": SeasonConfig(ongoing_only=True)}),
    tags={"dagster/priority": "10", "dagster/max_runtime": "600"},
)

teams_daily = dg.ScheduleDefinition(
    name="teams_daily",
    target=[tba_teams],
    cron_schedule="0 8 * * *",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


@dg.schedule(
    job=season_sync,
    cron_schedule="0 9 * * *",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def current_season_nightly(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(partition_key=str(context.scheduled_execution_time.year))


@dg.schedule(
    job=season_sync,
    cron_schedule="0 9 1 * *",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def other_seasons_monthly(context: dg.ScheduleEvaluationContext):
    at = context.scheduled_execution_time
    for season in seasons.get_partition_keys(current_time=at):
        if season != str(at.year):
            yield dg.RunRequest(run_key=f"{season}-{at:%F}", partition_key=season)


@dg.sensor(
    job=live_sync,
    minimum_interval_seconds=60,  # how long TBA caches a response
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def ongoing_events(context: dg.SensorEvaluationContext):
    today = datetime.now(UTC).date()
    if not bronze.event_keys(today.year, ongoing_on=today):
        return dg.SkipReason("no ongoing events")

    latest = context.instance.get_runs(dg.RunsFilter(job_name="live_sync"), limit=1)
    if latest and not latest[0].is_finished:
        return dg.SkipReason("the last live sync is still running")

    return dg.RunRequest(partition_key=str(today.year))

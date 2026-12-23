"""When TBA syncs. Season jobs also run every asset downstream of `tba_season`."""

import dagster as dg

from ..partitions import seasons
from .bronze.tba import tba_season, tba_teams

season_sync = dg.define_asset_job(
    "season_sync",
    selection=dg.AssetSelection.assets(tba_season).downstream(),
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

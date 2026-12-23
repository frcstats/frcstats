import dagster as dg

seasons = dg.TimeWindowPartitionsDefinition(
    start="1992", fmt="%Y", cron_schedule="0 0 1 1 *", end_offset=2
)

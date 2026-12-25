"""Nightly upkeep of every lake table, one op each so that they fail separately."""

import dagster as dg

from data import lake
from data.pipeline.tables import TABLES


def _maintain_op(table: lake.Table) -> dg.OpDefinition:
    @dg.op(
        name=f"maintain__{table.name.replace('.', '__')}",
        description=f"Compact and vacuum `{table.name}`.",
    )
    def maintain(context: dg.OpExecutionContext) -> None:
        delta = lake.table(table)
        compacted = delta.optimize.compact()
        deleted = delta.vacuum(dry_run=False)
        context.add_output_metadata(
            {
                "files_merged": compacted["numFilesRemoved"],
                "files_written": compacted["numFilesAdded"],
                "files_deleted": len(deleted),
            }
        )

    return maintain


@dg.job
def nightly_maintenance():
    for table in TABLES:
        _maintain_op(table)()


maintenance_nightly = dg.ScheduleDefinition(
    name="maintenance_nightly",
    job=nightly_maintenance,
    cron_schedule="0 10 * * *",  # an hour after the season syncs
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

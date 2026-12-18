from datetime import UTC, datetime

import dagster as dg

from data.pipeline.bronze.tba import FIRST_SEASON

# Through next year, so a season TBA opens early is already here. Recomputed on load.
seasons = dg.StaticPartitionsDefinition(
    [str(s) for s in range(FIRST_SEASON, datetime.now(UTC).year + 2)]
)

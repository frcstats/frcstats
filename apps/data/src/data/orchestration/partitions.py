import dagster as dg

FIRST_SEASON = 1992

seasons = dg.DynamicPartitionsDefinition(name="seasons")

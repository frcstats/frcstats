import dagster as dg

seasons = dg.DynamicPartitionsDefinition(name="seasons")

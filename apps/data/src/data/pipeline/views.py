"""Print SQL that creates a DuckDB view of each lake table: `python -m data.pipeline.views`."""

from data import lake

from .tables import TABLES


def views() -> str:
    statements = []
    for table in TABLES:
        schema = table.name.split(".")[0]
        uri = lake.uri(table).replace("'", "''")
        statements += [
            f"CREATE SCHEMA IF NOT EXISTS {schema};",
            f"CREATE VIEW {table.name} AS FROM delta_scan('{uri}');",
        ]
    return "\n".join(statements)


if __name__ == "__main__":
    print(views())

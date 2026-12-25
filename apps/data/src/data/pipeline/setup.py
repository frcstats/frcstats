"""Create missing lake tables. Run before Dagster starts: `python -m data.pipeline.setup`."""

from data import lake

from .tables import TABLES


def setup() -> None:
    for table in TABLES:
        lake.create(table)


if __name__ == "__main__":
    setup()

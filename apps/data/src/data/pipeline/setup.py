"""Create the lake tables and views the pipeline writes, if missing.

Runs before Dagster starts (`mise run dev`, and on deploy), so assets can assume they exist:
`uv run python -m data.pipeline.setup`.
"""

from data.lake import Lake

from .bronze import tba


def setup(lake: Lake) -> None:
    tba.setup(lake)


if __name__ == "__main__":
    with Lake() as lake:
        setup(lake)

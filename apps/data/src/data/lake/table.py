from dataclasses import dataclass

import dataframely as dy


@dataclass(frozen=True)
class LakeTable[S: dy.Schema]:
    """A lake table whose shape is defined only by its dataframely schema."""

    name: str
    schema: type[S]
    partition_by: str | None = None

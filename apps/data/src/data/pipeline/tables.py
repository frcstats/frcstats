"""Every lake table: each `lake.Table` defined in a layer package, such as `bronze`."""

import pkgutil
from importlib import import_module

from data import lake, pipeline


def _discover() -> list[lake.Table]:
    """Import the layer packages, not the modules beside this one, and collect tables."""
    prefix = f"{pipeline.__name__}."
    modules = [
        import_module(info.name)
        for info in pkgutil.walk_packages(pipeline.__path__, prefix)
        if info.ispkg or "." in info.name.removeprefix(prefix)
    ]
    values = [value for module in modules for value in vars(module).values()]
    tables = {value for value in values if isinstance(value, lake.Table)}
    return sorted(tables, key=lambda table: table.name)


TABLES = _discover()

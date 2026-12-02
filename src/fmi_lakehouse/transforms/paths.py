"""Table targets: a Delta path (contains "/") or a catalog table name."""

from __future__ import annotations

import os


def is_path(target: str) -> bool:
    return "/" in target


def location(target: str) -> str:
    """target as a location for DeltaTable.create*: absolute if it's a relative local path.

    ``createIfNotExists().location()`` rejects a relative path such as the CLIs' default
    ``data/delta/bronze``; URIs (``scheme://``, ``dbfs:/``) and absolute paths (including
    ``/Volumes/...``) are left as they are.
    """
    if ":" in target.split("/", 1)[0] or os.path.isabs(target):
        return target
    return os.path.abspath(target)

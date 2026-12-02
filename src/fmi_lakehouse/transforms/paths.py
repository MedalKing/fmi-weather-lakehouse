"""Table targets: a Delta path (contains "/") or a catalog table name."""

from __future__ import annotations

import os
import re

# A URI scheme followed by ":/", e.g. dbfs:/, file:/, s3://, abfss://.
_URI = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:/")


def is_path(target: str) -> bool:
    """True for a Delta path; False for a catalog table name such as catalog.schema.table."""
    return "/" in target


def location(target: str) -> str:
    """A path for Spark: absolute if it's a relative local path.

    ``createIfNotExists().location()`` rejects a relative path such as the CLIs' default
    ``data/delta/bronze``, and relative paths would otherwise resolve against the Spark
    JVM's working directory, which needn't be Python's. URIs and absolute paths
    (including ``/Volumes/...``) are left as they are.
    """
    if _URI.match(target) or os.path.isabs(target):
        return target
    return os.path.abspath(target)

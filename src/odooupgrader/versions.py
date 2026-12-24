"""Version facts: what can be upgraded, and which PostgreSQL it needs."""

import re
from typing import Optional

from .errors import UpgradeError

# Up to 13.0, OpenUpgrade was a full fork of Odoo. The add-on layout this tool drives
# (openupgrade_framework + openupgrade_scripts) only exists from 14.0 on, so 14.0 is the
# first version that can be upgraded *to*, and 13.0 the first that can be upgraded *from*.
TARGET_VERSIONS = ["14.0", "15.0", "16.0", "17.0", "18.0", "19.0", "20.0"]
MIN_SOURCE_MAJOR = 13

# Targets whose OpenUpgrade migration scripts are still being written upstream.
EXPERIMENTAL_VERSIONS = {"20.0"}

# `odoo neutralize` was introduced in 16.0.
MIN_NEUTRALIZE_MAJOR = 16

# Same major as OpenUpgrade's own CI. Not older: pg_dump from the late 2026 minor releases sets a
# column option (pg_attver) that PostgreSQL 13, which gets no more releases, cannot restore.
DEFAULT_POSTGRES = 14
# MIN_PG_VERSION in odoo/release.py, where it is higher than DEFAULT_POSTGRES. Not a formality:
# Odoo 20 only logs a warning on older servers, then fails on the missing any_value().
MIN_POSTGRES = {20: 16}


def parse_major(odoo_version: str) -> int:
    """Major version of a `base` module version, e.g. '17.0.1.3' -> 17."""
    match = re.match(r"^(\d+)\.0(\.|$)", odoo_version.strip())
    if not match:
        raise UpgradeError(
            f"Unsupported database version '{odoo_version}'. OpenUpgrade only handles stable "
            "releases (e.g. 17.0), not intermediate SaaS versions."
        )
    return int(match.group(1))


def resolve_postgres_version(
    requested: Optional[str], target_version: str, dump_major: Optional[int] = None
) -> str:
    """Pick the PostgreSQL image tag, honouring an explicit request when it can work.

    `dump_major` is the oldest PostgreSQL major able to read the source dump, if known.
    """
    minimum = MIN_POSTGRES.get(parse_major(target_version), 0)
    if requested is None:
        return str(max(DEFAULT_POSTGRES, minimum, dump_major or 0))

    match = re.match(r"^(\d+)", requested)
    if match and int(match.group(1)) < minimum:
        raise UpgradeError(
            f"Odoo {target_version} requires PostgreSQL {minimum} or later, "
            f"but --postgres-version is {requested}."
        )
    return requested

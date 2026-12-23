"""Numbered, forward-only SQL migrations (`sql/migrations/NNN_name.sql`), applied once each."""

import re
from dataclasses import dataclass
from importlib.resources import files

from datalab_datagen.db import Connection, read_sql, table_exists

_FILE_RE = re.compile(r"^(\d{3})_(\w+)\.sql$")


@dataclass(frozen=True)
class Migration:
    version: int
    name: str


def available_migrations() -> list[Migration]:
    found = []
    for entry in files("datalab_datagen").joinpath("sql", "migrations").iterdir():
        match = _FILE_RE.match(entry.name)
        if match:
            found.append(Migration(int(match.group(1)), match.group(2)))
    return sorted(found, key=lambda m: m.version)


def applied_versions(conn: Connection) -> set[int]:
    if not table_exists(conn, "audit.schema_migrations"):
        return set()
    query = "select migration_version from audit.schema_migrations"
    return {int(str(r[0])) for r in conn.execute(query)}


def current_version(conn: Connection) -> int:
    return max(applied_versions(conn), default=0)


def apply_pending(conn: Connection, target: int | None = None) -> list[Migration]:
    """Apply migrations not yet applied, up to `target` (inclusive); one transaction each."""
    done = applied_versions(conn)
    applied = []
    for migration in available_migrations():
        if migration.version in done:
            continue
        if target is not None and migration.version > target:
            break
        conn.execute(read_sql("migrations", f"{migration.version:03d}_{migration.name}.sql"))
        conn.execute(
            "insert into audit.schema_migrations (migration_version, migration_name)"
            " values (%s, %s)",
            (migration.version, migration.name),
        )
        conn.commit()
        applied.append(migration)
    return applied

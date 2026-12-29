"""Command line: `loader run --table X --mode incremental`, `loader run --all`, `loader status`."""

import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

from datalab_loader.config import ConfigError, LoaderConfig, LoadMode, load_config
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.log import configure
from datalab_loader.runner import Runner
from datalab_loader.sources.postgres import PostgresSource

log = logging.getLogger("datalab_loader")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="loader", description=__doc__)
    parser.add_argument("--config-dir", type=Path, default=Path("loader/config"))
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING"])
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="load one table, or all of them")
    target = run.add_mutually_exclusive_group(required=True)
    target.add_argument("--table", action="append", help="table name (repeatable)")
    target.add_argument("--all", action="store_true", help="every configured table")
    run.add_argument("--mode", choices=[m.value for m in LoadMode], help="override the YAML mode")

    status = sub.add_parser("status", help="latest runs from the audit table")
    status.add_argument("--limit", type=int, default=20)

    sub.add_parser("check-config", help="validate the YAML configuration")
    return parser


def _destination(config: LoaderConfig) -> DuckDBDestination:
    dest = config.destination
    return DuckDBDestination(dest.path, dest.raw_schema, dest.audit_schema, dest.memory_limit)


def cmd_run(config: LoaderConfig, names: list[str], mode: LoadMode | None) -> int:
    unknown = sorted(set(names) - set(config.tables))
    if unknown:
        log.error("unknown table", extra={"fields": {"tables": unknown}})
        return 2
    try:
        source = PostgresSource.from_env()
    except Exception as exc:
        log.error("cannot connect to the source", extra={"fields": {"error": str(exc)}})
        return 1
    destination = _destination(config)
    failures = 0
    try:
        runner = Runner(config, source, destination)
        for name in names:
            try:
                runner.run(config.tables[name], mode)
            except Exception:
                failures += 1
    finally:
        source.close()
        destination.close()
    return 1 if failures else 0


def cmd_status(config: LoaderConfig, limit: int) -> int:
    destination = _destination(config)
    try:
        header = (
            "table",
            "mode",
            "status",
            "started_at",
            "extracted",
            "written",
            "source",
            "target",
        )
        print(" | ".join(header))
        for row in destination.runs(limit):
            print(" | ".join("" if v is None else str(v) for v in row[:8]))
            if row[8]:
                print(f"    {row[8]}")
    finally:
        destination.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure(getattr(logging, args.log_level))
    try:
        config = load_config(args.config_dir)
    except (ConfigError, ValueError, OSError) as exc:
        log.error("invalid configuration", extra={"fields": {"error": str(exc)}})
        return 2
    if args.command == "check-config":
        print(f"OK: {len(config.tables)} tables ({', '.join(sorted(config.tables))})")
        return 0
    if args.command == "status":
        return cmd_status(config, args.limit)
    names = sorted(config.tables) if args.all else list(args.table)
    return cmd_run(config, names, LoadMode(args.mode) if args.mode else None)


if __name__ == "__main__":
    sys.exit(main())

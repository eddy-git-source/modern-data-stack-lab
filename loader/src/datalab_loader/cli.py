"""Command line: `loader run --table X --mode incremental`, `loader run --all`, `loader status`,
`loader health`."""

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path

from datalab_loader.config import ConfigError, LoaderConfig, LoadMode, load_config
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.health import Finding, check_freshness, check_kafka_lag, check_last_runs
from datalab_loader.log import configure
from datalab_loader.runner import Runner, utcnow
from datalab_loader.sources.base import Source
from datalab_loader.sources.kafka import KafkaSource, bootstrap_servers, consumer_lag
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

    health = sub.add_parser("health", help="pipeline checks; exit code 1 if one fails")
    health.add_argument("--max-age-hours", type=float, default=26.0,
                        help="freshness: latest successful load per table")  # fmt: skip
    health.add_argument("--max-kafka-lag", type=int, default=50_000,
                        help="messages published but not loaded, per Kafka table")  # fmt: skip
    return parser


def _destination(config: LoaderConfig) -> DuckDBDestination:
    dest = config.destination
    return DuckDBDestination(dest.path, dest.raw_schema, dest.audit_schema, dest.memory_limit)


def _open_source(source_type: str) -> Source:
    if source_type == "kafka":
        return KafkaSource.from_env()
    return PostgresSource.from_env()


def cmd_run(config: LoaderConfig, names: list[str], mode: LoadMode | None) -> int:
    """Load tables in order; one source per type, opened only if a table needs it."""
    unknown = sorted(set(names) - set(config.tables))
    if unknown:
        log.error("unknown table", extra={"fields": {"tables": unknown}})
        return 2
    destination = _destination(config)
    sources: dict[str, Source] = {}
    failures = 0
    try:
        for name in names:
            table = config.tables[name]
            try:
                if table.source_type not in sources:
                    sources[table.source_type] = _open_source(table.source_type)
                Runner(config, sources[table.source_type], destination).run(table, mode)
            except Exception as exc:
                failures += 1
                log.error("table not loaded", extra={"fields": {"table": name, "error": str(exc)}})
    finally:
        for source in sources.values():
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


def cmd_health(config: LoaderConfig, max_age: timedelta, max_lag: int) -> int:
    """Audit, freshness and Kafka lag checks; one line per finding, exit 1 if any fails."""
    destination = _destination(config)
    try:
        runs = destination.table_runs()
    finally:
        destination.close()
    findings = check_last_runs(config.tables, runs)
    findings += check_freshness(config.tables, runs, utcnow(), max_age)
    for table in sorted(config.tables.values(), key=lambda t: t.name):
        if table.source_type == "kafka":
            try:
                findings.append(
                    check_kafka_lag(table.name, consumer_lag(bootstrap_servers(), table), max_lag)
                )
            except Exception as exc:  # broker down, topic missing: the check fails, not the command
                findings.append(Finding("kafka_lag", table.name, False, f"unavailable: {exc}"))
    failed = [f for f in findings if not f.ok]
    for f in findings:
        print(f"{'OK  ' if f.ok else 'FAIL'} {f.check:<10} {f.table:<22} {f.detail}")
    fields = {"checks": len(findings), "failed": len(failed)}
    (log.error if failed else log.info)("health checked", extra={"fields": fields})
    return 1 if failed else 0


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
    if args.command == "health":
        return cmd_health(config, timedelta(hours=args.max_age_hours), args.max_kafka_lag)
    names = sorted(config.tables) if args.all else list(args.table)
    return cmd_run(config, names, LoadMode(args.mode) if args.mode else None)


if __name__ == "__main__":
    sys.exit(main())

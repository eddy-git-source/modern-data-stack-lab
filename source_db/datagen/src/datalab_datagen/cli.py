"""Command line: `datagen seed | mutate | evolve | stats`."""

import argparse
import json
import logging
import sys
from collections.abc import Sequence

from psycopg import sql

from datalab_datagen import db
from datalab_datagen.migrations import apply_pending, current_version
from datalab_datagen.mutate import mutate, read_state
from datalab_datagen.profiles import PROFILES, get_profile
from datalab_datagen.seed import SourceNotEmptyError, seed

TABLES = ("branches", "customers", "accounts", "cards", "transactions", "loans", "fx_rates")
DEFAULT_SEED = 42


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="datagen", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_seed = sub.add_parser("seed", help="rebuild the source and generate the full history")
    p_seed.add_argument("--size", default="S", choices=sorted(PROFILES), type=str.upper)
    p_seed.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p_seed.add_argument("--force", action="store_true", help="drop existing source data first")
    p_mutate = sub.add_parser("mutate", help="simulate the next business day(s)")
    p_mutate.add_argument("--days", type=int, default=1)
    sub.add_parser("evolve", help="apply pending schema migrations (new columns)")
    sub.add_parser("stats", help="print row counts and generator state as JSON")
    return parser


def _count(conn: db.Connection, table: str) -> int:
    query = sql.SQL("select count(*) from {}.{}").format(
        sql.Identifier("bank"), sql.Identifier(table)
    )
    row = conn.execute(query).fetchone()
    return int(str(row[0])) if row else 0


def stats(conn: db.Connection) -> dict[str, object]:
    counts = {t: _count(conn, t) for t in TABLES}
    deletions = conn.execute("select count(*) from audit.deleted_records").fetchone()
    state = read_state(conn)
    return {
        "counts": counts,
        "deleted_records": int(str(deletions[0])) if deletions else 0,
        "schema_version": current_version(conn),
        "size_profile": state.size_profile,
        "seed": state.seed,
        "simulated_date": state.simulated_date.isoformat(),
        "batches_applied": state.batches_applied,
    }


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _parser().parse_args(argv)
    with db.connect() as conn:
        if args.command == "seed":
            try:
                result: object = seed(conn, get_profile(args.size), args.seed, force=args.force)
            except SourceNotEmptyError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 2
        elif args.command == "mutate":
            result = mutate(conn, days=args.days)
        elif args.command == "evolve":
            result = [f"{m.version:03d}_{m.name}" for m in apply_pending(conn)]
        else:
            result = stats(conn)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

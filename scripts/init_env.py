"""Create .env from .env.example, generating the local PostgreSQL password.

The generated value is written to the git-ignored .env and never printed.
An existing .env is left untouched.
"""

import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GENERATED = {"POSTGRES_PASSWORD"}


def render(template: str) -> str:
    lines = []
    for line in template.splitlines():
        key, sep, value = line.partition("=")
        if sep and key in GENERATED and not value:
            line = f"{key}={secrets.token_urlsafe(24)}"
        lines.append(line)
    return "\n".join(lines) + "\n"


def main() -> int:
    env_file = ROOT / ".env"
    if env_file.exists():
        print(".env already exists: left untouched")
        return 0
    env_file.write_text(
        render((ROOT / ".env.example").read_text(encoding="utf-8")), encoding="utf-8"
    )
    print(".env created (local PostgreSQL password generated, not displayed)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

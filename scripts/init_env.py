"""Create .env from .env.example, generating local secrets; complete an existing .env.

- No .env: it is created from the template, empty secrets generated.
- An existing .env: values already there are never changed; keys of the template that are
  missing (e.g. added by a later phase) are appended, secrets generated.
Generated values are written to the git-ignored .env and never printed.
"""

import base64
import os
import secrets
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _token() -> str:
    return secrets.token_urlsafe(24)


def _fernet_key() -> str:
    """Airflow encryption key: url-safe base64 of 32 random bytes (Fernet format)."""
    return base64.urlsafe_b64encode(os.urandom(32)).decode()


GENERATED: dict[str, Callable[[], str]] = {
    "POSTGRES_PASSWORD": _token,
    "AIRFLOW_DB_PASSWORD": _token,
    "AIRFLOW_FERNET_KEY": _fernet_key,
    "AIRFLOW_JWT_SECRET": _token,
    "AIRFLOW_SECRET_KEY": _token,
}


def _render(line: str) -> str:
    key, sep, value = line.partition("=")
    if sep and key in GENERATED and not value:
        return f"{key}={GENERATED[key]()}"
    return line


def _keys(text: str) -> set[str]:
    return {
        line.partition("=")[0]
        for line in text.splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    }


def render(template: str) -> str:
    return "\n".join(_render(line) for line in template.splitlines()) + "\n"


def missing_lines(template: str, existing: str) -> list[str]:
    """Template assignments whose key is absent from `existing`, rendered."""
    present = _keys(existing)
    return [
        _render(line)
        for line in template.splitlines()
        if "=" in line
        and not line.lstrip().startswith("#")
        and line.partition("=")[0] not in present
    ]


def main() -> int:
    env_file = ROOT / ".env"
    template = (ROOT / ".env.example").read_text(encoding="utf-8")
    if not env_file.exists():
        env_file.write_text(render(template), encoding="utf-8")
        print(".env created (local secrets generated, not displayed)")
        return 0
    existing = env_file.read_text(encoding="utf-8")
    added = missing_lines(template, existing)
    if not added:
        print(".env already complete: left untouched")
        return 0
    separator = "" if existing.endswith("\n") else "\n"
    block = "\n# --- added by `just env-init` ---\n" + "\n".join(added) + "\n"
    env_file.write_text(existing + separator + block, encoding="utf-8")
    names = ", ".join(line.partition("=")[0] for line in added)
    print(f".env completed with {len(added)} missing keys: {names} (values not displayed)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

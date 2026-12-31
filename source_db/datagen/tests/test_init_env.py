import importlib.util
from pathlib import Path
from types import ModuleType


def _load_script() -> ModuleType:
    path = Path(__file__).resolve().parents[3] / "scripts" / "init_env.py"
    spec = importlib.util.spec_from_file_location("init_env", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_render_generates_only_empty_password() -> None:
    rendered = _load_script().render("A=1\nPOSTGRES_PASSWORD=\nSNOWFLAKE_USER=\n# c\n")
    lines = rendered.splitlines()
    assert lines[0] == "A=1"
    assert lines[1].startswith("POSTGRES_PASSWORD=")
    assert len(lines[1]) > len("POSTGRES_PASSWORD=") + 20
    assert lines[2] == "SNOWFLAKE_USER="
    assert lines[3] == "# c"


def test_render_keeps_existing_password() -> None:
    assert _load_script().render("POSTGRES_PASSWORD=keep\n") == "POSTGRES_PASSWORD=keep\n"


def test_missing_lines_only_adds_absent_keys_and_generates_secrets() -> None:
    template = (
        "# c\nPOSTGRES_PASSWORD=\nKAFKA_PORT=9092\nAIRFLOW_DB_PASSWORD=\nAIRFLOW_FERNET_KEY=\n"
    )
    added = _load_script().missing_lines(template, "POSTGRES_PASSWORD=keep\nKAFKA_PORT=1\n")
    keys = [line.partition("=")[0] for line in added]
    assert keys == ["AIRFLOW_DB_PASSWORD", "AIRFLOW_FERNET_KEY"]
    assert all(len(line.partition("=")[2]) > 20 for line in added)


def test_fernet_key_is_32_bytes_of_urlsafe_base64() -> None:
    import base64

    key = _load_script()._fernet_key()
    assert len(base64.urlsafe_b64decode(key)) == 32

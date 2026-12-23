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

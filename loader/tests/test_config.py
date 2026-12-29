from pathlib import Path

import pytest
from pydantic import ValidationError

from datalab_loader.config import ConfigError, LoadMode, TableConfig, load_config

REPO_CONFIG = Path(__file__).parents[1] / "config"


def _table(**overrides: object) -> dict[str, object]:
    return {
        "name": "items",
        "source": "bank.items",
        "target": "ITEMS",
        "primary_key": ["id"],
        "mode": "incremental",
        "watermark_column": "updated_at",
        **overrides,
    }


def test_repository_config_declares_every_source_table() -> None:
    config = load_config(REPO_CONFIG)
    assert set(config.tables) == {
        "accounts", "branches", "card_authorizations", "cards", "customers", "deleted_records",
        "fx_rates", "loans", "transactions",
    }  # fmt: skip
    assert config.tables["transactions"].mode is LoadMode.INCREMENTAL
    assert config.tables["fx_rates"].primary_key == ("rate_date", "base_currency", "quote_currency")
    assert config.tables["deleted_records"].source_schema == "audit"


def test_unknown_key_is_rejected() -> None:
    with pytest.raises(ValidationError, match="extra"):
        TableConfig.model_validate(_table(watermark="updated_at"))


def test_incremental_requires_a_watermark() -> None:
    with pytest.raises(ValidationError, match="watermark_column"):
        TableConfig.model_validate(_table(watermark_column=None))


@pytest.mark.parametrize(
    "field,value",
    [("source", "items"), ("target", "ITEMS; drop table x"), ("primary_key", ['id"'])],
)
def test_identifiers_are_validated(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        TableConfig.model_validate(_table(**{field: value}))


def test_merge_without_watermark_cannot_run_incrementally() -> None:
    table = TableConfig.model_validate(_table(mode="merge", watermark_column=None))
    assert table.supports(LoadMode.MERGE)
    assert not table.supports(LoadMode.INCREMENTAL)


def test_table_name_must_match_file_name(tmp_path: Path) -> None:
    (tmp_path / "tables").mkdir()
    (tmp_path / "loader.yaml").write_text("batch_size: 10\n", encoding="utf-8")
    (tmp_path / "tables" / "other.yaml").write_text(
        "name: items\nsource: bank.items\ntarget: ITEMS\nprimary_key: [id]\nmode: full_refresh\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="must match"):
        load_config(tmp_path)

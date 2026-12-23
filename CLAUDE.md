# CLAUDE.md — datalab

Banc de test bancaire : PostgreSQL (Docker) → loader Python → stage Snowflake → RAW → dbt → bilans.
Données 100 % synthétiques. Contexte complet : [README.md](README.md), décisions : [docs/adr/](docs/adr/).

## Phase en cours
**Phase 1 — Socle** (dépôt, outillage, VS Code, hooks, CI minimale). Phases : voir README.
S'arrêter à la fin de chaque phase : ce qui marche, comment vérifier, ce qui reste, coût consommé.

## Commandes (toujours via just, identiques Windows / CI)
- `just setup` : uv sync + hooks · `just check` : lint + typecheck + test + dbt-parse
- `just fmt` · `just lint` · `just typecheck` · `just test` · `just hooks` · `just dbt-parse`
- Python : toujours `uv run …`, jamais pip. Ajouter une dépendance : `uv add` (ou `uv add --dev`).

## Conventions
- Langue : échanges et docs en français ; code, commits, noms d'objets en anglais.
- Git : une fonctionnalité = une issue, une branche (`feat/<n>-slug`), commits atomiques
  Conventional Commits, une PR. Jamais de push direct sur main (protégée).
- Python 3.13, uv workspace (`loader`, `source_db/datagen`), ruff, mypy strict, pytest.
  Tests nécessitant un service externe : marqueur `@pytest.mark.integration`.
- dbt v2 (`dbt==2.0.20`, binaire Rust installé par uv) — voir ADR 0002.
- Actions GitHub épinglées par SHA.

## Règles
- Ne jamais afficher, journaliser ni committer un secret ; `.env` et clés privées hors Git.
- Vérifier versions et syntaxes dans la doc officielle, pas de mémoire.
- Demander avant toute action coûteuse (warehouse > S, volume L) ou destructrice.
- Ne jamais inventer un résultat ni une mesure ; signaler ce qui n'a pas été testé.
- Solution la plus simple ; pas de Kafka/Airflow/Kubernetes sans accord.
- Mesures : protocole dans README § Expériences (1 variable, baseline, cache contrôlé, ≥ 3 runs).

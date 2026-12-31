# CLAUDE.md — datalab

Banc de test bancaire : PostgreSQL (Docker) → loader Python → stage Snowflake → RAW → dbt → bilans.
Données 100 % synthétiques. Contexte complet : [README.md](README.md), décisions : [docs/adr/](docs/adr/).

## Phase en cours
Phases 1 et 2 terminées. Pas encore de compte Snowflake : **5a** (dbt hors connexion) et
**4a** (loader vers DuckDB local, doublure de Snowflake) sont faites ; restent la phase 3
(Snowflake), 4b (destination Snowflake) et la fin de la phase 5 (exécution réelle).
Ajouts validés : **phase 10 — Kafka** (autorisations carte, ADR 0008 ; rapprochement à faire) et
**phase 11 — Airflow** (ADR 0009, faite). dbt platform : plus tard, avec Snowflake.
S'arrêter à la fin de chaque phase : ce qui marche, comment vérifier, ce qui reste, coût consommé.

## Commandes (toujours via just, identiques Windows / CI ; just charge .env)
- `just setup` : uv sync + hooks · `just check` : lint + typecheck + test + dbt-parse
- `just fmt` · `just lint` · `just typecheck` · `just test` · `just test-integration` · `just hooks`
- Source : `just env-init` · `just db-up` · `just seed S|M` (`--force`) · `just mutate N` ·
  `just evolve` · `just db-stats` · `just db-psql` · `just db-destroy` (destructif)
- Loader : `just load --table X [--mode M]` · `just load --all` · `just load-status` ·
  `just load-check` · `just load-reset` (supprime la base DuckDB locale)
- Kafka : `just kafka-up` · `just stream N` (`--part`, `--schema-version 2`) · `just kafka-lag` ·
  `just kafka-topics` · `just kafka-down` · `just kafka-destroy` (destructif)
- Airflow : `just airflow-up` · `just airflow-run [dag]` · `just airflow-runs` · `just airflow-down` ·
  `just health` (contrôles sans Airflow) ; DAG dans `orchestration/dags/`, sans import de notre code
- dbt : `just dbt-parse` · `just dbt-compile` (hors connexion) · `just dbt <args>` (Snowflake)
- Python : toujours `uv run …`, jamais pip. Ajouter une dépendance : `uv add` (ou `uv add --dev`).
- Appeler `datagen` ou `loader` hors de just : le `.env` n'est pas chargé (erreur POSTGRES_PASSWORD).

## Conventions
- Langue : échanges et docs en français ; code, commits, noms d'objets en anglais.
- Git : une fonctionnalité = une issue, une branche (`feat/<n>-slug`), commits atomiques
  Conventional Commits, une PR. Jamais de push direct sur main (protégée).
- Python 3.13, uv workspace (`loader`, `source_db/datagen`), ruff, mypy strict, pytest.
  Tests nécessitant un service externe : marqueur `@pytest.mark.integration`.
- dbt v2 (`dbt==2.0.20`, binaire Rust installé par uv) — voir ADR 0002.
- Source : schéma et migrations dans `source_db/datagen/.../sql/` (ADR 0005) ; SQL source lint
  en dialecte postgres (`source_db/.sqlfluff`), le reste en snowflake.
- dbt : contrat RAW = ADR 0006 ; staging `stg_bank__*` en vues ; tests `warn` pour les défauts
  injectés, `error` pour les invariants ; YAML v2 (`data_tests`, `arguments:`, `config:`) ;
  dbt v2 rejette toute clé inconnue au parse (sauf dans profiles.yml, non validé hors connexion).
- Générateur déterministe : tout aléa via `rng_for(seed, *keys)`, jamais `random()` SQL ni `hash()`.
- Actions GitHub épinglées par SHA.

## Règles
- Ne jamais afficher, journaliser ni committer un secret ; `.env` et clés privées hors Git.
- Vérifier versions et syntaxes dans la doc officielle, pas de mémoire.
- Demander avant toute action coûteuse (warehouse > S, volume L) ou destructrice.
- Ne jamais inventer un résultat ni une mesure ; signaler ce qui n'a pas été testé.
- Solution la plus simple ; Kafka et Airflow validés (phases 10-11), pas d'autre brique lourde
  (Kubernetes, Spark…) sans accord.
- Mesures : protocole dans README § Expériences (1 variable, baseline, cache contrôlé, ≥ 3 runs).

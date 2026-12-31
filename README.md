# datalab — modern data stack bancaire

Banc de test versionné et reproductible pour simuler une chaîne de données bancaire
(données 100 % synthétiques) et mesurer méthodiquement les fonctionnalités de Snowflake et dbt.

```mermaid
flowchart LR
    PG[(PostgreSQL<br/>Docker)] -->|datagen<br/>graine fixe| PG
    PG -->|loader Python<br/>YAML, batches| PQ[Parquet]
    K[[Kafka<br/>autorisations carte]] -->|loader<br/>micro-lots| PQ
    PQ -->|PUT| ST[Stage interne<br/>Snowflake]
    ST -->|COPY INTO| RAW[(RAW)]
    RAW --> STG[staging] --> INT[intermediate] --> MART[marts]
    MART --> B[Bilans<br/>BENCHMARK_RESULTS]
    AF{{Airflow<br/>bank_daily, pipeline_health}} -.orchestre et surveille.-> PG
    AF -.-> K
    AF -.-> RAW
```

## Démarrage rapide (Windows ou Linux)

Prérequis : Git, [uv](https://docs.astral.sh/uv/), [just](https://just.systems/),
Docker Desktop (à partir de la phase 2).

```powershell
winget install --id astral-sh.uv --exact
winget install --id Casey.Just --exact
git clone https://github.com/eddy-git-source/modern-data-stack-lab.git
cd modern-data-stack-lab
just setup     # installe Python 3.13, les dépendances verrouillées et les hooks git
just check     # lint + typecheck + tests + dbt parse

# Source PostgreSQL (Docker Desktop démarré)
just env-init  # crée .env (mot de passe local généré, jamais affiché)
just db-up     # PostgreSQL 18.7 sur localhost
just seed S    # 100 k transactions synthétiques (M : 5 M, environ 2 min 20)
just mutate 3  # simule 3 jours : nouvelles transactions, retards, corrections, suppressions
just test-integration

# Loader (destination locale DuckDB en attendant Snowflake)
just load --all   # PostgreSQL -> Parquet -> data/local_warehouse.duckdb (RAW + AUDIT)
just load-status  # derniers chargements

# Flux Kafka des autorisations carte
just kafka-up
just stream 10000
just load --table card_authorizations

# Orchestration Airflow : une journée complète, puis l'interface sur http://127.0.0.1:8080
just airflow-up
just airflow-run bank_daily
just health       # contrôles : derniers chargements, fraîcheur, lag Kafka
```

Détails de la source et catalogue des anomalies injectées : [source_db/README.md](source_db/README.md).
Loader : [loader/README.md](loader/README.md) et [fonctionnement détaillé](docs/loader-fonctionnement.md).

`just` seul liste toutes les commandes. Dans VS Code : installer les extensions recommandées,
puis `Ctrl+Shift+B` lance `just check`.

## Arborescence

| Dossier | Contenu |
|---|---|
| `source_db/` | PostgreSQL (docker compose) et générateur `datagen` |
| `loader/` | Loader générique piloté par YAML |
| `orchestration/` | Airflow : image, DAG `bank_daily` et `pipeline_health` ([README](orchestration/README.md)) |
| `snowflake/` | Infrastructure Snowflake en code (bases, rôles, warehouses, garde-fous) |
| `dbt/` | Projet dbt (staging / intermediate / marts) |
| `experiments/` | Une expérience = `NNN-nom/` avec code et README |
| `docs/adr/` | Décisions d'architecture |
| `docs/bilans/` | Bilans de phase et bilan final |

## État d'avancement

| Phase | Contenu | État |
|---|---|---|
| 0 | Cadrage | ✅ validé |
| 1 | Socle : dépôt, outillage, VS Code, hooks, CI minimale | ✅ [bilan](docs/bilans/phase-01-socle.md) |
| 2 | PostgreSQL Docker et générateur de données | ✅ [bilan](docs/bilans/phase-02-source.md) |
| 3 | Snowflake as code, RBAC, garde-fous de coût | ⏳ |
| 4 | Loader générique, chargement S puis M | 🟡 4a vers DuckDB local : [bilan](docs/bilans/phase-04a-loader-local.md) ; 4b (Snowflake) à faire |
| 5 | Projet dbt : modèles, tests, documentation | 🟡 5a hors connexion : [bilan](docs/bilans/phase-05a-dbt-offline.md) |
| 6 | CI/CD complète et dbt platform | ⏳ |
| 7 | Expériences Snowflake | ⏳ |
| 8 | Expériences dbt | ⏳ |
| 9 | Bilan final | ⏳ |
| 10 | Streaming : Kafka (autorisations carte) | 🟡 flux local : [bilan](docs/bilans/phase-10-kafka.md) ; rapprochement et connecteur Snowflake à faire |
| 11 | Orchestration : Airflow | ✅ en local et en CI : [bilan](docs/bilans/phase-11-airflow.md) ; `dbt build` avec Snowflake |

## Expériences — protocole de mesure

Une seule variable modifiée à la fois, baseline explicite ; `USE_CACHED_RESULT = FALSE` et cache
warehouse contrôlé (froid / chaud) ; au moins 3 exécutions (médiane, dispersion) ; durée, octets
et partitions scannés, spilling, crédits estimés, collectés par `QUERY_TAG` dans
`BENCHMARK_RESULTS`. Un résultat neutre ou négatif est un résultat valable.

# Architecture Decision Records

Une décision par fichier `NNNN-titre.md` : Statut, Contexte, Décision, Alternatives écartées,
Conséquences. Une décision remplacée n'est pas supprimée : son statut devient
« Remplacée par NNNN ».

| ADR | Titre | Statut |
|---|---|---|
| [0001](0001-monorepo-uv-just.md) | Monorepo, uv et just | Acceptée |
| [0002](0002-dbt-version.md) | Version de dbt : dbt v2 (2.0.20) | Acceptée |
| [0003](0003-git-workflow-and-ci.md) | Workflow Git, dépôt public et CI GitHub Actions | Acceptée |
| [0004](0004-secrets-management.md) | Gestion des secrets | Acceptée |
| [0005](0005-synthetic-source-design.md) | Conception de la source synthétique | Acceptée |
| [0006](0006-raw-layer-contract.md) | Contrat de la couche RAW | Acceptée |
| [0007](0007-generic-loader.md) | Loader générique : conception | Acceptée (destination Snowflake : phase 4b) |
| [0008](0008-kafka-card-authorizations.md) | Flux Kafka des autorisations carte | Acceptée |
| [0009](0009-airflow-orchestration.md) | Orchestration et surveillance avec Airflow | Acceptée |
| — | Snowflake en code (SQL + Snowflake CLI vs Terraform vs DCM) | Phase 3 |

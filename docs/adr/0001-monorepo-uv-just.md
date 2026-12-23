# 0001 — Monorepo, uv et just

- Statut : Acceptée
- Date : 2026-12-23

## Contexte
Le labo regroupe une source PostgreSQL, un générateur, un loader Python, l'infrastructure
Snowflake, un projet dbt et des expériences. Le poste est sous Windows, la CI sous Linux.
Il faut des installations reproductibles et des commandes identiques partout.

## Décision
- **Monorepo** : `source_db/`, `loader/`, `snowflake/`, `dbt/`, `experiments/`, `docs/`.
- **uv** (0.14) : espace de travail avec deux paquets (`datalab-loader`, `datalab-datagen`) ;
  Python 3.13 épinglé dans `.python-version` ; un seul `uv.lock` multiplateforme, dbt compris.
- **just** (1.60) : lanceur de commandes ; PowerShell sous Windows, sh sous Linux.
  Les hooks, la CI et les tâches VS Code appellent les mêmes recettes.
- Outils Python exécutés par `uv run --frozen` y compris dans pre-commit : une seule source
  de versions (le lockfile).
- Pas de devcontainer pour l'instant.

## Alternatives écartées
- Poetry / pip + venv : pas de gestion de Python, lockfile moins portable ou absent, plus lent.
- make : à installer sous Windows, sensible aux shells et aux tabulations.
- Taskfile : YAML plus verbeux, sans avantage ici.
- Devcontainer : alourdit Docker sous Windows ; à réévaluer si un problème de portabilité survient.

## Conséquences
- Prérequis du poste : `uv` et `just` (winget). `just setup` suffit ensuite.
- Les hooks pre-commit des outils Python ne passent pas par les dépôts de hooks officiels ;
  ils suivent donc les montées de version du lockfile (Dependabot `uv`).

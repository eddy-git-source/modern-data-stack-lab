# 0002 — Version de dbt : dbt v2 (2.0.20)

- Statut : Acceptée
- Date : 2026-12-23

## Contexte
État vérifié le 2026-12-23 dans la documentation officielle :
- **dbt v2** (moteur Fusion renommé « dbt ») est en disponibilité générale depuis septembre 2026,
  support actif jusqu'en septembre 2027. Binaire Rust, adaptateurs intégrés (pilotes ADBC
  téléchargés au premier usage). Paquet PyPI `dbt`. Licence propre à dbt Labs, pas Apache 2.0.
- **dbt OSS** (`dbt-oss`) : distribution Apache 2.0, sans analyse statique, LSP, `dbt lint` ni
  intégration VS Code. Ne peut pas partager un environnement Python avec `dbt`.
- **dbt Core 1.12** : support actif jusqu'au 2027-07-15 ; la 1.13 est annoncée comme dernière
  version mineure 1.x.
- Snowflake prend en charge dbt 2.0.0 et dbt Core 1.12.3 pour « dbt Projects on Snowflake ».

Choix exprimé : dernière version de dbt.

## Décision
`dbt==2.0.20` dans le groupe `dev` de `uv.lock`, installé par `uv sync` (pas d'installation
globale, pas de winget).

## Vérifications faites (2026-12-23)
- `uv pip install dbt==2.0.20` sous Windows : OK, `dbt --version` → `dbt 2.0.20`.
  Le paquet n'est publié qu'en archive source sur PyPI.
- `dbt parse` sur un projet minimal avec un profil Snowflake factice : **OK sans connexion**
  (629 ms), produit `manifest.json` et `semantic_manifest.json`. Il peut donc tourner en
  pre-push et en CI sans identifiants.
- Écart doc / binaire : `--static-analysis` (documenté) est refusé par `dbt parse` en 2.0.20.

## Non vérifié (à traiter en phase 5, avant usage)
Support de : microbatch, stratégies incrémentales (merge, delete+insert, insert_overwrite),
snapshots, contracts, dynamic tables Snowflake, modèles Python, semantic layer / MetricFlow,
`--defer` / `state:modified` en pratique. La doc affirme « nearly all of v1.x's capabilities »
sans matrice détaillée.

## Alternatives écartées
- dbt Core 1.12 : licence Apache et fonctionnalités matures, mais branche en fin de vie.
  Conservée comme **comparatif en phase 8** (et repli si une fonctionnalité manque en v2).
- dbt OSS : prive de l'extension VS Code et de l'analyse statique.

## Conséquences
- sqlfluff ne peut pas utiliser le templater dbt (Python) : templater `jinja` avec
  `apply_dbt_builtins`. `dbt lint` (v2) sera évalué en phase 5.
- Validation stricte de v2 : clés YAML inconnues et configurations mal orthographiées échouent
  au parse — bénéfique pour la qualité.
- Licence non Apache : acceptable pour un labo personnel ; à réexaminer pour un usage bancaire.

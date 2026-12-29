# Bilan — Phase 5a : projet dbt hors connexion

- Date : 2026-12-23 · Issue #5
- Coût Snowflake : **0 crédit** (pas de compte Snowflake).
- **Rien n'a été exécuté** sur un entrepôt : ni modèle, ni test de données, ni test unitaire.
  La phase 5 ne sera close qu'après `dbt build` sur Snowflake (après les phases 3 et 4).

## Livré
| Élément | Détail |
|---|---|
| Contrat RAW | ADR 0006 : noms, types, colonnes techniques `_LOADED_AT` / `_BATCH_ID` / `_SOURCE_FILE`, versions multiples, suppressions, évolution de schéma |
| Projet | `dbt_project.yml` (dbt ≥ 2.0 < 3.0), `profiles.yml` sans secret, `packages.yml` (dbt_utils 1.4.2, verrouillé dans `package-lock.yml`) |
| Sources | 8 tables RAW, fraîcheur sur `_loaded_at` (26 h / 50 h ; 4 j / 7 j pour les taux) |
| Staging | 8 vues `stg_bank__*` : dernière version par clé (macro `latest_raw_version`), renommages, normalisations sans perte, `is_deleted` |
| Tests | 42 tests de données (36 `error`, 6 `warn` pour les défauts injectés) + 3 tests unitaires |
| Macros | `generate_schema_name` (PROD : `STAGING` ; dev/CI : `<cible>_STAGING`), `latest_raw_version` |
| Outillage | `just dbt-deps / dbt-parse / dbt-compile / dbt <args>` ; `just check` et la CI compilent le projet ; sqlfluff lint les modèles |

## Vérifié (commandes réellement exécutées)
| Vérification | Résultat |
|---|---|
| `dbt deps` | dbt_utils 1.4.2 installé (compatibilité déclarée `>=1.3.0, <3.0.0`) |
| `dbt parse` | OK, 0 avertissement (validation stricte de v2 : clés YAML et configs acceptées) |
| `dbt compile` | OK : 8 modèles, 42 tests, 3 tests unitaires ; schémas `DATALAB_DEV.DBT_DEV_STAGING` ; `query_tag` sur chaque modèle |
| Analyse statique hors connexion | a détecté un **vrai bug** : `expression_is_true` au niveau colonne produisait `email regexp_like(...)`. Test déplacé au niveau du modèle |
| Validation stricte | une config inventée (`+totally_bogus_config`) est rejetée au parse ; `+query_tag` est accepté |
| `dbt docs generate` | réussit hors connexion (sans les métadonnées de l'entrepôt) |
| sqlfluff (dialecte snowflake, macros chargées) | OK sur modèles et macros |
| `just check` | OK (lint, mypy, 35 tests unitaires Python, dbt compile) |

## Constats
- **Les clés de `profiles.yml` ne sont pas validées hors connexion** : une clé inventée passe.
  La documentation v2 ne nomme pas `private_key_path` (elle montre `private_key`, la clé en
  clair). Il reste à confirmer en phase 3.
- `env_var('X', 'défaut')` ne retombe sur le défaut que si la variable est **absente**, pas si
  elle est vide (cas de `.env` chargé par just). Le profil utilise `env_var('X', '') or 'défaut'`.
- sqlfluff a besoin de `load_macros_from_path` pour rendre les macros du projet. La règle ST06
  (ordre des colonnes) est désactivée pour garder un ordre métier, et `email` est exempté de RF04.

## Non vérifiable sans Snowflake
- Exactitude du SQL à l'exécution (`parse_json`, `object_keys`, `regexp_like`, `qualify`, casts).
- Résultats des tests de données et des tests unitaires ; fraîcheur des sources.
- Authentification (clé privée, plus tard OIDC).

## Reste à faire
- Couches intermediate et marts (soldes quotidiens, exposition crédit, transactions atypiques,
  client 360), snapshot SCD2 des adresses, contracts : à écrire **avec** Snowflake, pour les
  exécuter et les tester au fur et à mesure.
- Exposer `channel` et `preferred_language` dans une PR dédiée (cas d'évolution de schéma).

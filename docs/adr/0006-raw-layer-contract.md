# 0006 — Contrat de la couche RAW

- Statut : Acceptée (à confirmer à la première exécution sur Snowflake, phases 3 et 4).
  Respecté par le loader local (phase 4a), avec un test d'intégration sur les noms, les types et les colonnes techniques.
- Date : 2026-12-23

## Contexte
Le projet dbt est écrit avant le loader (phase 4) et avant Snowflake (phase 3). Les deux
côtés ont besoin d'une interface stable : ce que le loader écrit dans RAW et ce que dbt lit.
Le loader propose trois modes (full refresh, incrémental par watermark, merge) ; dbt ne doit
pas dépendre du mode choisi pour une table.

## Décision

### Emplacement et noms
- Base `DATALAB_<ENV>` (DEV, CI, PROD), schéma `RAW`.
- Une table RAW par table source, **même nom et mêmes noms de colonnes** que dans
  PostgreSQL (`bank.transactions` → `RAW.TRANSACTIONS`, identifiants non quotés).
- `audit.deleted_records` → `RAW.DELETED_RECORDS`.
- Topic Kafka `card.authorizations` → `RAW.CARD_AUTHORIZATIONS` : colonnes du contrat YAML,
  plus `kafka_partition`, `kafka_offset`, `kafka_timestamp` et `payload` (ADR 0008).

### Colonnes techniques (ajoutées par le loader à chaque ligne)
| Colonne | Type Snowflake | Sens |
|---|---|---|
| `_LOADED_AT` | `TIMESTAMP_NTZ` (UTC) | début de l'exécution du loader pour la table : identique pour toutes les lignes d'un lot (précisé en phase 4a, ADR 0007) |
| `_BATCH_ID` | `VARCHAR` | identifiant du lot de chargement (un lot = une exécution du loader pour une table) |
| `_SOURCE_FILE` | `VARCHAR` | nom du fichier Parquet d'origine (`part-NNNNN.parquet`), unique dans un lot |

### Types
| PostgreSQL | RAW Snowflake |
|---|---|
| `bigint`, `integer` | `NUMBER(38,0)` |
| `numeric(p,s)` | `NUMBER(p,s)` |
| `text` | `VARCHAR` |
| `date` | `DATE` |
| `timestamptz` | `TIMESTAMP_NTZ`, **converti en UTC** par le loader |
| `jsonb` (`record_pk`) | `VARCHAR` contenant du JSON (parsé en staging) |

### Sémantique de chargement
- **RAW peut contenir plusieurs versions d'une même ligne source** : c'est le cas en mode
  incrémental (une nouvelle version à chaque modification, et en cas de relecture de la
  fenêtre de recouvrement). En mode merge, il n'y en a qu'une.
- dbt garantit donc, **en staging, une ligne par clé primaire** : la version la plus récente
  selon `updated_at` puis `_loaded_at`. Ce traitement est correct quel que soit le mode.
- **Suppressions physiques** : la source les journalise dans `audit.deleted_records`, chargée
  en incrémental. Le staging marque les lignes concernées (`is_deleted`) au lieu de les retirer :
  l'aval décide, et l'historique reste auditable.
- **Évolution de schéma** : une colonne ajoutée à la source apparaît dans RAW (évolution de
  schéma du loader) ; le staging l'ignore jusqu'à une PR dédiée qui l'expose. C'est le
  parcours réaliste d'une nouvelle colonne : `transactions.channel` et
  `customers.preferred_language` (migration source 002) serviront de cas d'essai.
- **Défauts de qualité** : RAW les conserve tels quels. Le staging ne fait que des
  normalisations sans perte (casse, espaces, types) ; la détection se fait par les tests dbt.

## Conséquences
- Le loader (phase 4) doit produire exactement ces noms, types et colonnes techniques ;
  un test d'intégration le vérifiera.
- La déduplication des versions en staging a un coût (fenêtre sur toute la table RAW) :
  à mesurer en phase 8 (vue, table, incrémental).
- Les doubles écritures métier (même `reference`, identifiants différents) ne sont **pas**
  des versions : elles survivent au staging et sont traitées dans la couche intermediate.

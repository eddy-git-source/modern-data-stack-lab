# datalab-loader

Loader générique piloté par YAML : PostgreSQL (ou toute `Source`) → Parquet → destination.
Fonctionnement et justification étape par étape : [docs/loader-fonctionnement.md](../docs/loader-fonctionnement.md).
Décisions et mesures : [ADR 0007](../docs/adr/0007-generic-loader.md).

Destination actuelle : **DuckDB local** (`data/local_warehouse.duckdb`), qui sert de doublure à
Snowflake (phase 4b) et suit la même sémantique de chargement.

## Utilisation (toujours via just, qui charge `.env`)
```
just load --table transactions                  # mode du YAML
just load --table customers --mode full_refresh # forcer un mode
just load --all                                 # toutes les tables
just load-status                                # derniers chargements (table d'audit)
just load-check                                 # valider la configuration
just load-reset                                 # supprimer la base locale et le staging
```
Code de retour : 0 si tout a réussi, 1 si une table a échoué (les autres continuent), 2 si la
configuration est invalide. Journaux JSON sur la sortie d'erreur.

## Ajouter une table
Créer `config/tables/<nom>.yaml`, où `<nom>` est aussi le nom du fichier :
```yaml
name: transactions
source: bank.transactions      # schéma.table de la source
target: TRANSACTIONS           # table du schéma RAW
primary_key: [transaction_id]  # une ou plusieurs colonnes
mode: incremental              # full_refresh | incremental | merge
watermark_column: updated_at   # obligatoire en incremental
```
Une clé inconnue est rejetée. Les réglages globaux (taille des lots, fichiers, recouvrement,
compression, reprises, destination) sont dans `config/loader.yaml`.

### Source Kafka
`source_type: kafka`, `source: <topic>`, plus les colonnes du message (le contrat) et un bloc
`kafka` (topic de rejet, messages par exécution). Exemple complet :
[config/tables/card_authorizations.yaml](config/tables/card_authorizations.yaml) ; conception :
[ADR 0008](../docs/adr/0008-kafka-card-authorizations.md).

## Modes
| Mode | Effet dans RAW | Usage |
|---|---|---|
| `full_refresh` | contenu remplacé | petites tables de référence |
| `incremental` | une ligne par **version** (clé, watermark) | historique : transactions, clients (SCD2 en dbt) |
| `merge` | une ligne par **clé** | état courant : comptes, cartes, prêts, taux |

## Code
| Module | Rôle |
|---|---|
| `config.py` | modèles pydantic stricts, lecture du YAML |
| `sources/` | `Source` (Protocol), `PostgresSource` (curseur serveur), `KafkaSource` (micro-lots, DLQ, offsets validés après chargement) |
| `stage.py` | écriture Parquet, découpage en fichiers, colonnes techniques |
| `destinations/` | `Destination` (Protocol), `DuckDBDestination` |
| `runner.py` | fenêtre, extraction, chargement, comptages, audit, reprises |
| `cli.py`, `log.py`, `retry.py` | CLI `loader`, journaux JSON, backoff |

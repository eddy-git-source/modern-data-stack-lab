# 0007 — Loader générique : conception

- Statut : Acceptée. La partie locale (DuckDB) est implémentée et mesurée (phase 4a). La
  destination Snowflake (phase 4b) reste à écrire et à vérifier.
- Date : 2026-12-29

## Contexte
Le brief demande un loader écrit pour le labo, et non un outil existant : piloté par YAML,
avec trois modes (full refresh, incrémental par watermark, merge), une mémoire bornée et
des relances idempotentes. Il doit aussi tenir une table d'audit, contrôler les comptages,
journaliser en structuré, réessayer sur les erreurs passagères et suivre l'évolution du
schéma. Enfin, il sépare les interfaces Source et Destination.

Le compte Snowflake n'existe pas encore. Il fallait pourtant tester dès maintenant la
sémantique de chargement : modes, idempotence, audit et évolution de schéma.

## Décision

### Découpage
```
config (YAML, pydantic strict) ─► Runner ─► Source.read_batches ─► ParquetStager ─► Destination.load
                                     │                                                    │
                                     └──────────── comptages + audit ◄────────────────────┘
```
- **Source** et **Destination** sont des `Protocol` : une API, des CSV ou Snowflake se
  branchent sans toucher au runner. Implémentations actuelles : `PostgresSource` et
  `DuckDBDestination`.
- **Configuration** : `loader/config/loader.yaml` (réglages globaux) et un fichier
  `tables/<nom>.yaml` par table. Ajouter une table revient à ajouter un fichier. Une clé
  inconnue est rejetée. Les identifiants sont limités à `^\w+$`, car ils finissent dans du
  SQL généré.

### Extraction et staging
- Curseur serveur PostgreSQL (`fetchmany(batch_size)`) : en mémoire Python, un lot à la fois.
- Les `timestamptz` sont convertis en UTC sans fuseau dans le `SELECT`, et `jsonb` en texte
  (ADR 0006).
- Les lots sont écrits en Parquet compressé (snappy par défaut) dans
  `data/stage/<table>/<batch_id>/part-NNNNN.parquet`, avec un nouveau fichier toutes les
  `rows_per_file` lignes. Les trois colonnes techniques sont ajoutées à ce moment.
- Une extraction vide produit quand même un fichier vide. Il porte le schéma, et un full
  refresh d'une source vide doit vider la cible.
- Les fichiers sont supprimés après le chargement (`keep_staged_files: false`).

### Chargement : une transaction par lot
Les fichiers sont lus dans une table temporaire. Le loader ajoute à la cible les colonnes
apparues à la source, puis :

| Mode | SQL | Relance |
|---|---|---|
| `full_refresh` | `delete` + `insert … by name` | même contenu |
| `incremental` | `insert … by name … where not exists` (même clé **et** même watermark) | 0 ligne écrite |
| `merge` | `merge` sur la clé, dernière version du lot ; mise à jour seulement si le watermark a changé | 0 ligne écrite |

Tout échec annule la transaction, et la cible reste intacte (testé).

### Fenêtre d'extraction (incremental et merge)
- **Borne haute** : l'horloge de la source (`now()` PostgreSQL) au début de l'exécution.
- **Borne basse** : la borne haute du dernier chargement réussi, lue dans l'audit, moins
  `overlap_seconds` (600 s). Le recouvrement rattrape les lignes validées en retard avec un
  `updated_at` plus ancien (ADR 0005).
- **Audit perdu** : on retombe sur le plus grand watermark présent dans la cible. Cette borne
  est plus ancienne, donc on relit davantage, mais l'anti-jointure rend la relecture sans
  effet.
- **Alternative écartée** : partir uniquement du plus grand watermark chargé. Mesuré sur M,
  une table qui ne change pas (accounts, 150 480 lignes) était relue en entier à chaque
  exécution, parce que toutes ses lignes datent des deux minutes du seed.

### Audit, contrôles, journaux, reprises
- `AUDIT.LOAD_RUNS` : une ligne par exécution et par table (lot, mode, statut, fenêtre,
  lignes extraites et écrites, fichiers, comptages source et cible, message d'erreur).
- **Comptage** : en full refresh, le nombre de clés distinctes de la cible doit égaler le
  nombre de lignes de la source. En incremental et en merge, la cible doit en avoir **au
  moins** autant, puisque RAW garde les clés supprimées à la source (ADR 0006). Un écart
  fait échouer l'exécution et l'inscrit dans l'audit.
- **Journaux** : JSON, une ligne par événement. Les clés qui ressemblent à un secret sont
  masquées.
- **Reprises** : backoff exponentiel sur les seules erreurs passagères déclarées par la
  source et la destination. Une extraction reprise repart de zéro, dossier de staging vidé.

### Mémoire
- **Extraction** : bornée par `batch_size`. Pic du processus mesuré à 235 Mo avec 50 000
  lignes par lot, 118 Mo avec 10 000 (M, 5 M de transactions).
- **Chargement DuckDB** : DuckDB tourne dans le même processus et s'autorise par défaut
  80 % de la RAM, soit 1,7 Go mesurés. `memory_limit` (1 Go par défaut) le plafonne, et
  DuckDB déborde sur disque au-delà. Pic mesuré : environ la limite plus 70 Mo.

### Destination Snowflake (phase 4b, non vérifiée)
Même interface et mêmes fichiers. `PUT` vers un stage interne
(`<table>/<batch_id>/`), puis `COPY INTO` une table temporaire avec
`MATCH_BY_COLUMN_NAME`, puis les mêmes ordres `INSERT … WHERE NOT EXISTS` ou `MERGE`.
Chaque syntaxe sera vérifiée dans la documentation Snowflake avant d'être écrite.

## Alternatives écartées
- **dlt, Airbyte ou Meltano** : ils feraient le travail, mais le brief demande un loader
  maîtrisé et instrumenté, utile aux expériences sur le format et la taille des fichiers.
- **`COPY INTO` directement dans la cible** : pas de dédoublonnage ni de merge, et pas
  d'atomicité entre l'évolution de schéma et l'écriture.
- **Un seul fichier YAML pour toutes les tables** : moins lisible dans une PR, et les
  conflits sont plus fréquents.

## Conséquences
- **Évolution de schéma** : seul l'ajout de colonne est géré. Une colonne supprimée à la
  source reste dans RAW et vaut NULL ensuite (`insert by name`, non testé). Un changement de type fait
  échouer le chargement (non testé) : c'est voulu, la décision revient à un humain.
- **Suppressions physiques** : elles ne sont pas propagées par le merge ; elles passent par
  `DELETED_RECORDS` (ADR 0006).
- **Hypothèse** : aucune transaction source ne dure plus longtemps que `overlap_seconds`.
- **Débit d'extraction** : environ 57 000 lignes/s sur M, limité côté Python par la
  conversion des tuples en Arrow. Piste d'expérience : `COPY … TO STDOUT` binaire ou un
  pilote Arrow natif.
- **DuckDB** sert de doublure locale. Ses résultats de temps ne disent rien de Snowflake.

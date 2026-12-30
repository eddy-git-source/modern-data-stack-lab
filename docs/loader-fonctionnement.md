# Loader : fonctionnement et justification, étape par étape

Ce document explique **comment** le loader charge une table et **pourquoi** il procède
ainsi. Les décisions sont résumées dans l'[ADR 0007](adr/0007-generic-loader.md), les mesures
dans le [bilan de la phase 4a](bilans/phase-04a-loader-local.md), et l'usage courant dans
[loader/README.md](../loader/README.md).

État actuel : la destination est une base **DuckDB locale** qui tient le rôle de Snowflake.
La destination Snowflake arrive en phase 4b. Seule l'étape 5 changera (voir la section
« Passage à Snowflake »).

---

## Principe directeur

Un chargement peut échouer, être interrompu ou relancé à tout moment, et le résultat doit
rester juste. Presque tous les choix ci-dessous en découlent. **Relancer n'est jamais
dangereux** : au pire, la relance relit des lignes déjà chargées et n'en écrit aucune.

## Vue d'ensemble

`just load --table transactions` exécute, pour la table demandée :

```mermaid
flowchart LR
    Y[1. Configuration<br/>YAML] --> W[2. Fenêtre<br/>bornes du watermark]
    W --> E[3. Extraction<br/>PostgreSQL, curseur serveur]
    E --> S[4. Staging<br/>fichiers Parquet]
    S --> L[5. Chargement<br/>une transaction]
    L --> C[6. Contrôles, audit<br/>nettoyage]
    A[(AUDIT.LOAD_RUNS)] -. dernière borne .-> W
    C -. une ligne par exécution .-> A
```

| Étape | Code | Données produites |
|---|---|---|
| 1. Configuration | [config.py](../loader/src/datalab_loader/config.py) | objet `LoaderConfig` en mémoire |
| 2. Fenêtre | [runner.py](../loader/src/datalab_loader/runner.py) (`extract_window`, `_loaded_until`) | bornes basse et haute |
| 3. Extraction | [sources/postgres.py](../loader/src/datalab_loader/sources/postgres.py) | paquets Arrow, en mémoire, un à la fois |
| 4. Staging | [stage.py](../loader/src/datalab_loader/stage.py) | `data/stage/<table>/<batch_id>/part-NNNNN.parquet` |
| 5. Chargement | [destinations/duckdb.py](../loader/src/datalab_loader/destinations/duckdb.py) | tables `RAW.<TABLE>` dans `data/local_warehouse.duckdb` |
| 6. Contrôles, audit | `runner.py`, `destinations/duckdb.py` | table `AUDIT.LOAD_RUNS` |

Chaque exécution reçoit un identifiant de lot (`batch_id`) de la forme
`transactions-20261229T175546-1a2b3c4d` : la table, l'heure UTC de début et 8 caractères
aléatoires. On le retrouve dans les fichiers, dans RAW, dans l'audit et dans les journaux.

---

## Étape 1 — Configuration

### Comment ça marche
- `loader/config/loader.yaml` contient les réglages globaux : taille des paquets
  (`batch_size`), taille des fichiers (`rows_per_file`), recouvrement (`overlap_seconds`),
  compression, dossier de staging, reprises et destination.
- `loader/config/tables/<nom>.yaml` décrit une table : source, cible, clé primaire, mode et
  colonne de watermark.
- Les deux sont validés par des modèles pydantic **stricts** :
  - une clé inconnue est rejetée ;
  - le mode `incremental` exige une colonne de watermark ;
  - le nom de la table doit égaler le nom du fichier ;
  - tout identifiant (table, colonnes, schémas) doit respecter `^\w+$`.
- `just load-check` valide la configuration sans rien charger.

### Pourquoi
- **Ajouter une table = ajouter un fichier, pas du code.** Le loader reste générique, et
  l'ajout d'une table se relit facilement dans une PR.
- **Un fichier par table** plutôt qu'un seul gros fichier : les diffs restent lisibles et les
  conflits Git sont plus rares.
- **Validation stricte** : une faute de frappe (`watermark:` au lieu de `watermark_column:`)
  serait sinon ignorée en silence, et la table chargée dans un mode qu'on n'a pas voulu.
- **Identifiants limités à `^\w+$`** : ils finissent dans du SQL généré. Cette contrainte ferme
  la porte à une injection par la configuration.

---

## Étape 2 — Calcul de la fenêtre d'extraction

### Comment ça marche
Pour les modes `incremental` et `merge` :
- **Borne haute** : l'heure actuelle **de PostgreSQL** (`now()`), lue au début de l'exécution.
- **Borne basse** : la borne haute du **dernier chargement réussi** de cette table, lue dans
  `AUDIT.LOAD_RUNS`, **moins 10 minutes** (`overlap_seconds: 600`).
- **Premier chargement** : aucune borne basse, tout est lu.
- **Audit perdu** : la borne basse part du plus grand `updated_at` déjà présent dans la cible.
- **`full_refresh`** : aucune borne basse, toute la table est relue.

L'extraction lit ensuite `updated_at > borne_basse AND updated_at <= borne_haute`.

### Pourquoi
**Ne relire que ce qui a changé.** Sur M (5 M de transactions), un chargement complet prend
140 s. Un chargement incrémental après une journée simulée prend 7,4 s.

**Le recouvrement de 10 minutes** corrige un piège classique. Dans PostgreSQL,
`updated_at = now()` vaut l'heure de **début** de la transaction, pas celle de sa validation :

| Heure | Événement |
|---|---|
| 10:00:00 | une transaction longue commence et écrit `updated_at = 10:00:00` |
| 10:00:05 | le loader passe et note « chargé jusqu'à 10:00:05 » ; la ligne n'est pas encore visible |
| 10:00:10 | la transaction est validée |
| suivant | le loader lit `updated_at > 10:00:05` : **la ligne est perdue pour toujours** |

Relire les 10 dernières minutes rattrape ces lignes. En contrepartie, des lignes déjà
chargées sont relues ; l'étape 5 les rend sans effet.

**L'heure de la source, pas celle du poste.** Les deux horloges peuvent diverger. Les
`updated_at` sont écrits par PostgreSQL, il faut donc comparer avec son heure.

**La dernière borne vient de l'audit, pas des données.** Une première version partait du plus
grand `updated_at` de la cible. Les mesures sur M ont montré qu'une table qui ne change plus
(accounts, 150 480 lignes) était alors **relue entièrement à chaque passage** : toutes ses
lignes datent des deux minutes du seed, donc restent dans les 10 minutes qui précèdent son
plus grand `updated_at`. En partant de l'heure du dernier chargement, on lit 0 ligne.

**Repli si l'audit est perdu.** Le plus grand `updated_at` de la cible est plus ancien que la
dernière borne, donc on relit davantage : c'est sans danger, jamais moins.

**Hypothèse à connaître** : aucune transaction source ne dure plus de 10 minutes. Sinon, il
faut augmenter `overlap_seconds`.

---

## Étape 3 — Extraction depuis PostgreSQL

### Comment ça marche
- Le loader construit un `SELECT` explicite à partir des colonnes lues dans
  `information_schema`, dans l'ordre de la table, avec `psycopg.sql`, qui échappe les
  identifiants.
- **Conversions faites dans la requête** :
  - `timestamptz` est converti en UTC sans fuseau
    (`(col at time zone 'UTC') as col`) ;
  - `jsonb` est converti en texte.
- La requête est lue par un **curseur côté serveur** (curseur nommé) par paquets de
  `batch_size` lignes (50 000). Chaque paquet devient un `RecordBatch` Arrow typé selon le
  contrat RAW : `numeric(p,s)` en décimal exact, `bigint` en entier 64 bits, etc.
- Seules les erreurs de connexion (`OperationalError`) sont réessayées. Après 3 tentatives
  avec attente croissante (1 s, puis 2 s), l'extraction repart de zéro et le dossier de
  staging du lot est vidé.

### Pourquoi
**Mémoire bornée.** Un curseur classique rapatrie tout le résultat avant de rendre la main :
5 M de lignes en mémoire. Le curseur serveur n'en transfère qu'un paquet à la fois. Mesuré
sur M :

| `batch_size` | Durée | Pic mémoire |
|---|---|---|
| 50 000 | 86,5 s | 235 Mo |
| 10 000 | 91,3 s | 118 Mo |

Ce réglage arbitre entre mémoire et vitesse, et la mémoire reste constante quelle que soit la
taille de la table.

**Conversions côté PostgreSQL.** Le contrat RAW (ADR 0006) fixe des horodatages en UTC sans
fuseau. Convertir dans la requête évite toute dépendance au fuseau du poste ou de Python.

**Types exacts.** Un montant `numeric(18,2)` reste un décimal exact, jamais un flottant :
c'est indispensable pour des montants bancaires.

**Ne réessayer que les erreurs passagères.** Une coupure réseau mérite une nouvelle
tentative, une erreur SQL non : elle échouerait à l'identique.

**Limite connue** : le débit d'extraction (environ 57 000 lignes/s) est limité côté Python par
la conversion des lignes en Arrow. Une expérience de la phase 7 pourra comparer un `COPY`
binaire ou un pilote Arrow natif.

---

## Étape 4 — Staging en fichiers Parquet

### Comment ça marche
Chaque paquet est ajouté au fichier Parquet courant, compressé en snappy. Toutes les
`rows_per_file` lignes (1 000 000), un nouveau fichier commence :

```
data/                                   ← non versionné (.gitignore)
├── local_warehouse.duckdb              ← la base RAW locale
└── stage/
    └── transactions/
        └── transactions-20261229T175546-1a2b3c4d/   ← un dossier par lot
            ├── part-00000.parquet
            ├── part-00001.parquet
            └── ...
```

Trois **colonnes techniques** sont ajoutées à chaque ligne :

| Colonne | Valeur |
|---|---|
| `_loaded_at` | heure UTC de début du lot, la même pour toutes ses lignes |
| `_batch_id` | identifiant du lot |
| `_source_file` | nom du fichier (`part-00001.parquet`) |

Une extraction vide produit quand même **un fichier vide**.

À la fin de l'exécution, que le chargement ait réussi ou échoué, le dossier du lot est
supprimé. Les dossiers `data/stage/<table>/` sont donc normalement vides.

**Inspecter les fichiers.** Passer `keep_staged_files: true` dans `loader.yaml`, relancer un
chargement, puis :
```powershell
uv run python -c "import duckdb; print(duckdb.sql(\"from 'data/stage/branches/*/*.parquet' limit 5\"))"
```
Remettre `false` ensuite, sinon les fichiers s'accumulent (environ 150 Mo par chargement
complet de M).

### Pourquoi
**C'est le chemin de chargement en volume de Snowflake.** Insérer ligne à ligne depuis Python
serait très lent et consommerait des crédits pendant tout le transfert. Écrire des fichiers,
les envoyer par `PUT`, puis les charger par `COPY INTO` est la méthode efficace pour des
millions de lignes.

**Découpler la source et la cible.** L'extraction et le chargement n'ont pas besoin d'être
ouverts en même temps, et la mémoire reste bornée : on écrit au fil de l'eau.

**Parquet plutôt que CSV** :
- le fichier porte les types (décimaux, dates, horodatages) ;
- pas d'ambiguïté de format de date, de séparateur ou de guillemets dans les textes ;
- il est compressé par colonnes, donc plus petit à envoyer.

**Plusieurs fichiers de taille bornée.** Snowflake charge les fichiers d'un `COPY` en
parallèle, et un seul fichier énorme ne se parallélise pas. La taille idéale reste à mesurer :
c'est une expérience prévue en phase 7, d'où le réglage `rows_per_file` plutôt qu'une valeur
en dur.

**Un dossier par lot.** Un chargement ne lit que ses propres fichiers, sans jamais mélanger
deux exécutions. Une extraction réessayée vide son dossier avant de recommencer.

**Colonnes techniques** :
- chaque ligne de RAW renvoie à son lot et à son fichier, ce qui sert à l'audit et au
  diagnostic ;
- dbt s'en sert : `_loaded_at` départage deux versions d'une même ligne en staging et mesure
  la fraîcheur des sources.

**Fichier vide pour une extraction vide.** Il porte le schéma, et un full refresh d'une source
vide doit **vider** la cible, pas la laisser inchangée.

**Suppression après usage.** Les fichiers se recréent à partir de la source. Les garder par
défaut remplirait le disque.

**Limite connue** : si l'extraction échoue définitivement, son dossier partiel peut rester
sur le disque. `just load-reset` le supprime.

---

## Étape 5 — Chargement dans la cible, en une transaction

### Comment ça marche
Tout se passe dans **une seule transaction** (`DuckDBDestination.load`) :

1. **Lecture des fichiers** dans une table temporaire :
   `create temp table _staging as select * from read_parquet([...])`.
2. **Création et évolution de la cible** (`_ensure_target`) :
   - la table `RAW.<TABLE>` est créée si elle n'existe pas, avec la structure du staging ;
   - chaque colonne présente dans le staging mais absente de la cible y est ajoutée
     (`alter table … add column`).
3. **Écriture selon le mode** (`_apply`) :

| Mode | SQL | Une relance écrit |
|---|---|---|
| `full_refresh` | `delete from cible`, puis `insert into cible by name from _staging` | le même contenu |
| `incremental` | `insert … by name … where not exists` (même clé **et** même `updated_at`) | 0 ligne |
| `merge` | `merge` sur la clé, avec la dernière version de chaque clé du lot ; mise à jour seulement si `updated_at` a changé, insertion sinon | 0 ligne |

4. **`commit`.** En cas d'erreur à n'importe quel moment, `rollback`.

Les seules erreurs réessayées sont les erreurs d'entrée/sortie de DuckDB. Grâce au rollback,
recommencer est sans risque.

DuckDB est plafonné à `memory_limit: 1GB` et écrit sur disque au-delà.

### Pourquoi
**Une transaction** : tout ou rien. Si on écrivait directement dans la cible et que le
chargement plantait au milieu, RAW contiendrait un lot à moitié chargé. Ici, l'ajout de
colonnes et l'écriture réussissent ensemble ou pas du tout : testé, la cible reste intacte
après un échec.

**Une table temporaire** : elle permet de comparer le lot à ce qui est déjà dans RAW avant
d'écrire. C'est ce qui rend possibles le dédoublonnage et le merge, alors que `COPY INTO` seul
ne sait qu'ajouter.

**Idempotence.** Le recouvrement de l'étape 2, une relance après plantage ou une double
exécution font relire des lignes déjà chargées. La condition `not exists` (incrémental) ou
« seulement si `updated_at` a changé » (merge) rend cette relecture sans effet. Mesuré : une
relance sur M relit 5 M de lignes et n'en écrit aucune. Un orchestrateur qui réessaie
automatiquement a besoin de cette garantie.

**Le choix du mode est un choix de modélisation** :

| Mode | Tables | Ce que RAW garde | Raison |
|---|---|---|---|
| `incremental` | transactions, customers, deleted_records | **toutes les versions** | Un client qui déménage donne deux lignes dans RAW : dbt pourra construire l'historique des adresses (SCD2). Pour les transactions, les corrections et annulations restent traçables, ce qu'une banque exige pour l'audit. |
| `merge` | accounts, cards, loans, fx_rates | **l'état courant** | Seul l'état actuel compte ; garder chaque mise à jour quotidienne des prêts gonflerait RAW pour rien. |
| `full_refresh` | branches | une copie complète | 50 lignes : recharger tout est plus simple que gérer un watermark. |

Dans tous les cas, dbt ne garde en staging que la dernière version de chaque clé (ADR 0006).
Le choix du mode ne change donc rien pour l'aval.

**`insert … by name`** : les colonnes sont associées par leur nom, pas par leur position.
Une colonne ajoutée à la source ou un ordre différent ne décale rien.

**Évolution de schéma par ajout seulement.**
- Une colonne nouvelle à la source arrive dans RAW : testé avec `channel`, ajoutée par la
  migration source 002.
- Une colonne supprimée à la source reste dans RAW, à NULL ensuite. Non testé.
- Un changement de type fait échouer le chargement (non testé). C'est volontaire : la
  décision revient à un humain, pas au loader.

**Plafond mémoire.** Par défaut, DuckDB s'autorise 80 % de la RAM : 1,7 Go mesurés pour
5 M de lignes. Plafonné à 1 Go, le pic mesuré est de 1,05 Go, pour environ 2 s de plus.

**Les suppressions ne passent pas par le merge.** Une ligne supprimée à la source reste dans
RAW. Les suppressions sont tracées dans la table `DELETED_RECORDS`, chargée en incrémental, et
dbt marque les lignes concernées (`is_deleted`). L'historique reste ainsi auditable.

---

## Étape 6 — Contrôles, audit, nettoyage

### Comment ça marche
1. **Contrôle des comptages** : le nombre de lignes de la source est comparé au nombre de
   **clés distinctes** de la cible :
   - en `full_refresh`, ils doivent être **égaux** ;
   - en `incremental` et `merge`, la cible doit en avoir **au moins autant**.

   Un écart fait échouer l'exécution (`CountMismatchError`).
2. **Audit** : une ligne dans `AUDIT.LOAD_RUNS`, en cas de succès comme d'échec : lot, table,
   mode, statut, heures de début et de fin, fenêtre, lignes extraites et écrites, nombre de
   fichiers, comptages source et cible, message d'erreur.
3. **Nettoyage** : suppression du dossier de staging du lot.
4. **Journaux** : une ligne JSON par événement (`run started`, `run succeeded`,
   `run failed`, `transient failure, retrying`), sur la sortie d'erreur.
5. **Code de retour** de `loader run` :
   - 0 : tout a réussi ;
   - 1 : au moins une table a échoué ; les suivantes sont quand même chargées ;
   - 2 : configuration invalide ou table inconnue.

Consulter l'audit : `just load-status`. Ou interroger directement la base :
```powershell
uv run python -c "import duckdb; c = duckdb.connect('data/local_warehouse.duckdb', read_only=True); print(c.sql('select _batch_id, count(*) from RAW.TRANSACTIONS group by 1 order by 1'))"
```

### Pourquoi
**Le contrôle des comptages** détecte un chargement incomplet au lieu de le laisser passer en
silence. En incrémental, la cible peut avoir plus de clés que la source, puisque RAW garde les
clés supprimées à la source. Le contrôle est donc moins strict dans ce mode : il détecte une
perte, pas un excédent.

**Le contrôle a lieu après le `commit`.** Un écart signifie que les données sont chargées
mais que l'exécution est marquée en échec. C'est voulu : l'écart est visible et diagnostiquable,
et une relance est sans danger.

**L'audit** :
- il permet de savoir, en cas d'incident, quel lot a chargé quoi, quand et avec quelle
  fenêtre ; c'est la traçabilité minimale attendue en banque ;
- il sert aussi au fonctionnement : sa colonne `watermark_to` est la borne de départ du
  chargement suivant (étape 2) ;
- un échec y est inscrit aussi, pour ne pas disparaître.

**Des journaux JSON** sont lisibles par une machine : on peut filtrer par table ou par lot, et
les envoyer plus tard vers un outil de supervision. Toute clé qui ressemble à un secret
(`password`, `token`, `private_key`…) est masquée, par précaution.

**Continuer après l'échec d'une table** : une table en échec ne bloque pas les autres, et le
code de retour 1 signale le problème à la CI ou à un orchestrateur.

---

## Variante : source Kafka (autorisations carte)

La table `card_authorizations` lit le topic `card.authorizations` au lieu de PostgreSQL
([ADR 0008](adr/0008-kafka-card-authorizations.md), code
[sources/kafka.py](../loader/src/datalab_loader/sources/kafka.py)). Les étapes 4 (Parquet) et
5 (chargement) sont identiques ; les autres changent ainsi :

| Étape | PostgreSQL | Kafka | Pourquoi |
|---|---|---|---|
| 1. Configuration | colonnes lues dans `information_schema` | colonnes **déclarées dans le YAML** (`columns`), plus un bloc `kafka` (DLQ, `max_messages`) | Un topic n'a pas de catalogue : le YAML est le contrat entre le producteur et le loader. |
| 2. Fenêtre | watermark de la source, moins le recouvrement | **offsets validés** du groupe `datalab-loader.<table>`, jusqu'à la fin observée au démarrage, plafonnée à `max_messages` | Kafka tient lui-même la position de lecture. Une exécution est un micro-lot borné, qui se termine. |
| 3. Extraction | `SELECT` par curseur serveur | lecture des messages, **validation de chacun** contre le contrat | Un message non conforme part dans la DLQ (`card.authorizations.dlq`) au lieu de bloquer le flux. |
| 3 bis. Colonnes ajoutées | — | `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `payload` (JSON d'origine) | Traçabilité de chaque ligne ; un champ nouveau du producteur n'est pas perdu avant d'être déclaré. |
| 5. Dédoublonnage | anti-jointure sur (clé, watermark) | idem, **plus à l'intérieur du lot** | Un message renvoyé peut arriver dans le même micro-lot que l'original. |
| 6. Contrôles | comptage source / cible | **pas de comptage** ; suivi par le lag (`just kafka-lag`) | Un topic n'a pas de nombre de lignes comparable (rétention, doublons). |
| 6 bis. Validation | — | `acknowledge()` valide les offsets **après** le chargement réussi, après avoir vidé la DLQ | Au moins une fois + chargement idempotent : un plantage fait relire, jamais perdre ni doubler. |

Producteur, topics et consommateur en détail : [kafka-fonctionnement.md](kafka-fonctionnement.md).

Commandes : `just kafka-up`, `just stream 10000` (publie des autorisations), puis
`just load --table card_authorizations`, et `just kafka-lag` pour le retard du consommateur.

## Choix transversaux

### Interfaces Source et Destination séparées
`Source` et `Destination` sont des `Protocol` Python ([sources/base.py](../loader/src/datalab_loader/sources/base.py),
[destinations/base.py](../loader/src/datalab_loader/destinations/base.py)). Le runner ne
connaît que ces interfaces.

**Pourquoi** :
- remplacer DuckDB par Snowflake ne touche que l'étape 5 ; ajouter une API ou des CSV ne
  touche que l'étape 3 ;
- les tests unitaires utilisent une source en mémoire, et testent tout le circuit sans
  PostgreSQL.

### DuckDB comme doublure de Snowflake
**Pourquoi** : sans compte Snowflake, DuckDB permettait d'**exécuter et tester réellement**
les modes, l'idempotence, l'audit et l'évolution de schéma, au lieu d'écrire du code jamais
lancé. Il lit le Parquet nativement et accepte `MERGE`, `INSERT BY NAME` et les tables
temporaires.

**Limite** : ses temps ne disent rien des performances de Snowflake.

### Passage à Snowflake (phase 4b, non encore écrit)
Seule l'étape 5 change :
1. `PUT` des fichiers du lot vers un stage interne (`<table>/<batch_id>/`) ;
2. `COPY INTO` une table temporaire, en associant les colonnes par leur nom ;
3. les mêmes ordres `INSERT … WHERE NOT EXISTS` ou `MERGE`, dans une transaction.

Chaque syntaxe sera vérifiée dans la documentation Snowflake avant d'être écrite.

## Alternatives écartées

| Alternative | Pourquoi pas (pour l'instant) |
|---|---|
| Un outil existant (dlt, Airbyte, Meltano) | Plus rapide à mettre en place, mais le but est un loader maîtrisé et instrumenté, dont on mesure chaque étape. |
| Capture des changements par le journal PostgreSQL (CDC, Debezium) | Plus fiable que le watermark : pas de recouvrement, suppressions captées nativement. Demande Kafka ou un équivalent, écarté pour l'instant. Bonne évolution future. |
| `COPY INTO` directement dans RAW, en s'appuyant sur l'historique de chargement de Snowflake | Plus simple, mais seulement en ajout pur : ni merge, ni dédoublonnage des lignes relues par le recouvrement. |
| Partir du plus grand `updated_at` de la cible au lieu de l'audit | Relit entièrement les tables qui ne changent pas (mesuré sur M). Conservé seulement comme repli. |
| Insérer ligne à ligne depuis Python | Très lent, et coûteux en crédits Snowflake. |

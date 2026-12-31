# Orchestration — Airflow

Airflow 3.4 orchestre une journée bancaire simulée et surveille le pipeline.
Décision et alternatives : [ADR 0009](../docs/adr/0009-airflow-orchestration.md).

## Démarrage

```powershell
just env-init                 # complète .env avec les secrets Airflow (générés, jamais affichés)
just db-up                    # PostgreSQL, avec des données (`just seed S` la première fois)
just airflow-up               # construit l'image, démarre PostgreSQL + Kafka + Airflow
just airflow-run bank_daily   # une journée complète, attend la fin, affiche chaque tâche
```

Interface web : http://127.0.0.1:8080, sans connexion : port local uniquement, et tout visiteur
est admin (réglage de développement, voir l'ADR).

| Commande | Effet |
|---|---|
| `just airflow-up` | (re)construit l'image et démarre la pile ; attend qu'Airflow soit en bonne santé |
| `just airflow-down` | arrête Airflow (l'historique reste dans PostgreSQL) |
| `just airflow-run [dag]` | déclenche un run par le scheduler, attend, affiche les tâches ; échoue si le run échoue |
| `just airflow-trigger [dag]` | déclenche un run sans attendre |
| `just airflow-runs [dag]` | derniers runs et leur état |
| `just airflow-test [dag]` | débogage : exécute le DAG dans un seul processus, sans scheduler ni pools |
| `just airflow-errors` | fichiers de DAG qui ne s'importent pas |
| `just airflow-logs` | journaux d'Airflow |
| `just health` | les contrôles de santé, depuis le poste, sans Airflow |

## Architecture

```mermaid
flowchart LR
    subgraph airflow[Conteneur datalab-airflow : airflow standalone]
        S[scheduler<br/>LocalExecutor] --> T[tâches BashOperator]
        D[processeur de DAG] --> S
        A[API / interface<br/>127.0.0.1:8080]
    end
    T -->|/opt/datalab-venv/bin| TOOLS[datagen · loader · dbt]
    TOOLS --> PG[(PostgreSQL<br/>base bank)]
    TOOLS --> K[[Kafka<br/>kafka:29092]]
    TOOLS --> W[(data/local_warehouse.duckdb)]
    S --> M[(PostgreSQL<br/>base airflow)]
```

| Élément | Où | Rôle |
|---|---|---|
| Image | [Dockerfile](Dockerfile) | `apache/airflow:3.4.1-python3.13` + nos outils dans `/opt/datalab-venv` |
| Services | [source_db/compose.yaml](../source_db/compose.yaml), profil `orchestration` | `airflow-db-init` (crée base et rôle), `airflow` |
| DAG | [dags/](dags/) | `bank_daily`, `pipeline_health` |
| Code partagé | [dags/datalab_pipeline.py](dags/datalab_pipeline.py) | tables lues dans le YAML du loader, chemins, pool ; sans import d'Airflow, testé |
| Contrôles | [loader/src/datalab_loader/health.py](../loader/src/datalab_loader/health.py) | `loader health` |

### Pourquoi nos outils tournent dans leur propre environnement
Airflow fixe ses propres versions de dépendances. L'image contient pyarrow 25, nous utilisons
pyarrow 27 : installer nos paquets dans l'environnement d'Airflow provoquerait des conflits.
Nos outils sont donc installés à part, depuis le même `uv.lock` que le poste et la CI, et les
tâches les appellent par leur ligne de commande, comme `just`. Airflow n'importe jamais notre
code.

### Pourquoi le dépôt est monté dans le conteneur
Les DAG, la configuration du loader, le projet dbt et l'entrepôt `data/` sont ceux du poste.
Une modification d'un DAG ou du code est prise en compte sans reconstruire l'image (les
paquets sont installés en mode éditable). Le RAW chargé par Airflow est celui que lit
`just load-status`.

## DAG `bank_daily`

```mermaid
flowchart LR
    SD[simulate_day] --> PA[publish_authorizations]
    SD --> LP[load_* PostgreSQL<br/>8 tables]
    PA --> LK[load_card_authorizations]
    LP --> DBT[dbt_compile]
    LK --> DBT
    DBT --> H[health_check]
```

| Tâche | Commande | Pourquoi |
|---|---|---|
| `simulate_day` | `datagen mutate --days {{ params.days }}` | une journée de vie de la banque dans la source |
| `publish_authorizations` | `datagen stream --events {{ params.events }}` | le flux carte du jour suivant ; après `simulate_day`, qui avance le calendrier |
| `load_<table>` | `loader run --table <table>` | **une tâche par fichier YAML** du loader : ajouter une table au loader l'ajoute au DAG |
| `dbt_compile` | `dbt deps` puis `dbt compile` | hors connexion jusqu'à Snowflake, puis `dbt build` |
| `health_check` | `loader health` | tourne même après un échec (`all_done`), dit ce qui ne va pas et fait échouer le run |

- **Déclenché à la main** : chaque run avance le calendrier simulé ; planifié, il ferait
  grossir la source sans que personne ne regarde.
- **Paramètres** : `days` (1 à 7) et `events` (nombre d'autorisations), à saisir dans
  l'interface au déclenchement.
- **Reprises** : une nouvelle tentative après une minute, sauf pour `health_check`.
- **Pool `warehouse` à une place** : DuckDB n'accepte qu'un processus écrivain, donc les
  chargements et les contrôles passent l'un après l'autre. Avec Snowflake, le pool grandira.

## DAG `pipeline_health`

Toutes les heures, `loader health` seul, sans rien modifier. La tâche échoue si :

| Contrôle | Échoue quand |
|---|---|
| `last_run` | le dernier chargement d'une table a échoué (un écart de comptage est un échec), ou elle n'a jamais été chargée |
| `freshness` | une table n'a pas eu de chargement réussi depuis 26 heures |
| `kafka_lag` | plus de 50 000 messages publiés pas encore chargés, ou Kafka injoignable |

Le journal de la tâche liste chaque contrôle :
```
OK   last_run   transactions           success
FAIL freshness  accounts               last success 39.5 h ago (max 26.0 h)
OK   kafka_lag  card_authorizations    0 (max 50000; p0=0, p1=0, p2=0)
```
Un échec de `pipeline_health` après une journée sans `bank_daily` est donc normal : les
données ne sont plus fraîches, et c'est exactement ce qu'il doit signaler.

## Points d'attention
- **Ne pas lancer `just load` pendant un run Airflow** : les deux écrivent dans le même
  fichier DuckDB. Le verrou fonctionne entre le poste et le conteneur (vérifié dans les deux
  sens) : le second reçoit une erreur au lieu de corrompre l'entrepôt, mais sa tâche échoue.
- **Position de lecture Kafka partagée** : `just load` et Airflow utilisent le même groupe de
  consommateurs, donc la même position. C'est voulu : un seul RAW.
- **Mémoire** : environ 1,3 Go pour Airflow, en plus de PostgreSQL et Kafka.
- **Linux** : le conteneur tourne avec l'uid `AIRFLOW_UID` (à mettre dans `.env`, comme en
  CI), pour écrire dans le dépôt monté. Sous Windows, inutile.

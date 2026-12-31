# 0009 — Orchestration et surveillance avec Airflow

- Statut : Acceptée (en local et en CI ; `dbt build` attend Snowflake)
- Date : 2026-12-31

## Contexte
Le pipeline se lance jusqu'ici à la main, commande par commande : `just mutate`,
`just stream`, `just load --all`, `just dbt-compile`. Rien ne garantit l'ordre, ne réessaie
une étape en échec, ni ne signale qu'une table n'est plus chargée. Les contrôles existent
déjà, mais restent dispersés : table d'audit du loader, contrôle des comptages, lag Kafka,
tests dbt.

Airflow est l'orchestrateur le plus répandu en banque. Le cadrage validé lui donne deux
rôles : **orchestrer** une journée complète et **surveiller** l'état du pipeline.

## Décision

### Déploiement
- **Airflow 3.4.1**, image officielle `apache/airflow:3.4.1-python3.13`, épinglée par digest
  et étendue par [orchestration/Dockerfile](../../orchestration/Dockerfile).
- **Un seul conteneur, `airflow standalone`**, avec **LocalExecutor** : scheduler,
  processeur de DAG, triggerer et API (interface web) dans le même conteneur.
  - La documentation le présente pour le développement local, sur SQLite. J'ai vérifié
    qu'il fonctionne avec PostgreSQL et LocalExecutor : le journal affiche
    `Loaded executor: LocalExecutor`, et `/api/v2/monitor/health` rapporte les quatre
    composants en bonne santé.
  - `AIRFLOW__CORE__PARALLELISM=4` : quatre tâches au plus en parallèle, ce qui limite le
    nombre de processus et la mémoire. Mesuré : 1,3 Go en marche.
- **Métadonnées** dans une base `airflow` et un rôle `airflow` dédiés, dans le PostgreSQL
  existant. Un service ponctuel (`airflow-db-init`) les crée de façon idempotente avant
  chaque démarrage. Cela évite un conteneur PostgreSQL de plus, et le rôle `airflow` ne
  possède que sa base.
- **Services derrière le profil `orchestration`** du même `source_db/compose.yaml` :
  `just db-up` ne démarre pas Airflow ; `just airflow-up` démarre la pile complète
  (PostgreSQL, Kafka, Airflow) et attend qu'elle soit en bonne santé.
- **Accès** : port `127.0.0.1:8080` uniquement, **sans connexion** : le SimpleAuthManager
  est en mode `simple_auth_manager_all_admins`, et tout visiteur est admin. C'est
  acceptable pour un poste local et inacceptable ailleurs : en production, on mettrait un
  vrai gestionnaire d'authentification (SSO).
- **Secrets** : mot de passe de la base, clé Fernet, secret JWT et clé de l'API sont générés
  par `just env-init` dans le `.env` (y compris sur un `.env` existant, qu'il complète), et
  jamais affichés.

### Nos outils dans l'image
- **Environnement Python séparé** (`/opt/datalab-venv`), installé par uv depuis `uv.lock` :
  datagen, loader et dbt (groupe de dépendances `dbt`, sans les outils de développement).
  - Airflow impose ses propres versions : l'image contient pyarrow 25, nous utilisons
    pyarrow 27. Les mélanger dans le même environnement serait une source de conflits.
  - Airflow **n'importe pas** notre code : les tâches appellent nos commandes
    (`BashOperator`), exactement comme `just`.
- **Le dépôt est monté** sur `/opt/datalab` : DAG, configuration du loader, projet dbt et
  `data/` (l'entrepôt DuckDB) sont ceux du poste. Les paquets sont installés en mode
  éditable : une modification du code est prise en compte sans reconstruire l'image. Seul
  un changement de dépendances demande `just airflow-up`, qui reconstruit.

### DAG
- **`bank_daily`**, déclenché à la main (`just airflow-run`) :
  1. `simulate_day` (`datagen mutate`) ;
  2. `publish_authorizations` (`datagen stream`) ;
  3. **une tâche de chargement par fichier YAML du loader**, branchée sur la bonne étape
     amont selon `source_type` : ajouter une table au loader l'ajoute au DAG ;
  4. `dbt_compile` (hors connexion ; `dbt build` le remplacera avec Snowflake) ;
  5. `health_check` (`loader health`), qui tourne même si un chargement a échoué
     (`trigger_rule=all_done`) pour dire ce qui ne va pas, et fait échouer le run.

  Pas de planification : chaque exécution avance le calendrier simulé, et une planification
  ferait grossir la source sans que personne ne regarde. Paramètres `days` et `events`.
- **`pipeline_health`**, toutes les heures : `loader health` seul, sans rien modifier.
- **Pool `warehouse` à une place** : DuckDB n'accepte qu'un seul processus écrivain. Toutes
  les tâches qui ouvrent l'entrepôt (chargements, contrôles) passent par ce pool, donc
  l'une après l'autre. Avec Snowflake, le pool pourra grandir pour charger en parallèle.
- **Reprises** : une nouvelle tentative après une minute pour chaque tâche, aucune pour les
  contrôles (un contrôle qui échoue doit se voir tout de suite).

### Contrôles (`loader health`)
Une nouvelle commande du loader, utilisable sans Airflow (`just health`). Elle code de
retour 1 dès qu'un contrôle échoue :
- **dernier chargement** de chaque table réussi (un écart de comptage est un échec) ;
- **fraîcheur** : un chargement réussi depuis moins de 26 heures ;
- **lag Kafka** : messages publiés mais pas encore chargés, sous un seuil (50 000).

Les contrôles sont dans le loader et non dans les DAG : ils sont testés unitairement, et
restent les mêmes quel que soit l'orchestrateur.

## Alternatives écartées
| Option | Pourquoi pas |
|---|---|
| docker-compose officiel d'Airflow (CeleryExecutor) | Sa propre base PostgreSQL, Redis et un conteneur par composant, workers compris : Celery sert à répartir les tâches sur plusieurs machines, inutile sur un poste. |
| Un conteneur par composant, en LocalExecutor | Plus proche de la production, mais plus de mémoire et de configuration, sans bénéfice pour un banc de test. À reconsidérer si Airflow passe sur une vraie infrastructure. |
| Installer nos paquets dans l'environnement d'Airflow | Conflits de versions (pyarrow 25 contre 27, entre autres) ; Airflow recommande ses propres contraintes de versions. |
| `KubernetesPodOperator` / `DockerOperator` | Isolation plus forte, mais demande Kubernetes ou l'accès au démon Docker depuis Airflow. Hors du périmètre validé. |
| Cosmos (dbt dans Airflow, une tâche par modèle) | Sa prise en charge de dbt v2 est récente et partielle d'après son changelog (1.16). Une commande `dbt` suffit tant que dbt tourne hors connexion ; à réévaluer avec `dbt build` sur Snowflake. |
| Un consommateur Kafka permanent à côté d'Airflow | Le loader consomme par micro-lots finis (ADR 0008) : une tâche Airflow suffit, et son lag est surveillé. |
| Contrôles écrits dans les DAG | Non testables sans Airflow, et liés à l'orchestrateur. |
| Planifier `bank_daily` chaque jour | Voir plus haut : la source grossirait sans contrôle. |

## Conséquences
- **Mémoire** : Airflow 1,3 Go, Kafka 0,5 Go, PostgreSQL jusqu'à 1,5 Go pendant un
  chargement. La pile tient dans les 7,7 Go alloués à Docker ; aucune hausse n'a été
  nécessaire.
- **Image** : 4,5 Go ; première construction en 3 min 16 s.
- **Entrepôt partagé** : Airflow et le poste écrivent dans le même fichier DuckDB. Le verrou
  fonctionne dans les deux sens (vérifié) : un `just load` lancé pendant un run Airflow
  échoue proprement au lieu de corrompre. Mieux vaut ne pas lancer les deux en même temps.
- **Le groupe de consommateurs Kafka est partagé** avec `just load` : le poste et Airflow
  avancent la même position de lecture. C'est voulu : il n'y a qu'un seul RAW.
- **CI** : un job `airflow` construit l'image, démarre la pile complète, génère le profil S
  et exécute `bank_daily` par le scheduler.
- **Avec Snowflake** : `dbt_compile` devient `dbt build`, et le pool `warehouse` grandit.
  Les identifiants Snowflake d'Airflow seront une clé RSA, jamais un mot de passe
  (ADR 0004).

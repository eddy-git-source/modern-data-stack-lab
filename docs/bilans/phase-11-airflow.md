# Bilan — Phase 11 : orchestration et surveillance avec Airflow

- Date : 2026-12-31 · Issue #13
- Coût Snowflake : **0 crédit** : tout tourne en local et en CI.
- Conception : [ADR 0009](../adr/0009-airflow-orchestration.md) · usage :
  [orchestration/README.md](../../orchestration/README.md).

## Livré
| Élément | Détail |
|---|---|
| Airflow | 3.4.1, un conteneur `standalone` en LocalExecutor ; base et rôle `airflow` dédiés dans le PostgreSQL existant ; profil compose `orchestration` ; interface sur `127.0.0.1:8080` |
| Image | `apache/airflow:3.4.1-python3.13` (digest épinglé) + datagen, loader et dbt dans `/opt/datalab-venv`, depuis `uv.lock` |
| `bank_daily` | journée simulée → flux carte → une tâche de chargement par YAML du loader → `dbt compile` → contrôles ; déclenché à la main, paramètres `days` et `events` |
| `pipeline_health` | contrôles toutes les heures, sans rien modifier |
| `loader health` | nouvelle commande : dernier chargement réussi, fraîcheur (26 h), lag Kafka (50 000) ; code de retour 1 si un contrôle échoue |
| Pool `warehouse` | une place : les écrivains DuckDB passent un par un |
| Secrets | `just env-init` génère mot de passe de base, clé Fernet, secret JWT et clé d'API, et complète un `.env` existant sans toucher aux valeurs présentes |
| Commandes | `just airflow-up / airflow-down / airflow-run / airflow-trigger / airflow-runs / airflow-test / airflow-errors / airflow-logs / health` |
| CI | job `airflow` : pile compose complète, profil S, `bank_daily` par le scheduler, contrôles |

## Vérifié (commandes réellement exécutées)
| Vérification | Résultat |
|---|---|
| `airflow standalone` + PostgreSQL + LocalExecutor | fonctionne (non documenté) : `Loaded executor: LocalExecutor`, les quatre composants en bonne santé |
| Import des DAG | aucune erreur ; 2 DAG, 13 tâches pour `bank_daily` |
| `bank_daily` local (profil M + journées simulées) | réussi en 99 s puis 95 s ; les 9 chargements passent l'un après l'autre (pool) |
| `bank_daily` en CI (profil S, Linux) | réussi en 27 s ; job complet en 3 min 9 s |
| Scénario d'échec : Kafka arrêté | chargements PostgreSQL réussis ; publication en échec après une reprise ; tâches Kafka et dbt en `upstream_failed` ; contrôle exécuté quand même, `kafka_lag unavailable` ; run en échec |
| `pipeline_health` | premier run planifié en échec, à raison (données de 39 h) ; vert après `bank_daily` |
| Codes de retour | `airflow dags test` : 1 en échec, 0 en succès ; `just airflow-run` : idem, par le scheduler |
| Verrou DuckDB poste ↔ conteneur | bloquant dans les deux sens : pas de double écrivain possible |
| Tests | 95 unitaires (9 nouveaux : contrôles, résumé de l'audit, génération du `.env`, aides des DAG), 15 d'intégration (1 nouveau : lag Kafka sur un vrai broker) |
| `just check` | vert |

### Ressources (une mesure, valeurs indicatives)
| Élément | Valeur |
|---|---|
| Mémoire Airflow en marche | 1,1 Go à vide, 1,3 Go après un run |
| Mémoire Kafka / PostgreSQL | 0,5 Go / 1,5 Go après un run |
| Image | 4,5 Go ; première construction 3 min 16 s (couches en cache ensuite) |
| Démarrage de la pile (`just airflow-up`, image construite) | 76 s |

Mémoire Docker : les 7,7 Go déjà alloués suffisent, aucune hausse nécessaire.

## Pas testé
- **`dbt build` dans Airflow** : il faut Snowflake ; seul `dbt compile` tourne.
- **Alertes** (e-mail, Slack) : un échec se voit dans l'interface et le code de retour,
  rien n'est envoyé.
- **Redémarrage d'Airflow pendant un run** : non essayé.
- **Charge** : un seul run à la fois (`max_active_runs=1`), jamais sur le profil L.

## Ce qui reste
- Avec Snowflake : `dbt build` à la place de `dbt compile`, pool `warehouse` agrandi,
  identifiants par clé RSA.
- Le rapprochement autorisations ↔ transactions comptabilisées (suite de la phase 10)
  ajoutera une tâche à `bank_daily`.
- Cosmos (une tâche Airflow par modèle dbt) : à réévaluer avec `dbt build`.

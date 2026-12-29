# Bilan — Phase 10 : flux Kafka des autorisations carte

- Date : 2026-12-29 · Issue #9
- Coût Snowflake : **0 crédit** : tout tourne en local et en CI, vers la destination DuckDB.
- Conception : [ADR 0008](../adr/0008-kafka-card-authorizations.md).

## Livré
| Élément | Détail |
|---|---|
| Kafka | `apache/kafka:4.4.0`, un nœud KRaft, dans `source_db/compose.yaml` derrière le profil `streaming` ; volume persistant ; création automatique des topics désactivée |
| Producteur | `just stream N` (`datagen stream`) : autorisations déterministes sur les cartes actives, clé = carte, producteur idempotent |
| Défauts injectés | refus 6 %, retards 2 %, doublons 0,5 %, messages illisibles 0,1 %, champ `wallet` en schéma v2 |
| Loader | `source_type: kafka`, contrat de colonnes dans le YAML, DLQ, micro-lots (`max_messages`), offsets validés après chargement, `payload` et colonnes `kafka_*` |
| Dédoublonnage | l'anti-jointure incrémentale s'applique aussi à l'intérieur d'un lot (correctif utile aux deux sources) |
| Commandes | `just kafka-up / kafka-down / kafka-destroy / kafka-topics / kafka-lag / stream` |
| CI | service Kafka dans le job `integration`, tests Kafka, enchaînement `stream` + `load --all` (schémas v1 puis v2) |

## Vérifié (commandes réellement exécutées)
| Vérification | Résultat |
|---|---|
| Tests unitaires | 86 réussis, dont 21 nouveaux : générateur du flux, lecture et validation des messages, configuration Kafka, dédoublonnage dans un lot, validation seulement après succès |
| Tests d'intégration | 14 réussis, dont 4 sur un vrai Kafka : doublons et DLQ, chargement en échec sans validation puis relance complète, micro-lots de 100, nouveau champ conservé dans `payload` |
| Premier essai | 5 029 messages publiés (dont 29 doublons et 5 illisibles) ; 4 995 lignes chargées ; relance : 0 message ; lag nul sur les 3 partitions |
| Correctif mesuré | `localhost` vers `127.0.0.1` : chargement de 5 000 messages de 8 s à 1,75 s (tentative IPv6 supprimée) |

### Mesure à 200 000 autorisations (une exécution, valeur indicative)
| Opération | Résultat |
|---|---|
| `just stream 200000` | 200 977 messages (977 doublons, 178 illisibles, 4 020 en retard, 12 075 refus) en 32,6 s |
| Chargement | 200 798 messages lus, **199 822 lignes écrites, soit exactement 200 000 − 178** ; 28,5 s ; pic mémoire 502 Mo |
| Relance | 0 message, 0,4 s |
| Mémoire Docker | Kafka 435 Mo, PostgreSQL 1,5 Go |

## Non testé, ou seulement en partie
- **Perte du broker pendant un lot** : seule une panne de la destination est testée.
- **Plusieurs consommateurs simultanés** sur une même table.
- **Doublons dans la DLQ** : une extraction réessayée peut y renvoyer un message deux fois
  (DLQ en « au moins une fois »).
- **CI Linux** : elle tournera sur la PR.

## Reste à faire
- **Rapprochement** : comptabiliser les autorisations acceptées dans `bank.transactions`
  (migration 003), puis rapprocher les deux en dbt (PR dédiée).
- **Phase 11 — Airflow** : orchestration, surveillance du lag et des chargements.
- **Avec Snowflake** : comparer ce chargement par micro-lots au Snowflake Connector for Kafka
  v4 (Snowpipe Streaming) ; latence et coût.
- **Débit du consommateur** : environ 7 000 messages/s, limité par la validation en Python.
  Piste : la lecture JSON par lots d'Arrow.

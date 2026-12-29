# 0008 — Flux Kafka des autorisations carte

- Statut : Acceptée (en local et en CI ; le connecteur Snowflake n'est pas testé)
- Date : 2026-12-29

## Contexte
Une banque reçoit les **autorisations de paiement par carte** en temps réel depuis le système
monétique : acceptée ou refusée, montant, commerçant. La **comptabilisation** de la
transaction arrive plus tard, dans le core banking (`bank.transactions`). Le banc de test
n'avait jusqu'ici que des sources batch.

Ce flux est l'occasion de reproduire les défauts réels d'un flux, que dbt et le loader doivent
absorber :
- messages renvoyés en double ;
- événements en retard ou dans le désordre ;
- messages illisibles ;
- évolution du schéma côté producteur.

Il servira aussi de base aux expériences Snowpipe Streaming (phase 7).

## Décision

### Infrastructure
- **Kafka 4.4.0**, image officielle `apache/kafka:4.4.0`, un seul nœud en mode KRaft
  (broker et contrôleur dans le même processus, sans ZooKeeper), dans
  `source_db/compose.yaml`.
  - Le service est derrière le profil `streaming` : `just db-up` ne le démarre pas,
    `just kafka-up` si.
  - La configuration est complète et explicite : définir des variables `KAFKA_*` remplace
    les valeurs par défaut de l'image.
  - Deux points d'accès : `127.0.0.1:9092` pour le poste, `kafka:29092` pour les autres
    conteneurs, en prévision d'Airflow.
  - `127.0.0.1` plutôt que `localhost` : sous Windows, `localhost` se résout d'abord en
    IPv6, et chaque connexion perdait environ 2 s (mesuré : un chargement passe de 8 s à
    1,75 s).
- **Création automatique des topics désactivée** : une faute de frappe dans un nom de topic
  doit échouer, pas créer un topic vide. Le producteur crée ses topics :
  `card.authorizations` (3 partitions) et `card.authorizations.dlq` (1 partition).
- **Client Python** : `confluent-kafka` 2.16.2, qui repose sur librdkafka, la bibliothèque C
  de référence. Il est typé (compatible mypy strict) et fourni précompilé pour Windows et
  Python 3.13.

### Producteur : `datagen stream`
- Il produit des événements **déterministes**. Un même triplet (graine, jour, `part`) donne
  les mêmes événements, donc rejouer une partie renvoie les mêmes autorisations, que le
  loader ignore.
- Les autorisations portent sur des cartes actives réelles de PostgreSQL, et sur le jour
  simulé suivant.
- **Clé de message = carte** : les événements d'une même carte arrivent dans l'ordre, sur la
  même partition.
- **Producteur idempotent** (`enable.idempotence`, `acks=all`) : les réessais du producteur
  vers Kafka n'ajoutent aucun doublon. Les doublons injectés simulent un renvoi au niveau de
  l'application, ce qu'aucun réglage Kafka n'empêche.
- **Défauts injectés** (taux par défaut) :

| Défaut | Taux | Traitement |
|---|---|---|
| Refus | 6 % | données métier normales |
| Retard | 2 % | heure de l'événement antérieure de 30 min à 6 h |
| Doublon | 0,5 % | dédoublonnés au chargement |
| Message illisible | 0,1 % | envoyé dans la DLQ |
| Nouveau champ `wallet` | si `--schema-version 2` | conservé dans `payload` |

### Consommateur : `KafkaSource` dans le loader
- **Contrat** : les colonnes et leurs types sont déclarés dans le YAML de la table. Un message
  non conforme (JSON invalide, champ obligatoire absent, type faux, trop de décimales,
  horodatage sans fuseau) part dans la **DLQ**, avec l'erreur dans un en-tête. Il ne bloque
  pas le flux.
  - Sans DLQ configurée, l'exécution échoue : par défaut, rien ne se perd en silence.
- **Champs non déclarés** : ils sont conservés dans la colonne `payload` (le JSON d'origine)
  et signalés dans les journaux. Les colonnes `kafka_partition`, `kafka_offset` et
  `kafka_timestamp` assurent la traçabilité de chaque ligne.
- **Micro-lots** : une exécution lit de l'offset validé jusqu'à la fin observée au démarrage,
  sans dépasser `max_messages`. Les partitions sont assignées explicitement à leur offset
  validé, sans attendre le rééquilibrage du groupe.
- **Au moins une fois, avec un chargement idempotent** :
  - les offsets ne sont validés (`commit`) qu'**après** un chargement réussi, via
    `Source.acknowledge()` ;
  - un plantage avant cette validation fait relire les mêmes messages, et l'anti-jointure sur
    (`authorization_id`, `event_ts`), désormais appliquée aussi **à l'intérieur d'un lot**,
    les ignore ;
  - la DLQ est vidée vers Kafka avant la validation.
- **Pas de contrôle de comptage** : un topic n'a pas de nombre de lignes comparable
  (rétention, doublons). `source_count` reste vide dans l'audit, et le suivi passe par le lag
  du groupe de consommateurs (`just kafka-lag`).
- **Type de source par table** (`source_type: postgres | kafka`). La CLI n'ouvre que les
  sources nécessaires : charger le flux ne demande pas PostgreSQL.

### Mesures (poste local, une exécution, valeur indicative)
| Opération | Volume | Durée | Remarque |
|---|---|---|---|
| `datagen stream` | 200 000 événements, 200 977 messages | 32,6 s | ≈ 6 200 messages/s, génération comprise |
| Chargement | 200 798 messages lus, 199 822 lignes écrites | 28,5 s | ≈ 7 000 messages/s ; pic mémoire 502 Mo |
| Relance | 0 message | 0,4 s | offsets validés, lag nul |

Le chargement est limité par la validation des messages un par un en Python. Pistes : un
parseur JSON plus rapide, ou la lecture JSON par lots d'Arrow.

## Alternatives écartées
- **Avro avec un registre de schémas** : c'est le standard en production. Il ajoute un
  conteneur et un couplage au registre. Le contrat YAML suffit pour un banc de test ; à
  prévoir plus tard comme expérience.
- **Validation automatique des offsets** (`enable.auto.commit`) : un message validé puis non
  chargé serait perdu.
- **Exactement une fois avec les transactions Kafka** : seulement possible de Kafka vers
  Kafka. Vers un entrepôt, la méthode standard est « au moins une fois » combiné à une
  écriture idempotente.
- **Schéma déduit des messages** : une faute de frappe côté producteur créerait une colonne.
  Le contrat explicite force la revue.
- **Capture des changements de PostgreSQL (Debezium)** : c'est un autre besoin (remplacer le
  watermark), gardé pour plus tard.

## Conséquences
- RAW reçoit une table `CARD_AUTHORIZATIONS`, avec les colonnes du contrat, `kafka_*` et
  `payload`, en plus des colonnes techniques de l'ADR 0006.
- **Suites prévues** :
  - comptabiliser les autorisations acceptées dans `bank.transactions` (rapprochement en
    dbt) ;
  - orchestration et surveillance du lag avec Airflow ;
  - avec Snowflake, comparer ce chargement par micro-lots au Snowflake Connector for Kafka v4
    (Snowpipe Streaming).
- **Limites non testées** :
  - plusieurs consommateurs simultanés sur une même table ;
  - perte du broker en cours de lot (seule une erreur de chargement est testée) ;
  - DLQ en « au moins une fois » : une extraction réessayée peut y renvoyer un message en
    double.

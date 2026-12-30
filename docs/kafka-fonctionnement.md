# Kafka : fonctionnement et justification, étape par étape

Ce document explique **comment** le flux des autorisations carte est produit, transporté et
chargé, et **pourquoi** il est construit ainsi. Les décisions sont résumées dans
l'[ADR 0008](adr/0008-kafka-card-authorizations.md), les mesures dans le
[bilan de la phase 10](bilans/phase-10-kafka.md). La partie commune du loader (staging
Parquet, chargement, audit) est décrite dans [loader-fonctionnement.md](loader-fonctionnement.md).

---

## Principe directeur

Un flux de paiements n'est jamais propre : messages renvoyés, arrivés en retard, illisibles,
champs ajoutés par l'émetteur. Le consommateur doit **charger chaque autorisation exactement
une fois dans RAW**, quoi qu'il arrive : plantage au milieu d'un lot, relance, message
invalide. On l'obtient en combinant une livraison **au moins une fois** (les offsets ne sont
validés qu'après un chargement réussi) et un chargement **idempotent** (les doublons sont
éliminés à l'écriture).

## Vue d'ensemble

```mermaid
flowchart LR
    PG[(PostgreSQL<br/>bank.cards)] -->|cartes actives| P[1. Producteur<br/>datagen stream]
    P -->|clé = card_id| T[[2. Topic<br/>card.authorizations<br/>3 partitions]]
    T --> C[3. Consommateur<br/>KafkaSource]
    C -->|message invalide| D[[card.authorizations.dlq]]
    C -->|lots Arrow| L[Parquet → RAW.CARD_AUTHORIZATIONS]
    L -->|chargement réussi| K[4. Commit des offsets]
    K -. position de reprise .-> C
```

| Morceau | Code | Lancé par |
|---|---|---|
| Broker | [source_db/compose.yaml](../source_db/compose.yaml) (service `kafka`) | `just kafka-up` |
| Topics | `ensure_topics` dans [stream.py](../source_db/datagen/src/datalab_datagen/stream.py) | `just stream N` |
| Producteur | [stream.py](../source_db/datagen/src/datalab_datagen/stream.py) | `just stream N` |
| Contrat des messages | [card_authorizations.yaml](../loader/config/tables/card_authorizations.yaml) | — |
| Consommateur | [sources/kafka.py](../loader/src/datalab_loader/sources/kafka.py) | `just load --table card_authorizations` |

Un « topic » (ou sujet) est le flux nommé dans lequel on écrit et on lit.

---

## 1. Le broker

### Comment ça marche
Un seul conteneur `apache/kafka:4.4.0` en mode **KRaft** : le même processus est broker et
contrôleur, sans ZooKeeper. Il est déclaré avec le profil compose `streaming`, donc
`just db-up` ne le démarre pas : il faut `just kafka-up`.

| Réglage | Valeur | Effet |
|---|---|---|
| Écoute `HOST` | `127.0.0.1:9092` | accès depuis le poste (producteur, loader, tests) |
| Écoute `DOCKER` | `kafka:29092` | accès depuis les autres conteneurs (Airflow, phase 11) |
| `AUTO_CREATE_TOPICS_ENABLE` | `false` | un topic inconnu donne une erreur |
| Facteurs de réplication | 1 | un seul nœud |
| Mémoire Java | `-Xms256m -Xmx512m` | environ 435 Mo mesurés en marche |
| Volume `kafkadata` | `/var/lib/kafka/data` | les messages survivent à `just kafka-down` |

### Pourquoi
- **Un nœud KRaft** : c'est le mode standard depuis Kafka 4.0 (ZooKeeper retiré), et le plus
  léger. Un cluster de trois nœuds n'apporterait rien à un banc de test local.
- **Deux adresses d'écoute** : un client Kafka se reconnecte à l'adresse que le broker
  *annonce*. Depuis le poste, cette adresse doit être `127.0.0.1` ; depuis un conteneur, le
  nom du service. Avec une seule adresse, l'un des deux côtés ne pourrait pas se connecter.
- **`127.0.0.1` plutôt que `localhost`** : sous Windows, librdkafka tente d'abord l'IPv6
  (`::1`) et perd environ 2 s par connexion. Mesuré : le chargement de 5 000 messages passe
  de 8 s à 1,75 s.
- **Pas de création automatique** : une faute de frappe dans un nom de topic créerait sinon
  en silence un topic vide, et le loader « réussirait » en lisant 0 message.

## 2. Les topics

### Comment ça marche
Le producteur crée les topics manquants avant de publier (`ensure_topics`, via
l'`AdminClient`) :

| Topic | Partitions | Rôle |
|---|---|---|
| `card.authorizations` | 3 | le flux des autorisations |
| `card.authorizations.dlq` | 1 | les messages rejetés par le consommateur (dead letter queue) |

Chaque message a pour **clé le `card_id`** et pour valeur un JSON compact.

### Pourquoi
- **Clé = `card_id`** : Kafka range toujours une même clé dans la même partition, et l'ordre
  n'est garanti qu'à l'intérieur d'une partition. Toutes les autorisations d'une carte
  restent donc dans l'ordre, ce qui comptera pour détecter des anomalies (rafale de
  paiements sur une carte).
- **3 partitions** : assez pour tester un vrai parallélisme et un suivi des offsets
  partition par partition, sans complexité inutile.
- **Création par le producteur** : c'est lui qui connaît le topic. Le loader, lui, échoue si
  le topic n'existe pas (`topic ... not found`), ce qui est le comportement voulu.
- **Une DLQ à une partition** : son volume est faible (0,1 % des messages) et l'ordre n'y
  importe pas.

## 3. Le producteur (`datagen stream`)

`just stream 10000` publie 10 000 autorisations du **jour simulé suivant** celui de la
base (`--part` pour un second lot du même jour, `--schema-version 2` pour ajouter un champ).

### 3a. Générer les événements (`authorizations`)

#### Comment ça marche
Les autorisations sont tirées sur les **cartes actives réelles** de PostgreSQL
(`select card_id, account_id from bank.cards where status = 'active'`). Tout l'aléa passe
par `rng_for(seed, "authorizations", jour, part)`.

| Champ | Contenu |
|---|---|
| `authorization_id` | UUID v4 tiré du générateur (pas de `uuid4()` système) |
| `event_ts` | heure de l'autorisation, ISO 8601 en UTC |
| `amount` | chaîne à 2 décimales, loi log-normale selon le type de commerçant |
| `currency` | selon le pays du commerçant (GB → GBP, US → USD, sinon EUR) |
| `entry_mode` | `chip`, `contactless`… ; toujours `ecommerce` pour le commerce en ligne |
| `status`, `decline_reason` | environ 6 % de refus, avec un motif |
| `wallet` | uniquement avec `--schema-version 2` |

Environ 2 % des événements sont **en retard** : leur heure est de 30 min à 6 h antérieure à
leur position dans le flux.

#### Pourquoi
- **De vraies cartes** : un `card_id` du flux existe dans `bank.cards`. Le rapprochement
  avec la base et les jointures dbt ont donc un sens.
- **Déterministe** : même graine, même jour, même `--part` donnent exactement les mêmes
  messages. Un incident se rejoue à l'identique, et les mesures sont comparables d'une
  exécution à l'autre.
- **Montant en chaîne** : un `float` JSON perd des centimes (`0.1 + 0.2`). Les montants
  bancaires circulent en texte décimal et sont convertis en `numeric(18,2)` au chargement.

### 3b. Fabriquer les messages (`to_messages`)

#### Comment ça marche
Chaque événement devient un JSON compact, et deux défauts sont injectés :
- **0,5 % de doublons** : le même message est renvoyé 1 à 49 positions plus loin ;
- **0,1 % de messages invalides**, de trois sortes : JSON tronqué, `card_id` absent, ou
  montant `"12,50 EUR"`.

#### Pourquoi
Ce sont les défauts qu'un consommateur réel rencontre : un émetteur qui réessaie après un
délai, un bug de sérialisation, un format régional. Les injecter, à des taux connus, permet
de vérifier que le consommateur les absorbe, et de le mesurer.

### 3c. Publier (`publish`)

#### Comment ça marche
```python
Producer({
    "bootstrap.servers": servers,
    "enable.idempotence": True,   # pas de doublon si le client réessaie un envoi
    "acks": "all",                # l'envoi est confirmé une fois écrit
    "linger.ms": 20,              # regroupe les messages par lots
    "compression.type": "zstd",
})
```
- Si la file locale du client est pleine (`BufferError`), on la laisse se vider puis on
  renvoie.
- Un `flush` final attend toutes les confirmations ; une seule erreur de livraison lève une
  exception.

#### Pourquoi
- **Idempotence** : les doublons du flux sont ceux injectés volontairement en 3b, jamais un
  effet de bord des reprises du client. On sait donc exactement combien il y en a.
- **`acks=all`** : un message confirmé est écrit. Sur un seul nœud la différence est faible,
  mais c'est la valeur à garder en production.
- **`linger.ms` et `zstd`** : envoi par lots compressés. Mesuré : 200 977 messages en 33 s,
  génération comprise.
- **Échec explicite** : un envoi partiel ne passe jamais en silence.

## 4. Le consommateur (`KafkaSource`)

C'est une nouvelle implémentation de l'interface `Source` du loader. Le reste du loader ne
change pas : staging Parquet, mode incrémental, audit.

### 4a. Le contrat dans le YAML

#### Comment ça marche
```yaml
name: card_authorizations
source_type: kafka
source: card.authorizations
primary_key: [authorization_id]
mode: incremental
watermark_column: event_ts
kafka:
  dead_letter_topic: card.authorizations.dlq
  max_messages: 1000000
columns:
  - {name: authorization_id, type: text, nullable: false}
  - {name: amount, type: numeric, precision: 18, scale: 2, nullable: false}
  # ...
```
La configuration est validée au démarrage : la clé et le watermark doivent être des
colonnes déclarées, et chaque type doit être connu.

#### Pourquoi
Une table PostgreSQL décrit ses colonnes dans `information_schema` ; un topic n'a pas de
catalogue. Le YAML devient donc **le contrat entre le producteur et le loader**. Un Schema
Registry avec Avro ou Protobuf ferait ce travail en production ; il a été écarté ici pour
rester simple (ADR 0008).

### 4b. Lire le topic (`read_batches`, `_assign`)

#### Comment ça marche
1. Un consommateur du groupe `datalab-loader.card_authorizations` est créé, avec
   **`enable.auto.commit: False`**.
2. Pas d'abonnement classique (`subscribe`) : chaque partition est **assignée à la main**
   (`assign`), à son dernier offset validé, ou au début s'il n'y en a pas.
3. Pour chaque partition, la **fin à atteindre** est lue au démarrage (« high watermark »).
   La lecture s'arrête quand toutes les partitions l'ont atteinte, ou à `max_messages`.
4. Les lignes valides sont regroupées en lots Arrow de 50 000, comme pour PostgreSQL.

#### Pourquoi
- **Pas d'auto-commit** : Kafka validerait sinon les offsets à intervalles réguliers, avant
  même que les lignes soient dans RAW. Un plantage perdrait alors des messages.
- **Assignation manuelle** : avec `subscribe`, il faut attendre que le coordinateur du
  groupe distribue les partitions (quelques secondes), et la répartition peut changer en
  cours de route. Ici, un seul chargement par table tourne à la fois : on n'a pas besoin de
  cette mécanique.
- **Fin fixée au départ** : le chargement est un **lot fini**, pas un consommateur qui tourne
  sans fin. Il s'insère dans le même cycle que les tables PostgreSQL : il démarre, charge,
  s'arrête, et peut être lancé par Airflow.
- **`max_messages`** : plafonne la taille d'un lot, donc sa durée et son volume de staging.
  Le reste est lu par l'exécution suivante.

### 4c. Valider chaque message (`parse_message`)

#### Comment ça marche
Chaque message est décodé et confronté au contrat :
- JSON valide et objet attendu ;
- champs obligatoires (`nullable: false`) présents ;
- **types stricts** : un entier doit être un entier JSON, un `numeric(18,2)` refuse
  `"12.345"` (trop de décimales) et `"12,50 EUR"`, un horodatage doit porter un fuseau.

Un message valide devient une ligne, à laquelle s'ajoutent quatre colonnes :

| Colonne | Contenu |
|---|---|
| `kafka_partition`, `kafka_offset` | position exacte du message |
| `kafka_timestamp` | heure d'écriture dans le topic |
| `payload` | le JSON d'origine, intact |

Un message invalide est **republié dans la DLQ**, avec en en-têtes la raison et sa position
d'origine, puis la lecture continue :
```
error: missing required field 'card_id'
source_topic: card.authorizations   source_partition: 0   source_offset: 938
```

#### Pourquoi
- **Valider à l'entrée** : un message mal formé chargé dans RAW casserait le staging dbt plus
  loin, ou y passerait faux. Mieux vaut le refuser tôt, avec une raison lisible.
- **DLQ plutôt qu'échec** : un seul message illisible bloquerait sinon tout le flux
  (« poison pill »). Le message n'est pas perdu : il est examinable et rejouable.
- **Types stricts** : une conversion tolérante (`"12,50"` → 12.5 ?) masquerait des erreurs.
  En banque, un montant douteux se rejette, il ne s'interprète pas.
- **Colonnes Kafka** : chaque ligne de RAW renvoie au message exact qui l'a produite.
- **`payload`** : un champ ajouté par le producteur (`wallet` en version 2) n'est pas perdu
  avant d'être déclaré. Le loader le signale par un avertissement
  (`undeclared fields (kept in payload)`) ; on peut ensuite le promouvoir en colonne, sans
  recharger.

### 4d. Valider les offsets après le chargement (`acknowledge`)

#### Comment ça marche
```
lire → Parquet → chargement dans RAW (une transaction) → contrôles → acknowledge()
                                                                       ├─ flush de la DLQ
                                                                       └─ commit des offsets
```
Le runner appelle `acknowledge()` **seulement** si le chargement et les contrôles ont
réussi. Il vide d'abord la DLQ : si un message rejeté n'a pas pu y être écrit, rien n'est
validé. Puis il valide, en mode synchrone, l'offset suivant le dernier message lu de chaque
partition.

#### Pourquoi
C'est le cœur de la fiabilité :
- **Échec avant le commit** : rien n'est validé, la relance relit les mêmes messages. Aucune
  perte.
- **Messages relus** : ils sont éliminés par le mode incrémental, qui dédoublonne sur
  `(authorization_id, event_ts)` par rapport à RAW **et à l'intérieur du lot** (un message
  renvoyé peut arriver dans le même micro-lot que l'original). Aucun doublon.
- **DLQ avant le commit** : valider un offset dont le message rejeté n'est pas arrivé dans la
  DLQ ferait perdre ce message.

Le test d'intégration `test_failed_load_commits_nothing_and_the_rerun_loads_everything_once`
vérifie ce scénario : un chargement
échoue volontairement, aucun offset n'est validé, et la relance charge tout, une seule fois.

### 4e. Contrôles adaptés

#### Comment ça marche
`count()` renvoie `None` : le contrôle des comptages source / cible est sauté pour cette
table. Le suivi se fait par le **lag** du groupe (`just kafka-lag`) et par les journaux
(`kafka batch consumed`, avec les nombres de messages lus et rejetés).

#### Pourquoi
Un topic n'a pas de « nombre de lignes » comparable à une table : il contient des doublons,
des messages invalides, et sa rétention efface les plus anciens. Le bon contrôle est un
bilan : lignes chargées = événements produits − messages invalides. Sur l'essai à 200 000
événements : 199 822 lignes = 200 000 − 178 (voir le bilan de la phase 10).

---

## Observer le flux

Les commandes de lecture utilisent l'outil de Kafka fourni dans l'image. Elles lisent
**sans groupe de consommateurs**, donc ne déplacent pas les offsets du loader. Les
avertissements Java au démarrage sont sans conséquence.

```powershell
# Messages en direct (Ctrl+C pour arrêter) ; ajouter --from-beginning --max-messages 5
# pour voir les premiers messages déjà publiés
docker exec -it datalab-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic card.authorizations --property print.key=true --property print.partition=true --property print.offset=true

# Messages rejetés, avec la raison du rejet dans les en-têtes
docker exec -it datalab-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic card.authorizations.dlq --from-beginning --property print.headers=true

# Journal technique du broker (démarrage, topics, connexions ; pas le contenu des messages)
docker logs -f --tail 50 datalab-kafka
```

Recettes existantes :

| Commande | Montre |
|---|---|
| `just kafka-topics` | les topics et leurs partitions |
| `just kafka-lag` | par partition : offset validé par le loader, fin du topic, retard |
| `just load-status` | les chargements dans l'audit, Kafka compris |

Ces commandes sont à lancer dans PowerShell. Git Bash convertit le chemin `/opt/kafka/...`
en chemin Windows et la commande échoue.

---

## Ce qui n'est pas couvert

- **Perte du broker au milieu d'un lot** : non testée ; seule une panne de la destination
  l'est.
- **Plusieurs chargements simultanés d'une même table** : non pris en charge ;
  l'assignation manuelle suppose un seul consommateur par table.
- **Connecteur Kafka de Snowflake** (Snowpipe Streaming) : alternative à comparer une fois
  le compte disponible.

## Alternatives écartées

| Option | Pourquoi pas maintenant |
|---|---|
| Connecteur Kafka de Snowflake | Pas de compte Snowflake ; et il contournerait le loader, donc l'audit et le contrat commun. À comparer plus tard. |
| Kafka Connect | Un service de plus à opérer, pour un seul flux. |
| Schema Registry, Avro ou Protobuf | Le standard en production ; ici le YAML suffit comme contrat, et le JSON reste lisible. |
| Consommateur permanent (`subscribe` en boucle) | Le chargement en micro-lots s'insère dans le même cycle que PostgreSQL et sera orchestré par Airflow. |
| Transactions Kafka (exactly-once) | Elles ne couvrent que Kafka vers Kafka ; vers RAW, au moins une fois plus idempotence donne le même résultat, plus simplement. |

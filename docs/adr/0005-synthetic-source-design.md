# 0005 — Conception de la source synthétique

- Statut : Acceptée
- Date : 2026-12-23

## Contexte
Le labo a besoin d'une source PostgreSQL réaliste, reproductible et volumineuse (jusqu'à
50 M de transactions), qui produise au fil du temps les cas difficiles d'un système bancaire :
doublons, retards, corrections, suppressions, changements d'adresse, nouvelles colonnes.

## Décision
- **PostgreSQL 18.7** (image officielle) plutôt que 19.0, sortie trop récemment : on privilégie
  une version mûre pour la source. Port exposé sur 127.0.0.1 uniquement.
- **Le générateur possède le schéma** : DDL et migrations numérotées (`sql/migrations/NNN_*.sql`)
  dans le paquet, appliquées par `datagen`. Le conteneur ne fait que faire tourner PostgreSQL.
- **Deux horloges** : temps métier simulé (`booking_ts`) et temps technique réel
  (`created_at`, `updated_at` par trigger).
- **Suppressions** journalisées par trigger dans `audit.deleted_records`, ce qui évite d'avoir
  besoin d'un CDC logique pour les propager.
- **Déterminisme** : un flux numpy indépendant par (graine, table, bloc de 100 k), dérivé par
  `SeedSequence` et CRC32, jamais par `hash()` (salé par processus). Les décisions aléatoires
  de `mutate` sont tirées en Python, pas avec `random()` SQL.
- **Mémoire bornée** : la population est stockée en tableaux d'entiers, et les lignes texte
  sont produites bloc par bloc et chargées par `COPY FROM STDIN`. Les index secondaires sont
  créés après le chargement.
- **Aucune dépendance de génération de données** (pas de Faker) : listes fictives et numpy.
  C'est plus rapide et entièrement déterministe.

## Alternatives écartées
- Faker : lent à grande échelle, et sa sortie dépend de sa version.
- Scripts d'init Docker (`docker-entrypoint-initdb.d`) : exécutés seulement au premier
  démarrage, et difficiles à rejouer et à tester.
- CDC logique (wal2json, Debezium) : hors périmètre, nécessiterait Kafka.

## Conséquences
- Le loader doit gérer le watermark sur `updated_at` avec une fenêtre de recouvrement
  (voir `source_db/README.md`, « Limites connues »).
- Les tests d'intégration utilisent une base dédiée `datagen_test`.

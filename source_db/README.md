# source_db — source PostgreSQL synthétique

PostgreSQL 18.7 dans Docker (`compose.yaml`) et générateur `datagen` (paquet `datalab-datagen`).
Toutes les données sont **100 % synthétiques** : noms tirés de listes fictives, e-mails en
`example.com`, IBAN calculés avec un code banque fictif (99001).

## Commandes

```powershell
just env-init        # crée .env (mot de passe local généré, jamais affiché)
just db-up           # démarre PostgreSQL (localhost uniquement) et attend qu'il soit sain
just seed S          # reconstruit la source au profil S ; `just seed M --force` pour remplacer
just mutate 3        # simule 3 jours ouvrés supplémentaires
just evolve          # applique les migrations de schéma en attente (nouvelles colonnes)
just db-stats        # volumes et état du générateur (JSON)
just db-psql         # console psql
just db-destroy      # DESTRUCTIF : supprime le volume (toutes les données locales)

# Flux Kafka des autorisations carte (ADR 0008, docs/kafka-fonctionnement.md)
just kafka-up        # démarre Kafka (un nœud KRaft, 127.0.0.1:9092)
just stream 10000    # publie 10 000 autorisations du jour simulé suivant (`--part N`, `--schema-version 2`)
just kafka-topics    # topics et partitions
just kafka-lag       # offsets validés et retard des consommateurs
just kafka-down      # arrête Kafka (messages conservés) ; `just kafka-destroy` les supprime
```

## Profils de volume

| Profil | Usage | Clients | Comptes | Transactions | Historique |
|---|---|---|---|---|---|
| T | tests d'intégration | 200 | ~300 | 5 000 | 60 jours |
| S | CI | 2 000 | ~3 000 | 100 000 | 365 jours |
| M | développement | 100 000 | ~150 000 | 5 000 000 | 365 jours |
| L | benchmarks (sur accord) | 1 000 000 | ~1 500 000 | 50 000 000 | 365 jours |

Graine par défaut : 42. Même graine et même profil donnent un contenu identique (test
d'intégration `test_seed_is_deterministic`), hors `created_at` et `updated_at`.

## Modèle

Schéma `bank` : `branches`, `customers`, `accounts`, `cards`, `transactions`, `loans`, `fx_rates`.
Schéma `audit` : `deleted_records` (journal des suppressions), `datagen_state`,
`schema_migrations`.

- **Deux horloges** : `booking_ts` et `value_date` portent le temps métier simulé (historique
  à partir du 2025-01-01). `created_at` et `updated_at` portent le temps réel d'écriture ;
  `updated_at` est maintenu par trigger à chaque modification. Le watermark incrémental du
  loader s'appuiera sur `updated_at`.
- **Montants signés** : débit négatif, crédit positif, dans la devise de la transaction.
- **Taux de change** : base EUR, jours ouvrés uniquement (à compléter en aval le week-end).
- **Suppressions physiques** : un trigger les inscrit dans `audit.deleted_records`
  (`table_name`, `record_pk` en JSON, `deleted_at`).
- `transactions.card_id` n'a pas de clé étrangère : une carte purgée garde son historique.

## Cas réels injectés

| Cas | Où | Taux / volume |
|---|---|---|
| Clients en doublon (même personne, nouvel id, e-mail en majuscules) | customers | 0,3 % |
| E-mail invalide / absent | customers.email | 0,5 % / 0,3 % |
| Pays non ISO (`FRA`, `fr`, `France`, vide) | customers.country_code | 0,2 % |
| Date de naissance aberrante (1900-01-01, 2099-12-31) | customers.birth_date | 0,2 % |
| IBAN à clé de contrôle fausse | accounts.iban | 0,1 % |
| Devise invalide (`eur`, `EURO`, `XXX`, vide) | transactions.currency | 0,1 % |
| Montant nul | transactions.amount | 0,05 % |
| Catégorie marchand manquante | transactions (paiements carte) | 0,1 % |
| Double écriture (même contenu et même `reference`, nouvel id) | transactions | 0,2 % |
| Paiements carte en devise étrangère | transactions | 5 % des paiements carte |
| Devises multiples | accounts | EUR 90 %, USD, GBP, CHF, JPY |
| Arrivée tardive (date métier 1 à 10 jours dans le passé) | `mutate` | 3 % des nouvelles transactions |
| Correction de montant (±10 %) | `mutate` | 0,1 % des transactions des 30 derniers jours |
| Annulation (`status = reversed`) | seed + `mutate` | 0,3 % / 0,05 % |
| Suppression physique | `mutate` | 0,02 % des transactions des 7 derniers jours ; 0,1 % des cartes inactives |
| Changement d'adresse (matière SCD2) | `mutate` | 0,3 % des clients par jour |
| Évolution de schéma | `evolve` (migration 002) | `transactions.channel`, `customers.preferred_language` |
| Mise à jour quotidienne des encours et retards de prêts | `mutate` | tous les prêts actifs ; 1 % de variation des retards |

## Limites connues

- `updated_at = now()` vaut l'heure de **début** de transaction. Une transaction longue validée
  après une extraction peut donc avoir un `updated_at` inférieur au watermark déjà lu. Le
  loader (phase 4) devra relire avec une fenêtre de recouvrement et dédupliquer.
- `mutate` ne crée pas de nouveaux clients ni de nouveaux comptes.
- Le mot de passe de `.env` n'est pris en compte qu'à la création du volume.

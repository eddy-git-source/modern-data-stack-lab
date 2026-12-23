# Bilan — Phase 2 : source PostgreSQL et générateur

- Date : 2026-12-23 · Issue #3 · PR #4
- Coût Snowflake : **0 crédit** (Snowflake non utilisé). CI : gratuite (dépôt public).
- Poste : Windows 10, Docker Desktop 29.9.3 (4 CPU et 7,7 Go alloués à Docker), PostgreSQL 18.7.

## Livré
| Élément | Détail |
|---|---|
| Conteneur | `source_db/compose.yaml` : PostgreSQL 18.7, port 127.0.0.1 uniquement, volume nommé, healthcheck, réglages de chargement massif |
| Schéma | `bank` (branches, customers, accounts, cards, transactions, loans, fx_rates), `audit` (deleted_records, datagen_state, schema_migrations) ; triggers `updated_at` et journal des suppressions |
| Générateur | `datagen seed / mutate / evolve / stats`, profils T / S / M / L, graine fixe (42) |
| Cas réels | doublons, valeurs invalides, multi-devises, retards, corrections, annulations, suppressions, changements d'adresse, évolution de schéma : voir [source_db/README.md](../../source_db/README.md) |
| Secrets | `just env-init` génère le mot de passe local dans `.env` (ignoré par Git) sans l'afficher ; en CI, conteneur de service jetable sans mot de passe |
| Tests | 35 unitaires (dont 2 pour env-init) + 5 d'intégration (base dédiée `datagen_test`) |
| CI | nouveau job `integration` (service PostgreSQL + chaîne seed S → mutate → evolve), ajouté aux checks obligatoires de `main` |
| Docs | ADR 0005, catalogue de la source, CLAUDE.md et README mis à jour |

## Mesures (commandes réellement exécutées, poste local)
Ce ne sont pas des benchmarks au sens du protocole des phases 7 et 8 (1 à 2 exécutions seulement) : ce sont des ordres de grandeur.

| Opération | Résultat |
|---|---|
| `just seed S` | 100 215 transactions ; 3,3 s de génération et chargement (6,9 s avec le démarrage de uv) ; base de 31 Mo |
| `just seed M` (exécution 1) | 5 009 924 transactions en **139,6 s** ; pic mémoire du processus Python : 219 Mo |
| `just seed M` (exécution 2) | mêmes volumes en **162,3 s** ; pic : 214 Mo (écart d'environ 15 % entre exécutions) |
| Débit des transactions (M) | environ 2,3 s par bloc de 100 k lignes, stable sur les 50 blocs |
| Taille M | base de 1 095 Mo, dont 1 021 Mo pour `bank.transactions` (index compris) |
| `just mutate 1` sur M | 11 s : 13 721 nouvelles transactions, 712 corrections, 356 annulations, 70 + 62 suppressions, 301 déménagements, 11 872 prêts mis à jour |
| `just mutate 3` sur S | 4,1 s |
| Tests d'intégration | 5 réussis en 9 à 11 s en local, 2,5 s en CI |

**Mémoire bornée** : le pic reste vers 215 Mo pour 5 M de lignes, car seule la population
(tableaux d'entiers) et un bloc de 100 k lignes sont en mémoire à la fois.

**Extrapolation pour L** (non exécutée, accord requis) : en supposant un débit linéaire,
environ 25 à 30 min de génération et 11 Go de disque. La population de L (1 M de clients)
augmentera le pic mémoire, à mesurer.

## Contrôles de contenu (profil S, requêtes SQL sur la base)
| Contrôle | Valeur |
|---|---|
| Références en double (doubles écritures) | 215, soit exactement le surplus de lignes au-delà de 100 000 |
| Devises invalides / montants nuls / catégories manquantes | 95 / 52 / 34 |
| Paiements carte en devise étrangère | 1 492 |
| Transactions annulées | 337 |
| E-mails clients invalides / absents | 17 / 4 |
| Pays non ISO / dates de naissance aberrantes | 4 / 2 |
| Devises de comptes distinctes | 5 |
| Jours de taux de change | 261 (jours ouvrés de 2025) |
| Après `mutate` : pas de taux le samedi et le dimanche, suppressions présentes dans `audit.deleted_records`, schéma en version 2 après `evolve`, colonne `channel` renseignée | vérifié |

**Déterminisme multiplateforme** : la CI (Linux) produit exactement les mêmes volumes et
compteurs de `mutate` que le poste Windows (100 215 transactions ; 274, 275 et 273 nouvelles
transactions ; 15, 15 et 14 corrections).

## Constats
- La configuration sqlfluff racine (dialecte Snowflake) ne s'applique pas au SQL source : un
  `.sqlfluff` dans `source_db/` impose le dialecte postgres. Le templater ne peut pas être
  changé dans un sous-dossier, ce qui ne gêne pas (aucune balise Jinja).
- sqlfluff a signalé des mots-clés utilisés comme noms de colonnes : renommés en `branch_name`,
  `migration_version` et `migration_name`.
- Appeler `uv run datagen` directement ne charge pas `.env` : il faut passer par `just`.
  Le message d'erreur l'indique.

## Non testé
- Profil L (accord requis).
- Comportement avec un mot de passe modifié après la création du volume : documenté, non testé.

## Comment vérifier vous-même
```powershell
git switch feat/3-source-db; just sync
just db-up
just seed S --force     # environ 7 s
just db-stats
just mutate 3
just test-integration   # 5 passed
```

## Reste à faire
- Fusionner la PR #4.
- Phase 3 : Snowflake en code, RBAC, garde-fous de coût. Il faudra votre compte Snowflake :
  édition, région et accès ACCOUNTADMIN pour l'amorçage.

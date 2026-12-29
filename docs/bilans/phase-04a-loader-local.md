# Bilan — Phase 4a : loader générique vers une destination locale

- Date : 2026-12-29 · Issue #7
- Coût Snowflake : **0 crédit** (pas de compte Snowflake).
- La destination est **DuckDB en local**, une doublure de Snowflake avec la même sémantique
  de chargement. `PUT` et `COPY INTO` restent à faire en phase 4b.
- Conception : [ADR 0007](../adr/0007-generic-loader.md).

## Livré
| Élément | Détail |
|---|---|
| Configuration | `loader/config/loader.yaml` et un YAML par table (8 tables). Clés inconnues rejetées, identifiants validés |
| Interfaces | `Source` et `Destination` en `Protocol` ; `PostgresSource` (curseur serveur) et `DuckDBDestination` |
| Modes | `full_refresh` (branches), `incremental` (transactions, customers, deleted_records), `merge` (accounts, cards, loans, fx_rates) |
| Staging | Parquet compressé (snappy), un nouveau fichier toutes les 1 M lignes, colonnes `_loaded_at`, `_batch_id` et `_source_file` |
| Idempotence | une transaction par lot. Incrémental : anti-jointure sur (clé, watermark). Merge : mise à jour seulement si le watermark a changé |
| Fenêtre | horloge source du dernier chargement réussi moins 600 s de recouvrement ; en l'absence d'audit, plus grand watermark chargé |
| Contrôles | table `AUDIT.LOAD_RUNS` ; comptage de la source et des clés distinctes de la cible ; un écart fait échouer l'exécution |
| Exploitation | journaux JSON (secrets masqués), reprises avec backoff exponentiel, évolution de schéma par ajout de colonnes, plafond mémoire DuckDB |
| CLI | `just load --table X [--mode M]`, `just load --all`, `just load-status`, `just load-check`, `just load-reset` |
| CI | le job `integration` lance les tests du loader, puis un enchaînement seed S, load, mutate, evolve, load, load |

## Vérifié (commandes réellement exécutées)
| Vérification | Résultat |
|---|---|
| Tests unitaires du loader (sans service) | 31 réussis : modes, idempotence, table inactive non relue, audit perdu, nouvelle colonne, reprises, écart de comptage, annulation en cas d'échec, découpage des fichiers, SQL généré |
| Tests d'intégration (PostgreSQL réel, base `loader_test`, profil T) | 5 réussis : premier chargement complet, contrat RAW (noms, types, colonnes techniques), relance sans écriture, mutations (versions et suppressions), colonne `channel` arrivée dans RAW |
| `just check` | OK : lint, mypy strict, tests unitaires et compilation dbt |

### Chargements mesurés (poste local, une exécution par ligne, sans valeur de benchmark)
Temps mesuré par le loader pour chaque table. La durée totale ajoute environ 5 s de
démarrage (uv, imports, connexions).

| Scénario | Volume source | Lignes lues / écrites (transactions) | Durée transactions | Durée totale `load --all` | Pic mémoire |
|---|---|---|---|---|---|
| S, premier chargement | 100 215 tx | 100 215 / 100 215 | 2,9 s | 9,6 s | 222 Mo |
| S, relance | idem | 100 215 / **0** | 2,4 s | 10,7 s | 211 Mo |
| S, après `mutate 1` | 100 488 tx | 100 488 / 296 | 2,8 s | 13,1 s | 211 Mo |
| M, premier chargement (sans plafond DuckDB) | 5 009 924 tx | 5 009 924 / 5 009 924 (6 fichiers) | 124,8 s | 140,2 s | 1 499 Mo |
| M, relance | idem | 5 009 924 / **0** | 107,3 s | 120,5 s | 1 564 Mo |
| M, après `mutate 1`, fenêtre corrigée | 5 050 880 tx | 44 290 / 14 783 | 1,7 s | 7,4 s | 231 Mo |
| M, relance sans changement | idem | 44 290 / **0** | 1,7 s | 7,7 s | 230 Mo |

Notes :
- **Pic mémoire** : maximum de la mémoire de travail des processus Python, échantillonné
  toutes les 200 ms.
- **Relectures** : en S et pour la relance de M, tout est relu parce que les données viennent
  d'être générées et tombent dans la fenêtre de recouvrement de 10 minutes. Ce n'est pas le
  régime normal.
- **Base DuckDB** : 156 Mo après chargement de M.

### Où partent le temps et la mémoire (M, table transactions, une exécution)
| Étape | Réglage | Durée | Pic mémoire du processus |
|---|---|---|---|
| Extraction et Parquet | `batch_size` 50 000 | 86,5 s | 235 Mo |
| Extraction et Parquet | `batch_size` 10 000 | 91,3 s | 118 Mo |
| Chargement DuckDB (incrémental, 5 M lignes) | sans plafond | 9,5 s | 1 729 Mo |
| idem | `memory_limit` 512 Mo | 12,3 s | 588 Mo |
| idem | `memory_limit` 1 Go (défaut retenu) | 11,4 s | 1 050 Mo |
| idem | `memory_limit` 4 Go | 10,0 s | 1 639 Mo |
| Merge, 5 M lignes | `memory_limit` 1 Go | 13,7 s | 1 084 Mo |

Conclusions :
- **L'extraction est bien bornée par la taille du lot.** Elle représente environ 90 % du
  temps d'un chargement complet, à environ 57 000 lignes/s, limitée côté Python.
- **DuckDB occupait la mémoire par défaut**, jusqu'à 80 % de la RAM. Il est désormais
  plafonné à 1 Go, ce qui coûte environ 2 s sur 5 M lignes.

### Deux défauts trouvés par les mesures et corrigés
1. **Fenêtre incrémentale calculée depuis le plus grand watermark chargé.**
   - *Symptôme* : sur M, une table qui ne change pas (accounts, 150 480 lignes) était relue en
     entier à chaque exécution, puisque toutes ses lignes datent des deux minutes du seed.
   - *Correction* : la borne part de l'horloge source du dernier chargement réussi, lue dans
     l'audit.
   - *Effet mesuré* : accounts passe de 150 480 à 0 ligne lue, et `load --all` après une
     journée simulée passe de 17,3 s à 7,4 s (contenus de mutation différents : ordre de
     grandeur seulement).
2. **Mémoire de DuckDB non bornée** : 1,7 Go. Plafond `memory_limit` ajouté (voir ci-dessus).

## Non testé, ou seulement en partie
- **Destination Snowflake** : rien d'écrit. La phase 4b exige un compte.
- **Reprises** : testées avec une source simulée qui échoue, pas sur une vraie coupure
  PostgreSQL.
- **Évolution de schéma** : colonne supprimée à la source et changement de type non testés
  (comportement attendu décrit dans l'ADR 0007).
- **Chargements concurrents de la même table** : non gérés. En local, le verrou du fichier
  DuckDB les empêche.
- **CI Linux** : le nouvel enchaînement du loader n'a pas encore tourné ; il tournera sur la PR.
- **Profil L** : non chargé, il demande votre accord.

## Reste à faire
- **Phase 3** : Snowflake en code (compte requis).
- **Phase 4b** : `SnowflakeDestination` (PUT, COPY INTO, mêmes ordres SQL), authentification
  par clé RSA, `QUERY_TAG`, chargements S puis M mesurés en crédits.
- **Expériences de la phase 7** : taille et nombre de fichiers, Parquet ou CSV, compression,
  et débit d'extraction (`COPY` binaire ou pilote Arrow).

# dbt — projet `datalab`

dbt v2 (`dbt==2.0.20`, installé par uv : ADR 0002), cible Snowflake.
**État : phase 5a — écrit et vérifié hors connexion, jamais exécuté** (pas encore de compte
Snowflake). Rien n'est validé sur des données tant que `dbt build` n'a pas tourné.

## Commandes
```powershell
just dbt-deps       # paquets (dbt_utils)
just dbt-parse      # hors connexion
just dbt-compile    # hors connexion : SQL compilé + analyse statique
just dbt build --select staging   # nécessite Snowflake (phase 3)
```
Le profil (`dbt/profiles.yml`) ne contient aucun secret : tout vient des variables
d'environnement (`.env` en local). Sans elles, des valeurs fictives permettent `parse` et
`compile`.

## Couches et conventions
| Couche | Dossier | Matérialisation | Rôle |
|---|---|---|---|
| sources | `models/staging/bank/_bank__sources.yml` | — | tables RAW (contrat : ADR 0006), fraîcheur sur `_loaded_at` |
| staging | `models/staging/bank/stg_bank__*.sql` | vue | 1 ligne par clé (dernière version RAW), renommages, normalisations sans perte, `is_deleted` |
| intermediate | `models/intermediate/` | vue | à venir : dédoublonnage métier, conversion de devises, validité |
| marts | `models/marts/` | table | à venir : solde quotidien, exposition crédit, transactions atypiques, client 360 |

- Nommage : `stg_<source>__<table>`, colonnes en snake_case ; horodatages suffixés `_utc` ;
  `status` renommé par entité (`transaction_status`…) ; montants signés (débit < 0).
- Schémas : `generate_schema_name` → `STAGING` en prod, `<schéma cible>_STAGING` en dev et CI
  (un schéma par PR en phase 6).
- Toutes les requêtes portent `query_tag = datalab_dbt`.
- Tests : `error` pour les invariants (clés, relations, valeurs fermées) ; `warn` pour les
  défauts injectés volontairement par le générateur (e-mail, pays, date de naissance, devise,
  carte purgée), qui doivent être signalés sans bloquer.
- Tests unitaires : logique de déduplication des versions, marquage des suppressions,
  extraction de la clé JSON (exécutés seulement avec Snowflake).

## Limites connues (hors connexion)
- dbt v2 ne valide pas les clés de `profiles.yml` hors connexion ; `private_key_path` n'est
  pas documenté pour v2 : à confirmer en phase 3.
- Les fonctions Snowflake (`parse_json`, `object_keys`, `regexp_like`…) ne sont vérifiées que
  par sqlfluff et l'analyse statique, pas par une exécution.

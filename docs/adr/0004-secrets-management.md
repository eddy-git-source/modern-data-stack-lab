# 0004 — Gestion des secrets

- Statut : Acceptée (volet Snowflake à confirmer en phase 3)
- Date : 2026-12-23

## Décision
- **Local** : `.env` ignoré par Git, modèle `.env.example` sans valeur. Clés privées hors du
  dépôt (ex. `%USERPROFILE%\.ssh\snowflake\`), référencées par chemin.
- **Comptes de service Snowflake** (`TYPE = SERVICE`) : jamais de mot de passe.
  - CI : fédération d'identité de charge de travail (OIDC GitHub → Snowflake) en priorité.
    Snowflake CLI ≥ 3.11 la prend en charge ; dbt v2 documente `method: workload_identity`.
  - Repli : paire de clés RSA (PKCS#8 chiffrée AES-256 ; dbt v2 refuse 3DES) dans
    GitHub Secrets.
- **Compte humain** : SSO ou mot de passe + MFA ; ACCOUNTADMIN réservé à l'amorçage.
- **Détection** : gitleaks (hook pre-commit + scan CI de l'historique), `detect-private-key`,
  secret scanning et push protection GitHub.

## Conséquences
- Aucun secret n'est demandé ni affiché dans le chat ; on indique où le renseigner
  (`.env`, GitHub Secrets).
- Le sujet OIDC dépend de la branche ou de l'environnement GitHub : à fixer en phase 3/6.

# 0003 — Workflow Git, dépôt public et CI GitHub Actions

- Statut : Acceptée
- Date : 2026-12-23

## Contexte
Compte GitHub gratuit. En dépôt privé avec ce plan, la protection de branche, les rulesets et
les environnements (secrets d'environnement, approbation) ne sont pas disponibles. La CI
principale ne doit pas dépendre d'un plan payant (dbt ou GitHub).

## Décision
- Dépôt **public** `modern-data-stack-lab` : données synthétiques, aucun secret versionné.
- `main` protégée : PR obligatoire, checks `lint`, `test`, `secrets` requis et à jour,
  historique linéaire, pas de force-push ni de suppression, règles appliquées aux admins.
  0 approbation requise (développeur seul : GitHub interdit d'approuver sa propre PR).
- Une fonctionnalité = une issue, une branche `feat/<issue>-slug`, commits Conventional Commits,
  une PR fusionnée en squash.
- Hooks : pre-commit (fichiers, ruff, sqlfluff, gitleaks, garde `main`) et pre-push
  (mypy, pytest unitaire, dbt parse).
- CI : jobs `lint` (mêmes hooks), `test` (mypy, pytest, dbt parse), `secrets` (gitleaks sur tout
  l'historique). Actions épinglées par SHA, Dependabot pour les actions et `uv.lock`.
- Secret scanning et push protection GitHub activés (gratuits en public).
- Phase 6 : déploiement PROD via un environnement GitHub `production` avec approbation.

## Alternatives écartées
- Dépôt privé : pas de protection de branche ni d'environnements sans plan payant.
- GitHub Pro : coût récurrent sans bénéfice pour un labo aux données synthétiques.

## Conséquences
- Tout le contenu est public : vigilance accrue sur les secrets (3 couches : hook local,
  job CI, push protection GitHub).
- Les minutes Actions sont gratuites en dépôt public.

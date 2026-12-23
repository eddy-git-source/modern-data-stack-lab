# Bilan — Phase 1 : socle

- Date : 2026-12-23 · Issue #1 · PR #2
- Coût Snowflake : **0 crédit** (Snowflake non utilisé). GitHub Actions : gratuit (dépôt public).

## Livré
| Élément | Détail |
|---|---|
| Dépôt | `eddy-git-source/modern-data-stack-lab`, public, squash merge uniquement, branche supprimée après fusion |
| Protection de `main` | PR obligatoire, checks `lint` `test` `secrets` requis et à jour, historique linéaire, pas de force-push ni de suppression, appliquée aux admins |
| Sécurité | Secret scanning + push protection GitHub, alertes Dependabot |
| Python | uv 0.14.0, Python 3.13.18, workspace `datalab-loader` + `datalab-datagen`, `uv.lock` (38 paquets) |
| Outils figés | ruff 0.17.8, mypy 2.5 (strict), pytest 9.2.0, sqlfluff 4.6.1, pre-commit 4.7.0, dbt 2.0.20 |
| Commandes | just 1.60.0 : `setup`, `sync`, `fmt`, `lint`, `typecheck`, `test`, `dbt-parse`, `hooks`, `check` |
| Hooks | pre-commit : contrôles fichiers, gitleaks 8.30.1, ruff, sqlfluff, garde `main` · pre-push : mypy, pytest, dbt parse |
| CI | `lint` (mêmes hooks), `test` (mypy, pytest, dbt parse), `secrets` (gitleaks, historique complet). Actions épinglées par SHA |
| VS Code | 12 extensions recommandées (identifiants vérifiés sur le Marketplace), réglages ruff/pytest, tâches just, débogage debugpy |
| Docs | ADR 0001 à 0004, CLAUDE.md, README (Mermaid, démarrage rapide, avancement) |

## Vérifié (commandes réellement exécutées)
| Vérification | Résultat |
|---|---|
| `just check` sous Windows | ruff OK, sqlfluff OK, mypy « no issues in 4 source files », pytest 2 passed, dbt-parse ignoré (pas encore de projet) |
| `pre-commit run --all-files` | tous les hooks OK ; la garde `main` échoue sur `main`, comme prévu |
| Faux jeton GitHub aléatoire indexé | bloqué par gitleaks (règle `github-pat`, valeur masquée) |
| 7 commits sur la branche | hooks pre-commit OK à chaque commit |
| `git push` | hooks pre-push OK : mypy, pytest, dbt parse |
| Push direct sur `main` | refusé par GitHub (GH006, « Changes must be made through a pull request ») |
| CI de la PR #2 | `lint` 18 s, `test` 15 s, `secrets` 28 s (8 commits scannés, aucune fuite) |
| dbt 2.0.20 (projet jetable) | installation Windows OK ; `dbt parse` **sans connexion** OK en 629 ms |

## Constats
- Le flag `--static-analysis`, documenté pour dbt v2, est refusé par `dbt parse` en 2.0.20.
- Le paquet PyPI `dbt` n'est publié qu'en archive source ; l'installation par uv fonctionne
  néanmoins sous Windows et Linux.
- sqlfluff ne peut pas utiliser le templater dbt avec dbt v2 : templater `jinja` retenu.

## Non testé — à vérifier par vous
- Ouverture du projet dans VS Code : installation des extensions recommandées, `Ctrl+Shift+B`
  (`just check`), configurations de débogage.
- Dependabot `uv` : premier passage hebdomadaire non encore observé.

## Comment vérifier vous-même
```powershell
git clone https://github.com/eddy-git-source/modern-data-stack-lab.git
cd modern-data-stack-lab
git switch feat/1-foundation   # avant fusion
just setup
just check
```
Puis ouvrir la PR #2 : les trois checks doivent être verts.

## Reste à faire
- Fusionner la PR #2 (squash).
- Phase 2 : démarrer Docker Desktop.

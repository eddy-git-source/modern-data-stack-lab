# datalab-datagen

Générateur déterministe de données bancaires 100 % synthétiques pour la source PostgreSQL.
Documentation fonctionnelle (profils, modèle, anomalies) : [../README.md](../README.md).

| Module | Rôle |
|---|---|
| `profiles.py` | Profils de volume T / S / M / L |
| `rng.py` | Flux aléatoires indépendants par (graine, clé) |
| `population.py` | Clients, comptes et cartes en tableaux numpy compacts |
| `rows.py` | Émission par blocs des lignes des tables de référence |
| `transactions.py` | Génération vectorisée des transactions (seed et mutate) |
| `anomalies.py` | Taux et fonctions d'injection des défauts |
| `seed.py` / `mutate.py` | Chargement initial / un jour simulé |
| `migrations.py` | Migrations SQL numérotées (`sql/migrations/`) |
| `cli.py` | `datagen seed | mutate | evolve | stats` |

# Backend (FastAPI)

Gestionnaire de dépendances : [uv](https://docs.astral.sh/uv/).

```bash
cd backend
uv sync                                  # installe les dépendances (dev incluses)
uv run uvicorn app.main:app --reload     # http://localhost:8000/health
uv run ruff check . && uv run ruff format --check .
uv run mypy app tests alembic
uv run pytest
```

## Base de données et import Infrabel

```bash
uv run alembic upgrade head                                   # crée ou met à jour le schéma
uv run python -m app.ingest.infrabel donnees/2026-11.csv      # CSV ou zip, plusieurs fichiers possibles
uv run python -m app.ingest.infrabel --force donnees/2026-11.csv
# Avec Docker : docker compose run --rm api alembic upgrade head
```

Tables : `stations` (points d'arrêt, clé = numéro PTCAR), `stop_events` (un passage d'un
train à un point d'arrêt), `daily_stats` (agrégats par jour et par gare, seuil de retard
6 minutes), `import_runs` (journal des imports).

L'import est relançable : le fichier est chargé par `COPY` dans une table temporaire, puis,
dans une seule transaction, les passages des jours présents dans le fichier sont supprimés
et réinsérés, et `daily_stats` est recalculé pour ces jours. Un fichier déjà importé (même
sha256) est sauté sauf avec `--force`. En cas d'erreur, rien n'est modifié et l'échec est
noté dans `import_runs`.

Les tests d'import ont besoin d'une base PostgreSQL jetable (son schéma est effacé) :

```bash
TEST_DATABASE_URL=postgresql+psycopg://user:pass@localhost:5432/weretheylate_test uv run pytest
```

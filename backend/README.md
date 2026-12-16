# Backend (FastAPI)

Gestionnaire de dépendances : [uv](https://docs.astral.sh/uv/).

```bash
cd backend
uv sync                                  # installe les dépendances (dev incluses)
uv run uvicorn app.main:app --reload     # http://localhost:8000/health
uv run ruff check . && uv run ruff format --check .
uv run mypy app tests
uv run pytest
```

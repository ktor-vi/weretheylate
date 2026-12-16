from fastapi import FastAPI

from app.config import settings

app = FastAPI(title="weretheylate API", version="0.1.0")


@app.get("/health")
def health() -> dict[str, str]:
    """Indique que l'API répond."""
    return {"status": "ok", "env": settings.app_env}

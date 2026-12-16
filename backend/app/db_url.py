"""Conversions de l'URL PostgreSQL.

DATABASE_URL (``settings.database_url``) est au format SQLAlchemy
``postgresql+psycopg://`` ; psycopg, utilisé directement pour COPY, veut
``postgresql://``. Les deux formes sont acceptées en entrée.
"""

from app.config import settings


def sqlalchemy_url(url: str | None = None) -> str:
    url = url or settings.database_url
    for prefix in ("postgresql+psycopg://", "postgresql://", "postgres://"):
        if url.startswith(prefix):
            return "postgresql+psycopg://" + url[len(prefix) :]
    raise ValueError(f"URL PostgreSQL non reconnue : {url.split('://')[0]}://…")


def psycopg_url(url: str | None = None) -> str:
    return sqlalchemy_url(url).replace("postgresql+psycopg://", "postgresql://", 1)

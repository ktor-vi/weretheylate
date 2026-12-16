"""Fixtures communes.

Les tests qui touchent PostgreSQL utilisent TEST_DATABASE_URL (base jetable : son
schéma public est effacé à chaque test). Sans cette variable, ils sont sautés.
"""

import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from alembic.config import Config

from alembic import command
from app.db_url import psycopg_url, sqlalchemy_url

BACKEND_DIR = Path(__file__).resolve().parents[1]


def alembic_config(url: str) -> Config:
    config = Config(str(BACKEND_DIR / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", sqlalchemy_url(url))
    return config


@pytest.fixture
def db_url() -> Iterator[str]:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        if os.environ.get("CI"):
            pytest.fail("TEST_DATABASE_URL doit être défini en CI")
        pytest.skip("TEST_DATABASE_URL non défini")
    with psycopg.connect(psycopg_url(url), autocommit=True) as conn:
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
    command.upgrade(alembic_config(url), "head")
    yield url


@pytest.fixture
def conn(db_url: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(psycopg_url(db_url)) as connection:
        yield connection

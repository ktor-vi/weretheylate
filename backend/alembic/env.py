"""Environnement Alembic : l'URL de la base vient de DATABASE_URL."""

from sqlalchemy import create_engine, pool

from alembic import context
from app.db_url import sqlalchemy_url

config = context.config
# Les tests passent leur propre URL via config.set_main_option("sqlalchemy.url", ...).
URL = sqlalchemy_url(config.get_main_option("sqlalchemy.url"))


def run_migrations_offline() -> None:
    context.configure(url=URL, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = create_engine(URL, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()

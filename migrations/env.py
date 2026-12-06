"""Explicit Control Plane migrations, strictly decoupled from runtime service imports."""

import os

from alembic import context
from sqlalchemy import create_engine, pool
from sqlalchemy.engine import URL, make_url

target_metadata = None
_OFFLINE_DEFAULT_DSN = "postgresql+psycopg://offline_compiler/control_plane"


def resolve_database_url(*, offline: bool) -> URL:
    raw_dsn = os.environ.get("CONTROL_PLANE_POSTGRES_DSN")
    if not raw_dsn:
        if offline:
            return make_url(_OFFLINE_DEFAULT_DSN)
        raise RuntimeError(
            "CONTROL_PLANE_POSTGRES_DSN is required for online Control Plane migrations"
        )
    url = make_url(raw_dsn)
    if url.drivername == "postgresql":
        url = url.set(drivername="postgresql+psycopg")
    return url


def run_migrations_offline() -> None:
    context.configure(
        url=resolve_database_url(offline=True),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = create_engine(resolve_database_url(offline=False), poolclass=pool.NullPool)
    try:
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=target_metadata)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()

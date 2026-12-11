import os

import pytest
from sqlalchemy import event, text

from forkline import models  # noqa: F401 - registers Job & Worker on Base.metadata
from forkline.database import Base, engine
from forkline.migrate_db import migrate

TEST_SCHEMA = "forkline_test_schema"


def _set_test_search_path(dbapi_connection, _connection_record):
    with dbapi_connection.cursor() as cur:
        cur.execute(f"SET search_path TO {TEST_SCHEMA}")
    dbapi_connection.commit()


@pytest.fixture(scope="session", autouse=True)
def setup_test_schema():
    """Run all tests in an isolated PostgreSQL schema without touching public tables."""
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {TEST_SCHEMA}"))

    event.listen(engine, "connect", _set_test_search_path)
    prev_pgoptions = os.environ.get("PGOPTIONS")
    os.environ["PGOPTIONS"] = f"-c search_path={TEST_SCHEMA}"
    engine.dispose()

    Base.metadata.create_all(bind=engine)
    migrate()
    yield

    if prev_pgoptions is None:
        os.environ.pop("PGOPTIONS", None)
    else:
        os.environ["PGOPTIONS"] = prev_pgoptions
    event.remove(engine, "connect", _set_test_search_path)
    engine.dispose()


@pytest.fixture(autouse=True)
def clean_tables():
    """Wipe jobs and workers in the isolated test schema before every test."""
    with engine.begin() as conn:
        conn.execute(
            text(
                f"TRUNCATE TABLE {TEST_SCHEMA}.jobs, {TEST_SCHEMA}.workers, {TEST_SCHEMA}.job_events "
                "RESTART IDENTITY CASCADE"
            )
        )

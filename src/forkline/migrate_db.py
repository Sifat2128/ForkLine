
from sqlalchemy import inspect, text

from forkline.database import Base, engine
from forkline import models


def migrate() -> None:
    inspector = inspect(engine)

    existing_columns = {
        column["name"]
        for column in inspector.get_columns("jobs")
    }

    with engine.begin() as connection:
        new_columns = [
            ("queue", "VARCHAR(100) NOT NULL DEFAULT 'default'"),
            ("started_at", "TIMESTAMP WITH TIME ZONE"),
            ("worker_id", "VARCHAR(100)"),
            ("epoch", "INTEGER NOT NULL DEFAULT 0"),
            ("pgid", "INTEGER"),
            ("exit_code", "INTEGER"),
            ("exit_signal", "VARCHAR(32)"),
            ("context_switches", "INTEGER NOT NULL DEFAULT 0"),
            ("preemptions", "INTEGER NOT NULL DEFAULT 0"),
            ("finished_at", "TIMESTAMP WITH TIME ZONE"),
            ("suspended_at", "TIMESTAMP WITH TIME ZONE"),
            ("failure_reason", "TEXT"),
        ]

        for col_name, col_type in new_columns:
            if col_name not in existing_columns:
                connection.execute(
                    text(f"ALTER TABLE jobs ADD COLUMN {col_name} {col_type}")
                )

    # Create any missing tables defined in our SQLAlchemy models.
    # Existing tables and their data are preserved.
    Base.metadata.create_all(bind=engine)

    print("Database migration completed successfully.")


if __name__ == "__main__":
    migrate()

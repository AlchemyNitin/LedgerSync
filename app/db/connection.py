from __future__ import annotations

import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.config import get_settings

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
MIGRATION_LOCK_ID = 74829103  # Fixed advisory lock key to serialize replica startups

_pool_lock = Lock()
_pool: ConnectionPool | None = None


def init_pool(database_url: str | None = None) -> ConnectionPool:
    """Initialize and open the global psycopg ConnectionPool (thread-safe)."""
    global _pool
    with _pool_lock:
        if _pool is None:
            settings = get_settings()
            dsn = database_url or settings.database_url
            _pool = ConnectionPool(
                conninfo=dsn,
                min_size=settings.db_pool_min_size,
                max_size=settings.db_pool_max_size,
                open=True,
                kwargs={"autocommit": False, "row_factory": dict_row},
            )
        return _pool


def get_pool() -> ConnectionPool:
    """Return the initialized ConnectionPool, lazily creating it if needed."""
    if _pool is None:
        return init_pool()
    return _pool


def close_pool() -> None:
    """Close the global ConnectionPool if open."""
    global _pool
    with _pool_lock:
        if _pool is not None:
            _pool.close()
            _pool = None


@contextmanager
def get_connection() -> Iterator[psycopg.Connection]:
    """Yield a pooled psycopg Connection and rollback on unhandled errors."""
    pool = get_pool()
    with pool.connection() as conn:
        try:
            yield conn
        except Exception:
            if not conn.closed and not conn.autocommit:
                conn.rollback()
            raise


def _sha256_text(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def run_migrations(
    database_url: str | None = None,
    migrations_dir: Path | None = None,
) -> list[str]:
    """Apply pending SQL migrations idempotently under a PostgreSQL advisory lock.

    Returns the list of migration filenames newly applied in this run.
    """
    dsn = database_url or get_settings().database_url
    target_dir = migrations_dir or MIGRATIONS_DIR
    migration_files = sorted(target_dir.glob("*.sql"))
    applied_now: list[str] = []

    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (MIGRATION_LOCK_ID,))
        conn.commit()
        try:
            with conn.transaction():
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS schema_migrations (
                        version TEXT PRIMARY KEY,
                        checksum CHAR(64) NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                )

            existing = {
                row[0]: row[1]
                for row in conn.execute(
                    "SELECT version, checksum FROM schema_migrations"
                ).fetchall()
            }

            for sql_path in migration_files:
                version = sql_path.name
                sql_text = sql_path.read_text(encoding="utf-8")
                checksum = _sha256_text(sql_text)

                if version in existing:
                    if existing[version] != checksum:
                        raise RuntimeError(
                            f"Migration checksum mismatch for {version}: "
                            f"expected {existing[version]}, got {checksum}"
                        )
                    continue

                with conn.transaction():
                    conn.execute(sql_text)
                    conn.execute(
                        "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                        (version, checksum),
                    )
                applied_now.append(version)
        finally:
            try:
                conn.execute("SELECT pg_advisory_unlock(%s)", (MIGRATION_LOCK_ID,))
                conn.commit()
            except psycopg.Error:
                pass

    return applied_now


if __name__ == "__main__":
    applied = run_migrations()
    if applied:
        print(f"Applied migrations: {', '.join(applied)}")
    else:
        print("No pending migrations.")

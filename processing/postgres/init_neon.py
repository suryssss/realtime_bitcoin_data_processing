import logging
import sys
from pathlib import Path

import psycopg

BASE_DIR = Path(__file__).resolve().parents[2]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from processing.postgres.config import get_analytics_dsn  # noqa: E402

SCHEMA_PATH = Path(__file__).resolve().parent / "schema_neon.sql"
logger = logging.getLogger("marketpulse-postgres")


def apply_neon_schema(conn: psycopg.Connection) -> None:
    """Apply historical analytics DDL idempotently to Neon/PostgreSQL."""
    ddl = SCHEMA_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        # Serialize concurrent replica startup DDL to avoid catalog race conditions.
        cur.execute("SELECT pg_advisory_xact_lock(74829103);")
        cur.execute(ddl)
    conn.commit()
    logger.info("Verified PostgreSQL historical analytics schema (%s)", SCHEMA_PATH.name)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    dsn = get_analytics_dsn()
    with psycopg.connect(dsn) as conn:
        apply_neon_schema(conn)


if __name__ == "__main__":
    main()


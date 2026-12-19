import logging
import os

import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SOURCE_SCHEMA = os.getenv("PGSCHEMA_SOURCE")
RAW_SCHEMA = os.getenv("PGSCHEMA")
TABLE = "articles"
BUFFER_MINUTES = 15

COLUMNS = [
    "id",
    "title",
    "content",
    "published_at",
    "author_id",
    "created_at",
    "updated_at",
    "deleted_at",
]


def get_connection() -> psycopg2.extensions.connection:

    return psycopg2.connect(
        host=os.getenv("PGHOST"),
        port=int(os.getenv("PGPORT")),
        dbname=os.getenv("PGDB"),
        user=os.getenv("PGUSERNAME"),
        password=os.getenv("PGPASSWORD"),
    )


def ensure_raw_table(conn: psycopg2.extensions.connection) -> None:

    ddl = f"""
    CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};

    CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{TABLE} (
        id           BIGINT PRIMARY KEY,
        title        TEXT,
        content      TEXT,
        published_at TIMESTAMPTZ,
        author_id    INTEGER,
        created_at   TIMESTAMPTZ,
        updated_at   TIMESTAMPTZ,
        deleted_at   TIMESTAMPTZ
    );

    CREATE INDEX IF NOT EXISTS idx_{TABLE}_raw_updated_at
        ON {RAW_SCHEMA}.{TABLE} (updated_at);
    """
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()


def build_upsert_sql() -> str:

    col_list = ", ".join(COLUMNS)

    update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c != "id")

    return f"""
    INSERT INTO {RAW_SCHEMA}.{TABLE} ({col_list})
    SELECT {col_list}
    FROM {SOURCE_SCHEMA}.{TABLE}
    WHERE updated_at >= (
        SELECT COALESCE(MAX(updated_at), '1900-01-01'::timestamptz)
        FROM {RAW_SCHEMA}.{TABLE}
    ) - INTERVAL '{BUFFER_MINUTES} minutes'
    ON CONFLICT (id) DO UPDATE SET
        {update_set};
    """


def ingest(conn: psycopg2.extensions.connection) -> int:

    sql = build_upsert_sql()
    with conn.cursor() as cur:
        cur.execute(sql)
        affected = cur.rowcount
    conn.commit()
    return affected


def main() -> None:
    conn = None
    try:
        conn = get_connection()
        ensure_raw_table(conn)
        affected = ingest(conn)
        logger.info("Ingest selesai: %s row ter-upsert ke %s.%s", f"{affected:,}", RAW_SCHEMA, TABLE)
    except psycopg2.Error as e:
       
        logger.error("Ingest gagal: %s", e)
        if conn is not None:
            conn.rollback()
        raise
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
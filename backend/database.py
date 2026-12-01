"""
MySQL storage for proctoring warnings.

Table  : `warning`
Columns: `username`, `warning`

Connection settings default to your local MySQL server, and can be
overridden with environment variables (DB_HOST, DB_PORT, DB_USER,
DB_PASSWORD, DB_NAME) without editing the code.
"""
import logging
import os
import threading
import time

import pymysql

logger = logging.getLogger("proctor.db")

# ---------------------------------------------------------------- config
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "3306"))
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "Ramesh@123")
DB_NAME = os.getenv("DB_NAME", "smart_exam")  # created automatically if missing

# The camera is analysed every 2 seconds. If a violation lasts 30 seconds
# we do NOT want 15 identical rows, so the same warning for the same user
# is stored at most once per cooldown window.
COOLDOWN_SECONDS = float(os.getenv("WARNING_COOLDOWN_SECONDS", "10"))

_last_saved = {}  # (username, warning) -> unix time of last save attempt
_lock = threading.Lock()


# ------------------------------------------------------------ connection
def _connect(use_database=True):
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME if use_database else None,
        charset="utf8mb4",
        connect_timeout=3,
        autocommit=True,
    )


def init_db():
    """Create the database and the `warning` table if they don't exist."""
    conn = _connect(use_database=False)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE DATABASE IF NOT EXISTS `{DB_NAME}` "
                "CHARACTER SET utf8mb4"
            )
    finally:
        conn.close()

    conn = _connect()
    try:
        with conn.cursor() as cur:
            # `warning` is quoted with backticks because it is also a
            # keyword in MySQL.
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS `warning` (
                    `username` VARCHAR(100) NOT NULL,
                    `warning`  VARCHAR(255) NOT NULL
                ) CHARACTER SET utf8mb4
                """
            )
    finally:
        conn.close()
    logger.info("MySQL ready: %s:%s / %s.warning", DB_HOST, DB_PORT, DB_NAME)


# ------------------------------------------------------------- operations
def save_warnings(username, warnings):
    """
    Store each warning as one row (username, warning).

    Safe to call from a background task: it never raises, so a database
    problem can never break the live proctoring feed. Returns the number
    of rows inserted.
    """
    username = (username or "unknown").strip()[:100] or "unknown"
    now = time.time()

    rows = []
    with _lock:
        for w in warnings:
            w = str(w)[:255]
            key = (username, w)
            if now - _last_saved.get(key, 0) >= COOLDOWN_SECONDS:
                # Mark before inserting so a DB outage doesn't cause a
                # reconnect attempt on every 2-second frame.
                _last_saved[key] = now
                rows.append((username, w))

    if not rows:
        return 0

    try:
        conn = _connect()
        try:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO `warning` (`username`, `warning`) VALUES (%s, %s)",
                    rows,
                )
        finally:
            conn.close()
        logger.info("Saved %d warning(s) for %s", len(rows), username)
        return len(rows)
    except Exception:
        logger.exception("Could not save warnings to MySQL")
        return 0


def fetch_warnings(username=None, limit=100):
    """Return stored warnings (newest rows last), optionally for one user."""
    conn = _connect()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            if username:
                cur.execute(
                    "SELECT `username`, `warning` FROM `warning` "
                    "WHERE `username` = %s LIMIT %s",
                    (username, limit),
                )
            else:
                cur.execute(
                    "SELECT `username`, `warning` FROM `warning` LIMIT %s",
                    (limit,),
                )
            return cur.fetchall()
    finally:
        conn.close()

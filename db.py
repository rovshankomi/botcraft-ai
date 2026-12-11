import base64
import hashlib
import os
import sqlite3

from cryptography.fernet import Fernet, InvalidToken

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
IS_PG = DATABASE_URL.startswith("postgres://") or DATABASE_URL.startswith("postgresql://")

if IS_PG:
    import psycopg2
    import psycopg2.extras


def _get_fernet() -> Fernet:
    raw = os.getenv("ENCRYPTION_KEY", os.getenv("ADMIN_PIN", "2007.1981")).encode("utf-8")
    digest = hashlib.sha256(raw).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def encrypt_secret(val: str) -> str:
    s = (val or "").strip()
    if not s:
        return ""
    if s.startswith("enc:"):
        return s
    return "enc:" + _get_fernet().encrypt(s.encode("utf-8")).decode("utf-8")


def decrypt_secret(val: str) -> str:
    s = (val or "").strip()
    if not s:
        return ""
    if not s.startswith("enc:"):
        return s
    try:
        return _get_fernet().decrypt(s[4:].encode("utf-8")).decode("utf-8")
    except InvalidToken:
        return ""


class _PgCursorProxy:
    """Wraps psycopg2 RealDictCursor so .lastrowid is writable."""

    def __init__(self, cur, lastrowid=None) -> None:
        self._cur = cur
        self.lastrowid = lastrowid

    def fetchone(self):
        return self._cur.fetchone()

    def fetchall(self):
        return self._cur.fetchall()

    def close(self) -> None:
        self._cur.close()


class DBConn:
    """Unified lightweight wrapper for SQLite (local) and PostgreSQL (Neon/Render)."""

    def __init__(self, sqlite_path: str) -> None:
        self.sqlite_path = sqlite_path
        if IS_PG:
            self.conn = psycopg2.connect(DATABASE_URL)
            self.is_pg = True
        else:
            self.conn = sqlite3.connect(sqlite_path)
            self.conn.row_factory = sqlite3.Row
            self.is_pg = False

    def _adapt(self, sql: str) -> str:
        if not self.is_pg:
            return sql
        return sql.replace("?", "%s")

    def execute(self, sql: str, params: tuple = ()):
        adapted = self._adapt(sql)
        if self.is_pg:
            cur = self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            up = adapted.lstrip().upper()
            if up.startswith("INSERT ") and "INTO SESSIONS" not in up and "RETURNING" not in up:
                adapted = adapted.rstrip().rstrip(";") + " RETURNING id"
                cur.execute(adapted, params)
                row = cur.fetchone()
                return _PgCursorProxy(cur, row["id"] if row else None)
            cur.execute(adapted, params)
            return _PgCursorProxy(cur)
        return self.conn.execute(adapted, params)

    def scalar(self, sql: str, params: tuple = (), default=0):
        row = self.execute(sql, params).fetchone()
        if not row:
            return default
        if isinstance(row, dict):
            return next(iter(row.values()))
        return row[0]

    def commit(self) -> None:
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


def get_conn(sqlite_path: str) -> DBConn:
    return DBConn(sqlite_path)

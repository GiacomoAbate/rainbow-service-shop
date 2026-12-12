"""Database connection helper.

Uses a persistent Turso (libSQL) database when TURSO_DATABASE_URL is set,
otherwise falls back to a local SQLite file (ephemeral on Render free).
Both backends expose the small sqlite3-style interface the shop uses:
execute/fetchone/fetchall/lastrowid/commit/close and dict-style rows.
Secrets only from env: TURSO_DATABASE_URL, TURSO_AUTH_TOKEN.
"""
import os, sqlite3

TURSO_URL = os.environ.get("TURSO_DATABASE_URL", "")
TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "")

class Row:
    def __init__(self, columns, values):
        self._columns = list(columns)
        self._values = tuple(values)
        self._map = dict(zip(self._columns, self._values))
    def __getitem__(self, key):
        if isinstance(key, int): return self._values[key]
        return self._map[key]
    def keys(self):
        return self._columns
    def __iter__(self):
        return iter(self._values)
    def __repr__(self):
        return f"Row({self._map!r})"

class _Cursor:
    def __init__(self, rows, lastrowid):
        self._rows = rows
        self.lastrowid = lastrowid
    def fetchone(self):
        return self._rows[0] if self._rows else None
    def fetchall(self):
        return list(self._rows)
    def __iter__(self):
        return iter(self._rows)

class _TursoConn:
    def __init__(self):
        import libsql
        self._conn = libsql.connect(TURSO_URL, auth_token=TURSO_TOKEN)
    def execute(self, sql, params=()):
        try:
            cur = self._conn.execute(sql, tuple(params))
        except Exception as e:
            if "constraint" in str(e).lower():
                raise sqlite3.IntegrityError(str(e))
            raise
        rows = []
        if cur.description:
            cols = [d[0] for d in cur.description]
            rows = [Row(cols, tuple(r)) for r in cur.fetchall()]
        return _Cursor(rows, getattr(cur, "lastrowid", None))
    def executescript(self, script):
        for stmt in script.split(";"):
            stmt = stmt.strip()
            if stmt:
                self.execute(stmt)
        self.commit()
    def commit(self):
        try: self._conn.commit()
        except Exception: pass
    def close(self):
        try: self._conn.close()
        except Exception: pass

def connect(db_path):
    if TURSO_URL:
        return _TursoConn()
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

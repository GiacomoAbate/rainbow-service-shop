"""Database connection helper.

Neon Postgres is primary when NEON_DATABASE_URL is set. In that mode
(dm anti-crash package, after the 2026-12-24/25 overnight segfaults)
the native libsql library is NEVER imported and the Turso replica
machinery never runs: the old database stays only as an emergency
fallback, reactivated by removing NEON_DATABASE_URL from the env.
Without NEON_DATABASE_URL, Turso (libSQL) is used when
TURSO_DATABASE_URL is set, otherwise a local SQLite file.
All backends expose the small sqlite3-style interface the shop uses:
execute/fetchone/fetchall/lastrowid/commit/close and dict-style rows.
Secrets only from env: NEON_DATABASE_URL, TURSO_DATABASE_URL,
TURSO_AUTH_TOKEN.
"""
import os, sqlite3, threading
import threading as _threading
_DB_SEM = _threading.Semaphore(3)  # fa anti-abort: max 3 operazioni DB native insieme
_CONNECT_SEM = _threading.Semaphore(2)  # fc: creazioni native limitate, fuori dal semaforo query
class _DbBusy(TimeoutError):
    """Attesa pool/semaforo scaduta: la connessione NON e' stata toccata.
    fc: in fa un timeout di coda cadeva nel rebuild: chiudeva una
    connessione sana, ne creava un'altra in coda sullo stesso semaforo
    e, se scadeva anche quella, rimetteva nel pool la connessione
    chiusa. Il pool si saturava da solo (settings 10s, boot degraded)."""
_tls = _threading.local()
def set_deadline(ts):
    _tls.deadline = ts
def clear_deadline():
    _tls.deadline = None
def _budget_left():
    d = getattr(_tls, "deadline", None)
    return None if d is None else d - __import__("time").time()
_fail_times = []
_fail_lock = _threading.Lock()
_last_pool_reset = [0.0]
import time as _time_mod
_PROCESS_START = _time_mod.time()
_startup_complete = [False]
def mark_startup_complete():
    """fd: init schema finita; i fallimenti di startup non contano
    contro il watchdog (deploy overlap/DDL non devono uccidere il
    processo che sta ancora aprendo la porta)."""
    with _fail_lock:
        _startup_complete[0] = True
        _fail_times.clear()
def startup_complete():
    return _startup_complete[0]
def _note_failure(reason=""):
    import time as _t
    now = _t.time()
    with _fail_lock:
        _fail_times.append(now)
        while _fail_times and _fail_times[0] < now - 60:
            _fail_times.pop(0)
        n = len(_fail_times)
        _reset = n >= 10 and now - _last_pool_reset[0] >= 30
        if _reset: _last_pool_reset[0] = now
        _grace = (not _startup_complete[0]) or (now - _PROCESS_START < 180)
    if n >= 30 and not _grace:
        print(f"WATCHDOG RESTART: troppi fallimenti DB in 60s ({reason})", flush=True)
        __import__("os")._exit(3)
    if n >= 30 and _grace:
        # fd: mai restart durante startup/grazia: solo pool reset sotto.
        with _fail_lock:
            del _fail_times[:-9]
    if _reset:
        print(f"WATCHDOG POOL RESET: {n} fallimenti DB in 60s ({reason})", flush=True)
        try: reset_pool()
        except Exception: pass
def _note_success():
    import time as _t
    now = _t.time()
    with _fail_lock:
        while _fail_times and _fail_times[0] < now - 10:
            _fail_times.pop(0)

NEON_URL = os.environ.get("NEON_DATABASE_URL", "") or (os.environ.get("DATABASE_URL", "") if os.environ.get("DATABASE_URL", "").startswith("postgres") else "")
PG_MODE = bool(NEON_URL)
TURSO_URL = os.environ.get("TURSO_DATABASE_URL", "")
TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "")

def _libsql():
    """Import libsql only outside Neon mode (dm anti-crash).

    Every libsql import in this module goes through here, so with
    NEON_DATABASE_URL set the native library is never loaded into the
    process. Turso fallback keeps working unchanged when
    NEON_DATABASE_URL is absent."""
    if PG_MODE:
        raise RuntimeError("libsql/Turso disattivato in modalita Neon (dm)")
    import libsql
    return libsql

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

_REPLICA_PATH = os.environ.get("TURSO_REPLICA_PATH", "/tmp/shop-replica.db")
_REPLICA_ON = os.environ.get("TURSO_REPLICA", "1") != "0" and not PG_MODE
_replica_mode = [None]
_sync_started = [False]
def _replica_connect(do_sync=True):
    libsql = _libsql()
    conn = libsql.connect(_REPLICA_PATH, sync_url=TURSO_URL, auth_token=TURSO_TOKEN)
    try: conn.execute("PRAGMA busy_timeout=3000")
    except BaseException: pass
    if do_sync: conn.sync()
    return conn
_sync_dirty = [False]
_sync_gen = [0]
def _start_sync_loop():
    if PG_MODE or _sync_started[0]: return
    _sync_started[0] = True
    def _loop():
        import time as _t, concurrent.futures as _cf
        _conn = [None]
        while True:
            _t.sleep(1 if _sync_dirty[0] else 4)
            try:
                if _conn[0] is None:
                    _conn[0] = _replica_connect()
                _sync_dirty[0] = False
                try:
                    _conn[0].sync()
                    _sync_gen[0] += 1
                except BaseException:
                    try: _conn[0].close()
                    except BaseException: pass
                    _conn[0] = None
            except BaseException:
                _conn[0] = None
    _threading.Thread(target=_loop, daemon=True).start()

# fn: only tables whose schema really has an id column may get an
# automatic RETURNING id on Postgres.  The old denylist missed newer
# tables (group_identities, username_backfill_checks, daily_post_claims,
# search_misses, broadcast_sent, new_product_alerts): every insert into
# them failed on Neon with "column id does not exist", which is exactly
# why a found username was never persisted (store_failed).  A whitelist
# fails safe for any future table.
_ID_TABLES = {"admin_logs", "admins", "announcements", "backups",
              "balance_movements", "bc_photos", "categories", "coupon_uses",
              "coupons", "customers", "event_reminders", "identity_history",
              "order_items", "order_sub_effects", "orders", "price_alerts",
              "product_qa", "products", "referrals", "restock_alerts",
              "reviews", "scheduled_broadcasts", "source_touches",
              "subscriptions"}
_NO_ID_TABLES = {"settings", "sessions", "bot_users", "product_photos",
                 "order_proofs", "cart_state", "idempotency_keys",
                 "group_identities", "username_backfill_checks",
                 "daily_post_claims", "search_misses", "broadcast_sent",
                 "new_product_alerts"}

def _pg_wants_returning_id(sql):
    """True only for INSERT into a known id table without RETURNING."""
    import re as _re
    _m = _re.match(r"(?is)\s*INSERT\s+INTO\s+([a-zA-Z0-9_]+)", sql or "")
    return bool(_m and "RETURNING" not in (sql or "").upper()
                and _m.group(1).lower() in _ID_TABLES)
def _pg_translate(sql):
    import re as _re
    _s = sql.strip()
    _m = _re.match(r"(?is)PRAGMA\s+table_info\s*\(\s*([a-zA-Z0-9_]+)\s*\)", _s)
    if _m:
        return ("SELECT (ordinal_position-1) AS cid, column_name AS name, data_type AS type, 0 AS notnull, NULL AS dflt_value, 0 AS pk FROM information_schema.columns WHERE table_name=%s ORDER BY ordinal_position", [_m.group(1)])
    if _s.upper().startswith("PRAGMA"):
        return ("SELECT 1 WHERE false", [])
    out = []; i = 0; inq = False
    while i < len(sql):
        ch = sql[i]
        if ch == "'":
            if inq and i + 1 < len(sql) and sql[i+1] == "'":
                out.append("''"); i += 2; continue
            inq = not inq; out.append(ch); i += 1; continue
        if inq:
            out.append("%%" if ch == "%" else ch); i += 1; continue
        if ch == "?":
            out.append("%s"); i += 1; continue
        if ch == "%":
            out.append("%%"); i += 1; continue
        out.append(ch); i += 1
    sql = "".join(out)
    sql = sql.replace("MAX(0,", "GREATEST(0,")
    _up = sql.upper()
    if _up.lstrip().startswith(("CREATE", "ALTER")):
        import re as _re2
        sql = _re2.sub(r"(?i)\bBLOB\b", "BYTEA", sql)
        sql = _re2.sub(r"(?i)INTEGER PRIMARY KEY AUTOINCREMENT", "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY", sql)
        sql = _re2.sub(r"(?i)INTEGER PRIMARY KEY", "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY", sql)
    if "sqlite_master" in sql:
        sql = sql.replace("sqlite_master", "information_schema.tables").replace("type='table'", "table_type='BASE TABLE'").replace('type="table"', "table_type='BASE TABLE'")
        sql = sql.replace("SELECT name FROM information_schema.tables", "SELECT table_name AS name FROM information_schema.tables")
        sql = sql.replace("AND name=", "AND table_name=").replace("WHERE name=", "WHERE table_name=")
    if "INSERT OR IGNORE" in sql.upper():
        sql = _re.sub(r"(?i)INSERT OR IGNORE INTO", "INSERT INTO", sql)
        if "ON CONFLICT" not in sql.upper():
            sql = sql.rstrip().rstrip(";") + " ON CONFLICT DO NOTHING"
    return (sql, None)
class _PgConn:
    def __init__(self):
        import psycopg
        self._conn = psycopg.connect(
            NEON_URL, connect_timeout=3,
            options="-c statement_timeout=8000 -c lock_timeout=2000 -c idle_in_transaction_session_timeout=10000",
            keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)
    def execute(self, sql, params=()):
        import re as _re
        _tsql, _tparams = _pg_translate(sql)
        if _tparams is not None:
            params = _tparams
        _want_id = _pg_wants_returning_id(_tsql)
        if _want_id:
            _tsql = _tsql.rstrip().rstrip(";") + " RETURNING id"
        try:
            cur = self._conn.execute(_tsql, tuple(params))
        except BaseException as e:
            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                raise
            _msg = str(e).lower()
            try: self._conn.rollback()
            except BaseException: pass
            if "unique" in _msg or "duplicate" in _msg or "constraint" in _msg:
                raise sqlite3.IntegrityError(str(e))
            raise RuntimeError(f"db driver error: {e}") from e
        rows = []
        lastrowid = None
        if _tsql.lstrip().upper().startswith(("CREATE", "ALTER", "DROP")):
            # Mirror sqlite3 legacy DDL autocommit: init_db interleaves DDL
            # with data migrations and expects each DDL to stick.
            try: self._conn.commit()
            except BaseException: pass
        if cur.description:
            cols = [d[0] for d in cur.description]
            rows = [Row(cols, tuple(r)) for r in cur.fetchall()]
            if _want_id and rows:
                lastrowid = rows[0][0]
        return _Cursor(rows, lastrowid)
    def executescript(self, script):
        import re as _re
        script = _re.sub(r"(?i)INTEGER PRIMARY KEY AUTOINCREMENT", "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY", script)
        script = _re.sub(r"(?i)INTEGER PRIMARY KEY", "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY", script)
        script = _re.sub(r"(?i)\bBLOB\b", "BYTEA", script)
        for stmt in script.split(";"):
            stmt = stmt.strip()
            if stmt:
                self.execute(stmt)
        self.commit()
    def commit(self):
        self._conn.commit()
    def close(self):
        # fa: chiusura diretta, nessun thread annidato per connessione.
        try: self._conn.close()
        except BaseException: pass
class _TursoConn:
    def __init__(self):
        # dm: hard guard, a Turso connection must never be built (and
        # libsql never imported) while Neon is the active database.
        libsql = _libsql()
        self._conn = None
        if _REPLICA_ON:
            try:
                # Only the very first connection syncs (populates the file);
                # later connections must never pay a sync inside a request.
                self._conn = _replica_connect(do_sync=_replica_mode[0] is None)
                if _replica_mode[0] is None:
                    _replica_mode[0] = "replica"
                    print("DB MODE: replica locale Turso (letture locali, sync 4s)", flush=True)
                    _start_sync_loop()
            except BaseException:
                self._conn = None
        if self._conn is None:
            self._conn = libsql.connect(TURSO_URL, auth_token=TURSO_TOKEN)
            if _replica_mode[0] is None:
                _replica_mode[0] = "remote"
                print("DB MODE: remoto Turso (fallback)", flush=True)
    def execute(self, sql, params=()):
        try:
            cur = self._conn.execute(sql, tuple(params))
        except BaseException as e:
            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                raise
            if "constraint" in str(e).lower():
                raise sqlite3.IntegrityError(str(e))
            raise RuntimeError(f"db driver error: {e}") from e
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
        self._conn.commit()
        if _replica_mode[0] == "replica":
            _sync_dirty[0] = True
    def close(self):
        # fa: chiusura diretta, nessun thread annidato per connessione.
        try: self._conn.close()
        except BaseException: pass

import queue as _queue
_pool = _queue.Queue()
_pool_lock = threading.Lock()
_pool_size = 5  # fc: niente overflow; 5 slot, max 3 query native (sem)
_pool_made = [0]
_pool_gen = [0]
def _conn_broken(conn):
    try:
        inner = getattr(conn, "_conn", None)
        return bool(getattr(inner, "closed", False) or getattr(inner, "broken", False))
    except Exception: return True
def _pool_discard(conn):
    """Chiude e deconta UNA volta sola (fc accounting idempotente)."""
    if conn is None or getattr(conn, "_fc_discarded", False): return
    conn._fc_discarded = True; conn._fc_idle = False
    if getattr(conn, "_fc_gen", _pool_gen[0]) == _pool_gen[0]:
        with _pool_lock: _pool_made[0] = max(0, _pool_made[0] - 1)
    try: conn.close()
    except Exception: pass
def _pool_acquire(make):
    import time as _t
    _bl = _budget_left()
    _cap = 2.5 if _bl is None else max(0.05, min(2.5, _bl))
    _until = _t.time() + _cap
    while True:
        try: conn = _pool.get_nowait()
        except _queue.Empty: break
        conn._fc_idle = False
        if getattr(conn, "_fc_gen", None) == _pool_gen[0] and not _conn_broken(conn): return conn
        _pool_discard(conn)
    _reserve = False; _gen = _pool_gen[0]
    with _pool_lock:
        if _pool_made[0] < _pool_size:
            _pool_made[0] += 1; _reserve = True; _gen = _pool_gen[0]
    if _reserve:
        try:
            if not _CONNECT_SEM.acquire(timeout=max(0.05, _until - _t.time())):
                raise _DbBusy("pool connect saturated")
            try: conn = make()
            finally: _CONNECT_SEM.release()
        except BaseException:
            with _pool_lock:
                if _gen == _pool_gen[0]: _pool_made[0] = max(0, _pool_made[0] - 1)
            _note_failure("connect"); raise _DbBusy("db busy")
        conn._fc_gen = _gen; conn._fc_discarded = False; conn._fc_idle = False
        if _gen != _pool_gen[0]:
            _pool_discard(conn); raise _DbBusy("db busy")
        return conn
    try: conn = _pool.get(timeout=max(0.05, _until - _t.time()))
    except _queue.Empty:
        _note_failure("pool overflow saturated"); raise _DbBusy("pool overflow saturated")
    conn._fc_idle = False
    if getattr(conn, "_fc_gen", None) != _pool_gen[0] or _conn_broken(conn):
        _pool_discard(conn); return _pool_acquire(make)
    return conn
def _pool_release(conn):
    if conn is None or getattr(conn, "_fc_discarded", False) or getattr(conn, "_fc_idle", False): return
    if getattr(conn, "_fc_gen", None) != _pool_gen[0] or _conn_broken(conn):
        _pool_discard(conn); return
    conn._fc_idle = True; _pool.put(conn)

_WRITE_LOCK = _threading.Lock()
_writer_conn = [None]
def _get_writer_conn():
    if PG_MODE:
        raise RuntimeError("writer Turso disattivato in modalita Neon (dm)")
    if _writer_conn[0] is None:
        _writer_conn[0] = _TursoConn()
    return _writer_conn[0]
def _drop_writer_conn():
    c = _writer_conn[0]; _writer_conn[0] = None
    if c is not None:
        try: c._conn.rollback()
        except BaseException: pass
        try: c.close()
        except BaseException: pass
if PG_MODE:
    print("DB MODE: Postgres (Neon)", flush=True)
class _SharedTurso:
    """A pooled Turso connection: up to 4 in parallel, each with hard timeouts."""
    def __init__(self):
        self._c = None; self._closed = False; self._wlock = False
        self._dirty = False; self._poisoned = False
        self._c = _pool_acquire(lambda: (_PgConn() if PG_MODE else _TursoConn()))
    def _acquire_wlock(self):
        if PG_MODE or self._wlock or _replica_mode[0] != "replica": return
        _bl = _budget_left()
        _to = 5.0 if _bl is None else max(0.2, min(5.0, _bl))
        if not _WRITE_LOCK.acquire(timeout=_to):
            raise TimeoutError("db busy")
        self._wlock = True
        # One single writer connection for the whole replica file: no
        # cross-connection file-lock contention, reads stay on the pool.
        self._reader_c = self._c
        try:
            self._c = self._run_timed(lambda: _get_writer_conn(), timeout=5)
        except BaseException:
            self._c = self._reader_c
            self._release_wlock()
            raise TimeoutError("db busy")
    def _release_wlock(self):
        if getattr(self, "_wlock", False):
            self._wlock = False
            if getattr(self, "_reader_c", None) is not None:
                if getattr(self, "_poisoned", False):
                    _drop_writer_conn()
                self._c = self._reader_c
                self._reader_c = None
            try: _WRITE_LOCK.release()
            except Exception: pass
    def __del__(self):
        try:
            if not getattr(self, "_closed", True):
                self.close()
        except Exception:
            pass
    def _run_timed(self, fn, timeout=1.4):
        """Esegue nel thread chiamante (fa anti-abort).

        Prima ogni query creava un executor dedicato: con dashboard,
        bot e refresh insieme i thread nativi in attesa sul pool
        psycopg si moltiplicavano. Ora il tetto e _DB_SEM=3 e i
        timeout veri sono lato Postgres (statement/lock/connect).
        """
        _bl = _budget_left()
        if _bl is not None and _bl <= 0.2: raise _DbBusy("db busy")
        _wait = timeout if _bl is None else max(0.05, min(timeout, _bl))
        if not _DB_SEM.acquire(timeout=_wait):
            _note_failure("semaphore"); raise _DbBusy("db busy")
        try:
            _out = fn(); _note_success(); return _out
        finally: _DB_SEM.release()

    def execute(self, sql, params=()):
        if self._c is None: raise _DbBusy("db busy")
        _w = sql.lstrip()[:6].upper() in ("INSERT", "UPDATE", "DELETE", "REPLAC")
        if _w: self._acquire_wlock()
        try:
            _r = self._run_timed(lambda: self._c.execute(sql, params))
            if _w: self._dirty = True
            return _r
        except _DbBusy:
            raise  # fc: coda scaduta, connessione sana: niente rebuild
        except sqlite3.IntegrityError:
            raise
        except BaseException as _e:
            if isinstance(_e, (KeyboardInterrupt, SystemExit)): raise
            _note_failure("driver")
            if getattr(self, "_rebuilt", False):
                self._poisoned = True; raise TimeoutError("db busy")
            self._rebuilt = True
            if getattr(self, "_wlock", False):
                _drop_writer_conn()
                try:
                    self._c = _get_writer_conn()
                    _r = self._run_timed(lambda: self._c.execute(sql, params))
                    if _w: self._dirty = True
                    return _r
                except BaseException as _e3:
                    if isinstance(_e3, (KeyboardInterrupt, SystemExit, sqlite3.IntegrityError)): raise
                    raise TimeoutError("db busy")
            _pool_discard(self._c); self._c = None
            try:
                self._c = _pool_acquire(lambda: (_PgConn() if PG_MODE else _TursoConn()))
                _r = self._run_timed(lambda: self._c.execute(sql, params))
                if _w: self._dirty = True
                return _r
            except _DbBusy:
                raise
            except BaseException as _e2:
                if isinstance(_e2, (KeyboardInterrupt, SystemExit, sqlite3.IntegrityError)): raise
                self._poisoned = True; raise TimeoutError("db busy")
    def executescript(self, script):
        if self._c is None: raise _DbBusy("db busy")
        return self._c.executescript(script)
    def commit(self):
        if self._c is None: raise _DbBusy("db busy")
        try:
            _r = self._run_timed(lambda: self._c.commit(), timeout=2.0)
            self._dirty = False; self._release_wlock(); return _r
        except _DbBusy:
            raise  # commit mai tentato: niente poison
        except BaseException as _e:
            if isinstance(_e, (KeyboardInterrupt, SystemExit)): raise
            self._dirty = True; self._poisoned = True; self._release_wlock()
            _note_failure("commit"); raise TimeoutError("db busy")
    def close(self):
        if getattr(self, "_closed", False): return
        self._closed = True; self._release_wlock()
        _c = getattr(self, "_c", None); self._c = None
        if _c is None: return
        if getattr(self, "_poisoned", False) or getattr(self, "_dirty", False):
            try: _c._conn.rollback()
            except BaseException: pass
            _pool_discard(_c); return
        try: _c._conn.rollback()
        except BaseException:
            _pool_discard(_c); return
        _pool_release(_c)

def connect(db_path):
    if PG_MODE or TURSO_URL:
        return _SharedTurso()
    conn = sqlite3.connect(db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    # dl: i lock di riga (cliente/coupon) serializzano scrittori
    # paralleli: chi aspetta deve attendere il commit, non fallire.
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def _maybe_reset_pool():
    import time as _t
    now = _t.time()
    if now - _last_pool_reset[0] < 10: return
    _last_pool_reset[0] = now
    try: reset_pool()
    except Exception: pass
def reset_pool():
    """fc: rigenera il pool per generazione; stale chiuse al rilascio
    senza doppio deconto, conteggio da zero per connessioni sane subito."""
    with _pool_lock:
        _pool_gen[0] += 1; old = []
        while True:
            try: old.append(_pool.get_nowait())
            except Exception: break
        _pool_made[0] = 0
    for conn in old:
        conn._fc_discarded = True; conn._fc_idle = False
        try: conn.close()
        except BaseException: pass


def _copy_table(pg, _src, _t):
    _cols = [r[0] for r in pg.execute("SELECT column_name FROM information_schema.columns WHERE table_name=? ORDER BY ordinal_position", (_t,)).fetchall()]
    try:
        _rows = _src.execute(f"SELECT * FROM {_t}").fetchall()
    except BaseException:
        return 0
    if not _rows:
        return 0
    _scols = list(_rows[0].keys())
    _use = [c for c in _cols if c in _scols]
    pg.execute(f"DELETE FROM {_t}")
    _ph = ",".join(["?"] * len(_use))
    _n = 0
    for _r in _rows:
        _vals = []
        for _c in _use:
            _v = _r[_c]
            if isinstance(_v, (bytes, bytearray)):
                _v = bytes(_v)
            _vals.append(_v)
        pg.execute(f"INSERT INTO {_t}({','.join(_use)}) VALUES({_ph})", tuple(_vals))
        _n += 1
    pg.commit()
    if "id" in _use:
        try:
            pg.execute(f"SELECT setval(pg_get_serial_sequence('{_t}','id'), COALESCE((SELECT MAX(id) FROM {_t}),1))")
            pg.commit()
        except BaseException:
            try: pg._conn.rollback()
            except BaseException: pass
    return _n

def migrate_to_pg():
    """One-time copy of all data into Postgres (Neon) at first boot with
    NEON_DATABASE_URL set. Source: Turso remote, or the local sqlite file
    when DATABASE_PATH points to an existing database (local testing)."""
    if not PG_MODE:
        return
    import sqlite3 as _sq
    pg = _PgConn()
    try:
        try:
            _m = pg.execute("SELECT value FROM settings WHERE key='pg_migrated_v1'").fetchone()
        except BaseException as _me:
            # dm: if the marker cannot be read, abort. Guessing "not
            # migrated" could copy a stale source over live Neon data.
            print("PG MIGRATION: marker non leggibile, salto:", _me, flush=True)
            return
        if _m:
            print("PG MIGRATION: gia fatta", flush=True)
            return
        _src = None; _src_kind = None
        _dbp = os.environ.get("DATABASE_PATH", "")
        if _dbp and os.path.exists(_dbp) and os.path.getsize(_dbp) > 0:
            _src = _sq.connect(_dbp); _src.row_factory = _sq.Row; _src_kind = "sqlite"
        elif TURSO_URL:
            # dm anti-crash: in Neon mode libsql is never imported, not
            # even as one-time migration source (the migration already
            # ran; the marker above proves it). Emergency fallback to
            # Turso = remove NEON_DATABASE_URL, then Turso mode loads
            # libsql and works exactly as before.
            print("PG MIGRATION: sorgente Turso non caricata in modalita Neon (dm)", flush=True)
        if _src is None:
            print("PG MIGRATION: nessuna sorgente, salto", flush=True)
            return
        _tables = [r[0] for r in pg.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'").fetchall()]
        _total = 0
        _pending_tables = list(_tables)
        for _pass in range(6):
            if not _pending_tables:
                break
            _still = []
            for _t in _pending_tables:
                try:
                    _total += _copy_table(pg, _src, _t)
                except BaseException:
                    try: pg._conn.rollback()
                    except BaseException: pass
                    _still.append(_t)
            if len(_still) == len(_pending_tables):
                break
            _pending_tables = _still
        if _pending_tables:
            print(f"PG MIGRATION: tabelle non copiate {_pending_tables}", flush=True)
        if False:
         for _t in _tables:
            _cols = [r[0] for r in pg.execute("SELECT column_name FROM information_schema.columns WHERE table_name=? ORDER BY ordinal_position", (_t,)).fetchall()]
            try:
                _rows = _src.execute(f"SELECT * FROM {_t}").fetchall()
            except BaseException:
                continue
            if not _rows:
                continue
            _scols = list(_rows[0].keys())
            _use = [c for c in _cols if c in _scols]
            pg.execute(f"DELETE FROM {_t}")
            _ph = ",".join(["?"] * len(_use))
            for _r in _rows:
                _vals = []
                for _c in _use:
                    _v = _r[_c]
                    if isinstance(_v, (bytes, bytearray)):
                        _v = bytes(_v)
                    _vals.append(_v)
                pg.execute(f"INSERT INTO {_t}({','.join(_use)}) VALUES({_ph})", tuple(_vals))
                _total += 1
            pg.commit()
            if "id" in _use:
                try:
                    pg.execute(f"SELECT setval(pg_get_serial_sequence('{_t}','id'), COALESCE((SELECT MAX(id) FROM {_t}),1))")
                    pg.commit()
                except BaseException:
                    try: pg._conn.rollback()
                    except BaseException: pass
        pg.execute("INSERT INTO settings(key,value) VALUES('pg_migrated_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        pg.commit()
        print(f"PG MIGRATION: completata da {_src_kind}, {_total} righe copiate", flush=True)
    finally:
        try: pg.close()
        except BaseException: pass

"""Database connection helper.

Uses a persistent Turso (libSQL) database when TURSO_DATABASE_URL is set,
otherwise falls back to a local SQLite file (ephemeral on Render free).
Both backends expose the small sqlite3-style interface the shop uses:
execute/fetchone/fetchall/lastrowid/commit/close and dict-style rows.
Secrets only from env: TURSO_DATABASE_URL, TURSO_AUTH_TOKEN.
"""
import os, sqlite3, threading
import threading as _threading
_DB_SEM = _threading.Semaphore(6)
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
def _note_failure():
    import time as _t
    now = _t.time()
    with _fail_lock:
        _fail_times.append(now)
        while _fail_times and _fail_times[0] < now - 60:
            _fail_times.pop(0)
        n = len(_fail_times)
    if n >= 30:
        print("WATCHDOG RESTART: troppi fallimenti DB in 60s", flush=True)
        __import__("os")._exit(3)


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

_REPLICA_PATH = os.environ.get("TURSO_REPLICA_PATH", "/tmp/shop-replica.db")
_REPLICA_ON = os.environ.get("TURSO_REPLICA", "1") != "0"
_replica_mode = [None]
_sync_started = [False]
def _replica_connect(do_sync=True):
    import libsql
    conn = libsql.connect(_REPLICA_PATH, sync_url=TURSO_URL, auth_token=TURSO_TOKEN)
    try: conn.execute("PRAGMA busy_timeout=3000")
    except BaseException: pass
    if do_sync: conn.sync()
    return conn
_sync_dirty = [False]
_sync_gen = [0]
def _start_sync_loop():
    if _sync_started[0]: return
    _sync_started[0] = True
    def _loop():
        import time as _t, concurrent.futures as _cf
        _conn = [None]
        while True:
            _t.sleep(1 if _sync_dirty[0] else 4)
            try:
                if _conn[0] is None:
                    _exc = _cf.ThreadPoolExecutor(max_workers=1)
                    try: _conn[0] = _exc.submit(_replica_connect).result(timeout=10)
                    finally: _exc.shutdown(wait=False)
                _sync_dirty[0] = False
                _ex = _cf.ThreadPoolExecutor(max_workers=1)
                try:
                    _ex.submit(_conn[0].sync).result(timeout=8)
                    _sync_gen[0] += 1
                except BaseException:
                    try: _conn[0].close()
                    except BaseException: pass
                    _conn[0] = None
                finally:
                    _ex.shutdown(wait=False)
            except BaseException:
                _conn[0] = None
    _threading.Thread(target=_loop, daemon=True).start()

class _TursoConn:
    def __init__(self):
        import libsql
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
        # Bounded close: a hung driver close must never wedge a request
        # thread (that starved the whole process on 2026-12-17).
        import concurrent.futures as _cf
        _ex = _cf.ThreadPoolExecutor(max_workers=1)
        try:
            _ex.submit(self._conn.close).result(timeout=2)
        except BaseException:
            pass
        finally:
            _ex.shutdown(wait=False)

import queue as _queue
_pool = _queue.Queue()
_pool_lock = threading.Lock()
_pool_size = 8
_pool_made = [0]
_overflow_sem = threading.Semaphore(4)

def _pool_acquire(make):
    try:
        return _pool.get_nowait()
    except _queue.Empty:
        pass
    with _pool_lock:
        if _pool_made[0] < _pool_size:
            _pool_made[0] += 1
            try:
                return make()
            except Exception:
                _pool_made[0] -= 1
                raise
    try:
        return _pool.get(timeout=2)
    except _queue.Empty:
        # Pool saturated: bounded overflow (max 4 temporary connections).
        # Beyond that, fail fast: callers serve memory copies instead of
        # piling up threads during a database stall.
        if not _overflow_sem.acquire(timeout=2):
            raise TimeoutError("pool overflow saturated")
        try:
            conn = make()
        except BaseException:
            _overflow_sem.release()
            raise
        conn._overflow = True
        return conn

def _pool_release(conn):
    if getattr(conn, "_overflow", False):
        try: conn.close()
        except Exception: pass
        try: _overflow_sem.release()
        except Exception: pass
        return
    _pool.put(conn)

_WRITE_LOCK = _threading.Lock()
_writer_conn = [None]
def _get_writer_conn():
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
class _SharedTurso:
    """A pooled Turso connection: up to 4 in parallel, each with hard timeouts."""
    def __init__(self):
        self._c = _pool_acquire(lambda: self._run_timed(lambda: _TursoConn(), timeout=5))
        self._closed = False
        self._wlock = False
    def _acquire_wlock(self):
        if self._wlock or _replica_mode[0] != "replica": return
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
        _bl = _budget_left()
        if _bl is not None:
            if _bl <= 0.2:
                raise TimeoutError("db busy")
            timeout = min(timeout, _bl)
        import concurrent.futures
        # Global backpressure: at most _DB_SLOTS database operations run
        # at once. During a database stall, hung calls hold their slot
        # until they return, so new operations fail fast (callers serve
        # memory copies) instead of piling up blocked threads that
        # starve the whole process.
        if not _DB_SEM.acquire(timeout=timeout):
            raise TimeoutError("db busy")
        ex = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        _slot = {"released": False}
        _slot_lock = _threading.Lock()
        def _release_slot():
            with _slot_lock:
                if not _slot["released"]:
                    _slot["released"] = True
                    _DB_SEM.release()
        def _wrapped():
            try:
                return fn()
            finally:
                _release_slot()
        try:
            return ex.submit(_wrapped).result(timeout=timeout)
        except concurrent.futures.TimeoutError:
            _note_failure()
            # The driver call is hung: free the slot now (the worker's
            # late release becomes a no-op) so a stall episode cannot
            # permanently exhaust database capacity, and drop pooled
            # connections (throttled) so the next calls rebuild clean.
            _release_slot()
            _maybe_reset_pool()
            raise TimeoutError("db busy")
        finally:
            # Never wait for a hung call: abandoning it lets the caller
            # discard the stuck connection and rebuild instead of wedging.
            ex.shutdown(wait=False)
    def execute(self, sql, params=()):
        _w = sql.lstrip()[:6].upper() in ("INSERT", "UPDATE", "DELETE", "REPLAC")
        if _w: self._acquire_wlock()
        try:
            _r = self._run_timed(lambda: self._c.execute(sql, params))
            if _w: self._dirty = True
            return _r
        except sqlite3.IntegrityError:
            raise
        except BaseException as _e:
            if isinstance(_e, (KeyboardInterrupt, SystemExit)):
                raise
            if getattr(self, "_rebuilt", False):
                # One rebuild per request is enough: further failures fail
                # fast so the request budget, not a rebuild tax per query,
                # decides when to stop.
                raise TimeoutError("db busy")
            self._rebuilt = True
            # Dead/stuck connection (error or hang): discard it, rebuild, retry once.
            if getattr(self, "_wlock", False):
                _drop_writer_conn()
                try:
                    self._c = self._run_timed(lambda: _get_writer_conn(), timeout=5)
                    _r = self._run_timed(lambda: self._c.execute(sql, params))
                    if _w: self._dirty = True
                    return _r
                except BaseException as _e3:
                    if isinstance(_e3, (KeyboardInterrupt, SystemExit, sqlite3.IntegrityError)):
                        raise
                    raise TimeoutError("db busy")
            try: self._c.close()
            except Exception: pass
            _ovf = getattr(self._c, "_overflow", False)
            try:
                self._c = self._run_timed(lambda: _TursoConn(), timeout=5)
                self._c._overflow = _ovf
                _r = self._run_timed(lambda: self._c.execute(sql, params))
                if _w: self._dirty = True
                return _r
            except BaseException as _e2:
                if isinstance(_e2, (KeyboardInterrupt, SystemExit, sqlite3.IntegrityError)):
                    raise
                # Never let a driver panic (BaseException) escape: the web
                # layer turns TimeoutError into a clean 503 with retries.
                raise TimeoutError("db busy")
    def executescript(self, script):
        return self._c.executescript(script)
    def commit(self):
        # A commit must never fail silently: a swallowed commit error once
        # rolled a completed order back to pending after its notifications
        # had already gone out. Fail loudly so the caller retries the
        # whole unit of work, and poison this connection.
        try:
            _r = self._run_timed(lambda: self._c.commit(), timeout=2.0)
            self._dirty = False
            self._release_wlock()
            return _r
        except BaseException as _e:
            if isinstance(_e, (KeyboardInterrupt, SystemExit)):
                raise
            self._dirty = True
            self._poisoned = True
            self._release_wlock()
            _note_failure()
            raise TimeoutError("db busy")
    def close(self):
        if getattr(self, "_closed", False):
            return
        self._closed = True
        self._release_wlock()
        if getattr(self, "_poisoned", False) or getattr(self, "_dirty", False):
            # Never return a connection with an open transaction to the
            # pool: roll it back and drop it so no later request inherits
            # (or silently loses) uncommitted writes.
            try:
                import concurrent.futures as _cf2
                _ex2 = _cf2.ThreadPoolExecutor(max_workers=1)
                try: _ex2.submit(self._c._conn.rollback).result(timeout=2)
                except BaseException: pass
                finally: _ex2.shutdown(wait=False)
            except BaseException:
                pass
            try: self._c.close()
            except BaseException: pass
            finally:
                try:
                    with _pool_lock:
                        _pool_made[0] = max(0, _pool_made[0] - 1)
                except BaseException: pass
            return
        _pool_release(self._c)

def connect(db_path):
    if TURSO_URL:
        return _SharedTurso()
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


_last_pool_reset = [0.0]
def _maybe_reset_pool():
    import time as _t
    now = _t.time()
    if now - _last_pool_reset[0] < 10:
        return
    _last_pool_reset[0] = now
    try:
        reset_pool()
    except Exception:
        pass

def reset_pool():
    """Drop every pooled connection (used after a driver panic so the
    next operations rebuild clean connections)."""
    with _pool_lock:
        old = []
        while True:
            try:
                old.append(_pool.get_nowait())
            except Exception:
                break
        _pool_made[0] = 0
    for conn in old:
        try:
            conn.close()
        except BaseException:
            pass

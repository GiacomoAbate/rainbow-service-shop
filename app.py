#!/usr/bin/env python3
"""Rainbow Service Shop — Telegram Mini App shop backend (FastAPI + SQLite)."""
import base64, faulthandler, hashlib, hmac, json, os, re, secrets, sqlite3, sys, threading, time
# ey anti-segfault: se una libreria nativa cade, nei log Render deve
# restare lo stack di TUTTI i thread (crash 28/12 12:15: solo
# "Segmentation fault", nessuna riga utile prima).
try:
    faulthandler.enable(file=sys.stderr, all_threads=True)
except Exception:
    pass
from pathlib import Path
from typing import Optional
import urllib.parse
from urllib.parse import parse_qsl

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE = Path(__file__).parent
DB_PATH = os.environ.get("DATABASE_PATH", str(BASE / "shop.db"))
BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "")
OWNER_TELEGRAM_ID = os.environ.get("OWNER_TELEGRAM_ID", "")
OWNER_CHAT_ID = os.environ.get("OWNER_CHAT_ID", "")
SETUP_CODE = os.environ.get("SETUP_CODE", "")

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, title="Telegram Shop")
_PROCESS_START = time.time()

# ex anti-crash (2026-12-28, exit 139 alle 11:42 con «ew» live):
# misurato in locale, 10 immagini referral generate in parallelo fanno
# saltare il picco RSS da 95 a 364 MB e la memoria resta trattenuta
# nelle arene glibc dei thread. Su Render free (512 MB) quel picco,
# sopra la base del processo, uccide l'istanza. Difese:
# - arene malloc limitate a 2 + malloc_trim dopo ogni generazione;
# - UNA sola generazione immagine alla volta in tutto il processo
#   (referral e collage condividono il semaforo), con cache
#   single-flight: richieste uguali in parallelo riusano il risultato.
try:
    import ctypes as _ctypes
    _libc = _ctypes.CDLL("libc.so.6", use_errno=True)
    _libc.mallopt(-8, 2)        # M_ARENA_MAX
    _libc.mallopt(-3, 65536)    # M_MMAP_THRESHOLD: buffer grandi via mmap, resi subito
except Exception:
    _libc = None

def _malloc_trim():
    try:
        import gc as _gc; _gc.collect()
        if _libc is not None: _libc.malloc_trim(0)
    except Exception:
        pass

_IMG_SEM = threading.BoundedSemaphore(1)
_IMG_CACHE_LOCK = threading.Lock()

@app.exception_handler(TimeoutError)
def _db_timeout_handler(request, exc):
    return JSONResponse(status_code=503, content={"detail": "Database momentaneamente lento: riprova tra qualche secondo"})

try:
    from pyo3_runtime import PanicException as _PanicExc
except Exception:
    _PanicExc = None
if _PanicExc is not None:
    @app.exception_handler(_PanicExc)
    def _db_panic_handler(request, exc):
        try:
            import dbconn as _dbc_panic
            _dbc_panic.reset_pool()
        except BaseException:
            pass
        return JSONResponse(status_code=503, content={"detail": "Database momentaneamente lento: riprova tra qualche secondo"})
try:
    from fastapi.middleware.gzip import GZipMiddleware
    app.add_middleware(GZipMiddleware, minimum_size=800)
except Exception:
    pass

@app.middleware("http")
async def _static_cache_headers(request, call_next):
    # shop.js e welcome.jpg sono richiesti con ?v=<versione>: a parita di
    # versione il contenuto non cambia mai, quindi cache lunga e immutabile.
    # Cosi le aperture successive non richiedono nemmeno la rivalidazione
    # di rete (utile con 5G debole). Ogni deploy cambia la versione.
    if request.url.path not in ("/api/ping", "/api/health"):
        _note_activity()
    resp = await call_next(request)
    path = request.url.path
    if path == "/static/shop.js" or path == "/welcome.jpg":
        if "v=" in (request.url.query or ""):
            resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    elif path == "/static/icon.jpg":
        resp.headers["Cache-Control"] = "public, max-age=86400, stale-while-revalidate=604800"
    return resp
_resp_cache = {}
def _db_retry(fn, tries=7):
    _deadline = time.time() + 14
    try:
        import dbconn as _dbc
        _dbc.set_deadline(_deadline)
    except Exception:
        _dbc = None
    """Ride out short database stall episodes inside one request: a tap
    should succeed on the first try from the customer's point of view."""
    last = None
    for i in range(tries):
        try:
            _out = fn()
            if _dbc is not None:
                try: _dbc.clear_deadline()
                except Exception: pass
            return _out
        except TimeoutError as e:
            last = e
            if time.time() > _deadline:
                break
            if i < tries - 1:
                time.sleep(min(1.2 + i * 0.6, max(0.1, _deadline - time.time())))
    if _dbc is not None:
        try: _dbc.clear_deadline()
        except Exception: pass
    raise last

def _cached(key, ttl, fn):
    now = time.time(); hit = _resp_cache.get(key)
    if hit and now - hit[0] < ttl: return hit[1]
    val = fn(); _resp_cache[key] = (now, val); return val

_last_mutation = [0.0]
_last_request = [0.0]
_broadcast_wake = threading.Event()
def _note_activity():
    _last_request[0] = time.time()
def _idle_seconds():
    _last = max(_last_request[0], _last_mutation[0])
    return time.time() - _last if _last else 1e9
def _seconds_to_next_boundary(period=1800, offset=0, now=None):
    """Secondi al prossimo confine di periodo (offset in secondi): i job
    idle si svegliano insieme nella stessa finestra, cosi Neon si
    riaddormenta una volta sola invece di restare sveglio a rate."""
    _now = time.time() if now is None else now
    _r = (_now - offset) % period
    return max(5.0, period - _r)
def _expiry_sleep_seconds(next_expiry=None, next_digest=None):
    """Cadenza expiry_job: 60s con traffico recente (prontezza ordini e
    scadenze), da idle risveglio coalescente ogni ~30 min ma mai oltre
    la prossima scadenza servizio/prova ne oltre le 09:00 del digest."""
    if _idle_seconds() < 300:
        return 60
    _sleep = _seconds_to_next_boundary(1800, 0)
    _now = time.time()
    for _t in (next_expiry, next_digest):
        if _t and _t > _now:
            _sleep = min(_sleep, max(30.0, _t - _now + 2))
    return _sleep
def _prev_month_range(now_it):
    """[inizio, fine) del mese precedente esatto (fuso Europe/Rome):
    il 1 gennaio conta dicembre, non novembre+dicembre."""
    from datetime import datetime as _dtm
    from zoneinfo import ZoneInfo as _zim
    _end = int(_dtm(now_it.year, now_it.month, 1, tzinfo=_zim("Europe/Rome")).timestamp())
    _py, _pm = (now_it.year - 1, 12) if now_it.month == 1 else (now_it.year, now_it.month - 1)
    _start = int(_dtm(_py, _pm, 1, tzinfo=_zim("Europe/Rome")).timestamp())
    return _start, _end
def _bust_lists():
    _last_mutation[0] = time.time()
    _cache_bust("orders_*", "subs_*", "customers_list", "customers_list_helper", "profile_*", "coupons_list", "categories_list", "admins_list", "dashboard", "logs_list", "home_reviews", "segments")
    # Some endpoints bust before their commit lands; a background refresh
    # in between could re-cache pre-commit data. Bust again shortly after
    # so the committed state always wins.
    def _again():
        _cache_bust("orders_*", "subs_*", "customers_list", "customers_list_helper", "profile_*", "coupons_list", "categories_list", "admins_list", "dashboard", "logs_list", "home_reviews", "segments")
    threading.Timer(2.0, _again).start()

_cache_gen = {}
def _cache_bust(*keys):
    for k in keys:
        if k.endswith("*"):
            for kk in [x for x in _resp_cache if x.startswith(k[:-1])]: _resp_cache.pop(kk, None); _cache_gen[kk] = _cache_gen.get(kk, 0) + 1
            _cache_gen[k[:-1]] = _cache_gen.get(k[:-1], 0) + 1
        else:
            _resp_cache.pop(k, None); _cache_gen[k] = _cache_gen.get(k, 0) + 1

_swr_busy = set()
_swr_lock = threading.Lock()
_swr_sem = threading.Semaphore(1)  # fa: un solo refresh SWR alla volta
_swr_events = {}
def _cached_swr(key, ttl, fn):
    # Serve la copia in memoria subito (anche se scaduta) e la aggiorna in
    # sottofondo: l'avvio non aspetta mai il database per questi dati.
    hit = _resp_cache.get(key)
    _ready = globals().get("_DB_READY")
    if _ready is not None and not _ready.is_set():
        return hit[1] if hit else fallback
    if hit:
        if time.time() - hit[0] >= ttl:
            with _swr_lock:
                start = key not in _swr_busy
                if start: _swr_busy.add(key)
            if start:
                _gen0 = _cache_gen.get(key, 0)
                def _refresh():
                    try:
                        if _swr_sem.acquire(timeout=5):
                            try:
                                _v = fn()
                                # A bust during the refresh (e.g. a delete) wins:
                                # never write back data loaded before it.
                                if _cache_gen.get(key, 0) == _gen0: _resp_cache[key] = (time.time(), _v)
                            finally: _swr_sem.release()
                    except BaseException: pass
                    finally:
                        with _swr_lock: _swr_busy.discard(key)
                threading.Thread(target=_refresh, daemon=True).start()
        return hit[1]
    # fa singleflight a freddo (dashboard/categories incluse): un solo
    # leader carica, gli altri aspettano la stessa copia invece di
    # aprire ognuno query/connessioni in parallelo.
    _gen_cold = _cache_gen.get(key, 0)
    with _swr_lock:
        _ev = _swr_events.get(key)
        _leader = _ev is None
        if _leader:
            _ev = threading.Event(); _swr_events[key] = _ev; _swr_busy.add(key)
    if not _leader:
        _ev.wait(timeout=6)
        hit2 = _resp_cache.get(key)
        if hit2:
            return hit2[1]
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    try:
        try:
            val = fn()
        except BaseException:
            hit2 = _resp_cache.get(key)
            if hit2:
                return hit2[1]
            raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
        if _cache_gen.get(key, 0) == _gen_cold:
            _resp_cache[key] = (time.time(), val)
        return val
    finally:
        with _swr_lock:
            _swr_busy.discard(key); _swr_events.pop(key, None)
        _ev.set()

def _swr_last(key, default):
    hit = _resp_cache.get(key)
    return hit[1] if hit else default

def _swr_peek(key, ttl, fn, fallback):
    # Come _cached_swr ma non aspetta MAI il database: se la copia manca,
    # avvia il caricamento in sottofondo e restituisce subito il ripiego.
    # Usato dall'avvio: il boot deve rispondere in millisecondi anche
    # mentre il database e' in stallo.
    hit = _resp_cache.get(key)
    if hit:
        if time.time() - hit[0] >= ttl:
            with _swr_lock:
                start = key not in _swr_busy
                if start: _swr_busy.add(key)
            if start:
                _gen0 = _cache_gen.get(key, 0)
                def _refresh():
                    try:
                        if _swr_sem.acquire(timeout=5):
                            try:
                                _v = fn()
                                if _cache_gen.get(key, 0) == _gen0: _resp_cache[key] = (time.time(), _v)
                            finally: _swr_sem.release()
                    except BaseException: pass
                    finally:
                        with _swr_lock: _swr_busy.discard(key)
                threading.Thread(target=_refresh, daemon=True).start()
        return hit[1]
    with _swr_lock:
        start = key not in _swr_busy
        if start: _swr_busy.add(key)
    if start:
        def _load():
            try:
                if _swr_sem.acquire(timeout=5):
                    try: _resp_cache[key] = (time.time(), fn())
                    finally: _swr_sem.release()
            except BaseException: pass
            finally:
                with _swr_lock: _swr_busy.discard(key)
        threading.Thread(target=_load, daemon=True).start()
    return fallback

def _bounded_cold_load(key, fn, timeout=2.5):
    # Caricamento a freddo con attesa limitata: usato solo quando la copia
    # in memoria manca del tutto (es. subito dopo un riavvio). Aspetta al
    # massimo `timeout` secondi; se il database e' in stallo restituisce
    # (None, False) e il thread in sottofondo continua: quando il database
    # si riprende, la copia in memoria si riempie da sola. Un solo
    # caricamento per chiave alla volta (guardia _swr_busy), cosi uno
    # stallo non accumula thread a ogni boot.
    hit = _resp_cache.get(key)
    if hit:
        return hit[1], True
    with _swr_lock:
        start = key not in _swr_busy
        if start: _swr_busy.add(key)
    if not start:
        _until = time.time() + timeout
        while time.time() < _until:
            _hit = _resp_cache.get(key)
            if _hit:
                return _hit[1], True
            time.sleep(0.05)
        return None, False
    from concurrent.futures import ThreadPoolExecutor as _TPE
    _gen0 = _cache_gen.get(key, 0)
    def _job():
        # fc: deadline DB al job freddo: senza, settings poteva restare
        # in coda pool/semaforo 10s tenendo _swr_busy e ogni boot usciva
        # degraded senza mai ritentare davvero.
        try:
            import dbconn as _dbc_cold
            _dbc_cold.set_deadline(time.time() + timeout + 2.0)
        except Exception:
            _dbc_cold = None
        try:
            _v = fn()
            if _cache_gen.get(key, 0) == _gen0: _resp_cache[key] = (time.time(), _v)
            return _v
        finally:
            if _dbc_cold is not None:
                try: _dbc_cold.clear_deadline()
                except Exception: pass
            with _swr_lock: _swr_busy.discard(key)
    _ex = _TPE(max_workers=1)
    try:
        return _ex.submit(_job).result(timeout=timeout), True
    except BaseException:
        return None, False
    finally:
        _ex.shutdown(wait=False)

# ---------- Sicurezza: limiti anti-abuso ----------
import threading as _threading
_rate_lock = _threading.Lock()
_rate_buckets = {}
_inflight = [0]
_rate_prune_at = [0.0]
def _rate_ok(key, limit, window=60):
    _now_r = time.time()
    if _now_r - _rate_prune_at[0] > 300:
        _rate_prune_at[0] = _now_r
        for _k in [k for k, v in list(_rate_buckets.items()) if not v or _now_r - v[-1] > 3600]:
            _rate_buckets.pop(_k, None)
    now = time.time()
    with _rate_lock:
        hits = [t for t in _rate_buckets.get(key, []) if now - t < window]
        if len(hits) >= limit:
            _rate_buckets[key] = hits
            return False
        hits.append(now); _rate_buckets[key] = hits
        return True

@app.middleware("http")
async def security_middleware(request, call_next):
    from fastapi.responses import JSONResponse as _JR
    ip = request.client.host if request.client else "?"
    _cfip = request.headers.get("cf-connecting-ip")
    fwd = request.headers.get("x-forwarded-for")
    if _cfip: ip = _cfip.strip()
    elif fwd: ip = fwd.split(",")[0].strip()
    clen = request.headers.get("content-length")
    _cap = 3_000_000 if (request.url.path.endswith("/photo") or request.url.path.endswith("/proof")) else 1_000_000
    if clen and clen.isdigit() and int(clen) > _cap:
        return _JR({"detail": "Richiesta troppo grande"}, status_code=413)
    path = request.url.path
    _inflight[0] += 1
    if _inflight[0] > 80:
        _inflight[0] -= 1
        return JSONResponse({"detail": "Negozio molto affollato, riprova tra qualche secondo"}, status_code=429)
    try:
        return await _guarded(request, call_next, ip)
    finally:
        _inflight[0] -= 1

async def _guarded(request, call_next, ip):
    from fastapi.responses import JSONResponse as _JR
    path = request.url.path
    # dn: origin-secret PRIMA dei rate limit: chi chiama l'origine diretta
    # con IP falsificato non deve consumare i bucket della vittima vera.
    _osec = os.environ.get("ORIGIN_SECRET", "")
    if path not in ("/api/health", "/api/ping"):
        if _osec:
            import hmac as _hm
            if not _hm.compare_digest(request.headers.get("x-origin-secret", ""), _osec):
                if not (request.method == "GET" and (path == "/" or path.startswith("/static/") or path == "/welcome.jpg")):
                    return _JR({"detail": "Accesso non consentito"}, status_code=403)
                ip = request.client.host if request.client else "?"
        elif os.environ.get("RENDER") and path.startswith("/api/"):
            # Produzione senza secret configurato: fail-closed sulle API.
            return _JR({"detail": "Accesso non consentito"}, status_code=403)
    if not _rate_ok(f"all:{ip}", 600):
        return _JR({"detail": "Troppe richieste: riprova tra poco"}, status_code=429)
    if path == "/api/cart-state" and request.method == "POST" and not _rate_ok(f"cart:{ip}", 60):
        return JSONResponse({"detail": "Troppe richieste, riprova tra un minuto"}, status_code=429)
    if path == "/api/orders" and request.method == "POST" and not _rate_ok(f"orders:{ip}", 15):
        return _JR({"detail": "Troppi ordini ravvicinati: riprova tra poco"}, status_code=429)
    if path.startswith("/api/setup") and not _rate_ok(f"setup:{ip}", 10):
        return _JR({"detail": "Troppi tentativi: riprova tra poco"}, status_code=429)
    if path == "/api/auth/login" and not _rate_ok(f"login:{ip}", 20):
        return _JR({"detail": "Troppi tentativi di accesso: riprova tra poco"}, status_code=429)
    if path.endswith("/notify-me") and request.method == "POST" and not _rate_ok(f"notify:{ip}", 20):
        return _JR({"detail": "Troppe richieste, riprova tra poco"}, status_code=429)
    if path == "/api/referral-card.png" and not _rate_ok(f"refcard:{ip}", 30):
        return _JR({"detail": "Troppe richieste: riprova tra poco"}, status_code=429)
    if path == "/api/referral/send" and request.method == "POST" and not _rate_ok(f"refsend:{ip}", 10):
        return _JR({"detail": "Troppe richieste: riprova tra poco"}, status_code=429)
    if path == "/api/events/calendar-file" and request.method == "POST" and not _rate_ok(f"evcal:{ip}", 20):
        return _JR({"detail": "Troppe richieste, riprova tra poco"}, status_code=429)
    if path == "/api/events/reminder" and request.method == "POST" and not _rate_ok(f"evrem:{ip}", 30):
        return _JR({"detail": "Troppe richieste, riprova tra poco"}, status_code=429)
    if path == "/api/trial" and request.method == "POST" and not _rate_ok(f"trial:{ip}", 10):
        return _JR({"detail": "Troppe richieste di prova: riprova tra poco"}, status_code=429)
    if path == "/api/reviews" and request.method == "POST" and not _rate_ok(f"review:{ip}", 20):
        return _JR({"detail": "Troppe recensioni ravvicinate: riprova tra poco"}, status_code=429)
    if path == "/api/coupons/validate" and request.method == "POST" and not _rate_ok(f"couponv:{ip}", 30):
        return _JR({"detail": "Troppi tentativi coupon: riprova tra poco"}, status_code=429)
    if path.endswith("/proof") and request.method == "POST" and not _rate_ok(f"proof:{ip}", 10):
        return _JR({"detail": "Troppi invii di prove: riprova tra poco"}, status_code=429)
    if path == "/api/search-miss" and request.method == "POST" and not _rate_ok(f"searchmiss:{ip}", 30):
        return _JR({"detail": "Troppe richieste: riprova tra poco"}, status_code=429)
    if path.endswith("/view") and request.method == "POST" and not _rate_ok(f"view:{ip}", 240):
        return _JR({"detail": "Troppe richieste: riprova tra poco"}, status_code=429)
    resp = await call_next(request)
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["Referrer-Policy"] = "no-referrer"
    resp.headers["Content-Security-Policy"] = "frame-ancestors 'self' https://web.telegram.org https://*.telegram.org"
    resp.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    return resp

@app.exception_handler(Exception)
async def unhandled_error(request, exc):
    from fastapi.responses import JSONResponse as _JR
    return _JR({"detail": "Errore interno: riprova tra poco"}, status_code=500)

def db():
    import dbconn
    return dbconn.connect(DB_PATH)

# fd startup non bloccante: uvicorn deve aprire la porta subito anche
# se Neon/DDL sono lenti o l'istanza vecchia tiene lock in deploy
# overlap. init_db gira in background con retry; finche non finisce
# health dice "starting", boot e degradato da memoria e i job DB
# aspettano. La correzione pool fc resta intatta sotto.
_DB_READY = threading.Event()
_DB_INIT_LOCK = threading.Lock()
_DB_INIT_STARTED = [False]
_DDL_LOCK = threading.Lock()
_DDL_QUEUE = []
_DDL_WORKER_ON = [False]
def _ddl_column(sql):
    _m = re.match(r"(?is)\s*ALTER\s+TABLE\s+([a-zA-Z0-9_]+)\s+ADD\s+COLUMN\s+([a-zA-Z0-9_]+)", sql or "")
    return (_m.group(1), _m.group(2)) if _m else (None, None)
def _ddl_already(c, sql):
    _t, _col = _ddl_column(sql)
    if not _t: return False
    try:
        return _col in [r["name"] for r in c.execute(f"PRAGMA table_info({_t})").fetchall()]
    except Exception:
        return False
def _ddl_worker():
    # Una sola coda sequenziale: niente thread per ALTER, niente sleep
    # nel percorso di startup, retry con backoff senza tenere connessioni.
    while True:
        with _DDL_LOCK:
            if not _DDL_QUEUE:
                _DDL_WORKER_ON[0] = False
                return
            _sql = _DDL_QUEUE.pop(0)
        _done = False
        for _try in range(60):
            try:
                _c = db()
                try:
                    if _ddl_already(_c, _sql):
                        _done = True
                    else:
                        _c.execute(_sql); _c.commit(); _done = True
                        print("DDL completata in background:", _sql[:60], flush=True)
                finally:
                    try: _c.close()
                    except Exception: pass
                if _done: break
            except BaseException as _e:
                _msg = str(_e).lower()
                if "duplicate column" in _msg or "already exists" in _msg:
                    _done = True; break
                time.sleep(min(30, 2 + _try * 2))
        if not _done:
            print("DDL non completata dopo retry:", _sql[:60], flush=True)
def _queue_ddl(sql):
    with _DDL_LOCK:
        if sql not in _DDL_QUEUE:
            _DDL_QUEUE.append(sql)
            print("DDL rimandata (background):", sql[:60], flush=True)
        if _DDL_WORKER_ON[0]:
            return False
        _DDL_WORKER_ON[0] = True
    threading.Thread(target=_ddl_worker, daemon=True).start()
    return False
def _alter_or_queue(c, sql):
    """ALTER condizionale senza bloccare startup: un tentativo, poi coda."""
    if _ddl_already(c, sql):
        return True
    try:
        c.execute(sql); return True
    except BaseException as _e:
        _msg = str(_e).lower()
        if "duplicate column" in _msg or "already exists" in _msg:
            return True
        return _queue_ddl(sql)
def _after_db_ready(fn):
    def _run():
        _DB_READY.wait()
        return fn()
    return _run

def init_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    c = db()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS admins(
      id INTEGER PRIMARY KEY, username TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
      pin_hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('owner','subadmin')),
      seller_code TEXT UNIQUE, telegram_id TEXT, chat_id TEXT, active INTEGER NOT NULL DEFAULT 1);
    CREATE TABLE IF NOT EXISTS products(
      id INTEGER PRIMARY KEY, name TEXT NOT NULL, price_cents INTEGER NOT NULL,
      compare_at_cents INTEGER, description TEXT DEFAULT '', category TEXT DEFAULT 'Generale',
      stock INTEGER NOT NULL DEFAULT 0, photo_url TEXT DEFAULT '', visible INTEGER NOT NULL DEFAULT 1,
      created_at INTEGER NOT NULL, guide_text TEXT DEFAULT '', maint_on INTEGER DEFAULT 0, maint_text TEXT DEFAULT '', offer_kind TEXT DEFAULT '', offer_value INTEGER DEFAULT 0, offer_ends_at INTEGER DEFAULT 0, seed_stars REAL DEFAULT 0, seed_count INTEGER DEFAULT 0, seed_sales INTEGER DEFAULT 0, trial_hours INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS customers(
      id INTEGER PRIMARY KEY, name TEXT NOT NULL, phone TEXT DEFAULT '',
      telegram_id TEXT, seller_admin_id INTEGER REFERENCES admins(id), tags TEXT DEFAULT '');
    CREATE TABLE IF NOT EXISTS orders(
      id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id),
      customer_name TEXT NOT NULL, phone TEXT DEFAULT '', note TEXT DEFAULT '',
      seller_admin_id INTEGER REFERENCES admins(id), total_cents INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'Nuovo', created_at INTEGER NOT NULL, completed_at INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS order_items(
      id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES orders(id),
      product_id INTEGER, name TEXT NOT NULL, price_cents INTEGER NOT NULL, qty INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, admin_id INTEGER NOT NULL, expires INTEGER NOT NULL);
    """)
    acols = [r["name"] for r in c.execute("PRAGMA table_info(admins)")]
    if "has_pin" not in acols:
        _alter_or_queue(c, "ALTER TABLE admins ADD COLUMN has_pin INTEGER NOT NULL DEFAULT 0")
    cols = [r["name"] for r in c.execute("PRAGMA table_info(customers)")]
    if "balance_cents" not in cols:
        _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN balance_cents INTEGER NOT NULL DEFAULT 0")
    if "blocked" not in cols:
        _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN blocked INTEGER NOT NULL DEFAULT 0")
    c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER, source_channel TEXT DEFAULT '', source_target TEXT DEFAULT '', source_at INTEGER DEFAULT 0)")
    _ocols = [r[1] for r in c.execute("PRAGMA table_info(orders)").fetchall()]
    for _gc, _gt in (("gift_customer_id", "INTEGER"), ("gift_tid", "TEXT DEFAULT ''"), ("gift_username", "TEXT DEFAULT ''"), ("gift_msg", "TEXT DEFAULT ''"), ("credits_applied", "INTEGER DEFAULT 0"), ("client_order_id", "TEXT DEFAULT ''")):
        if _gc not in _ocols: _alter_or_queue(c, f"ALTER TABLE orders ADD COLUMN {_gc} {_gt}")
    try:
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_orders_client_order_id ON orders(client_order_id) WHERE client_order_id<>''")
    except Exception:
        pass
    try:
        c.execute("UPDATE orders SET credits_applied=1 WHERE credits_applied=0 AND status='Completato' AND id IN (SELECT order_id FROM order_items WHERE plan_label='crediti')")
    except Exception:
        pass
    _acols = [r["name"] for r in c.execute("PRAGMA table_info(announcements)").fetchall()] if c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='announcements'").fetchone() else []
    for _ac in ("title_en", "text_en"):
        if _acols and _ac not in _acols: _alter_or_queue(c, f"ALTER TABLE announcements ADD COLUMN {_ac} TEXT DEFAULT ''")
    _acols2 = [r[1] for r in c.execute("PRAGMA table_info(announcements)").fetchall()]
    if _acols2 and "publish_at" not in _acols2: _alter_or_queue(c, "ALTER TABLE announcements ADD COLUMN publish_at INTEGER DEFAULT 0")
    if _acols2 and "ends_at" not in _acols2: _alter_or_queue(c, "ALTER TABLE announcements ADD COLUMN ends_at INTEGER DEFAULT 0")
    if "views" not in [r[1] for r in c.execute("PRAGMA table_info(products)").fetchall()]:
        _alter_or_queue(c, "ALTER TABLE products ADD COLUMN views INTEGER NOT NULL DEFAULT 0")
    c.execute("CREATE TABLE IF NOT EXISTS restock_alerts(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT NOT NULL, created_at INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0)")
    c.execute("CREATE TABLE IF NOT EXISTS price_alerts(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT NOT NULL, base_cents INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0)")
    # er: Q&A prodotto, avvisi nuovi prodotti
    c.execute("CREATE TABLE IF NOT EXISTS product_qa(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT DEFAULT '', name TEXT DEFAULT '', question TEXT NOT NULL, answer TEXT DEFAULT '', visible INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, answered_at INTEGER DEFAULT 0, answered_by TEXT DEFAULT '')")
    c.execute("CREATE TABLE IF NOT EXISTS new_product_alerts(telegram_id TEXT PRIMARY KEY, customer_id INTEGER, lang TEXT DEFAULT 'it', created_at INTEGER NOT NULL, last_product_id INTEGER DEFAULT 0)")
    try:
        c.execute("CREATE INDEX IF NOT EXISTS ix_qa_product ON product_qa(product_id, visible, answered_at)")
    except Exception: pass
    # et: callback_requests gia eliminata in es; nessuna DDL a ogni avvio (lock/crash loop)
    c.execute("CREATE TABLE IF NOT EXISTS product_photos(product_id INTEGER PRIMARY KEY, mime TEXT, data BLOB, updated_at INTEGER)")
    c.execute("CREATE TABLE IF NOT EXISTS order_proofs(order_id INTEGER PRIMARY KEY, mime TEXT, data BLOB, created_at INTEGER)")
    try:
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_restock_pending ON restock_alerts(product_id, telegram_id) WHERE notified=0")
    except Exception:
        pass
    c.execute("CREATE TABLE IF NOT EXISTS cart_state(customer_id INTEGER PRIMARY KEY, items TEXT DEFAULT '[]', updated_at INTEGER DEFAULT 0, reminded INTEGER DEFAULT 0)")
    c.execute("CREATE TABLE IF NOT EXISTS event_reminders(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, ts INTEGER NOT NULL, teams TEXT NOT NULL, comp TEXT DEFAULT '', sport TEXT DEFAULT 'calcio', sent INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, UNIQUE(telegram_id, ts, teams))")
    try:
        c.execute("CREATE INDEX IF NOT EXISTS ix_evrem_due ON event_reminders(sent, ts)")
    except Exception:
        pass
    _ocols2 = [r["name"] for r in c.execute("PRAGMA table_info(orders)").fetchall()]
    if "reminded_at" not in _ocols2: _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN reminded_at INTEGER DEFAULT 0")
    if "review_reminded" not in _ocols2: _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN review_reminded INTEGER DEFAULT 0")
    if "public_code" not in _ocols2:
        _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN public_code TEXT DEFAULT ''")
    try:
        import random as _rnd
        _used = {r[0] for r in c.execute("SELECT public_code FROM orders WHERE public_code IS NOT NULL AND public_code<>''").fetchall()}
        for _r in c.execute("SELECT id, public_code FROM orders").fetchall():
            _cur = _r[1] or ""
            if len(_cur) == 6 and _cur[0] == "R" and _cur[1:].isdigit():
                continue
            _code = "R" + str(_rnd.randint(10000, 99999))
            while _code in _used: _code = "R" + str(_rnd.randint(10000, 99999))
            _used.add(_code)
            c.execute("UPDATE orders SET public_code=? WHERE id=?", (_code, _r[0]))
    except Exception:
        pass
    _ccols3 = [r["name"] for r in c.execute("PRAGMA table_info(customers)").fetchall()]
    if "admin_note" not in _ccols3: _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN admin_note TEXT DEFAULT ''")
    _ccols = [r["name"] for r in c.execute("PRAGMA table_info(customers)").fetchall()]
    if "lang" not in _ccols: _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN lang TEXT DEFAULT 'it'")
    _pcols = [r["name"] for r in c.execute("PRAGMA table_info(products)").fetchall()]
    if "plans" not in _pcols: _alter_or_queue(c, "ALTER TABLE products ADD COLUMN plans TEXT DEFAULT '[]'")
    if "credit_tiers" not in _pcols: _alter_or_queue(c, "ALTER TABLE products ADD COLUMN credit_tiers TEXT DEFAULT '[]'")
    _pcols2 = [r["name"] for r in c.execute("PRAGMA table_info(products)").fetchall()]
    if "credit_mode" not in _pcols2: _alter_or_queue(c, "ALTER TABLE products ADD COLUMN credit_mode TEXT DEFAULT 'fasce'")
    _pcols3 = [r["name"] for r in c.execute("PRAGMA table_info(products)").fetchall()]
    if "description_en" not in _pcols3: _alter_or_queue(c, "ALTER TABLE products ADD COLUMN description_en TEXT DEFAULT ''")
    _ccols2 = [r["name"] for r in c.execute("PRAGMA table_info(customers)").fetchall()]
    if "credits" not in _ccols2: _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN credits INTEGER DEFAULT 0")
    _oicols = [r["name"] for r in c.execute("PRAGMA table_info(order_items)").fetchall()]
    if "duration_days" not in _oicols: _alter_or_queue(c, "ALTER TABLE order_items ADD COLUMN duration_days INTEGER DEFAULT 0")
    if "plan_label" not in _oicols: _alter_or_queue(c, "ALTER TABLE order_items ADD COLUMN plan_label TEXT DEFAULT ''")
    if "bonus_qty" not in _oicols: _alter_or_queue(c, "ALTER TABLE order_items ADD COLUMN bonus_qty INTEGER DEFAULT 0")
    if "plan_days" not in _oicols: _alter_or_queue(c, "ALTER TABLE order_items ADD COLUMN plan_days INTEGER DEFAULT 0")
    _scols = [r["name"] for r in c.execute("PRAGMA table_info(subscriptions)").fetchall()]
    if _scols and "plan_days" not in _scols: _alter_or_queue(c, "ALTER TABLE subscriptions ADD COLUMN plan_days INTEGER DEFAULT 0")
    bcols = [r["name"] for r in c.execute("PRAGMA table_info(bot_users)")]
    if "referral_code" not in bcols:
        _alter_or_queue(c, "ALTER TABLE bot_users ADD COLUMN referral_code TEXT")
    if "vip_override" not in cols:
        _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN vip_override TEXT")
    if "last_bonus_claim" not in cols:
        _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN last_bonus_claim INTEGER NOT NULL DEFAULT 0")
    if "created_at" not in cols:
        _alter_or_queue(c, "ALTER TABLE customers ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0")
    pcols = [r["name"] for r in c.execute("PRAGMA table_info(products)")]
    if "duration_days" not in pcols:
        _alter_or_queue(c, "ALTER TABLE products ADD COLUMN duration_days INTEGER NOT NULL DEFAULT 0")
    ocols = [r["name"] for r in c.execute("PRAGMA table_info(orders)")]
    if "discount_cents" not in ocols:
        _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN discount_cents INTEGER NOT NULL DEFAULT 0")
    if "coupon_code" not in ocols:
        _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN coupon_code TEXT")
    if "payment_method" not in ocols:
        _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN payment_method TEXT NOT NULL DEFAULT 'manuale'")
    if "balance_used_cents" not in ocols:
        _alter_or_queue(c, "ALTER TABLE orders ADD COLUMN balance_used_cents INTEGER NOT NULL DEFAULT 0")
    c.executescript("""
    CREATE TABLE IF NOT EXISTS categories(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, sort INTEGER NOT NULL DEFAULT 0, hidden INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS subscriptions(id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, product_id INTEGER, product_name TEXT NOT NULL, order_id INTEGER, seller_admin_id INTEGER, started_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'active', credentials TEXT DEFAULT '', notified_3d INTEGER NOT NULL DEFAULT 0, notified_0d INTEGER NOT NULL DEFAULT 0, notified_expired INTEGER NOT NULL DEFAULT 0, trial_followup_sent INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, plan_days INTEGER DEFAULT 0, plan_label TEXT DEFAULT '', remind_at INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS balance_movements(id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, delta_cents INTEGER NOT NULL, balance_after INTEGER NOT NULL, type TEXT NOT NULL, reason TEXT DEFAULT '', order_id INTEGER, actor TEXT DEFAULT '', created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS idempotency_keys(key TEXT PRIMARY KEY, kind TEXT NOT NULL DEFAULT '', result TEXT NOT NULL DEFAULT '{}', created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS coupons(id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL, kind TEXT NOT NULL DEFAULT 'percent', value INTEGER NOT NULL, expires_at INTEGER, max_uses INTEGER NOT NULL DEFAULT 0, max_per_customer INTEGER NOT NULL DEFAULT 1, min_order_cents INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS coupon_uses(id INTEGER PRIMARY KEY, coupon_id INTEGER NOT NULL, customer_id INTEGER, order_id INTEGER, created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS referrals(id INTEGER PRIMARY KEY, referrer_telegram_id TEXT NOT NULL, referred_telegram_id TEXT UNIQUE NOT NULL, status TEXT NOT NULL DEFAULT 'pending', bonus_paid INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS admin_logs(id INTEGER PRIMARY KEY, actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT DEFAULT '', created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS backups(id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL, size_bytes INTEGER NOT NULL, payload TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS announcements(id INTEGER PRIMARY KEY, title TEXT DEFAULT '', text TEXT DEFAULT '', title_en TEXT DEFAULT '', text_en TEXT DEFAULT '', pinned INTEGER DEFAULT 0, active INTEGER DEFAULT 1, created_by TEXT DEFAULT '', created_at INTEGER NOT NULL, publish_at INTEGER DEFAULT 0, ends_at INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS scheduled_broadcasts(id INTEGER PRIMARY KEY, text TEXT DEFAULT '', photo TEXT DEFAULT '', segment TEXT DEFAULT 'all', send_at INTEGER NOT NULL, sent INTEGER DEFAULT 0, created_by TEXT DEFAULT '', created_at INTEGER NOT NULL);
    """)
    _scols2 = [r["name"] for r in c.execute("PRAGMA table_info(subscriptions)").fetchall()]
    if _scols2 and "plan_days" not in _scols2: _alter_or_queue(c, "ALTER TABLE subscriptions ADD COLUMN plan_days INTEGER DEFAULT 0")
    if _scols2 and "plan_label" not in _scols2: _alter_or_queue(c, "ALTER TABLE subscriptions ADD COLUMN plan_label TEXT DEFAULT ''")
    pmig = c.execute("SELECT value FROM settings WHERE key='payment_text_v2'").fetchone()
    if not pmig:
        c.execute("INSERT INTO settings(key,value) VALUES('payment_text',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                  ("Metodi di pagamento:\n• PayPal: tramite link donazioni (chiedi in assistenza)\n• Bonifico: chiedi l'IBAN in assistenza\n• Buono Amazon: invia il codice di riscatto o il link in assistenza\n• Crypto: accettiamo quasi tutte le principali (BTC, ETH, USDT, LTC...): in assistenza ti diamo l'indirizzo giusto per moneta e rete\n\nDopo il pagamento scrivici in assistenza con la prova: attiviamo subito il servizio. Il saldo del negozio si accumula con bonus e referral e puoi usarlo per pagare i tuoi ordini, anche in parte.",))
        c.execute("INSERT INTO settings(key,value) VALUES('payment_text_v2','1')")
    if "permissions" not in acols:
        _alter_or_queue(c, "ALTER TABLE admins ADD COLUMN permissions TEXT DEFAULT ''")
    hmig = c.execute("SELECT value FROM settings WHERE key='helpers_v1'").fetchone()
    if not hmig:
        c.execute("UPDATE admins SET active=1 WHERE role='subadmin'")
        c.execute("UPDATE admins SET permissions='[\"orders\",\"services\",\"customers\"]' WHERE role='subadmin' AND (permissions IS NULL OR permissions='')")
        c.execute("INSERT INTO settings(key,value) VALUES('helpers_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        c.commit()
    _pmig = c.execute("SELECT value FROM settings WHERE key='vip_platinum_v1'").fetchone()
    if not _pmig:
        _rp = c.execute("SELECT value FROM settings WHERE key='vip_reseller_pct'").fetchone()
        c.execute("INSERT INTO settings(key,value) VALUES('vip_platinum_cents','50000') ON CONFLICT(key) DO UPDATE SET value='50000'")
        c.execute("INSERT INTO settings(key,value) VALUES('vip_platinum_pct',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ((_rp[0] if _rp else "15"),))
        c.execute("UPDATE customers SET vip_override='Platinum' WHERE vip_override='Reseller'")
        for _k, _old, _new in (("faq_text", "Silver da 50€ di spesa (5% di sconto), Gold da 150€ (10%), Platinum da 500€ (15%). Lo sconto si applica da solo.", "Silver da 50€ di spesa (5% di sconto), Gold da 150€ (10%), Platinum da 500€ (15%). Lo sconto si applica da solo."), ("faq_text_en", "Silver from €50 spent (5% off), Gold from €150 (10%), Platinum from €500 (15%). Discounts apply automatically.", "Silver from €50 spent (5% off), Gold from €150 (10%), Platinum from €500 (15%). Discounts apply automatically.")):
            _fv = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
            if _fv and _old in (_fv[0] or ""):
                c.execute("UPDATE settings SET value=? WHERE key=?", ((_fv[0]).replace(_old, _new), _k))
        c.execute("INSERT INTO settings(key,value) VALUES('vip_platinum_v1','1')")
    _pm2 = c.execute("SELECT value FROM settings WHERE key='vip_platinum_v2'").fetchone()
    if not _pm2:
        for _k, _old, _new in (("faq_text", "Gold da 150€ (10%)", "Gold da 150€ (10%), Platinum da 500€ (15%)"), ("faq_text_en", "Gold from €150 (10%)", "Gold from €150 (10%), Platinum from €500 (15%)")):
            _fv = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
            if _fv and _old in (_fv[0] or "") and "Platinum" not in (_fv[0] or ""):
                c.execute("UPDATE settings SET value=? WHERE key=?", ((_fv[0]).replace(_old, _new), _k))
        c.execute("INSERT INTO settings(key,value) VALUES('vip_platinum_v2','1')")
    if not c.execute("SELECT value FROM settings WHERE key='ghost_sub_v1'").fetchone():
        try:
            c.execute("DELETE FROM subscriptions WHERE status='expired' AND expires_at<=started_at+3600")
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('ghost_sub_v1','1')")
    if not c.execute("SELECT value FROM settings WHERE key='views_reset_v1'").fetchone():
        # Le visite prodotto accumulate durante le prove pre-lancio non
        # devono sporcare le statistiche: si riparte da zero al lancio.
        try:
            c.execute("UPDATE products SET views=0")
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('views_reset_v1','1')")
    if not c.execute("SELECT value FROM settings WHERE key='botusers_v1'").fetchone():
        # Registra in bot_users chi ha gia' aperto la mini app (clienti con
        # telegram_id) ma non ha mai premuto /start: il conteggio Utenti
        # della Dashboard deve includerli.
        try:
            for _cu in c.execute("SELECT telegram_id, name FROM customers WHERE telegram_id IS NOT NULL AND telegram_id<>''").fetchall():
                _tid = str(_cu["telegram_id"])
                _code = "r" + format(int(_tid) * 7919 % 1679616, "x").rjust(4, "0") + format(int(_tid) % 1296, "x").rjust(2, "0")
                c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen,referral_code) VALUES(?,?,?,?,?) ON CONFLICT(telegram_id) DO NOTHING", (_tid, None, _cu["name"], int(time.time()), _code))
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('botusers_v1','1')")
    if not c.execute("SELECT value FROM settings WHERE key='ghost_sub_v2'").fetchone():
        # v2: la pulizia v1 e' girata prima della copia dei dati su Neon,
        # che ha riportato il servizio fantasma: ripulisce dopo la migrazione.
        try:
            c.execute("DELETE FROM subscriptions WHERE status='expired' AND expires_at<=started_at+3600")
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('ghost_sub_v2','1')")
    if not c.execute("SELECT value FROM settings WHERE key='reset_launch_v1'").fetchone():
        # Reset di lancio (richiesto da Giacomo il 2026-12-17): ordini,
        # servizi, movimenti e statistiche di prova azzerati; restano
        # prodotti, categorie, coupon, annunci, impostazioni e clienti
        # (con contatori a zero, codici referral invariati).
        for _t in ("order_sub_effects", "order_proofs", "order_items", "orders",
                   "subscriptions", "balance_movements", "coupon_uses", "referrals",
                   "cart_state", "restock_alerts", "admin_logs"):
            try:
                c.execute(f"DELETE FROM {_t}")
            except Exception:
                pass
        try:
            c.execute("UPDATE customers SET balance_cents=0, credits=0, vip_override=NULL, last_bonus_claim=0")
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('reset_launch_v1','1')")
    if not c.execute("SELECT value FROM settings WHERE key='reset_launch_v2'").fetchone():
        # v2: un replay VIP dal dispositivo ha potuto reimpostare il livello
        # dopo il reset v1; riazzera con esiti separati e conteggi nei log.
        for _sql in ("DELETE FROM order_sub_effects", "DELETE FROM order_proofs",
                     "DELETE FROM order_items", "DELETE FROM orders",
                     "DELETE FROM subscriptions", "DELETE FROM balance_movements",
                     "DELETE FROM coupon_uses", "DELETE FROM referrals",
                     "DELETE FROM cart_state", "DELETE FROM restock_alerts",
                     "DELETE FROM admin_logs",
                     "UPDATE customers SET balance_cents=0",
                     "UPDATE customers SET credits=0",
                     "UPDATE customers SET vip_override=NULL",
                     "UPDATE customers SET last_bonus_claim=0"):
            try:
                c.execute(_sql)
            except Exception as _re2:
                print("RESET v2 skip:", _sql, _re2, flush=True)
        try:
            _oc = c.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
            _vc = c.execute("SELECT COUNT(*) FROM customers WHERE vip_override IS NOT NULL").fetchone()[0]
            print(f"RESET v2: ordini={_oc} override_vip={_vc}", flush=True)
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('reset_launch_v2','1')")
    if not c.execute("SELECT value FROM settings WHERE key='cleanup_launch_v3'").fetchone():
        # Pulizia finale pre-lancio (richiesta da Giacomo il 2026-12-18):
        # elimina ordini di prova, recensione di prova, servizi e statistiche
        # collegate. Restano prodotti, categorie, coupon, annunci,
        # impostazioni, valutazioni iniziali e clienti azzerati.
        for _sql in ("DELETE FROM order_sub_effects", "DELETE FROM order_proofs",
                     "DELETE FROM order_items", "DELETE FROM orders",
                     "DELETE FROM subscriptions", "DELETE FROM balance_movements",
                     "DELETE FROM coupon_uses", "DELETE FROM referrals",
                     "DELETE FROM reviews", "DELETE FROM cart_state",
                     "DELETE FROM restock_alerts", "DELETE FROM admin_logs",
                     "UPDATE customers SET balance_cents=0",
                     "UPDATE customers SET credits=0",
                     "UPDATE customers SET vip_override=NULL",
                     "UPDATE customers SET last_bonus_claim=0",
                     "UPDATE products SET views=0"):
            try:
                c.execute(_sql)
            except Exception as _ce3:
                print("CLEANUP v3 skip:", _sql, _ce3, flush=True)
        try:
            _oc = c.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
            _rc = c.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]
            print(f"CLEANUP v3: ordini={_oc} recensioni={_rc}", flush=True)
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('cleanup_launch_v3','1')")
    c.execute("CREATE TABLE IF NOT EXISTS reviews(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, order_id INTEGER, stars INTEGER NOT NULL, text TEXT DEFAULT '', visible INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL)")
    _scols2 = [r["name"] for r in c.execute("PRAGMA table_info(subscriptions)").fetchall()]
    if _scols2 and "remind_at" not in _scols2:
        _alter_or_queue(c, "ALTER TABLE subscriptions ADD COLUMN remind_at INTEGER DEFAULT 0")
    if not c.execute("SELECT value FROM settings WHERE key='photos_v2'").fetchone():
        c.execute("UPDATE products SET photo_url='/static/emby-logo.jpg' WHERE name IN ('Emby','Crediti Emby')")
        c.execute("UPDATE products SET photo_url='/static/joytv-logo.jpg' WHERE name IN ('JoyTV','Crediti JOYTV')")
        c.execute("UPDATE products SET photo_url='/static/nowptv-logo.jpg' WHERE name='NOWPTV'")
        c.execute("INSERT INTO settings(key,value) VALUES('photos_v2','1')")
    if not c.execute("SELECT value FROM settings WHERE key='photos_v3'").fetchone():
        c.execute("UPDATE products SET photo_url='/static/crediti-emby.jpg' WHERE name='Crediti Emby'")
        c.execute("UPDATE products SET photo_url='/static/crediti-joytv.jpg' WHERE name='Crediti JOYTV'")
        c.execute("INSERT INTO settings(key,value) VALUES('photos_v3','1')")
    def _ddl_retry(_sql):
        # fd: mai retry/sleep inline (era ~8s per ALTER in startup e
        # teneva chiusa la porta). Se la colonna c'e gia, niente da
        # fare; altrimenti coda background sequenziale.
        if _ddl_already(c, _sql):
            return True
        return _queue_ddl(_sql)
    _pcols = [r["name"] for r in c.execute("PRAGMA table_info(products)").fetchall()]
    if _pcols and "seed_stars" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN seed_stars REAL DEFAULT 0")
    if _pcols and "seed_count" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN seed_count INTEGER DEFAULT 0")
    if _pcols and "seed_sales" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN seed_sales INTEGER DEFAULT 0")
    if _pcols and "trial_hours" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN trial_hours INTEGER DEFAULT 0")
    if _pcols and "guide_text" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN guide_text TEXT DEFAULT ''")
    _ddl_retry("ALTER TABLE products ADD COLUMN offer_kind TEXT DEFAULT ''")
    _ddl_retry("ALTER TABLE products ADD COLUMN offer_value INTEGER DEFAULT 0")
    _ddl_retry("ALTER TABLE products ADD COLUMN offer_ends_at INTEGER DEFAULT 0")
    _ddl_retry("ALTER TABLE subscriptions ADD COLUMN trial_followup_sent INTEGER DEFAULT 0")
    _ddl_retry("ALTER TABLE bot_users ADD COLUMN source_channel TEXT DEFAULT ''")
    _ddl_retry("ALTER TABLE bot_users ADD COLUMN source_target TEXT DEFAULT ''")
    _ddl_retry("ALTER TABLE bot_users ADD COLUMN source_at INTEGER DEFAULT 0")
    if _pcols and "maint_on" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN maint_on INTEGER DEFAULT 0")
    if _pcols and "maint_text" not in _pcols:
        _ddl_retry("ALTER TABLE products ADD COLUMN maint_text TEXT DEFAULT ''")
    # dr: guide installazione generiche modificabili (solo se vuote, una volta)
    try:
        if not c.execute("SELECT value FROM settings WHERE key='guide_v1'").fetchone():
            _guides = {
             "Emby": "1) Dopo l'ordine ti scriviamo in assistenza con le credenziali e l'app da usare.\n2) Installa l'app che ti indichiamo in assistenza su TV, telefono o tablet.\n3) Accedi con le credenziali ricevute e scegli film o serie.\nProblemi? Scrivici in assistenza: ti aiutiamo noi.",
             "JoyTV": "⚠️ JoyTV non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi scegli NOWPTV.\n1) Dopo l'ordine ti scriviamo in assistenza con le credenziali e l'app da usare.\n2) Installa l'app che ti indichiamo in assistenza sul tuo dispositivo.\n3) Accedi con le credenziali ricevute e scegli canale live, film o serie TV.\nProblemi? Scrivici in assistenza: ti aiutiamo noi.",
             "NOWPTV": "1) Dopo l'ordine ti scriviamo in assistenza con le credenziali e l'app da usare.\n2) Installa l'app che ti indichiamo in assistenza su TV, telefono o tablet.\n3) Accedi con le credenziali ricevute e scegli canale live, film o serie TV.\nProblemi? Scrivici in assistenza: ti aiutiamo noi."}
            for _gn, _gt in _guides.items():
                c.execute("UPDATE products SET guide_text=? WHERE name=? AND COALESCE(guide_text,'')=''", (_gt, _gn))
            c.execute("INSERT INTO settings(key,value) VALUES('guide_v1','1')")
    except Exception:
        pass
    # dr: calendario partite (modificabile in Admin -> Negozio). Seed solo
    # fixture verificate nei documenti feste; le passate si nascondono da sole.
    try:
        if not c.execute("SELECT value FROM settings WHERE key='matches_v1'").fetchone():
            _matches = ("2026-12-26 13:30 | Aston Villa - Leeds | Premier League\n"
                        "2026-12-26 18:30 | Hull - Liverpool | Premier League\n"
                        "2026-12-26 21:00 | Newcastle - Manchester City | Premier League\n"
                        "2026-12-27 15:00 | Coventry - Chelsea | Premier League\n"
                        "2026-12-27 17:30 | Manchester United - Nottingham Forest | Premier League\n"
                        "2026-12-27 20:00 | Crystal Palace - Arsenal | Premier League")
            if not c.execute("SELECT value FROM settings WHERE key='matches_text'").fetchone():
                c.execute("INSERT INTO settings(key,value) VALUES('matches_text',?)", (_matches,))
            c.execute("INSERT INTO settings(key,value) VALUES('matches_v1','1')")
    except Exception:
        pass
    _ccols_tags = [r["name"] for r in c.execute("PRAGMA table_info(customers)").fetchall()]
    if _ccols_tags and "tags" not in _ccols_tags:
        _ddl_retry("ALTER TABLE customers ADD COLUMN tags TEXT DEFAULT ''")
    _ocols3 = [r["name"] for r in c.execute("PRAGMA table_info(orders)").fetchall()]
    if _ocols3 and "completed_at" not in _ocols3:
        _ddl_retry("ALTER TABLE orders ADD COLUMN completed_at INTEGER DEFAULT 0")
    # em: regole servizi nei testi salvati (una volta, poi modificabili in Admin).
    # Emby solo film/serie; JoyTV non su iOS ne Smart TV Samsung/LG.
    try:
        if not c.execute("SELECT value FROM settings WHERE key='em_texts_v1'").fetchone():
            _em = [
             ("UPDATE products SET description=description || ' ⚠️ JoyTV non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi scegli NOWPTV.' WHERE name='JoyTV' AND description NOT LIKE '%iOS%'", ()),
             ("UPDATE products SET description_en=description_en || ' ⚠️ JoyTV does not work on iPhone/iPad (iOS) or Samsung/LG Smart TVs: on those devices choose NOWPTV.' WHERE name='JoyTV' AND COALESCE(description_en,'') NOT LIKE '%iOS%'", ()),
             ("UPDATE products SET description=description || ' Solo film e serie TV: niente canali live, niente sport in diretta.' WHERE name='Emby' AND description NOT LIKE '%niente canali live%'", ()),
             ("UPDATE products SET description_en=description_en || ' Movies and TV series only: no live channels, no live sport.' WHERE name='Emby' AND COALESCE(description_en,'') NOT LIKE '%no live channels%'", ()),
             ("UPDATE products SET guide_text=? || guide_text WHERE name='JoyTV' AND COALESCE(guide_text,'')<>'' AND guide_text NOT LIKE '%iOS%'", ('⚠️ JoyTV non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi scegli NOWPTV.\n',)),
            ]
            for _q, _a in _em:
                try: c.execute(_q, _a)
                except Exception: pass
            for _k, _block in (
             ("faq_text", "\n\n📺 Quale servizio fa per me?\nEmby è solo film e serie TV: niente canali live, niente sport in diretta. JoyTV ha canali live, sport, film e serie TV. NOWPTV ha canali live, sport, film e serie TV ed è l'alternativa live su iPhone/iPad e Smart TV Samsung/LG. ⚠️ JoyTV non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi scegli NOWPTV. Dubbi sul tuo dispositivo? Chiedici in assistenza prima di ordinare."),
             ("faq_text_en", "\n\n📺 Which service is right for me?\nEmby is movies and TV series only: no live channels, no live sport. JoyTV has live channels, sport, movies and TV series. NOWPTV has live channels, sport, movies and TV series and is the live alternative on iPhone/iPad and Samsung/LG Smart TVs. ⚠️ JoyTV does not work on iPhone/iPad (iOS) or Samsung/LG Smart TVs: on those devices choose NOWPTV. Not sure about your device? Ask us in support before ordering.")):
                _r = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
                if _r and "JoyTV non funziona" not in (_r["value"] or "") and "JoyTV does not work" not in (_r["value"] or ""):
                    c.execute("UPDATE settings SET value=? WHERE key=?", ((_r["value"] or "") + _block, _k))
            c.execute("INSERT INTO settings(key,value) VALUES('em_texts_v1','1')")
    except Exception:
        pass
    # er: JoyTV ha anche film/serie TV (correzione Giacomo 2026-12-27).
    try:
        if not c.execute("SELECT value FROM settings WHERE key='er_texts_v1'").fetchone():
            _er = [
             ("UPDATE settings SET value=replace(value, 'JoyTV e NOWPTV sono i canali live e lo sport.', 'JoyTV ha canali live, sport, film e serie TV. NOWPTV è l''alternativa live.') WHERE key='faq_text'", ()),
             ("UPDATE settings SET value=replace(value, 'JoyTV and NOWPTV are the live channels and sport.', 'JoyTV has live channels, sport, movies and TV series. NOWPTV has live channels, sport, movies and TV series and is the live alternative on iPhone/iPad and Samsung/LG Smart TVs.') WHERE key='faq_text_en'", ()),
             ("UPDATE settings SET value=replace(value, '🍿 Per film e serie TV c''è Emby.', '🍿 Con JoyTV hai già live, film e serie TV.') WHERE key='daily_post_template'", ()),
             ("UPDATE products SET description=replace(description, 'Canali live e sport in alta qualità', 'Canali live, sport, film e serie TV in alta qualità') WHERE name='JoyTV'", ()),
             ("UPDATE products SET description_en=replace(description_en, 'Live channels and sports in high quality', 'Live channels, sports, movies and TV series in high quality') WHERE name='JoyTV'", ()),
             ("UPDATE products SET description=description || ' Include anche film e serie TV.' WHERE name='JoyTV' AND description NOT LIKE '%film e serie%'", ()),
             ("UPDATE products SET description_en=description_en || ' Movies and TV series are included too.' WHERE name='JoyTV' AND COALESCE(description_en,'') NOT LIKE '%Movies and TV series%'", ()),
            ]
            for _q,_a in _er:
                try: c.execute(_q,_a)
                except Exception: pass
            c.execute("INSERT INTO settings(key,value) VALUES('er_texts_v1','1')")
    except Exception:
        pass
    if not c.execute("SELECT value FROM settings WHERE key='trial_v1'").fetchone():
        try:
            c.execute("UPDATE products SET trial_hours=24 WHERE name='Emby'")
            c.execute("UPDATE products SET trial_hours=1 WHERE name='JoyTV'")
            c.execute("UPDATE products SET trial_hours=-1 WHERE name='NOWPTV'")
            c.execute("INSERT INTO settings(key,value) VALUES('trial_v1','1')")
        except Exception:
            pass  # fd: colonna in coda DDL su DB vecchio; riprova al prossimo avvio
    if not c.execute("SELECT value FROM settings WHERE key='photos_v4'").fetchone():
        c.execute("UPDATE products SET photo_url='/static/emby-logo2.jpg' WHERE name='Emby'")
        c.execute("INSERT INTO settings(key,value) VALUES('photos_v4','1')")
    vmig = c.execute("SELECT value FROM settings WHERE key='vip_thresholds_v2'").fetchone()
    if not vmig:
        c.execute("INSERT INTO settings(key,value) VALUES('vip_silver_cents','5000') ON CONFLICT(key) DO UPDATE SET value='5000'")
        c.execute("INSERT INTO settings(key,value) VALUES('vip_gold_cents','15000') ON CONFLICT(key) DO UPDATE SET value='15000'")
        c.execute("INSERT INTO settings(key,value) VALUES('vip_thresholds_v2','1')")
    mig = c.execute("SELECT value FROM settings WHERE key='v3_migrated'").fetchone()
    if not mig:
        c.execute("UPDATE products SET stock=-1 WHERE stock=0")
        c.execute("INSERT INTO settings(key,value) VALUES('v3_migrated','1')")
    defaults = {"shop_name": "Rainbow Service Shop", "telegram_username": "RainbowServiceShopBot",
                "delivery_note": "Dopo l'ordine scrivici in assistenza per attivazione e credenziali.",
                "delivery_note_en": "After ordering message us in support for activation and credentials.",
                "maintenance": "0", "credits_discounts": "1", "maintenance_msg": "Negozio in manutenzione, torniamo presto!",
                "referral_enabled": "1", "referral_amount_cents": "100",
                "bonus_daily_enabled": "0", "bonus_daily_cents": "10",
                "vip_silver_cents": "5000", "vip_gold_cents": "15000", "vip_platinum_cents": "50000", "vip_silver_pct": "5", "vip_gold_pct": "10", "vip_platinum_pct": "15", "vip_reseller_pct": "15",
                "notify_expiry": "1",
                "promo_enabled": "0", "promo_name": "🎄 Promo Natale", "promo_until": "1798325999", "promo_pct": "15",
                "promo_d90": "15", "promo_d180": "30", "promo_d365": "60", "promo_cr_every": "30", "promo_cr_bonus": "5",
                "faq_text": "🛍️ Come funziona il negozio?\nApri il negozio dal bot, scegli il prodotto e il piano (1, 3, 6 o 12 mesi), aggiungilo al carrello e conferma l'ordine. Scrivici in assistenza per pagamento e credenziali.\n\n💳 Come pago?\nPayPal, bonifico, carte regalo Amazon o crypto: i dettagli te li diamo in assistenza dopo l'ordine. Puoi anche usare il saldo interno, tutto o in parte.\n\n🔑 Quando ricevo le credenziali?\nDopo il pagamento, direttamente in chat con l'assistenza. Nel Profilo trovi i tuoi servizi attivi e le scadenze.\n\n🔁 Come rinnovo?\nAcquista di nuovo lo stesso servizio, anche dal pulsante Rinnova nel Profilo: i giorni residui vengono conservati. Ti avvisiamo noi prima della scadenza.\n\n🎟️ Come uso un coupon?\nNel carrello tocca uno dei coupon disponibili oppure inserisci il codice e premi Applica. BENVENUTO10 dà il 10% di sconto sul primo ordine (sui servizi streaming).\n\n👑 VIP\nSilver da 50€ di spesa (5% di sconto), Gold da 150€ (10%), Platinum da 500€ (15%). Lo sconto si applica da solo.\n\n🎁 Referral\nInvita un amico con il tuo link nel Profilo: 1€ per te e 1€ per lui al primo acquisto.\n\n🪙 Crediti Reseller\nI crediti sono la valuta dei pannelli rivenditori: ogni servizio ha il suo pannello, e con i crediti attivi e rinnovi i servizi dei tuoi clienti. Li acquisti a quantità come un prodotto (il prezzo a credito cambia in base alla quantità e al livello raggiunto: i dettagli sono nella scheda del prodotto): dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati.\n\n🎧 Serve aiuto?\nTocca Scrivi all'assistenza: ti rispondiamo in chat il prima possibile.",
                "support_text": "Scrivici qui su Telegram: rispondiamo il prima possibile.",
                "support_url": "https://t.me/RainbowServiceShopBot", "matches_auto_enabled": "1",
                "daily_post_enabled": "0", "daily_post_channel": "", "daily_post_hour": "9", "daily_post_lead_hours": "2", "daily_post_style": "neon", "daily_post_last_date": "", "daily_post_template": "📅 Eventi di oggi — {data}\n\n🔁 JoyTV in scadenza? Rinnova dal negozio: i giorni residui restano.\n🍿 JoyTV: live, film e serie TV. NOWPTV anche su iPhone/iPad e Samsung/LG.",
                "contest_enabled": "0", "contest_title": "", "contest_title_en": "", "contest_prize": "", "contest_prize_en": "", "contest_ends_at": "0",
                "faq_text_en": "🛍️ How does the shop work?\nOpen the shop from the bot, pick a product and plan (1, 3, 6 or 12 months), add it to the cart and confirm your order. Message us in support for payment and credentials.\n\n💳 How do I pay?\nPayPal, bank transfer, Amazon gift cards or crypto: we share the details in support after your order. You can also use your shop balance, fully or partially.\n\n🔑 When do I get my credentials?\nAfter payment, directly in the support chat. Your active services and expiry dates are in your Profile.\n\n🔁 How do I renew?\nBuy the same service again, or use the Renew button in your Profile: remaining days are kept. We remind you before expiry.\n\n🎟️ How do I use a coupon?\nIn the cart, tap one of the available coupons or enter the code and tap Apply. BENVENUTO10 gives 10% off your first order (on streaming services).\n\n👑 VIP\nSilver from €50 spent (5% off), Gold from €150 (10%), Platinum from €500 (15%). Discounts apply automatically.\n\n🎁 Referral\nInvite a friend with your Profile link: €1 for you and €1 for them on their first purchase.\n\n🪙 Reseller credits\nCredits are the currency of reseller panels: each service has its own panel, and credits let you activate and renew your clients' services. You buy them by quantity, like a product (the price per credit depends on the quantity and level reached: details are on the product page): after your order we send you the panel login credentials with your credits loaded, via support.\n\n🎧 Need help?\nTap Message support: we reply in chat as soon as possible.",
                "payment_text_en": "Payment methods:\n• PayPal: via donation link (ask in support)\n• Bank transfer: ask for the IBAN in support\n• Amazon gift card: send the redemption code or link in support\n• Crypto: we accept almost all major coins (BTC, ETH, USDT, LTC...): support will give you the right address for coin and network\n\nAfter paying, message support with your proof of payment: we activate your service right away. Your shop balance grows with bonuses and referrals and can be used to pay for orders, even partially.",
                "support_text_en": "Message us here on Telegram: we reply as soon as possible.",
                "payment_text": "Metodi di pagamento:\n• PayPal: tramite link donazioni (chiedi in assistenza)\n• Bonifico: chiedi l'IBAN in assistenza\n• Buono Amazon: invia il codice di riscatto o il link in assistenza\n• Crypto: accettiamo quasi tutte le principali (BTC, ETH, USDT, LTC...): in assistenza ti diamo l'indirizzo giusto per moneta e rete\n\nDopo il pagamento scrivici in assistenza con la prova: attiviamo subito il servizio. Il saldo del negozio si accumula con bonus e referral e puoi usarlo per pagare i tuoi ordini, anche in parte."}
    for k, v in defaults.items():
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
    _OLD_FAQ_IT = "🛒 Come acquisto?\nScegli il prodotto nel catalogo, aggiungilo al carrello e conferma l'ordine.\n\n💳 Come pago?\nPuoi pagare con il saldo interno oppure tramite assistenza: dopo l'ordine ti scriviamo su Telegram.\n\n🔁 Come rinnovo?\nAcquista di nuovo lo stesso servizio: i giorni residui vengono conservati.\n\n👑 VIP\nSilver da 50€ di spesa (5% di sconto), Gold da 150€ (10%).\n\n🎁 Referral\nInvita un amico con il tuo link: 1€ per te e 1€ per lui al primo acquisto."
    _OLD_FAQ_EN = "🛒 How do I buy?\nPick a product in the catalog, add it to the cart and confirm your order.\n\n💳 How do I pay?\nPay with your shop balance or via support: after ordering we message you on Telegram.\n\n🔁 How do I renew?\nBuy the same service again: remaining days are kept.\n\n👑 VIP\nSilver from €50 spent (5% off), Gold from €150 (10%).\n\n🎁 Referral\nInvite a friend with your link: €1 for you and €1 for them on their first purchase."
    c.execute("UPDATE settings SET value=? WHERE key='faq_text' AND value=?", (defaults["faq_text"], _OLD_FAQ_IT))
    c.execute("UPDATE settings SET value=? WHERE key='faq_text_en' AND value=?", (defaults["faq_text_en"], _OLD_FAQ_EN))
    _fc = c.execute("SELECT value FROM settings WHERE key='faq_credits_v1'").fetchone()
    if not _fc:
        _f = c.execute("SELECT value FROM settings WHERE key='faq_text'").fetchone()
        if _f and "si sommano al tuo saldo crediti" in _f["value"]:
            c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("faq_text", _f["value"].replace("I crediti acquistati si sommano al tuo saldo crediti, visibile nel Profilo.", "I crediti sono la valuta dei pannelli rivenditori: ogni servizio ha il suo pannello, e con i crediti attivi e rinnovi i servizi dei tuoi clienti. Li acquisti a quantità come un prodotto (il prezzo a credito cambia in base alla quantità e al livello raggiunto: i dettagli sono nella scheda del prodotto): dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati.")))
        _fe = c.execute("SELECT value FROM settings WHERE key='faq_text_en'").fetchone()
        if _fe and "add to your credit balance" in _fe["value"]:
            c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("faq_text_en", _fe["value"].replace("Purchased credits add to your credit balance, shown in your Profile.", "Credits are the currency of reseller panels: each service has its own panel, and credits let you activate and renew your clients' services. You buy them by quantity, like a product (the price per credit depends on the quantity and level reached: details are on the product page): after your order we send you the panel login credentials with your credits loaded, via support.")))
        c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("faq_credits_v1", "1"))
    _fc2 = c.execute("SELECT value FROM settings WHERE key='faq_credits_v2'").fetchone()
    if not _fc2:
        _old_it = "dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati."
        _new_it = "dopo l'ordine te li carichiamo noi sul tuo pannello del servizio: se non hai ancora un pannello, te lo creiamo noi e ti diamo le credenziali in assistenza."
        _old_en = "after your order we send you the panel login credentials with your credits loaded, via support."
        _new_en = "after your order we load them onto your service panel: if you don't have a panel yet, we create one for you and send you the login credentials via support."
        for _k, _o, _n in (("faq_text", _old_it, _new_it), ("faq_text_en", _old_en, _new_en)):
            _r = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
            if _r and _o in _r["value"]:
                c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (_k, _r["value"].replace(_o, _n)))
        for _svc in ("Emby", "JOYTV"):
            c.execute("UPDATE products SET description=REPLACE(description, ?, ?) WHERE name=?", ("Dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati.", f"Dopo l'ordine te li carichiamo noi sul tuo pannello {_svc}: se non hai ancora un pannello, te lo creiamo noi e ti diamo le credenziali in assistenza.", f"Crediti {_svc}"))
            c.execute("UPDATE products SET description_en=REPLACE(description_en, ?, ?) WHERE name=?", ("After your order we send you the panel login credentials with your credits loaded, via support.", f"After your order we load them onto your {_svc} panel: if you don't have a panel yet, we create one for you and send you the login credentials via support.", f"Crediti {_svc}"))
        c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("faq_credits_v2", "1"))
    _fc3 = c.execute("SELECT value FROM settings WHERE key='faq_credits_v3'").fetchone()
    if not _fc3:
        for _k, _o, _n in (("faq_text", "(più ne prendi, meno paghi ciascuno)", "(il prezzo a credito cambia in base alla quantità e al livello raggiunto: i dettagli sono nella scheda del prodotto)"), ("faq_text_en", "(the more you buy, the less each one costs)", "(the price per credit depends on the quantity and level reached: details are on the product page)")):
            _r = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
            if _r and _o in _r["value"]:
                c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (_k, _r["value"].replace(_o, _n)))
        c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("faq_credits_v3", "1"))
    # et: FAQ "Quale servizio fa per me?" rimossa (Giacomo 2026-12-28): resta la scelta guidata.
    try:
        if not c.execute("SELECT value FROM settings WHERE key='et_faq_choice_v1'").fetchone():
            for _k, _head in (("faq_text", "Quale servizio fa per me?"), ("faq_text_en", "Which service is right for me?")):
                _r = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
                if _r and _head in (_r["value"] or ""):
                    _paras = [x for x in (_r["value"] or "").split("\n\n") if _head not in x.split("\n")[0]]
                    c.execute("UPDATE settings SET value=? WHERE key=?", ("\n\n".join(_paras), _k))
            c.execute("INSERT INTO settings(key,value) VALUES('et_faq_choice_v1','1')")
    except Exception:
        pass
    _cd = c.execute("SELECT value FROM settings WHERE key='credits_disc_off_v1'").fetchone()
    if not _cd:
        c.execute("INSERT INTO settings(key,value) VALUES('credits_disc_off_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        c.execute("INSERT INTO settings(key,value) VALUES('credits_discounts','0') ON CONFLICT(key) DO UPDATE SET value='0'")
        c.commit()
    _wa = c.execute("SELECT value FROM settings WHERE key='welcome_ann_v1'").fetchone()
    if not _wa:
        c.execute("INSERT INTO settings(key,value) VALUES('welcome_ann_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        c.execute("INSERT INTO announcements(title,text,title_en,text_en,pinned,active,created_by,created_at) VALUES(?,?,?,?,1,1,'Muse',?)",
                  ("🎉 Benvenuto in Rainbow Service Shop!",
                   "Ciao e benvenuto! 🌈\n\nQui trovi i tuoi servizi streaming preferiti: scegli il piano che fa per te, invia l'ordine e scrivici in assistenza per completare tutto in pochi minuti.\n\n🎁 Per il tuo primo ordine usa il coupon BENVENUTO10: -10% di sconto (sui servizi streaming)!\n\n💬 Dubbi o domande? Scrivici in assistenza, rispondiamo noi di persona.\n\nBuono shopping! 🛍️",
                   "🎉 Welcome to Rainbow Service Shop!",
                   "Hello and welcome! 🌈\n\nHere you will find your favourite streaming services: pick the plan that suits you, send your order and message us in support to complete everything in a few minutes.\n\n🎁 For your first order use coupon BENVENUTO10: 10% off (on streaming services)!\n\n💬 Any questions? Message our support, we reply personally.\n\nHappy shopping! 🛍️",
                   int(time.time())))
        c.commit()
    _jv = c.execute("SELECT value FROM settings WHERE key='joytv_v1'").fetchone()
    if not _jv or _jv["value"] != "1":
        c.execute("INSERT INTO settings(key,value) VALUES('joytv_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        _ex = c.execute("SELECT id FROM products WHERE name='Crediti JOYTV'").fetchone()
        if not _ex:
            _tiers = [{"min": 30, "max": 75, "unit_cents": 200, "label": "Reseller"}, {"min": 76, "max": 150, "unit_cents": 100, "label": "Top Reseller"}, {"min": 151, "max": 0, "unit_cents": 150, "label": "Master"}]
            c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,category,stock,photo_url,visible,created_at,duration_days,plans,credit_tiers,credit_mode) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      ("Crediti JOYTV", 6000, None, "Crediti per il pannello rivenditori JOYTV. Dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati. Prezzo a tranche: i primi 75 crediti a 2,00 \u20ac, dal 76\u00b0 al 150\u00b0 a 1,00 \u20ac, dal 151\u00b0 a 1,50 \u20ac.", "Pannelli", -1, "", 1, int(time.time()), 0, "[]", json.dumps(_tiers), "tranche"))
        c.commit()
    _ev = c.execute("SELECT value FROM settings WHERE key='emby_v1'").fetchone()
    if not _ev or _ev["value"] != "1":
        c.execute("INSERT INTO settings(key,value) VALUES('emby_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        _ex2 = c.execute("SELECT id FROM products WHERE name='Crediti Emby'").fetchone()
        if not _ex2:
            _tiers2 = [{"min": 10, "max": 25, "unit_cents": 200, "label": ""}, {"min": 26, "max": 60, "unit_cents": 149, "label": ""}, {"min": 61, "max": 0, "unit_cents": 120, "label": ""}]
            c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,category,stock,photo_url,visible,created_at,duration_days,plans,credit_tiers,credit_mode) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      ("Crediti Emby", 2000, None, "Crediti per il pannello rivenditori Emby. Dopo l'ordine ti diamo in assistenza le credenziali di accesso al pannello con i crediti caricati. Prezzo a tranche: i primi 25 crediti a 2,00 \u20ac, dal 26\u00b0 al 60\u00b0 a 1,49 \u20ac, dal 61\u00b0 a 1,20 \u20ac.", "Pannelli", -1, "", 1, int(time.time()), 0, "[]", json.dumps(_tiers2), "tranche"))
        c.commit()
    _pv = c.execute("SELECT value FROM settings WHERE key='photos_v1'").fetchone()
    if not _pv or _pv["value"] != "1":
        c.execute("INSERT INTO settings(key,value) VALUES('photos_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        for _nm, _fn in (("Crediti JOYTV", "joytv.jpg"), ("Crediti Emby", "emby.jpg")):
            _pr = c.execute("SELECT id FROM products WHERE name=?", (_nm,)).fetchone()
            _fp = BASE / _fn
            if _pr and _fp.exists():
                _has = c.execute("SELECT product_id FROM product_photos WHERE product_id=?", (_pr["id"],)).fetchone()
                if not _has:
                    c.execute("INSERT INTO product_photos(product_id,mime,data,updated_at) VALUES(?,?,?,?)", (_pr["id"], "image/jpeg", _fp.read_bytes(), int(time.time())))
                    c.execute("UPDATE products SET photo_url=? WHERE id=?", (f"/api/photos/{_pr['id']}?v=1", _pr["id"]))
        c.commit()
    _edv = c.execute("SELECT value FROM settings WHERE key='en_desc_v1'").fetchone()
    if not _edv or _edv["value"] != "1":
        c.execute("INSERT INTO settings(key,value) VALUES('en_desc_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        c.execute("UPDATE products SET description_en=? WHERE name='Crediti JOYTV'", ("Credits for the JOYTV reseller panel. After your order we send you the panel login credentials with your credits loaded, via support. Tranche pricing: the first 75 credits at \u20ac2.00, credits 76\u2013150 at \u20ac1.00, from 151 at \u20ac1.50.",))
        c.execute("UPDATE products SET description_en=? WHERE name='Crediti Emby'", ("Credits for the Emby reseller panel. After your order we send you the panel login credentials with your credits loaded, via support. Tranche pricing: the first 25 credits at \u20ac2.00, credits 26\u201360 at \u20ac1.49, from 61 at \u20ac1.20.",))
        c.commit()

    _pv2 = c.execute("SELECT value FROM settings WHERE key='prodotti_veri_v1'").fetchone()
    if not _pv2 or _pv2["value"] != "1":
        c.execute("INSERT INTO settings(key,value) VALUES('prodotti_veri_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        for _cn, _cs in (("⚽️ Live", 1), ("🍿 Cinema & Serie", 2)):
            c.execute("INSERT INTO categories(name,sort) VALUES(?,?) ON CONFLICT(name) DO NOTHING", (_cn, _cs))
        # NOWPTV 1 Stream 3 mesi: 2700 = prezzo consigliato (9,00 €/mese, la scala scende a ogni piano).
        # Per tenere il prezzo originale di Giacomo (30,00 €) basta cambiare 2700 in 3000 qui sotto.
        _nowptv_plans = [
            {"label": "1 Stream · 1 mese", "days": 30, "price_cents": 1000},
            {"label": "1 Stream · 3 mesi", "days": 90, "price_cents": 3000},
            {"label": "1 Stream · 6 mesi", "days": 180, "price_cents": 5000},
            {"label": "1 Stream · 12 mesi", "days": 365, "price_cents": 9000},
            {"label": "2 Stream · 1 mese", "days": 30, "price_cents": 1200},
            {"label": "2 Stream · 3 mesi", "days": 90, "price_cents": 3200},
            {"label": "2 Stream · 6 mesi", "days": 180, "price_cents": 5500},
            {"label": "2 Stream · 12 mesi", "days": 365, "price_cents": 9500},
            {"label": "3 Stream · 1 mese", "days": 30, "price_cents": 1300},
            {"label": "3 Stream · 3 mesi", "days": 90, "price_cents": 3300},
            {"label": "3 Stream · 6 mesi", "days": 180, "price_cents": 6000},
            {"label": "3 Stream · 12 mesi", "days": 365, "price_cents": 10000},
        ]
        _prodotti_veri = [
            ("NOWPTV", "⚽️ Live", _nowptv_plans, "nowptv.jpg",
             "Accesso al servizio NOWPTV per la durata del piano scelto. Canali live, sport, film e serie TV in alta qualità: scegli il piano con le visioni in contemporanea che ti servono (1, 2 o 3 stream = dispositivi in contemporanea). Dopo l'ordine ti diamo le credenziali in assistenza e ti aiutiamo con la configurazione.",
             "Access to NOWPTV for the duration of your chosen plan. Live channels and sports in high quality: pick the plan with the simultaneous streams you need (1, 2 or 3 streams = devices at a time). After your order we send your credentials in support and help you set everything up."),
            ("JoyTV", "⚽️ Live", [
                {"label": "1 mese", "days": 30, "price_cents": 1000},
                {"label": "3 mesi", "days": 90, "price_cents": 2500},
                {"label": "6 mesi", "days": 180, "price_cents": 4000},
                {"label": "12 mesi", "days": 365, "price_cents": 7000},
            ], "joytv-stream.jpg",
             "Accesso al servizio JoyTV per la durata del piano scelto. Canali live, sport, film e serie TV in alta qualità, 2 dispositivi in contemporanea. ⚠️ JoyTV non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi scegli NOWPTV. Dopo l'ordine ti diamo le credenziali in assistenza e ti aiutiamo con la configurazione.",
             "Access to JoyTV for the duration of your chosen plan. Live channels, sports, movies and TV series in high quality, 2 devices at a time. ⚠️ JoyTV does not work on iPhone/iPad (iOS) or Samsung/LG Smart TVs: on those devices choose NOWPTV. After your order we send your credentials in support and help you set everything up."),
            ("Emby", "🍿 Cinema & Serie", [
                {"label": "1 mese", "days": 30, "price_cents": 500},
                {"label": "3 mesi", "days": 90, "price_cents": 1400},
                {"label": "6 mesi", "days": 180, "price_cents": 2700},
                {"label": "12 mesi", "days": 365, "price_cents": 5000},
            ], "emby-stream.jpg",
             "Accesso al servizio Emby per la durata del piano scelto. Solo film e serie TV in alta qualità (niente canali live, niente sport in diretta), 2 dispositivi in contemporanea. Dopo l'ordine ti diamo le credenziali in assistenza e ti aiutiamo con la configurazione.",
             "Access to Emby for the duration of your chosen plan. Movies and TV series only in high quality (no live channels, no live sport), 2 devices at a time. After your order we send your credentials in support and help you set everything up."),
        ]
        for _nm, _cat, _plans, _img, _desc, _descen in _prodotti_veri:
            _ex = c.execute("SELECT id FROM products WHERE name=?", (_nm,)).fetchone()
            if _ex:
                continue
            _minp = min(_p["price_cents"] for _p in _plans)
            c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,description_en,category,stock,photo_url,visible,created_at,duration_days,plans,credit_tiers,credit_mode) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      (_nm, _minp, None, _desc, _descen, _cat, -1, "", 1, int(time.time()), _plans[0]["days"], json.dumps(_plans), "[]", "fasce"))
            _pid = c.execute("SELECT id FROM products WHERE name=?", (_nm,)).fetchone()["id"]
            _fp = BASE / _img
            if _fp.exists():
                c.execute("INSERT INTO product_photos(product_id,mime,data,updated_at) VALUES(?,?,?,?) ON CONFLICT(product_id) DO NOTHING", (_pid, "image/jpeg", _fp.read_bytes(), int(time.time())))
                c.execute("UPDATE products SET photo_url=? WHERE id=?", (f"/api/photos/{_pid}?v=1", _pid))
        c.commit()
    _poff = c.execute("SELECT value FROM settings WHERE key='promo_off_v1'").fetchone()
    if not _poff:
        c.execute("UPDATE settings SET value='0' WHERE key='promo_enabled'")
        c.execute("INSERT INTO settings(key,value) VALUES('promo_off_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
    _cpcols = [r["name"] for r in c.execute("PRAGMA table_info(coupons)").fetchall()]
    if "first_order" not in _cpcols: _alter_or_queue(c, "ALTER TABLE coupons ADD COLUMN first_order INTEGER DEFAULT 0")
    if "public" not in _cpcols: _alter_or_queue(c, "ALTER TABLE coupons ADD COLUMN public INTEGER DEFAULT 1")
    wmig = c.execute("SELECT value FROM settings WHERE key='welcome_coupon_v1'").fetchone()
    if not wmig:
        c.execute("INSERT INTO coupons(code,kind,value,expires_at,max_uses,max_per_customer,min_order_cents,active,created_at,first_order) VALUES('BENVENUTO10','percent',10,NULL,0,1,0,1,?,1) ON CONFLICT(code) DO NOTHING", (int(time.time()),))
        c.execute("INSERT INTO settings(key,value) VALUES('welcome_coupon_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
    # ba: snapshot degli effetti abbonamento per ripristino completo all'annullo (D2)
    c.execute("CREATE TABLE IF NOT EXISTS order_sub_effects(id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, sub_id INTEGER NOT NULL, product_id INTEGER, days_added INTEGER NOT NULL DEFAULT 0, created_sub INTEGER NOT NULL DEFAULT 0, prev_product_name TEXT, prev_plan_label TEXT, prev_plan_days INTEGER, prev_order_id INTEGER, undone INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, secs_added INTEGER NOT NULL DEFAULT 0)")
    c.execute("CREATE INDEX IF NOT EXISTS ix_sub_effects_order ON order_sub_effects(order_id, undone)")
    # --- dj: vincoli e colonne di robustezza (idempotenti) ---
    try:
        _rcols = [r["name"] for r in c.execute("PRAGMA table_info(referrals)").fetchall()]
        if _rcols and "revoked_ref_cents" not in _rcols: _alter_or_queue(c, "ALTER TABLE referrals ADD COLUMN revoked_ref_cents INTEGER DEFAULT 0")
        if _rcols and "revoked_referred_cents" not in _rcols: _alter_or_queue(c, "ALTER TABLE referrals ADD COLUMN revoked_referred_cents INTEGER DEFAULT 0")
        _bcols2 = [r["name"] for r in c.execute("PRAGMA table_info(bot_users)").fetchall()]
        if _bcols2 and "created_at" not in _bcols2: _alter_or_queue(c, "ALTER TABLE bot_users ADD COLUMN created_at INTEGER DEFAULT 0")
        _sbcols = [r["name"] for r in c.execute("PRAGMA table_info(scheduled_broadcasts)").fetchall()]
        if _sbcols and "claimed_at" not in _sbcols: _alter_or_queue(c, "ALTER TABLE scheduled_broadcasts ADD COLUMN claimed_at INTEGER DEFAULT 0")
        c.execute("CREATE TABLE IF NOT EXISTS broadcast_sent(broadcast_id INTEGER NOT NULL, telegram_id TEXT NOT NULL, sent_at INTEGER NOT NULL, PRIMARY KEY(broadcast_id, telegram_id))")
        c.execute("CREATE INDEX IF NOT EXISTS ix_sched_bc ON scheduled_broadcasts(sent, send_at)")
        # una sola recensione per (ordine, prodotto): deduplica conservativa poi vincolo
        c.execute("DELETE FROM reviews WHERE id NOT IN (SELECT MAX(id) FROM reviews GROUP BY order_id, product_id)")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_reviews_order_product ON reviews(order_id, product_id)")
        c.execute("DELETE FROM coupon_uses WHERE order_id IS NOT NULL AND id NOT IN (SELECT MIN(id) FROM coupon_uses WHERE order_id IS NOT NULL GROUP BY coupon_id, order_id)")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_coupon_uses_order ON coupon_uses(coupon_id, order_id) WHERE order_id IS NOT NULL")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_orders_public_code ON orders(public_code) WHERE public_code IS NOT NULL AND public_code<>''")
    except Exception:
        pass
    _ecols = [r["name"] for r in c.execute("PRAGMA table_info(order_sub_effects)").fetchall()]
    if _ecols and "secs_added" not in _ecols:
        _ddl_retry("ALTER TABLE order_sub_effects ADD COLUMN secs_added INTEGER NOT NULL DEFAULT 0")
    # ba: testi BENVENUTO10 allineati (sui servizi streaming) anche sui DB gia avviati
    _ba = c.execute("SELECT value FROM settings WHERE key='welcome_streaming_v1'").fetchone()
    if not _ba:
        for _k, _o, _n in (("faq_text", "BENVENUTO10 dà il 10% di sconto sul primo ordine.", "BENVENUTO10 dà il 10% di sconto sul primo ordine (sui servizi streaming)."), ("faq_text_en", "BENVENUTO10 gives 10% off your first order.", "BENVENUTO10 gives 10% off your first order (on streaming services).")):
            _r = c.execute("SELECT value FROM settings WHERE key=?", (_k,)).fetchone()
            if _r and _o in _r["value"]:
                c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (_k, _r["value"].replace(_o, _n)))
        try:
            c.execute("UPDATE announcements SET text=replace(text, 'usa il coupon BENVENUTO10: -10% di sconto!', 'usa il coupon BENVENUTO10: -10% di sconto (sui servizi streaming)!') WHERE text LIKE '%BENVENUTO10%' AND text NOT LIKE '%(sui servizi streaming)%'")
            c.execute("UPDATE announcements SET text_en=replace(text_en, 'use coupon BENVENUTO10: 10% off!', 'use coupon BENVENUTO10: 10% off (on streaming services)!') WHERE text_en LIKE '%BENVENUTO10%' AND text_en NOT LIKE '%(on streaming services)%'")
        except Exception:
            pass
        c.execute("INSERT INTO settings(key,value) VALUES('welcome_streaming_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
    lmig = c.execute("SELECT value FROM settings WHERE key='payment_link_v1'").fetchone()
    if not lmig:
        c.execute("INSERT INTO settings(key,value) VALUES('payment_text',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                  ("💳 Metodi di pagamento accettati:\n\n• PayPal: https://whydonate.com/it/donate/sogno-da-realizzare\n• Bonifico bancario: chiedi l'IBAN in assistenza\n• Buono Amazon: invia il codice o il link in assistenza\n• Crypto (BTC, ETH, USDT, LTC e altre): ti diamo l'indirizzo in assistenza in base alla moneta e alla rete\n\nDopo il pagamento invia la prova in assistenza per l'attivazione.\n\n💰 Il saldo si accumula con bonus e referral e puoi usarlo per pagare gli ordini, anche in parte.",))
        c.execute("INSERT INTO settings(key,value) VALUES('payment_text_en',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                  ("💳 Accepted payment methods:\n\n• PayPal: https://whydonate.com/it/donate/sogno-da-realizzare\n• Bank transfer: ask for the IBAN in support\n• Amazon gift card: send the code or link in support\n• Crypto (BTC, ETH, USDT, LTC and more): we give you the address in support for your coin and network\n\nAfter paying, send the proof in support for activation.\n\n💰 Your balance grows with bonuses and referrals and can be used to pay for orders, even partially.",))
        c.execute("INSERT INTO settings(key,value) VALUES('support_url','https://t.me/embyrainbow_bot') ON CONFLICT(key) DO UPDATE SET value=excluded.value")
        c.execute("INSERT INTO settings(key,value) VALUES('payment_link_v1','1') ON CONFLICT(key) DO UPDATE SET value=excluded.value")
    c.commit(); c.close()

def _init_db_background():
    _delay = 2
    while True:
        try:
            init_db()
            _repair_owner_provenance_once()
            try:
                import dbconn as _dbc_mig
                _dbc_mig.migrate_to_pg()
            except BaseException as _mig_e:
                print("PG MIGRATION errore:", _mig_e, flush=True)
            try:
                import dbconn as _dbc_ready
                _dbc_ready.mark_startup_complete()
            except Exception:
                pass
            _DB_READY.set()
            print("DB READY: init completata in background (fd)", flush=True)
            return
        except BaseException as _init_e:
            print(f"DB INIT rimandata: {_init_e}; riprovo tra {_delay}s", flush=True)
            del _init_e
            try:
                import dbconn as _dbc_init
                _dbc_init.reset_pool()
            except Exception:
                pass
            time.sleep(_delay)
            _delay = min(30, _delay * 2)
def _start_db_init():
    with _DB_INIT_LOCK:
        if _DB_INIT_STARTED[0]: return
        _DB_INIT_STARTED[0] = True
    threading.Thread(target=_init_db_background, daemon=True).start()
_start_db_init()

def hash_pin(pin: str) -> str:
    salt = secrets.token_hex(16)
    h = hashlib.pbkdf2_hmac("sha256", pin.encode(), bytes.fromhex(salt), 120_000).hex()
    return f"{salt}${h}"

def check_pin(pin: str, stored: str) -> bool:
    try:
        salt, h = stored.split("$", 1)
        return hmac.compare_digest(hashlib.pbkdf2_hmac("sha256", pin.encode(), bytes.fromhex(salt), 120_000).hex(), h)
    except Exception:
        return False

def slugify(s: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")
    return s or secrets.token_hex(3)

def rowdict(r): return dict(r) if r else None

def admin_public(r):
    if not r: return None
    d = dict(r); d.pop("pin_hash", None); d["active"] = bool(d["active"])
    d["permissions"] = admin_perms(r) if "permissions" in d else []
    return d

# ---------- Telegram initData ----------
def validate_init_data(init_data: str):
    if not BOT_TOKEN or not init_data: return None
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
        given = pairs.pop("hash", "")
        check = "\n".join(f"{k}={pairs[k]}" for k in sorted(pairs))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        calc = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, given): return None
        _ad = int(pairs.get("auth_date", "0") or 0)
        if _ad <= 0 or _ad > time.time() + 300 or time.time() - _ad > 172800: return None
        user = json.loads(pairs.get("user", "{}"))
        _sp = str(pairs.get("start_param") or "")[:64]
        if _sp and isinstance(user, dict): user["_start_param"] = _sp
        return user
    except Exception:
        return None

_admin_cache = {}
def current_admin(authorization: Optional[str], x_telegram_init_data: Optional[str]):
    tg_user = validate_init_data(x_telegram_init_data or "")
    if tg_user:
        tid = str(tg_user.get("id", ""))
        _hit = _admin_cache.get(tid)
        if _hit and time.time() - _hit[0] < 120:
            return _hit[1], tg_user
        # Bounded lookup: identity resolution must never stall a request
        # during a database hiccup. On timeout serve the last known row
        # (or none) and refresh in the background.
        def _lookup():
            c2 = db()
            r2 = c2.execute("SELECT * FROM admins WHERE telegram_id=? AND active=1", (tid,)).fetchone()
            c2.close()
            return r2
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        _f = _ex.submit(_lookup)
        try:
            r = _f.result(timeout=1.5)
            _ex.shutdown(wait=False)
            if r:
                _admin_cache[tid] = (time.time(), r)
                return r, tg_user
            if _hit and _hit[1] is not None:
                # dn: la lookup e' COMPLETATA e vuota = il DB ha risposto:
                # l'admin e' stato disattivato/eliminato/rilegato, la
                # revoca vale subito. Solo un timeout (ramo except) tiene
                # la copia nota durante uno stallo.
                _admin_cache[tid] = (time.time(), None)
                return None, tg_user
            if _hit:
                _admin_cache[tid] = (time.time(), None)
                return None, tg_user
        except Exception:
            _ex.shutdown(wait=False)
            if _hit:
                def _bg():
                    try:
                        r3 = _f.result(timeout=20)
                        _admin_cache[tid] = (time.time(), r3)
                    except BaseException:
                        pass
                threading.Thread(target=_bg, daemon=True).start()
                return _hit[1], tg_user
            # No last-known row: admin recognition is critical, so give
            # the same lookup a longer window instead of answering
            # "not an admin" on a slow database moment.
            try:
                r = _f.result(timeout=6)
                _admin_cache[tid] = (time.time(), r)
                if r:
                    return r, tg_user
            except BaseException:
                pass
            return None, tg_user
        c = db()
        r = c.execute("SELECT * FROM admins WHERE telegram_id=? AND active=1", (tid,)).fetchone()
        if r: c.close(); _admin_cache[tid] = (time.time(), r); return r, tg_user
        if OWNER_TELEGRAM_ID and tid == str(OWNER_TELEGRAM_ID):
            owner = c.execute("SELECT * FROM admins WHERE role='owner'").fetchone()
            if not owner:
                name = (tg_user.get("first_name") or "Proprietario")
                cur = c.execute("INSERT INTO admins(username,name,pin_hash,role,seller_code,telegram_id) VALUES(?,?,?,?,?,?)",
                                ("owner", name, hash_pin(secrets.token_hex(16)), "owner", "owner", tid))
                c.commit(); owner = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone()
            c.close(); return owner, tg_user
        c.close(); _admin_cache[tid] = (time.time(), None); return None, tg_user
    if not (authorization and authorization.startswith("Bearer ")):
        return None, None
    c = db()
    # Session auth
    if authorization and authorization.startswith("Bearer "):
        tok = authorization[7:]
        r = c.execute("SELECT a.* FROM sessions s JOIN admins a ON a.id=s.admin_id WHERE s.token=? AND s.expires>? AND a.active=1",
                      (tok, int(time.time()))).fetchone()
        c.close(); return r, None
    c.close(); return None, None

PERMS = ["orders", "services", "customers", "products", "coupons", "bonus", "broadcast", "stats"]
def admin_perms(admin):
    if admin["role"] == "owner": return list(PERMS)
    try:
        v = json.loads(admin["permissions"] or "[]")
        return [p for p in v if p in PERMS] if isinstance(v, list) else []
    except Exception:
        return []
def require_admin(authorization, init_data, owner_only=False):
    admin, _ = current_admin(authorization, init_data)
    if not admin: raise HTTPException(401, "Accesso admin richiesto")
    if owner_only and admin["role"] != "owner": raise HTTPException(403, "Solo il proprietario può farlo")
    return admin
def require_perm(admin, perm):
    if perm not in admin_perms(admin):
        raise HTTPException(403, "Non hai il permesso per questa sezione: chiedi al proprietario")
def _require_perm_any(admin, perms):
    _ps = admin_perms(admin)
    if not any(p in _ps for p in perms):
        raise HTTPException(403, "Non hai il permesso per questa sezione: chiedi al proprietario")

def _tg_chunks(text, limit=4000):
    """Spezza un testo HTML Telegram in messaggi sotto il limite (4096):
    un testo lungo (es. istruzioni di pagamento) non deve far fallire
    l'intero invio in silenzio. Taglia ai confini di riga e chiude/
    riapre i tag HTML a cavallo del taglio."""
    text = str(text or "")
    if len(text) <= limit: return [text]
    import re as _re
    def _stack_of(s, stack):
        for _m in _re.finditer(r"<(/?)(b|i|u|s|code|pre|a)(?:\s[^>]*)?>", s):
            if _m.group(1):
                if stack and stack[-1][0] == _m.group(2): stack.pop()
            else:
                stack.append((_m.group(2), _m.group(0)))
        return stack
    chunks = []; stack = []; cur = ""
    def _flush():
        nonlocal cur, stack
        if not cur: return
        _st = _stack_of(cur, list(stack))
        chunks.append("".join(t for _, t in stack) + cur + "".join(f"</{n}>" for n, _ in reversed(_st)))
        stack = _st; cur = ""
    for _line in text.split("\n"):
        while len(_line) > limit - 200:
            _cut = _line[:limit - 200]
            _lt = _cut.rfind("<"); _gt = _cut.rfind(">")
            if _lt > _gt and _lt > 0: _cut = _cut[:_lt]
            _amp = _cut.rfind("&"); _semi = _cut.rfind(";")
            if _amp > _semi and _amp > 0: _cut = _cut[:_amp]
            if not _cut: _cut = _line[:limit - 200]
            if cur: _flush()
            cur = _cut; _flush(); _line = _line[len(_cut):]
        _add = _line if not cur else "\n" + _line
        if len(cur) + len(_add) > limit - 200:
            _flush(); cur = _line
        else:
            cur += _add
    _flush()
    return chunks or [""]

def _auto_cancel_line(hours, en=False):
    """Riga che comunica al cliente il termine di auto-annullo (dl):
    stesso testo in conferma ordine, promemoria e ordini manuali.
    Ore <= 0 = auto-annullo disattivo: nessuna riga."""
    try: _h = int(hours)
    except Exception: _h = 48
    if _h <= 0: return ""
    if en:
        return f"\n\n⏳ If we do not receive payment within {_h} hours, the order will be cancelled automatically: you can reorder whenever you like."
    return f"\n\n⏳ Se non riceviamo il pagamento entro {_h} ore, l'ordine viene annullato automaticamente: puoi riordinare quando vuoi."


# fb: diagnosi esatta invio Telegram (post giornaliero). Prima l'errore
# Telegram veniva buttato via e Admin vedeva solo "controlla canale/bot
# admin" anche quando il bot ERA admin: impossibile distinguere chat non
# trovata (gruppo privato senza @username / ID sbagliato), bot fuori dal
# gruppo, permessi mancanti, gruppo migrato a supergruppo.
def _tg_error(resp):
    """Estrae error_code/description/parameters da una risposta Telegram."""
    try:
        d = resp.json()
    except Exception:
        d = None
    if isinstance(d, dict) and not d.get("ok", True):
        return {"code": d.get("error_code"), "description": str(d.get("description") or "")[:300],
                "parameters": d.get("parameters") or {}}
    return {"code": getattr(resp, "status_code", None), "description": "", "parameters": {}}

def _tg_log_error(method, chat_id, err):
    print(f"TG ERROR {method} chat={chat_id} code={err.get('code')} desc={err.get('description')!r} params={err.get('parameters')}", flush=True)

def _normalize_daily_channel(raw):
    """Normalizza canale/gruppo post giornaliero. Ritorna (valore, errore).
    Accetta: @username, username, t.me/username, https://t.me/username,
    ID numerico (-100... supergruppo/canale, -... gruppo), link interno
    t.me/c/<id>/... dei gruppi privati (-> -100<id>). Il link invito
    t.me/+hash NON contiene l'ID: errore chiaro con la via giusta."""
    ch = str(raw or "").strip().replace(" ", "")
    if not ch:
        return "", None
    m = re.fullmatch(r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/c/(\d+)(?:/\d+)?/?(?:\?.*)?", ch)
    if m:
        return "-100" + m.group(1), None
    if re.fullmatch(r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/\+.+", ch) or "joinchat/" in ch:
        return None, ("Questo è un link di invito: non contiene l'ID del gruppo. "
                      "Rendi il bot admin del gruppo, poi in Admin scegli il gruppo dall'elenco rilevato "
                      "oppure scrivi nel gruppo /idgruppo@RainbowServiceShopBot e incolla l'ID numerico che risponde.")
    m = re.fullmatch(r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/([A-Za-z][A-Za-z0-9_]{3,})/?(?:\?.*)?", ch)
    if m:
        return "@" + m.group(1), None
    if re.fullmatch(r"-?\d+", ch):
        if len(ch.lstrip("-")) >= 5:
            return ch, None
        return None, "ID numerico troppo corto: per gruppi/canali serve l'ID completo (di solito inizia con -100)."
    name = ch[1:] if ch.startswith("@") else ch
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", name):
        return "@" + name, None
    return None, ("Canale/gruppo non valido: usa @username (solo canali/gruppi pubblici), "
                  "ID numerico (gruppi privati, di solito -100...) oppure scegli il gruppo rilevato dal bot.")

def _daily_error_message(channel, err):
    """Messaggio Admin in italiano dall'errore Telegram esatto."""
    desc = str((err or {}).get("description") or "")
    low = desc.lower()
    base = f"Invio non riuscito a {channel}."
    if "chat not found" in low:
        hint = ("Telegram non trova questa chat: se è un gruppo privato non ha @username, "
                "serve l'ID numerico (scegli il gruppo rilevato dal bot o usa /idgruppo@RainbowServiceShopBot nel gruppo); "
                "se è pubblico controlla l'@username e che il bot sia dentro il gruppo/canale.")
    elif "bot was kicked" in low or "bot is not a member" in low or "not a member" in low:
        hint = "Il bot non è (più) dentro il gruppo/canale: aggiungilo di nuovo e rendilo admin."
    elif "not enough rights" in low or "need administrator rights" in low or "chat_admin_required" in low or "have no rights" in low:
        hint = ("Il bot è dentro ma senza permessi di invio: rendilo admin con permesso di inviare messaggi"
                + (" e foto." if "photo" in low or "media" in low else "."))
    elif "group chat was upgraded" in low or (err or {}).get("parameters", {}).get("migrate_to_chat_id"):
        hint = "Il gruppo è diventato supergruppo e l'ID è cambiato: riprova, aggiorno l'ID da solo."
    elif "message is too long" in low or "caption is too long" in low:
        hint = "Testo troppo lungo per Telegram: accorcia il modello del post."
    elif "can't parse entities" in low:
        hint = "Formattazione del modello non valida per Telegram: togli eventuali < > dal modello."
    elif (err or {}).get("code") == 429:
        hint = "Telegram sta limitando gli invii: riprova tra poco."
    elif desc:
        hint = f"Telegram risponde: {desc}"
    else:
        hint = "Controlla canale/gruppo e che il bot sia admin con permesso di inviare messaggi."
    return base + " " + hint

def notify_telegram(chat_id, text, reply_markup=None, _detail=None):
    if not BOT_TOKEN or not chat_id: return False
    # dn: retry limitato su 429/rete e fallback testo piano su HTML
    # invalido: una notifica ordine non deve perdersi in silenzio.
    import httpx
    _ok = True
    for _i, _chunk in enumerate(_tg_chunks(text)):
        payload = {"chat_id": chat_id, "text": _chunk, "parse_mode": "HTML"}
        if reply_markup and _i == len(_tg_chunks(text)) - 1: payload["reply_markup"] = reply_markup
        _sent = False
        for _try in range(3):
            try:
                _r = httpx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=10)
                if _r.status_code == 200:
                    _sent = True; break
                if _r.status_code == 429:
                    try: _wait = min(10, int((_r.json().get("parameters") or {}).get("retry_after") or 2))
                    except Exception: _wait = 2
                    time.sleep(_wait); continue
                if _detail is not None:
                    _detail.clear(); _detail.update(_tg_error(_r)); _tg_log_error("sendMessage", chat_id, _detail)
                if _r.status_code == 400 and payload.get("parse_mode"):
                    payload = {"chat_id": chat_id, "text": re.sub(r"<[^>]+>", "", _chunk)}
                    if reply_markup and _i == len(_tg_chunks(text)) - 1: payload["reply_markup"] = reply_markup
                    continue
                break
            except Exception as _e:
                if _detail is not None:
                    _detail.clear(); _detail.update({"code": None, "description": f"rete: {_e}"[:200], "parameters": {}})
                time.sleep(1 + _try)
        _ok = _ok and _sent
    return _ok

def _owner_chat_id(c=None):
    if OWNER_CHAT_ID: return OWNER_CHAT_ID
    _own = c is None
    if _own: c = db()
    try:
        _r = c.execute("SELECT telegram_id, chat_id FROM admins WHERE role='owner' AND active=1").fetchone()
        return ((_r["chat_id"] or _r["telegram_id"]) if _r else "") or ""
    except Exception:
        return ""
    finally:
        if _own:
            try: c.close()
            except Exception: pass

def eur_fmt(cents):
    return f"€{cents/100:.2f}".replace(".", ",")

def esc_html(t):
    return str(t or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

def ensure_identity_tables(c):
    c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER, referral_code TEXT, source_channel TEXT DEFAULT '', source_target TEXT DEFAULT '', source_at INTEGER DEFAULT 0)")
    c.execute("CREATE TABLE IF NOT EXISTS identity_history(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, field TEXT NOT NULL, old_value TEXT, new_value TEXT, changed_at INTEGER NOT NULL)")
    for _ix in [
        "CREATE INDEX IF NOT EXISTS ix_customers_tg ON customers(telegram_id)",
        "CREATE INDEX IF NOT EXISTS ix_orders_cust ON orders(customer_id)",
        "CREATE INDEX IF NOT EXISTS ix_orders_status ON orders(status, created_at)",
        "CREATE INDEX IF NOT EXISTS ix_items_order ON order_items(order_id)",
        "CREATE INDEX IF NOT EXISTS ix_subs_cust ON subscriptions(customer_id, status)",
        "CREATE INDEX IF NOT EXISTS ix_subs_exp ON subscriptions(status, expires_at)",
        "CREATE INDEX IF NOT EXISTS ix_subs_order ON subscriptions(order_id)",
        "CREATE INDEX IF NOT EXISTS ix_bal_cust ON balance_movements(customer_id, created_at)",
        "CREATE INDEX IF NOT EXISTS ix_coupon_uses ON coupon_uses(coupon_id, customer_id)",
        "CREATE INDEX IF NOT EXISTS ix_identity_tg ON identity_history(telegram_id, changed_at)",
        "CREATE INDEX IF NOT EXISTS ix_admins_tg ON admins(telegram_id)",
        "CREATE INDEX IF NOT EXISTS ix_referrals_ref ON referrals(referrer_telegram_id)",
        "CREATE INDEX IF NOT EXISTS ix_restock_prod ON restock_alerts(product_id, notified)",
        "CREATE INDEX IF NOT EXISTS ix_price_alerts_prod ON price_alerts(product_id, notified)",
        "CREATE INDEX IF NOT EXISTS ix_logs_time ON admin_logs(created_at)",
        "CREATE INDEX IF NOT EXISTS ix_cart_updated ON cart_state(updated_at)",
    ]:
        try: c.execute(_ix)
        except Exception: pass

_identity_tables_ready = [False]
def log_identity(c, tid, name, username):
    """Track name/username changes: the Telegram ID is the permanent key, old identities stay linked.
    Returns True when something was written. Identity changes are always recorded
    immediately; the last_seen touch is throttled to once per 10 minutes so a
    plain shop opening stays read-only on the database."""
    if not tid: return False
    wrote = False
    try:
        if not _identity_tables_ready[0]:
            ensure_identity_tables(c); _identity_tables_ready[0] = True
        now = int(time.time())
        bu = c.execute("SELECT username, first_name, last_seen FROM bot_users WHERE telegram_id=?", (str(tid),)).fetchone()
        if not bu:
            _code = "r" + format(int(tid) * 7919 % 1679616, "x").rjust(4, "0") + format(int(tid) % 1296, "x").rjust(2, "0")
            c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen,referral_code) VALUES(?,?,?,?,?) ON CONFLICT(telegram_id) DO NOTHING", (str(tid), username, name, now, _code))
            wrote = True
            bu = c.execute("SELECT username, first_name, last_seen FROM bot_users WHERE telegram_id=?", (str(tid),)).fetchone()
        if bu:
            changed = False
            if username and bu["username"] and bu["username"] != username:
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (str(tid), "username", bu["username"], username, now)); changed = True
            if name and bu["first_name"] and bu["first_name"] != name:
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (str(tid), "name", bu["first_name"], name, now)); changed = True
            if changed or not bu["last_seen"] or now - int(bu["last_seen"]) >= 600:
                c.execute("UPDATE bot_users SET username=COALESCE(?,username), first_name=COALESCE(?,first_name), last_seen=? WHERE telegram_id=?", (username, name, now, str(tid))); wrote = True
        cu = c.execute("SELECT id, name FROM customers WHERE telegram_id=?", (str(tid),)).fetchone()
        if cu and name and cu["name"] and cu["name"] != name:
            c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (str(tid), "name", cu["name"], name, now))
            c.execute("UPDATE customers SET name=? WHERE id=?", (name, cu["id"])); wrote = True
    except Exception:
        pass
    return wrote

def prev_identities(c, tid, limit=3):
    try:
        rows = c.execute("SELECT field, old_value FROM identity_history WHERE telegram_id=? AND old_value IS NOT NULL AND old_value<>'' ORDER BY id DESC LIMIT 12", (str(tid),)).fetchall()
    except Exception:
        return []
    seen, out = set(), []
    for r in rows:
        v = ("@" + r["old_value"]) if r["field"] == "username" else r["old_value"]
        if v not in seen:
            seen.add(v); out.append(v)
        if len(out) >= limit: break
    return out



# fe: UNA sola popolazione canonica per Dashboard, lista Utenti/clienti,
# bot e conteggi collegati. Una persona = un ID Telegram (scheda cliente
# e/o identita bot unite, duplicati fusi) oppure una scheda manuale senza
# Telegram. Proprietario, aiutanti e identita di prova non sono utenti del
# negozio: prima Dashboard contava bot_users+customers (6, staff inclusi)
# mentre la lista mostrava solo customers (4).
_SALE_STATUSES_SQL = "('Completato','Confermato','In lavorazione','Pronto','Consegnato')"
_TEST_IDENTITY_NAMES = {"test", "prova", "demo", "test user", "utente test",
                        "cliente test", "test cliente", "utente prova",
                        "cliente prova", "demo user", "utente demo"}

def _is_test_identity(telegram_id="", name="", username=""):
    tid = str(telegram_id or "").strip()
    if tid and not re.fullmatch(r"[1-9][0-9]*", tid):
        return True
    for raw in (name, username):
        v = re.sub(r"[\s_-]+", " ", str(raw or "").strip().lstrip("@").lower()).strip()
        if v in _TEST_IDENTITY_NAMES or v.startswith(("test ", "prova ", "demo ")):
            return True
    return False

_TELEGRAM_SYSTEM_BOT_IDS = {"1087968824", "777000", "136817688"}
_KNOWN_SPAM_USERNAMES = {"futuresolution"}
def _is_bot_identity(telegram_id="", name="", username="", is_bot=False):
    """fe: bot Telegram/sistema e spam noti non sono utenti negozio.
    GroupAnonymousBot (admin anonimo nei gruppi) e futuresolution
    comparivano in provenienza come bot-only in piu rispetto alle
    persone reali. Username bot Telegram terminano per 'bot'."""
    if is_bot in (True, 1, "1", "true", "True"):
        return True
    tid = str(telegram_id or "").strip()
    if tid in _TELEGRAM_SYSTEM_BOT_IDS:
        return True
    uname = str(username or "").strip().lstrip("@").lower()
    if uname in _KNOWN_SPAM_USERNAMES or (len(uname) > 3 and uname.endswith("bot")):
        return True
    nname = re.sub(r"[\s_-]+", "", str(name or "").strip().lower())
    return nname in {"groupanonymousbot", "channelbot", "futuresolution"}

def _staff_telegram_ids(c):
    out = set()
    if str(OWNER_TELEGRAM_ID or "").strip():
        out.add(str(OWNER_TELEGRAM_ID).strip())
    try:
        for r in c.execute("SELECT telegram_id FROM admins WHERE telegram_id IS NOT NULL AND telegram_id<>''").fetchall():
            out.add(str(r["telegram_id"]).strip())
    except Exception:
        pass
    return out

def _canonical_people(c):
    """Persone reali del negozio, gia deduplicate ed escluse staff/test.

    Ogni elemento porta la scheda cliente rappresentativa (o None per chi
    ha solo l'identita bot), gli id cliente fusi e gli aggregati acquisti
    pagati non-prova. Dashboard e lista leggono entrambi da qui, quindi
    Utenti == Tutti e Clienti == filtro Clienti per costruzione.
    """
    staff = _staff_telegram_ids(c)
    try:
        ensure_identity_tables(c)
    except Exception:
        pass
    try:
        bot_rows = c.execute("SELECT * FROM bot_users").fetchall()
    except Exception:
        bot_rows = []
    bots = {}
    for r in bot_rows:
        tid = str(r["telegram_id"] or "").strip()
        if tid:
            bots[tid] = dict(r)
    paid = {}
    try:
        for r in c.execute(
            "SELECT customer_id, COUNT(*) n, COALESCE(SUM(total_cents),0) spent, "
            "COALESCE(MAX(COALESCE(NULLIF(completed_at,0), created_at)),0) last_at "
            f"FROM orders WHERE status IN {_SALE_STATUSES_SQL} "
            "AND COALESCE(payment_method,'')<>'prova' GROUP BY customer_id").fetchall():
            paid[int(r["customer_id"])] = {"orders_count": int(r["n"] or 0),
                                           "spent_cents": int(r["spent"] or 0),
                                           "last_order_at": int(r["last_at"] or 0)}
    except Exception:
        paid = {}
    groups = {}
    for r in c.execute("SELECT * FROM customers ORDER BY id DESC").fetchall():
        d = dict(r)
        tid = str(d.get("telegram_id") or "").strip()
        bot = bots.get(tid) if tid else None
        if tid and tid in staff:
            continue
        if _is_test_identity(tid, d.get("name"), (bot or {}).get("username")):
            continue
        if tid and _is_bot_identity(tid, d.get("name") or (bot or {}).get("first_name"),
                                    (bot or {}).get("username"), (bot or {}).get("is_bot")):
            continue
        key = ("tg:" + tid) if tid else ("customer:" + str(d["id"]))
        g = groups.setdefault(key, {"key": key, "telegram_id": tid or None,
                                    "rows": [], "bot": bot, "customer_ids": [],
                                    "orders_count": 0, "spent_cents": 0,
                                    "last_order_at": 0, "created_at": 0})
        g["rows"].append(d); g["customer_ids"].append(int(d["id"]))
        p = paid.get(int(d["id"]), {})
        g["orders_count"] += int(p.get("orders_count") or 0)
        g["spent_cents"] += int(p.get("spent_cents") or 0)
        g["last_order_at"] = max(g["last_order_at"], int(p.get("last_order_at") or 0))
        created = int(d.get("created_at") or 0)
        if created and (not g["created_at"] or created < g["created_at"]):
            g["created_at"] = created
    for tid, bot in bots.items():
        key = "tg:" + tid
        if key in groups or tid in staff:
            continue
        if _is_test_identity(tid, bot.get("first_name"), bot.get("username")):
            continue
        if _is_bot_identity(tid, bot.get("first_name"), bot.get("username"), bot.get("is_bot")):
            continue
        created = int(bot.get("created_at") or 0) if "created_at" in bot else 0
        groups[key] = {"key": key, "telegram_id": tid, "rows": [], "bot": bot,
                       "customer_ids": [], "orders_count": 0, "spent_cents": 0,
                       "last_order_at": 0, "created_at": created}
    people = []
    for g in groups.values():
        rows = g.pop("rows")
        # Scheda rappresentativa: prima chi ha comprato, poi saldo/id piu
        # recente. Le altre schede dello stesso ID restano fuse negli
        # aggregati, non compaiono come persone in piu.
        rep = min(rows, key=lambda d: (-paid.get(int(d["id"]), {}).get("orders_count", 0),
                                       int(d["id"]))) if rows else None
        g["customer"] = rep
        g["buyer"] = g["orders_count"] > 0
        g["blocked"] = bool(rep and int(rep.get("blocked") or 0))
        g["balance_cents"] = sum(int(d.get("balance_cents") or 0) for d in rows)
        g["vip_override"] = next((d.get("vip_override") for d in rows if d.get("vip_override")), None)
        _tags = []
        for d in rows:
            for _t in _parse_tags(d.get("tags")) if "_parse_tags" in globals() else []:
                if _t not in _tags: _tags.append(_t)
        g["tags"] = _tags
        bot = g.get("bot") or {}
        g["name"] = ((rep or {}).get("name") or bot.get("first_name") or "Utente").strip() or "Utente"
        g["username"] = (bot.get("username") or None)
        if not g["created_at"]:
            g["created_at"] = int(bot.get("last_seen") or 0)
        people.append(g)
    people.sort(key=lambda g: (-(g["customer"]["id"] if g["customer"] else 0),
                               -(g["created_at"] or 0), g["name"].lower()))
    return people

def _canonical_counts(c):
    people = _canonical_people(c)
    return {"users": len(people),
            "buyers": sum(1 for p in people if p["buyer"]),
            "blocked": sum(1 for p in people if p["blocked"]),
            "people": people}

def _canonical_vip_level(person, st):
    if person.get("vip_override"):
        return "Platinum" if person["vip_override"] == "Reseller" else person["vip_override"]
    spent = int(person.get("spent_cents") or 0)
    if spent >= int(st.get("vip_platinum_cents", 50000)): return "Platinum"
    if spent >= int(st.get("vip_gold_cents", 15000)): return "Gold"
    if spent >= int(st.get("vip_silver_cents", 5000)): return "Silver"
    return "Bronze"

# ---------- V3 helpers ----------
def get_settings(c=None):
    own = c is None
    if own: c = db()
    d = {r["key"]: r["value"] for r in c.execute("SELECT key,value FROM settings")}
    if own: c.close()
    return d

def set_setting(c, key, value):
    c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

def log_admin(c, actor, action, detail=""):
    try: c.execute("INSERT INTO admin_logs(actor,action,detail,created_at) VALUES(?,?,?,?)", (str(actor), action, str(detail)[:500], int(time.time())))
    except Exception: pass

def _log_event(actor, action, detail=""):
    """ff: eventi sistema/cliente consequenziali nel Log Admin, con
    connessione propria e commit immediato (mai dati sensibili)."""
    try:
        c = db(); log_admin(c, actor, action, detail); c.commit(); c.close()
    except Exception:
        pass

def customer_spent(c, customer_id):
    r = c.execute("SELECT COALESCE(SUM(total_cents),0) s FROM orders WHERE customer_id=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato')", (customer_id,)).fetchone()
    return int(r["s"])

def promo_active(st):
    try: return st.get("promo_enabled") == "1" and int(time.time()) <= int(st.get("promo_until") or 0)
    except Exception: return False

def promo_bonus_days(st, days):
    if not promo_active(st) or not days: return 0
    days = int(days)
    if days >= 365: return int(st.get("promo_d365") or 0)
    if days >= 180: return int(st.get("promo_d180") or 0)
    if days >= 90: return int(st.get("promo_d90") or 0)
    return 0

def promo_credit_bonus(st, qty):
    if not promo_active(st): return 0
    every = int(st.get("promo_cr_every") or 0); bonus = int(st.get("promo_cr_bonus") or 0)
    return (int(qty) // every) * bonus if every > 0 and bonus > 0 else 0


# --- ei: link diretti + provenienza + offerta a tempo ---
_DL_RE = re.compile(r"^dl_([ptes])(?:_(\d{1,9}))?(?:_(\d{1,3}))?(?:_c-([a-z0-9][a-z0-9-]{0,23}))?$")
def _clean_channel(v):
    return re.sub(r"[^a-z0-9-]", "", str(v or "").strip().lower())[:24].strip("-")
def _parse_deep_link(payload):
    """dl_p_<id>[_<planIdx>][_c-<canale>] prodotto, dl_t_<id>[_c-<canale>]
    prova gratuita, dl_e[_c-<canale>] eventi. None su input sporco."""
    try:
        m = _DL_RE.match(str(payload or "").strip()[:64])
        if not m: return None
        kind = {"p": "product", "t": "trial", "e": "events", "s": "shop"}[m.group(1)]
        pid = int(m.group(2)) if m.group(2) else 0
        plan = int(m.group(3)) if m.group(3) else -1
        if kind in ("product", "trial") and pid <= 0: return None
        if kind in ("events", "shop"): pid, plan = 0, -1
        return {"kind": kind, "product_id": pid, "plan": plan,
                "channel": _clean_channel(m.group(4) or "")}
    except Exception:
        return None
def _offer_active(prod, now=None):
    try:
        if prod is None or "offer_kind" not in prod.keys(): return False
        kind = str(prod["offer_kind"] or ""); val = int(prod["offer_value"] or 0)
        ends = int(prod["offer_ends_at"] or 0)
        if kind not in ("percent", "fixed") or val <= 0 or ends <= int(now or time.time()):
            return False
        tiers = prod["credit_tiers"] if "credit_tiers" in prod.keys() else ""
        if tiers and str(tiers).strip() not in ("", "[]"): return False
        return True
    except Exception:
        return False
def _offer_price(prod, cents, now=None):
    cents = int(cents or 0)
    if cents <= 0 or not _offer_active(prod, now): return cents
    val = int(prod["offer_value"] or 0)
    if str(prod["offer_kind"]) == "percent":
        return max(1, round(cents * (100 - min(90, val)) / 100))
    return max(1, cents - val)
def _eff_price(prod, cents, st=None, now=None):
    """Migliore tra promo globale e offerta a tempo, mai sommati.
    Poi sul totale vale best-single VIP/coupon (crediti esclusi)."""
    return min(promo_price(st or {}, cents), _offer_price(prod, cents, now))
def _source_tables(c):
    c.execute("CREATE TABLE IF NOT EXISTS source_touches(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, channel TEXT NOT NULL, target TEXT DEFAULT '', at INTEGER NOT NULL DEFAULT 0, via TEXT DEFAULT '')")
    c.execute("CREATE INDEX IF NOT EXISTS ix_source_touches_user ON source_touches(telegram_id, at DESC)")
    for _col, _typ in (("last_source_channel", "TEXT DEFAULT ''"), ("last_source_target", "TEXT DEFAULT ''"), ("last_source_at", "INTEGER DEFAULT 0"), ("provenance_reset_at", "INTEGER DEFAULT 0")):
        try: c.execute(f"ALTER TABLE bot_users ADD COLUMN {_col} {_typ}")
        except Exception: pass

def _record_provenance(tg_id, channel, target="", via="miniapp"):
    """Attribuzione principale first-touch (mai sovrascritta) + last-touch
    e storico arrivi: ogni link successivo resta visibile in Dashboard."""
    ch = _clean_channel(channel)
    if not tg_id or not ch or _is_bot_identity(tg_id): return
    tgt = str(target or "")[:40]; now = int(time.time())
    def _w():
        c = db()
        try:
            _source_tables(c)
            # ff: "diretto" e un vero first-touch, non un vuoto. Prima
            # source_channel restava '' per chi era gia entrato senza
            # link, cosi il primo link tracciato (es. gruppo-joytv del
            # proprietario) diventava Primo e cancellava la storia.
            _row = c.execute("SELECT COALESCE(source_channel,'') sc, COALESCE(provenance_reset_at,0) reset_at FROM bot_users WHERE telegram_id=?", (str(tg_id),)).fetchone()
            _preexisting = bool(_row)
            if not _preexisting:
                try: _preexisting = bool(c.execute("SELECT 1 FROM customers WHERE telegram_id=? LIMIT 1", (str(tg_id),)).fetchone())
                except Exception: pass
            if not _preexisting:
                try: _preexisting = bool(c.execute("SELECT 1 FROM admins WHERE telegram_id=? LIMIT 1", (str(tg_id),)).fetchone())
                except Exception: pass
            c.execute("INSERT INTO bot_users(telegram_id,last_seen) VALUES(?,?) ON CONFLICT(telegram_id) DO NOTHING",
                      (str(tg_id), now))
            if ch == "diretto":
                c.execute("UPDATE bot_users SET source_channel='diretto',source_target='diretto',source_at=?,provenance_reset_at=0 WHERE telegram_id=? AND COALESCE(source_channel,'')=''",
                          (now, str(tg_id)))
                c.commit(); return
            if _row is None or not str(_row["sc"] or ""):
                if _preexisting and not int((_row["reset_at"] if _row else 0) or 0):
                    # Gia conosciuto prima di questo link: primo arrivo
                    # diretto (data ignota = 0, nessuna data inventata),
                    # il link resta Ultimo + storico.
                    c.execute("UPDATE bot_users SET source_channel='diretto',source_target='diretto',source_at=0,provenance_reset_at=0 WHERE telegram_id=? AND COALESCE(source_channel,'')=''",
                              (str(tg_id),))
                else:
                    c.execute("UPDATE bot_users SET source_channel=?,source_target=?,source_at=?,provenance_reset_at=0 WHERE telegram_id=? AND COALESCE(source_channel,'')=''",
                              (ch, tgt, now, str(tg_id)))
            c.execute("UPDATE bot_users SET last_source_channel=?,last_source_target=?,last_source_at=? WHERE telegram_id=?",
                      (ch, tgt, now, str(tg_id)))
            # Stesso clic bot->mini app entro 2 minuti = un solo arrivo.
            _dup = c.execute("SELECT id FROM source_touches WHERE telegram_id=? AND channel=? AND target=? AND at>? LIMIT 1",
                             (str(tg_id), ch, tgt, now - 120)).fetchone()
            if not _dup:
                c.execute("INSERT INTO source_touches(telegram_id,channel,target,at,via) VALUES(?,?,?,?,?)",
                          (str(tg_id), ch, tgt, now, str(via or "")[:20]))
            c.commit()
        finally:
            c.close()
    try: _db_retry(_w)
    except Exception: pass
def _repair_owner_provenance_once():
    """ff una tantum: il proprietario e entrato diretto prima di ogni
    link; se un link tracciato gli e diventato Primo (gruppo-joytv),
    ripristina Primo=Diretto tenendo Ultimo/storico. Marker dedicato:
    un successivo Azzera provenienza per ritestare non viene annullato."""
    def _w():
        c = db()
        try:
            _source_tables(c)
            if c.execute("SELECT value FROM settings WHERE key='ff_owner_direct_v1'").fetchone():
                return
            _tids = set()
            if str(OWNER_TELEGRAM_ID or "").strip(): _tids.add(str(OWNER_TELEGRAM_ID).strip())
            for _r in c.execute("SELECT telegram_id FROM admins WHERE role='owner' AND telegram_id IS NOT NULL AND telegram_id<>''").fetchall():
                _tids.add(str(_r["telegram_id"]))
            for _tid in _tids:
                _row = c.execute("SELECT COALESCE(source_channel,'') sc,COALESCE(source_target,'') st,COALESCE(source_at,0) sa,COALESCE(last_source_channel,'') lc,COALESCE(provenance_reset_at,0) reset_at FROM bot_users WHERE telegram_id=?", (_tid,)).fetchone()
                if not _row or int(_row["reset_at"] or 0):
                    continue
                if str(_row["sc"] or "") not in ("", "diretto") and not str(_row["lc"] or ""):
                    c.execute("UPDATE bot_users SET last_source_channel=?,last_source_target=?,last_source_at=? WHERE telegram_id=?",
                              (_row["sc"], _row["st"], int(_row["sa"] or 0), _tid))
                c.execute("UPDATE bot_users SET source_channel='diretto',source_target='diretto',source_at=0 WHERE telegram_id=?", (_tid,))
                log_admin(c, "sistema", "provenance_repair", f"proprietario {_tid}: primo canale ripristinato Diretto")
            c.execute("INSERT INTO settings(key,value) VALUES('ff_owner_direct_v1','1') ON CONFLICT(key) DO UPDATE SET value='1'")
            c.commit()
        finally:
            c.close()
    try: _db_retry(_w)
    except Exception: pass
def _quiet_hours(now=None):
    """Niente follow-up promozionali 22:00-09:00 Europe/Rome."""
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime as _dtq
        h = _dtq.fromtimestamp(int(now or time.time()), ZoneInfo("Europe/Rome")).hour
    except Exception:
        h = time.localtime(int(now or time.time())).tm_hour
    return h >= 22 or h < 9

def promo_price(st, cents):
    if not promo_active(st): return int(cents)
    pct = max(0, min(90, int(st.get("promo_pct") or 0)))
    return int(cents) - int(cents) * pct // 100

def vip_level(c, cust):
    st = get_settings(c)
    if cust["vip_override"]:
        lvl = "Platinum" if cust["vip_override"] == "Reseller" else cust["vip_override"]
    else:
        spent = customer_spent(c, cust["id"])
        if spent >= int(st.get("vip_platinum_cents", 50000)): lvl = "Platinum"
        elif spent >= int(st.get("vip_gold_cents", 15000)): lvl = "Gold"
        elif spent >= int(st.get("vip_silver_cents", 5000)): lvl = "Silver"
        else: lvl = "Bronze"
    pct = max(0, min(90, {"Bronze": 0, "Silver": int(st.get("vip_silver_pct", 5) or 0), "Gold": int(st.get("vip_gold_pct", 10) or 0), "Platinum": int(st.get("vip_platinum_pct", st.get("vip_reseller_pct", 15)) or 0)}.get(lvl, 0)))
    return lvl, pct

def _add_balance_full(c, customer_id, delta, mtype, reason="", order_id=None, actor=""):
    """Saldo atomico: incremento/addebito in una sola UPDATE condizionata,
    cosi due operazioni concorrenti non si sovrascrivono. Restituisce
    (nuovo_saldo, variazione_reale); l'addebito oltre il saldo disponibile
    viene limitato a quanto c'e (mai saldo negativo)."""
    delta = int(delta)
    if delta >= 0:
        r = c.execute("UPDATE customers SET balance_cents=COALESCE(balance_cents,0)+? WHERE id=? RETURNING balance_cents", (delta, customer_id)).fetchone()
        if r is None: return None, 0
        new_bal = int(r["balance_cents"]); real_delta = delta
    else:
        r = c.execute("UPDATE customers SET balance_cents=balance_cents+? WHERE id=? AND balance_cents>=? RETURNING balance_cents", (delta, customer_id, -delta)).fetchone()
        if r is not None:
            new_bal = int(r["balance_cents"]); real_delta = delta
        else:
            _cur = c.execute("SELECT balance_cents FROM customers WHERE id=?", (customer_id,)).fetchone()
            if _cur is None: return None, 0
            _avail = int(_cur["balance_cents"] or 0)
            if _avail <= 0:
                new_bal = 0; real_delta = 0
            else:
                r2 = c.execute("UPDATE customers SET balance_cents=balance_cents-? WHERE id=? AND balance_cents>=? RETURNING balance_cents", (_avail, customer_id, _avail)).fetchone()
                if r2 is None: return None, 0
                new_bal = int(r2["balance_cents"]); real_delta = -_avail
    c.execute("INSERT INTO balance_movements(customer_id,delta_cents,balance_after,type,reason,order_id,actor,created_at) VALUES(?,?,?,?,?,?,?,?)",
              (customer_id, real_delta, new_bal, mtype, reason, order_id, str(actor), int(time.time())))
    return new_bal, real_delta

def add_balance(c, customer_id, delta, mtype, reason="", order_id=None, actor=""):
    _nb, _rd = _add_balance_full(c, customer_id, delta, mtype, reason, order_id, actor)
    return _nb

UTENTI_WHERE = "((telegram_id IS NOT NULL AND telegram_id<>'') OR id IN (SELECT DISTINCT customer_id FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato')))"

def claim_gift_placeholder(c, tid, username, name=""):
    """Link a gift placeholder customer (created by @username only) to the real Telegram account."""
    if not tid or not username: return None
    ph = c.execute("SELECT * FROM customers WHERE (telegram_id IS NULL OR telegram_id='') AND lower(name)=lower(?)", ("@" + str(username).lstrip("@"),)).fetchone()
    if not ph: return None
    c.execute("UPDATE customers SET telegram_id=?, name=? WHERE id=?", (str(tid), (name or ph["name"]), ph["id"]))
    try:
        c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen) VALUES(?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET username=excluded.username", (str(tid), str(username).lstrip("@"), name or "", int(time.time())))
    except Exception:
        pass
    _claimed = c.execute("SELECT * FROM customers WHERE id=?", (ph["id"],)).fetchone()
    try:
        _gifts = c.execute("SELECT * FROM orders WHERE gift_customer_id=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato')", (ph["id"],)).fetchall()
        for _go in _gifts:
            notify_gift_recipient(c, _go)
    except Exception:
        pass
    return _claimed

def ensure_customer_by_tid(c, tid, name="Cliente", lang="it", username=""):
    r = c.execute("SELECT * FROM customers WHERE telegram_id=?", (str(tid),)).fetchone()
    if not r and username:
        r = claim_gift_placeholder(c, tid, username, name)
    if r:
        if lang and (r["lang"] or "it") != lang:
            c.execute("UPDATE customers SET lang=? WHERE id=?", (lang, r["id"])); c.commit()
            r = c.execute("SELECT * FROM customers WHERE id=?", (r["id"],)).fetchone()
        return r
    cur = c.execute("INSERT INTO customers(name,telegram_id,created_at,lang) VALUES(?,?,?,?)", (name, str(tid), int(time.time()), lang or "it"))
    return c.execute("SELECT * FROM customers WHERE id=?", (cur.lastrowid,)).fetchone()

def tg_lang(tg):
    lc = ((tg or {}).get("language_code") or "it").lower()
    return "en" if lc.startswith("en") else "it"

def notify_gift_recipient(c, order):
    if not ("gift_customer_id" in order.keys() and order["gift_customer_id"]): return
    _gr = c.execute("SELECT telegram_id, lang FROM customers WHERE id=?", (order["gift_customer_id"],)).fetchone()
    _gtid = (order["gift_tid"] or (_gr["telegram_id"] if _gr else "")) or ""
    if not _gtid: return
    _items_txt = ", ".join(i["name"] for i in c.execute("SELECT name FROM order_items WHERE order_id=?", (order["id"],)).fetchall())
    _gen = (_gr is not None and (_gr["lang"] or "it") == "en")
    if _gen:
        _gmsg = f"🎁 <b>You received a gift!</b>\n\n<b>{esc_html(_items_txt)}</b>\nFrom: {esc_html(order['customer_name'])}"
        if order["gift_msg"]: _gmsg += f"\n\n💌 {esc_html(order['gift_msg'])}"
        _gmsg += "\n\nOpen the shop to see your service and its expiry. For credentials, message us in support."
        _gbtn = "🛍️ Open the shop"
    else:
        _gmsg = f"🎁 <b>Hai ricevuto un regalo!</b>\n\n<b>{esc_html(_items_txt)}</b>\nDa: {esc_html(order['customer_name'])}"
        if order["gift_msg"]: _gmsg += f"\n\n💌 {esc_html(order['gift_msg'])}"
        _gmsg += "\n\nApri il negozio per vedere il tuo servizio e le scadenze. Per le credenziali scrivici in assistenza."
        _gbtn = "🛍️ Apri il negozio"
    notify_telegram(_gtid, _gmsg, {"inline_keyboard": [[{"text": _gbtn, "web_app": {"url": PUBLIC_URL + "/?view=shop"}}]]} if PUBLIC_URL else None)

def _trial_secs_for(it, c):
    """Secondi di prova per una riga ordine: la durata e quella promessa
    alla richiesta (etichetta Prova), non quella attuale del prodotto."""
    _lbl = str(it["plan_label"] or "")
    if not _lbl.startswith("Prova"):
        return 0
    _mm = re.search(r"(\d+)", _lbl)
    if _mm:
        return int(_mm.group(1)) * 3600
    try:
        _th = c.execute("SELECT trial_hours FROM products WHERE id=?", (it["product_id"],)).fetchone()
        _hv = int(_th["trial_hours"] or 0) if _th else 0
        return (24 if _hv == -1 else _hv) * 3600
    except Exception:
        return 24 * 3600

def activate_subscriptions(c, order):
    # dl: due completamenti paralleli (owner + aiutante, o saldo + Admin)
    # sullo stesso cliente/prodotto non devono perdere giorni pagati ne
    # creare sub duplicate. Lock in-process per cliente+prodotto (ordine
    # deterministico anti-deadlock) + lock di riga sul cliente dentro la
    # transazione (sotto), che resta fino al commit del chiamante su
    # Neon/Postgres e serializza gli scrittori su SQLite/Turso.
    _target_cid0 = order["gift_customer_id"] if ("gift_customer_id" in order.keys() and order["gift_customer_id"]) else order["customer_id"]
    try:
        _pids = sorted({int(r["product_id"]) for r in c.execute("SELECT DISTINCT product_id FROM order_items WHERE order_id=? AND product_id IS NOT NULL", (order["id"],)).fetchall()})
    except Exception:
        _pids = []
    _locks = [_cust_lock("sub:%s:%s" % (_target_cid0, _pid)) for _pid in _pids]
    _got = []
    for _lk in _locks:
        if not _lk.acquire(timeout=12):
            for _g in _got: _g.release()
            raise TimeoutError("sub busy")
        _got.append(_lk)
    try:
        return _activate_subscriptions_locked(c, order)
    finally:
        for _g in reversed(_got): _g.release()

def _activate_subscriptions_locked(c, order):
    now = int(time.time())
    _target_cid = order["gift_customer_id"] if ("gift_customer_id" in order.keys() and order["gift_customer_id"]) else order["customer_id"]
    # Lock di riga sul cliente (write no-op): su Postgres tiene il lock
    # fino al commit del chiamante, cosi la lettura della sub esistente
    # qui sotto vede sempre l'estensione dell'altro completamento; su
    # SQLite/Turso prende il lock scrittore. Se il cliente non esiste
    # resta il lock in-process del wrapper.
    try:
        c.execute("UPDATE customers SET name=name WHERE id=?", (_target_cid,))
    except Exception:
        pass
    items = c.execute("SELECT oi.*, p.duration_days AS pdur FROM order_items oi LEFT JOIN products p ON p.id=oi.product_id WHERE oi.order_id=?", (order["id"],)).fetchall()
    # Aggrega per prodotto: due piani dello stesso servizio in un ordine
    # sommano TUTTI i giorni in un unico effetto, cosi l'annullo li rimuove
    # tutti (prima la seconda riga allungava senza registrare l'effetto).
    _agg = {}
    for it in items:
        dur = int(it["duration_days"] or 0) or int(it["pdur"] or 0)
        _trial_secs = _trial_secs_for(it, c)
        if dur <= 0 and not _trial_secs: continue
        _qty = max(1, int(it["qty"] or 1))
        _pdays = 0
        try: _pdays = int(it["plan_days"] or 0)
        except Exception: _pdays = 0
        if _pdays <= 0: _pdays = dur
        _a = _agg.setdefault(it["product_id"], {"secs": 0, "days": 0, "name": it["name"], "pdays": 0, "plabel": "", "trial": bool(_trial_secs)})
        _a["secs"] += (_trial_secs or dur * 86400) * _qty
        _a["days"] += dur * _qty
        if _trial_secs:
            _a["plabel"] = str(it["plan_label"] or "Prova gratuita"); _a["pdays"] = 0; _a["name"] = it["name"]
        elif _pdays >= _a["pdays"]:
            _a["pdays"] = _pdays; _a["plabel"] = str(it["plan_label"] or ""); _a["name"] = it["name"]
    # Idempotenza vera: un prodotto con un effetto non annullato per questo
    # ordine e gia attivo (anche se la sub e nel frattempo scaduta: un
    # completamento tardivo non deve regalare un nuovo periodo).
    _done = set()
    _has_effects = False
    try:
        _effs = c.execute("SELECT product_id, undone FROM order_sub_effects WHERE order_id=?", (order["id"],)).fetchall()
        _has_effects = bool(_effs)
        _done = {r["product_id"] for r in _effs if not int(r["undone"] or 0)}
    except Exception:
        _effs = []
    if not _has_effects:
        # Ordini legacy senza effetti registrati: una sub attiva di questo
        # ordine significa "gia attivato".
        _done = {r["product_id"] for r in c.execute("SELECT product_id FROM subscriptions WHERE order_id=? AND status='active'", (order["id"],)).fetchall()}
    def _record_effect(sub_id, product_id, days_added, created_sub, prev, secs_added=0):
        _vals = (order["id"], sub_id, product_id, int(days_added), 1 if created_sub else 0,
                 (prev["product_name"] if prev else None), (prev["plan_label"] if prev and "plan_label" in prev.keys() else None),
                 (int(prev["plan_days"] or 0) if prev and "plan_days" in prev.keys() else None),
                 (prev["order_id"] if prev else None), now)
        try:
            c.execute("INSERT INTO order_sub_effects(order_id,sub_id,product_id,days_added,secs_added,created_sub,prev_product_name,prev_plan_label,prev_plan_days,prev_order_id,undone,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,0,?)",
                      (_vals[0], _vals[1], _vals[2], _vals[3], int(secs_added), _vals[4], _vals[5], _vals[6], _vals[7], _vals[8], _vals[9]))
        except Exception:
            c.execute("INSERT INTO order_sub_effects(order_id,sub_id,product_id,days_added,created_sub,prev_product_name,prev_plan_label,prev_plan_days,prev_order_id,undone,created_at) VALUES(?,?,?,?,?,?,?,?,?,0,?)", _vals)
    created = []
    for _pid, _a in _agg.items():
        if _pid in _done: continue
        existing = c.execute("SELECT * FROM subscriptions WHERE customer_id=? AND product_id=? AND status='active' AND expires_at>? ORDER BY expires_at DESC", (_target_cid, _pid, now)).fetchone()
        if existing:
            _record_effect(existing["id"], _pid, _a["days"], False, existing, secs_added=_a["secs"])
            # Estensione RELATIVA (expires_at+secondi), mai valore assoluto
            # letto prima: anche senza lock un rinnovo parallelo non puo
            # sovrascrivere i giorni dell'altro (dl).
            if _a["trial"]:
                # Prova che allunga un servizio pagato: il piano pagato resta quello vero.
                _ue = c.execute("UPDATE subscriptions SET expires_at=expires_at+?, order_id=?, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=? RETURNING expires_at", (_a["secs"], order["id"], existing["id"])).fetchone()
            else:
                _ue = c.execute("UPDATE subscriptions SET expires_at=expires_at+?, order_id=?, product_name=?, plan_days=?, plan_label=?, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=? RETURNING expires_at", (_a["secs"], order["id"], _a["name"], _a["pdays"], _a["plabel"], existing["id"])).fetchone()
            new_exp = int(_ue["expires_at"]) if _ue else int(existing["expires_at"]) + _a["secs"]
            created.append((_a["name"], new_exp, True))
        else:
            exp = now + _a["secs"]
            _cur = c.execute("INSERT INTO subscriptions(customer_id,product_id,product_name,order_id,seller_admin_id,started_at,expires_at,status,created_at,plan_days,plan_label) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                      (_target_cid, _pid, _a["name"], order["id"], order["seller_admin_id"], now, exp, "active", now, _a["pdays"], _a["plabel"]))
            _record_effect(_cur.lastrowid, _pid, _a["days"], True, None, secs_added=_a["secs"])
            created.append((_a["name"], exp, False))
    return created

def product_is_sellable(p):
    """A product customers may see and order: it needs a name and a real price.

    Guards against leftover test rows (empty name, 0 cents) staying orderable
    in the public catalog and against free orders triggering paid bonuses.
    """
    return bool(str(p["name"] or "").strip()) and int(p["price_cents"] or 0) > 0

def validate_product_input(body):
    if int(body.price_cents) < 0:
        raise HTTPException(400, "Il prezzo non può essere negativo")
    if body.visible and not str(body.name or "").strip():
        raise HTTPException(400, "Un prodotto visibile deve avere un nome")
    if body.visible and int(body.price_cents) <= 0:
        raise HTTPException(400, "Un prodotto visibile deve avere un prezzo maggiore di 0 € (per prepararlo senza mostrarlo, disattiva Visibile)")

def maybe_pay_referral(c, order):
    # The referral bonus pays on a real first purchase, never on a 0 € order.
    if int(order["total_cents"] or 0) <= 0: return
    st = get_settings(c)
    if st.get("referral_enabled", "1") != "1": return
    cust = c.execute("SELECT * FROM customers WHERE id=?", (order["customer_id"],)).fetchone()
    if not cust or not cust["telegram_id"]: return
    ref = c.execute("SELECT * FROM referrals WHERE referred_telegram_id=? AND bonus_paid=0", (cust["telegram_id"],)).fetchone()
    if not ref: return
    amount = int(st.get("referral_amount_cents", 100))
    # Dopo uno storno si ri-accredita solo quanto era stato ripreso: chi
    # aveva gia speso parte del bonus non lo riceve due volte.
    _was_revoked = str(ref["status"] or "") == "revoked"
    _amt_ref = int(ref["revoked_ref_cents"] or 0) if _was_revoked and "revoked_ref_cents" in ref.keys() else amount
    _amt_referred = int(ref["revoked_referred_cents"] or 0) if _was_revoked and "revoked_referred_cents" in ref.keys() else amount
    # Claim atomico: due completamenti concorrenti pagano una volta sola.
    _claim = c.execute("UPDATE referrals SET status='valid', bonus_paid=1 WHERE id=? AND bonus_paid=0 RETURNING id", (ref["id"],)).fetchone()
    if _claim is None: return
    referrer = ensure_customer_by_tid(c, ref["referrer_telegram_id"])
    if _amt_ref > 0:
        add_balance(c, referrer["id"], _amt_ref, "referral", f"Bonus referral per invito di {cust['name']}", order["id"], "sistema")
    if _amt_referred > 0:
        add_balance(c, cust["id"], _amt_referred, "referral", "Bonus benvenuto referral", order["id"], "sistema")
    log_admin(c, "sistema", "referral_bonus", f"referral {ref['id']} pagato {_amt_ref}/{_amt_referred}")
    _ren = (referrer["lang"] or "it") == "en" if "lang" in referrer.keys() else False
    _cen = (cust["lang"] or "it") == "en" if "lang" in cust.keys() else False
    if _amt_ref > 0:
        notify_telegram(ref["referrer_telegram_id"], f"🎁 <b>Referral bonus received!</b>\n\nYou earned <b>{eur_fmt(_amt_ref)}</b> of balance because someone you invited completed their first purchase." if _ren else f"🎁 <b>Bonus referral ricevuto!</b>\n\nHai guadagnato <b>{eur_fmt(_amt_ref)}</b> di saldo perché un tuo invitato ha completato il primo acquisto.")
    if _amt_referred > 0:
        notify_telegram(cust["telegram_id"], f"🎁 <b>Welcome bonus!</b>\n\nYou received <b>{eur_fmt(_amt_referred)}</b> of balance from the referral program." if _cen else f"🎁 <b>Bonus di benvenuto!</b>\n\nHai ricevuto <b>{eur_fmt(_amt_referred)}</b> di saldo dal programma referral.")

def _revoke_referral(c, order, actor):
    """Annullo del primo acquisto: il bonus referral pagato da QUESTO ordine
    viene ripreso (mai sotto zero) e il referral torna pagabile al prossimo
    acquisto vero, per l'importo effettivamente ripreso."""
    try:
        # Netto per cliente: accrediti referral MENO storni gia fatti su
        # questo ordine. Sommare solo gli accrediti sottrarrebbe il bonus
        # una volta in piu a ogni ciclo annulla/ri-completa/annulla.
        _moves = c.execute("SELECT customer_id, COALESCE(SUM(delta_cents),0) s FROM balance_movements WHERE order_id=? AND type IN ('referral','referral_storno') GROUP BY customer_id", (order["id"],)).fetchall()
        if not _moves: return
        cust = c.execute("SELECT * FROM customers WHERE id=?", (order["customer_id"],)).fetchone()
        if not cust or not cust["telegram_id"]: return
        ref = c.execute("SELECT * FROM referrals WHERE referred_telegram_id=? AND bonus_paid=1", (cust["telegram_id"],)).fetchone()
        if not ref: return
        referrer = c.execute("SELECT * FROM customers WHERE telegram_id=?", (ref["referrer_telegram_id"],)).fetchone()
        _taken_ref = 0; _taken_referred = 0
        for _mv in _moves:
            _amt = int(_mv["s"] or 0)
            if _amt <= 0: continue
            _nb, _rd = _add_balance_full(c, _mv["customer_id"], -_amt, "referral_storno", f"Storno bonus referral: ordine #{_ocode(order)} annullato", order["id"], actor)
            if referrer and int(_mv["customer_id"]) == int(referrer["id"]): _taken_ref = -_rd
            elif int(_mv["customer_id"]) == int(cust["id"]): _taken_referred = -_rd
        c.execute("UPDATE referrals SET status='revoked', bonus_paid=0, revoked_ref_cents=?, revoked_referred_cents=? WHERE id=?", (_taken_ref, _taken_referred, ref["id"]))
        log_admin(c, actor, "referral_storno", f"referral {ref['id']} stornato {_taken_ref}/{_taken_referred}")
        if referrer and referrer["telegram_id"] and _taken_ref > 0:
            _ren = (referrer["lang"] or "it") == "en" if "lang" in referrer.keys() else False
            notify_telegram(referrer["telegram_id"], f"↩️ <b>Referral bonus adjusted</b>\n\nThe invited customer's first order was cancelled, so the <b>{eur_fmt(_taken_ref)}</b> bonus was taken back. It will be credited again on their next completed purchase." if _ren else f"↩️ <b>Bonus referral stornato</b>\n\nIl primo ordine del tuo invitato è stato annullato: il bonus di <b>{eur_fmt(_taken_ref)}</b> è stato ripreso e verrà riaccreditato al suo prossimo acquisto completato.")
        if _taken_referred > 0:
            _cen = (cust["lang"] or "it") == "en" if "lang" in cust.keys() else False
            notify_telegram(cust["telegram_id"], f"↩️ <b>Welcome bonus adjusted</b>\n\nYour order was cancelled, so the <b>{eur_fmt(_taken_referred)}</b> referral bonus was taken back. It will be credited again on your next completed purchase." if _cen else f"↩️ <b>Bonus di benvenuto stornato</b>\n\nIl tuo ordine è stato annullato: il bonus referral di <b>{eur_fmt(_taken_referred)}</b> è stato ripreso e verrà riaccreditato al tuo prossimo acquisto completato.")
    except Exception:
        pass

def _apply_credits(c, order, actor):
    """Crediti pannello: applicati una sola volta (flag credits_applied),
    al destinatario del regalo se presente. Usato sia dal completamento
    sia dalla creazione di un ordine pagato interamente con saldo."""
    try:
        if int(order["credits_applied"] or 0): return False
    except Exception:
        pass
    _cr = sum(int(_i["qty"] or 0) + int(_i["bonus_qty"] or 0) for _i in c.execute("SELECT qty, bonus_qty FROM order_items WHERE order_id=? AND plan_label='crediti'", (order["id"],)).fetchall())
    _tcid = order["gift_customer_id"] if ("gift_customer_id" in order.keys() and order["gift_customer_id"]) else order["customer_id"]
    if _cr and _tcid:
        c.execute("UPDATE customers SET credits=COALESCE(credits,0)+? WHERE id=?", (int(_cr), _tcid))
        c.execute("UPDATE orders SET credits_applied=1 WHERE id=?", (order["id"],))
        log_admin(c, actor, "credits_add", f"ordine #{order['id']} +{_cr} crediti cliente {_tcid}")
        return True
    return False

def fmt_date(ts):
    return time.strftime("%d/%m/%Y", time.localtime(int(ts)))

def _sub_plan_days(sub):
    try:
        pd = int(sub["plan_days"] or 0)
    except Exception:
        pd = 0
    if pd > 0: return pd
    return max(0, (int(sub["expires_at"]) - int(sub["started_at"])) // 86400)

def _is_trial_sub(sub):
    try: return str(sub["plan_label"] or "").startswith("Prova")
    except Exception: return False

def _fmt_dt_it(ts):
    try:
        from datetime import datetime as _dtz
        from zoneinfo import ZoneInfo as _ziz
        return _dtz.fromtimestamp(int(ts), _ziz("Europe/Rome")).strftime("%d/%m/%Y alle %H:%M")
    except Exception:
        return fmt_date(ts)

def notify_customer_status(order, status, old_status=None, auto_cancel=False, trial_auto_close=False):
    c = db(); cust = c.execute("SELECT telegram_id, lang FROM customers WHERE id=?", (order["customer_id"],)).fetchone()
    try: _is_trial = str(order["payment_method"] or "") == "prova"
    except Exception: _is_trial = False
    _has_credits = False
    _trial_exp = 0
    try:
        _has_credits = bool(c.execute("SELECT COUNT(*) n FROM order_items WHERE order_id=? AND plan_label='crediti'", (order["id"],)).fetchone()["n"])
        if _is_trial:
            _te = c.execute("SELECT MAX(expires_at) e FROM subscriptions WHERE order_id=?", (order["id"],)).fetchone()
            _trial_exp = int(_te["e"] or 0) if _te else 0
    except Exception: pass
    _bal_used = 0
    try: _bal_used = int(order["balance_used_cents"] or 0)
    except Exception: _bal_used = 0
    _ach = 48
    try: _ach = int(get_settings(c).get("auto_cancel_hours", "48") or 48)
    except Exception: pass
    c.close()
    if not cust or not cust["telegram_id"]: return
    _oc = _ocode(order)
    _refund_it = f"\n💰 Il saldo usato ({eur_fmt(_bal_used)}) ti è stato riaccreditato." if _bal_used > 0 else ""
    _refund_en = f"\n💰 The balance you used ({eur_fmt(_bal_used)}) has been credited back." if _bal_used > 0 else ""
    _trial_when_it = f" Scade il {_fmt_dt_it(_trial_exp)}: scrivici subito in assistenza per le credenziali, la prova decorre da ora." if _trial_exp else " Scrivici subito in assistenza per le credenziali: la prova decorre da ora."
    _trial_when_en = f" It ends on {_fmt_dt_it(_trial_exp)}: message us in support right away for your credentials, the trial runs from now." if _trial_exp else " Message us in support right away for your credentials: the trial runs from now."
    if (cust["lang"] or "it") == "en":
        if status == "Da verificare":
            msg = f"📎 <b>Order #{_oc}: payment proof received</b>\nWe are checking it: we will update you here shortly."
        elif status == "In lavorazione":
            msg = f"🎁 <b>Free trial in preparation</b>\nYour trial has <b>not started yet</b> and no time is running: it will start when we activate your credentials, so you will not lose any of it. Message us in support!" if _is_trial else f"🔧 <b>Order #{_oc} is being prepared</b>\nWe are working on your service: we will message you here as soon as it is ready."
        elif status == "Pronto":
            msg = f"🎁 <b>Free trial almost ready</b>\nYour trial has <b>not started yet</b>: it will start when we activate your credentials. Message us in support to get them!" if _is_trial else f"📦 <b>Order #{_oc} is ready!</b>\nMessage us in support to receive your credentials."
        elif status == "Confermato":
            msg = f"🎁 <b>Free trial request received!</b>\nWe have taken it in charge: your trial has <b>not started yet</b> and no time is running. It will start when we activate your credentials, so you will not lose any of it. Message us in support!" if _is_trial else f"✅ <b>Order #{_oc} confirmed!</b>\nWe are preparing your service."
        elif status in ("Completato", "Consegnato"):
            if _is_trial:
                msg = f"🎁 <b>Free trial activated!</b>{_trial_when_en} Enjoy your trial! 📺"
            elif status == "Consegnato" and old_status == "Completato":
                msg = f"🚚 <b>Order #{_oc} delivered!</b>\nEverything is set: enjoy your service! 📺"
            else:
                _verb = "completed" if status == "Completato" else "delivered"
                msg = (f"🎉 <b>Order #{_oc} {_verb}!</b>\nWrite to us in support: we will load the credits onto your panel (if you don't have one yet, we will create it for you).\n\n⭐ If you like, leave a review from your Profile in the shop!" if _has_credits else f"🎉 <b>Order #{_oc} {_verb}!</b>\nWrite to us in support to receive your credentials.\n\n⭐ If you like, leave a review from your Profile in the shop!")
        elif status == "Annullato":
            if auto_cancel:
                msg = f"❌ <b>Order #{_oc} cancelled automatically</b>\nWe did not receive your payment within {_ach} hours, so the order was cancelled.{_refund_en}\nIf you already paid or still want the service, message us in support and we will sort it out right away."
            elif _is_trial:
                msg = f"🎁 Your free trial request #{_oc} was closed because it stayed unconfirmed for 3 days. No problem: you can request the free trial again from the shop whenever you like, or message support." if trial_auto_close else f"❌ Your free trial request #{_oc} was cancelled. Message support if you want to try again."
            else:
                msg = f"❌ Order #{_oc} cancelled.{_refund_en} Contact support for help."
        elif status == "Rifiutato":
            msg = f"❌ Order #{_oc} rejected.{_refund_en} Contact support for help."
        elif status == "Rimborsato":
            msg = f"↩️ Order #{_oc} refunded.{_refund_en}"
        elif status == "In attesa":
            msg = f"⏳ Order #{_oc} is pending again. Message support if you need help with payment."
        else:
            return
    else:
        if status == "Da verificare":
            msg = f"📎 <b>Ordine #{_oc}: prova di pagamento ricevuta</b>\nLa stiamo verificando: ti aggiorniamo qui a breve."
        elif status == "In lavorazione":
            msg = f"🎁 <b>Prova gratuita in preparazione</b>\nLa tua prova <b>non è ancora partita</b> e il tempo non sta scorrendo: partirà quando ti attiviamo le credenziali, così non ne perdi nemmeno un minuto. Scrivici in assistenza!" if _is_trial else f"🔧 <b>Ordine #{_oc} in lavorazione</b>\nStiamo preparando il tuo servizio: ti scriviamo qui appena è pronto."
        elif status == "Pronto":
            msg = f"🎁 <b>Prova gratuita quasi pronta</b>\nLa tua prova <b>non è ancora partita</b>: partirà quando ti attiviamo le credenziali. Scrivici in assistenza per riceverle!" if _is_trial else f"📦 <b>Ordine #{_oc} pronto!</b>\nScrivici in assistenza per ricevere le credenziali."
        elif status == "Confermato":
            msg = f"🎁 <b>Richiesta di prova gratuita presa in carico!</b>\nLa tua prova <b>non è ancora partita</b> e il tempo non sta scorrendo: partirà quando ti attiviamo le credenziali, così non ne perdi nemmeno un minuto. Scrivici in assistenza!" if _is_trial else f"✅ <b>Ordine #{_oc} confermato!</b>\nStiamo preparando il tuo servizio."
        elif status in ("Completato", "Consegnato"):
            if _is_trial:
                msg = f"🎁 <b>Prova gratuita attivata!</b>{_trial_when_it} Buona prova! 📺"
            elif status == "Consegnato" and old_status == "Completato":
                msg = f"🚚 <b>Ordine #{_oc} consegnato!</b>\nÈ tutto pronto: buon divertimento! 📺"
            else:
                _verb = "completato" if status == "Completato" else "consegnato"
                msg = (f"🎉 <b>Ordine #{_oc} {_verb}!</b>\nScrivici in assistenza: ti carichiamo i crediti sul tuo pannello (se non ce l'hai ancora, te lo creiamo noi).\n\n⭐ Se ti va, lascia una recensione dal Profilo nel negozio!" if _has_credits else f"🎉 <b>Ordine #{_oc} {_verb}!</b>\nScrivici in assistenza per ricevere le credenziali.\n\n⭐ Se ti va, lascia una recensione dal Profilo nel negozio!")
        elif status == "Annullato":
            if auto_cancel:
                msg = f"❌ <b>Ordine #{_oc} annullato automaticamente</b>\nNon abbiamo ricevuto il pagamento entro {_ach} ore, quindi l'ordine è stato annullato.{_refund_it}\nSe hai già pagato o vuoi ancora il servizio, scrivici in assistenza e sistemiamo subito."
            elif _is_trial:
                msg = f"🎁 La tua richiesta di prova gratuita #{_oc} è stata chiusa perché è rimasta senza conferma per 3 giorni. Nessun problema: puoi richiedere di nuovo la prova gratuita dal negozio quando vuoi, oppure scrivici in assistenza." if trial_auto_close else f"❌ La tua richiesta di prova gratuita #{_oc} è stata annullata. Scrivici in assistenza se vuoi riprovare."
            else:
                msg = f"❌ Ordine #{_oc} annullato.{_refund_it} Per assistenza scrivici qui."
        elif status == "Rifiutato":
            msg = f"❌ Ordine #{_oc} rifiutato.{_refund_it} Per assistenza scrivici qui."
        elif status == "Rimborsato":
            msg = f"↩️ Ordine #{_oc} rimborsato.{_refund_it}"
        elif status == "In attesa":
            msg = f"⏳ L'ordine #{_oc} è di nuovo in attesa. Scrivici in assistenza se ti serve aiuto con il pagamento."
        else:
            return
    notify_telegram(cust["telegram_id"], msg)

def notify_gift_cancelled(c, order):
    try:
        if not ("gift_customer_id" in order.keys() and order["gift_customer_id"]): return
        _gr = c.execute("SELECT telegram_id, lang FROM customers WHERE id=?", (order["gift_customer_id"],)).fetchone()
        _gtid = (order["gift_tid"] or (_gr["telegram_id"] if _gr else "")) or ""
        if not _gtid: return
        _items_txt = ", ".join(i["name"] for i in c.execute("SELECT name FROM order_items WHERE order_id=?", (order["id"],)).fetchall())
        if _gr is not None and (_gr["lang"] or "it") == "en":
            notify_telegram(_gtid, f"↩️ <b>Gift update</b>\n\nThe gift <b>{esc_html(_items_txt)}</b> from {esc_html(order['customer_name'])} was cancelled and the service has been switched off. Message support if you need help.")
        else:
            notify_telegram(_gtid, f"↩️ <b>Aggiornamento sul regalo</b>\n\nIl regalo <b>{esc_html(_items_txt)}</b> di {esc_html(order['customer_name'])} è stato annullato e il servizio è stato disattivato. Scrivici in assistenza se ti serve aiuto.")
    except Exception:
        pass

def fmt_to_html(text):
    """User formatting -> safe Telegram/web HTML subset.
    Supports typed HTML tags (b,i,u,s,code,pre,a) and markdown-lite
    (**bold**, *italic*, __underline__, ~~strike~~, `code`, [t](https://..))."""
    import html as _h, re as _re
    t = _h.escape(text or "")
    for _tag in ("b", "strong", "i", "em", "u", "s", "strike", "code", "pre"):
        t = t.replace("&lt;%s&gt;" % _tag, "<%s>" % _tag).replace("&lt;/%s&gt;" % _tag, "</%s>" % _tag)
    t = _re.sub(r'&lt;a href=&quot;(https://[^&]+?)&quot;&gt;', r'<a href="\1">', t).replace("&lt;/a&gt;", "</a>")
    t = _re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", t)
    t = _re.sub(r"__([^_]+)__", r"<u>\1</u>", t)
    t = _re.sub(r"~~([^~]+)~~", r"<s>\1</s>", t)
    t = _re.sub(r"(?<![\w*])\*([^*\n]+)\*(?![\w*])", r"<i>\1</i>", t)
    t = _re.sub(r"`([^`\n]+)`", r"<code>\1</code>", t)
    t = _re.sub(r"\[([^\]]+)\]\((https://[^)\s]+)\)", r'<a href="\2">\1</a>', t)
    # dn: bilancia i tag riabilitati: un <b> non chiuso non deve far
    # rifiutare il messaggio da Telegram (400 parse entities).
    _stack = []
    for _m in _re.finditer(r"<(/?)(b|strong|i|em|u|s|strike|code|pre|a)(?:\s[^>]*)?>", t):
        if _m.group(1):
            if _m.group(2) in _stack:
                while _stack and _stack[-1] != _m.group(2):
                    t += "</%s>" % _stack.pop()
                _stack.pop()
        else:
            _stack.append(_m.group(2))
    while _stack:
        t += "</%s>" % _stack.pop()
    return t

def _new_order_code(c):
    import random as _rnd
    for _ in range(200):
        _code = "R" + str(_rnd.randint(10000, 99999))
        if not c.execute("SELECT id FROM orders WHERE public_code=?", (_code,)).fetchone():
            return _code
    _n = int(time.time()) % 90000 + 10000
    while c.execute("SELECT id FROM orders WHERE public_code=?", ("R" + str(_n),)).fetchone():
        _n = 10000 + (_n - 9999) % 90000
    return "R" + str(_n)

def _ocode(row):
    try:
        _v = row["public_code"]
    except Exception:
        _v = ""
    return _v or str(row["id"])

def broadcast_job():
    while True:
        _next_send = None
        try:
            c = db(); now = int(time.time())
            # Recupera invii interrotti da un restart: il progresso per
            # destinatario (broadcast_sent) impedisce i doppioni.
            try:
                c.execute("UPDATE scheduled_broadcasts SET sent=0 WHERE sent=2 AND COALESCE(claimed_at,0)<?", (now - 600,)); c.commit()
            except Exception:
                pass
            due = c.execute("SELECT * FROM scheduled_broadcasts WHERE sent=0 AND send_at<=? ORDER BY send_at LIMIT 3", (now,)).fetchall()
            for b in due:
                _claim = c.execute("UPDATE scheduled_broadcasts SET sent=2, claimed_at=? WHERE id=? AND sent=0 RETURNING id", (now, b["id"])).fetchone()
                c.commit()
                if _claim is None: continue
                try:
                    import bot as _bot
                    # strict: un inciampo del database solleva e il broadcast
                    # torna in coda (sent=0) invece di risultare "inviato a 0".
                    recips = _bot.segment_recipients(b["segment"] or "all", strict=True)
                    _done = set()
                    try:
                        _done = {str(r["telegram_id"]) for r in c.execute("SELECT telegram_id FROM broadcast_sent WHERE broadcast_id=?", (b["id"],)).fetchall()}
                    except Exception:
                        _done = set()
                    ok = len(_done); _tried = 0; _net_fail = 0
                    for tid in recips:
                        if str(tid) in _done: continue
                        try:
                            _kb = {"inline_keyboard": [[{"text": "🛍️ Apri il negozio", "web_app": {"url": PUBLIC_URL + "/?view=shop"}}]]} if PUBLIC_URL else None
                            # dl: caption mai tagliata a meta tag, testo
                            # lungo inviato a pezzi (bot.send): niente
                            # broadcast muto per testi lunghi.
                            if b["photo"]: _res = _bot.api_call("sendPhoto", {"chat_id": tid, "photo": b["photo"], "caption": _bot._safe_truncate_html(fmt_to_html(b["text"] or "")), "parse_mode": "HTML", "reply_markup": _kb})
                            else: _res = _bot.send(tid, fmt_to_html(b["text"] or ""), _kb)
                            _tried += 1
                            if _res is None: _net_fail += 1
                            if _res and _res.get("ok"):
                                ok += 1
                                try:
                                    c.execute("INSERT INTO broadcast_sent(broadcast_id,telegram_id,sent_at) VALUES(?,?,?) ON CONFLICT(broadcast_id,telegram_id) DO NOTHING", (b["id"], str(tid), int(time.time()))); c.commit()
                                except Exception:
                                    pass
                        except Exception: pass
                    if _tried and ok == len(_done) and _net_fail == _tried:
                        # Rete giu per tutti: non e un invio, riprova piu tardi.
                        raise RuntimeError("broadcast: rete non raggiungibile")
                    c.execute("UPDATE scheduled_broadcasts SET sent=1 WHERE id=?", (b["id"],))
                    log_admin(c, "sistema", "broadcast_sent", f"broadcast {b['id']} · segmento {b['segment']} · consegnato {ok}")
                    c.commit()
                    oc = _owner_chat_id(c)
                    if oc: notify_telegram(oc, f"📣 <b>Broadcast programmato inviato</b>\nSegmento: {esc_html(_segment_label(b['segment'] or 'all'))}\nConsegnato a {ok} utenti.")
                except Exception as _bc_e:
                    try:
                        c.execute("UPDATE scheduled_broadcasts SET sent=0 WHERE id=? AND sent=2", (b["id"],))
                        log_admin(c, "sistema", "broadcast_failed", f"broadcast {b['id']} · segmento {b['segment']} · riproverà")
                        c.commit()
                    except Exception:
                        pass
            try:
                _nx = c.execute("SELECT MIN(send_at) m FROM scheduled_broadcasts WHERE sent=0").fetchone()
                _next_send = int(_nx["m"]) if _nx and _nx["m"] else None
            except Exception:
                _next_send = None
            c.close()
        except Exception: pass
        # Neon: con traffico controllo ogni 60s; da idle dormo fino al
        # prossimo invio programmato (preciso) o al confine dei 30 min.
        # La creazione di un broadcast sveglia subito il job.
        if _idle_seconds() < 300:
            _sleep = 60
        elif _next_send:
            _sleep = min(_seconds_to_next_boundary(1800, 20), max(20.0, _next_send - time.time()))
        else:
            _sleep = _seconds_to_next_boundary(1800, 20)
        _broadcast_wake.wait(timeout=_sleep); _broadcast_wake.clear()

def _is_buyer(c, customer_id):
    try:
        return bool(c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova'", (customer_id,)).fetchone()["n"])
    except Exception:
        return False

def _has_newer_active_sub(c, sub, now):
    """True se lo stesso cliente ha un'altra sub attiva dello stesso
    prodotto che copre oltre questa: ha gia rinnovato, niente avvisi
    di scadenza per la vecchia riga (dl)."""
    try:
        if sub["product_id"]:
            _r = c.execute("SELECT id FROM subscriptions WHERE customer_id=? AND product_id=? AND id<>? AND status='active' AND expires_at>? AND expires_at>? LIMIT 1",
                           (sub["customer_id"], sub["product_id"], sub["id"], int(now), int(sub["expires_at"]))).fetchone()
        else:
            _r = c.execute("SELECT id FROM subscriptions WHERE customer_id=? AND product_name=? AND id<>? AND status='active' AND expires_at>? AND expires_at>? LIMIT 1",
                           (sub["customer_id"], sub["product_name"], sub["id"], int(now), int(sub["expires_at"]))).fetchone()
        return bool(_r)
    except Exception:
        return False


def _trial_followup(c, sub, now=None, notify=None):
    """Follow-up fine prova (ei): una volta per prova, solo se non ha
    ancora acquistato, mai in quiet hours 22-09, claim atomico prima
    dell'invio (niente doppioni tra istanze/riavvii). Ritorna:
    sent|skip|quiet|retry|claimed."""
    now = int(now or time.time()); notify = notify or notify_telegram
    tid = sub["telegram_id"] if "telegram_id" in sub.keys() else None
    _en = ((sub["clang"] if "clang" in sub.keys() else "it") or "it") == "en"
    def _claim():
        try:
            r = c.execute("UPDATE subscriptions SET notified_expired=1, trial_followup_sent=1 WHERE id=? AND COALESCE(notified_expired,0)=0 RETURNING id", (sub["id"],)).fetchone()
        except Exception:
            r = c.execute("UPDATE subscriptions SET notified_expired=1 WHERE id=? AND COALESCE(notified_expired,0)=0 RETURNING id", (sub["id"],)).fetchone()
        c.commit(); return bool(r)
    def _unclaim():
        try:
            c.execute("UPDATE subscriptions SET notified_expired=0, trial_followup_sent=0 WHERE id=?", (sub["id"],))
        except Exception:
            c.execute("UPDATE subscriptions SET notified_expired=0 WHERE id=?", (sub["id"],))
        c.commit()
    _blocked = ("cblocked" in sub.keys() and int(sub["cblocked"] or 0))
    if not tid or _blocked or _is_buyer(c, sub["customer_id"]) or _has_newer_active_sub(c, sub, now):
        _claim(); return "skip"
    if _quiet_hours(now):
        return "quiet"
    if not _claim():
        return "claimed"
    _kb = {"inline_keyboard": [[{"text": "🛍️ Subscribe now" if _en else "🛍️ Abbonati ora",
           "web_app": {"url": PUBLIC_URL + "/?dl=dl_p_" + str(sub["product_id"]) + "_c-prova"}}]]} if PUBLIC_URL and sub["product_id"] else None
    _txt = (f"🎁 <b>Your free trial has ended</b>\n\nYour <b>{esc_html(sub['product_name'])}</b> trial is over. Did you like it? Subscribe now: with <b>BENVENUTO10</b> you get -10% on your first purchase (streaming services).\n\n⭐ And if you like, leave a review from your Profile in the shop!"
            if _en else
            f"🎁 <b>La tua prova gratuita è terminata</b>\n\nLa prova di <b>{esc_html(sub['product_name'])}</b> è finita. Ti è piaciuta? Abbonati ora: con <b>BENVENUTO10</b> hai il -10% sul primo acquisto (servizi streaming).\n\n⭐ E se ti va, lascia una recensione dal Profilo nel negozio!")
    try:
        _ok = notify(tid, _txt, _kb)
    except Exception:
        _ok = False
    if not _ok:
        _unclaim(); return "retry"
    try:
        log_admin(c, "sistema", "trial_followup_sent", f"fine prova {sub['product_name']} · cliente {sub['customer_id']}")
        c.commit()
    except Exception:
        pass
    return "sent"

def expiry_job():
    _cycle = 0; _last_translate = 0.0
    while True:
        _cycle += 1; _next_expiry = None; _next_digest = None
        try:
            if time.time() - _last_translate >= 1800:
                _last_translate = time.time()
                try:
                    _tc = db()
                    _miss = _tc.execute("SELECT id, description FROM products WHERE (description_en IS NULL OR description_en='') AND description<>'' LIMIT 1").fetchone()
                    if _miss:
                        _en = translate_it_en(_miss["description"])
                        if _en: _tc.execute("UPDATE products SET description_en=? WHERE id=?", (_en, _miss["id"])); _tc.commit()
                    _amiss = _tc.execute("SELECT id, title, text FROM announcements WHERE (text_en IS NULL OR text_en='') AND text<>'' LIMIT 1").fetchone()
                    if _amiss:
                        _aen = translate_it_en(_amiss["text"]); _aten = translate_it_en(_amiss["title"]) if _amiss["title"] else ""
                        if _aen: _tc.execute("UPDATE announcements SET text_en=?, title_en=? WHERE id=?", (_aen, _aten or "", _amiss["id"])); _tc.commit()
                    _tc.close()
                except Exception:
                    pass
            c = db(); st = get_settings(c)
            if st.get("notify_expiry", "1") == "1":
                now = int(time.time())
                subs = c.execute("SELECT s.*, cu.telegram_id, cu.name cname, cu.lang clang, COALESCE(cu.blocked,0) cblocked FROM subscriptions s JOIN customers cu ON cu.id=s.customer_id WHERE (s.status='active' AND s.expires_at<?) OR (s.status='expired' AND COALESCE(s.notified_expired,0)=0 AND s.expires_at>=? AND s.expires_at<?)", (now + 3 * 86400, now - 3 * 86400, now)).fetchall()
                for sub in subs:
                    exp = int(sub["expires_at"]); tid = sub["telegram_id"]
                    _en = (sub["clang"] or "it") == "en"
                    _renew_kb = {"inline_keyboard": [[{"text": "🔁 Renew now" if _en else "🔁 Rinnova ora", "web_app": {"url": PUBLIC_URL + "/?add=" + str(sub["product_id"]) + "&days=" + str(_sub_plan_days(sub)) + (("&plan=" + urllib.parse.quote(str(sub["plan_label"]))) if ("plan_label" in sub.keys() and sub["plan_label"]) else "")}}]]} if PUBLIC_URL and sub["product_id"] else None
                    # dl: se ha gia rinnovato (altra sub attiva piu lunga
                    # stesso prodotto) nessun avviso: marca e salta.
                    _would_notify = exp < now or (not _is_trial_sub(sub) and exp - now <= 3 * 86400 and (not sub["notified_3d"] or not sub["notified_0d"]))
                    if _would_notify and _has_newer_active_sub(c, sub, now):
                        if exp < now:
                            c.execute("UPDATE subscriptions SET status='expired', notified_expired=1 WHERE id=?", (sub["id"],))
                        elif exp - now <= 86400:
                            c.execute("UPDATE subscriptions SET notified_0d=1, notified_3d=1 WHERE id=?", (sub["id"],))
                        else:
                            c.execute("UPDATE subscriptions SET notified_3d=1 WHERE id=?", (sub["id"],))
                        c.commit(); continue
                    if exp < now:
                        # dn: ricontrollo fresco: un rinnovo durante il loop
                        # (stessa riga estesa) non deve essere disattivato.
                        _fresh = c.execute("SELECT expires_at, status FROM subscriptions WHERE id=?", (sub["id"],)).fetchone()
                        if _fresh and int(_fresh["expires_at"]) >= now:
                            c.commit(); continue
                        if sub["status"] == "active":
                            c.execute("UPDATE subscriptions SET status='expired' WHERE id=? AND expires_at<?", (sub["id"], now)); c.commit()
                        _sent = True
                        if _is_trial_sub(sub):
                            _sent = _trial_followup(c, sub, now) in ("sent", "skip", "claimed")
                        elif tid:
                                _sent = notify_telegram(tid, f"⏰ <b>Service expired</b>\n\n<b>{esc_html(sub['product_name'])}</b> expired on {fmt_date(exp)}.\nRenew in the shop to reactivate it right away." if _en else f"⏰ <b>Servizio scaduto</b>\n\n<b>{esc_html(sub['product_name'])}</b> è scaduto il {fmt_date(exp)}.\nRinnova dal negozio per riattivarlo subito.", _renew_kb)
                        if _sent:
                            c.execute("UPDATE subscriptions SET notified_expired=1 WHERE id=?", (sub["id"],)); c.commit()
                    elif _is_trial_sub(sub):
                        pass  # le prove non ricevono avvisi "scade oggi/tra 3 giorni": solo il messaggio di fine prova
                    elif int((c.execute("SELECT expires_at FROM subscriptions WHERE id=?", (sub["id"],)).fetchone() or {"expires_at": exp})["expires_at"]) != exp:
                        pass  # dn: rinnovata durante il loop: niente avviso stale, flag intatti
                    elif exp - now <= 86400 and not sub["notified_0d"]:
                        _sent = notify_telegram(tid, f"⏰ <b>Expires today</b>\n\n<b>{esc_html(sub['product_name'])}</b> expires today ({fmt_date(exp)}). Renew now: remaining days are kept." if _en else f"⏰ <b>Scadenza oggi</b>\n\n<b>{esc_html(sub['product_name'])}</b> scade oggi ({fmt_date(exp)}). Rinnova ora: i giorni residui vengono conservati.", _renew_kb) if tid else True
                        if _sent: c.execute("UPDATE subscriptions SET notified_0d=1 WHERE id=?", (sub["id"],)); c.commit()
                    elif exp - now <= 3 * 86400 and not sub["notified_3d"]:
                        _sent = notify_telegram(tid, f"⏳ <b>Expiring soon</b>\n\n<b>{esc_html(sub['product_name'])}</b> expires on {fmt_date(exp)} (in {max(1,(exp-now)//86400)} days). Renew early: remaining days are kept." if _en else f"⏳ <b>Scadenza vicina</b>\n\n<b>{esc_html(sub['product_name'])}</b> scade il {fmt_date(exp)} (tra {max(1,(exp-now)//86400)} giorni). Rinnova in anticipo: i giorni residui vengono conservati.", _renew_kb) if tid else True
                        if _sent: c.execute("UPDATE subscriptions SET notified_3d=1 WHERE id=?", (sub["id"],)); c.commit()
                c.commit()
            try:
                from zoneinfo import ZoneInfo
                from datetime import datetime as _dt, timedelta as _td
                now_it = _dt.now(ZoneInfo("Europe/Rome"))
                today = now_it.strftime("%Y-%m-%d")
                now_ts2 = int(time.time())
                try:
                    _ach = int(st.get("auto_cancel_hours", "48") or 0)
                except Exception:
                    _ach = 48
                if _ach > 0:
                    for _ao in c.execute("SELECT o.id FROM orders o WHERE o.status='In attesa' AND COALESCE(o.payment_method,'')<>'prova' AND o.total_cents>0 AND o.created_at<? AND NOT EXISTS (SELECT 1 FROM order_proofs pr WHERE pr.order_id=o.id) LIMIT 20", (now_ts2 - _ach*3600,)).fetchall():
                        try:
                            _chk = c.execute("SELECT o.status, (SELECT COUNT(*) FROM order_proofs pr WHERE pr.order_id=o.id) hp FROM orders o WHERE o.id=?", (_ao["id"],)).fetchone()
                            if not _chk or _chk["status"] != "In attesa" or int(_chk["hp"] or 0): continue
                            # dl: expected_status atomico dentro il lock ordine:
                            # se nel frattempo e stato completato o e arrivata
                            # la prova (Da verificare), l'auto-annullo non parte.
                            apply_order_status(_ao["id"], "Annullato", "sistema", expected_status="In attesa")
                            log_admin(c, "sistema", "auto_cancel", f"ordine #{_ao['id']} annullato in automatico dopo {_ach}h senza pagamento")
                        except Exception:
                            pass
                # eg: chiusura automatica prove ignorate dopo 3 giorni:
                # solo richieste prova ancora In attesa, mai ordini pagati;
                # annullo atomico expected_status (Completa vince sempre),
                # cliente avvisato e libero di richiedere di nuovo.
                for _to in c.execute("SELECT o.id FROM orders o WHERE o.status='In attesa' AND COALESCE(o.payment_method,'')='prova' AND o.created_at<? AND NOT EXISTS (SELECT 1 FROM order_proofs pr WHERE pr.order_id=o.id) LIMIT 20", (now_ts2 - 3*86400,)).fetchall():
                    try:
                        apply_order_status(_to["id"], "Annullato", "sistema", expected_status="In attesa", trial_auto_close=True)
                        log_admin(c, "sistema", "trial_auto_close", f"prova #{_to['id']} chiusa in automatico dopo 3 giorni senza conferma")
                    except Exception:
                        pass
                for _o in c.execute("SELECT o.id, o.public_code, o.total_cents, COALESCE(o.balance_used_cents,0) bal_used, cu.telegram_id, cu.lang FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE o.status='In attesa' AND COALESCE(o.reminded_at,0)=0 AND o.created_at<? AND cu.telegram_id IS NOT NULL AND COALESCE(o.payment_method,'')<>'prova' AND o.total_cents>0 AND NOT EXISTS (SELECT 1 FROM order_proofs pr WHERE pr.order_id=o.id)", (now_ts2 - 3*3600,)).fetchall():
                    _due = int(_o["total_cents"]) - int(_o["bal_used"] or 0)
                    if _due <= 0:
                        c.execute("UPDATE orders SET reminded_at=? WHERE id=?", (now_ts2, _o["id"])); c.commit(); continue
                    _amt_it = f"Da pagare: <b>{eur_fmt(_due)}</b> (totale {eur_fmt(_o['total_cents'])}, saldo già usato {eur_fmt(int(_o['bal_used'] or 0))})" if int(_o["bal_used"] or 0) > 0 else f"Totale: {eur_fmt(_o['total_cents'])}"
                    _amt_en = f"To pay: <b>{eur_fmt(_due)}</b> (total {eur_fmt(_o['total_cents'])}, balance already used {eur_fmt(int(_o['bal_used'] or 0))})" if int(_o["bal_used"] or 0) > 0 else f"Total: {eur_fmt(_o['total_cents'])}"
                    if (_o["lang"] or "it") == "en":
                        _sent = notify_telegram(_o["telegram_id"], f"⏳ <b>Order #{_ocode(_o)} is waiting for payment</b>\n{_amt_en}. Open the shop and attach your payment proof, or message support to pay." + _auto_cancel_line(_ach, en=True))
                    else:
                        _sent = notify_telegram(_o["telegram_id"], f"⏳ <b>L'ordine #{_ocode(_o)} è in attesa di pagamento</b>\n{_amt_it}. Apri il negozio e allega la prova di pagamento, oppure scrivi in assistenza per pagare." + _auto_cancel_line(_ach))
                    if _sent:
                        c.execute("UPDATE orders SET reminded_at=? WHERE id=? AND COALESCE(reminded_at,0)=0", (now_ts2, _o["id"])); c.commit()
                _nudge_rows = []
                try:
                    _nudge_rows = c.execute("SELECT o.id, cu.telegram_id, cu.lang, (SELECT oi.name FROM order_items oi WHERE oi.order_id=o.id LIMIT 1) pname FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE o.status IN ('Completato','Consegnato') AND COALESCE(o.payment_method,'')<>'prova' AND COALESCE(o.review_reminded,0)=0 AND COALESCE(NULLIF(o.completed_at,0), o.created_at)<? AND cu.telegram_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM reviews rv WHERE rv.order_id=o.id)", (now_ts2 - 3*86400,)).fetchall()
                except Exception:
                    _nudge_rows = []
                for _ro in _nudge_rows:
                    _pn = esc_html(_ro["pname"] or ("your service" if (_ro["lang"] or "it") == "en" else "il servizio"))
                    if (_ro["lang"] or "it") == "en":
                        _sent = notify_telegram(_ro["telegram_id"], f"⭐ <b>How is {_pn} going?</b>\nIf you have a minute, leave a review in your Profile: it helps us a lot. Thank you!")
                    else:
                        _sent = notify_telegram(_ro["telegram_id"], f"⭐ <b>Come va con {_pn}?</b>\nSe hai un minuto, lascia una recensione dal Profilo: ci aiuta tantissimo. Grazie!")
                    if _sent:
                        c.execute("UPDATE orders SET review_reminded=1 WHERE id=?", (_ro["id"],)); c.commit()
                # dr: recupero carrello dopo ~3h, una volta sola, mai di notte
                # (22:00-09:00 Europe/Rome si rimanda), mai a bloccati, con
                # BENVENUTO10 solo se ancora idoneo (primo acquisto pagato).
                _cart_rows = []
                if st.get("cart_recovery_enabled", "1") == "1" and 9 <= now_it.hour < 22:
                    _cart_rows = c.execute("SELECT cs.customer_id, cs.items, cs.updated_at, cu.telegram_id, cu.lang, COALESCE(cu.blocked,0) blocked FROM cart_state cs JOIN customers cu ON cu.id=cs.customer_id WHERE cs.reminded=0 AND cs.updated_at<? AND cu.telegram_id IS NOT NULL", (now_ts2 - 3 * 3600,)).fetchall()
                for _cs in _cart_rows:
                    _items = json.loads(_cs["items"] or "[]")
                    if not _items:
                        c.execute("UPDATE cart_state SET reminded=1 WHERE customer_id=?", (_cs["customer_id"],)); c.commit(); continue
                    _recent = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND created_at>=?", (_cs["customer_id"], _cs["updated_at"])).fetchone()["n"]
                    if _recent:
                        c.execute("UPDATE cart_state SET reminded=1 WHERE customer_id=?", (_cs["customer_id"],)); c.commit(); continue
                    if int(_cs["blocked"] or 0):
                        c.execute("UPDATE cart_state SET reminded=1 WHERE customer_id=?", (_cs["customer_id"],)); c.commit(); continue
                    _names = []
                    for _it in _items[:3]:
                        _pr = c.execute("SELECT name FROM products WHERE id=?", (_it.get("product_id"),)).fetchone()
                        if _pr: _names.append(esc_html(_pr["name"]) + (f" ×{int(_it.get('qty') or 1)}" if int(_it.get("qty") or 1) > 1 else ""))
                    _txt = ", ".join(_names)
                    _paid = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato','In attesa','Da verificare') AND COALESCE(payment_method,'')<>'prova'", (_cs["customer_id"],)).fetchone()["n"]
                    _benv = not _paid
                    if (_cs["lang"] or "it") == "en":
                        _sent = notify_telegram(_cs["telegram_id"], f"🛒 <b>Your cart is waiting!</b>\n{_txt}\nOpen the shop to complete your order whenever you like." + ("\n🎟️ First order? Use <b>BENVENUTO10</b> for -10% on streaming services." if _benv else ""), {"inline_keyboard": [[{"text": "🛍️ Open the shop", "web_app": {"url": PUBLIC_URL + "/?view=cart"}}]]} if PUBLIC_URL else None)
                    else:
                        _sent = notify_telegram(_cs["telegram_id"], f"🛒 <b>Il tuo carrello ti aspetta!</b>\n{_txt}\nApri il negozio per completare l'ordine quando vuoi." + ("\n🎟️ Primo ordine? Usa <b>BENVENUTO10</b> per il -10% sui servizi streaming." if _benv else ""), {"inline_keyboard": [[{"text": "🛍️ Apri il negozio", "web_app": {"url": PUBLIC_URL + "/?view=cart"}}]]} if PUBLIC_URL else None)
                    if _sent:
                        c.execute("UPDATE cart_state SET reminded=1 WHERE customer_id=?", (_cs["customer_id"],)); c.commit()
                _mk = now_it.strftime("%Y-%m")
                if now_it.day == 1 and now_it.hour >= 9 and st.get("last_recap") != _mk:
                    _mstart, _mend = _prev_month_range(now_it)
                    _rev = c.execute("SELECT COALESCE(SUM(total_cents),0) s, COUNT(*) n FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND COALESCE(NULLIF(completed_at,0), created_at)<? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova'", (_mstart, _mend)).fetchone()
                    _nb = c.execute("SELECT COUNT(*) n FROM (SELECT customer_id, MIN(COALESCE(NULLIF(completed_at,0), created_at)) fc FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova' GROUP BY customer_id) WHERE fc>=? AND fc<?", (_mstart, _mend)).fetchone()["n"]
                    _exp = c.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='active' AND expires_at<? AND COALESCE(plan_label,'') NOT LIKE 'Prova%'", (now_ts2 + 30*86400,)).fetchone()["n"]
                    _ochat2 = _owner_chat_id(c)
                    _claim_recap = c.execute("UPDATE settings SET value=? WHERE key='last_recap' AND COALESCE(value,'')<>? RETURNING key", (_mk, _mk)).fetchone() if _ochat2 else None
                    if _ochat2 and _claim_recap and notify_telegram(_ochat2, f"📅 <b>Riepilogo del mese scorso</b>\n\n💶 Incassi: <b>{eur_fmt(_rev['s'])}</b> ({_rev['n']} ordini)\n🛍️ Nuovi clienti: <b>{_nb}</b>\n⏰ Servizi in scadenza nei prossimi 30 giorni: <b>{_exp}</b>"):
                        c.commit()
                    elif _claim_recap:
                        c.execute("UPDATE settings SET value='' WHERE key='last_recap'"); c.commit()
                if now_it.hour >= 9 and st.get("last_digest") != today:
                    now_ts = int(time.time()); day_ago = now_ts - 86400
                    o24 = c.execute("SELECT COUNT(*) n, COALESCE(SUM(CASE WHEN status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') THEN total_cents ELSE 0 END),0) tot FROM orders WHERE created_at>=? AND status NOT IN ('Annullato','Rifiutato','Rimborsato') AND COALESCE(payment_method,'')<>'prova'", (day_ago,)).fetchone()
                    pend = c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('In attesa','Da verificare')").fetchone()["n"]
                    lav = c.execute("SELECT COUNT(*) n FROM orders WHERE status='In lavorazione'").fetchone()["n"]
                    exp3 = c.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='active' AND expires_at<? AND COALESCE(plan_label,'') NOT LIKE 'Prova%'", (now_ts + 3*86400,)).fetchone()["n"]
                    _people_digest = _canonical_people(c)
                    newc = sum(1 for p in _people_digest if int(p["created_at"] or 0) >= day_ago)
                    _first_buy = {}
                    for _p in _people_digest:
                        if _p["customer_ids"]:
                            _fb = c.execute("SELECT MIN(COALESCE(NULLIF(completed_at,0), created_at)) fc FROM orders WHERE customer_id IN (%s) AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova'" % ",".join("?" * len(_p["customer_ids"])), tuple(_p["customer_ids"])).fetchone()
                            if _fb and _fb["fc"]: _first_buy[_p["key"]] = int(_fb["fc"])
                    newb = sum(1 for v in _first_buy.values() if v >= day_ago)
                    try: newr = c.execute("SELECT COUNT(*) n, COALESCE(AVG(stars),0) a FROM reviews WHERE created_at>=?", (day_ago,)).fetchone()
                    except Exception: newr = {"n": 0, "a": 0}
                    try: newt = c.execute("SELECT COUNT(*) n FROM orders WHERE created_at>=? AND COALESCE(payment_method,'')='prova' AND status NOT IN ('Annullato','Rifiutato','Rimborsato')", (day_ago,)).fetchone()["n"]
                    except Exception: newt = 0
                    ochat = _owner_chat_id(c)
                    _claim_dig = c.execute("UPDATE settings SET value=? WHERE key='last_digest' AND COALESCE(value,'')<>? RETURNING key", (today, today)).fetchone() if ochat else None
                    if ochat and _claim_dig and notify_telegram(ochat, f"☀️ <b>Buongiorno! Riepilogo negozio</b>\n\n📦 Ordini ultime 24h: <b>{o24['n']}</b> · Incassi confermati: <b>{eur_fmt(o24['tot'])}</b>\n⏳ Ordini da gestire: <b>{pend}</b>{f' · 🔧 In lavorazione: <b>{lav}</b>' if lav else ''}\n⏰ Servizi in scadenza (3 giorni): <b>{exp3}</b>\n🙋 Nuovi utenti: <b>{newc}</b>\n🛍️ Nuovi clienti: <b>{newb}</b>{f'\n⭐ Nuove recensioni: <b>{newr['n']}</b> (media {str(round(float(newr['a']),1)).replace('.',',')})' if newr['n'] else ''}{f'\n🎁 Prove gratuite richieste: <b>{newt}</b>' if newt else ''}\n\nBuona giornata! 🛍️"):
                        c.commit()
                    elif _claim_dig:
                        c.execute("UPDATE settings SET value='' WHERE key='last_digest'"); c.commit()
            except Exception:
                pass
            try:
                _ne = c.execute("SELECT MIN(expires_at) m FROM subscriptions WHERE status='active' AND expires_at>?", (int(time.time()),)).fetchone()
                _next_expiry = int(_ne["m"]) if _ne and _ne["m"] else None
            except Exception:
                _next_expiry = None
            try:
                from zoneinfo import ZoneInfo as _zi2
                from datetime import datetime as _dt2, timedelta as _td2
                _now2 = _dt2.now(_zi2("Europe/Rome"))
                _nine = _now2.replace(hour=9, minute=0, second=0, microsecond=0)
                if _nine <= _now2: _nine += _td2(days=1)
                _next_digest = int(_nine.timestamp())
            except Exception:
                _next_digest = None
            c.close()
        except Exception:
            pass
        time.sleep(_expiry_sleep_seconds(_next_expiry, _next_digest))

def health_watchdog():
    fails = 0; last_alert = 0; _last_check = 0.0
    while True:
        # Controllo DB ogni 5 min con traffico, ogni ~30 min da idle
        # (coalescente con gli altri job): un SELECT 1 ogni 5 min da solo
        # impedirebbe a Neon di sospendersi mai.
        time.sleep(30)
        _due_in = 300 if _idle_seconds() < 300 else 1800
        if time.time() - _last_check < _due_in:
            continue
        _last_check = time.time()
        try:
            c = db(); c.execute("SELECT 1").fetchone(); c.close(); fails = 0
        except Exception:
            # fc watchdog recovery: rigenera il pool e riprova subito,
            # invece di limitarsi ad avvisare dopo 3 controlli (15 min).
            try:
                import dbconn as _dbc_wd
                _dbc_wd.reset_pool()
                c = db(); c.execute("SELECT 1").fetchone(); c.close(); fails = 0
                print("WATCHDOG POOL RESET: recupero riuscito", flush=True)
                continue
            except Exception:
                pass
            fails += 1
            if fails >= 3 and time.time() - last_alert > 3600:
                last_alert = time.time()
                try:
                    c = db(); orow = c.execute("SELECT telegram_id, chat_id FROM admins WHERE role='owner' AND active=1").fetchone(); c.close()
                    ochat = OWNER_CHAT_ID or ((orow["chat_id"] or orow["telegram_id"]) if orow else "")
                except Exception:
                    ochat = OWNER_CHAT_ID
                if ochat: notify_telegram(ochat, "⚠️ <b>Avviso tecnico negozio</b>\n\nIl database non risponde da alcuni minuti: i clienti potrebbero vedere caricamenti lenti. Sto già riprovando in automatico; se il problema continua, potrebbe servire un riavvio da Render.")
            if fails >= 3: fails = 0

@app.on_event("startup")
def _start_expiry_job():
    try:
        import anyio
        anyio.to_thread.current_default_thread_limiter().total_tokens = 12  # fa: 24->12 thread request
    except Exception:
        pass
    threading.Thread(target=_after_db_ready(expiry_job), daemon=True).start()
    threading.Thread(target=health_watchdog, daemon=True).start()
    threading.Thread(target=_after_db_ready(_matches_auto_loop), daemon=True).start()
    threading.Thread(target=_after_db_ready(_event_reminder_loop), daemon=True).start()
    threading.Thread(target=_after_db_ready(_daily_post_loop), daemon=True).start()
threading.Thread(target=_after_db_ready(broadcast_job), daemon=True).start()
def _translate_backfill():
    try:
        c = db()
        rows = c.execute("SELECT id, description FROM products WHERE (description_en IS NULL OR description_en='') AND description<>''").fetchall()
        for r in rows:
            en = translate_it_en(r["description"])
            if en: c.execute("UPDATE products SET description_en=? WHERE id=?", (en, r["id"])); c.commit()
        c.close()
    except Exception:
        pass
threading.Thread(target=_after_db_ready(_translate_backfill), daemon=True).start()

def _warm_caches():
    # Tiene calde TUTTE le copie in memoria (pubbliche e Admin) fin
    # dall'avvio e le rinfresca in sottofondo: le sezioni si aprono dalla
    # memoria anche quando il database rallenta o la rete cade.
    def _owner():
        try:
            _c = db()
            _r = _c.execute("SELECT * FROM admins WHERE role='owner' AND active=1 LIMIT 1").fetchone()
            _c.close()
            return dict(_r) if _r else None
        except BaseException:
            return None
    def _jobs():
        _o = _owner()
        _js = [settings, announcements_public,
               lambda: _products_core(None),
               (lambda: _cached_swr("products_owner", 30, lambda: _products_load(_o))) if _o else (lambda: None),
               lambda: _cached_swr("dashboard", 20, _dashboard_load),
               lambda: _cached_swr("categories_list", 30, _categories_load),
               (lambda: _cached_swr("customers_list", 30, lambda: _customers_load(_o))) if _o else (lambda: None),
               lambda: _cached_swr("coupons_list", 30, _coupons_load),
               lambda: _cached_swr("admins_list", 30, _admins_load),
               lambda: _cached_swr("ann_admin", 30, _ann_admin_load),
               lambda: _cached_swr("segments", 20, _segments_load),
               lambda: _cached_swr("logs_list", 30, _logs_load),
               lambda: _cached_swr("backups_list", 30, _backups_load)]
        if _o:
            _js.append(lambda: _cached_swr("orders_%s" % _o["id"], 30, lambda: _orders_load(_o)))
            _js.append(lambda: _cached_swr("subs_%s" % _o["id"], 30, lambda: _subs_load(_o)))
        return _js
    def _seed_admin_cache():
        try:
            _c = db()
            _rows = _c.execute("SELECT * FROM admins WHERE active=1 AND telegram_id IS NOT NULL AND telegram_id<>''").fetchall()
            _c.close()
            for _r in _rows:
                _admin_cache[str(_r["telegram_id"])] = (time.time(), _r)
        except BaseException:
            pass
    def _seed_cust_cache():
        # Keep the telegram->customer map and the owner's profile warm
        # so boot always carries the profile, even right after a
        # restart or a database stall.
        try:
            _c = db()
            _rows = _c.execute("SELECT * FROM customers WHERE telegram_id IS NOT NULL AND telegram_id<>'' ORDER BY id DESC LIMIT 300").fetchall()
            _c.close()
            for _r in _rows:
                _cust_tg_cache[str(_r["telegram_id"])] = _r
            _o = _owner()
            if _o and _o.get("telegram_id"):
                _cu = _cust_tg_cache.get(str(_o["telegram_id"]))
                if _cu:
                    _cached_swr("profile_%s" % _cu["id"], 30, lambda: _profile_load(_cu))
        except BaseException:
            pass
    _warm_sem = threading.Semaphore(2)  # ey
    def _round():
        # Mutations get the database first: background warming pauses
        # briefly after any change so taps never queue behind it.
        if time.time() - _last_mutation[0] < 6:
            return
        # Su Neon gratuito il calcolo si sospende dopo 5 minuti di quiete
        # e le ore mensili sono limitate: senza traffico recente niente
        # riscaldamento, le cache rispondono e si aggiornano alla richiesta.
        try:
            import dbconn as _dbc_idle
            if _dbc_idle.PG_MODE and time.time() - _last_request[0] > 240:
                return
        except Exception:
            pass
        # fa: riscaldamento sequenziale in questo thread, niente
        # ventaglio di thread che competono per pool/semaforo DB.
        for _fn in [_seed_admin_cache, _seed_cust_cache] + _jobs():
            try: _fn()
            except BaseException: pass
    _round()
    def _loop():
        while True:
            # Niente ping al database: da idle Neon deve potersi sospendere.
            # _round() stesso non tocca il DB senza traffico recente.
            time.sleep(45 if _idle_seconds() < 240 else 180)
            try:
                _round()
            except BaseException:
                pass
    threading.Thread(target=_loop, daemon=True).start()
# ---------- Backup automatico ----------
BACKUP_TABLES = ("settings", "categories", "products", "admins", "customers", "orders",
                 "order_items", "subscriptions", "balance_movements", "coupons",
                 "coupon_uses", "referrals", "bot_users", "reviews", "announcements",
                 "product_photos", "order_proofs", "order_sub_effects", "identity_history",
                 "scheduled_broadcasts", "broadcast_sent", "restock_alerts", "bc_photos", "cart_state", "event_reminders")
BACKUP_KEEP = 14          # backup giornalieri conservati nel database
BACKUP_SEND_EVERY = 7 * 86400  # invio del file al proprietario su Telegram

def build_backup(c):
    out = {"_meta": {"app": "Rainbow Service Shop", "kind": "full-backup",
                     "exported_at": int(time.time()),
                     "note": "Contiene dati sensibili (credenziali clienti, hash PIN): conservarlo in privato. I campi binari (foto, prove) sono codificati come {\"__b64__\": \"...\"}. "}}
    for t in BACKUP_TABLES:
        try:
            _rows = []
            for r in c.execute(f"SELECT * FROM {t}"):
                _d = {}
                for _k, _v in dict(r).items():
                    if isinstance(_v, (bytes, bytearray)):
                        _d[_k] = {"__b64__": base64.b64encode(bytes(_v)).decode()}
                    else:
                        _d[_k] = _v
                _rows.append(_d)
            out[t] = _rows
        except Exception:
            out[t] = []
    out["admin_logs"] = [dict(r) for r in c.execute("SELECT * FROM admin_logs ORDER BY id DESC LIMIT 1000")]
    return out

def send_backup_document(c, payload_text):
    if not BOT_TOKEN: return False
    owner = c.execute("SELECT telegram_id FROM admins WHERE role='owner'").fetchone()
    chat_id = (owner["telegram_id"] if owner else "") or OWNER_CHAT_ID or OWNER_TELEGRAM_ID
    if not chat_id: return False
    try:
        import httpx
        stamp = time.strftime("%Y-%m-%d", time.localtime())
        r = httpx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
                       data={"chat_id": chat_id,
                             "caption": "🗄 <b>Backup automatico del negozio</b>\nFile completo dei dati (prodotti, clienti, ordini, servizi, saldi, impostazioni). Contiene dati sensibili: conservalo in privato e non inoltrarlo.",
                             "parse_mode": "HTML"},
                       files={"document": (f"backup-negozio-{stamp}.json", payload_text.encode(), "application/json")},
                       timeout=30)
        return r.status_code == 200
    except Exception:
        return False

def make_backup(c):
    payload = json.dumps(build_backup(c), ensure_ascii=False)
    cur = c.execute("INSERT INTO backups(created_at,size_bytes,payload) VALUES(?,?,?)",
                    (int(time.time()), len(payload.encode()), payload))
    c.execute("DELETE FROM backups WHERE id NOT IN (SELECT id FROM backups ORDER BY id DESC LIMIT ?)", (BACKUP_KEEP,))
    c.commit()
    st = get_settings(c)
    if int(time.time()) - int(st.get("last_backup_sent_at") or 0) >= BACKUP_SEND_EVERY:
        if send_backup_document(c, payload):
            set_setting(c, "last_backup_sent_at", str(int(time.time()))); c.commit()
    return cur.lastrowid

def backup_job():
    while True:
        _sleep = 3600
        try:
            c = db()
            row = c.execute("SELECT MAX(created_at) m FROM backups").fetchone()
            if not row or not row["m"] or int(time.time()) - int(row["m"]) >= 86400:
                make_backup(c)
            else:
                # Prossimo backup tra (86400 - eta): dormi fino ad allora
                # (tetto 6h per accorgersi di backup manuali/cancellazioni)
                # invece di svegliare Neon ogni ora per un MAX().
                _sleep = min(6 * 3600, max(300, 86400 - (int(time.time()) - int(row["m"]))))
            c.close()
        except Exception:
            _sleep = 1800
        time.sleep(_sleep)

@app.on_event("startup")
def _start_backup_job():
    threading.Thread(target=_after_db_ready(backup_job), daemon=True).start()

# ---------- Schemas ----------
class SetupOwner(BaseModel):
    setup_code: str = ""; username: str = ""; pin: str = ""; name: str = "Proprietario"
class PinIn(BaseModel):
    pin: str = ""
class BindTelegram(BaseModel):
    setup_code: str = ""
class BalanceIn(BaseModel):
    delta_cents: int
class Login(BaseModel):
    username: str; pin: str
class ProductIn(BaseModel):
    name: str; price_cents: int; compare_at_cents: Optional[int] = None
    description: str = ""; description_en: str = ""; category: str = "Generale"; stock: int = 0
    photo_url: str = ""; visible: bool = True; duration_days: int = 0; plans: list = []; credit_tiers: list = []; credit_mode: str = "fasce"; seed_stars: float = 0; seed_count: int = 0; seed_sales: int = 0; trial_hours: int = 0; guide_text: str = ""; offer_kind: str = ""; offer_value: int = 0; offer_ends_at: int = 0; maint_on: bool = False; maint_text: str = ""

def clean_tiers(tiers):
    out = []
    for t in (tiers or [])[:6]:
        try:
            mn = int(t.get("min") or 0); mx = int(t.get("max") or 0); unit = int(t.get("unit_cents") or 0)
        except Exception:
            raise HTTPException(400, "Fascia crediti non valida")
        if mn <= 0 or unit <= 0 or (mx and mx < mn): raise HTTPException(400, "Ogni fascia deve avere quantità minima e prezzo per credito maggiori di zero")
        out.append({"min": mn, "max": mx, "unit_cents": unit, "label": str(t.get("label") or "").strip()[:30]})
    out = sorted(out, key=lambda x: x["min"])
    for i in range(1, len(out)):
        prev = out[i - 1]
        if prev["max"] and out[i]["min"] <= prev["max"]:
            raise HTTPException(400, "Le fasce crediti si sovrappongono: controlla i valori da/a")
        if not prev["max"]:
            raise HTTPException(400, "Solo l'ultima fascia può essere senza massimo")
    return out

def parse_tiers(p):
    try:
        v = json.loads(p["credit_tiers"] or "[]")
        return v if isinstance(v, list) else []
    except Exception:
        return []

def tier_unit(tiers, qty):
    for t in tiers:
        if qty >= int(t["min"]) and (not int(t["max"]) or qty <= int(t["max"])): return int(t["unit_cents"])
    return None

def credit_total(tiers, mode, qty):
    if not tiers or qty < int(tiers[0]["min"]): return None
    if mode == "tranche":
        total = 0; prev_max = 0
        for t in tiers:
            mx = int(t["max"]) or 10**9
            if qty <= prev_max: break
            total += (min(qty, mx) - prev_max) * int(t["unit_cents"])
            prev_max = mx
        if qty > prev_max and int(tiers[-1]["max"]): return None
        return total
    unit = tier_unit(tiers, qty)
    return unit * qty if unit is not None else None

def credit_level(tiers, qty):
    for t in tiers:
        if qty >= int(t["min"]) and (not int(t["max"]) or qty <= int(t["max"])): return str(t.get("label") or "")
    return ""


def clean_plans(plans):
    out = []
    for pl in (plans or [])[:16]:
        try:
            label = str(pl.get("label") or "").strip()[:40]
            days = int(pl.get("days") or 0); price = int(pl.get("price_cents") or 0)
        except Exception:
            raise HTTPException(400, "Piano non valido")
        if not label or days <= 0 or price <= 0: raise HTTPException(400, "Ogni piano deve avere nome, durata e prezzo maggiori di zero")
        out.append({"label": label, "days": days, "price_cents": price})
    return out

def parse_plans(p):
    try:
        v = json.loads(p["plans"] or "[]")
        return v if isinstance(v, list) else []
    except Exception:
        return []
class AdminIn(BaseModel):
    name: str; username: str = ""; pin: str = ""; telegram_id: str = ""; chat_id: str = ""; permissions: list = []
class AdminPatch(BaseModel):
    name: Optional[str] = None; active: Optional[bool] = None; pin: Optional[str] = None; permissions: Optional[list] = None
    telegram_id: Optional[str] = None; chat_id: Optional[str] = None
class OrderItemIn(BaseModel):
    product_id: int; qty: int = 1; plan: int = -1
class OrderIn(BaseModel):
    customer_name: str; phone: str = ""; note: str = ""
    seller_code: str = ""; items: list[OrderItemIn]
    coupon_code: str = ""; pay_with_balance: bool = False
    gift_tid: str = ""; gift_username: str = ""; gift_msg: str = ""
    client_order_id: str = ""
class CouponIn(BaseModel):
    code: str; kind: str = "percent"; value: int; expires_at: Optional[int] = None
    max_uses: int = 0; max_per_customer: int = 1; min_order_cents: int = 0; active: bool = True; first_order: bool = False; public: bool = True
class BalanceAdjust(BaseModel):
    delta_cents: int; reason: str = ""; client_key: str = ""
class VipIn(BaseModel):
    level: str = ""
class CredentialsIn(BaseModel):
    credentials: str = ""
class CategoryIn(BaseModel):
    name: str; sort: int = 0; hidden: bool = False
    move: str = ""
class BonusIn(BaseModel):
    amount_cents: int; target: str = "all"; reason: str = "Bonus promozionale"
class OrderPatch(BaseModel):
    status: Optional[str] = None; seller_admin_id: Optional[int] = None
class SettingsIn(BaseModel):
    shop_name: Optional[str] = None; telegram_username: Optional[str] = None; delivery_note: Optional[str] = None; delivery_note_en: Optional[str] = None
    maintenance: Optional[str] = None; maintenance_msg: Optional[str] = None; credits_discounts: Optional[str] = None
    referral_enabled: Optional[str] = None; referral_amount_cents: Optional[str] = None
    bonus_daily_enabled: Optional[str] = None; bonus_daily_cents: Optional[str] = None
    vip_silver_cents: Optional[str] = None; vip_gold_cents: Optional[str] = None
    vip_silver_pct: Optional[str] = None; vip_gold_pct: Optional[str] = None; vip_reseller_pct: Optional[str] = None; vip_platinum_cents: Optional[str] = None; vip_platinum_pct: Optional[str] = None
    notify_expiry: Optional[str] = None; promo_enabled: Optional[str] = None; promo_name: Optional[str] = None; promo_until: Optional[str] = None; promo_pct: Optional[str] = None; promo_d90: Optional[str] = None; promo_d180: Optional[str] = None; promo_d365: Optional[str] = None; promo_cr_every: Optional[str] = None; promo_cr_bonus: Optional[str] = None; faq_text: Optional[str] = None; support_text: Optional[str] = None; payment_text: Optional[str] = None; pay_instructions_auto: Optional[str] = None; auto_cancel_hours: Optional[str] = None; support_url: Optional[str] = None; faq_text_en: Optional[str] = None; payment_text_en: Optional[str] = None; support_text_en: Optional[str] = None; cart_recovery_enabled: Optional[str] = None; matches_text: Optional[str] = None; matches_auto_enabled: Optional[str] = None; install_guides: Optional[str] = None; support_hours: Optional[str] = None; support_hours_en: Optional[str] = None
    daily_post_enabled: Optional[str] = None; daily_post_channel: Optional[str] = None; daily_post_hour: Optional[str] = None; daily_post_lead_hours: Optional[str] = None; daily_post_template: Optional[str] = None; daily_post_style: Optional[str] = None
    contest_enabled: Optional[str] = None; contest_title: Optional[str] = None; contest_title_en: Optional[str] = None; contest_prize: Optional[str] = None; contest_prize_en: Optional[str] = None; contest_ends_at: Optional[str] = None

# ---------- Routes ----------
_health_cache = [0.0, True]
_health_fails = [0]

# em: file .ics nativo per il calendario del telefono / altre app (Outlook ecc.).
# Nessun dato salvato: l'evento arriva dai parametri, con limiti stretti.
def _ics_escape(v):
    return (str(v or "").replace("\\", "\\\\").replace(";", "\\;")
            .replace(",", "\\,").replace("\r\n", "\\n").replace("\n", "\\n").replace("\r", "\\n"))

def _ics_fold(line):
    out, cur = [], ""
    for ch in line:
        if len((cur + ch).encode("utf-8")) > 73:
            out.append(cur); cur = " " + ch
        else:
            cur += ch
    out.append(cur)
    return "\r\n".join(out)

_SPORT_ICON = {"calcio": "⚽", "basket": "🏀", "tennis": "🎾", "motori": "🏎️"}

def _ics_body(ts, teams, comp, lang="it", sport="calcio"):
    import datetime as _dt
    now = int(time.time())
    en = str(lang or "").lower().startswith("en")
    icon = _SPORT_ICON.get(str(sport or "calcio"), "⚽")
    fmt = lambda t: _dt.datetime.fromtimestamp(t, _dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    uid = hashlib.sha256(f"{ts}|{teams}".encode("utf-8")).hexdigest()[:24]
    desc = (comp + "\n" if comp else "") + ("Rainbow Service Shop events: " if en else "Eventi Rainbow Service Shop: ") + "https://t.me/RainbowServiceShopBot?startapp=dl_e_c-calendario"
    lines = ["BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//Rainbow Service Shop//Eventi//IT",
             "CALSCALE:GREGORIAN", "METHOD:PUBLISH", "BEGIN:VEVENT",
             f"UID:{uid}@rainbow-service-shop", f"DTSTAMP:{fmt(now)}",
             f"DTSTART:{fmt(ts)}", f"DTEND:{fmt(ts + 2 * 3600)}",
             "SUMMARY:" + _ics_escape(icon + " " + teams),
             "DESCRIPTION:" + _ics_escape(desc),
             "URL:https://t.me/RainbowServiceShopBot?startapp=dl_e_c-calendario",
             "BEGIN:VALARM", "TRIGGER:-PT15M", "ACTION:DISPLAY",
             "DESCRIPTION:" + _ics_escape(icon + " " + teams), "END:VALARM",
             "END:VEVENT", "END:VCALENDAR"]
    slug = re.sub(r"[^A-Za-z0-9]+", "-", teams).strip("-").lower()[:48] or "partita"
    return ("\r\n".join(_ics_fold(x) for x in lines) + "\r\n"), slug

@app.get("/api/event.ics")
def event_ics(ts: int = 0, teams: str = "", comp: str = "", lang: str = "it", sport: str = "calcio"):
    from fastapi.responses import Response as _Resp
    now = int(time.time())
    teams = " ".join(str(teams or "").split())[:120]
    comp = " ".join(str(comp or "").split())[:120]
    if not teams or ts < now - 86400 or ts > now + 366 * 86400:
        raise HTTPException(400, "Evento non valido")
    body, slug = _ics_body(ts, teams, comp, lang, sport)
    return _Resp(content=body.encode("utf-8"),
                 media_type="text/calendar; charset=utf-8",
                 headers={"Content-Disposition": f'inline; filename="{slug}.ics"',
                          "Cache-Control": "public, max-age=3600"})


# ev (Giacomo 2026-12-28): referral = UNA sola immagine bella con tutto
# dentro (testo, importo, QR personale e link scritto). Niente immagine
# + testo separati nella condivisione. QR generato sul server per il
# codice personale: inquadrandolo il referral viene riconosciuto.
# ez: font incorporato (subset DejaVu Sans, licenza libera) con glifo euro:
# sul server slim non ci sono font di sistema e il default Pillow mostrava
# un quadratino al posto di €. Bytes decompressi una sola volta in cache.
_FONT_B64 = {
    False: (
    "eNqNWglcVEfS7+r33gzIfUlco4AjYGKU6Ih4IZoYQwxGEhUVL4bbA1DQGETFGw1BVA4jIhIFQ5CwBF0X0LgqUUA0q2FJQtD1YL2N"
    "sq4bEeb1fNVvBsTE328/hp73uru6uqq6+l/Vbx4BQogNWUsEsuTdCe9MJA/gPUI8NmJrv3cDp0yd8HHAcqwXYd313anT3/Is8KvG"
    "ei3WsyePn+afHH4hixDPEELo9ilTvYYuYDZ/JQQ+wf6gsBjdkndT3wslRGjFekGULmEJUeOHePB+y6jFiZH7iz4cRYiE/F0PRkfo"
    "wj1nBUzBPj2W4dHYYLVP/QT5DcN6/+iYZZ8kBkxXYf0iztd3cVyYLsYrYikhYia22cfoPllCaoVTeD+Tyxuri4kgSI3zBeKXaklc"
    "wjJDMwnGutJPuO50XoVu05qF823G/Je4mHFicq390sjO69Mf9QHWs8wvY9WMUGL8w3HqGNaHEGv29Mf2D61nKZy6/6UoLVuEaWQg"
    "iSaWv+s3IyIB0Rq2Ewl110q7kWVf41X4iURSexTLQiUIZiKl4lps5HJ2Dg6MfCecjCOuriUqR+YIOeoYaDHKxP/ECzg+FYd4g7dQ"
    "Ss6ojpA8yZkUq3PIUpUvWUe15IzgQsqwFIiE+GJ/E9Ln0RYSjtdmWo4SOZMULNexZGPJxRKOhfNJx1KEJRXLOqRtxZLHeXQW0Y9k"
    "oBVTpERiK60mdVI2SVC9hldrUifmkDqVFusiqaNzeDFkS37YvhzbbyONHq8BJEFsMF6ldGxzJClii6FdaiblnKf6LpkgJRFfbNPj"
    "dQ7XhcuM1xplfmJ4gHoVi7dJEo6tEiPJUrwuFR+QpfQS8eL3kj2poiPJKTrS0CzuN96r60kVbxdvKvRVnE6YhPWBJE7QEB/sKxWP"
    "o71SSRBeR/N7UUtmSs5AaDmI/GqcHxIU3a2NOqOeoxVdUH4uE5dDkWWkoUaZC/ny+VHmcLQbX4NysQK0aF90ElL2YqFpf2x73q4i"
    "9AC6e5Hx2v2e4P6SE2RLxUW4J3GPcsRvUK4i2a7sB1c+JVlDTpI6cp78QJrINXKXPCCPyTNXR9derv1cSwwGhfIkqe2iuGOicOik"
    "MFw3fGHIMXxuyDCkGVIMaw1rDImGhGuzr824NuXq2T/slZf9OeFnIPEjSaQGnCAMlsI2KIaLcBeeURW1p640kEbRXbSBtgquwnwh"
    "XqgS2kRz0UUcJr4rzhYzJXPJXZojfSYdkc5L11WvqN5U+aqmqmJVa1S5qiOqO2oLtb86UX1UXae+b0bMXM38zILMYsySzbaZ5Zsd"
    "Nas2azC3MB9tHmW+y7zO/G6PAT0m9ZjTY0WPHT3yevzQ4z8WLhZTLJIt8iyaLNot+1oOtZxiGWe5zbLQ8ifLm1bOVu9aTbfSWcVY"
    "JVptstphtdeqyOqI1Umr81Y/Wd2wemxlsLa07mM9zHqtda71V9ZnrK9bP7KxsOltM8BmpM0kmxk2UTbrbL62qbVptGm1fdV2uO0E"
    "26nKqkWybDFSKsBVQwR1sHOzc3ezc4sUiT5B6K2/ybLV1m2P43GvUfDm5FIjUpoT4q510thp7QSNAN719fWO+50YkxrlpWwPRCDZ"
    "GaGY3lVokSvYaZCvxg7iimn/YqRqpAN5Qbo8BFBn6QTSuSCdm+BmAW4OWsHNyU0pGgeleLspRXRmV6aB+4Ro6L8gPwpGsC8+grFs"
    "T3R+FGuO+iKanYGQaewELIgUNrFyIYXpYB/T5bDy3SwU8njZDR/kwD7up8WsQYxRORI3MoB44cwaYTB4evcFZ7vB4D1suI+31gkr"
    "Ttho1xecHFVqwc4arz2d7cZivwc9Eg4LflgYeSnuSt0v58Pnlk6d+uc5LT+2/Bi+bOXS68nrklgDDKKDBh0ZNx6gtn9J9oHj1vfv"
    "iC69//z6YJFN1xzJ/araBvdJjtXCmUEhjWyKXWzwzGjE7aWGFvVrUiuxIM5EQzyJFmXrp8KJtUOH47yeQ3uiMJp+Hihj93Z3LWgc"
    "uvVJl2aEhc2YHhY2Pa/q2N78qmP6XUFhoTNmhIULQ/L1wfkueceP7dtXWUV3ZG5cn5W1fkNW8uVjx5qbjx1vprqs9RszMzeuy05+"
    "9h+VVfOxb39pPl51GddqnaFFYiibOXkTpVLMgbP7mMNY8NGqqBo0ntag6Ue4/RQraof25CbUKILC49nT/5E//+B7LAn0o99SVVlG"
    "zwVnfXr0vzb8m32/efObQ/9ZMbVw+oy8CQs2jBY0H34xc+dpv3E0XW6bVR+/kbE1rCVj1gxw+Gnt9TC/1WP2n+nf/6jXkLiZ2ige"
    "pdDfIE7xN8Xb0NOMbsb7ythjmqSyJ1ZYUVEnR3tnjQf1HmbvQ5M2r9+wKT87K3OXyv4WG3v7Nht98z6cvXYVvnvARxbgyDjjSAdt"
    "T3snR6rWDLf3HkYLcFBWdv6mDRtU9g/YmKvX2Kj7N+HM7dtwmo/zpZOEarSUHVasQO2OEkmeg8BHwh3jLlSz3RA1ipXFs7JREMV2"
    "j4LAeAgUr56uDq1nKZBYH1p9OqweEllKPfJqwsjZLInoEagZ7gm+l7zd7IRSOkhuKJIb6CBJlBuK+U0xHcRnzzPYQzVhPAvw0Trh"
    "/mltKFj3ESthJ2Ec7w+HqzSZbuC2ckCG4bS3fJNuKMCeZuwuxZGCMlLT3NDAmJIDGN6i5SbroqdRs2K5DQ38LAa9IsXQIqabPBZ9"
    "ldrZ2muH2tvZUs+hxM6WoD/gN03N3bsX//fu7QBz9rSjgz0FcymQXWDnsVxAploYBtp8lsA2sxSWAGmQCCshDee+jhErGOfugTK5"
    "2Une7lpuBQaT0IoR52CSvqBYTPCv8G9vLEbqbKSehNK8igiFZN7DiY+yYdEH1d5jQTtU5JtZRWArPaUPwHm0uslfbp7f8MnKf8y8"
    "A47vzO7FnhQXF6+AHaNidr23Ivutt88PGXrn9JzCJX3YfeSfi9omIP8BPLfCHSC69fPguGHchgPB23jzwnSC344D7CK7M69m4bTa"
    "mBM1lYWlR7PyDnw+9UR8Qt2sW2C5TXB3+W77lcfu7tVDhmanb8w6uGJJQlJ/jyOurpfKVx3isBuOehWgFSj3RXMESq0dB2DuC4KK"
    "UWDerLGxTp4nuetbhAt6bRHLh5Bqoze0iOE4so9xte24VMQJka+74FzeK0IvOf+NmW+0Q3/2D/ZoXnV08MlFX5879/WHX0yTGovZ"
    "Thsb9vDev9l/XV3rh7x5NDf3aH8PlCcd+Wcr69//RawCZetToXNCjSv3BLehPWnBln37tmAB84A9AbUNNqPLF10HibXeYDJ7CIHQ"
    "O2CPMLpq/xfHjn2xv4omVvT3YI/Zoxlz2aP7t9g9xTdCobAv1w4zEDEatVMp2oEG3IqEk/KNBmCyVmoMal8nDUSvTUUZUxUZNQra"
    "d0dOjlT9tQp2qpUV1fTrj9jl0EmApqGp2wsLt28/WMgK1+8ghn9eZTvW7TzAnj59yp4W+O/YsD4jY/2GHfRMTkpKzp7NKTlBruVr"
    "D1+8eHhtuWu/s+lNd+40pZ8F3bL165dhIUYkFVNQnle4zXyUVbB3MGEn0Rrt1M8DOudHYa8H5L6PlhpVvvga6wDbGyCAHfuG3QzI"
    "hbEma7qgnRBt7IPmgM39W9BT2Uv72Oy+dFenLfnceGaCalFjjMw+ShR30rQ2NPC9LmoYj8kcPxQKc457CoWCIg0cR5BGburCkiYy"
    "T2oWD3L7m1Mn8AapuaNNNGtnEhVa2Q6WcRQuHYRLyLUJQqRmYb8pz0BP5J8miXLSdibsL2otfpGfgzdwhgqJqBJajzKvg8zrKMRw"
    "LTIwiJehBQVuQZ6LOGhw0fzgxc3OF9UGI5UagxWk1Nef+duI4OCR2g2LpxzWzTsVVXHVP3iml6eZSsUY7MiJWB80y3vekFmxE98+"
    "PnLE6X0BW4OCvLx7OY0ZxmdMYbnqpdJ+9KEAVLybdwBfOA9TuPPWGhMET4/+XApjuOkp8jjprOKu5WkMPcPR5URn9DdbgvptW5WU"
    "tn1lYjp1G7MnquSnnw9F5Y5O31noNy6aNZYl3QjZ+01CzAJw3LvuWXTwatb0eSWrWLt285Y16+Cjb/8Bi5Len8JOszu0V/qBgm2f"
    "FRYw/8nvPautbX8/YIPs2vPqN4uOB25IHT8ukv3l1D52b2F0zIwP43RRG1avhve+PQqTVienlOaH3kpiz9hFTOyJLUacaAVreihY"
    "wyFfwDyMHmcPqTtLuklH/rBFnr+lUbKWewml7QMhma3DlajDvfgAx5lh3HNVopXRRF037m7dt5kbZMCEA3v3HmDHYWDmjh2ZzIKK"
    "t9vXrsoqZK0d8h1aJ19JSf1sE41kY+Pily45ePKbrfsdXes/r/2Fe14CZiOe6AG9sMKRxoQuw32crLsqPSXPyNvrDYS1gi2Q9bcj"
    "F/66kX3NVsJmmLr5Vym0cf48VsN+Zk2sZt78Bn9/2AdREA373kXdURupzKQN6mLale5uyvU1gIwn6Jwu7DqrZ2/huHLIZtEskOkk"
    "r44V8AoMhjfA+SDbxdZi5pKN8nLrpCI/CxMOm0qdUCb/idbII2mbfiyH2YnFckuxiV6D9Obd6DV1QrC8hAbKZec4qX+x7GOyBEc3"
    "RHh3JTdARzMZQHTubhqxmh2l9svZrXy2ny2HVJi3E9RxS/Sp7CH7FRzAflFRI+w4KCdPnQ67IQZiYbf/xJ/mh7Dv2SX2A/venRjl"
    "kkab9MBQjBmNktzXnaP/PHdO7oeCybk0vH0g18lEDxnG3AHpkQ4p2nleZshmkUqPkZOtyhQ9685daJnstzkWyTLY4yfF2adNsy40"
    "ZgFIC27cLZVJ80CUewt/Yr/JWj71VrpC9te30L/LQ0w25KMko6xo7XP0J/185IzJgrFf5YL9ltzGyJJnjhrOFwbBakiGQWdYcj1L"
    "/k5q1JsJbe0DJRc9nmXbr3faQdu5PugfdopAYEuzv2Ot8kIc0+EiXm8fKF7vcOH4wVep6XmexJdEq2RInsblUb4Fz8tMBuHyZQBm"
    "uAyj4BO2hZ1lZ3haKAWwCnaT3WIV4A9/gt7gX8BmszwO8VCAARFDIjH6rZim+K2D4rddWw9TEXEgyggZLC0nJ42NgNoOPk0HOyd5"
    "yX/fmbJ558GW5is35CIuLWszSdvnRWkdjFn+c5npCzL7QY8nV9w0tkaRYTRX4dIfJW//O7vyiFIoBB2XW9FDz7aZ5Jcw30DpX1Vy"
    "LGcHfjYbqJwhXTl8dOkkpI1PGnuh6W+TUj+5fA5qgeg3yFvZzqysnfR4z+1rWDQkZ4fKW6XGH39Oq6JT5IcpGzZswpXjGet+1M3T"
    "hBxKgHV5STrnBZ3JgeifcH5+4eEVB1fe+IldYbcXPlqb9CD+6+MpOUk3zoHzfxf8IhWc8Rm+9uOwCJdeA5uONl170+viOxO3rIld"
    "5fLKoJOHzv7Lg3t8O64NPxVjBBRMqbxKfCQ/rJcf4n5ub5SU80o5esprSGWneK0x0qB/Ge1dXl9afbq0nl1Fc95kV9Ezl2NgbhVS"
    "9XPYZfYjvA48DevCcIyjiN/mCOF0kny2AZrglx/kGvRNZ/GusgvJBELUB017gBNyWo05aCacx7Ub2cK/LrCtDBf0NB7wO+zFh7zg"
    "XrBtb1XOOt3xQBnPR8O6JkiA5U3MFSM/m8Nm/UKdTAd/rb6NJsmbBO5YBj1a5LbirURQpkabiE2QB3ua5NZ6HJFDI/WPER1r+Fxz"
    "cC6XLkwEnuCDW4KYpQ8Uajp8hTJ9lNSY0xFXnCPuMJ37ZuIZ35hv8CzGrQyKWlsZNqY/06f/7mSDng3FytGGn2xUGdhbo5z/HI3P"
    "MNwwtmu8aRyb+eiRyrHtn+kqMZ1nLEIRns8US5tUF45Tlzrmz/zrKAorN0AqW66czAwPWB/RkZUo5yiUXXTs+JmVpHMuxWIr3aqK"
    "5D2cBcTBn3azKlUk+xQ+5rsiCX12kJiE+OfeLX/1BR8UqSv/cHsh96Enrpasi9tdWVHhd3xLSb3cAfTLXSFHp0WcCP5PK9VGJoUm"
    "NB15LUBeVxypO7X/25P2yamDBxd7eur5fFU4XwFqbqHsws4sFKcEJZ3HbY9zenKjCje/3LnzS17kbaO+STpPDIbzSd+MqqykXvW3"
    "b9djoR+F69hx1oaf47rwIuQK/DmHcBv16dV9D2pN0bufKXoLtz/YG3j47NnDgXs/mFw4V0b3HgSq6ftF75KBA1suXGgZOLC4f3+U"
    "yBrsYZSGy418xWCcwVaRmwcnxTxUwa+e3dM2YX9FxahvVtUbiKF+1TdyDWpQVIRaCEfpvGcPisJ1MAHM8DNBx5xMipj4J6PcjqS3"
    "soYKVDxPOdA0akUbtZisL7e88NeFNaFhFxexJ6wGXtPfAHUFLdySU2lN5wWfqBk2rPT1N2AE9MDQ+za78t2uI6V53CfxhELbUAeO"
    "307Iqw8YsULjreWrTNvKwiaDF7tUWVZW+q3KcXdgdFi63ku4lP7BMeWsuJQFicEoo4VySu22ds629Dm++YLJMPbGvFXYX5iVWViY"
    "mVVYwVi7ruTDD/M++suRkeWrvtfrv19VPrKC+tZevlxbc/nyfXaD3e3T9/Abr3/7t9lhoYgQAogwKjRMial4yBDDTdKj0Mbp7fiz"
    "QsUrxfCKVauySior3zq8/NRZWiDPoXn78k4UyCkqRzkvIvwR14D/1pKocjSdFXiGgRn+qQr8E0M68lWOdwk1NLMghcaC2BhxsjN/"
    "MNIe+MvEIQsClAGf/XgyV7dbNeCuSbpcHGXKIzhaoZRVldT9vlxKF7XKNZUqR/0CaJGfyCVUI1/BMc+lUWRBOVSOzx6YdFX3QUv3"
    "w4rxvNFd4+eqOxlVf+2dk+v/fKIyfnn6wcr4FWkHKyv9yhJXHhK2rvr4vze4Ib7I5Yagefv3/O2AnCKGlEaFruqyKc7zB5s6/Q+b"
    "IgtuUqPfLld8wvn3TxS7PaVJyCw5lJVRUpLRCvbsYeu/2SOwE67erqu7fae25m4uq2UP2K/oyiPRYx1hBMcJ9LUC5KvsN/cukUwA"
    "8QJwJFRWPscHOqITNYrkUlWP4m4IAfc7t9sLvvzqS05dpm3NT10a8OrcwTTh+b4eVVHRhUNyabdNHV787DejZYVJyJ/n+EYYem5W"
    "Z2GSy3tv5H6Jcldtchj8qnDE3q7+hFyORo0MkyQcHYcoVoOjX5JJ8Aexv88k+AlRSP2gKHjr1tBMv+8Kn/4cXL048qxu/WcRh8Yd"
    "+vza95FHRL/SAQOmTRv3npv167u35h7VaE54e8/68P1Ad5v+WevzSvrirD5omMdSntEbODQ49hzNgcLDm0OEHayAJLbp/YRvv23c"
    "n5Ii5bHT6XL+1g9y9v1AQ9JhLLdqKXrDTMWfHPkz/25JhimaQCn3qK8rKt7+ZvmpWvg7VNGDsm7fvhMFNKkjvyQyrFUoMsZ+RMMQ"
    "5bRuTBx8q2EezKtmc9rFEP00oaQjn/tvEObZ3kin5Bi9gf+DxgI0QRW3bjbdulnBmpv+/bgJR2QLC3npyBey9Qv5yNE4QyKOtODP"
    "FzRKgMWJxHC2CIqbWBWraoLDLL4JXoPXxBD5qnwKKpg/nUR7sqXA46ov+g+XEDFCsgYjQviBkuXQjA8yV2UsDpimdWOjjWJH167M"
    "8d88TfxAnyksxtEz0TuacfQL+cZSYaEcQI/oV9MjcoQYUqRvzigS3AkAYeWiM+IEJmASXw5f6HwiiHfDR5uwXDn/9uGuLDqPffbV"
    "4m2+vumLvno2dkJa0OzYuOCgtBPbM6882rUsPSGr9UpG+sy0tr3bevXeltuWNhPnEFkfKFX16XrOXVqs6tPGs6ffzW+a1GcwdEnR"
    "k0/6XIqBOGDiZ9OD4+KCp3820e/Zl4u3jR27bfGXz/xOBKW35W7r3Wvb3rZtM9IzrrRmJaQv2/XoSibPdqBBahaGKKcCJVR7evBP"
    "V9bh3JN/cHapecFhXexOC0lts2fezJJQXsvoIZlZ75kX9JUwpHzKhNEiFaSxk6eWT3lnjHIbgDokiA+Fj4x5kPKkObWGVe3GNGiL"
    "wWDMadWL7D043tqqSYp4HJZju3KyVto9TO15L23fbGpHn4Iqpf11I73gpbQrJzSl/U1ju+SptCv5uNI+3MT/odKu5GSqSGx/C9tV"
    "ZPxHiG3GDEFpnahQjyep5GXtIcZ2A09sD6oibT3JeANa1V5FYrrolyv0gUbuCbxV2blKa5CxNakrXuJ+FvgvrTxGOWCQmsNjJTYq"
    "T/zvCrk0seuJvzBCX0sTtxt71N171CPaTD3lAoOfjGdnUJ7/gcgf/0mNn7NT4Mf9TQuXhE2im/LLhIJtRtQD7ddrVh0qWb26hLav"
    "OnRo1eqSEmOmbfydYEgXVqrd1G7GH9Xw5nki1Y8IGh/tMJ7ReuONPUd4MX32V5F7z7nS8T7yLQpA4cQI9qnrub2RX82eVRnyK6sf"
    "0OCTCnDaJ3cADH8QWimFNi4Irj2W9MpgjevgV5KOnQtewJ/v9AMhydnLVePlnAQA/d7lpwRZLwSqdypaaLxtHewdtESgdpBQnV91"
    "MJ/pg5Nl/T1hF9ygb4Ig/4dtlh/qfzWOgwT11s6soKy6Wr31twTj702OyHGrwtGJM9RQZOgNCckZ9fkXt+ert97TF7IZzJFFwDvw"
    "kHoIQ++R30nibStQ0No72Ns50bTkYKbPP1iVzwVxoPaQSK2ZLF9kffUL7hGgacq4rXztOSa8KQQqopin/U4WrRMyFTScKU2rzt9+"
    "Mb8+I5kLc0FuZvbsGOyBB/CVMPu5LDHK6mt4kEF70HymkfXmS6v/X9pLndEJz4FX5BD11qcfVJsv/z1v5XkVTWMaitqZlVb/xk9l"
    "Jo1WGlHAToPSVqtX/ra+i/tKo1fywdgnh8AV7M5BuegB+Z40E3lbKXIP88FDkZNbP7XKSZhbFZdYBQ7sdsSEkfI99fKrO/LKImfs"
    "5r8h4Gxz1ZvJKzgGwasXDrT19HD39Na6+gzvhdPYqlU0c9TrEVWx77MOX18QJsdWRQygp1x9M9jb8h1qCX+dP16EY++EwWFqKd9h"
    "/p+P4bIwR5RlsyKLnSOiIhfFE6O0MHfkhAjoxX6tSIpTb27LzAmKLMtLv64OJ4oGT1CazxTd+fFqblWV/MT8c0XOe9hj1M1uGIIu"
    "qo+A62RHDyA/dhscqhLjULXVu2cgvx1X21KN/PSKFFw7RGpFH+eeblontahWKbr6DBcWjxmA2k0GwdeXdbyP2r1OT7mN+Rwq6Cvy"
    "EzY57J1jII6fz96Tn9BX4NsMXy4NrsRck3aYQKhVijg+w73pgaq4pAr2K/RCS6N6udfT0dJBOQRkRHfWKv1mXFdBw3wq/7Vb+o21"
    "YVW2xL5UU5+DRpBrvtt9i/eBWefbGyrTGyb4Z/iZv2/10j/K36hCpDS+hWLZ1crr87HoCI/ssWST0s9LD8wtMa+aMDFgmvIOFVHw"
    "t+udLOzfSTKJo9K/UhevCyUbdfExsWRjaLxuAdkYpotNwO/oiHj8ToxfTDZGRcThfVR8xCKyMVoXizTREaHYskgXqyMbF+viXPn3"
    "MuQQo1sWTTbGLuItcVG6GLIxfnksUi6LjI3C72jO/3cSdZeLvyUTSMZYEvUVRcn1GPFCCH9Hw/jWVsiLpumsQ7Tpfvr/fmUGrJHv"
    "x/+Pd2uCjbTKunTed+PxQntwt3r883s6gpAOBAAypmvoAFybwXgKpBh755HNpJT8iGf9N2ExfIo2UGNm1gOpx5I5ZC72A9L1JeOM"
    "FlO8ZTnnwWGHLENeAxRMTODnYvNsQrrRfdJFt6KL7uOX0CV10a3soktU6Ja+QLdGoYvE79UK3RqkW/UHOomsU+i4DdYrdHyfr1Xu"
    "Pn2hLVkZu6HbWIoa41hld8zlvWbcK55z3vQSzhtfwnnDSzj35WMl/kZXX96Ld9CtdxzvFbEd7/Ab7+D/AMCicqs="
    ),
    True: (
    "eNqFOglYVVW3e+0zgMh0GTNFuF4Q0ecEAmqR/oqAimjmLCKgXCYZZNAQEFFL09CMNDQrJDJSUkQqIzQVLc3I34wMyZB4/lqimc8U"
    "4d5939rnXAh7fd87h32Gvfdae+01r3MhQAixJeuIQKJDg6eEkHYIIET3GvYOCp0184XgVeHZ+F6D7x6hL8yd5F0+oR7fv8f3XTNf"
    "GOmbPMRhICGQgO/zlqXEpIdunRpLiPAGvpfHx2SmEws8iW4jvlvHr8jRHwf7dEIkT0IGjk2Ii1k+JCn8WRxrxxaQgB22hy1uID4c"
    "J54JKVkvzssLeAffT2L7bkXaspifHf6DQ+JYDpMS82I6+Vi4gGNhnL7UmJQ4IuMT0UXiRU5Py8wyNZNF+L6cjxO+Vxp17Iep+m+X"
    "2j37J3G35JPJ9c5L47rvjzIMh+wa+sTjXEtCiXognEUKcyPEXvso47GvXYOCqfeRpfRkCxFkGHmRWP9t3JKIBMSdtI5IuHc/aTei"
    "HKjehStETx2QrL6WgiCLlIrrsJPT2Q08Sz9lOdLu4VEpOzEn2GORAm0qTfwQGxD+PILsB3dxGKmXa8hWaQcptRTJJLmT5NJMUi9U"
    "kCps5eJI4oPjTYIVSRFmkzS8X6LIeZwfi+0mtjJsr2CLxPYOtgLzez62JMGP3MBWyHF0N7GcFCEXN8mjiZXcj9RJLUQvl+N9tdrk"
    "HfheTepoJ2+mItkP+3GexUMcw34Z6ZeuqXfZB8fqSbGUjbgKsA9xWl4mQfIw4i1dMLVLDSSS74XTjPetuP5FkfOAkChJTxZItaRS"
    "PKHcI6UUskDIRTj+XE0q6QneTHXSbPXZch45wPulAhWOzxPuI3w97vMy6Y9jpVIgcbdYTsIkH+KOz/3ECo4LCG0Hkd+V/RNI4XR2"
    "7xf36aLsBelXaEpRG67dqKyFePn6SHMq8i0VZVAouYG3tMPURIgxxVCtiJVLn2uBE15BuYvkNUWHPfh2yVpykpwn35DvSBO5Tn5F"
    "+7lPHns4efTzGORRaTIpM0+Scz0zbplnOHbPMLWa9pn2mEpMxaYi0ybTOtNaU44p8/ri6/Ovz2z58v/o9z8dzniOIJOQloswAJIh"
    "B3bBUWiC+1SgGupOh9MldBUtoy2UCSOFVGG98I1oJbqLgWK4uFTMFA9KWmmCtEoqly5Jt2UqB8iz5Ch5tVwsl8v18k8W1hajLfQW"
    "JRY/WrRb2ll6WoZYxlsWWL5pecDyM8tvLH+x/N3S1Gd8n+Q+JX3O9zFYuVlFWW2y2mv1mVWjVVtft75T+mb2Le/b2PdPaz/redbr"
    "rHda11hftv4fm742QTbTbfJtPrKpszln873NdZt2mw5b0dbedoDtENsxthNtw20X2SbYrrLdZFtly+xs7AagNPRsl6iXylEa6M0c"
    "NVqNl1aj1YvEkCn0N9xguyxsO+5noP5ScEfhbZIa0dL7oJFqNYJWwOlacIcEP8b8IIGVSI3GehYFZcZv2F7EXS8cEBIQQsENGp1y"
    "Cgl3LtzBiY10GG9cI7aiS/ORTpD+BNcAQevoJ2idtUrTOSrNX6s0wE5hezRYxlyLAWf2yRQYwKqir0WzjuiWaPYrhIWwGzA7Gmax"
    "jhCwlE6wAihkBY3s7hVWCAW8XQGHRig0HmB3kapSdlmSZSeiI0PJaFxZJ4wAb81AcNV4jwD/MQETwM8Z35x5r+tAcHaSLQSNLd5d"
    "HDXP4YTBQv8yyP8tLfN2jvb383+2Qdnyc3H458EaHjwqC50bcW/+/FnsMgyXRviA/MwEEQLloTUfHj3f52ab5aD+bOhIibXKQz7/"
    "9NhZW2ESSOIU/2cmsyPsN5g0KXgyui8yydRmUS/dI32JK3LHm/ghlYNkJMDPNwDX9/Z1QaJ0gwYjsaADP22vd9de82S/0IgZYWHh"
    "M0Jrf/ihtvbKFaPXNeH9n7uKahsba3kLi4gIC5sRQRNyMzJzczMzcit+PH68ufl4XZPhsmzTdPz41avHjzdV5GVk5udnZuShzHJN"
    "bXI5UjaYjCKkDzwHgVqZWoDW2xZ0HgTXD1RY6Ofr4qoZATqFGEHhHZIUKLjDbv9ACQLt0paBF1sQm3hrPXvMPt9eNnQIu7z4bHJU"
    "xawZc0e/+a9JB1ZPzvIVWthzIYdSP2H/ncxOpIQEg3Pz661J/knj3zvj5sZ+GzXimYBB89nlkatDM8t8fNDGUfOgStE8Re+gyqxx"
    "PLpUsfuCKDsQG67Fg6n/GAdOurOTgyCyK7tfLy4Bn3XrCtj9R4AcgFN/3mHPXLvGxiNkObtPO1RIxwAH/zHUW+vi4OxELcrX4QE+"
    "JcWv72b378KX167B2Tt/sgnNzWzyI76mDx0nysgtDb7YgIUX0iR5D4dASeOn8RJl9glMC2dHD7DqcIhQLgdghnjqo0NFx1gFLDhW"
    "dOijok9gAav4BHGhN5WaJRF1AveGNoK40DY0wiVqZXx41/iQWkmi8UG78QG1bqfWfPUUdo2Ogw08RjviRJ3jJUh41LgcNrCLbCtk"
    "44w0qKNttIXzC2do02iW8VXawq5x6EtoohzaPHaJGzqC5iuR2jSJtpv57Ac6avuz8Y9rUuPjFNSQWFObNNKsuwTsB6MOaOy59MGe"
    "aD2IRrkKhxLz8pKS8nKT0FJPsqusiZ2EieANg2EiRqOnbtxgt9iNW7fgKVbEUqAYMiELilkKrn0T+SDi2lYKXZLiuDTaezCHvQeL"
    "IRXmdLWDlXA2DOSwLn/2ECHKMKK2IEVPKf5LqwHFiJEuCzRnPw+RGziNoDu66ql2akhR9qIf1qxna8AafNZ+Df3RtfSH1klrgxPX"
    "zQiHsGHD2y+vuXyEc+EVU5t4F/EO4dkPqrioHTSY+xHV+IaBv/rwxEJC7Ztvs0pWm3lz5YrG+N3vffDenrId27asXXIiKuP6CjRm"
    "7RbBy/vUzp9venmBT0Bg0jJ9YsfiJfOihvrA0x4eX5zc8AHyOFLJuhrxyYZbIbpHVCgd54OG3meLYP9EqGxsZG8Yk8QS43bhkGE2"
    "+5XdA3uYxul+ByVEEdpNlawzp404O5EnyOdUNwnHjav+a+Eo0MAo9jG7WvA4d01zzKv79r36Qt0KqZHduGltw35/cJ/dHe0LI0NC"
    "XsletXnYcKSqAFfQSXdRBzyf9FygOgULXNJXWVJVCF8XeiMOD31cHKxaWjGr8qT9pD2Lb0A/9iXrYNfYKciGKfGnaesG80EbWPvw"
    "YV/UjR7NHjTdYy3wCiRCBnzgocgF5X0X9yfz/TmDFrSviHHGWvYK9TaOlhqbukSxlmcj+Uilg6KpOjLySTq9uBfz1Kq6ocrWwxP9"
    "mmP3BNwEPb8iK2tFckYGy9u8BZ5GJtnB01s3l7yFyvwzEn3lrfvLIhfFxi6KXEb3rkpNzc5OTcsu8DlQcPzLsycKDvgMPf7az21t"
    "P792HOYujI5euHBpNHIuCWmyRc49xTkXqEojEH3rIPSt3dwaNBi6aUCCGyIrZlee1ATvWXSD3YRxYAGeMJFtYbWJJ6EgTo8s1eu1"
    "4DQMueXrC32v/gGD2CpWwraxhe707oYN6zduXL9hA4/HWKfQCDHanBMoZqXR3oBE9iZvYjTLZ/u5/VNSiJ6Fz1RyAtW3mOd2oH/h"
    "AGYfI9oiAPddQVKz+BWXSB/qDP4gNRueFc50MokKDayGfdIJF9vhImJuwsyxWWjupsFZOZskyqd2MqH59k93nsTn6A8coTJFOCs0"
    "dLLR7Wx0J9d0SopQE9xRwm5Ey21fie1PGL8vF7AdYICSkH56lr05KWniOP/oec/X6XPOLXkAJCJqYvBQlQPQMXp2Qez4MZEjQmZO"
    "ngTjhw756ovYtxaOe2768FOY+OB6m9heizSpFDVqBq7XS1eAi3CwOTD6+6lphPdgT06HEoRcXUQuaVdZ1A3y9FbDU4An0scTEJS5"
    "TpiQuGhhUvKiBYmwZ+BLCyuv/Hhw4UsDL+VtG//MUta2P+v7RW+8nxy3HITitYaFyfmsqeQzdmzdupc3r10LM2uuQ2ru9Bmsll3x"
    "pv1zt21fk1NUxBaFznx87lznrNANxumO599efnjqmo1Bz8Sy8x/vZF3LY+OjZpXFxG/Iz4epxzFQ5edtPrgv9sZa9gf7nu8V/a/s"
    "jVZmwZ+4CwLlFMQQ4/6lLJ/6wAXqw/KNFbD7G7Bn96TGzmHUi87mlleH/usVhLXEyMhN1uwwNY7dD6o/9cFAp3pNh8VRUYsbf8nK"
    "zsr+hYblbWY/sR+MhXQSBIKrXiieFTHjeXbGmBm7LCaG5dB+nqeLfvxeaqy7mLIbtUWPNhWJWtCPEC8lTVFdjpqgcOZzzkuRSf/J"
    "Z1tZONRAdv5/kpL/nflte/u3mf9Onh04FvZBHOhh39hAdmFqMOu4dZN1BE/lXMCdyOOUnfBopzELHJBsVzVHkHEXNGhL++OOO8Y/"
    "saCYAzNWJ+r1iS+yKjyTxGrDyt9afr4FupisONbxwYfsUVxWDPdiiFlsRcx9/7JFftaJdsYMGm/cTcu7mtEHX2O/YTugxmwOcwFh"
    "+vSG6YFgBd3zjZuImS+dinUQL9Q7M1/EJ/nCw4rU+Rr7+n2FOXWwfidocvIf5f3n8b1rz8b73KYL0kJCFAYlwjucQaEhzPT7Hcbs"
    "7GEQUJUq6eE/7AQK6VieqBvPccqMX9FxqCE5Km0IQ4PUDMNRncvndPJMzlTE9MqYio8bh8J3PucSa4h49sVcnFmHEa8ddC+vN2OT"
    "V/bkDKDFkAkqAcPgC+NooR8baDykENFCtcYgw10abqzpJQOpm3IOovC9K6KH4xZc/tZ8Rh81vdApuH9DUc+DX9kbrOIBq2DFUqOh"
    "VXDvHCYGG5oFr6460oszirxAKas46CHqDilstrFVgcL6GKGIQamiUWayvie7MkuJ56RCd2qFV0Ffdfp01ZHTp49AApQwTNzYbhYP"
    "u8UmZmi/zQwg3saKH1zZcraT7WLLYS8kYb27V9VnxTKtiCOniVufiPzV9qh2HS0ANxiN7r2N8TqrMX3NmnRk3G+3jcZO8QRbmrJ8"
    "+QqFUtaoUGqHFQyRdD3kOfFyQaHcxUz59oFsO9PDbohHInZe+RqGsx2srer0iRrcQn8ogRWcONzGDgN7I5JVySJu455J3YXZBoli"
    "gwP+8iX9qFbTE79dsZxEpaYtOYmJOWWsgIZjqum4/bWZ+RMvMf0ngSujhAmL4vULWCF7aEQD+vKHN04MdygoZAsgM302l1Qx2spw"
    "3I03t/Luwsa9O+3z9NYo/htXHglq6uArihdyf0vYsnFhdvnj71gzu7yN/bJ9O/TNW/vy4s07r18ED7DNBVHaz84Ejg2f9ezkp7S+"
    "39Q9+iPAH6aEz5gTERI+UDvqu+qWe158fdRcKUnxtj02ZCVFMw0rYPbcqrsixGpFo5DOepynUeapEUijNbMetTfnlS05aCenMRR8"
    "zk6jdhV+9u67nwkFhkJWz76GAAgyr6b4dtms1aC1gg3wKmyFDcYrzB/Vv1qMQGMEgtMti3vpvzIZL0GwEigQzNsJ3lNZKQvGwPGA"
    "BSNsvRjEGyp1WtcOxIE8lalqzyoG9U8wUJmlsfcw6UjBJ1t4HUIhBN6gnUYZGKO0kzYzd2hFj8C/+bUoGkAEs3FrnOB9tMA5sN/4"
    "lWLZ7dTJUGrcSnndw/Pnld1258yt1h+0meJNQ4swtvO2oDWgUf5qCGTXfhXOd9eObrJTd07Cy68qmoLpVj9jsezU2lna+reqSMKy"
    "iNoa71+jdifk4se8btmqVJEKDuCFGzbaYSzGHPcmorrfKkXjTshFoUK6oXK+D+jwD4RGav8H07P4+xQlbbyM1nGZDlfWY24iYc1K"
    "Feas9ecugjWfOIEjUeJdWizr+QhHATnw9Bm2XdazzfAit80FWLmcFXNRzl698t4g8EKqzJmKp9bvidqFlqWvXPx83BaeCIXVFB5q"
    "wmx30OWXt2V+OTfzVhaMxPq2I3xa8IwdKT6bjIX79UsulJ09NmDuzBEjQDPA7Xe+aiXqZhRyoC+3U69eKayglAOopLiyN2evQDJz"
    "cjIzc3Nzp9VkXwQr9vBids00tgf0NytKSys+fPfdD2lj7BL2KTPi+emS2DJEi/vm+/LHffXrbaVKFOsV90X/qcUzd33wwa45b06c"
    "89F8jBkH0FGPXHBQDGI/+Y46/Pbbh31Hs2Z3d0wunPEMdOcVF8/LcRF7xcdw81MYxVFiSif03sx+XilPq86+yB6C1cWso2V8Lxk5"
    "OUIdXfC4vWxZJEwFAc+pSwzn+W54U2UiWSHtTtxfojzV1P8vwj2IpMpDsjJ8brP31ZV38gvQ+v/NDsN0DLSWEMReWx2dsN6e+unX"
    "rp0czNpHjcbE2BUcYDw7XazPz05VbU0own048jUQmxuo3gRDKM9OhaIvw58FX/Yt21Nd/c0PstPtwOAIEzGUCtGYCn96mHOChUi2"
    "Yg7yYYiaTymliZLXatXqpLuIFHoVVMJ+5EgDewDWDdnV05BDB1ld4pllUTWLq8rb0/JezEzPyzsRGwmTO7vgX5HL9hs07D5r89CC"
    "a4D/nnJBLt+1593ynbvKuZQr0b4ccA9KxqX112Amrcpa2QnXJRfJgZXY2DuHjUhfx7Xm+U9ST5+nB4zz0mB3cerTOu+PdhubZCdj"
    "ReySu4pm4oVjfKLyqQQ9h2V7xOiuUtmJ/YSTTHUsRJnZF+Oa4mFlc51vhvix4chz+nAzVE3rnduRm2SCoCrVOQj5ZA6CIBh9S41Y"
    "T7EINp3tkZ0MR+AtVOsyuMyGq3Bm2hTKFKpkp8ftnBMHMPuoQZ3hVqzs21lhQLfhajWqUmrMVT7qfm3w5+mnvmYlACER+jTKSibO"
    "jk/H14RJB+OzqoX9CSl324zzaJjNgKdXJ1e8a7xKw2qTP3zb2CRGly+NTu/mPq75j9x3/n+4/9aObu4jPs58Ve+9EZ85o+mlMr0y"
    "GnpqdX7+6uy8vGzk2hQMXS1YYn8GoULuwX37DvIGhJ1j7Xieg7HghOdYLlc2T4pC3IrVevUQaHY1jr0Wow6c0l7eppx/EEXLLTPW"
    "yFblvXyNEMjdj2K0ijXMU6xB8Wm9qXfs5R64ZWhpLfqADMSY0+MbVEsoEVZ3uwHjsB7vEIpG8Pihym+hHffAvyH+ndGuQvvIJSO3"
    "7OS0Tzma7zB0iDDSxfnI+0aDGH0sNU6QED4JfWIswv8tcxFd/v7BSs1ceIUqumb+sFS/bHrMBHA8wTpYZ9qd/OTWrMSkqSkTfj/5"
    "wLDsKrrKe6NG+fkPG9G3j6704NEanQ7sx4wZP27USBvLgWXvV1fyH1G5JxPKpXcUb6MYlZPLM/iA8YU7HA31g5Vs+3ORx1jD90eq"
    "q6V32GkTYV4RgSZy5HtoxtThOY6lFDVEFqO5V3fEnTvx1NFVpbrHEQ8uhQRqq3EJRZ3jFvL8xymnL0ANrUxfzO6M2LS6v25w5W7q"
    "01VaxrUO+C8OUj/E+VeG446W6AouEM9C2Wox2tApyF2lODMMbcwNZyoZTn/gf6DtC9owiKw7DsOwRbImlnO8juUglEEQjSI1dJUK"
    "1MDM61ghtJrb9FfMHoHhK7YCcm/cgly8V7CXDI/ZSzSI6lgNhBtbjKcglr2D0P3Q1zogtF03lbagupsJ0A/JHY4c0jOf0ONvXUxf"
    "/IIrrmO0pB1dAZ/vvD1+urua54ghCP9EnpMtXDJW0wiDC40wXhCjO417TKST6pHTaEPVYjX6Gk+kGqPD4CDo/o6JTwHPmCOGklK7"
    "8c8bYnXT1XMrtgUFbVtx7mrTlKK5i1LTFs4tSmmtOnVyV3ZL1q6GU4db52/b//a2fv237d2/fT6uITI3uCm79Xyjv9kmu3XwzO1v"
    "65sXDRwBPVS48EX/omIYAoS8OndRWtqiua+G9KYkZf72/Xu39e+37e392+a3Hj7VsCurJXvXyVNV/NsRVEvNwmxe9YIzVx3vwfzk"
    "DtOfG5WrCz9xdak56Wh08nZbSwu7t6IWVMYmV+ObnQV/m/ehMPvBrCnjZUGQg2a80PM4HfeQIt4VytTcCwWmo5ugP9t+hudexGRS"
    "M2uLZIfBZBAh9hYkC000G/uVSlPpH6z2izX/2J9p7nfh9bHSP1SdLyxX+pX6UOkfZcYfoeLhdYHSH2Du91b6lUxQ1mP/JKX/X6SW"
    "ELVfslL6Q8z9Tf/YH632mxqVKMX7U9T5ptU9872V/llmPFeUfsWmlf555v77hHRHO+Ub5F/RjsdfPpYKVcLrtLp7LFXwNPxEqxkz"
    "j1n0HrPw7OgZKxQW0HE9Vbygc7wBc9oal2PZ1MZKIRpl5g07hIe4Ko9AqHKqb1V/+VOcC0Y48Pb3818/deoG3zH+AX5+G6ZNXY86"
    "Qjunrff18w/wHVM4ddoGP78APsS/UTTh/iyxXhzd/c3JWxfop/jXQHwI+Ov7k2yhtdAqP5C54oOa9EmWSy+ms062e3rTgljAo3ZB"
    "4QyIAzn94tLnjy0rODqc9p/HHCkf+mgha/Q9vHbZx3P4dyrpz3pb9wFuHnb1D4HyjzERM3NX1dt7etq4a+rXrJk5E2kzooaaIqSH"
    "3RrK/FBD285ID1kHdhiqxbus2DzqqANjw5dnWBsfBPWfS2TzL/l4mH7k/4vyjwfl/22CclZ/7bfu6eXvS7HFkBVcaiRDGefNCiPo"
    "QALBIeFzlP8vIYqe9Py/Co6/Tt4gTsr4mpiMmFiyMSYjJZVsjM2ISSQbl8WkZuI1IS4DrzkZK8jG+Lg0fI7PiEsmGxNiUnFOQlws"
    "9iTHpMaQjSti0jz4NQsxpMRkJZCNqcm8Jy0+JoVszMhOxZlZ+tR4vCZw/H+jSDn+F6RmAtI="
    ),
}
_FONT_BYTES = {}
def _embedded_font(size, bold=False):
    from PIL import ImageFont
    import io as _io
    key = bool(bold)
    if key not in _FONT_BYTES:
        import base64 as _b64, zlib as _zlib
        _FONT_BYTES[key] = _zlib.decompress(_b64.b64decode(_FONT_B64[key]))
    return ImageFont.truetype(_io.BytesIO(_FONT_BYTES[key]), int(size))

_REF_CARD_CACHE = {}

def _referral_card_png(code, lang="it", amount_cents=100):
    key = (code, lang, int(amount_cents or 100))
    with _IMG_CACHE_LOCK:
        hit = _REF_CARD_CACHE.get(key)
    if hit:
        return hit
    if not _IMG_SEM.acquire(timeout=12):
        raise RuntimeError("generazione immagine occupata")
    try:
        with _IMG_CACHE_LOCK:
            hit = _REF_CARD_CACHE.get(key)
        if hit:
            return hit
        png = _referral_card_render(code, lang, amount_cents)
        with _IMG_CACHE_LOCK:
            while len(_REF_CARD_CACHE) >= 16:
                _REF_CARD_CACHE.pop(next(iter(_REF_CARD_CACHE)), None)
            _REF_CARD_CACHE[key] = png
        return png
    finally:
        _IMG_SEM.release()
        _malloc_trim()

def _referral_card_render(code, lang="it", amount_cents=100):
    # ez premium: carta elegante scura/oro, arcobaleno sottile, molta aria.
    # Stessi contenuti: importo con €, QR personale, link scritto dentro.
    from PIL import Image, ImageDraw, ImageFont, ImageFilter
    Image.MAX_IMAGE_PIXELS = 4000000
    import io as _io
    import qrcode as _qr
    en = lang == "en"
    cents = max(0, int(amount_cents or 100))
    if en:
        amt = ("€%d" % (cents // 100)) if cents % 100 == 0 else ("€%d.%02d" % (cents // 100, cents % 100))
    else:
        amt = ("%d €" % (cents // 100)) if cents % 100 == 0 else ("%d,%02d €" % (cents // 100, cents % 100))
    link = "https://t.me/RainbowServiceShopBot?start=ref_" + code
    W, H = 1080, 1500
    GOLD = (216, 178, 106); GOLD_L = (244, 214, 150); INK = (248, 246, 240)
    MUT = (176, 183, 208); MUT2 = (139, 148, 180)
    # sfondo: gradiente profondo + bagliori tenui a mezza risoluzione
    img = Image.new("RGB", (W // 2, H // 2), (5, 7, 20))
    _d = ImageDraw.Draw(img)
    for y in range(H // 2):
        t = y / (H // 2)
        _d.line([(0, y), (W // 2, y)], fill=(int(5 + 7 * t), int(7 + 8 * t), int(20 + 22 * t)))
    _ov = Image.new("RGBA", (W // 2, H // 2), (0, 0, 0, 0)); _od = ImageDraw.Draw(_ov)
    _od.ellipse([-160, -140, 220, 240], fill=(88, 60, 180, 72))
    _od.ellipse([330, 30, 640, 340], fill=(24, 78, 150, 66))
    _od.ellipse([110, 560, 430, 860], fill=(190, 140, 60, 34))
    img = Image.alpha_composite(img.convert("RGBA"), _ov.filter(ImageFilter.GaussianBlur(46))).convert("RGB").resize((W, H))
    del _ov, _od, _d
    dr = ImageDraw.Draw(img, "RGBA")
    # polvere di stelle finissima
    for i in range(90):
        px = (i * 197 + 43) % W; py = (i * 311 + 71) % H
        dr.ellipse([px, py, px + 2, py + 2], fill=(255, 255, 255, 26 + (i % 5) * 14))
    def font(sz, bold=False):
        try: return _embedded_font(sz, bold)
        except Exception: pass
        for _p in (["/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"] if bold else ["/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"]):
            try: return ImageFont.truetype(_p, sz)
            except Exception: pass
        try: return ImageFont.load_default(size=sz)
        except Exception: return ImageFont.load_default()
    def fit(text, sz, maxw, bold=False):
        while sz > 16 and dr.textlength(text, font=font(sz, bold)) > maxw: sz -= 2
        return font(sz, bold)
    def tracked(cx, y, text, fnt, fill, tracking=6):
        widths = [dr.textlength(ch, font=fnt) for ch in text]
        total = sum(widths) + tracking * (len(text) - 1)
        x = cx - total / 2
        for ch, w in zip(text, widths):
            dr.text((x, y), ch, font=fnt, fill=fill, anchor="lm"); x += w + tracking
        return total
    def gold_text(cx, y, text, fnt):
        # testo con gradiente oro (maschera piccola, memoria leggera)
        tw = int(dr.textlength(text, font=fnt)) + 8
        asc, desc = fnt.getmetrics(); th = asc + desc + 8
        mask = Image.new("L", (tw, th), 0)
        ImageDraw.Draw(mask).text((4, 4), text, font=fnt, fill=255)
        grad = Image.new("RGB", (tw, th))
        gd = ImageDraw.Draw(grad)
        for yy in range(th):
            t = yy / max(1, th - 1)
            gd.line([(0, yy), (tw, yy)], fill=(int(250 - 52 * t), int(224 - 58 * t), int(160 - 62 * t)))
        img.paste(grad, (int(cx - tw / 2), int(y - th / 2)), mask)
        del mask, grad, gd
    # cornice a doppio filo + angoli oro
    dr.rounded_rectangle([26, 26, W - 26, H - 26], radius=44, outline=GOLD + (165,), width=2)
    dr.rounded_rectangle([40, 40, W - 40, H - 40], radius=36, outline=(255, 255, 255, 34), width=1)
    for _cx, _cy, _sx, _sy in [(26, 26, 1, 1), (W - 26, 26, -1, 1), (26, H - 26, 1, -1), (W - 26, H - 26, -1, -1)]:
        dr.line([(_cx + _sx * 6, _cy + _sy * 52), (_cx + _sx * 6, _cy + _sy * 6), (_cx + _sx * 52, _cy + _sy * 6)], fill=GOLD_L + (230,), width=3)
    # arcobaleno sottile con alone
    _rb = [(232, 92, 92), (240, 150, 84), (232, 196, 92), (96, 196, 140), (96, 150, 232), (168, 120, 232)]
    for i, col in enumerate(_rb):
        _r = 150 - i * 15
        dr.arc([W // 2 - _r, 188 - _r, W // 2 + _r, 188 + _r], 180, 360, fill=col + (52,), width=17)
        dr.arc([W // 2 - _r, 188 - _r, W // 2 + _r, 188 + _r], 180, 360, fill=col + (255,), width=9)
    # medaglione R scuro, anello oro
    dr.ellipse([W // 2 - 40, 148, W // 2 + 40, 228], fill=(10, 12, 34, 255))
    dr.ellipse([W // 2 - 40, 148, W // 2 + 40, 228], outline=GOLD + (255,), width=3)
    dr.ellipse([W // 2 - 31, 157, W // 2 + 31, 219], outline=GOLD + (90,), width=1)
    dr.text((W // 2, 190), "R", font=font(44, True), fill=INK, anchor="mm")
    # invito: piccole maiuscole spaziate tra due fili
    _pill = "SPECIAL INVITE" if en else "INVITO SPECIALE"
    _pw = tracked(W // 2, 282, _pill, font(27, True), GOLD_L, tracking=7)
    for _sx in (-1, 1):
        _x0 = W // 2 + _sx * (_pw / 2 + 26); _x1 = W // 2 + _sx * (_pw / 2 + 96)
        dr.line([(_x0, 282), (_x1, 282)], fill=GOLD + (150,), width=2)
        dr.ellipse([_x1 - 3, 279, _x1 + 3, 285], fill=GOLD_L + (220,))
    dr.text((W // 2, 372), "Rainbow", font=fit("Rainbow", 94, 840, True), fill=INK, anchor="mm")
    gold_text(W // 2, 462, "Service Shop", fit("Service Shop", 80, 880, True))
    dr = ImageDraw.Draw(img, "RGBA")
    tracked(W // 2, 536, "LIVE - FILM - TV SERIES" if en else "LIVE - FILM - SERIE TV", font(27), MUT, tracking=5)
    # chip servizi vetro
    _chips = ["JoyTV", "NOWPTV", "Emby"]; _cw = [186, 228, 166]; _x = (W - sum(_cw) - 36) // 2
    for _ci, (_label, _w) in enumerate(zip(_chips, _cw)):
        dr.rounded_rectangle([_x, 574, _x + _w, 634], radius=30, fill=(255, 255, 255, 18), outline=(255, 255, 255, 72), width=1)
        dr.ellipse([_x + 24, 596, _x + 36, 608], fill=_rb[(_ci * 2) % 6] + (255,))
        dr.text((_x + _w / 2 + 12, 605), _label, font=font(30, True), fill=INK, anchor="mm"); _x += _w + 18
    # pannello regalo vetro scuro
    dr.rounded_rectangle([92, 680, W - 92, 884], radius=38, fill=(0, 0, 0, 100))
    dr.rounded_rectangle([88, 672, W - 88, 876], radius=38, fill=(16, 20, 50, 226), outline=GOLD + (205,), width=2)
    dr.rounded_rectangle([100, 684, W - 100, 864], radius=32, outline=(255, 255, 255, 30), width=1)
    # moneta oro sfumata
    _coin = Image.new("RGB", (150, 150)); _cd = ImageDraw.Draw(_coin)
    for yy in range(150):
        t = yy / 149
        _cd.line([(0, yy), (150, yy)], fill=(int(252 - 44 * t), int(226 - 52 * t), int(158 - 58 * t)))
    _cm = Image.new("L", (150, 150), 0); ImageDraw.Draw(_cm).ellipse([0, 0, 149, 149], fill=255)
    img.paste(_coin, (142, 700), _cm); del _coin, _cd, _cm
    dr = ImageDraw.Draw(img, "RGBA")
    dr.ellipse([142, 700, 292, 850], outline=(255, 255, 255, 170), width=2)
    dr.ellipse([156, 714, 278, 836], outline=(150, 104, 30, 130), width=2)
    dr.text((217, 758), amt, font=fit(amt, 56, 146, True), fill=(42, 30, 8), anchor="mm")
    tracked(217, 806, "FREE" if en else "GRATIS", font(24, True), (42, 30, 8), tracking=3)
    _tx = 350
    dr.text((_tx, 718), "A gift for you" if en else "Un regalo per te", font=font(49, True), fill=INK, anchor="lm")
    _l1 = ("Get %s balance on your" % amt) if en else "Al primo acquisto ricevi"
    _l2 = "first purchase." if en else ("%s di saldo gratis." % amt)
    _small = ("Your friend gets %s too." % amt) if en else ("Anche chi ti ha invitato riceve %s." % amt)
    dr.text((_tx, 770), _l1, font=fit(_l1, 35, 600), fill=(222, 226, 242), anchor="lm")
    dr.text((_tx, 808), _l2, font=fit(_l2, 35, 600), fill=(222, 226, 242), anchor="lm")
    dr.text((_tx, 846), _small, font=fit(_small, 28, 600), fill=MUT2, anchor="lm")
    # QR personale su carta avorio, angoli oro
    dr.rounded_rectangle([300, 922, 788, 1298], radius=40, fill=(0, 0, 0, 115))
    dr.rounded_rectangle([296, 914, 784, 1290], radius=40, fill=(250, 248, 243, 255))
    dr.rounded_rectangle([296, 914, 784, 1290], radius=40, outline=GOLD + (255,), width=3)
    for _cx, _cy, _sx, _sy in [(296, 914, 1, 1), (784, 914, -1, 1), (296, 1290, 1, -1), (784, 1290, -1, -1)]:
        dr.line([(_cx + _sx * 4, _cy + _sy * 44), (_cx + _sx * 4, _cy + _sy * 4), (_cx + _sx * 44, _cy + _sy * 4)], fill=(176, 132, 52, 255), width=4)
    tracked(W // 2, 956, "SCAN THE QR CODE" if en else "INQUADRA IL QR", font(27, True), (30, 32, 52), tracking=4)
    _q = _qr.QRCode(error_correction=_qr.constants.ERROR_CORRECT_M, border=2, box_size=12)
    _q.add_data(link); _q.make(fit=True)
    _qim = _q.make_image(fill_color="#141830", back_color="#faf8f3").convert("RGB").resize((288, 288), Image.NEAREST)
    img.paste(_qim, (W // 2 - 144, 984))
    dr = ImageDraw.Draw(img, "RGBA")
    # link personale in pillola vetro
    dr.rounded_rectangle([150, 1322, W - 150, 1428], radius=36, fill=(10, 13, 40, 214), outline=GOLD + (150,), width=2)
    dr.text((W // 2, 1358), "t.me/RainbowServiceShopBot", font=fit("t.me/RainbowServiceShopBot", 39, 720, True), fill=GOLD_L, anchor="mm")
    dr.text((W // 2, 1404), "?start=ref_" + code, font=font(33), fill=INK, anchor="mm")
    tracked(W // 2, 1452, "OPEN TELEGRAM AND START THE BOT" if en else "APRI TELEGRAM E AVVIA IL BOT", font(22), MUT2, tracking=3)
    _seg = (W - 220) // 6
    for i, col in enumerate(_rb):
        dr.rounded_rectangle([110 + i * _seg, H - 34, 110 + (i + 1) * _seg - 8, H - 30], radius=3, fill=col + (220,))
    _buf = _io.BytesIO(); img.save(_buf, "PNG", compress_level=6); _png = _buf.getvalue()
    del img, dr
    return _png


_REF_CARD_VERSION = "20261214ff"
_REF_SEND_LAST = {}
_REF_SEND_LOCK = threading.Lock()

def _referral_amount_text(amount_cents, en=False):
    cents = max(0, int(amount_cents or 100))
    if en:
        return ("€%d" % (cents // 100)) if cents % 100 == 0 else ("€%d.%02d" % (cents // 100, cents % 100))
    return ("%d €" % (cents // 100)) if cents % 100 == 0 else ("%d,%02d €" % (cents // 100, cents % 100))

def _referral_caption(code, lang="it", amount_cents=100):
    # fa (Giacomo): messaggio piu' curato, emoji e grassetto; link personale
    # in grassetto e cliccabile. Va come didascalia della foto: inoltrando
    # la foto da Telegram, immagine e messaggio restano insieme.
    en = lang == "en"
    amt = _referral_amount_text(amount_cents, en)
    link = "https://t.me/RainbowServiceShopBot?start=ref_" + code
    if en:
        return ("🎁 <b>A gift for you from Rainbow Service Shop!</b> 🌈\n\n"
                "📺 <b>Live TV, movies and TV series</b> with JoyTV, NOWPTV and Emby.\n"
                f"💶 Get <b>{amt} free balance</b> on your first order — and your friend gets <b>{amt}</b> too!\n\n"
                "👉 <b>Start here:</b>\n"
                f'🔗 <b><a href="{link}">{link}</a></b>\n\n'
                "✨ Open Telegram, start the bot and enjoy!")
    return ("🎁 <b>Un regalo per te da Rainbow Service Shop!</b> 🌈\n\n"
            "📺 <b>Live, film e serie TV</b> con JoyTV, NOWPTV ed Emby.\n"
            f"💶 Al primo acquisto ricevi <b>{amt} di saldo gratis</b> — e anche chi ti ha invitato riceve <b>{amt}</b>!\n\n"
            "👉 <b>Inizia da qui:</b>\n"
            f'🔗 <b><a href="{link}">{link}</a></b>\n\n'
            "✨ Apri Telegram, avvia il bot e buona visione!")

def _send_referral_photo(chat_id, png, caption, link, en=False):
    """sendPhoto referral in chat col bot. Riprova solo su 429 (risposta
    certa): un retry su rete ambigua potrebbe duplicare la foto."""
    if not BOT_TOKEN or not chat_id or not png or len(caption or "") > 1024:
        return False
    import httpx as _hx
    _kb = {"inline_keyboard": [[{"text": "🛍️ Open Rainbow Service Shop" if en else "🛍️ Apri Rainbow Service Shop", "url": link}]]}
    for _try in range(2):
        try:
            _r = _hx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto",
                          data={"chat_id": str(chat_id), "caption": caption, "parse_mode": "HTML",
                                "reply_markup": json.dumps(_kb)},
                          files={"photo": ("rainbow-invito.png", png, "image/png")}, timeout=30)
            if _r.status_code == 200:
                return True
            if _detail is not None:
                _detail.clear(); _detail.update(_tg_error(_r)); _tg_log_error("sendPhoto", channel, _detail)
            if _r.status_code == 429 and _try == 0:
                try:
                    _wait = min(10, int((_r.json().get("parameters") or {}).get("retry_after") or 2))
                except Exception:
                    _wait = 2
                time.sleep(_wait); continue
            print("REFERRAL SEND FAILED:", _r.status_code, (_r.text or "")[:200])
            return False
        except Exception as _e:
            print("REFERRAL SEND FAILED:", repr(_e))
            return False
    return False

@app.get("/api/referral-card.png")
def referral_card(request: Request, code: str = "", lang: str = "it", v: str = ""):
    from fastapi.responses import Response as _Resp
    code = str(code or "").strip()
    if not re.fullmatch(r"r[0-9a-f]{6,9}", code):  # ew: i codici reali sono 6-9 hex (owner incluso)
        raise HTTPException(400, "Codice invito non valido")
    lang = "en" if str(lang or "").lower().startswith("en") else "it"
    def _load():
        c = db(); s = get_settings(c); c.close(); return s
    try: _st = _cached_swr("settings", 60, _load) or {}
    except Exception: _st = {}
    try: _amt = int(_st.get("referral_amount_cents") or 100)
    except Exception: _amt = 100
    try:
        _png = _referral_card_png(code, lang, _amt)
    except Exception as _e:
        print("REFERRAL CARD FAILED:", repr(_e))
        raise HTTPException(503, "Immagine invito non disponibile, riprova tra poco")
    # fa: l'URL e' versionato dal frontend (v=versione negozio) e la
    # risposta si rivalida sempre (ETag): mai piu' anteprima vecchia in
    # cache per un giorno come con «ez» (segnalato da Giacomo).
    _etag = '"' + hashlib.sha256(_png).hexdigest()[:32] + '"'
    _headers = {"Content-Disposition": 'inline; filename="rainbow-invito.png"',
                "Cache-Control": "private, max-age=0, must-revalidate" if v == _REF_CARD_VERSION else "no-store",
                "ETag": _etag, "X-Referral-Card-Version": _REF_CARD_VERSION}
    if request.headers.get("if-none-match") == _etag:
        return _Resp(status_code=304, headers=_headers)
    return _Resp(content=_png, media_type="image/png", headers=_headers)

@app.post("/api/referral/send")
def referral_send(body: dict = None, x_telegram_init_data: Optional[str] = Header(None)):
    """fa: manda foto+didascalia nella chat dell'utente col bot.

    Su Telegram iOS la condivisione Web Share file+testo+url perdeva
    l'immagine e inviava solo il link (prova di Giacomo): la via affidabile
    dentro Telegram e' sendPhoto del bot, poi l'utente inoltra il messaggio
    (foto e didascalia restano insieme). Il codice personale si ricava
    dall'identita' Telegram validata, mai dal body."""
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust or not tg:
        raise HTTPException(401, "Apri il negozio da Telegram")
    _tid = str(tg.get("id") or "")
    lang = "en" if str((body or {}).get("lang") or "").lower().startswith("en") else "it"
    en = lang == "en"
    c = db()
    try:
        st = get_settings(c)
        if str(st.get("referral_enabled") or "1") != "1":
            raise HTTPException(400, "Referral non attivo")
        row = c.execute("SELECT referral_code FROM bot_users WHERE telegram_id=?", (_tid,)).fetchone()
        code = str(row["referral_code"] or "") if row else ""
        if not re.fullmatch(r"r[0-9a-f]{6,9}", code):
            log_identity(c, _tid, tg.get("first_name") or "Cliente", tg.get("username"))
            row = c.execute("SELECT referral_code FROM bot_users WHERE telegram_id=?", (_tid,)).fetchone()
            code = str(row["referral_code"] or "") if row else ""
            if not re.fullmatch(r"r[0-9a-f]{6,9}", code):
                code = "r" + format(int(_tid) * 7919 % 1679616, "x").rjust(4, "0") + format(int(_tid) % 1296, "x").rjust(2, "0")
                c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen,referral_code) VALUES(?,?,?,?,?) "
                          "ON CONFLICT(telegram_id) DO UPDATE SET referral_code=excluded.referral_code",
                          (_tid, tg.get("username"), tg.get("first_name") or "Cliente", int(time.time()), code))
            c.commit()
        try: _amt = int(st.get("referral_amount_cents") or 100)
        except Exception: _amt = 100
    finally:
        c.close()
    link = "https://t.me/RainbowServiceShopBot?start=ref_" + code
    _now = time.time()
    with _REF_SEND_LOCK:
        _last = _REF_SEND_LAST.get(_tid) or 0
        if _now - _last < 20:
            return {"ok": True, "deduped": True, "code": code, "link": link}
    try:
        _png = _referral_card_png(code, lang, _amt)
    except Exception as _e:
        print("REFERRAL CARD FAILED:", repr(_e))
        raise HTTPException(503, "Immagine invito non disponibile, riprova tra poco")
    if not _send_referral_photo(_tid, _png, _referral_caption(code, lang, _amt), link, en):
        raise HTTPException(502, "Non sono riuscito a mandartela in chat: riprova tra poco")
    with _REF_SEND_LOCK:
        if len(_REF_SEND_LAST) > 500: _REF_SEND_LAST.clear()
        _REF_SEND_LAST[_tid] = time.time()
    _log_event("customer:" + _tid, "referral_card_sent", "immagine invito + messaggio con link inviati in chat")
    return {"ok": True, "deduped": False, "code": code, "link": link}

@app.get("/api/events.ics")
def events_feed(lang: str = "it"):
    """eo: feed iscrizione Calendario Rainbow (sola lettura).
    Le app calendario lo ricaricano da sole: stessi eventi correnti
    mostrati in Eventi (_matches_list), nome calendario, refresh 6h."""
    from fastapi.responses import Response as _Resp
    import datetime as _dt
    en = str(lang or "").lower().startswith("en")
    def _load():
        c = db(); st = get_settings(c); c.close(); return st
    try:
        st = _cached_swr("settings", 60, _load)
    except Exception:
        st = {}
    matches = _matches_list(st or {})
    now = int(time.time())
    fmt = lambda t: _dt.datetime.fromtimestamp(t, _dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = "Rainbow Events" if en else "Eventi Rainbow"
    lines = ["BEGIN:VCALENDAR", "VERSION:2.0",
             "PRODID:-//Rainbow Service Shop//Eventi//IT", "CALSCALE:GREGORIAN",
             "METHOD:PUBLISH", "X-WR-CALNAME:" + _ics_escape(name),
             "X-WR-TIMEZONE:Europe/Rome", "REFRESH-INTERVAL;VALUE=DURATION:PT6H",
             "X-PUBLISHED-TTL:PT6H"]
    for m in matches:
        ts = int(m.get("ts") or 0); teams = str(m.get("teams") or "")[:120]
        if not ts or not teams:
            continue
        comp = str(m.get("comp") or "")[:120]
        icon = _SPORT_ICON.get(str(m.get("sport") or "calcio"), "⚽")
        uid = hashlib.sha256(f"{ts}|{teams}".encode("utf-8")).hexdigest()[:24]
        desc = (comp + "\n" if comp else "") + ("Rainbow Service Shop events: " if en else "Eventi Rainbow Service Shop: ") + "https://t.me/RainbowServiceShopBot?startapp=dl_e_c-calendario"
        lines += ["BEGIN:VEVENT", f"UID:{uid}@rainbow-service-shop",
                  f"DTSTAMP:{fmt(now)}", f"DTSTART:{fmt(ts)}", f"DTEND:{fmt(ts + 2 * 3600)}",
                  "SUMMARY:" + _ics_escape(icon + " " + teams),
                  "DESCRIPTION:" + _ics_escape(desc),
                  "URL:https://t.me/RainbowServiceShopBot?startapp=dl_e_c-calendario",
                  "BEGIN:VALARM", "TRIGGER:-PT15M", "ACTION:DISPLAY",
                  "DESCRIPTION:" + _ics_escape(icon + " " + teams), "END:VALARM",
                  "END:VEVENT"]
    lines.append("END:VCALENDAR")
    body = "\r\n".join(_ics_fold(x) for x in lines) + "\r\n"
    return _Resp(content=body.encode("utf-8"),
                 media_type="text/calendar; charset=utf-8",
                 headers={"Content-Disposition": 'inline; filename="rainbow-eventi.ics"',
                          "Cache-Control": "public, max-age=3600"})

@app.get("/api/ping")
def ping():
    # Solo processo sveglio, niente database: i keep-alive lo usano per
    # tenere sveglio Render senza consumare le ore di calcolo Neon.
    return {"ok": True}

@app.get("/api/health")
def health():
    if not _DB_READY.is_set():
        return JSONResponse({"ok": False, "db": "starting"}, status_code=503)
    # Segnala anche la salute del database (controllo leggero, in cache 30s):
    # il monitoraggio esterno puo cosi accorgersi di un database inceppato.
    # Un singolo ping lento non dichiara il database giu: servono 2 fallimenti
    # consecutivi (ping fino a 4s), e un fallimento si ricontrolla dopo 5s
    # invece di restare in cache 30s.
    # Da idle la cache health dura 10 min: un monitor esterno che chiama
    # /api/health ogni minuto non deve tenere sveglio Neon da solo.
    _ttl = (30 if _idle_seconds() < 300 else 600) if _health_cache[1] else 5
    if time.time() - _health_cache[0] > _ttl:
        ok = True
        try:
            c = db(); c.execute("SELECT 1").fetchone(); c.close()
        except Exception:
            ok = False
        if ok:
            _health_fails[0] = 0; _health_cache[1] = True
        else:
            _health_fails[0] += 1
            _health_cache[1] = _health_fails[0] < 2
        _health_cache[0] = time.time()
    if not _health_cache[1]:
        return JSONResponse({"ok": False, "db": "down"}, status_code=503)
    return {"ok": True}

def _keepalive_loop():
    import httpx
    url = PUBLIC_URL + "/api/ping"
    while True:
        time.sleep(600)
        try: httpx.get(url, timeout=20)
        except Exception: pass

def _db_warm_once():
    # Tiene calde le connessioni del pool: senza, la prima apertura dopo
    # qualche minuto di quiete paga la riconnessione al database remoto.
    from concurrent.futures import ThreadPoolExecutor
    conns = []
    try:
        conns = [db() for _ in range(1)]
        warm_q = ["SELECT value FROM settings LIMIT 1",
                  "SELECT id FROM products LIMIT 1",
                  "SELECT id FROM announcements LIMIT 1",
                  "SELECT id FROM customers LIMIT 1"]
        with ThreadPoolExecutor(max_workers=1) as ex:
            list(ex.map(lambda cq: cq[0].execute(cq[1]), zip(conns, warm_q)))
    except BaseException:
        pass
    finally:
        for c in conns:
            try: c.close()
            except Exception: pass

def _db_warm_loop():
    while True:
        time.sleep(30)
        try:
            _db_warm_once()
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException:
            pass

@app.on_event("startup")
def _start_keepalive():
    if PUBLIC_URL:
        threading.Thread(target=_keepalive_loop, daemon=True).start()
    try:
        import dbconn as _dbc
        # dm: the 30s warm loop was for Turso replica connections. In
        # Neon mode it would only keep the free compute awake (CU
        # budget) and touch machinery that must stay off; Neon wakes
        # in a few hundred ms on the first real request instead.
        if _dbc.TURSO_URL and not _dbc.PG_MODE:
            threading.Thread(target=_db_warm_loop, daemon=True).start()
    except Exception:
        pass

def _public_settings(st):
    # La cache partite automatica resta sul server: ai clienti e
    # all'Admin serve solo l'ora dell'ultimo aggiornamento.
    out = dict(st or {})
    out.pop("matches_auto_json", None)
    out.pop("matches_auto_schema", None)
    out.pop("daily_post_channel", None); out.pop("daily_post_known_chats", None); out.pop("daily_post_last_date", None); out.pop("daily_post_template", None); out.pop("daily_post_style", None); out.pop("daily_post_lead_hours", None)
    return out

@app.get("/api/settings")
def settings(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    def _load():
        c = db(); s = get_settings(c); c.close(); return s
    try:
        _admin, _tg = current_admin(authorization, x_telegram_init_data)
    except Exception:
        _admin = None
    if _admin and _admin["role"] == "owner":
        # fb: owner legge SEMPRE fresco dal DB (tabella piccola): la copia
        # SWR/pubblica senza daily_post_channel faceva sparire il canale
        # dopo salvataggio e riapertura Admin.
        try:
            _full = _load()
            _resp_cache["settings"] = (time.time(), _full)
            return _full
        except Exception:
            pass
    _full = _cached_swr("settings", 60, _load)
    return _public_settings(_full)

# ds: calendario partite automatico (TheSportsDB, chiave test gratuita).
# Ogni id e stato verificato dal vivo il 2026-12-25 (strLeague atteso);
# a runtime accettiamo solo eventi con strLeague coerente, cosi un id
# cambiato non puo mostrare la competizione sbagliata. Coppa Italia,
# Supercoppa e Conference League esistono ma possono non avere
# partite imminenti caricate: si popolano da sole quando ci sono.
_MATCH_LEAGUES = [
    (4328, "Premier League", "English Premier League", "calcio", "Soccer"),
    (4332, "Serie A", "Italian Serie A", "calcio", "Soccer"),
    (4387, "NBA", "NBA", "basket", "Basketball"),
    (4546, "Eurolega", "EuroLeague Basketball", "basket", "Basketball"),
    (4394, "Serie B", "Italian Serie B", "calcio", "Soccer"),
    (4480, "Champions League", "UEFA Champions League", "calcio", "Soccer"),
    (4506, "Coppa Italia", "Coppa Italia", "calcio", "Soccer"),
    (4507, "Supercoppa Italiana", "Supercoppa Italiana", "calcio", "Soccer"),
    (4482, "FA Cup", "FA Cup", "calcio", "Soccer"),
    (4335, "La Liga", "Spanish La Liga", "calcio", "Soccer"),
    (4483, "Copa del Rey", "Copa del Rey", "calcio", "Soccer"),
    (4331, "Bundesliga", "German Bundesliga", "calcio", "Soccer"),
    (4485, "DFB-Pokal", "DFB-Pokal", "calcio", "Soccer"),
    (4334, "Ligue 1", "French Ligue 1", "calcio", "Soccer"),
    (4484, "Coupe de France", "Coupe de France", "calcio", "Soccer"),
    (4481, "Europa League", "UEFA Europa League", "calcio", "Soccer"),
    (5071, "Conference League", "UEFA Conference League", "calcio", "Soccer"),
    (4464, "ATP", "ATP World Tour", "tennis", "Tennis"),
    (4517, "WTA", "WTA Tour", "tennis", "Tennis"),
    (4370, "Formula 1", "Formula 1", "motori", "Motorsport"),
    (4407, "MotoGP", "MotoGP", "motori", "Motorsport"),
]
_MATCHES_AUTO_TTL = 6 * 3600
# dw: schema cache eventi. "2" = multi-sport (calcio/basket/tennis/
# motori). Una cache scritta da versioni precedenti (solo calcio) o
# piu vecchia di 1 ora all'avvio scatena subito un refresh in
# background, senza aspettare il TTL di 6 ore: era il difetto visto
# da Giacomo il 2026-12-25 (solo Serie A/B, niente Premier/basket).
_MATCHES_SCHEMA = "3"  # dx: + badge squadre hb/ab, refresh parziale accettato
_MATCHES_STALE_AFTER = 3600
_MATCHES_PACING = 2.5  # ey: ritmo piu gentile (crash dopo tempesta 429)
_MATCHES_RETRY_PAUSE = 30
_MATCHES_MAX_CALLS = 40  # ey: tetto chiamate HTTP per refresh
_MATCHES_429_WAIT = 3600  # ey: circuit breaker dopo un 429
_matches_refresh_lock = threading.Lock()

def _matches_cache_stale(st):
    """True se la cache eventi va rinfrescata subito: schema vecchio
    (pre multi-sport), cache assente/vuota o piu vecchia di 1 ora."""
    st = st or {}
    if str(st.get("matches_auto_enabled", "1")) != "1":
        return False
    if str(st.get("matches_auto_schema") or "") != _MATCHES_SCHEMA:
        return True
    try:
        last = int(float(st.get("matches_auto_at") or 0))
    except Exception:
        last = 0
    if not last or time.time() - last > _MATCHES_STALE_AFTER:
        return True
    try:
        auto = json.loads(st.get("matches_auto_json") or "[]")
    except Exception:
        return True
    return not (isinstance(auto, list) and auto)

def _match_parse_event(ev, label, expected, sport="calcio", api_sport="Soccer"):
    """Evento TheSportsDB -> {ts,teams,comp} o None. strTimestamp e UTC
    (verificato: Aston Villa-Leeds 2026-12-26T12:30 = 13:30 a Roma)."""
    try:
        if not isinstance(ev, dict):
            return None
        if str(ev.get("strLeague") or "").strip() != expected:
            return None
        if str(ev.get("strSport") or "").strip() != api_sport:
            return None
        home = str(ev.get("strHomeTeam") or "").strip()
        away = str(ev.get("strAwayTeam") or "").strip()
        raw = str(ev.get("strTimestamp") or "").strip()
        teams = (home + " - " + away) if home and away else str(ev.get("strEvent") or "").strip()
        if not teams or not raw:
            return None
        from datetime import datetime, timezone
        _dt = datetime.strptime(raw[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        hb = str(ev.get("strHomeTeamBadge") or "").strip(); ab = str(ev.get("strAwayTeamBadge") or "").strip(); lb = str(ev.get("strLeagueBadge") or "").strip()
        out = {"ts": int(_dt.timestamp()), "teams": teams[:80], "comp": label, "sport": sport}
        if hb.startswith("https://"): out["hb"] = hb[:200]
        if ab.startswith("https://"): out["ab"] = ab[:200]
        if lb.startswith("https://"): out["lb"] = lb[:200]
        return out
    except Exception:
        return None

def _matches_fetch_league(lid, label, expected, get_json, sport="calcio", api_sport="Soccer"):
    """Prossima giornata + la successiva se vicina: la chiave test
    gratuita da 1 sola partita per lega su eventsnextleague, ma
    eventsround restituisce la giornata intera."""
    out, seen = [], set(); _round_ok=[True]
    def _add(ev):
        m = _match_parse_event(ev, label, expected, sport, api_sport)
        if m:
            k = (m["ts"], m["teams"])
            if k not in seen:
                seen.add(k); out.append(m)
    d = get_json("https://www.thesportsdb.com/api/v1/json/123/eventsnextleague.php?id=%d" % lid)
    evs = (d or {}).get("events") or []
    if not evs:
        return out
    for ev in evs:
        _add(ev)
    first = evs[0] if isinstance(evs[0], dict) else {}
    try:
        rnd = int(first.get("intRound") or 0)
    except Exception:
        rnd = 0
    season = str(first.get("strSeason") or "").strip()
    if rnd and season:
        for r in (rnd, rnd + 1):
            if r > rnd and out and max(m["ts"] for m in out) > time.time() + 7 * 86400:
                break
            try:
                d2 = get_json("https://www.thesportsdb.com/api/v1/json/123/eventsround.php?id=%d&r=%d&s=%s" % (lid, r, season))
            except Exception:
                _round_ok[0]=False; continue
            if not ((d2 or {}).get("events")): _round_ok[0]=False
            for ev in ((d2 or {}).get("events") or []):
                _add(ev)
    # eb: fallback eventsday per lega (chiave gratuita: max 3/giorno,
    # ma endpoint diverso da eventsround strozzato su IP condiviso).
    if (not _round_ok[0]) or len(out) < 4:
        try:
            from datetime import datetime, timezone, timedelta
            _base = datetime.fromtimestamp(min([m["ts"] for m in out], default=time.time()), timezone.utc)
            for _off in range(3):
                _day = (_base + timedelta(days=_off)).strftime("%Y-%m-%d")
                try:
                    _dd = get_json("https://www.thesportsdb.com/api/v1/json/123/eventsday.php?d=%s&l=%d" % (_day, lid))
                except Exception:
                    continue
                for ev in ((_dd or {}).get("events") or []):
                    _add(ev)
        except Exception:
            pass
    out.sort(key=lambda x: x["ts"])
    # ea: giornata incompleta se eventsround fallisce/vuoto e abbiamo
    # solo la partita di eventsnextleague (Serie B 27/12: 1 su 10).
    _MATCHES_INCOMPLETE[label] = (not _round_ok[0]) and len(out) < 4
    return out

_MATCHES_INCOMPLETE = {}
_MATCHES_PRIORITY = {"Serie A","Serie B","Premier League","NBA","Eurolega","Champions League"}
# eb: seme verificato dalla fonte 2026-12-25 (Serie B giornata 19,
# eventsround id=4394 r=19): da Render la giornata intera viene
# strozzata e domenica 27/12 spariva. Solo dati fonte, scade da solo.
_MATCHES_SEED = [{'ts': 1798301700, 'teams': 'Avellino - Juve Stabia', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/swsu5p1579724964.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/aojsvb1677257282.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798371000, 'teams': 'Modena - Palermo', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/93n2wm1656015823.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/zi1tb01579708939.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Cremonese - Ascoli', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/6ng2vy1579708291.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/5rldqn1792952096.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Virtus Entella - Benevento', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/7a47mm1792952112.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/rvwtpt1426870819.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Arezzo - Vicenza', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/sb6qgh1579724928.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/fj8twm1569164066.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Südtirol - Carrarese', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/8fico41579725098.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/njh6tl1651779724.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Catanzaro - Empoli', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/byrc5e1691995858.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/c1ie6b1622561483.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798380000, 'teams': 'Mantova - Padova', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/6mz7tb1648579351.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/hklo0i1579724992.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798388100, 'teams': 'Cesena - Pisa', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/9l00zr1677256723.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/2eso9w1579708309.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}, {'ts': 1798396200, 'teams': 'Sampdoria - Hellas Verona', 'comp': 'Serie B', 'sport': 'calcio', 'hb': 'https://r2.thesportsdb.com/images/media/team/badge/pr6co21655592769.png', 'ab': 'https://r2.thesportsdb.com/images/media/team/badge/p6camf1593457737.png', 'lb': 'https://r2.thesportsdb.com/images/media/league/badge/uf5kph1598011132.png'}]

def _matches_auto_refresh(force=False):
    """Aggiorna la cache partite in settings (mai nel percorso delle
    richieste: gira in un thread ogni 6 ore). Se una competizione
    fallisce, restano le sue partite precedenti; se fallisce tutto,
    la cache buona non viene toccata."""
    if not _matches_refresh_lock.acquire(blocking=False):
        return (0, 0)
    try:
        return _matches_auto_refresh_inner(force)
    finally:
        _matches_refresh_lock.release()

def _matches_fail_reason(e):
    import urllib.error
    if isinstance(e, urllib.error.HTTPError): return "http%d" % e.code
    if isinstance(e, (TimeoutError,)): return "timeout"
    if isinstance(e, urllib.error.URLError):
        return "timeout" if "timed out" in str(getattr(e, "reason", "")).lower() else "network"
    return type(e).__name__.lower()[:20]

def _matches_auto_refresh_inner(force=False):
    """Ritorna (eventi_salvati, leghe_fallite); (0,0)=non serviva,
    (-1,n)=fallito/troppo poco, cache precedente tenuta."""
    try:
        c = db(); st = get_settings(c); c.close()
    except Exception:
        return (-1, len(_MATCH_LEAGUES))
    if str(st.get("matches_auto_enabled", "1")) != "1":
        return (0, 0)
    try: last = int(float(st.get("matches_auto_at") or 0))
    except Exception: last = 0
    if not force and not _matches_cache_stale(st) and time.time() - last < _MATCHES_AUTO_TTL:
        return (0, 0)
    try:
        old = json.loads(st.get("matches_auto_json") or "[]")
        if not isinstance(old, list): old = []
    except Exception: old = []
    import urllib.request, urllib.error
    _calls = [0]; _throttled = [False]
    class _MatchesBudget(Exception): pass
    def _get(url):
        # ey: tetto chiamate + tetto byte + circuit breaker 429.
        # Il refresh del 28/12 12:13 fece ~72 chiamate, 18 leghe in
        # 429, poi un secondo giro completo sulle fallite: tempesta
        # inutile (la cache buona resta) e picco di thread/socket/SSL.
        if _throttled[0] or _calls[0] >= _MATCHES_MAX_CALLS:
            raise _MatchesBudget()
        _calls[0] += 1
        _req = urllib.request.Request(url, headers={"User-Agent": "RainbowServiceShop/1.0"})
        try:
            with urllib.request.urlopen(_req, timeout=6) as _r:
                _raw = _r.read(512 * 1024 + 1)
        except urllib.error.HTTPError as _e:
            if _e.code == 429: _throttled[0] = True
            raise
        if len(_raw) > 512 * 1024:
            raise ValueError("risposta partite troppo grande")
        return json.loads(_raw.decode("utf-8", "replace"))
    fresh, failed = [], {}
    def _try_league(entry):
        lid, label, expected, sport, api_sport = entry
        try:
            got = _matches_fetch_league(lid, label, expected, _get, sport, api_sport)
        except Exception as e:
            return [], _matches_fail_reason(e)
        if got and _MATCHES_INCOMPLETE.get(label): return got, "incomplete"
        return (got, None) if got else ([], "empty")
    _ordered = sorted(_MATCH_LEAGUES, key=lambda e: 0 if e[1] in _MATCHES_PRIORITY else 1)
    for i, entry in enumerate(_ordered):
        if _throttled[0] or _calls[0] >= _MATCHES_MAX_CALLS:
            failed.setdefault(entry[1], "http429" if _throttled[0] else "budget")
            continue
        if i: time.sleep(4.0 if entry[1] in _MATCHES_PRIORITY else _MATCHES_PACING)
        got, reason = _try_league(entry)
        if got: fresh.extend(got)
        if reason: failed[entry[1]] = reason
    # ey: NIENTE secondo giro sulle fallite se c'e stato un 429 o il
    # budget e esaurito (era la tempesta); un solo retry gentile solo
    # per fallimenti non-throttle e con budget residuo.
    if failed and not _throttled[0] and _calls[0] < _MATCHES_MAX_CALLS:
        time.sleep(_MATCHES_RETRY_PAUSE)
        for i, entry in enumerate([e for e in _MATCH_LEAGUES if e[1] in failed and failed[e[1]] != "empty"]):
            if _throttled[0] or _calls[0] >= _MATCHES_MAX_CALLS: break
            if i: time.sleep(_MATCHES_PACING)
            got, reason = _try_league(entry)
            if got: fresh.extend(got)
            if reason: failed[entry[1]] = reason
            else: failed.pop(entry[1], None)
    now = int(time.time())
    # eb: unione mai-perdere: eventi futuri gia noti (cache precedente
    # per lega + seme verificato) restano finche non passano.
    kept_old = [m for m in old + _MATCHES_SEED if isinstance(m, dict)
                and int(m.get("ts") or 0) >= now - 3 * 3600]
    merged, seen = [], set()
    for m in fresh + kept_old:
        k = (int(m.get("ts") or 0), str(m.get("teams") or ""))
        if k[0] >= now - 3 * 3600 and k not in seen:
            seen.add(k)
            ev = {"ts": k[0], "teams": k[1][:80], "comp": str(m.get("comp") or "")[:40], "sport": str(m.get("sport") or "calcio")[:12]}
            for bk in ("hb", "ab", "lb"):
                if str(m.get(bk) or "").startswith("https://"): ev[bk] = str(m[bk])[:200]
            merged.append(ev)
    ok_n = len(_MATCH_LEAGUES) - len(failed)
    fail_txt = ",".join("%s(%s)" % (k, v) for k, v in sorted(failed.items())) or "nessuna"
    fresh_sports = {m.get("sport") for m in fresh}
    # dx: il perfetto non blocca il multi-sport (live 19:14: 18/21
    # fallite da Render e dw tenne la cache solo-calcio). Si salva il
    # parziale se ha >=2 sport o >=30 eventi; si tiene la vecchia
    # solo se il fresco e davvero minuscolo (<10 eventi).
    accept = len(fresh) >= 10 or len(fresh_sports) >= 2 or len(fresh) >= 30
    if not merged or (old and not accept):
        print("PARTITE AUTO: ok %d/%d eventi %d chiamate %d fallite: %s -> tengo cache precedente" % (ok_n, len(_MATCH_LEAGUES), len(fresh), _calls[0], fail_txt), flush=True)
        return (-1, len(failed) + (1000 if _throttled[0] else 0))
    merged.sort(key=lambda x: x["ts"]); merged = merged[:400]
    try:
        c = db()
        set_setting(c, "matches_auto_json", json.dumps(merged))
        set_setting(c, "matches_auto_at", str(now))
        set_setting(c, "matches_auto_schema", _MATCHES_SCHEMA)
        c.commit(); c.close()
    except Exception:
        print("PARTITE AUTO: ok %d/%d eventi %d fallite: %s -> salvataggio fallito" % (ok_n, len(_MATCH_LEAGUES), len(fresh), fail_txt), flush=True)
        return (-1, len(failed))
    _cache_bust("settings")
    _counts={}
    for m in merged: _counts[m["comp"]]=_counts.get(m["comp"],0)+1
    print("PARTITE AUTO conteggi: " + ",".join("%s=%d"%(k,_counts[k]) for k in sorted(_counts)), flush=True)
    print("PARTITE AUTO: ok %d/%d eventi %d salvati %d chiamate %d fallite: %s" % (ok_n, len(_MATCH_LEAGUES), len(fresh), len(merged), _calls[0], fail_txt), flush=True)
    _malloc_trim()
    return (len(merged), len(failed) + (100 if _MATCHES_PRIORITY & set(failed) else 0) + (1000 if _throttled[0] else 0))

def _matches_auto_loop():
    # dx: controllo subito all'avvio; se il refresh e parziale o
    # fallito riprova tra 10 minuti (forzato) finche non riesce
    # pieno, poi ritmo normale (controllo 30 min, refresh 6 ore).
    # ey: niente refresh nei primi minuti dopo il deploy (avvio gia
    # carico: warm cache, bot, DDL) e niente retry forzati ravvicinati.
    time.sleep(120)
    force = False; _backoff = 900
    while True:
        wait = 1800
        try:
            saved, failed_n = _matches_auto_refresh(force=force)
            if failed_n >= 1000:
                wait, force = _MATCHES_429_WAIT, False; _backoff = 900
            elif saved < 0 or failed_n:
                wait, force = _backoff, True
                _backoff = min(_backoff * 2, 3600)  # ey: 15->30->60 min
            else:
                force = False; _backoff = 900
        except BaseException:
            wait, force = _backoff, True; _backoff = min(_backoff * 2, 3600)
        time.sleep(wait)

def _matches_manual_list(st):
    """Calendario manuale da settings.matches_text: una riga per partita
    'AAAA-MM-GG HH:MM | Squadre | Competizione' (ora italiana)."""
    out = []
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime
        _tz = ZoneInfo("Europe/Rome")
        _now = int(time.time())
        for _ln in str((st or {}).get("matches_text") or "").splitlines():
            _parts = [x.strip() for x in _ln.split("|")]
            if len(_parts) < 2 or not _parts[1]:
                continue
            try:
                _dt = datetime.strptime(_parts[0], "%Y-%m-%d %H:%M").replace(tzinfo=_tz)
            except Exception:
                continue
            _ts = int(_dt.timestamp())
            if _ts < _now - 3 * 3600:
                continue
            out.append({"ts": _ts, "teams": _parts[1][:80], "comp": (_parts[2][:40] if len(_parts) > 2 else ""), "sport": (_parts[3][:12].lower() if len(_parts) > 3 and _parts[3] else "calcio")})
        out.sort(key=lambda x: x["ts"])
    except Exception:
        return []
    return out[:60]

def _matches_list(st):
    """Precedenza: automatico (se attivo e con partite future), altrimenti
    la lista manuale di Admin. Le partite iniziate da oltre 3 ore si
    nascondono da sole."""
    st = st or {}
    if str(st.get("matches_auto_enabled", "1")) == "1":
        try:
            auto = json.loads(st.get("matches_auto_json") or "[]")
        except Exception:
            auto = []
        now = int(time.time())
        out, seen = [], set()
        for m in (auto if isinstance(auto, list) else []) + _MATCHES_SEED:
            if not isinstance(m, dict):
                continue
            try:
                ts = int(m.get("ts") or 0)
            except Exception:
                continue
            teams = str(m.get("teams") or "")[:80]
            if ts < now - 3 * 3600 or not teams or (ts, teams) in seen:
                continue
            seen.add((ts, teams))
            ev = {"ts": ts, "teams": teams, "comp": str(m.get("comp") or "")[:40], "sport": str(m.get("sport") or "calcio")[:12]}
            for bk in ("hb", "ab", "lb"):
                if str(m.get(bk) or "").startswith("https://"): ev[bk] = str(m[bk])[:200]
            out.append(ev)
        out.sort(key=lambda x: x["ts"])
        if out:
            return _matches_balanced(out)
    return _matches_manual_list(st)

def _matches_balanced(out, cap=120, per_sport=60, window_days=10):
    """dw: payload boot bilanciato tra sport. Finestra 10 giorni,
    round-robin per sport (ordine temporale dentro ogni sport) cosi
    basket/tennis/motori non vengono schiacciati fuori dai primi N
    eventi di calcio; risultato finale in ordine cronologico, cosi
    l'anteprima home (primi 4) resta "prossimi eventi" veri."""
    now = int(time.time())
    win = [m for m in out if m["ts"] <= now + window_days * 86400] or out
    # ea: completezza vicino prima: tutti gli eventi prossimi 3 giorni
    # entrano sempre, il bilanciamento vale solo per i successivi.
    near = [m for m in win if m["ts"] <= now + 3*86400]
    if len(near) >= cap:
        near.sort(key=lambda x: x["ts"]); return near[:max(cap,len(near))]
    rest = [m for m in win if m["ts"] > now + 3*86400]
    win = rest; cap = cap - len(near)
    by_sport = {}
    for m in win:
        by_sport.setdefault(m.get("sport") or "calcio", []).append(m)
    picked, counts = [], {}
    idx = 0
    while len(picked) < cap:
        progressed = False
        for sp in ("calcio", "basket", "tennis", "motori"):
            lst = by_sport.get(sp) or []
            if idx < len(lst) and counts.get(sp, 0) < per_sport and len(picked) < cap:
                picked.append(lst[idx]); counts[sp] = counts.get(sp, 0) + 1; progressed = True
        # sport sconosciuti/manual extra
        for sp, lst in by_sport.items():
            if sp in ("calcio", "basket", "tennis", "motori"):
                continue
            if idx < len(lst) and len(picked) < cap:
                picked.append(lst[idx]); progressed = True
        if not progressed:
            break
        idx += 1
    picked = near + picked
    picked.sort(key=lambda x: x["ts"])
    return picked

@app.get("/api/boot")
def boot_data(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    # Unico payload di avvio: impostazioni, identita, prodotti e annunci in
    # una sola richiesta, cosi su reti deboli c'e un solo viaggio da ritentare.
    # L'identita si risolve una volta sola e le quattro parti si caricano in
    # parallelo: il tempo di avvio e quello della parte piu lenta, non la somma.
    from concurrent.futures import ThreadPoolExecutor
    _t0 = time.perf_counter()
    if _DB_READY.is_set():
        admin, tg = current_admin(authorization, x_telegram_init_data)
    else:
        # fd: durante init niente lookup DB: boot degradato immediato,
        # il frontend riprova e l'Admin si riconosce appena ready.
        admin, tg = None, validate_init_data(x_telegram_init_data or "")
    _t_admin = time.perf_counter()
    def _settings_load():
        c = db(); s2 = get_settings(c); c.close(); return s2
    def _ann_load():
        return _announcements_load()
    _parts = {}
    _vals = {}
    # Memory parts are read directly (they never wait for the database);
    # only the identity part runs bounded in a thread.
    # Settings e prodotti: a memoria calda il boot resta istantaneo
    # (peek, nessuna attesa). A freddo (copia assente, es. post-riavvio)
    # si tenta un caricamento con attesa limitata in parallelo: cosi un
    # database sano riempie il catalogo gia nel primo boot, e uno stallo
    # produce un payload esplicitamente degradato invece di un catalogo
    # vuoto indistinguibile da quello vero.
    _is_owner = bool(admin and admin["role"] == "owner")
    _pkey = "products_owner" if _is_owner else "products_pub"
    _pfn = (lambda: _products_load(admin)) if _is_owner else (lambda: _products_load(None))
    _set_hit = _resp_cache.get("settings")
    _prod_hit = _resp_cache.get(_pkey) or (_resp_cache.get("products_pub") if _is_owner else None)
    _set_ok = _set_hit is not None
    _prod_ok = _prod_hit is not None
    if _set_ok and _prod_ok:
        _vals["settings"] = _swr_peek("settings", 60, _settings_load, _swr_last("settings", {}))
        _vals["products"] = _swr_peek(_pkey, 30 if _is_owner else 60, _pfn, _swr_last("products_pub", {"products": []}) if _is_owner else {"products": []})
    else:
        # fa: cold load sequenziale singleflight, niente executor
        # annidati che sommano thread in attesa sul pool DB.
        if _set_ok:
            _vals["settings"] = _swr_peek("settings", 60, _settings_load, _swr_last("settings", {}))
        elif not _DB_READY.is_set():
            _vals["settings"] = _swr_last("settings", {})
        else:
            _sv, _set_ok = _bounded_cold_load("settings", _settings_load, 2.5)
            _vals["settings"] = _sv if _set_ok else _swr_last("settings", {})
        if _prod_ok:
            _vals["products"] = _swr_peek(_pkey, 30 if _is_owner else 60, _pfn, _swr_last("products_pub", {"products": []}) if _is_owner else {"products": []})
        elif not _DB_READY.is_set():
            _vals["products"] = {"products": []}
        else:
            _pv2, _prod_ok = _bounded_cold_load(_pkey, _pfn, 2.5)
            _vals["products"] = _pv2 if _prod_ok else {"products": []}
    if _set_ok and not (_vals["settings"] or {}).get("shop_name"):
        _set_ok = False
    _t_parts_done = time.perf_counter()
    _degraded = not (_set_ok and _prod_ok)
    _parts["settings"] = round((time.perf_counter() - _t_admin) * 1000)
    _parts["products"] = round((time.perf_counter() - _t_admin) * 1000)
    _vals["ann"] = _swr_peek("announcements", 60, _ann_load, _ann_last["v"] or {"announcements": []})
    if _resp_cache.get("home_reviews") is None and _DB_READY.is_set():
        _hrv, _hrok = _bounded_cold_load("home_reviews", _home_reviews_load, 1.0)
        _vals["home_reviews"] = _hrv if _hrok else {"home_reviews": []}
    else:
        _vals["home_reviews"] = _swr_peek("home_reviews", 60, _home_reviews_load, {"home_reviews": []})
    _parts["ann"] = round((time.perf_counter() - _t_admin) * 1000)
    try:
        _vals["me"] = _me_core(admin, tg) if _DB_READY.is_set() else {"admin": None, "telegram_user": tg, "has_owner": True}
    except BaseException:
        _vals["me"] = {"admin": admin_public(admin), "telegram_user": tg, "has_owner": True}
    _parts["me"] = round((time.perf_counter() - _t_admin) * 1000)
    _extra = {}
    if admin:
        # Pacchetto Admin completo nell'unica richiesta di avvio: le sezioni
        # si aprono gia piene, senza dipendere da una richiesta per tocco
        # (su reti mobili deboli quelle richieste cadono per strada).
        def _ex_jobs():
            # Stesse regole dei guard API: un aiutante riceve solo le
            # sezioni che ha abilitate; log, backup e aiutanti sono
            # riservati al proprietario e non lasciano mai il server.
            _perms = admin_perms(admin)
            _own = admin["role"] == "owner"
            def _can(perm=None, owner_only=False):
                return _own or (not owner_only and perm in _perms)
            _jobs = {"/api/categories": lambda: _swr_peek("categories_list", 30, _categories_load, None)}
            if _can("stats"): _jobs["/api/dashboard"] = lambda: _dash_peek()
            if _can("orders"): _jobs["/api/orders"] = lambda: _swr_peek("orders_%s" % admin["id"], 30, lambda: _orders_load(admin), None)
            if _can("customers"): _jobs["/api/customers"] = lambda: _swr_peek("customers_list" if _own else "customers_list_helper", 30, lambda: _customers_load(admin), None)
            if _can("services"): _jobs["/api/subscriptions"] = lambda: _swr_peek("subs_%s" % admin["id"], 30, lambda: _subs_load(admin), None)
            if _can("coupons"): _jobs["/api/coupons"] = lambda: _swr_peek("coupons_list", 30, _coupons_load, None)
            if _can("broadcast"):
                _jobs["/api/admin/announcements"] = lambda: _swr_peek("ann_admin", 30, _ann_admin_load, None)
                _jobs["/api/broadcast/segments"] = lambda: _swr_peek("segments", 20, _segments_load, None)
            if _own:
                _jobs["/api/admins"] = lambda: _swr_peek("admins_list", 30, _admins_load, None)
                _jobs["/api/logs"] = lambda: _swr_peek("logs_list", 30, _logs_load, None)
                _jobs["/api/backups"] = lambda: _swr_peek("backups_list", 30, _backups_load, None)
            _out = {}
            for _k, _v in _jobs.items():
                try:
                    _val = _v()
                    if _val is not None:
                        _out[_k] = _val
                except BaseException:
                    pass
            return _out
        try:
            _extra = _ex_jobs()
        except BaseException:
            _extra = {}
    if "/api/categories" not in _extra:
        try:
            _catv = _swr_peek("categories_list", 30, _categories_load, None)
            if _catv is None:
                _seen = []
                for _p in (_vals.get("products") or {}).get("products") or []:
                    _cn = _p.get("category") or ""
                    if _cn and _cn not in _seen:
                        _seen.append(_cn)
                if _seen:
                    _catv = {"categories": [{"id": None, "name": _cn, "sort": _i * 10, "hidden": 0, "from_products": 1} for _i, _cn in enumerate(_seen)]}
            if _catv is not None:
                _extra["/api/categories"] = _catv
        except BaseException:
            pass
    if tg:
        def _prof_job():
            for _try in range(4):
                try:
                    _c = db()
                    _cu = _c.execute("SELECT * FROM customers WHERE telegram_id=?", (tg["id"],)).fetchone()
                    _c.close()
                    if _cu:
                        _cust_tg_cache[str(tg.get("id"))] = _cu
                        return _cached_swr("profile_%s" % _cu["id"], 30, lambda: _profile_load(_cu))
                    return None
                except BaseException:
                    time.sleep(4)
            return None
        _cu = _cust_tg_cache.get(str(tg.get("id")))
        if _cu:
            _pv = _swr_peek("profile_%s" % _cu["id"], 30, lambda: _profile_load(_cu), None)
            if not _pv:
                # Profile cache empty (just after an order or a restart):
                # load it with a short bounded wait so the Profile screen
                # still opens instantly from boot.
                try:
                    from concurrent.futures import ThreadPoolExecutor as _TPE
                    _ex = _TPE(max_workers=1)
                    _pv = _ex.submit(lambda: _cached_swr("profile_%s" % _cu["id"], 30, lambda: _profile_load(_cu))).result(timeout=1.2)
                    _ex.shutdown(wait=False)
                except BaseException:
                    _pv = None
            if _pv:
                _extra["/api/profile"] = _pv
        else:
            threading.Thread(target=_prof_job, daemon=True).start()
    _hdr = "admin=%d settings=%d me=%d products=%d ann=%d extra=%d total=%d" % (
        round((_t_admin - _t0) * 1000), _parts["settings"], _parts["me"],
        _parts["products"], _parts["ann"], round((time.perf_counter() - _t_parts_done) * 1000), round((time.perf_counter() - _t0) * 1000))
    if round((time.perf_counter() - _t0) * 1000) > 2000:
        print("BOOT LENTO:", _hdr)
    _payload = {"v": "20261214ff", "settings": _public_settings(_vals["settings"]), "me": _vals["me"],
            "products": _vals["products"],
            "announcements": _vals["ann"]["announcements"],
            "home_reviews": (_vals.get("home_reviews") or {}).get("home_reviews", []),
            "matches": _matches_list(_vals.get("settings") or {})}
    if _degraded:
        # Flag esplicito: i clienti nuovi distinguono "dati non ancora
        # arrivati" da "catalogo davvero vuoto"; i vecchi lo ignorano.
        _payload["degraded"] = True
        if not _prod_ok: _payload["products_pending"] = True
        if not _set_ok: _payload["settings_pending"] = True
        if not _DB_READY.is_set(): _payload["db_starting"] = True
    if _extra:
        _payload["extra"] = _extra
    return JSONResponse(_payload, headers={"X-Boot-Ms": _hdr})

@app.put("/api/settings")
def update_settings(body: SettingsIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _cache_bust("settings")
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    data = body.model_dump(exclude_none=True)
    # er: validazioni post giornaliero / contest (default spenti, termini owner)
    if "daily_post_channel" in data:
        _ch, _ch_err = _normalize_daily_channel(data["daily_post_channel"])
        if _ch_err: raise HTTPException(400, _ch_err)
        data["daily_post_channel"] = _ch
    if "daily_post_template" in data:
        data["daily_post_template"] = _clean_daily_template(data["daily_post_template"])
    if "daily_post_style" in data:
        data["daily_post_style"] = "elegant" if str(data["daily_post_style"] or "") == "elegant" else "neon"
    if "daily_post_hour" in data:
        try: _h = int(data["daily_post_hour"])
        except Exception: raise HTTPException(400, "Ora post giornaliero non valida")
        if not (0 <= _h <= 23): raise HTTPException(400, "Ora post giornaliero: usa 0-23")
        data["daily_post_hour"] = str(_h)
    if "daily_post_lead_hours" in data:
        try: _lh = int(data["daily_post_lead_hours"])
        except Exception: raise HTTPException(400, "Anticipo post giornaliero non valido")
        if not (1 <= _lh <= 6): raise HTTPException(400, "Anticipo post giornaliero: usa 1-6 ore")
        data["daily_post_lead_hours"] = str(_lh)
    if str(data.get("daily_post_enabled") or "") == "1" and not str(data.get("daily_post_channel") or "").strip():
        # canale gia salvato? controlla DB prima di rifiutare
        _c0 = db(); _saved = get_settings(_c0).get("daily_post_channel", ""); _c0.close()
        if not str(_saved or "").strip(): raise HTTPException(400, "Per attivare il post giornaliero inserisci prima il canale/gruppo e rendi il bot admin")
    if str(data.get("contest_enabled") or "") == "1":
        _c0 = db(); _st0 = get_settings(_c0); _c0.close()
        _title = str(data.get("contest_title", _st0.get("contest_title", "")) or "").strip()
        _prize = str(data.get("contest_prize", _st0.get("contest_prize", "")) or "").strip()
        if not _title or not _prize: raise HTTPException(400, "Per attivare il contest inserisci titolo e premio decisi da te")
    def _save():
        c = db()
        for k, v in data.items():
            if v != "" or k in ("matches_text","support_hours","support_hours_en","daily_post_channel","daily_post_template","contest_title","contest_title_en","contest_prize","contest_prize_en"): set_setting(c, k, v)
        log_admin(c, admin["username"], "settings_update", ",".join(data.keys()))
        c.commit(); st = get_settings(c); c.close()
        return st
    _st_saved = _db_retry(_save)
    _cache_bust("settings")  # ew: bust DOPO il commit, prima la GET poteva rileggere la copia vecchia
    _resp_cache["settings"] = (time.time(), _st_saved)
    return {"settings": _st_saved}

@app.get("/api/me")
def me(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin, tg = current_admin(authorization, x_telegram_init_data)
    return _me_core(admin, tg)

def _has_owner():
    def _load():
        c = db(); n = c.execute("SELECT COUNT(*) n FROM admins WHERE role='owner'").fetchone()["n"]; c.close(); return n > 0
    return _cached_swr("has_owner", 300, _load)

_me_cache = {}
def _me_core(admin, tg):
    _mk = (str(tg.get("id")) if tg else "", admin["id"] if admin else 0, str((tg or {}).get("_start_param") or ""))  # el: ogni link registra last-touch/storico, anche entro 10s
    _hit = _me_cache.get(_mk)
    if _hit and time.time() - _hit[0] < 10:
        return _hit[1]
    _res = _me_core_fresh(admin, tg)
    if len(_me_cache) > 500: _me_cache.clear()
    _me_cache[_mk] = (time.time(), _res)
    return _res

_direct_seen = {}
def _identity_bg(tg):
    # Scritture di identita in background: l'avvio non deve mai aspettare il database.
    try:
        _dl = _parse_deep_link((tg or {}).get("_start_param") or "")
        if _dl and _dl.get("channel"):
            _record_provenance(tg.get("id"), _dl["channel"], _dl["kind"] + ((":" + str(_dl["product_id"])) if _dl.get("product_id") else ""))
        elif tg and tg.get("id"):
            # ff: apertura senza link = first-touch Diretto esplicito
            # (throttle 1h per persona, niente scritture a ogni tap).
            _tid = str(tg.get("id")); _now = time.time()
            if _now - _direct_seen.get(_tid, 0) > 3600:
                _direct_seen[_tid] = _now
                if len(_direct_seen) > 2000: _direct_seen.clear()
                _record_provenance(_tid, "diretto", "diretto")
    except Exception:
        pass
    try:
        c = db()
        _nm = " ".join(x for x in [(tg.get("first_name") or "").strip(), (tg.get("last_name") or "").strip()] if x)
        _wrote = log_identity(c, str(tg.get("id")), _nm or None, tg.get("username"))
        if tg.get("username"):
            _ph = c.execute("SELECT id FROM customers WHERE name=? AND (telegram_id IS NULL OR telegram_id='')", ("@" + tg.get("username"),)).fetchone()
            if _ph and not c.execute("SELECT id FROM customers WHERE telegram_id=?", (str(tg.get("id")),)).fetchone():
                c.execute("UPDATE customers SET telegram_id=?, name=? WHERE id=?", (str(tg.get("id")), _nm or ("@" + tg.get("username")), _ph["id"])); _wrote = True
        if _wrote: c.commit()
        c.close()
    except BaseException:
        pass

def _me_core_fresh(admin, tg):
    has_owner = _has_owner()
    if tg:
        import threading as _th
        _th.Thread(target=_identity_bg, args=(dict(tg),), daemon=True).start()
    return {"admin": admin_public(admin), "telegram_user": tg, "has_owner": has_owner}

@app.post("/api/setup/owner")
def setup_owner(body: SetupOwner, x_telegram_init_data: Optional[str] = Header(None)):
    c = db()
    if c.execute("SELECT COUNT(*) n FROM admins WHERE role='owner'").fetchone()["n"] > 0:
        c.close(); raise HTTPException(409, "Proprietario già creato")
    if not SETUP_CODE:
        c.close(); raise HTTPException(503, "Setup non configurato: imposta SETUP_CODE nelle variabili d'ambiente")
    if not hmac.compare_digest(body.setup_code, SETUP_CODE):
        c.close(); raise HTTPException(403, "Codice di setup errato")
    tg = validate_init_data(x_telegram_init_data or "")
    tid = str(tg.get("id", "")) if tg else None
    if not tid and (not body.username.strip() or len(body.pin) < 6):
        c.close(); raise HTTPException(400, "Apri il negozio dal bot Telegram per collegare il tuo ID, oppure scegli nome utente e PIN di almeno 6 cifre")
    username = body.username.strip().lower() or "owner"
    has_pin = 1 if len(body.pin) >= 6 else 0
    pin_hash = hash_pin(body.pin) if has_pin else hash_pin(secrets.token_hex(16))
    try:
        cur = c.execute("INSERT INTO admins(username,name,pin_hash,role,seller_code,telegram_id,has_pin) VALUES(?,?,?,?,?,?,?)",
                        (username, body.name, pin_hash, "owner", "owner", tid, has_pin))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Nome utente già esistente")
    tok = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions(token,admin_id,expires) VALUES(?,?,?)", (tok, cur.lastrowid, int(time.time()) + 7*86400))
    c.commit(); admin = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone(); c.close(); _cache_bust("has_owner")
    return {"admin": admin_public(admin), "token": tok}

@app.post("/api/setup/bind-telegram")
def bind_telegram(body: BindTelegram, x_telegram_init_data: Optional[str] = Header(None)):
    # Collega l'ID Telegram corrente all'accesso proprietario esistente.
    # Richiede il codice di setup e un initData Telegram valido.
    tg = validate_init_data(x_telegram_init_data or "")
    if not tg or not tg.get("id"):
        raise HTTPException(400, "Apri il negozio dal bot Telegram per collegare il tuo ID")
    if not SETUP_CODE:
        raise HTTPException(503, "Setup non configurato: imposta SETUP_CODE nelle variabili d'ambiente")
    if not hmac.compare_digest(body.setup_code, SETUP_CODE):
        raise HTTPException(403, "Codice di setup errato")
    c = db()
    owner = c.execute("SELECT * FROM admins WHERE role='owner'").fetchone()
    if not owner:
        c.close(); raise HTTPException(409, "Proprietario non ancora creato")
    tid = str(tg["id"])
    # dn: bind una tantum. Se il proprietario e' gia' collegato a un
    # altro ID, il solo codice di setup non basta a rubare l'account:
    # il cambio si fa da Admin gia' autenticato.
    if owner["telegram_id"] and str(owner["telegram_id"]) != tid:
        c.close(); raise HTTPException(409, "Proprietario già collegato a un altro Telegram: accedi da Admin per cambiarlo")
    other = c.execute("SELECT * FROM admins WHERE telegram_id=? AND id<>?", (tid, owner["id"])).fetchone()
    if other:
        c.close(); raise HTTPException(409, "Questo ID Telegram è già collegato a un altro accesso")
    c.execute("UPDATE admins SET telegram_id=? WHERE id=?", (tid, owner["id"]))
    log_admin(c, owner["username"], "owner_bind_telegram", f"ID Telegram {tid} collegato")
    tok = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions(token,admin_id,expires) VALUES(?,?,?)", (tok, owner["id"], int(time.time()) + 7*86400))
    c.commit(); admin = c.execute("SELECT * FROM admins WHERE id=?", (owner["id"],)).fetchone(); c.close()
    return {"admin": admin_public(admin), "token": tok}

LOGIN_FAILS = {}
@app.post("/api/auth/login")
def login(body: Login, request: Request):
    key = (body.username.strip().lower(), (request.headers.get("cf-connecting-ip") or (request.client.host if request.client else "")).strip())
    now = int(time.time())
    fails = [t for t in LOGIN_FAILS.get(key, []) if now - t < 300]
    if len(fails) >= 5:
        raise HTTPException(429, "Troppi tentativi: riprova tra 5 minuti")
    c = db()
    r = c.execute("SELECT * FROM admins WHERE username=? AND active=1", (body.username.strip().lower(),)).fetchone()
    if not r or not r["has_pin"]:
        check_pin(body.pin, hash_pin("dummy-pin-timing"))  # dn: stesso tempo per utenti inesistenti
        fails.append(now); LOGIN_FAILS[key] = fails
        c.close(); raise HTTPException(401, "Nome utente o PIN errati")
    if not check_pin(body.pin, r["pin_hash"]):
        fails.append(now); LOGIN_FAILS[key] = fails
        c.close(); raise HTTPException(401, "Nome utente o PIN errati")
    LOGIN_FAILS.pop(key, None)
    tok = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions(token,admin_id,expires) VALUES(?,?,?)", (tok, r["id"], int(time.time()) + 7*86400))
    log_admin(c, r["username"], "admin_login", "accesso Admin con PIN")
    c.commit(); c.close()
    return {"token": tok, "admin": admin_public(r)}

@app.patch("/api/me/pin")
def set_my_pin(body: PinIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    c = db()
    if body.pin:
        if len(body.pin) < 6: c.close(); raise HTTPException(400, "PIN di almeno 6 cifre")
        c.execute("UPDATE admins SET pin_hash=?, has_pin=1 WHERE id=?", (hash_pin(body.pin), admin["id"]))
    else:
        c.execute("UPDATE admins SET pin_hash=?, has_pin=0 WHERE id=?", (hash_pin(secrets.token_hex(16)), admin["id"]))
    # dn: cambio PIN = revoca delle sessioni esistenti (tranne eventuale corrente)
    _cur_tok = authorization[7:] if authorization and authorization.startswith("Bearer ") else ""
    c.execute("DELETE FROM sessions WHERE admin_id=? AND token<>?", (admin["id"], _cur_tok))
    log_admin(c, admin["username"], "pin_change", "PIN impostato" if body.pin else "PIN rimosso")
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (admin["id"],)).fetchone(); c.close()
    if r and r["telegram_id"]: _admin_cache.pop(str(r["telegram_id"]), None)
    return {"admin": admin_public(r)}

@app.get("/api/products")
def products(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin, _ = current_admin(authorization, x_telegram_init_data)
    return _products_core(admin)

def _products_core(admin):
    if not (admin and admin["role"] == "owner"):
        return _cached_swr("products_pub", 60, lambda: _products_load(None))
    return _cached_swr("products_owner", 30, lambda: _products_load(admin))

def _products_load(admin):
    c = db()
    if admin and admin["role"] == "owner":
        rows = c.execute("SELECT p.* FROM products p LEFT JOIN categories cat ON cat.name=p.category ORDER BY COALESCE(cat.sort,999), p.id").fetchall()
    else:
        # Public catalog: never show nameless or 0 € rows (e.g. leftover tests).
        rows = c.execute("SELECT p.* FROM products p LEFT JOIN categories cat ON cat.name=p.category WHERE p.visible=1 AND TRIM(p.name)<>'' AND p.price_cents>0 ORDER BY COALESCE(cat.sort,999), p.id").fetchall()
    sales = {r["product_id"]: int(r["q"] or 0) for r in c.execute("SELECT oi.product_id, COUNT(DISTINCT oi.order_id) q FROM order_items oi JOIN orders o ON o.id=oi.order_id WHERE o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova' GROUP BY oi.product_id").fetchall()}
    try: alerts = {r["product_id"]: int(r["n"] or 0) for r in c.execute("SELECT product_id, COUNT(*) n FROM restock_alerts WHERE notified=0 GROUP BY product_id").fetchall()}
    except Exception: alerts = {}
    try: palerts = {r["product_id"]: int(r["n"] or 0) for r in c.execute("SELECT product_id, COUNT(*) n FROM price_alerts WHERE notified=0 GROUP BY product_id").fetchall()}
    except Exception: palerts = {}
    try: _raw = {r["product_id"]: (float(r["a"] or 0), int(r["n"] or 0)) for r in c.execute("SELECT product_id, AVG(stars) a, COUNT(*) n FROM reviews WHERE visible=1 GROUP BY product_id").fetchall()}
    except Exception: _raw = {}
    ratings = {}
    for r in rows:
        _ss = float(r["seed_stars"] or 0) if "seed_stars" in r.keys() else 0
        _sc = int(r["seed_count"] or 0) if "seed_count" in r.keys() else 0
        _a, _n = _raw.get(r["id"], (0, 0))
        _tot = _sc + _n
        ratings[r["id"]] = (round((_ss * _sc + _a * _n) / _tot, 1) if _tot else 0, _tot)
    c.close()
    out = {"products": [dict(r) | {"visible": bool(r["visible"]), "plans": parse_plans(r), "credit_tiers": parse_tiers(r), "sales": sales.get(r["id"], 0) + (int(r["seed_sales"] or 0) if "seed_sales" in r.keys() else 0), "alerts": alerts.get(r["id"], 0), "price_alerts": palerts.get(r["id"], 0), "rating_avg": ratings.get(r["id"], (0, 0))[0], "rating_count": ratings.get(r["id"], (0, 0))[1]} for r in rows]}
    return out

def translate_it_en(text):
    text = (text or "").strip()
    if not text: return ""
    try:
        import httpx
        r = httpx.get("https://api.mymemory.translated.net/get", params={"q": text[:450], "langpair": "it|en"}, timeout=8, trust_env=False)
        d = r.json()
        out = ((d.get("responseData") or {}).get("translatedText") or "").strip()
        if out and not any(x in out.upper() for x in ("INVALID", "QUERY LENGTH", "MYMEMORY", "WARNING", "QUOTA")): return out
    except Exception:
        pass
    return ""

class TranslateIn(BaseModel):
    text: str = ""

@app.post("/api/translate")
def translate_ep(body: TranslateIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    return {"text": translate_it_en(body.text)}


def _validate_offer(body, tiers):
    """Offerta a tempo: default OFF, mai sui crediti, scadenza futura."""
    kind = str(getattr(body, "offer_kind", "") or "").strip().lower()
    val = int(getattr(body, "offer_value", 0) or 0)
    ends = int(getattr(body, "offer_ends_at", 0) or 0)
    if kind not in ("percent", "fixed") or val <= 0:
        return "", 0, 0
    if tiers:
        raise HTTPException(400, "L'offerta a tempo non si applica ai crediti")
    if kind == "percent" and not (1 <= val <= 90):
        raise HTTPException(400, "Sconto percentuale: usa un valore tra 1 e 90")
    if ends <= int(time.time()):
        raise HTTPException(400, "La scadenza dell'offerta deve essere nel futuro")
    return kind, val, ends

@app.post("/api/products")
def create_product(body: ProductIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _cache_bust("products_pub"); _cache_bust("products_owner")
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    if body.description and not body.description_en: body.description_en = translate_it_en(body.description)
    validate_product_input(body)
    c = db()
    plans = clean_plans(body.plans); tiers = clean_tiers(body.credit_tiers)
    if tiers: plans = []
    price = min(pl["price_cents"] for pl in plans) if plans else ((credit_total(tiers, body.credit_mode, tiers[0]["min"]) or tiers[0]["unit_cents"] * tiers[0]["min"]) if tiers else body.price_cents)
    dur = plans[0]["days"] if plans else body.duration_days
    stock = -1 if tiers else body.stock
    _cat = _normalize_category(c, body.category)
    _seed = (max(0.0, min(5.0, float(body.seed_stars or 0))), max(0, int(body.seed_count or 0)), max(0, int(body.seed_sales or 0)), int(body.trial_hours or 0))
    _ok, _ov, _oe = _validate_offer(body, tiers)
    try:
        cur = c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,category,stock,photo_url,visible,created_at,duration_days,plans,credit_tiers,credit_mode,description_en,seed_stars,seed_count,seed_sales,trial_hours,guide_text,maint_on,maint_text,offer_kind,offer_value,offer_ends_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (body.name, price, body.compare_at_cents, body.description, _cat, stock, body.photo_url, int(body.visible), int(time.time()), dur, json.dumps(plans), json.dumps(tiers), body.credit_mode if body.credit_mode in ("fasce", "tranche") else "fasce", body.description_en, *_seed, (body.guide_text or "")[:2000], int(bool(body.maint_on)), (body.maint_text or "")[:300], _ok, _ov, _oe))
    except Exception:
        cur = c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,category,stock,photo_url,visible,created_at,duration_days,plans,credit_tiers,credit_mode,description_en) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (body.name, price, body.compare_at_cents, body.description, _cat, stock, body.photo_url, int(body.visible), int(time.time()), dur, json.dumps(plans), json.dumps(tiers), body.credit_mode if body.credit_mode in ("fasce", "tranche") else "fasce", body.description_en))
        # ei: il fallback non deve perdere l'offerta in silenzio
        try:
            c.execute("UPDATE products SET offer_kind=?,offer_value=?,offer_ends_at=? WHERE id=?", (_ok, _ov, _oe, cur.lastrowid))
        except Exception:
            if _ok: c.close(); raise HTTPException(503, "Offerta non salvata: riprova tra qualche secondo")
    log_admin(c, admin["username"], "product_create", body.name)
    c.commit(); r = c.execute("SELECT * FROM products WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    if r and int(r["visible"] or 0):
        threading.Thread(target=_notify_new_product, args=(int(r["id"]), str(r["name"])), daemon=True).start()
    _cache_bust("categories_list")
    return dict(r) | {"visible": bool(r["visible"])}

_view_seen = {}
_view_seen_mu = threading.Lock()
@app.post("/api/products/{pid}/view")
def product_view(pid: int, request: Request, x_telegram_init_data: Optional[str] = Header(None)):
    _who = ""
    try:
        tg = validate_init_data(x_telegram_init_data or "")
        if tg and tg.get("id"):
            _who = "tg:" + str(tg["id"])
            c0 = db()
            _own = c0.execute("SELECT telegram_id FROM admins WHERE role='owner' AND active=1").fetchone()
            c0.close()
            if _own and str(_own["telegram_id"] or "") == str(tg["id"]):
                return {"ok": True, "skipped": "owner"}
    except Exception:
        pass
    if not _who:
        _who = "ip:" + ((request.client.host if request.client else "?") or "?")
    _now_v = time.time()
    with _view_seen_mu:
        if len(_view_seen) > 5000:
            for _k in [k for k, v in list(_view_seen.items()) if _now_v - v > 86400]:
                _view_seen.pop(_k, None)
        _key = (_who, int(pid))
        if _now_v - _view_seen.get(_key, 0) < 3600:
            return {"ok": True, "skipped": "dedupe"}
        _view_seen[_key] = _now_v
    c = db(); c.execute("UPDATE products SET views=COALESCE(views,0)+1 WHERE id=?", (pid,)); c.commit(); c.close()
    return {"ok": True}

@app.post("/api/products/{pid}/notify-me")
def notify_me(pid: int, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db()
    pr = c.execute("SELECT id, stock FROM products WHERE id=?", (pid,)).fetchone()
    if not pr: c.close(); raise HTTPException(404, "Prodotto non trovato")
    if int(pr["stock"] or 0) != 0: c.close(); return {"ok": True, "already": False, "available": True}
    tid = str(cust["telegram_id"])
    ex = c.execute("SELECT id FROM restock_alerts WHERE product_id=? AND telegram_id=? AND notified=0", (pid, tid)).fetchone()
    if not ex:
        c.execute("INSERT INTO restock_alerts(product_id,customer_id,telegram_id,created_at) VALUES(?,?,?,?)", (pid, cust["id"], tid, int(time.time())))
    c.commit(); c.close(); return {"ok": True, "already": bool(ex)}

def _prod_min_eff_cents(pr, st=None):
    """Prezzo effettivo minimo (piani o prezzo fisso, offerta inclusa); crediti esclusi."""
    try:
        plans = json.loads(pr["plans"] or "[]") if "plans" in pr.keys() else []
    except Exception:
        plans = []
    prices = [int(pl.get("price_cents") or 0) for pl in plans if int(pl.get("price_cents") or 0) > 0]
    base = min(prices) if prices else int(pr["price_cents"] or 0)
    if base <= 0: return 0
    try:
        return int(_eff_price(dict(pr), base, st or {}))
    except Exception:
        return base

@app.post("/api/products/{pid}/price-alert")
def price_alert(pid: int, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db()
    try:
        c.execute("CREATE TABLE IF NOT EXISTS price_alerts(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT NOT NULL, base_cents INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0)")
        pr = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not pr: raise HTTPException(404, "Prodotto non trovato")
        try:
            if json.loads(pr["credit_tiers"] or "[]"): raise HTTPException(400, "Avviso prezzo non disponibile per i crediti")
        except HTTPException: raise
        except Exception: pass
        base = _prod_min_eff_cents(pr)
        tid = str(cust["telegram_id"])
        ex = c.execute("SELECT id FROM price_alerts WHERE product_id=? AND telegram_id=? AND notified=0", (pid, tid)).fetchone()
        if ex:
            c.execute("UPDATE price_alerts SET base_cents=? WHERE id=?", (base, ex["id"]))
        else:
            c.execute("INSERT INTO price_alerts(product_id,customer_id,telegram_id,base_cents,created_at) VALUES(?,?,?,?,?)", (pid, cust["id"], tid, base, int(time.time())))
        c.commit(); return {"ok": True, "already": bool(ex), "base_cents": base}
    finally:
        c.close()

@app.delete("/api/products/{pid}/price-alert")
def price_alert_off(pid: int, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db()
    try:
        c.execute("DELETE FROM price_alerts WHERE product_id=? AND telegram_id=? AND notified=0", (pid, str(cust["telegram_id"])))
        c.commit(); return {"ok": True}
    except Exception:
        return {"ok": True}
    finally:
        c.close()

class EventReminderIn(BaseModel):
    ts: int
    teams: str
    comp: str = ""
    sport: str = "calcio"

class EventCalendarIn(BaseModel):
    ts: int
    teams: str
    comp: str = ""
    sport: str = "calcio"
    lang: str = "it"

@app.post("/api/events/calendar-file")
def event_calendar_file(body: EventCalendarIn, x_telegram_init_data: Optional[str] = Header(None)):
    # eo: il foglio di condivisione iOS non mostra Calendario per gli .ics:
    # il bot manda il file in chat, l'utente lo tocca e iOS aggiunge l'evento.
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    if cust["blocked"]: raise HTTPException(403, "Non puoi usare questa funzione. Contatta il proprietario del negozio.")
    now = int(time.time()); ts = int(body.ts or 0)
    teams = " ".join(str(body.teams or "").split())[:120]
    comp = " ".join(str(body.comp or "").split())[:120]
    sport = str(body.sport or "calcio").strip()[:12] or "calcio"
    if sport not in _SPORT_ICON: sport = "calcio"
    if not teams or ts < now - 86400 or ts > now + 366 * 86400:
        raise HTTPException(400, "Evento non valido")
    if not _rate_ok(f"evcaluser:{cust['telegram_id']}", 10):
        raise HTTPException(429, "Troppe richieste, riprova tra poco")
    if not BOT_TOKEN: raise HTTPException(503, "Bot non disponibile")
    en = str(body.lang or "").lower().startswith("en")
    ics, slug = _ics_body(ts, teams, comp, body.lang, sport)
    icon = _SPORT_ICON[sport]
    caption = (f"📅 {icon} {teams}" + (f" · {comp}" if comp else "") + "\n" +
               ("Tap the file to add the match to your phone calendar. Reminder 15 minutes before."
                if en else "Tocca il file per aggiungere la partita al calendario del telefono. Promemoria 15 minuti prima."))
    try:
        import httpx
        r = httpx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
                       data={"chat_id": str(cust["telegram_id"]), "caption": caption},
                       files={"document": (f"{slug}.ics", ics.encode("utf-8"), "text/calendar")},
                       timeout=15)
        if r.status_code != 200:
            raise HTTPException(502, "Invio non riuscito")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Invio non riuscito")
    return {"ok": True}

@app.post("/api/events/reminder")
def event_reminder_toggle(body: EventReminderIn, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    if cust["blocked"]: raise HTTPException(403, "Non puoi usare questa funzione. Contatta il proprietario del negozio.")
    now = int(time.time()); ts = int(body.ts or 0)
    teams = str(body.teams or "").strip()[:80]
    comp = str(body.comp or "").strip()[:40]
    sport = str(body.sport or "calcio").strip()[:12] or "calcio"
    if not teams or ts < now - 3600 or ts > now + 30 * 86400:
        raise HTTPException(400, "Evento non valido")
    tid = str(cust["telegram_id"])
    c = db()
    try:
        ex = c.execute("SELECT id, sent FROM event_reminders WHERE telegram_id=? AND ts=? AND teams=?", (tid, ts, teams)).fetchone()
        if ex and not int(ex["sent"] or 0):
            c.execute("DELETE FROM event_reminders WHERE id=?", (ex["id"],)); c.commit()
            return {"ok": True, "on": False}
        if ex:
            c.execute("DELETE FROM event_reminders WHERE id=?", (ex["id"],))
        if ts <= now:
            c.commit(); raise HTTPException(400, "Evento già iniziato")
        n = c.execute("SELECT COUNT(*) n FROM event_reminders WHERE telegram_id=? AND sent=0 AND ts>?", (tid, now)).fetchone()["n"]
        if int(n or 0) >= 20:
            c.commit(); raise HTTPException(400, "Hai già 20 promemoria attivi: rimuovine uno prima")
        c.execute("INSERT INTO event_reminders(telegram_id,ts,teams,comp,sport,created_at) VALUES(?,?,?,?,?,?)", (tid, ts, teams, comp, sport, now))
        c.commit()
        return {"ok": True, "on": True}
    finally:
        c.close()

_SPORT_IC = {"calcio": "⚽", "basket": "🏀", "tennis": "🎾", "motori": "🏎️"}
def _event_reminders_run(now=None):
    """Invia i promemoria evento 15 min prima dell'inizio. Claim atomico
    sent=0->1 prima dell'invio: nessun doppio invio tra riavvii."""
    now = int(now or time.time()); sent_n = 0
    c = db()
    try:
        c.execute("DELETE FROM event_reminders WHERE ts<?", (now - 86400,))
        rows = c.execute("SELECT er.*, cu.lang clang, COALESCE(cu.blocked,0) blocked FROM event_reminders er LEFT JOIN customers cu ON cu.telegram_id=er.telegram_id WHERE er.sent=0 AND er.ts<=? AND er.ts>? ORDER BY er.ts LIMIT 100", (now + 900, now - 1800)).fetchall()
        c.commit()
    finally:
        c.close()
    for r in rows:
        c = db()
        try:
            claim = c.execute("UPDATE event_reminders SET sent=1 WHERE id=? AND sent=0 RETURNING id", (r["id"],)).fetchone()
            c.commit()
        finally:
            c.close()
        if not claim or int(r["blocked"] or 0):
            continue
        en = (r["clang"] or "it") == "en"
        ic = _SPORT_IC.get(r["sport"] or "calcio", "📅")
        comp = (" (" + esc_html(r["comp"]) + ")") if r["comp"] else ""
        msg = (f"🔔 <b>Starting in 15 minutes:</b> {ic} {esc_html(r['teams'])}{comp} — watch it on our live services 📺" if en else
               f"🔔 <b>Tra 15 minuti:</b> {ic} {esc_html(r['teams'])}{comp} — guardala sui nostri servizi live 📺")
        if notify_telegram(r["telegram_id"], msg):
            sent_n += 1
        elif int(r["ts"]) > now + 120:
            c = db(); c.execute("UPDATE event_reminders SET sent=0 WHERE id=?", (r["id"],)); c.commit(); c.close()
    if sent_n: _log_event("sistema", "event_reminders_sent", f"{sent_n} promemoria evento inviati")
    return sent_n

def _event_reminder_loop():
    time.sleep(20)
    while True:
        try:
            _event_reminders_run()
        except BaseException:
            pass
        time.sleep(60)

class TrialIn(BaseModel):
    product_id: int

_trial_locks = {}
_trial_locks_mu = threading.Lock()
def _cust_lock(key):
    with _trial_locks_mu:
        lk = _trial_locks.get(key)
        if lk is None:
            if len(_trial_locks) > 2000: _trial_locks.clear()
            lk = threading.Lock(); _trial_locks[key] = lk
        return lk

@app.post("/api/trial")
def request_trial(body: TrialIn, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram per la prova gratuita")
    _lk = _cust_lock("trial:%s" % cust["id"])
    if not _lk.acquire(timeout=10):
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    try:
        return _request_trial_inner(body, cust, tg)
    finally:
        _lk.release()

def _request_trial_inner(body, cust, tg):
    def _fn():
        c = db()
        if cust["blocked"]: c.close(); raise HTTPException(403, "Non puoi effettuare ordini. Contatta il proprietario del negozio.")
        _pend = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status IN ('In attesa','Da verificare')", (cust["id"],)).fetchone()["n"]
        if _pend >= 5: c.close(); raise HTTPException(429, "Hai già 5 ordini in attesa: completa o annulla uno di quelli prima di ordinarne altri")
        pr = c.execute("SELECT * FROM products WHERE id=? AND visible=1", (body.product_id,)).fetchone()
        if not pr: c.close(); raise HTTPException(404, "Prodotto non trovato")
        if ("maint_on" in pr.keys() and int(pr["maint_on"] or 0)): c.close(); raise HTTPException(400, "Servizio in manutenzione al momento: la prova gratuita non è disponibile, riprova più tardi")
        if int(pr["stock"] or 0) == 0: c.close(); raise HTTPException(400, "Prodotto esaurito al momento: la prova gratuita non è disponibile")
        _th = int(pr["trial_hours"] or 0) if "trial_hours" in pr.keys() else 0
        if _th == 0: c.close(); raise HTTPException(400, "Prova gratuita non disponibile per questo prodotto")
        _ex = c.execute("SELECT o.id FROM orders o JOIN order_items oi ON oi.order_id=o.id WHERE o.customer_id=? AND oi.product_id=? AND oi.plan_label LIKE 'Prova%' AND o.status NOT IN ('Annullato','Rifiutato','Rimborsato')", (cust["id"], body.product_id)).fetchone()
        if _ex: c.close(); raise HTTPException(400, "Hai già usato la prova gratuita per questo prodotto")
        _act = c.execute("SELECT id FROM subscriptions WHERE customer_id=? AND product_id=? AND status='active' AND expires_at>?", (cust["id"], body.product_id, int(time.time()))).fetchone()
        if _act: c.close(); raise HTTPException(400, "Hai già questo servizio attivo")
        _lbl = "Prova gratuita" if _th == -1 else (f"Prova { _th} ora" if _th == 1 else f"Prova {_th} ore")
        _code = _new_order_code(c)
        cur = c.execute("INSERT INTO orders(customer_id,customer_name,total_cents,status,created_at,public_code,payment_method) VALUES(?,?,?,?,?,?,?)",
                        (cust["id"], cust["name"] or "Cliente", 0, "In attesa", int(time.time()), _code, "prova"))
        oid = cur.lastrowid
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty,duration_days,plan_days,plan_label) VALUES(?,?,?,?,?,?,?,?)",
                  (oid, body.product_id, pr["name"], 0, 1, 0, 0, _lbl))
        c.commit()
        o = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        c.close()
        return o, pr, _lbl
    o, pr, _lbl = _db_retry(_fn)
    _bust_lists()
    # Avvisa il proprietario con gli stessi tasti ordine del bot
    # (ordok_/orddone_/ordcanc_); il cliente riceve conferma.
    try:
        owner_chat = _owner_chat_id()
        _who = esc_html(cust["name"] or "Cliente")
        _un = ("@" + esc_html(str(tg.get("username") or ""))) if tg and tg.get("username") else ""
        _tid_txt = f"\n🆔 ID Telegram: <code>{cust['telegram_id']}</code>" if cust["telegram_id"] else ""
        _msg = f"🎁 <b>Richiesta prova gratuita #{_ocode(o)}</b>\n\n👤 {_who} {_un}{_tid_txt}\n📺 {esc_html(pr['name'])} · {_lbl}\n\n«Presa in carico» avvisa il cliente che la prova non è ancora partita (il tempo non scorre). «Completa» la attiva e fa partire il tempo: premilo quando gli dai le credenziali."
        _kb = {"inline_keyboard": [[{"text": "✅ Presa in carico", "callback_data": f"ordok_{o['id']}"}, {"text": "🎉 Completa (attiva)", "callback_data": f"orddone_{o['id']}"}, {"text": "❌ Annulla", "callback_data": f"ordcanc_{o['id']}"}]]}
        if owner_chat: notify_telegram(owner_chat, _msg, _kb)
    except Exception:
        pass
    try:
        _en = tg_lang(tg) == "en"
        _thv = int(pr["trial_hours"] or 0) if "trial_hours" in pr.keys() else 0
        _lbl_en = "Free trial" if _thv == -1 else (f"{_thv}-hour free trial" if _thv == 1 else f"{_thv}-hour free trial")
        notify_telegram(str(cust["telegram_id"]), f"🎁 <b>Free trial requested!</b>\n{esc_html(pr['name'])} · {_lbl_en}\n\nMessage us in support to activate it." if _en else f"🎁 <b>Prova gratuita richiesta!</b>\n{esc_html(pr['name'])} · {_lbl}\n\nScrivici in assistenza per attivarla.")
    except Exception:
        pass
    return {"ok": True, "order_id": o["id"], "code": _ocode(o)}

@app.patch("/api/products/{pid}")
def patch_product(pid: int, body: ProductIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _cache_bust("products_pub"); _cache_bust("products_owner")
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    if body.description and not body.description_en: body.description_en = translate_it_en(body.description)
    validate_product_input(body)
    c = db()
    plans = clean_plans(body.plans); tiers = clean_tiers(body.credit_tiers)
    if tiers: plans = []
    price = min(pl["price_cents"] for pl in plans) if plans else ((credit_total(tiers, body.credit_mode, tiers[0]["min"]) or tiers[0]["unit_cents"] * tiers[0]["min"]) if tiers else body.price_cents)
    dur = plans[0]["days"] if plans else body.duration_days
    stock = -1 if tiers else body.stock
    _old = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
    _cat = _normalize_category(c, body.category)
    _seed = (max(0.0, min(5.0, float(body.seed_stars or 0))), max(0, int(body.seed_count or 0)), max(0, int(body.seed_sales or 0)), int(body.trial_hours or 0))
    _ok, _ov, _oe = _validate_offer(body, tiers)
    try:
        c.execute("UPDATE products SET name=?,price_cents=?,compare_at_cents=?,description=?,category=?,stock=?,photo_url=?,visible=?,duration_days=?,plans=?,credit_tiers=?,credit_mode=?,description_en=?,seed_stars=?,seed_count=?,seed_sales=?,trial_hours=?,guide_text=?,maint_on=?,maint_text=?,offer_kind=?,offer_value=?,offer_ends_at=? WHERE id=?",
                  (body.name, price, body.compare_at_cents, body.description, _cat, stock, body.photo_url, int(body.visible), dur, json.dumps(plans), json.dumps(tiers), body.credit_mode if body.credit_mode in ("fasce", "tranche") else "fasce", body.description_en, *_seed, (body.guide_text or "")[:2000], int(bool(body.maint_on)), (body.maint_text or "")[:300], _ok, _ov, _oe, pid))
    except Exception:
        c.execute("UPDATE products SET name=?,price_cents=?,compare_at_cents=?,description=?,category=?,stock=?,photo_url=?,visible=?,duration_days=?,plans=?,credit_tiers=?,credit_mode=?,description_en=? WHERE id=?",
                  (body.name, price, body.compare_at_cents, body.description, _cat, stock, body.photo_url, int(body.visible), dur, json.dumps(plans), json.dumps(tiers), body.credit_mode if body.credit_mode in ("fasce", "tranche") else "fasce", body.description_en, pid))
        # ei: il fallback non deve perdere l'offerta in silenzio
        try:
            c.execute("UPDATE products SET offer_kind=?,offer_value=?,offer_ends_at=? WHERE id=?", (_ok, _ov, _oe, pid))
        except Exception:
            c.close(); raise HTTPException(503, "Offerta non salvata: riprova tra qualche secondo")
    _chg = []
    if _old:
        if str(_old["name"] or "") != body.name: _chg.append("nome")
        if int(_old["price_cents"] or 0) != int(price or 0): _chg.append(f"prezzo {eur_fmt(int(_old['price_cents'] or 0))} → {eur_fmt(int(price or 0))}")
        if int(_old["stock"] or 0) != int(stock or 0): _chg.append(f"stock {_old['stock']} → {stock}")
        if int(_old["visible"] or 0) != int(bool(body.visible)): _chg.append("visibile" if body.visible else "nascosto")
        if "maint_on" in _old.keys() and int(_old["maint_on"] or 0) != int(bool(body.maint_on)): _chg.append("manutenzione on" if body.maint_on else "manutenzione off")
        if "offer_kind" in _old.keys() and (str(_old["offer_kind"] or ""), int(_old["offer_value"] or 0), int(_old["offer_ends_at"] or 0)) != (_ok, _ov, _oe): _chg.append("offerta a tempo " + (f"{_ok} {_ov}" if _ok else "rimossa"))
        if "trial_hours" in _old.keys() and int(_old["trial_hours"] or 0) != int(body.trial_hours or 0): _chg.append(f"prova {body.trial_hours}h")
    log_admin(c, admin["username"], "product_update", body.name + ((" · " + ", ".join(_chg)) if _chg else ""))
    if _old and int(_old["stock"] or 0) == 0 and stock != 0:
        try:
            _restock_rows = c.execute("SELECT ra.*, cu.lang clang FROM restock_alerts ra LEFT JOIN customers cu ON cu.id=ra.customer_id WHERE ra.product_id=? AND ra.notified=0", (pid,)).fetchall()
            _restock_sent = 0
            for a in _restock_rows:
                _en = (a["clang"] or "it") == "en"
                if notify_telegram(a["telegram_id"], (f"🔔 <b>Back in stock!</b>\n\n<b>{esc_html(body.name)}</b> is available again in the shop." if _en else f"🔔 <b>Di nuovo disponibile!</b>\n\n<b>{esc_html(body.name)}</b> è tornato disponibile nel negozio."), {"inline_keyboard": [[{"text": "🛍️ Open the shop" if _en else "🛍️ Apri il negozio", "web_app": {"url": PUBLIC_URL + "/?add=" + str(pid)}}]]} if PUBLIC_URL else None): _restock_sent += 1
            if _restock_rows: log_admin(c, "sistema", "restock_alerts_sent", f"{body.name}: {_restock_sent}/{len(_restock_rows)} avvisi disponibilità")
            c.execute("DELETE FROM restock_alerts WHERE product_id=? AND notified=0", (pid,))
        except Exception: pass
    # eq: avviso calo prezzo (prezzo effettivo minimo sceso sotto la base registrata)
    try:
        c.execute("CREATE TABLE IF NOT EXISTS price_alerts(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT NOT NULL, base_cents INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0)")
        _newrow = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        _newmin = _prod_min_eff_cents(_newrow) if _newrow else 0
        if _newmin > 0:
            _price_rows = c.execute("SELECT pa.*, cu.lang clang FROM price_alerts pa LEFT JOIN customers cu ON cu.id=pa.customer_id WHERE pa.product_id=? AND pa.notified=0 AND pa.base_cents>?", (pid, _newmin)).fetchall()
            _price_sent = 0
            for a in _price_rows:
                _en = (a["clang"] or "it") == "en"
                _sent = notify_telegram(a["telegram_id"], (f"🔔 <b>Price drop!</b>\n\n<b>{esc_html(body.name)}</b> now starts at <b>{eur_fmt(_newmin)}</b> (was {eur_fmt(int(a['base_cents']))})." if _en else f"🔔 <b>Prezzo calato!</b>\n\n<b>{esc_html(body.name)}</b> ora parte da <b>{eur_fmt(_newmin)}</b> (prima {eur_fmt(int(a['base_cents']))})."), {"inline_keyboard": [[{"text": "🛍️ Open the shop" if _en else "🛍️ Apri il negozio", "web_app": {"url": PUBLIC_URL + "/?dl=dl_p_" + str(pid) + "_c-prezzo"}}]]} if PUBLIC_URL else None)
                if _sent: _price_sent += 1; c.execute("DELETE FROM price_alerts WHERE id=?", (a["id"],))
                else: c.execute("UPDATE price_alerts SET base_cents=? WHERE id=?", (_newmin, a["id"]))
            if _price_rows: log_admin(c, "sistema", "price_alerts_sent", f"{body.name}: {_price_sent}/{len(_price_rows)} avvisi calo prezzo a {eur_fmt(_newmin)}")
    except Exception: pass
    c.commit(); r = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone(); c.close()
    _cache_bust("categories_list")
    if not r: raise HTTPException(404, "Prodotto non trovato")
    return dict(r) | {"visible": bool(r["visible"])}

class PhotoIn(BaseModel):
    data_url: str

class ImportIn(BaseModel):
    text: str

@app.post("/api/products/import")
def import_products(body: ImportIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    created = 0; errors = []
    c = db()
    for ln, line in enumerate((body.text or "").splitlines(), 1):
        line = line.strip()
        if not line: continue
        parts = [x.strip() for x in line.split("|")]
        if len(parts) < 3: errors.append(f"Riga {ln}: servono almeno Nome | Categoria | Prezzo"); continue
        name, cat = parts[0], _normalize_category(c, parts[1])
        try: price = int(round(float(parts[2].replace(",", ".")) * 100))
        except Exception: errors.append(f"Riga {ln}: prezzo non valido"); continue
        if not name or price <= 0: errors.append(f"Riga {ln}: nome o prezzo mancante"); continue
        dur = 0; desc = ""
        if len(parts) > 3:
            try: dur = int(parts[3])
            except Exception: dur = 0
        if len(parts) > 4: desc = parts[4]
        c.execute("INSERT INTO products(name,price_cents,description,category,stock,photo_url,visible,created_at,duration_days) VALUES(?,?,?,?,?,?,?,?,?)",
                  (name, price, desc, cat, -1, "", 1, int(time.time()), dur))
        created += 1
    if created: log_admin(c, admin["username"], "products_import", str(created))
    c.commit(); c.close()
    _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
    return {"created": created, "errors": errors}

@app.post("/api/products/{pid}/photo")
def upload_photo(pid: int, body: PhotoIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    mime, raw = _decode_image(body.data_url, max_bytes=800_000)
    c = db()
    if not c.execute("SELECT id FROM products WHERE id=?", (pid,)).fetchone(): c.close(); raise HTTPException(404, "Prodotto non trovato")
    c.execute("INSERT INTO product_photos(product_id,mime,data,updated_at) VALUES(?,?,?,?) ON CONFLICT(product_id) DO UPDATE SET mime=excluded.mime, data=excluded.data, updated_at=excluded.updated_at", (pid, mime, raw, int(time.time())))
    url = f"/api/photos/{pid}?v={int(time.time())}"
    c.execute("UPDATE products SET photo_url=? WHERE id=?", (url, pid))
    log_admin(c, admin["username"], "product_photo", str(pid))
    c.commit(); c.close()
    return {"ok": True, "photo_url": url}

@app.delete("/api/products/{pid}/photo")
def delete_photo(pid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    c = db(); _pr = c.execute("SELECT name FROM products WHERE id=?", (pid,)).fetchone()
    c.execute("DELETE FROM product_photos WHERE product_id=?", (pid,))
    c.execute("UPDATE products SET photo_url='' WHERE id=?", (pid,))
    log_admin(c, admin["username"], "product_photo_delete", (_pr["name"] if _pr else f"prodotto {pid}"))
    c.commit(); c.close()
    return {"ok": True}

@app.get("/api/photos/{pid}")
def get_photo(pid: int):
    from fastapi.responses import Response as _Resp
    c = db(); r = c.execute("SELECT mime, data FROM product_photos WHERE product_id=?", (pid,)).fetchone(); c.close()
    if not r: raise HTTPException(404, "Foto non trovata")
    return _Resp(content=bytes(r["data"]), media_type=r["mime"], headers={"Cache-Control": "public, max-age=2592000, immutable"})

@app.delete("/api/products/{pid}")
def delete_product(pid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin = require_admin(authorization, x_telegram_init_data); require_perm(_admin, "products")
    def _del():
        c = db(); _pr = c.execute("SELECT name FROM products WHERE id=?", (pid,)).fetchone()
        c.execute("DELETE FROM products WHERE id=?", (pid,)); c.execute("DELETE FROM product_photos WHERE product_id=?", (pid,)); c.execute("DELETE FROM restock_alerts WHERE product_id=?", (pid,))
        c.execute("DELETE FROM price_alerts WHERE product_id=?", (pid,))
        log_admin(c, _admin["username"], "product_delete", (_pr["name"] if _pr else f"prodotto {pid}"))
        c.commit(); c.close()
    _db_retry(_del)
    _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
    return {"ok": True}

@app.get("/api/sellers")
def sellers(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_perm(require_admin(authorization, x_telegram_init_data), "orders")
    c = db(); rows = c.execute("SELECT id,name,seller_code FROM admins WHERE role='subadmin' AND active=1 ORDER BY name").fetchall(); c.close()
    return {"sellers": [dict(r) for r in rows]}

def validate_coupon(c, code, customer_id, subtotal):
    if not code: return None, 0
    cp = c.execute("SELECT * FROM coupons WHERE code=? AND active=1", (code.strip().upper(),)).fetchone()
    if not cp: raise HTTPException(400, "Coupon non valido")
    now = int(time.time())
    if cp["expires_at"] and int(cp["expires_at"]) < now: raise HTTPException(400, "Coupon scaduto")
    if subtotal <= 0: raise HTTPException(400, "Coupon non applicabile a questo ordine")
    if subtotal < int(cp["min_order_cents"]): raise HTTPException(400, f"Coupon valido da {eur_fmt(int(cp['min_order_cents']))}")
    uses = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (cp["id"],)).fetchone()["n"]
    if cp["max_uses"] and uses >= int(cp["max_uses"]): raise HTTPException(400, "Coupon esaurito")
    if customer_id:
        mine = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND u.customer_id=? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (cp["id"], customer_id)).fetchone()["n"]
        if mine >= int(cp["max_per_customer"]): raise HTTPException(400, "Hai già usato questo coupon")
        if int(cp["first_order"] or 0):
            # "Primo ordine" letterale: qualsiasi ordine precedente non
            # annullato/rifiutato/rimborsato (pendente incluso) lo consuma.
            # Se il primo ordine viene annullato, il coupon torna usabile.
            done = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status NOT IN ('Annullato','Rifiutato','Rimborsato') AND COALESCE(payment_method,'')<>'prova'", (customer_id,)).fetchone()["n"]
            if done: raise HTTPException(400, "Coupon valido solo sul primo ordine: hai già un ordine in corso o completato")
    _v = int(cp["value"] or 0)
    amt = subtotal * max(0, min(100, _v)) // 100 if cp["kind"] == "percent" else min(max(0, _v), subtotal)
    return cp, max(0, min(amt, subtotal))

def _claim_coupon(c, cp, customer_id):
    """dl: claim atomico dell'uso coupon in creazione ordine. Lock di
    riga sul coupon (write no-op, tenuto fino al commit dell'ordine) +
    ricontrollo dei limiti sotto lock: due clienti in parallelo
    sull'ultimo uso non passano entrambi. La sola anteprima
    (/api/coupons/validate) non chiama mai questa funzione."""
    c.execute("UPDATE coupons SET code=code WHERE id=?", (cp["id"],))
    _uses = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (cp["id"],)).fetchone()["n"]
    if cp["max_uses"] and _uses >= int(cp["max_uses"]):
        raise HTTPException(400, "Coupon esaurito")
    if customer_id:
        _mine = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND u.customer_id=? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (cp["id"], customer_id)).fetchone()["n"]
        if _mine >= int(cp["max_per_customer"]):
            raise HTTPException(400, "Hai già usato questo coupon")


def _decode_image(data_url, max_bytes=2_000_000):
    """Decodifica un data URL immagine verificando tipo dichiarato E
    contenuto reale (JPEG/PNG/WEBP): niente SVG o file travestiti."""
    du = data_url or ""
    if len(du) > 3_000_000: raise HTTPException(413, "Immagine troppo grande")
    if not du.startswith("data:image/") or "," not in du: raise HTTPException(400, "Immagine non valida")
    head, b64 = du.split(",", 1)
    mime = head[5:].split(";")[0].strip().lower()
    if mime not in ("image/jpeg", "image/png", "image/webp"):
        raise HTTPException(400, "Usa una foto JPG, PNG o WEBP")
    try:
        raw = base64.b64decode(b64, validate=False)
    except Exception:
        raise HTTPException(400, "Immagine non valida")
    if len(raw) > max_bytes: raise HTTPException(413, "Immagine troppo grande")
    _ok = (mime == "image/jpeg" and raw[:2] == b"\xff\xd8") or (mime == "image/png" and raw[:8] == b"\x89PNG\r\n\x1a\n") or (mime == "image/webp" and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP")
    if not _ok: raise HTTPException(400, "Usa una foto JPG, PNG o WEBP")
    return mime, raw

class ProofIn(BaseModel):
    data_url: str = ""

@app.post("/api/orders/{oid}/proof")
def upload_proof(oid: int, body: ProofIn, x_telegram_init_data: Optional[str] = Header(None)):
    tg_user = validate_init_data(x_telegram_init_data or "")
    if not tg_user: raise HTTPException(401, "Apri il negozio da Telegram")
    mime, raw = _decode_image(body.data_url)
    # dl: stessa serializzazione dei cambi stato (lock ordine): una prova
    # all'ultimo istante e un auto-annullo/Completa non si incrociano;
    # chi arriva secondo vede lo stato vero e riceve un errore chiaro.
    _lk = _order_lock(int(oid))
    if not _lk.acquire(timeout=6):
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    try:
        _out, _notify = _upload_proof_locked(oid, tg_user, mime, raw)
    finally:
        _lk.release()
    if _notify:
        notify_telegram(_notify[0], _notify[1], _notify[2])
    return _out

def _upload_proof_locked(oid, tg_user, mime, raw):
    c = db()
    cust = c.execute("SELECT id FROM customers WHERE telegram_id=?", (str(tg_user["id"]),)).fetchone()
    if not cust: c.close(); raise HTTPException(404, "Cliente non trovato")
    o = c.execute("SELECT * FROM orders WHERE id=? AND customer_id=?", (oid, cust["id"])).fetchone()
    if not o: c.close(); raise HTTPException(404, "Ordine non trovato")
    if str(o["payment_method"] or "") == "prova":
        c.close(); raise HTTPException(400, "Le prove gratuite non richiedono prova di pagamento")
    if o["status"] not in ("In attesa", "Da verificare"):
        c.close(); raise HTTPException(400, "Ordine già chiuso")
    # Transizione atomica: se l'ordine e stato annullato nel frattempo
    # (es. auto-annullo) la prova non viene agganciata a un ordine morto;
    # un ordine gia confermato/pagato non retrocede mai a Da verificare.
    _upd = c.execute("UPDATE orders SET status='Da verificare' WHERE id=? AND status IN ('In attesa','Da verificare') RETURNING id", (oid,)).fetchone()
    if _upd is None:
        c.close(); raise HTTPException(400, "Ordine già chiuso")
    c.execute("INSERT INTO order_proofs(order_id,mime,data,created_at) VALUES(?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET mime=excluded.mime, data=excluded.data, created_at=excluded.created_at", (oid, mime, raw, int(time.time())))
    _pc = o["public_code"] if "public_code" in o.keys() else ""
    _cname = o["customer_name"] or "Cliente"
    _tot = int(o["total_cents"] or 0); _balu = int(o["balance_used_cents"] or 0)
    ochat = _owner_chat_id(c)
    c.commit(); c.close()
    _bust_lists()
    _notify = None
    if ochat:
        _due = _tot - _balu
        _amt = f"Da incassare: <b>{eur_fmt(_due)}</b>" + (f" (totale {eur_fmt(_tot)}, saldo usato {eur_fmt(_balu)})" if _balu > 0 else f" · Totale {eur_fmt(_tot)}")
        _kb = {"inline_keyboard": [[{"text": "✅ Conferma", "callback_data": f"ordok_{oid}"}, {"text": "🎉 Completa", "callback_data": f"orddone_{oid}"}, {"text": "❌ Annulla", "callback_data": f"ordcanc_{oid}"}]]}
        _notify = (ochat, f"📎 <b>Prova di pagamento ricevuta</b>\nOrdine <b>#{_pc or oid}</b> di {esc_html(_cname)} da verificare.\n{_amt}", _kb)
    return {"ok": True}, _notify

@app.get("/api/admin/orders/{oid}/proof")
def get_proof(oid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "orders")
    c = db(); r = c.execute("SELECT mime, data FROM order_proofs WHERE order_id=?", (oid,)).fetchone(); c.close()
    if not r: raise HTTPException(404, "Nessuna prova")
    from fastapi.responses import Response as _Resp
    return _Resp(content=bytes(r["data"]), media_type=r["mime"] or "image/jpeg")

class NoteIn(BaseModel):
    note: str = ""

@app.get("/api/customers/{cid}/identities")
def customer_identities(cid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "customers")
    c = db(); cu = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not cu: c.close(); raise HTTPException(404, "Cliente non trovato")
    tid = cu["telegram_id"]
    rows = c.execute("SELECT field, old_value, new_value, changed_at FROM identity_history WHERE telegram_id=? ORDER BY id ASC", (str(tid),)).fetchall() if tid else []
    bu = c.execute("SELECT username FROM bot_users WHERE telegram_id=?", (str(tid),)).fetchone() if tid else None
    out = {"name": cu["name"], "username": (bu["username"] if bu else ""), "telegram_id": tid, "created_at": cu["created_at"],
           "history": [{"field": r["field"], "old": r["old_value"] or "", "new": r["new_value"] or "", "at": r["changed_at"]} for r in rows]}
    c.close(); return out

@app.patch("/api/customers/{cid}/note")
def set_customer_note(cid: int, body: NoteIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    _bust_lists()
    c = db(); c.execute("UPDATE customers SET admin_note=? WHERE id=?", (body.note[:500], cid))
    log_admin(c, _admin["username"], "customer_note", f"cliente {cid}: nota Admin {'aggiornata' if body.note.strip() else 'rimossa'}")
    c.commit(); c.close()
    return {"ok": True}

class TagsIn(BaseModel):
    tags: list = []

@app.patch("/api/customers/{cid}/tags")
def set_customer_tags(cid: int, body: TagsIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    _tags = _norm_tags(body.tags)
    c = db()
    if not c.execute("SELECT id FROM customers WHERE id=?", (cid,)).fetchone():
        c.close(); raise HTTPException(404, "Cliente non trovato")
    try:
        c.execute("UPDATE customers SET tags=? WHERE id=?", (json.dumps(_tags, ensure_ascii=False), cid))
    except Exception:
        c.close(); raise HTTPException(503, "Tag non ancora disponibili, riprova tra poco")
    log_admin(c, admin["username"], "customer_tags", f"cliente {cid}: {', '.join(_tags) or 'nessun tag'}")
    c.commit(); c.close(); _bust_lists(); _cache_bust("segments")
    return {"ok": True, "tags": _tags}

class CartStateIn(BaseModel):
    items: list = []

@app.post("/api/cart-state")
def cart_state(body: CartStateIn, x_telegram_init_data: Optional[str] = Header(None)):
    tg_user = validate_init_data(x_telegram_init_data or "")
    if not tg_user: return {"ok": False}
    c = db()
    cust = c.execute("SELECT id FROM customers WHERE telegram_id=?", (str(tg_user["id"]),)).fetchone()
    if not cust: c.close(); return {"ok": False}
    items = [{"product_id": int(i.get("product_id") or 0), "qty": int(i.get("qty") or 1)} for i in (body.items or []) if isinstance(i, dict)][:20]
    c.execute("INSERT INTO cart_state(customer_id,items,updated_at,reminded) VALUES(?,?,?,0) ON CONFLICT(customer_id) DO UPDATE SET items=excluded.items, updated_at=excluded.updated_at, reminded=0", (cust["id"], json.dumps(items), int(time.time())))
    c.commit(); c.close()
    return {"ok": True}

@app.post("/api/orders")
def create_order(body: OrderIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    if not body.items: raise HTTPException(400, "Carrello vuoto")
    if len(body.items) > 50: raise HTTPException(400, "Carrello troppo grande")
    _admin_auth, tg = current_admin(authorization, x_telegram_init_data)
    if not tg and not _admin_auth:
        raise HTTPException(401, "Apri il negozio da Telegram per ordinare")
    # Un ordine alla volta per cliente: due invii simultanei (due telefoni,
    # replay + invio manuale) non possono spendere due volte lo stesso
    # saldo, coupon o primo ordine.
    _lk = _cust_lock("order:%s" % (str(tg.get("id")) if tg else ("admin:%s" % _admin_auth["id"])))
    if not _lk.acquire(timeout=12):
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    try:
        return _create_order_inner(body, _admin_auth, tg)
    finally:
        _lk.release()

def _create_order_inner(body, _admin_auth, tg):
    # Le cache si svuotano solo dopo un ordine riuscito (sotto, dopo il
    # commit): ordini invalidi o spam non devono raffreddare le copie in
    # memoria che tengono veloce il negozio.
    _coid = (body.client_order_id or "").strip()[:64]
    if _coid:
        try:
            _cc = db()
            _ex = _cc.execute("SELECT o.*, cu.telegram_id AS _ctid FROM orders o LEFT JOIN customers cu ON cu.id=o.customer_id WHERE o.client_order_id=?", (_coid,)).fetchone()
            if _ex:
                # La chiave anti-doppione vale solo per lo stesso cliente e
                # per un ordine ancora valido: una chiave di un altro
                # cliente (collisione o pagina vecchia) o di un ordine
                # annullato non deve mai restituire l'ordine sbagliato.
                _tid_req = str(tg.get("id")) if tg else None
                _same = (str(_ex["_ctid"]) == _tid_req) if _tid_req else (not _ex["_ctid"] and _ex["customer_name"] == body.customer_name)
                _dead = _ex["status"] in ("Annullato", "Rifiutato", "Rimborsato")
                if _same and not _dead:
                    _items = _cc.execute("SELECT name,price_cents,qty FROM order_items WHERE order_id=?", (_ex["id"],)).fetchall()
                    _cc.close()
                    _od = dict(_ex); _od.pop("_ctid", None)
                    return {"order": _od, "items": [{"name": r["name"], "price_cents": r["price_cents"], "qty": r["qty"]} for r in _items], "discount_cents": int(_ex["discount_cents"] or 0), "paid": _ex["payment_method"] == "saldo", "duplicate": True}
                _coid = _coid[:56] + "-" + secrets.token_hex(4)
            _cc.close()
        except HTTPException:
            raise
        except BaseException:
            pass
    try:
        c = db()
    except BaseException:
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    st = get_settings(c)
    if st.get("maintenance") == "1":
        c.close(); raise HTTPException(503, st.get("maintenance_msg") or "Negozio in manutenzione")
    seller = None
    if body.seller_code:
        seller = c.execute("SELECT * FROM admins WHERE seller_code=? AND role='subadmin' AND active=1", (body.seller_code,)).fetchone()
    subtotal = 0; credits_subtotal = 0; items = []
    for it in body.items:
        p = c.execute("SELECT * FROM products WHERE id=? AND visible=1", (it.product_id,)).fetchone()
        if not p or not product_is_sellable(p): c.close(); raise HTTPException(400, f"Prodotto {it.product_id} non disponibile")
        if it.qty < 1 or it.qty > 100000: c.close(); raise HTTPException(400, "Quantità non valida")
        if ("maint_on" in p.keys() and int(p["maint_on"] or 0)): c.close(); raise HTTPException(400, f"{p['name']} è in manutenzione al momento: riprova più tardi")
        if int(p["stock"]) == 0: c.close(); raise HTTPException(400, f"{p['name']} è esaurito")
        if int(p["stock"]) > 0 and it.qty > int(p["stock"]): c.close(); raise HTTPException(400, f"Disponibilità insufficiente per {p['name']}")
        tiers = parse_tiers(p)
        plans = parse_plans(p)
        if tiers:
            _mode = (p["credit_mode"] or "fasce") if "credit_mode" in p.keys() else "fasce"
            _tot = credit_total(tiers, _mode, it.qty)
            if _tot is None:
                _ranges = ", ".join(f"{t['min']}–{t['max']}" if t["max"] else f"{t['min']}+" for t in tiers)
                c.close(); raise HTTPException(400, f"Quantità crediti non valida per {p['name']}: fasce disponibili {_ranges}")
            price = _tot; dur = 0; bqty = promo_credit_bonus(st, it.qty)
            _lvl = credit_level(tiers, it.qty)
            iname = f"{p['name']} ({it.qty} crediti" + (f" · {_lvl}" if _lvl else "") + ")" + (f" +{bqty} gratis 🎁" if bqty else ""); plabel = "crediti"
            subtotal += price; credits_subtotal += price
            items.append((p["id"], iname, price, it.qty, dur, plabel, bqty, 0))
            continue
        if plans:
            if not (0 <= it.plan < len(plans)):
                c.close(); raise HTTPException(400, f"Piano non valido per {p['name']}: il carrello è stato aggiornato, ricarica il negozio e riprova")
            idx = it.plan
            pl = plans[idx]
            price = int(pl["price_cents"]); dur = int(pl["days"]); iname = f"{p['name']} — {pl['label']}"; plabel = pl["label"]
        else:
            price = int(p["price_cents"]); dur = int(p["duration_days"] or 0); iname = p["name"]; plabel = ""
        _pd = dur
        _bd = promo_bonus_days(st, dur)
        if _bd: dur += _bd; iname += f" +{_bd}gg gratis 🎁"
        price = _eff_price(p, price, st)
        subtotal += price * it.qty
        items.append((p["id"], iname, price, it.qty, dur, plabel, 0, _pd))
    tid = str(tg.get("id")) if tg else None
    if tg:
        _tname = " ".join(x for x in [(tg.get("first_name") or "").strip(), (tg.get("last_name") or "").strip()] if x)
        if _tname: body.customer_name = _tname
    cust = None
    if tid: cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (tid,)).fetchone()
    if tid and not cust and tg and tg.get("username"):
        cust = claim_gift_placeholder(c, tid, tg.get("username"), body.customer_name)
    if cust and cust["blocked"]:
        c.close(); raise HTTPException(403, "Non puoi effettuare ordini. Contatta il proprietario del negozio.")
    if cust:
        _pend = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status IN ('In attesa','Da verificare')", (cust["id"],)).fetchone()["n"]
        if _pend >= 5: c.close(); raise HTTPException(429, "Hai già 5 ordini in attesa: completa o annulla uno di quelli prima di ordinarne altri")
    if cust:
        cid = cust["id"]
        if tg: log_identity(c, tid, body.customer_name, tg.get("username"))
        if seller: c.execute("UPDATE customers SET seller_admin_id=?, name=? WHERE id=?", (seller["id"], body.customer_name, cid))
    else:
        cur = c.execute("INSERT INTO customers(name,phone,telegram_id,seller_admin_id,created_at) VALUES(?,?,?,?,?)",
                        (body.customer_name, body.phone, tid, seller["id"] if seller else None, int(time.time())))
        cid = cur.lastrowid
        cust = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    # discounts: best single between VIP and coupon
    lvl, vip_pct = vip_level(c, cust)
    disc_base = subtotal if st.get("credits_discounts", "1") == "1" else max(0, subtotal - credits_subtotal)
    vip_amt = disc_base * vip_pct // 100
    try:
        cp, cp_amt = validate_coupon(c, body.coupon_code, cid, disc_base)
    except HTTPException:
        c.close(); raise
    discount = max(0, min(max(vip_amt, cp_amt), subtotal))
    if cp and cp_amt > vip_amt:
        # Il coupon verra davvero consumato: claim atomico ORA, prima di
        # saldo/stock, cosi un «Coupon esaurito» non lascia effetti.
        try:
            _claim_coupon(c, cp, cid)
        except HTTPException:
            c.close(); raise
    total = subtotal - discount
    paid = False; balance_used = 0; _bal_after_debit = None
    if body.pay_with_balance:
        if not tid: c.close(); raise HTTPException(400, "Per usare il saldo apri il negozio da Telegram")
        balance_used = min(int(cust["balance_cents"] or 0), total)
        if balance_used <= 0: c.close(); raise HTTPException(400, "Non hai saldo disponibile")
        # Addebito atomico condizionato: se nel frattempo il saldo e
        # cambiato, si addebita solo quanto disponibile davvero.
        _deb = c.execute("UPDATE customers SET balance_cents=balance_cents-? WHERE id=? AND balance_cents>=? RETURNING balance_cents", (balance_used, cid, balance_used)).fetchone()
        if _deb is None:
            _cur = c.execute("SELECT balance_cents FROM customers WHERE id=?", (cid,)).fetchone()
            balance_used = min(int(_cur["balance_cents"] or 0) if _cur else 0, total)
            if balance_used <= 0: c.close(); raise HTTPException(400, "Non hai saldo disponibile")
            _deb = c.execute("UPDATE customers SET balance_cents=balance_cents-? WHERE id=? AND balance_cents>=? RETURNING balance_cents", (balance_used, cid, balance_used)).fetchone()
            if _deb is None: c.close(); raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
        _bal_after_debit = int(_deb["balance_cents"])
        paid = balance_used >= total
    status = "Confermato" if paid else "In attesa"
    gift_cid = None; gift_tid = (body.gift_tid or "").strip(); gift_un = (body.gift_username or "").strip().lstrip("@")
    if gift_tid or gift_un:
        if gift_tid and not gift_tid.isdigit(): c.close(); raise HTTPException(400, "ID Telegram del destinatario non valido")
        if gift_tid and tid and gift_tid == str(tid): c.close(); raise HTTPException(400, "Non puoi regalare a te stesso")
        if gift_un and tg and (tg.get("username") or "").lower() == gift_un.lower(): c.close(); raise HTTPException(400, "Non puoi regalare a te stesso")
        _g = None
        if gift_tid: _g = c.execute("SELECT * FROM customers WHERE telegram_id=?", (gift_tid,)).fetchone()
        if not _g and gift_un:
            _bu = c.execute("SELECT telegram_id FROM bot_users WHERE lower(username)=lower(?)", (gift_un,)).fetchone()
            if _bu: _g = c.execute("SELECT * FROM customers WHERE telegram_id=?", (str(_bu["telegram_id"]),)).fetchone(); gift_tid = str(_bu["telegram_id"])
        if not _g and gift_un:
            _g = c.execute("SELECT * FROM customers WHERE (telegram_id IS NULL OR telegram_id='') AND lower(name)=lower(?)", ("@" + gift_un,)).fetchone()
        if not _g:
            _gname = ("@" + gift_un) if gift_un else ("Utente " + gift_tid)
            _cur = c.execute("INSERT INTO customers(name,phone,telegram_id,created_at) VALUES(?,?,?,?)", (_gname, "", gift_tid or None, int(time.time())))
            _g = c.execute("SELECT * FROM customers WHERE id=?", (_cur.lastrowid,)).fetchone()
        if tid and _g["telegram_id"] and str(_g["telegram_id"]) == str(tid): c.close(); raise HTTPException(400, "Non puoi regalare a te stesso")
        if _g["blocked"]: c.close(); raise HTTPException(403, "Non è possibile inviare un regalo a questo destinatario")
        gift_cid = _g["id"]
    # Guardia duplicati (120s): stessa firma completa = stesso ordine.
    # La chiave include piano e destinatario regalo, cosi un regalo
    # legittimo identico a un ordine per se non viene bloccato; la
    # protezione primaria resta client_order_id.
    _sig_new = sorted((it_[0], it_[3], it_[5], it_[7]) for it_ in items)
    _gift_key_new = (gift_cid or 0, gift_tid or "", (gift_un or "").lower())
    for _rec in c.execute("SELECT id, gift_customer_id, gift_tid, gift_username FROM orders WHERE customer_id=? AND total_cents=? AND created_at>? AND status NOT IN ('Annullato','Rifiutato','Rimborsato') ORDER BY id DESC", (cid, total, int(time.time()) - 120)).fetchall():
        _gift_key_old = (int(_rec["gift_customer_id"] or 0), _rec["gift_tid"] or "", (_rec["gift_username"] or "").lower())
        if _gift_key_old != _gift_key_new: continue
        _prev_items = c.execute("SELECT product_id, qty, plan_label, plan_days FROM order_items WHERE order_id=?", (_rec["id"],)).fetchall()
        if sorted((i["product_id"], i["qty"], i["plan_label"] or "", int(i["plan_days"] or 0)) for i in _prev_items) == _sig_new:
            c.close(); raise HTTPException(409, "Ordine già inviato pochi istanti fa")
    # Prenota lo stock in modo atomico: due ordini simultanei sull'ultimo
    # posto non possono entrambi riuscire.
    _reserved = []
    for pid_, name, price, qty, dur, plabel, bqty, pdays in items:
        _rc = c.execute("UPDATE products SET stock=CASE WHEN stock>0 THEN stock-? ELSE stock END WHERE id=? AND (stock=-1 OR stock>=?) RETURNING stock", (qty, pid_, qty)).fetchone()
        if _rc is None:
            for _rp, _rq in _reserved:
                c.execute("UPDATE products SET stock=CASE WHEN stock>=0 THEN stock+? ELSE stock END WHERE id=?", (_rq, _rp))
            if balance_used:
                c.execute("UPDATE customers SET balance_cents=COALESCE(balance_cents,0)+? WHERE id=?", (balance_used, cid))
            c.commit(); c.close()
            raise HTTPException(409, "Un prodotto nel carrello non è più disponibile nella quantità richiesta")
        _reserved.append((pid_, qty))
    cur = c.execute("INSERT INTO orders(customer_id,customer_name,phone,note,seller_admin_id,total_cents,status,created_at,discount_cents,coupon_code,payment_method,balance_used_cents,gift_customer_id,gift_tid,gift_username,gift_msg,client_order_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (cid, body.customer_name, body.phone, (body.note or "")[:500], seller["id"] if seller else None, total, status, int(time.time()), discount, (cp["code"] if cp and cp_amt > vip_amt else None), "saldo" if paid else ("saldo_parziale" if balance_used else "manuale"), balance_used, gift_cid, gift_tid, gift_un, (body.gift_msg or "")[:300], _coid))
    oid = cur.lastrowid
    _oc = _new_order_code(c)
    c.execute("UPDATE orders SET public_code=? WHERE id=?", (_oc, oid))
    low_stock = []
    for pid_, name, price, qty, dur, plabel, bqty, pdays in items:
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty,duration_days,plan_label,bonus_qty,plan_days) VALUES(?,?,?,?,?,?,?,?,?)", (oid, pid_, name, price, qty, dur, plabel, bqty, pdays))
        prow = c.execute("SELECT stock FROM products WHERE id=?", (pid_,)).fetchone()
        prev_stock = (int(prow["stock"]) + qty) if prow and int(prow["stock"]) >= 0 else -1
        if prev_stock > 0:
            new_stock = prev_stock - qty
            if new_stock <= 0: low_stock.append(f"❌ <b>{esc_html(name)}</b>: esaurito (0 posti)")
            elif new_stock <= 2 and prev_stock > 2: low_stock.append(f"⚠️ <b>{esc_html(name)}</b>: restano solo {new_stock} posti")
    if cp and cp_amt > vip_amt:
        c.execute("INSERT INTO coupon_uses(coupon_id,customer_id,order_id,created_at) VALUES(?,?,?,?)", (cp["id"], cid, oid, int(time.time())))
    subs_created = []
    if balance_used:
        c.execute("INSERT INTO balance_movements(customer_id,delta_cents,balance_after,type,reason,order_id,actor,created_at) VALUES(?,?,?,?,?,?,?,?)",
                  (cid, -balance_used, _bal_after_debit, "acquisto", f"Pagamento ordine #{_oc}", oid, "cliente", int(time.time())))
    if paid:
        c.execute("UPDATE orders SET completed_at=? WHERE id=?", (int(time.time()), oid))
        order_row = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        subs_created = activate_subscriptions(c, order_row)
        maybe_pay_referral(c, order_row)
        _cr_applied_now = _apply_credits(c, order_row, "cliente")
        _gift_notify_now = bool(gift_cid and (subs_created or _cr_applied_now))
    else:
        _gift_notify_now = False
    c.commit()
    if _gift_notify_now:
        try:
            _cg = db(); _grow = _cg.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
            if _grow: notify_gift_recipient(_cg, _grow)
            _cg.close()
        except Exception:
            pass
    _bust_lists()
    _cache_bust("products_pub"); _cache_bust("products_owner")
    order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    owner_row = c.execute("SELECT telegram_id, chat_id FROM admins WHERE role='owner' AND active=1").fetchone()
    c.close()
    owner_chat = OWNER_CHAT_ID or (owner_row["chat_id"] or owner_row["telegram_id"] if owner_row else "")
    if low_stock and owner_chat:
        notify_telegram(owner_chat, "📦 <b>Scorte in esaurimento</b>\n\n" + "\n".join(low_stock) + "\n\nControlla Admin → Prodotti per aggiornare la disponibilità.")
    uname = (tg or {}).get("username")
    prev_ids = []
    if tid:
        _c2 = db(); prev_ids = prev_identities(_c2, tid); _c2.close()
    if tid:
        who = f'<a href="tg://user?id={tid}">{esc_html(body.customer_name)}</a>'
    else:
        who = esc_html(body.customer_name)
    if uname: who += f' · <a href="https://t.me/{esc_html(uname)}">@{esc_html(uname)}</a>'
    if tid: who += f"\n🆔 ID Telegram: <code>{tid}</code>"
    if prev_ids: who += f"\n↩️ Prima: {esc_html(', '.join(prev_ids))}"
    lines = "\n".join(f"• {esc_html(n)} ×{q}: <b>{eur_fmt(p if _pl == 'crediti' else p*q)}</b>" for _, n, p, q, _d, _pl, _bq, _pd2 in items)
    msg = (f"🔔 <b>NUOVO ORDINE #{_oc}</b>\n\n"
           f"👤 Cliente: <b>{who}</b>\n")
    if seller: msg += f"🧑‍💼 Venditore: {esc_html(seller['name'])}\n"
    msg += f"\n🛒 <b>Prodotti:</b>\n{lines}\n"
    if discount: msg += f"🏷️ Sconto ({'VIP ' + lvl if vip_amt >= cp_amt else 'coupon ' + cp['code']}): <b>-{eur_fmt(discount)}</b>\n"
    msg += f"\n💰 <b>TOTALE: {eur_fmt(total)}</b>"
    if paid: msg += "\n💳 Pagato interamente con saldo ✅"
    elif balance_used: msg += f"\n💳 Saldo usato: {eur_fmt(balance_used)} · <b>da incassare: {eur_fmt(total - balance_used)}</b>"
    else: msg += "\n💳 Pagamento da concordare con il cliente"
    if gift_cid: msg += f"\n\n🎁 <b>REGALO per:</b> {('@' + esc_html(gift_un)) if gift_un else ''}{' · ID ' + gift_tid if gift_tid else ''}" + (f"\n💌 Messaggio: {esc_html(body.gift_msg)}" if body.gift_msg else "")
    if body.note: msg += f"\n\n📝 Nota: {esc_html(body.note)}"
    msg += "\n\n✉️ Scrivi al cliente su Telegram per attivazione e credenziali."
    _rows = [[{"text": "✅ Conferma", "callback_data": f"ordok_{oid}"}, {"text": "🎉 Completa", "callback_data": f"orddone_{oid}"}, {"text": "❌ Annulla", "callback_data": f"ordcanc_{oid}"}]]
    if PUBLIC_URL: _rows.append([{"text": "📦 Apri gli ordini", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=orders"}}])
    kb = {"inline_keyboard": _rows}
    if owner_chat: notify_telegram(owner_chat, msg, kb)
    if seller and seller["chat_id"] and str(seller["chat_id"]) != str(owner_chat): notify_telegram(seller["chat_id"], msg, kb)
    if tid:
        _en = tg_lang(tg) == "en"
        _lines = "\n".join(f"• {esc_html(n)} ×{q}: <b>{eur_fmt(p if _pl == 'crediti' else p*q)}</b>" for _, n, p, q, _d, _pl, _bq, _pd2 in items)
        _sup_kb = {"inline_keyboard": [[{"text": "💬 Support" if _en else "💬 Assistenza", "url": st.get("support_url") or "https://t.me/embyrainbow_bot"}]]}
        if paid:
            if gift_cid:
                _gwho = ('@' + esc_html(gift_un)) if gift_un else ('ID ' + gift_tid)
                if _en:
                    sub_txt = f"\n🎁 Gift activated for {_gwho}: " + ("we messaged them on Telegram." if gift_tid else "they will receive it as soon as they open the shop or the bot.")
                else:
                    sub_txt = f"\n🎁 Regalo attivato per {_gwho}: " + ("gli abbiamo mandato un messaggio su Telegram." if gift_tid else "lo riceverà appena aprirà il negozio o il bot.")
            else:
                sub_txt = "".join(f"\n📺 {esc_html(n)} " + (f"active until {fmt_date(exp)}" if _en else f"attivo fino al {fmt_date(exp)}") for n, exp, _ in subs_created)
            _msg = (f"✅ <b>Order #{_oc} paid with balance!</b>\n\n{_lines}\n\n💰 TOTAL: <b>{eur_fmt(total)}</b>{sub_txt}\n\nMessage us in support to receive your credentials." if _en else f"✅ <b>Ordine #{_oc} pagato con saldo!</b>\n\n{_lines}\n\n💰 TOTALE: <b>{eur_fmt(total)}</b>{sub_txt}\n\nScrivici in assistenza per ricevere le credenziali.")
            notify_telegram(tid, _msg, _sup_kb)
        else:
            _ptxt = ((st.get("payment_text_en") if _en else st.get("payment_text")) or "") if str(st.get("pay_instructions_auto", "1")) == "1" else ""
            if _en:
                _pay = ("\n\n💳 <b>How to pay</b>\n" + fmt_to_html(_ptxt)) if _ptxt.strip() else "\n\n💳 To pay, message us in support: we will give you the instructions and activate your service right after payment. You can also attach your payment proof from your Profile in the shop."
                _bal_line = f"\nBalance used: {eur_fmt(balance_used)}\n<b>To pay: {eur_fmt(total - balance_used)}</b>" if balance_used else ""
                _msg = f"✅ <b>Order #{_oc} received!</b>\n\n{_lines}\n\n💰 TOTAL: <b>{eur_fmt(total)}</b>{_bal_line}{_pay}" + _auto_cancel_line(st.get("auto_cancel_hours", "48"), en=True)
            else:
                _pay = ("\n\n💳 <b>Come pagare</b>\n" + fmt_to_html(_ptxt)) if _ptxt.strip() else "\n\n💳 Per pagare scrivici in assistenza: ti diamo subito le istruzioni e attiviamo il servizio appena ricevuto il pagamento. Puoi anche allegare la prova di pagamento dal Profilo nel negozio."
                _bal_line = f"\nSaldo usato: {eur_fmt(balance_used)}\n<b>Da pagare: {eur_fmt(total - balance_used)}</b>" if balance_used else ""
                _msg = f"✅ <b>Ordine #{_oc} ricevuto!</b>\n\n{_lines}\n\n💰 TOTALE: <b>{eur_fmt(total)}</b>{_bal_line}{_pay}" + _auto_cancel_line(st.get("auto_cancel_hours", "48"))
            notify_telegram(tid, _msg, _sup_kb)
    return {"order": dict(order), "items": [{"name": n, "price_cents": p, "qty": q} for _, n, p, q, _d, _pl, _bq, _pd2 in items], "discount_cents": discount, "paid": paid}

def order_with_items(c, r):
    items = c.execute("SELECT * FROM order_items WHERE order_id=?", (r["id"],)).fetchall()
    merged = []
    for i in items:
        di = dict(i)
        prev = next((m for m in merged if m["product_id"] == di["product_id"] and m["name"] == di["name"] and (m["plan_label"] or "") == (di["plan_label"] or "") and int(m["duration_days"] or 0) == int(di["duration_days"] or 0)), None)
        if prev:
            prev["_line"] = prev.get("_line", int(prev["price_cents"]) * int(prev["qty"])) + int(di["price_cents"]) * int(di["qty"])
            prev["qty"] = int(prev["qty"]) + int(di["qty"])
            prev["price_cents"] = prev["_line"] // max(1, prev["qty"])
        else:
            merged.append(di)
    for m in merged: m.pop("_line", None)
    d = dict(r); d["items"] = merged; return d

@app.get("/api/orders")
def orders(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "orders")
    return _cached_swr("orders_%s" % admin["id"], 30, lambda: _orders_load(admin))

def _orders_load(admin):
    c = db()
    rows = c.execute("SELECT o.*, cu.telegram_id cust_tid, bu.username cust_username , (SELECT COUNT(*) FROM order_proofs pr WHERE pr.order_id=o.id) has_proof FROM orders o LEFT JOIN customers cu ON cu.id=o.customer_id LEFT JOIN bot_users bu ON bu.telegram_id=cu.telegram_id ORDER BY o.id DESC").fetchall()
    out = [order_with_items(c, r) for r in rows]; c.close(); return {"orders": out}

_DEAD_STATUSES = ("Annullato", "Rifiutato", "Rimborsato")
_PENDING_STATUSES = ("In attesa", "Da verificare", "Confermato", "In lavorazione", "Pronto")
_SALE_STATUSES = ("Completato", "Confermato", "In lavorazione", "Pronto", "Consegnato")
_ALL_STATUSES = ("In attesa", "Da verificare", "Confermato", "In lavorazione", "Pronto", "Completato", "Consegnato", "Rifiutato", "Annullato", "Rimborsato")

def _order_transition_error(old_status, status, has_effects=False):
    """Macchina a stati ordine: le transizioni inverse pericolose sono
    bloccate con messaggio chiaro. L'unico rimedio da uno stato terminale
    e ri-completare, con compensazioni complete. Un ordine Confermato con
    effetti gia attivi (pagato con saldo: servizio/crediti attivi) non puo
    tornare indietro: va annullato, cosi servizio e saldo si stornano."""
    if status not in _ALL_STATUSES:
        return f"Stato «{status}» non valido."
    if status == old_status: return None
    if old_status in _DEAD_STATUSES:
        if status in _DEAD_STATUSES: return None
        if status in ("Completato", "Consegnato"): return None
        return f"Ordine {old_status.lower()}: non può tornare a «{status}». Per riattivarlo usa Completa (riaddebita il saldo, ri-prenota lo stock e riattiva il servizio) oppure crea un nuovo ordine."
    if old_status in ("Completato", "Consegnato"):
        if status in _DEAD_STATUSES: return None
        if status in ("Completato", "Consegnato"): return None
        return "Ordine completato: non può tornare indietro. Per annullarlo usa Annulla o Rimborsa (rimuove il servizio e rimborsa il saldo), poi se serve ri-completalo."
    if old_status == "Confermato" and has_effects and status in ("In attesa", "Da verificare"):
        return "Ordine già pagato con servizio attivo: non può tornare in attesa (resterebbe un servizio attivo senza pagamento). Usa Annulla per disattivare il servizio e rimborsare il saldo, poi crea un nuovo ordine se serve."
    return None

def _order_has_effects(c, r):
    try:
        if int(r["credits_applied"] or 0): return True
    except Exception:
        pass
    try:
        if str(r["payment_method"] or "") == "saldo": return True
    except Exception:
        pass
    try:
        return bool(c.execute("SELECT COUNT(*) n FROM order_sub_effects WHERE order_id=? AND undone=0", (r["id"],)).fetchone()["n"])
    except Exception:
        return False

def _undo_order_sub_effects(c, oid, r):
    """Annullo: rimuove i giorni aggiunti da questo ordine e ripristina
    piano/nome/ordine precedente dallo snapshot (D2). Fallback legacy
    per ordini completati prima di ba."""
    _now = int(time.time())
    _effs = []
    try:
        _effs = c.execute("SELECT * FROM order_sub_effects WHERE order_id=? AND undone=0", (oid,)).fetchall()
    except Exception:
        _effs = []
    if _effs:
        for _e in _effs:
            _sub = c.execute("SELECT * FROM subscriptions WHERE id=?", (_e["sub_id"],)).fetchone()
            if _sub and _sub["status"] == "active":
                _secs = 0
                try: _secs = int(_e["secs_added"] or 0)
                except Exception: _secs = 0
                if not _secs: _secs = int(_e["days_added"] or 0) * 86400
                _new_exp = int(_sub["expires_at"]) - _secs
                if _secs == 0 and int(_e["created_sub"] or 0) and int(_sub["order_id"] or 0) == int(oid):
                    # Effetto legacy senza secondi registrati (prova gratuita): il servizio nato da questo ordine sparisce.
                    c.execute("DELETE FROM subscriptions WHERE id=?", (_sub["id"],))
                elif _new_exp <= _now and int(_e["created_sub"] or 0) and int(_sub["order_id"] or 0) == int(oid):
                    # Servizio creato da questo stesso ordine: annullando
                    # l'ordine il servizio non deve restare come "scaduto".
                    c.execute("DELETE FROM subscriptions WHERE id=?", (_sub["id"],))
                elif _new_exp <= _now:
                    c.execute("UPDATE subscriptions SET status='expired', expires_at=? WHERE id=?", (_new_exp, _sub["id"]))
                elif int(_sub["order_id"] or 0) == int(oid):
                    c.execute("UPDATE subscriptions SET expires_at=?, order_id=?, product_name=?, plan_days=?, plan_label=?, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=?",
                              (_new_exp, _e["prev_order_id"], _e["prev_product_name"] or _sub["product_name"],
                               int(_e["prev_plan_days"] or 0), _e["prev_plan_label"] or "", _sub["id"]))
                else:
                    # Rinnovo piu recente di un altro ordine: si tolgono
                    # solo i giorni di questo ordine, piano invariato.
                    c.execute("UPDATE subscriptions SET expires_at=?, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=?", (_new_exp, _sub["id"]))
            c.execute("UPDATE order_sub_effects SET undone=1 WHERE id=?", (_e["id"],))
        return
    for _it in c.execute("SELECT oi.product_id, oi.qty, oi.duration_days, p.duration_days AS pdur FROM order_items oi LEFT JOIN products p ON p.id=oi.product_id WHERE oi.order_id=?", (oid,)).fetchall():
        _dur = int(_it["duration_days"] or 0) or int(_it["pdur"] or 0)
        if _dur <= 0: continue
        _added = _dur * int(_it["qty"]) * 86400
        for _sub in c.execute("SELECT * FROM subscriptions WHERE order_id=? AND product_id=? AND status='active'", (oid, _it["product_id"])).fetchall():
            _new_exp = int(_sub["expires_at"]) - _added
            if _new_exp <= _now:
                c.execute("UPDATE subscriptions SET status='expired', expires_at=? WHERE id=?", (_new_exp, _sub["id"]))
            else:
                _prev = c.execute("SELECT oi.name, oi.plan_label, oi.plan_days, oi.order_id FROM order_items oi JOIN orders o ON o.id=oi.order_id WHERE oi.product_id=? AND oi.order_id<>? AND o.status IN ('Completato','Confermato') AND COALESCE(o.payment_method,'')<>'prova' AND o.customer_id=? ORDER BY oi.order_id DESC LIMIT 1", (_it["product_id"], oid, _sub["customer_id"])).fetchone()
                if _prev:
                    c.execute("UPDATE subscriptions SET expires_at=?, order_id=?, product_name=?, plan_days=?, plan_label=?, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=?", (_new_exp, _prev["order_id"], _prev["name"], int(_prev["plan_days"] or 0), _prev["plan_label"] or "", _sub["id"]))
                else:
                    c.execute("UPDATE subscriptions SET expires_at=?, order_id=NULL, notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=?", (_new_exp, _sub["id"]))

def _recomplete_compensations(c, oid, r, actor):
    """Ri-completamento di un ordine annullato/rifiutato/rimborsato:
    ri-valida coupon, ri-prenota lo stock e riaddebita il saldo
    rimborsato. Solleva HTTPException(409) senza effetti parziali se
    una compensazione non e possibile (lo stato resta terminale)."""
    _used = int(r["balance_used_cents"] or 0)
    if r["coupon_code"]:
        _cp = c.execute("SELECT * FROM coupons WHERE code=? AND active=1", (r["coupon_code"],)).fetchone()
        if not _cp:
            raise HTTPException(409, "Coupon dell'ordine non più attivo: crea un nuovo ordine per applicare le condizioni attuali.")
        # dl: lock riga coupon prima dei conteggi (stessa classe del
        # claim in creazione): due ri-completamenti sull'ultimo uso
        # non passano entrambi.
        c.execute("UPDATE coupons SET code=code WHERE id=?", (_cp["id"],))
        if _cp["expires_at"] and int(_cp["expires_at"]) < int(time.time()):
            raise HTTPException(409, "Coupon dell'ordine scaduto: crea un nuovo ordine per applicare le condizioni attuali.")
        _mine = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND u.customer_id=? AND u.order_id<>? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (_cp["id"], r["customer_id"], oid)).fetchone()["n"]
        if _mine >= int(_cp["max_per_customer"]):
            raise HTTPException(409, "Coupon già usato su un altro ordine: crea un nuovo ordine senza coupon o con le condizioni attuali.")
        if int(_cp["first_order"] or 0):
            _prev = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND id<>? AND status NOT IN ('Annullato','Rifiutato','Rimborsato') AND COALESCE(payment_method,'')<>'prova' AND created_at<?", (r["customer_id"], oid, int(r["created_at"] or 0))).fetchone()["n"]
            if _prev:
                raise HTTPException(409, "Coupon valido solo sul primo ordine e questo non lo è più: crea un nuovo ordine.")
        if int(_cp["max_uses"] or 0):
            _all_uses = c.execute("SELECT COUNT(*) n FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=? AND u.order_id<>? AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))", (_cp["id"], oid)).fetchone()["n"]
            if _all_uses >= int(_cp["max_uses"]):
                raise HTTPException(409, "Coupon esaurito (limite totale raggiunto): crea un nuovo ordine senza coupon o con le condizioni attuali.")
        if int(_cp["min_order_cents"] or 0):
            _st_rc = get_settings(c)
            _sub_rc = 0; _cr_rc = 0
            for _ri in c.execute("SELECT price_cents, qty, plan_label FROM order_items WHERE order_id=?", (oid,)).fetchall():
                _line = int(_ri["price_cents"]) if _ri["plan_label"] == "crediti" else int(_ri["price_cents"]) * int(_ri["qty"])
                _sub_rc += _line
                if _ri["plan_label"] == "crediti": _cr_rc += _line
            _base_rc = _sub_rc if _st_rc.get("credits_discounts", "1") == "1" else max(0, _sub_rc - _cr_rc)
            if _base_rc < int(_cp["min_order_cents"]):
                raise HTTPException(409, f"Coupon valido da {eur_fmt(int(_cp['min_order_cents']))}: questo ordine non raggiunge più il minimo, crea un nuovo ordine.")
    _reserved = []
    _is_prova_rc = str(r["payment_method"] or "") == "prova"
    for _it in ([] if _is_prova_rc else c.execute("SELECT product_id, qty FROM order_items WHERE order_id=?", (oid,)).fetchall()):
        _rc = c.execute("UPDATE products SET stock=CASE WHEN stock>0 THEN stock-? ELSE stock END WHERE id=? AND (stock=-1 OR stock>=?) RETURNING stock", (int(_it["qty"]), _it["product_id"], int(_it["qty"]))).fetchone()
        if _rc is None:
            for _rp, _rq in _reserved:
                c.execute("UPDATE products SET stock=CASE WHEN stock>=0 THEN stock+? ELSE stock END WHERE id=?", (_rq, _rp))
            raise HTTPException(409, "Stock esaurito: impossibile ri-completare l'ordine. Aggiorna la disponibilità o crea un nuovo ordine.")
        _reserved.append((_it["product_id"], int(_it["qty"])))
    if _used > 0:
        _deb = c.execute("UPDATE customers SET balance_cents=balance_cents-? WHERE id=? AND balance_cents>=? RETURNING balance_cents", (_used, r["customer_id"], _used)).fetchone()
        if _deb is None:
            for _rp, _rq in _reserved:
                c.execute("UPDATE products SET stock=CASE WHEN stock>=0 THEN stock+? ELSE stock END WHERE id=?", (_rq, _rp))
            _cust = c.execute("SELECT balance_cents FROM customers WHERE id=?", (r["customer_id"],)).fetchone()
            _bal = int(_cust["balance_cents"]) if _cust else 0
            raise HTTPException(409, f"Saldo insufficiente per ri-completare: il cliente ha {eur_fmt(_bal)}, servono {eur_fmt(_used)}. Accredita saldo o crea un nuovo ordine.")
        c.execute("INSERT INTO balance_movements(customer_id,delta_cents,balance_after,type,reason,order_id,actor,created_at) VALUES(?,?,?,?,?,?,?,?)", (r["customer_id"], -_used, int(_deb["balance_cents"]), "riaddebito", f"Ri-completamento ordine #{_ocode(r)}: saldo riaddebitato", oid, str(actor), int(time.time())))
        log_admin(c, actor, "balance_redebit", f"ordine #{oid} {_used}")

_order_locks = {}
_order_locks_mu = threading.Lock()
def _order_lock(oid):
    with _order_locks_mu:
        lk = _order_locks.get(oid)
        if lk is None:
            lk = threading.Lock(); _order_locks[oid] = lk
        return lk

def _stock_alerts(c, alerts):
    # Avvisa il proprietario quando un prodotto finisce o scende a 2 pezzi.
    if not alerts: return
    try:
        _och = _owner_chat_id(c)
        if not _och: return
        for _nm, _new in alerts:
            log_admin(c, "sistema", "stock_alert", f"{_nm}: {'esaurito' if _new == 0 else str(_new) + ' pezzi rimasti'}")
            if _new == 0:
                notify_telegram(_och, f"🔴 <b>Prodotto esaurito</b>\n\n<b>{esc_html(_nm)}</b> ha raggiunto 0 pezzi: non è più acquistabile finché non ricarichi le scorte in Admin → Prodotti.")
            else:
                notify_telegram(_och, f"🟠 <b>Scorte basse</b>\n\n<b>{esc_html(_nm)}</b>: restano solo <b>{_new}</b> pezzi.")
        c.commit()
    except Exception:
        pass

def _notify_restock(product_id):
    """Un posto si e liberato: avvisa chi era in lista d'attesa."""
    try:
        c = db()
        _pr = c.execute("SELECT name, stock FROM products WHERE id=?", (product_id,)).fetchone()
        if not _pr or int(_pr["stock"] or 0) == 0:
            c.close(); return
        _rows = c.execute("SELECT ra.id, ra.telegram_id, cu.lang clang FROM restock_alerts ra LEFT JOIN customers cu ON cu.id=ra.customer_id WHERE ra.product_id=? AND ra.notified=0", (product_id,)).fetchall()
        _sent_n = 0
        for _ra in _rows:
            _en = (_ra["clang"] or "it") == "en"
            _sent = notify_telegram(_ra["telegram_id"], (f"🔔 <b>Back in stock!</b>\n\n<b>{esc_html(_pr['name'])}</b> is available again in the shop: hurry, places are limited!" if _en else f"🔔 <b>Di nuovo disponibile!</b>\n\n<b>{esc_html(_pr['name'])}</b> è tornato disponibile nel negozio: affrettati, i posti sono limitati!"), {"inline_keyboard": [[{"text": "🛍️ Open the shop" if _en else "🛍️ Apri il negozio", "web_app": {"url": PUBLIC_URL + "/?add=" + str(product_id)}}]]} if PUBLIC_URL else None)
            if _sent:
                _sent_n += 1
                c.execute("DELETE FROM restock_alerts WHERE id=?", (_ra["id"],))
        if _rows: log_admin(c, "sistema", "restock_alerts_sent", f"{_pr['name']}: {_sent_n}/{len(_rows)} avvisi disponibilità")
        c.commit(); c.close()
    except Exception:
        pass

def apply_order_status(oid, status, actor, seller_admin_id=None, admin=None, expected_status=None, trial_auto_close=False):
    _lk = _order_lock(int(oid))
    if not _lk.acquire(timeout=6):
        raise TimeoutError("order busy")
    try:
        _t0 = time.time()
        _out = _apply_order_status_inner(oid, status, actor, seller_admin_id=seller_admin_id, admin=admin, expected_status=expected_status)
        _dt = time.time() - _t0
        if _dt > 3:
            print(f"SLOW STATUS: order={oid} status={status} dt={_dt:.1f}s", flush=True)
        return _out
    finally:
        _lk.release()

def _apply_order_status_inner(oid, status, actor, seller_admin_id=None, admin=None, expected_status=None):
    c = db(); r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Ordine non trovato")
    old_status = r["status"]
    # dl: vincolo sullo stato atteso, verificato DENTRO il lock ordine.
    # Annulla-cliente e auto-annullo passano expected_status: se un
    # Completa (o una prova) e arrivato prima, l'annullo non batte lo
    # stato nuovo (Completato->Annullato resta legale solo da Admin,
    # che non passa expected_status). Gia nello stato finale = ok
    # idempotente, nessun effetto ripetuto.
    _exp = None
    if expected_status is not None:
        _exp = (expected_status,) if isinstance(expected_status, str) else tuple(expected_status)
        if old_status not in _exp:
            if old_status == status:
                out = order_with_items(c, r); c.close(); return out
            c.close()
            raise HTTPException(409, "Questo ordine non può più essere annullato: scrivici in assistenza" if status == "Annullato" else f"Ordine già «{old_status}»: operazione non più possibile")
    if old_status == status and seller_admin_id is None:
        out = order_with_items(c, r); c.close(); return out
    _gift_notify = None
    _gift_cancel_notify = None
    _restock_pids = []
    _err = _order_transition_error(old_status, status, has_effects=_order_has_effects(c, r))
    if _err:
        c.close(); raise HTTPException(409, _err)
    _recomplete = (status in ("Completato", "Consegnato") and old_status in _DEAD_STATUSES)
    _upd = c.execute("UPDATE orders SET status=? WHERE id=? AND status=? RETURNING id", (status, oid, old_status)).fetchone()
    if _upd is None:
        # Un altro tocco (Admin + bot insieme) ha gia cambiato lo stato:
        # gli effetti collaterali li ha fatti lui, qui si restituisce solo
        # lo stato attuale senza ripeterli. Con expected_status (dl) uno
        # stato diverso dall'atteso e invece un errore chiaro: chi ha
        # chiesto l'annullo non deve credere che sia riuscito.
        r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if _exp is not None and r["status"] not in _exp and r["status"] != status:
            c.close()
            raise HTTPException(409, "Questo ordine non può più essere annullato: scrivici in assistenza" if status == "Annullato" else f"Ordine già «{r['status']}»: operazione non più possibile")
        out = order_with_items(c, r); c.close(); return out
    if _recomplete:
        try:
            _recomplete_compensations(c, oid, r, actor)
        except HTTPException:
            c.execute("UPDATE orders SET status=? WHERE id=? AND status=?", (old_status, oid, status))
            c.commit(); c.close(); raise
    if seller_admin_id is not None:
        if not admin or admin["role"] != "owner": c.close(); raise HTTPException(403, "Solo il proprietario assegna gli ordini")
        c.execute("UPDATE orders SET seller_admin_id=? WHERE id=?", (seller_admin_id or None, oid))
        if r["customer_id"]: c.execute("UPDATE customers SET seller_admin_id=? WHERE id=?", (seller_admin_id or None, r["customer_id"]))
    if status != old_status:
        log_admin(c, actor, "order_status", f"#{oid} {old_status} -> {status}")
        try:
            # completed_at = quando la vendita e diventata effettiva:
            # entra in uno stato di vendita -> ora; esce dagli stati di
            # vendita -> azzerata; Completato<->Consegnato la conserva.
            if status in _SALE_STATUSES and old_status not in _SALE_STATUSES:
                c.execute("UPDATE orders SET completed_at=? WHERE id=?", (int(time.time()), oid))
            elif status not in _SALE_STATUSES and old_status in _SALE_STATUSES:
                c.execute("UPDATE orders SET completed_at=0 WHERE id=?", (oid,))
        except Exception:
            pass
        if status in ("Completato", "Consegnato") and old_status not in ("Completato", "Consegnato"):
            r2 = r
            _was_active = c.execute("SELECT COUNT(*) n FROM subscriptions WHERE order_id=? AND status='active'", (oid,)).fetchone()["n"]
            activate_subscriptions(c, r2)
            maybe_pay_referral(c, r2)
            _cr_applied = _apply_credits(c, r2, actor)
            if ("gift_customer_id" in r2.keys() and r2["gift_customer_id"]) and (not _was_active or _cr_applied):
                _gift_notify = dict(r2)
        _undo_needed = (status in _DEAD_STATUSES and old_status not in _DEAD_STATUSES)
        if _undo_needed:
            _revoke_referral(c, r, actor)
            try:
                c.execute("UPDATE reviews SET visible=0 WHERE order_id=?", (oid,))
            except Exception:
                pass
            if "gift_customer_id" in r.keys() and r["gift_customer_id"]:
                _gift_cancel_notify = dict(r)
            _cr = c.execute("SELECT COALESCE(SUM(qty+COALESCE(bonus_qty,0)),0) q FROM order_items WHERE order_id=? AND plan_label='crediti'", (oid,)).fetchone()["q"]
            _tcid = r["gift_customer_id"] if ("gift_customer_id" in r.keys() and r["gift_customer_id"]) else r["customer_id"]
            if _cr and _tcid and int(r["credits_applied"] or 0):
                c.execute("UPDATE customers SET credits=MAX(0,COALESCE(credits,0)-?) WHERE id=?", (int(_cr), _tcid))
                c.execute("UPDATE orders SET credits_applied=0 WHERE id=?", (oid,))
                log_admin(c, actor, "credits_remove", f"ordine #{oid} -{_cr} crediti cliente {_tcid}")
            _undo_order_sub_effects(c, oid, r)
            # Le prove gratuite non prenotano stock: annullarle non deve
            # creare posti dal nulla. Solo cio che l'ordine aveva
            # prenotato viene ripristinato.
            if str(r["payment_method"] or "") != "prova":
                for _it in c.execute("SELECT product_id, qty FROM order_items WHERE order_id=?", (oid,)).fetchall():
                    _before = c.execute("SELECT stock FROM products WHERE id=?", (_it["product_id"],)).fetchone()
                    c.execute("UPDATE products SET stock=CASE WHEN stock>=0 THEN stock+? ELSE stock END WHERE id=?", (int(_it["qty"]), _it["product_id"]))
                    if _before and int(_before["stock"] or 0) == 0:
                        _restock_pids.append(_it["product_id"])
        if _undo_needed and int(r["balance_used_cents"] or 0) > 0:
            # Rimborso netto: dopo un ri-completamento (riaddebito) un
            # secondo annullo deve rimborsare di nuovo, una sola volta.
            _net = c.execute("SELECT COALESCE(SUM(delta_cents),0) s FROM balance_movements WHERE order_id=? AND type IN ('rimborso','riaddebito')", (oid,)).fetchone()["s"]
            if int(_net) < int(r["balance_used_cents"]):
                add_balance(c, r["customer_id"], int(r["balance_used_cents"]) - int(_net), "rimborso", f"Rimborso ordine #{_ocode(r)}", oid, actor)
                log_admin(c, actor, "balance_refund", f"ordine #{oid} {r['balance_used_cents']}")
    c.commit()
    _cv = db()
    try:
        _chk = _cv.execute("SELECT status FROM orders WHERE id=?", (oid,)).fetchone()
    finally:
        _cv.close()
    if not _chk or _chk["status"] != status:
        # The write did not become visible (lost commit): retry the whole
        # transition; the conditional UPDATE makes the retry safe and no
        # notification has gone out yet.
        c.close()
        raise TimeoutError("commit non visibile")
    r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone(); out = order_with_items(c, r); c.close()
    _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
    # Telegram notifications go out in the background: the tap must feel
    # instant, the message follows a moment later.
    def _notify_bg():
        try:
            if status != old_status: notify_customer_status(r, status, old_status=old_status, auto_cancel=(str(actor) == "sistema"), trial_auto_close=trial_auto_close)
        except BaseException: pass
        try:
            if _gift_notify:
                _c2 = db(); notify_gift_recipient(_c2, _gift_notify); _c2.close()
        except BaseException: pass
        try:
            if _gift_cancel_notify:
                _c3 = db(); notify_gift_cancelled(_c3, _gift_cancel_notify); _c3.close()
        except BaseException: pass
        try:
            for _rpid in _restock_pids:
                _notify_restock(_rpid)
        except BaseException: pass
    threading.Thread(target=_notify_bg, daemon=True).start()
    return out

class ManualOrderIn(BaseModel):
    client_key: str = "" 
    customer_id: Optional[int] = None
    customer_name: str = ""
    telegram_id: str = ""
    product_id: int
    qty: int = 1
    plan: int = 0
    status: str = "Completato"
    note: str = ""
    total_override_cents: Optional[int] = None

def _parse_tags(raw):
    try:
        v = json.loads(raw or "[]")
        if isinstance(v, list): return [str(x) for x in v if str(x).strip()]
    except Exception:
        pass
    return [t.strip() for t in str(raw or "").split(",") if t.strip()]

def _norm_tags(tags):
    out = []; seen = set()
    for t in (tags or []):
        t = " ".join(str(t).strip().split())[:30]
        if t and t.lower() not in seen:
            seen.add(t.lower()); out.append(t)
        if len(out) >= 10: break
    return out

def _segment_label(seg):
    if seg and str(seg).startswith("tag:"): return "🏷️ Tag: " + str(seg)[4:]
    return SEGMENT_LABELS.get(seg or "all", seg or "all")

def _home_reviews_load():
    # Solo recensioni reali visibili con testo: le seed ratings non
    # inventano testi. Migliori prima, poi piu recenti.
    c = db()
    try:
        rows = c.execute("SELECT r.stars, r.text, r.created_at, cu.name, p.name AS pname, CASE WHEN o.id IS NOT NULL AND COALESCE(o.payment_method,'')<>'prova' AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') THEN 1 ELSE 0 END AS verified FROM reviews r LEFT JOIN customers cu ON cu.id=r.customer_id LEFT JOIN products p ON p.id=r.product_id LEFT JOIN orders o ON o.id=r.order_id WHERE r.visible=1 AND TRIM(COALESCE(r.text,''))<>'' ORDER BY r.stars DESC, r.created_at DESC LIMIT 6").fetchall()
    except Exception:
        rows = []
    c.close()
    return {"home_reviews": [{"stars": r["stars"], "text": (r["text"] or "")[:220], "created_at": r["created_at"], "name": (r["name"] or "Cliente"), "product": (r["pname"] or ""), "verified": int(r["verified"] or 0)} for r in rows]}

SEGMENT_LABELS = {"all": "Tutti gli utenti", "customers": "Clienti (hanno comprato)", "silver": "Silver e superiori", "gold": "Gold e Platinum", "expiring": "Scadenza entro 7 giorni", "expired": "Scaduti", "inactive": "Inattivi da 30 giorni"}

_ann_last = {"v": None}

def _announcements_load():
    c = db(); rows = c.execute("SELECT id,title,text,title_en,text_en,pinned,created_at FROM announcements WHERE active=1 AND COALESCE(publish_at,0)<=? AND (COALESCE(ends_at,0)=0 OR ends_at>?) ORDER BY pinned DESC, id DESC LIMIT 20", (int(time.time()), int(time.time()))).fetchall(); c.close()
    out = {"announcements": [{"id": r["id"], "title": r["title"], "text": r["text"], "title_en": r["title_en"] or "", "text_en": r["text_en"] or "", "pinned": r["pinned"], "created_at": r["created_at"]} for r in rows]}
    # La query e riuscita: zero annunci e la verita (ultimo eliminato o
    # disattivato). Uno stallo solleva un'eccezione e la cache SWR serve
    # la copia precedente: niente fallback che resusciti annunci morti.
    _ann_last["v"] = out
    return out

@app.get("/api/announcements")
def announcements_public():
    return _cached_swr("announcements", 60, _announcements_load)

class AnnouncementIn(BaseModel):
    title: str = ""
    text: str
    pinned: bool = False
    publish_at: int = 0
    ends_at: int = 0

@app.get("/api/admin/announcements")
def announcements_admin(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    return _cached_swr("ann_admin", 30, _ann_admin_load)

def _ann_admin_load():
    c = db(); rows = c.execute("SELECT * FROM announcements ORDER BY pinned DESC, id DESC LIMIT 30").fetchall(); c.close()
    return {"announcements": [{"id": r["id"], "title": r["title"], "text": r["text"], "pinned": r["pinned"], "active": r["active"], "created_at": r["created_at"], "created_by": r["created_by"], "publish_at": (r["publish_at"] if "publish_at" in r.keys() else 0), "ends_at": (r["ends_at"] if "ends_at" in r.keys() else 0)} for r in rows]}

@app.post("/api/admin/announcements")
def announcements_create(body: AnnouncementIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    if not (body.text or "").strip(): raise HTTPException(400, "Scrivi il testo dell'annuncio")
    _title = (body.title or "").strip()[:120]; _text = body.text.strip()[:2000]
    _title_en = translate_it_en(_title) if _title else ""
    _text_en = translate_it_en(_text)
    _pub = int(body.publish_at or 0)
    if _pub and _pub <= int(time.time()): _pub = 0
    if int(body.ends_at or 0) and _pub and int(body.ends_at) <= _pub: raise HTTPException(400, "La scadenza deve essere dopo la pubblicazione")
    c = db(); cur = c.execute("INSERT INTO announcements(title,text,title_en,text_en,pinned,active,created_by,created_at,publish_at,ends_at) VALUES(?,?,?,?,?,1,?,?,?,?)", (_title, _text, _title_en or "", _text_en or "", 1 if body.pinned else 0, admin["username"], int(time.time()), _pub, int(body.ends_at or 0)))
    log_admin(c, admin["username"], "announcement", f"annuncio {cur.lastrowid}" + (f" «{_title}»" if _title else "") + (f" · programmato {_pub}" if _pub else " · pubblicato ora") + (f" · scade {int(body.ends_at)}" if int(body.ends_at or 0) else ""))
    c.commit(); c.close(); _cache_bust("announcements", "ann_admin"); _bust_lists()
    return {"ok": True, "id": cur.lastrowid}

@app.patch("/api/admin/announcements/{aid}")
def announcements_patch(aid: int, body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    c = db()
    if not c.execute("SELECT id FROM announcements WHERE id=?", (aid,)).fetchone(): c.close(); raise HTTPException(404, "Annuncio non trovato")
    if "active" in body: c.execute("UPDATE announcements SET active=? WHERE id=?", (1 if body["active"] else 0, aid))
    if "pinned" in body: c.execute("UPDATE announcements SET pinned=? WHERE id=?", (1 if body["pinned"] else 0, aid))
    if "publish_at" in body:
        _np = int(body["publish_at"] or 0)
        if _np and _np <= int(time.time()): _np = 0
        c.execute("UPDATE announcements SET publish_at=? WHERE id=?", (_np, aid))
    if "ends_at" in body: c.execute("UPDATE announcements SET ends_at=? WHERE id=?", (int(body["ends_at"] or 0), aid))
    _what = []
    if "active" in body: _what.append("attivato" if body["active"] else "disattivato")
    if "pinned" in body: _what.append("fissato" if body["pinned"] else "non fissato")
    if "publish_at" in body: _what.append("pubblica ora" if not int(body["publish_at"] or 0) else f"riprogrammato {int(body['publish_at'])}")
    if "ends_at" in body: _what.append(f"scadenza {int(body['ends_at'] or 0)}")
    log_admin(c, admin["username"], "announcement_patch", f"annuncio {aid}" + ((" · " + ", ".join(_what)) if _what else ""))
    c.commit(); c.close(); _cache_bust("announcements", "ann_admin"); _bust_lists()
    return {"ok": True, "id": aid}

@app.delete("/api/admin/announcements/{aid}")
def announcements_delete(aid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    c = db()
    _ann = c.execute("SELECT title FROM announcements WHERE id=?", (aid,)).fetchone()
    if not _ann: c.close(); raise HTTPException(404, "Annuncio non trovato")
    c.execute("DELETE FROM announcements WHERE id=?", (aid,))
    log_admin(c, admin["username"], "announcement_delete", f"annuncio {aid}" + (f" «{_ann['title']}»" if _ann["title"] else ""))
    c.commit(); c.close(); _cache_bust("announcements", "ann_admin"); _bust_lists()
    return {"ok": True}


# ---------- er: compatibilita/Q&A/avvisi/contest/post giornaliero ----------
class QaIn(BaseModel):
    question: str = ""
class QaAnswerIn(BaseModel):
    answer: str = ""; visible: bool = True

def _er_tables(c):
    c.execute("CREATE TABLE IF NOT EXISTS product_qa(id INTEGER PRIMARY KEY, product_id INTEGER NOT NULL, customer_id INTEGER, telegram_id TEXT DEFAULT '', name TEXT DEFAULT '', question TEXT NOT NULL, answer TEXT DEFAULT '', visible INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, answered_at INTEGER DEFAULT 0, answered_by TEXT DEFAULT '')")
    c.execute("CREATE TABLE IF NOT EXISTS new_product_alerts(telegram_id TEXT PRIMARY KEY, customer_id INTEGER, lang TEXT DEFAULT 'it', created_at INTEGER NOT NULL, last_product_id INTEGER DEFAULT 0)")

def _notify_new_product(pid, name):
    try:
        c = db(); _er_tables(c)
        rows = c.execute("SELECT telegram_id, lang FROM new_product_alerts WHERE COALESCE(last_product_id,0)<>?", (int(pid),)).fetchall()
        _sent_np = 0
        for r in rows:
            _en = (r["lang"] or "it") == "en"
            _kb = {"inline_keyboard": [[{"text": "🛍️ View product" if _en else "🛍️ Vedi prodotto", "web_app": {"url": PUBLIC_URL + "/?dl=dl_p_" + str(pid) + "_c-novita"}}]]} if PUBLIC_URL else None
            _ok = notify_telegram(r["telegram_id"], (f"🆕 <b>New in the shop!</b>\n\n<b>{esc_html(name)}</b> is now available." if _en else f"🆕 <b>Novità nel negozio!</b>\n\n<b>{esc_html(name)}</b> è ora disponibile."), _kb)
            if _ok:
                _sent_np += 1
                c.execute("UPDATE new_product_alerts SET last_product_id=? WHERE telegram_id=?", (int(pid), r["telegram_id"])); c.commit()
        if rows: log_admin(c, "sistema", "new_product_alerts_sent", f"{name}: {_sent_np}/{len(rows)} avvisi novità"); c.commit()
        c.close()
    except Exception:
        pass

@app.get("/api/products/{pid}/qa")
def product_qa_list(pid: int):
    c = db()
    try:
        _er_tables(c)
        rows = c.execute("SELECT id, name, question, answer, created_at, answered_at FROM product_qa WHERE product_id=? AND visible=1 AND COALESCE(answer,'')<>'' ORDER BY answered_at DESC, id DESC LIMIT 30", (pid,)).fetchall()
        return {"items": [dict(r) for r in rows]}
    finally: c.close()

@app.post("/api/products/{pid}/qa")
def product_qa_ask(pid: int, body: QaIn, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram per fare una domanda")
    if cust["blocked"]: raise HTTPException(403, "Non puoi usare questa funzione. Contatta il proprietario del negozio.")
    q = " ".join(str(body.question or "").split())[:500]
    if len(q) < 5: raise HTTPException(400, "Scrivi una domanda un po' più completa")
    c = db()
    try:
        _er_tables(c)
        prod = c.execute("SELECT id, name FROM products WHERE id=? AND visible=1", (pid,)).fetchone()
        if not prod: raise HTTPException(404, "Prodotto non trovato")
        _recent = c.execute("SELECT COUNT(*) n FROM product_qa WHERE telegram_id=? AND created_at>?", (str(cust["telegram_id"]), int(time.time()) - 86400)).fetchone()["n"]
        if _recent >= 5: raise HTTPException(429, "Hai già fatto 5 domande oggi: riprova domani o scrivici in assistenza")
        cur = c.execute("INSERT INTO product_qa(product_id,customer_id,telegram_id,name,question,created_at) VALUES(?,?,?,?,?,?)", (pid, cust["id"], str(cust["telegram_id"]), str(cust["name"] or "")[:80], q, int(time.time())))
        c.commit(); qid = cur.lastrowid
        oc = _owner_chat_id(c)
    finally: c.close()
    if oc: notify_telegram(oc, f"❓ <b>Nuova domanda prodotto</b>\n<b>{esc_html(prod['name'])}</b>\n{esc_html(q)}\n\nRispondi da Admin → Negozio → Domande prodotto.")
    return {"ok": True, "id": qid, "pending": True}

@app.get("/api/admin/qa")
def admin_qa_list(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    try:
        _er_tables(c)
        rows = c.execute("SELECT q.*, p.name product_name FROM product_qa q LEFT JOIN products p ON p.id=q.product_id ORDER BY (COALESCE(q.answer,'')='') DESC, q.id DESC LIMIT 100").fetchall()
        return {"items": [dict(r) for r in rows]}
    finally: c.close()

@app.patch("/api/admin/qa/{qid}")
def admin_qa_answer(qid: int, body: QaAnswerIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    ans = " ".join(str(body.answer or "").split())[:1000]
    c = db()
    try:
        _er_tables(c)
        row = c.execute("SELECT q.*, p.name product_name FROM product_qa q LEFT JOIN products p ON p.id=q.product_id WHERE q.id=?", (qid,)).fetchone()
        if not row: raise HTTPException(404, "Domanda non trovata")
        c.execute("UPDATE product_qa SET answer=?, visible=?, answered_at=?, answered_by=? WHERE id=?", (ans, 1 if body.visible else 0, int(time.time()) if ans else 0, admin["username"], qid))
        log_admin(c, admin["username"], "qa_answer", f"domanda {qid} · {row['product_name'] or 'prodotto'} · {'risposta pubblicata' if ans and body.visible else 'risposta nascosta' if ans else 'risposta rimossa'}")
        c.commit(); tid = row["telegram_id"]; pname = row["product_name"] or ""
    finally: c.close()
    if ans and tid: notify_telegram(tid, f"❓ <b>Risposta alla tua domanda</b>\n<b>{esc_html(pname)}</b>\n{esc_html(ans)}")
    return {"ok": True}

@app.delete("/api/admin/qa/{qid}")
def admin_qa_delete(qid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    try:
        _er_tables(c); _qr = c.execute("SELECT p.name product_name FROM product_qa q LEFT JOIN products p ON p.id=q.product_id WHERE q.id=?", (qid,)).fetchone()
        c.execute("DELETE FROM product_qa WHERE id=?", (qid,)); log_admin(c, admin["username"], "qa_delete", f"domanda {qid}" + (f" · {_qr['product_name']}" if _qr and _qr["product_name"] else "")); c.commit(); return {"ok": True}
    finally: c.close()

@app.get("/api/new-product-alert")
def new_product_alert_status(x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=False)
    if not cust: return {"on": False, "guest": True}
    c = db()
    try:
        _er_tables(c); r = c.execute("SELECT telegram_id FROM new_product_alerts WHERE telegram_id=?", (str(cust["telegram_id"]),)).fetchone(); return {"on": bool(r)}
    finally: c.close()

@app.post("/api/new-product-alert")
def new_product_alert_on(body: dict = None, x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    if cust["blocked"]: raise HTTPException(403, "Non puoi usare questa funzione. Contatta il proprietario del negozio.")
    lang = "en" if str((body or {}).get("lang") or "") == "en" else "it"
    c = db()
    try:
        _er_tables(c)
        c.execute("INSERT INTO new_product_alerts(telegram_id,customer_id,lang,created_at) VALUES(?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET customer_id=excluded.customer_id, lang=excluded.lang", (str(cust["telegram_id"]), cust["id"], lang, int(time.time())))
        c.commit(); return {"ok": True, "on": True}
    finally: c.close()

@app.delete("/api/new-product-alert")
def new_product_alert_off(x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db()
    try:
        _er_tables(c); c.execute("DELETE FROM new_product_alerts WHERE telegram_id=?", (str(cust["telegram_id"]),)); c.commit(); return {"ok": True, "on": False}
    finally: c.close()

@app.get("/api/contest")
def contest_public():
    c = db()
    try:
        st = get_settings(c)
        if str(st.get("contest_enabled") or "0") != "1": return {"enabled": False, "items": []}
        rows = c.execute("SELECT r.referrer_telegram_id tid, COUNT(*) valid, COALESCE(bu.first_name,'') name, COALESCE(bu.username,'') username FROM referrals r LEFT JOIN bot_users bu ON bu.telegram_id=r.referrer_telegram_id WHERE r.bonus_paid=1 GROUP BY r.referrer_telegram_id, bu.first_name, bu.username ORDER BY valid DESC LIMIT 10").fetchall()
        items = []
        for i, r in enumerate(rows):
            nm = (r["name"] or "").strip() or (("@" + r["username"]) if r["username"] else "Cliente")
            items.append({"rank": i + 1, "name": nm[:40], "valid": int(r["valid"] or 0)})
        return {"enabled": True, "title": st.get("contest_title", ""), "title_en": st.get("contest_title_en", ""), "prize": st.get("contest_prize", ""), "prize_en": st.get("contest_prize_en", ""), "ends_at": int(float(st.get("contest_ends_at") or 0)), "items": items}
    finally: c.close()

def _rome_tz():
    import datetime as _dt
    try:
        from zoneinfo import ZoneInfo; return ZoneInfo("Europe/Rome")
    except Exception:
        return _dt.timezone.utc

def _daily_events(st, target_date=None):
    """Eventi del giorno target (Europe/Rome): tutti gli sport.
    fe: target puo' essere domani quando il primo evento e' notturno/
    mattutino e il post parte la sera prima."""
    import datetime as _dt
    tz = _rome_tz(); now = _dt.datetime.now(tz)
    if isinstance(target_date, str) and target_date:
        target = _dt.date.fromisoformat(target_date)
    elif isinstance(target_date, _dt.datetime):
        target = target_date.date()
    elif isinstance(target_date, _dt.date):
        target = target_date
    else:
        target = now.date()
    start = _dt.datetime.combine(target, _dt.time.min, tzinfo=tz); end = start + _dt.timedelta(days=1)
    ms = [m for m in _matches_list(st or {}) if start.timestamp() <= int(m.get("ts") or 0) < end.timestamp()]
    ms.sort(key=lambda m: int(m.get("ts") or 0))
    # datetime del giorno target (ora corrente) per data/giorno in foto
    return ms, _dt.datetime.combine(target, now.timetz()), tz

def _daily_day_label(target, now):
    import datetime as _dt
    if isinstance(target, _dt.datetime): target = target.date()
    if target == now.date(): return "oggi"
    if target == now.date() + _dt.timedelta(days=1): return "domani"
    return target.strftime("%d/%m/%Y")

def _daily_schedule(st, now=None):
    """fe (Giacomo): post PRIMA del primo evento del giorno.
    Ora abituale = tetto normale (default 9); se il primo evento e'
    prima, si anticipa di lead ore (default 2). Se l'anticipo cade
    in notte (23-07) si pubblica alle 21 della sera prima col giorno
    target = domani, invece di svegliare il gruppo o perdere eventi
    delle 01:30. Ritorna candidati oggi+domani ordinati."""
    import datetime as _dt
    tz = _rome_tz(); now = now or _dt.datetime.now(tz)
    try: hour = max(0, min(23, int((st or {}).get("daily_post_hour") or 9)))
    except Exception: hour = 9
    try: lead = max(1, min(6, int((st or {}).get("daily_post_lead_hours") or 2)))
    except Exception: lead = 2
    out = []
    for offset in (0, 1):
        target = now.date() + _dt.timedelta(days=offset)
        ms, _td, _tz = _daily_events(st, target)
        preferred = _dt.datetime.combine(target, _dt.time(hour, 0), tzinfo=tz)
        first = _dt.datetime.fromtimestamp(int(ms[0]["ts"]), tz) if ms else None
        due = min(preferred, first - _dt.timedelta(hours=lead)) if first else preferred
        if first and due < preferred and (due.hour >= 23 or due.hour < 7):
            if due.date() == target and first.hour >= 7:
                # primo evento mattutino: 07:00 basta, niente sera prima
                due = _dt.datetime.combine(target, _dt.time(7, 0), tzinfo=tz)
            else:
                due = _dt.datetime.combine(target - _dt.timedelta(days=1), _dt.time(21, 0), tzinfo=tz)
        out.append({"target_date": target.isoformat(), "due": due, "first": first,
                    "events": len(ms), "preferred": preferred, "lead_hours": lead})
    return out

_DAILY_CAPTION_DEFAULT = "📅 Eventi di oggi — {data}\n\n🔁 JoyTV in scadenza? Rinnova dal negozio: i giorni residui restano.\n🍿 JoyTV: live, film e serie TV. NOWPTV anche su iPhone/iPad e Samsung/LG."
_DAILY_KB = {"inline_keyboard": [[
    {"text": "🛍️ Apri Shop", "url": "https://t.me/RainbowServiceShopBot?startapp=dl_s_c-gruppo-joytv"},
    {"text": "📅 Apri Eventi", "url": "https://t.me/RainbowServiceShopBot?startapp=dl_e_c-gruppo-joytv"}]]}

def _clean_daily_template(tpl):
    _keep = [ln.rstrip() for ln in str(tpl or "").splitlines()
             if "{partite}" not in ln and "{link}" not in ln
             and "t.me/RainbowServiceShopBot" not in ln]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(_keep)).strip()[:2000]

def _daily_post_text(st, template_override=None, target_date=None):
    """ff: didascalia CORTA. Gli eventi sono gia' nella foto: niente
    lista duplicata, niente link nel testo (due pulsanti Shop/Eventi).
    Modelli vecchi con {partite}/{link}: quelle righe vengono tolte e
    gli spazi collassati (niente buchi vuoti se non ci sono eventi)."""
    import datetime as _dt
    ms, now, tz = _daily_events(st, target_date)
    _label = _daily_day_label(now, _dt.datetime.now(tz))
    tpl = str(template_override if template_override is not None else ((st or {}).get("daily_post_template") or "")).strip()
    if not tpl:
        tpl = _DAILY_CAPTION_DEFAULT
    # via righe con lista eventi/link (duplicati della foto/pulsanti)
    tpl = _clean_daily_template(tpl)
    if not tpl:
        tpl = _DAILY_CAPTION_DEFAULT
    if _label in ("oggi", "domani"):
        tpl = tpl.replace("Eventi di oggi", f"Eventi di {_label}").replace("eventi di oggi", f"eventi di {_label}")
    text = tpl.replace("{data}", now.strftime("%d/%m/%Y")).replace("{ora}", _dt.datetime.now(tz).strftime("%H:%M"))
    if not ms:
        # nessun evento: riga compatta subito sotto il titolo, senza
        # spazi vuoti doppi/tripli
        _lines = [ln for ln in text.splitlines()]
        _note = f"Nessun evento in programma {_label}."
        if _lines and _note not in text:
            _lines.insert(1, _note)
            text = "\n".join(_lines)
    # collasso spazi: max una riga vuota, niente spazi a fine riga
    text = "\n".join(ln.rstrip() for ln in text.splitlines())
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    if len(text) > 1000:
        text = text[:1000].rstrip()
    text = esc_html(text)
    _first, _sep, _rest = text.partition("\n")
    if _first: text = f"<b>{_first}</b>" + (_sep + _rest if _sep else "")
    return text, len(ms)

# er (emendamento collage, Giacomo "bello" 2026-12-27): foto unica del
# post gruppo = poster neon JoyTV di TUTTI gli sport del giorno, sezioni
# per competizione/sport, loghi originali fonte (hb/ab squadre, lb header),
# orari e nomi. Logo mancante/rotto -> cerchio con iniziali; generazione
# fallita -> si invia solo il testo (mai post perso per la foto).
_DAILY_SPORT_LABEL = {"calcio": "CALCIO", "basket": "BASKET", "tennis": "TENNIS", "motori": "MOTORI"}
_DAILY_LOGO_CACHE = {}

def _daily_logo(url):
    url = str(url or "").strip()
    if not url.startswith("https://"):
        return None
    with _IMG_CACHE_LOCK:
        hit = _DAILY_LOGO_CACHE.get(url, False)
    if hit is not False:
        return hit.copy() if hit is not None else None
    out = None
    try:
        import httpx as _hx
        with _hx.Client(timeout=4, follow_redirects=True, trust_env=False) as _cl, _cl.stream("GET", url) as _r:
            if _r.status_code == 200:
                _buf = b""
                for _chunk in _r.iter_bytes(65536):
                    _buf += _chunk
                    if len(_buf) > 256 * 1024:  # ex: tetto byte dimezzato
                        _buf = b""; break
                if _buf:
                    from PIL import Image as _Im
                    import io as _io
                    _im = _Im.open(_io.BytesIO(_buf))
                    # ex: tetto pixel PRIMA della decodifica piena: un PNG
                    # piccolo ma enorme (decompression bomb) non deve mai
                    # allocare centinaia di MB nel processo.
                    if _im.width > 2048 or _im.height > 2048 or _im.width * _im.height > 1500000:
                        _im.close(); raise ValueError("logo troppo grande")
                    try: _im.draft("RGBA", (256, 256))
                    except Exception: pass
                    _im.load(); _im.thumbnail((256, 256))
                    out = _im.convert("RGBA"); _im.close()
    except Exception:
        out = None
    with _IMG_CACHE_LOCK:
        while len(_DAILY_LOGO_CACHE) >= 40:
            _DAILY_LOGO_CACHE.pop(next(iter(_DAILY_LOGO_CACHE)), None)
        _DAILY_LOGO_CACHE[url] = out
    return out.copy() if out is not None else None

_DAILY_COMP_ORDER = ["Serie A", "Serie B", "Coppa Italia", "Supercoppa Italiana", "Premier League", "FA Cup", "La Liga", "Copa del Rey", "Bundesliga", "DFB-Pokal", "Ligue 1", "Coupe de France", "Champions League", "Europa League", "Conference League", "NBA", "Eurolega", "ATP", "WTA", "Formula 1", "MotoGP"]
_DAILY_COMP_FLAG = {"Serie A": "IT", "Serie B": "IT", "Coppa Italia": "IT", "Supercoppa Italiana": "IT", "Premier League": "EN", "FA Cup": "EN", "La Liga": "ES", "Copa del Rey": "ES", "Bundesliga": "DE", "DFB-Pokal": "DE", "Ligue 1": "FR", "Coupe de France": "FR", "Champions League": "EU", "Europa League": "EU", "Conference League": "EU", "NBA": "US", "Eurolega": "EU", "ATP": "EU", "WTA": "EU", "Formula 1": "EU", "MotoGP": "EU"}

_DAILY_COLLAGE_CACHE = {}

def _daily_collage_png(st, style=None, target_date=None):
    """ex: wrapper anti-crash. Una generazione alla volta (semaforo
    condiviso col referral) e cache per giorno/stile/eventi: anteprima
    Admin (due stili), invio di prova e post automatico riusano la
    stessa immagine invece di rigenerare poster 1080x~3100 in parallelo.
    Occupato oltre il timeout -> None, il post parte solo testo."""
    try:
        ms, now, _tz = _daily_events(st, target_date)
    except Exception:
        return None
    if not ms:
        return None
    _style = "elegant" if str(style or (st or {}).get("daily_post_style") or "neon") == "elegant" else "neon"
    _key = (now.strftime("%Y-%m-%d"), _style,
            tuple((int(m.get("ts") or 0), str(m.get("teams") or ""), str(m.get("comp") or ""),
                   str(m.get("hb") or ""), str(m.get("ab") or ""), str(m.get("lb") or "")) for m in ms[:24]))
    with _IMG_CACHE_LOCK:
        hit = _DAILY_COLLAGE_CACHE.get(_key)
    if hit:
        return hit
    if not _IMG_SEM.acquire(timeout=20):
        print("COLLAGE SKIP: generazione immagine occupata", flush=True)
        return None
    try:
        with _IMG_CACHE_LOCK:
            hit = _DAILY_COLLAGE_CACHE.get(_key)
        if hit:
            return hit
        png = _daily_collage_render(st, style=_style, target_date=target_date)
        if png:
            with _IMG_CACHE_LOCK:
                while len(_DAILY_COLLAGE_CACHE) >= 4:
                    _DAILY_COLLAGE_CACHE.pop(next(iter(_DAILY_COLLAGE_CACHE)), None)
                _DAILY_COLLAGE_CACHE[_key] = png
        return png
    finally:
        _IMG_SEM.release()
        _malloc_trim()

def _daily_collage_render(st, style=None, target_date=None):
    """PNG poster eventi di oggi o None (fallback testo).

    Basi fedeli alle prove approvate da Giacomo (2026-12-27 sera):
    - neon: stadio notturno con riflettori, logo JoyTV con fiamma,
      banner «Eventi in programma per oggi» + data, righe neon con
      competizione a sinistra, orario in pillola, loghi squadre grandi
      sopra i nomi e VS colorato;
    - elegante: cornice premium scura, «EVENTI DI OGGI» serif con
      arcobaleno, data in pillola, stesse righe sobrie.
    Footer entrambe: arcobaleno + «Rainbow Service Shop». Sezioni per competizione/sport solo con eventi quel giorno,
    logo competizione originale lb, loghi squadre hb/ab; mancanti ->
    bandiera/iniziali. Nessun canale TV inventato. Max 16 righe."""
    try:
        from PIL import Image, ImageDraw, ImageFont, ImageFilter
        Image.MAX_IMAGE_PIXELS = 4000000  # ey: tetto pixel anti decompression-bomb
        import io as _io, datetime as _dt, math as _math
        ms, now, tz = _daily_events(st, target_date)
        _label = _daily_day_label(now, _dt.datetime.now(tz))
        if not ms:
            return None
        elegant = (str(style or (st or {}).get("daily_post_style") or "neon") == "elegant")
        def comp_of(m):
            return str(m.get("comp") or _DAILY_SPORT_LABEL.get(str(m.get("sport") or "calcio"), "Eventi")).strip() or "Eventi"
        def prio(m):
            c = comp_of(m)
            return (_DAILY_COMP_ORDER.index(c) if c in _DAILY_COMP_ORDER else 99, int(m.get("ts") or 0))
        shown = sorted(ms, key=prio)[:16]; extra = len(ms) - len(shown)
        sections = []
        for c in _DAILY_COMP_ORDER + sorted({comp_of(m) for m in shown} - set(_DAILY_COMP_ORDER)):
            rows = sorted([m for m in shown if comp_of(m) == c], key=lambda m: int(m.get("ts") or 0))
            if rows:
                sections.append((c, rows))
        W = 1080; HEAD = 402 if elegant else 392; ROW = 152; GAP = 14; FOOT = 168
        H = HEAD + sum(ROW * len(r) + GAP for _, r in sections) + (44 if extra else 0) + FOOT
        img = Image.new("RGB", (W, H), (4, 6, 26))
        dr = ImageDraw.Draw(img, "RGBA")
        # --- sfondo: gradiente + stadio (riflettori, spalti, strisce) ---
        for y in range(H):
            t = y / max(1, H)
            if elegant:
                dr.line([(0, y), (W, y)], fill=(int(6 + 8 * t), int(6 + 6 * t), int(18 + 16 * t)))
            else:
                dr.line([(0, y), (W, y)], fill=(int(4 + 14 * t), int(6 + 8 * t), int(34 + 26 * t)))
        _rb = [(239, 68, 68), (249, 115, 22), (234, 179, 8), (34, 197, 94), (59, 130, 246), (168, 85, 247)]
        if elegant:
            # archi arcobaleno angoli + cornice premium
            for i, col in enumerate(_rb):
                dr.arc([W - 300 + i * 9, -360 + i * 9, W + 320 - i * 9, 260 - i * 9], 90, 200, fill=col + (150,), width=5)
                dr.arc([-330 + i * 9, H - 330 + i * 9, 290 - i * 9, H + 290 - i * 9], 270, 20, fill=col + (130,), width=5)
            dr.rounded_rectangle([18, 18, W - 18, H - 18], radius=34, outline=(190, 180, 220, 170), width=2)
            dr.rounded_rectangle([26, 26, W - 26, H - 26], radius=28, outline=(120, 110, 170, 90), width=1)
        else:
            # spalti laterali + folla (punti deterministici)
            for side in (0, 1):
                for k in range(7):
                    x0 = -260 + k * 26 if side == 0 else W + 260 - k * 26
                    dr.arc([x0 - 330, 120 + k * 30, x0 + 330, 760 + k * 30], 300 if side == 0 else 120, 60 if side == 0 else 240,
                           fill=(90, 130, 255, 60), width=3)
                for i in range(420):
                    px = (i * 173 + side * 61) % 150; py = 300 + (i * 271) % max(200, H - 520)
                    x = px if side == 0 else W - px
                    col = [(255, 210, 120), (140, 200, 255), (255, 150, 210), (220, 230, 255)][i % 4]
                    dr.ellipse([x, py, x + 3, py + 3], fill=col + (90,))
            # riflettori: fasci + cluster luci angoli alti
            for side in (0, 1):
                cx = 46 if side == 0 else W - 46
                for k in range(9):
                    tx = 240 + k * 62 if side == 0 else W - 240 - k * 62
                    dr.line([(cx, 210), (tx, 470)], fill=(150, 210, 255, 26), width=7)
                for r in range(4):
                    for cix in range(6):
                        x = cx + (cix - 2.5) * 17 * (1 if side == 0 else -1); y = 168 + r * 17
                        dr.ellipse([x - 6, y - 6, x + 6, y + 6], fill=(235, 248, 255, 235))
                        dr.ellipse([x - 13, y - 13, x + 13, y + 13], fill=(160, 220, 255, 46))
            # strisce neon diagonali
            for i, col in enumerate([(255, 0, 128), (0, 190, 255), (140, 60, 255), (255, 140, 0)]):
                for k in range(16):
                    a = max(0, 86 - k * 6)
                    dr.line([(-80 + i * 46, 300 - k * 2), (300 + i * 44, -30 - k * 2)], fill=col + (a,), width=3)
                    dr.line([(W + 80 - i * 46, 320 - k * 2), (780 - i * 44, -20 - k * 2)], fill=col + (a,), width=3)
            # prato in basso
            for y in range(H - 92, H):
                t = (y - (H - 92)) / 92
                dr.line([(0, y), (W, y)], fill=(int(4 + 6 * t), int(10 + 12 * t), int(34 + 20 * t)))
            for i in range(9):
                if i % 2 == 0:
                    dr.polygon([(i * W // 9, H), ((i + 1) * W // 9, H), (W // 2 + (i + 1 - 4.5) * 46, H - 92), (W // 2 + (i - 4.5) * 46, H - 92)], fill=(255, 255, 255, 16))
        _FONTS = {
            (True, True, False): ["/usr/share/fonts/truetype/dejavu/DejaVuSans-BoldOblique.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-BoldItalic.ttf", "/usr/share/fonts/truetype/noto/NotoSans-BoldItalic.ttf"],
            (True, False, False): ["/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf", "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf"],
            (False, True, False): ["/usr/share/fonts/truetype/dejavu/DejaVuSans-Oblique.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Italic.ttf"],
            (False, False, False): ["/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf"],
            (True, False, True): ["/usr/share/fonts/truetype/dejavu/DejaVuSerif-Bold.ttf"],
            (True, True, True): ["/usr/share/fonts/truetype/dejavu/DejaVuSerif-Bold.ttf"],
            (False, False, True): ["/usr/share/fonts/truetype/dejavu/DejaVuSerif.ttf"],
            (False, True, True): ["/usr/share/fonts/truetype/dejavu/DejaVuSerif.ttf"],
        }
        def font(sz, bold=False, italic=False, serif=False):
            if not italic and not serif:
                try: return _embedded_font(sz, bold)  # ez: stesso font con euro anche nel collage
                except Exception: pass
            for p in _FONTS.get((bold, italic, serif), []):
                try: return ImageFont.truetype(p, sz)
                except Exception: pass
            try: return ImageFont.load_default(size=sz)
            except Exception: return ImageFont.load_default()
        def fit(text, sz, maxw, bold=False, italic=False, serif=False):
            text = str(text or "")
            while sz > 13 and dr.textlength(text, font=font(sz, bold, italic, serif)) > maxw:
                sz -= 2
            fnt = font(sz, bold, italic, serif)
            if dr.textlength(text, font=fnt) > maxw:
                while text and dr.textlength(text + "…", font=fnt) > maxw: text = text[:-1].rstrip()
                text = (text + "…") if text else "…"
            return text, fnt
        def grad_box(x0, y0, x1, y1, c1, c2, radius=18, outline=None, width=2):
            _w, _h = int(x1 - x0), int(y1 - y0)
            _strip = Image.new("RGB", (_w, 1))
            for x in range(_w):
                t = x / max(1, _w - 1)
                _strip.putpixel((x, 0), tuple(int(c1[i] + (c2[i] - c1[i]) * t) for i in range(3)))
            _mask = Image.new("L", (_w, _h), 0)
            ImageDraw.Draw(_mask).rounded_rectangle([0, 0, _w - 1, _h - 1], radius=radius, fill=255)
            img.paste(_strip.resize((_w, _h)), (int(x0), int(y0)), _mask)
            if outline: dr.rounded_rectangle([x0, y0, x1, y1], radius=radius, outline=outline, width=width)
        def glow_text(xy, text, fnt, fill, anchor=None, stroke=0):
            _bb = dr.textbbox(xy, text, font=fnt, anchor=anchor, stroke_width=stroke)
            _pad = 18; _x0 = max(0, int(_bb[0]) - _pad); _y0 = max(0, int(_bb[1]) - _pad)
            _x1 = min(W, int(_bb[2]) + _pad); _y1 = min(H, int(_bb[3]) + _pad)
            if _x1 > _x0 and _y1 > _y0:
                ov = Image.new("RGBA", (_x1 - _x0, _y1 - _y0), (0, 0, 0, 0))
                ImageDraw.Draw(ov).text((xy[0] - _x0, xy[1] - _y0), text, font=fnt, fill=fill + (255,), anchor=anchor, stroke_width=stroke, stroke_fill=(10, 0, 40, 255))
                _base = img.crop((_x0, _y0, _x1, _y1)).convert("RGBA")
                img.paste(Image.alpha_composite(_base, ov.filter(ImageFilter.GaussianBlur(5))).convert("RGB"), (_x0, _y0))
            dr.text(xy, text, font=fnt, fill=fill, anchor=anchor, stroke_width=stroke, stroke_fill=(12, 2, 46))
        def badge(url, name, cx, cy, sz=84):
            im = _daily_logo(url)
            if im is not None:
                im = im.copy(); im.thumbnail((sz, sz))
                img.paste(im, (int(cx - im.width / 2), int(cy - im.height / 2)), im); return True
            ini = "".join(w[0] for w in str(name or "?").split()[:2]).upper() or "?"
            dr.ellipse([cx - sz / 2, cy - sz / 2, cx + sz / 2, cy + sz / 2], fill=(255, 255, 255, 30), outline=(255, 255, 255, 120), width=2)
            fnt = font(30, True); dr.text((cx, cy), ini, font=fnt, fill=(235, 238, 255), anchor="mm"); return False
        def flag(code, x, y, w=76, h=52):
            dr.rounded_rectangle([x, y, x + w, y + h], radius=9, fill=(255, 255, 255, 255))
            if code in ("IT", "FR"):
                cols = [(0, 146, 70), (255, 255, 255), (206, 43, 55)] if code == "IT" else [(0, 85, 164), (255, 255, 255), (239, 65, 53)]
                for i, col in enumerate(cols): dr.rectangle([x + i * w // 3, y + 2, x + (i + 1) * w // 3, y + h - 2], fill=col)
            elif code == "ES":
                dr.rectangle([x + 2, y + 2, x + w - 2, y + h - 2], fill=(170, 21, 27)); dr.rectangle([x + 2, y + h // 4, x + w - 2, y + 3 * h // 4], fill=(241, 191, 0))
            elif code == "DE":
                for i, col in enumerate([(0, 0, 0), (221, 0, 0), (255, 206, 0)]): dr.rectangle([x + 2, y + 2 + i * (h - 4) // 3, x + w - 2, y + 2 + (i + 1) * (h - 4) // 3], fill=col)
            elif code == "EN":
                dr.rectangle([x + w // 2 - 6, y + 2, x + w // 2 + 6, y + h - 2], fill=(206, 17, 38)); dr.rectangle([x + 2, y + h // 2 - 6, x + w - 2, y + h // 2 + 6], fill=(206, 17, 38))
            elif code == "US":
                for i in range(5): dr.rectangle([x + 2, y + 2 + i * (h - 4) // 5, x + w - 2, y + 2 + (i + 1) * (h - 4) // 5], fill=(179, 34, 52) if i % 2 == 0 else (255, 255, 255))
                dr.rectangle([x + 2, y + 2, x + w // 2, y + h // 2], fill=(10, 49, 97))
            else:
                dr.rectangle([x + 2, y + 2, x + w - 2, y + h - 2], fill=(0, 51, 153))
                for i in range(8):
                    cx = x + w / 2 + 18 * _math.cos(i * _math.pi / 4); cy = y + h / 2 + 14 * _math.sin(i * _math.pi / 4)
                    dr.ellipse([cx - 3, cy - 3, cx + 3, cy + 3], fill=(255, 204, 0))
            dr.rounded_rectangle([x, y, x + w, y + h], radius=9, outline=(255, 255, 255, 180), width=2)
        def calendar_icon(cx, cy, col=(255, 255, 255)):
            dr.rounded_rectangle([cx - 24, cy - 20, cx + 24, cy + 24], radius=7, outline=col, width=4)
            dr.line([(cx - 24, cy - 6), (cx + 24, cy - 6)], fill=col, width=4)
            dr.line([(cx - 12, cy - 28), (cx - 12, cy - 14)], fill=col, width=5)
            dr.line([(cx + 12, cy - 28), (cx + 12, cy - 14)], fill=col, width=5)
            for r in range(2):
                for cix in range(3):
                    dr.ellipse([cx - 14 + cix * 12, cy + 2 + r * 11, cx - 8 + cix * 12, cy + 8 + r * 11], fill=col)
        _giorni = ["Lunedì", "Martedì", "Mercoledì", "Giovedì", "Venerdì", "Sabato", "Domenica"]
        _mesi = ["gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno", "luglio", "agosto", "settembre", "ottobre", "novembre", "dicembre"]
        if elegant:
            dr.text((W / 2, 52), "—  P R O G R A M M A  —", font=font(25), fill=(205, 200, 225), anchor="ma")
            dr.text((W / 2, 92), "EVENTI", font=font(104, True, False, True), fill=(248, 248, 252), anchor="ma")
            _word_day = "DOMANI" if _label == "domani" else "OGGI"
            _f = font(82 if _word_day == "DOMANI" else 104, True, False, True); _di = font(52, True, True, True)
            _tw = dr.textlength("DI ", font=_di) + dr.textlength(_word_day, font=_f); _x = (W - _tw) / 2
            dr.text((_x, 238), "DI ", font=_di, fill=(150, 140, 255)); _x += dr.textlength("DI ", font=_di)
            for ch, col in zip(_word_day, [(59, 130, 246), (168, 85, 247), (236, 72, 153), (249, 115, 22), (34, 197, 94), (234, 179, 8)]):
                dr.text((_x, 196), ch, font=_f, fill=col); _x += dr.textlength(ch, font=_f)
            grad_box(216, 316, W - 216, 374, (16, 16, 34), (30, 22, 52), 29, outline=(200, 190, 230, 160))
            calendar_icon(272, 345)
            dr.text((W / 2 + 34, 330), f"{_giorni[now.weekday()]} {now.day} {_mesi[now.month - 1]}  •  LIVE", font=font(31, True), fill=(245, 245, 250), anchor="ma")
        else:
            # fiamma sopra JoyTV
            for i, col in enumerate([(255, 60, 0, 150), (255, 140, 0, 170), (255, 205, 0, 190), (255, 0, 150, 120)]):
                _pts = []
                for k in range(25):
                    t = k / 24; x = 300 + t * 500
                    y = 96 - 58 * _math.sin(t * _math.pi) - i * 7 + 16 * _math.sin(t * 9 + i)
                    _pts.append((x, y))
                dr.line(_pts, fill=col, width=15 - i * 3)
            # pulsante play + JoyTV gradiente con contorno
            for i, col in enumerate([(0, 190, 255), (170, 60, 255), (255, 0, 150)]):
                dr.arc([238, 128 + i * 8, 842, 268 + i * 8], 15, 165, fill=col + (220,), width=7)
            _word = "JoyTV"; _cols = [(255, 205, 0), (255, 110, 0), (255, 0, 140), (0, 190, 255), (140, 80, 255)]
            _f = font(150, True, True); _x = (W - sum(dr.textlength(ch, font=_f) for ch in _word)) / 2
            for ch, col in zip(_word, _cols):
                glow_text((_x, 74), ch, _f, col, stroke=3); _x += dr.textlength(ch, font=_f)
            dr.text((W / 2 + 70, 232), "T E L E G R A M", font=font(40, True, True), fill=(245, 245, 255), anchor="ma")
            for sx in (W / 2 - 150, W / 2 + 292):
                dr.polygon([(sx, 252), (sx + 40, 238), (sx + 14, 264), (sx + 8, 250)], fill=(235, 240, 255))
            # banner eventi + data
            dr.rounded_rectangle([44, 288, W - 44, 378], radius=26, fill=(8, 8, 44, 238), outline=(255, 0, 180), width=3)
            dr.rounded_rectangle([48, 292, W - 48, 374], radius=22, outline=(0, 200, 255, 150), width=2)
            calendar_icon(104, 334)
            dr.text((148, 300), "Eventi in programma", font=font(43, True, True), fill=(255, 255, 255))
            dr.text((330, 342), f"per {_label}", font=font(36, True, True), fill=(255, 214, 0))
            grad_box(692, 300, W - 62, 366, (90, 0, 160), (200, 0, 150), 18, outline=(255, 120, 230), width=3)
            dr.text(((692 + W - 62) / 2, 309), now.strftime("%d/%m/%Y"), font=font(44, True, True), fill=(255, 255, 255), anchor="ma")
        _pal = [((16, 20, 44), (30, 26, 58))] * 8 if elegant else [((0, 90, 60), (0, 140, 90)), ((150, 0, 60), (210, 0, 90)), ((90, 0, 170), (150, 0, 220)), ((0, 80, 180), (0, 150, 230)), ((180, 70, 0), (230, 110, 0)), ((0, 110, 160), (0, 170, 200)), ((170, 0, 0), (220, 30, 30)), ((150, 60, 0), (210, 100, 0))]
        _acc = [(190, 190, 215)] * 8 if elegant else [(0, 230, 140), (255, 40, 140), (190, 90, 255), (0, 200, 255), (255, 140, 0), (0, 220, 200), (255, 60, 60), (255, 170, 0)]
        y = HEAD
        for si, (comp, rows) in enumerate(sections):
            c1, c2 = _pal[si % len(_pal)]; acc = _acc[si % len(_acc)]
            sec_h = ROW * len(rows)
            # card sezione unica: competizione a sinistra, eventi a destra
            dr.rounded_rectangle([40, y, W - 40, y + sec_h - 8], radius=24, fill=(7, 10, 40, 238), outline=acc + (235,), width=3)
            # rail competizione con bordo destro inclinato
            _rail = Image.new("RGBA", (292, sec_h - 8), (0, 0, 0, 0))
            _rd = ImageDraw.Draw(_rail)
            for x in range(292):
                t = x / 291
                _rd.line([(x, 0), (x, sec_h - 8)], fill=tuple(int(c1[i] + (c2[i] - c1[i]) * t) for i in range(3)) + (255,))
            _mask = Image.new("L", (292, sec_h - 8), 0)
            ImageDraw.Draw(_mask).polygon([(0, 0), (292, 0), (292 if elegant else 252, sec_h - 8), (0, sec_h - 8)], fill=255)
            _rail.putalpha(_mask); img.paste(_rail, (40, y), _rail)
            dr.line([(332, y + 4), (332 if elegant else 292, y + sec_h - 12)], fill=acc + (255,), width=3)
            lb = next((m.get("lb") for m in rows if m.get("lb")), "")
            _cy = y + (sec_h - 8) / 2
            _logo_ok = False
            if lb:
                _im = _daily_logo(lb)
                if _im is not None:
                    _px = _im.convert("RGBA").resize((24, 24)); _lum = [0.3 * r + 0.59 * g + 0.11 * b for r, g, b, a in _px.getdata() if a > 40]
                    _chip = (18, 18, 40, 245) if _lum and sum(_lum) / len(_lum) > 205 else (255, 255, 255, 245)
                    dr.rounded_rectangle([54, _cy - 50, 148, _cy + 50], radius=18, fill=_chip)
                    _im = _im.copy(); _im.thumbnail((84, 84)); img.paste(_im, (int(101 - _im.width / 2), int(_cy - _im.height / 2)), _im); _logo_ok = True
            if not _logo_ok:
                flag(_DAILY_COMP_FLAG.get(comp, "EU"), 58, int(_cy - 26), 86, 52)
            _words = comp.split(); _lines = [comp]
            if dr.textlength(comp, font=font(33, True)) > 158 and len(_words) > 1:
                _lines = [" ".join(_words[:-1]), _words[-1]]
            for li, ln in enumerate(_lines):
                _t, _fnt = fit(ln, 33, 142, True)
                dr.text((160, _cy + (li - (len(_lines) - 1) / 2) * 40), _t, font=_fnt, fill=(255, 255, 255), anchor="lm")
            for ri, m in enumerate(rows):
                ry = y + ri * ROW
                if ri:
                    dr.line([(348, ry), (W - 64, ry)], fill=(140, 160, 255, 70), width=2)
                _t = _dt.datetime.fromtimestamp(int(m["ts"]), tz).strftime("%H:%M")
                dr.rounded_rectangle([356, ry + 48, 528, ry + 106], radius=18, fill=(10, 10, 44, 235), outline=acc + (255,), width=3)
                dr.ellipse([372, ry + 64, 404, ry + 96], outline=(255, 255, 255), width=4)
                dr.line([(388, ry + 80), (388, ry + 69)], fill=(255, 255, 255), width=4)
                dr.line([(388, ry + 80), (397, ry + 85)], fill=(255, 255, 255), width=4)
                dr.text((472, ry + 61), _t, font=font(35, True, not elegant), fill=(255, 255, 255), anchor="ma")
                teams = str(m.get("teams") or ""); parts = [x.strip() for x in teams.split(" - ", 1)] if (" - " in teams and str(m.get("sport") or "calcio") != "motori") else [teams]
                if len(parts) == 2:
                    for cx, nm, url in ((622, parts[0], m.get("hb")), (930, parts[1], m.get("ab"))):
                        badge(url, nm, cx, ry + 54, 86)
                        _t2, _f2 = fit(nm, 28, 218, True)
                        dr.text((cx, ry + 104), _t2, font=_f2, fill=(248, 249, 255), anchor="ma")
                    dr.text((776, ry + 56), "VS", font=font(32, True), fill=(240, 242, 252), anchor="ma")
                else:
                    _t2, _f2 = fit(parts[0], 42, 470, True, not elegant)
                    dr.text((776, ry + 34), _t2, font=_f2, fill=(248, 249, 255), anchor="ma")
                    dr.text((776, ry + 92), "LIVE", font=font(26, True, True), fill=acc, anchor="ma")
            y += sec_h + GAP
        if extra:
            dr.text((W / 2, y - 6), f"+ {extra} altri eventi nel negozio", font=font(28, True), fill=(215, 222, 248), anchor="ma"); y += 44
        # --- footer: arcobaleno + Rainbow Service Shop (ref. Giacomo) ---
        fy = H - FOOT + 16
        if elegant:
            dr.rounded_rectangle([40, fy, W - 40, fy + 118], radius=24, fill=(8, 8, 24, 240), outline=(200, 190, 230, 150), width=2)
            for i, col in enumerate(_rb):
                dr.arc([86 + i * 8, fy + 34 + i * 8, 286 - i * 8, fy + 134 - i * 8], 180, 360, fill=col, width=8)
            dr.text((312, fy + 18), "Rainbow", font=font(54, True, True, True), fill=(255, 255, 255))
            dr.text((318, fy + 80), "Service Shop", font=font(27), fill=(220, 222, 238))
            for i, (lab, cx) in enumerate((("Telegram", 742), ("Shop", 856), ("Premium", 968))):
                if i == 0:
                    dr.polygon([(cx - 22, fy + 44), (cx + 24, fy + 24), (cx + 6, fy + 58), (cx - 2, fy + 44)], outline=(240, 242, 252), width=3)
                elif i == 1:
                    dr.rounded_rectangle([cx - 20, fy + 30, cx + 20, fy + 56], radius=5, outline=(240, 242, 252), width=3)
                    dr.arc([cx - 11, fy + 16, cx + 11, fy + 40], 180, 360, fill=(240, 242, 252), width=3)
                else:
                    dr.polygon([(cx - 24, fy + 54), (cx - 24, fy + 30), (cx - 8, fy + 44), (cx, fy + 24), (cx + 8, fy + 44), (cx + 24, fy + 30), (cx + 24, fy + 54)], outline=(240, 242, 252), width=3)
                dr.text((cx, fy + 66), lab, font=font(22), fill=(220, 222, 238), anchor="ma")
        else:
            for i, col in enumerate(_rb):
                dr.arc([W / 2 - 104 + i * 9, fy - 6 + i * 9, W / 2 + 104 - i * 9, fy + 102 - i * 9], 180, 360, fill=col, width=9)
            dr.text((W / 2, fy + 58), "Rainbow Service Shop", font=font(44, False, False, True), fill=(255, 255, 255), anchor="ma")
            dr.line([(150, fy + 126), (W / 2 - 60, fy + 126)], fill=(220, 228, 255, 150), width=2)
            dr.line([(W / 2 + 60, fy + 126), (W - 150, fy + 126)], fill=(220, 228, 255, 150), width=2)
            dr.polygon([(W / 2, fy + 118), (W / 2 + 9, fy + 126), (W / 2, fy + 134), (W / 2 - 9, fy + 126)], outline=(235, 240, 255), width=2)
            for i, col in enumerate([(255, 0, 150), (0, 190, 255)]):
                _pts = [(x, H - 26 + 18 * _math.sin(x / 130 + i * 2)) for x in range(0, W + 1, 24)]
                dr.line(_pts, fill=col + (170,), width=5)
        buf = _io.BytesIO(); img.save(buf, "PNG", compress_level=6); data = buf.getvalue()  # ex: optimize=True costava memoria/tempo
        return data if 0 < len(data) < 9 * 1024 * 1024 else None
    except Exception:
        return None

def _send_daily_photo(channel, png, caption, reply_markup=None, _detail=None):
    """sendPhoto collage; caption HTML <=1024. False -> fallback testo."""
    if not BOT_TOKEN or not channel or not png or len(caption or "") > 1024:
        if _detail is not None and len(caption or "") > 1024:
            _detail.clear(); _detail.update({"code": None, "description": "caption is too long", "parameters": {}})
        return False
    import httpx as _hx
    for _try in range(2):
        try:
            data = {"chat_id": str(channel), "caption": caption, "parse_mode": "HTML"}
            if reply_markup:
                data["reply_markup"] = json.dumps(reply_markup)
            _r = _hx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto", data=data,
                          files={"photo": ("eventi-oggi.png", png, "image/png")}, timeout=30)
            if _r.status_code == 200:
                return True
            if _r.status_code == 429 and _try == 0:
                try:
                    _wait = min(10, int((_r.json().get("parameters") or {}).get("retry_after") or 2))
                except Exception:
                    _wait = 2
                time.sleep(_wait); continue
            return False
        except Exception as _e:
            if _detail is not None:
                _detail.clear(); _detail.update({"code": None, "description": f"rete: {_e}"[:200], "parameters": {}})
            return False
    return False

def _daily_preflight(channel):
    """getChat + getChatMember(bot): diagnosi prima dell'invio.
    Ritorna (ok, err, chat_info). Se getChat fallisce l'errore e' gia'
    quello esatto (chat not found ecc.) e non si tenta l'invio."""
    if not BOT_TOKEN:
        return False, {"code": None, "description": "bot token mancante", "parameters": {}}, {}
    import httpx as _hx
    try:
        _r = _hx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/getChat",
                      json={"chat_id": channel}, timeout=10)
        _d = _r.json() if _r.headers.get("content-type", "").startswith("application/json") else {}
        if not (isinstance(_d, dict) and _d.get("ok")):
            _err = _tg_error(_r); _tg_log_error("getChat", channel, _err)
            return False, _err, {}
        _chat = _d.get("result") or {}
        _me = _hx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe", json={}, timeout=10).json()
        _bot_id = ((_me or {}).get("result") or {}).get("id")
        if _bot_id:
            _r2 = _hx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/getChatMember",
                           json={"chat_id": _chat.get("id") or channel, "user_id": _bot_id}, timeout=10)
            _d2 = _r2.json()
            if isinstance(_d2, dict) and _d2.get("ok"):
                _mem = _d2.get("result") or {}
                _status = str(_mem.get("status") or "")
                _chat["_bot_status"] = _status
                if _status in ("left", "kicked"):
                    _err = {"code": 403, "description": "Forbidden: bot is not a member of the chat", "parameters": {}}
                    _tg_log_error("getChatMember", channel, _err)
                    return False, _err, _chat
                if _chat.get("type") == "channel" and _status not in ("administrator", "creator"):
                    _err = {"code": 403, "description": "Forbidden: not enough rights to send messages to the chat", "parameters": {}}
                    _tg_log_error("getChatMember", channel, _err)
                    return False, _err, _chat
                if _status == "administrator" and _chat.get("type") == "channel" and not _mem.get("can_post_messages", True):
                    _err = {"code": 403, "description": "Forbidden: not enough rights to send messages to the chat", "parameters": {}}
                    _tg_log_error("getChatMember", channel, _err)
                    return False, _err, _chat
            else:
                _err = _tg_error(_r2); _tg_log_error("getChatMember", channel, _err)
                return False, _err, _chat
        return True, {}, _chat
    except Exception as _e:
        return False, {"code": None, "description": f"rete: {_e}"[:200], "parameters": {}}, {}

def _send_daily_post(force=False, target_date=None, actor="sistema"):
    c = db()
    try:
        st = get_settings(c)
        if str(st.get("daily_post_enabled") or "0") != "1" and not force: return {"ok": False, "skipped": "off"}
        channel, _ch_err = _normalize_daily_channel(st.get("daily_post_channel") or "")
        if _ch_err: return {"ok": False, "error": "channel_invalid", "message": _ch_err}
        if not channel: return {"ok": False, "error": "channel_missing",
                                 "message": "Inserisci prima il canale/gruppo (o scegli quello rilevato dal bot) e salva."}
        import datetime as _dt
        tz = _rome_tz()
        # fe: claim sulla data degli EVENTI, non su quella di invio:
        # post serale per domani non deve ripubblicare la mattina dopo.
        today = str(target_date or _dt.datetime.now(tz).date().isoformat())
        if not force and str(st.get("daily_post_last_date") or "") == today: return {"ok": False, "skipped": "already"}
        # claim atomico del giorno prima dell'invio (niente doppioni tra istanze)
        if not force:
            _claim = c.execute("UPDATE settings SET value=? WHERE key='daily_post_last_date' AND value<>? RETURNING key", (today, today)).fetchone()
            if not _claim:
                try: c.execute("INSERT INTO settings(key,value) VALUES('daily_post_last_date',?)", (today,)); _claim = True
                except Exception: _claim = False
            c.commit()
            if not _claim: return {"ok": False, "skipped": "claimed"}
        text, n = _daily_post_text(st, target_date=today)
    finally: c.close()
    _kb = _DAILY_KB
    # foto collage tutti gli sport + didascalia modello esistente;
    # qualsiasi problema foto -> post solo testo, mai perso
    _detail = {}
    _pf_ok, _pf_err, _chat = _daily_preflight(channel)
    if not _pf_ok:
        _detail = _pf_err
        _ok = False
    else:
        # ID canonico dalla chat vera (username -> -100...): invio e
        # salvataggio restano stabili anche se il gruppo cambia nome.
        if _chat.get("id"):
            channel = str(_chat["id"])
        _png = _daily_collage_png(st, target_date=today)
        _ok = _send_daily_photo(channel, _png, text, _kb, _detail=_detail) if _png else False
        if not _ok:
            _ok = notify_telegram(channel, text, _kb, _detail=_detail)
    # gruppo migrato a supergruppo: Telegram da il nuovo ID, salvalo e
    # riprova una volta da solo invece di fallire ogni giorno.
    _mig = ((_detail or {}).get("parameters") or {}).get("migrate_to_chat_id")
    if not _ok and _mig:
        print(f"DAILY POST migrate {channel} -> {_mig}", flush=True)
        channel = str(_mig)
        try:
            c = db(); set_setting(c, "daily_post_channel", channel); c.commit(); c.close()
            _cache_bust("settings")
        except Exception:
            pass
        _detail = {}
        _png = _daily_collage_png(st, target_date=today)
        _ok = _send_daily_photo(channel, _png, text, _kb, _detail=_detail) if _png else False
        if not _ok:
            _ok = notify_telegram(channel, text, _kb, _detail=_detail)
    if not _ok and not force:
        # invio fallito: libera il giorno per riprovare al prossimo giro
        try:
            c = db(); c.execute("UPDATE settings SET value='' WHERE key='daily_post_last_date' AND value=?", (today,)); c.commit(); c.close()
        except Exception: pass
    _out = {"ok": bool(_ok), "events": n, "channel": channel, "target_date": today}
    if not _ok:
        _out["tg_error"] = _detail
        _out["message"] = _daily_error_message(channel, _detail)
        print(f"DAILY POST FAIL chat={channel} err={_detail}", flush=True)
        _log_event(actor, "daily_post_test_failed" if force else "daily_post_failed", f"eventi {today}: {_out['message']}")
    else:
        print(f"DAILY POST OK chat={channel} events={n}", flush=True)
        _log_event(actor, "daily_post_test" if force else "daily_post_sent", f"eventi {today} · {n} eventi · stile {st.get('daily_post_style') or 'neon'}")
    return _out

@app.post("/api/admin/daily-post/preview")
def admin_daily_post_preview(body: dict = None, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    tpl = str((body or {}).get("template") or "")[:2000]
    c = db(); st = get_settings(c); c.close()
    import datetime as _dt
    _tz = _rome_tz(); _now = _dt.datetime.now(_tz)
    _today = _now.date(); _tomorrow = _today + _dt.timedelta(days=1)
    _sched_raw = []
    try: _sched_raw = _daily_schedule(st, _now)
    except Exception: _sched_raw = []
    _req = str((body or {}).get("target_date") or "").strip()
    if _req in (_today.isoformat(), _tomorrow.isoformat()):
        _target = _req
    else:
        # Default = prossimo invio automatico non ancora pubblicato:
        # la sera (post 21:00 per domani) l'anteprima mostra gia domani,
        # foto e didascalia comprese, non gli eventi di oggi finiti.
        _target = _today.isoformat()
        for _sc in _sched_raw:
            if str(st.get("daily_post_last_date") or "") == _sc["target_date"]:
                continue
            if _sc["due"] >= _now - _dt.timedelta(hours=1):
                _target = _sc["target_date"]; break
    text, n = _daily_post_text(st, template_override=tpl or None, target_date=_target)
    # anteprima in testo semplice per Admin (niente tag)
    import re as _re
    plain = _re.sub(r"</?b>", "", text)
    import base64 as _b64
    _imgs = {}
    for _sty in ("neon", "elegant"):
        _png = _daily_collage_png(st, style=_sty, target_date=_target)
        if _png: _imgs[_sty] = "data:image/png;base64," + _b64.b64encode(_png).decode()
    _sched = [{"target_date": _sc["target_date"], "due": _sc["due"].strftime("%d/%m %H:%M"),
               "first": _sc["first"].strftime("%H:%M") if _sc["first"] else "",
               "events": _sc["events"], "lead_hours": _sc["lead_hours"]} for _sc in _sched_raw]
    _td = _dt.date.fromisoformat(_target)
    return {"ok": True, "events": n, "text": plain, "photo": bool(_imgs), "images": _imgs,
            "style": str(st.get("daily_post_style") or "neon"), "schedule": _sched,
            "target_date": _target, "target_date_it": _td.strftime("%d/%m/%Y"),
            "day_label": "domani" if _target == _tomorrow.isoformat() else "oggi",
            "today": _today.isoformat(), "tomorrow": _tomorrow.isoformat()}

@app.post("/api/admin/daily-post/test")
def admin_daily_post_test(body: dict = None, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    # fb: la prova usa i valori ORA nel modulo (canale/stile/modello) e li
    # salva: prima leggeva solo quelli salvati, cosi' un canale appena
    # scritto ma non salvato faceva fallire la prova sul vecchio valore.
    _b = body or {}
    _upd = {}
    if "channel" in _b:
        _ch, _ch_err = _normalize_daily_channel(_b.get("channel"))
        if _ch_err: raise HTTPException(400, _ch_err)
        _upd["daily_post_channel"] = _ch
    if "style" in _b:
        _upd["daily_post_style"] = "elegant" if str(_b.get("style") or "") == "elegant" else "neon"
    if "template" in _b:
        _upd["daily_post_template"] = _clean_daily_template(_b.get("template"))
    if _upd:
        def _save_upd():
            c = db()
            for _k, _v in _upd.items():
                set_setting(c, _k, _v)
            c.commit(); c.close()
        _db_retry(_save_upd); _cache_bust("settings")
    if _upd:
        _log_event(admin["username"], "daily_post_config", "configurazione post giornaliero aggiornata: " + ", ".join(sorted(_upd.keys())))
    out = _send_daily_post(force=True, actor=admin["username"])
    if not out.get("ok"):
        raise HTTPException(400, out.get("message") or "Invio non riuscito: controlla canale/gruppo e permessi del bot")
    return out

def _daily_post_loop():
    while True:
        try:
            c = db(); st = get_settings(c); c.close()
            if str(st.get("daily_post_enabled") or "0") == "1" and str(st.get("daily_post_channel") or "").strip():
                import datetime as _dt
                tz = _rome_tz(); now = _dt.datetime.now(tz)
                for _sc in _daily_schedule(st, now):
                    if now < _sc["due"]:
                        continue
                    if str(st.get("daily_post_last_date") or "") == _sc["target_date"]:
                        continue
                    # Giorno gia finito (tutti gli eventi passati da ore):
                    # non pubblicare un post inutile in ritardo.
                    if _sc["target_date"] < now.date().isoformat():
                        continue
                    _out = _send_daily_post(force=False, target_date=_sc["target_date"])
                    if _out.get("ok"):
                        st = dict(st); st["daily_post_last_date"] = _sc["target_date"]
        except Exception:
            pass
        time.sleep(600)

@app.get("/api/broadcast/segments")
def broadcast_segments(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    return _cached_swr("segments", 20, _segments_load)

def _segments_load():
    # fe: conteggi segmenti dalla stessa popolazione canonica Dashboard/
    # lista (staff/test fuori, duplicati fusi); destinatari bot idem.
    c = db(); now = int(time.time())
    st = get_settings(c)
    people = [p for p in _canonical_people(c) if p["telegram_id"] and not p["blocked"]]
    by_customer = {}
    for p in people:
        for cid in p["customer_ids"]:
            by_customer[int(cid)] = p
    counts = {}
    counts["all"] = len(people)
    counts["customers"] = sum(1 for p in people if p["buyer"])
    counts["silver"] = sum(1 for p in people if _canonical_vip_level(p, st) in ("Silver", "Gold", "Platinum"))
    counts["gold"] = sum(1 for p in people if _canonical_vip_level(p, st) in ("Gold", "Platinum"))
    _expiring, _expired = set(), set()
    try:
        for r in c.execute("SELECT customer_id, status, expires_at FROM subscriptions").fetchall():
            p = by_customer.get(int(r["customer_id"])) if r["customer_id"] is not None else None
            if not p:
                continue
            if r["status"] == "active" and now <= int(r["expires_at"] or 0) <= now + 7 * 86400:
                _expiring.add(p["key"])
            if r["status"] == "expired" or int(r["expires_at"] or 0) < now:
                _expired.add(p["key"])
    except Exception:
        pass
    counts["expiring"] = len(_expiring); counts["expired"] = len(_expired)
    counts["inactive"] = sum(1 for p in people if p["buyer"] and int(p["last_order_at"] or 0) < now - 30 * 86400)
    _tag_counts = {}
    for p in people:
        for _t in p.get("tags") or []:
            _tag_counts[_t] = _tag_counts.get(_t, 0) + 1
    c.close()
    _segs = [{"key": k, "label": v, "count": int(counts.get(k, 0))} for k, v in SEGMENT_LABELS.items()]
    _segs += [{"key": "tag:" + _t, "label": "🏷️ Tag: " + _t, "count": _n} for _t, _n in sorted(_tag_counts.items(), key=lambda x: x[0].lower())]
    return {"segments": _segs}

class BroadcastIn(BaseModel):
    text: str
    segment: str = "all"
    when: str = "now"
    photo: str = ""
    send_at: int = 0

@app.post("/api/broadcast")
def admin_broadcast(body: BroadcastIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    txt = (body.text or "").strip()
    if not txt: raise HTTPException(400, "Scrivi il messaggio")
    if body.segment not in SEGMENT_LABELS and not (body.segment.startswith("tag:") and body.segment[4:].strip()): raise HTTPException(400, "Segmento non valido")
    import bot as _bot
    recips = _bot.segment_recipients(body.segment)
    if not recips: raise HTTPException(400, "Nessun destinatario in questo segmento")
    photo = (body.photo or "").strip()
    if photo.startswith("/api/photos/bc/"): photo = PUBLIC_URL.rstrip("/") + photo
    if photo and not photo.startswith("https://"): raise HTTPException(400, "Il link foto deve iniziare con https://")
    if body.when == "now":
        send_at = int(time.time())
    elif body.when == "1h":
        send_at = int(time.time()) + 3600
    elif body.when == "tomorrow10":
        from datetime import datetime, timedelta
        from zoneinfo import ZoneInfo
        _now = datetime.now(ZoneInfo("Europe/Rome"))
        _t = (_now + timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
        send_at = int(_t.timestamp())
    elif body.when == "custom":
        send_at = int(body.send_at or 0)
        if send_at <= int(time.time()) + 60: raise HTTPException(400, "Scegli un giorno e un orario nel futuro")
        if send_at > int(time.time()) + 60 * 86400: raise HTTPException(400, "Puoi programmare al massimo 60 giorni avanti")
    else:
        raise HTTPException(400, "Orario non valido")
    c = db()
    cur = c.execute("INSERT INTO scheduled_broadcasts(text,photo,segment,send_at,sent,created_by,created_at) VALUES(?,?,?,?,0,?,?)", (txt, photo, body.segment, send_at, admin["username"], int(time.time())))
    bid = cur.lastrowid
    log_admin(c, admin["username"], "broadcast", f"segmento {body.segment} destinatari {len(recips)} {'ora' if body.when=='now' else body.when}")
    c.commit(); c.close(); _broadcast_wake.set()
    return {"ok": True, "id": bid, "recipients": len(recips), "send_at": send_at}

@app.post("/api/broadcast/photo")
def broadcast_photo_upload(body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    mime, raw = _decode_image(body.get("data_url") or "", max_bytes=1_500_000)
    c = db(); c.execute("CREATE TABLE IF NOT EXISTS bc_photos(id INTEGER PRIMARY KEY, mime TEXT, data BLOB, created_at INTEGER)")
    cur = c.execute("INSERT INTO bc_photos(mime,data,created_at) VALUES(?,?,?)", (mime, raw, int(time.time())))
    pid = cur.lastrowid; c.commit(); c.close()
    return {"ok": True, "url": f"/api/photos/bc/{pid}"}

@app.get("/api/photos/bc/{pid}")
def broadcast_photo(pid: int):
    c = db()
    try:
        r = c.execute("SELECT mime,data FROM bc_photos WHERE id=?", (pid,)).fetchone()
    except Exception:
        r = None
    c.close()
    if not r: raise HTTPException(404, "Foto non trovata")
    from fastapi.responses import Response as _Resp
    return _Resp(content=bytes(r["data"]), media_type=r["mime"] or "image/jpeg", headers={"Cache-Control": "public, max-age=2592000, immutable"})

@app.get("/api/broadcast/scheduled")
def broadcast_scheduled(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    c = db(); rows = c.execute("SELECT id,text,segment,send_at,sent,created_by FROM scheduled_broadcasts ORDER BY send_at DESC LIMIT 10").fetchall(); c.close()
    return {"broadcasts": [{"id": r["id"], "text": r["text"][:120], "segment": _segment_label(r["segment"]), "send_at": r["send_at"], "sent": r["sent"], "created_by": r["created_by"]} for r in rows]}

@app.delete("/api/broadcast/scheduled/{bid}")
def broadcast_cancel(bid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "broadcast")
    c = db(); _br = c.execute("SELECT segment,send_at FROM scheduled_broadcasts WHERE id=? AND sent=0", (bid,)).fetchone()
    c.execute("DELETE FROM scheduled_broadcasts WHERE id=? AND sent=0", (bid,))
    if _br: log_admin(c, admin["username"], "broadcast_cancel", f"broadcast {bid} · segmento {_br['segment']}")
    c.commit(); c.close()
    return {"ok": True}

@app.post("/api/orders/manual")
def create_manual_order(body: ManualOrderIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "orders")
    if body.qty > 100000: raise HTTPException(400, "Quantità non valida")
    if body.status not in ("In attesa", "Confermato", "Completato"): raise HTTPException(400, "Stato non valido")
    c = db(); st = get_settings(c)
    _prev_mo = _idem_claim(c, ("manual:" + body.client_key) if body.client_key else "", "manual_order")
    if _prev_mo is not None:
        c.close(); return _prev_mo
    p = c.execute("SELECT * FROM products WHERE id=?", (body.product_id,)).fetchone()
    if not p: c.close(); raise HTTPException(404, "Prodotto non trovato")
    if not product_is_sellable(p): c.close(); raise HTTPException(400, "Questo prodotto non è vendibile (nascosto o senza prezzo): rendilo visibile con un prezzo da Admin → Prodotti")
    if body.qty < 1: c.close(); raise HTTPException(400, "Quantità non valida")
    if int(p["stock"]) == 0: c.close(); raise HTTPException(400, f"{p['name']} è esaurito")
    if int(p["stock"]) > 0 and body.qty > int(p["stock"]): c.close(); raise HTTPException(400, "Disponibilità insufficiente")
    tiers = parse_tiers(p); plans = parse_plans(p)
    _mpd = 0
    if tiers:
        _mode = (p["credit_mode"] or "fasce") if "credit_mode" in p.keys() else "fasce"
        _tot = credit_total(tiers, _mode, body.qty)
        if _tot is None: c.close(); raise HTTPException(400, "Quantità crediti non valida per le fasce")
        price = _tot; dur = 0; bqty = promo_credit_bonus(st, body.qty)
        _lvl = credit_level(tiers, body.qty)
        iname = f"{p['name']} ({body.qty} crediti" + (f" · {_lvl}" if _lvl else "") + ")" + (f" +{bqty} gratis 🎁" if bqty else ""); plabel = "crediti"
        total = price
    elif plans:
        if not (0 <= body.plan < len(plans)):
            c.close(); raise HTTPException(400, f"Piano non valido per {p['name']}: ricarica e riprova")
        idx = body.plan
        pl = plans[idx]; price = _eff_price(p, int(pl["price_cents"]), st); dur = int(pl["days"]); bqty = 0; _mpd = dur
        _bd = promo_bonus_days(st, dur)
        if _bd: dur += _bd
        iname = f"{p['name']} — {pl['label']}" + (f" +{_bd}gg gratis 🎁" if _bd else ""); plabel = pl["label"]
        total = price * body.qty
    else:
        price = _eff_price(p, int(p["price_cents"]), st); dur = int(p["duration_days"] or 0); bqty = 0; _mpd = dur
        _bd = promo_bonus_days(st, dur)
        if _bd: dur += _bd
        iname = p["name"] + (f" +{_bd}gg gratis 🎁" if _bd else ""); plabel = ""
        total = price * body.qty
    if body.total_override_cents is not None and int(body.total_override_cents) >= 0:
        total = int(body.total_override_cents)
        if plabel != "crediti": price = total // max(1, body.qty)
    if (body.telegram_id or "").strip() and not (body.telegram_id or "").strip().isdigit():
        c.close(); raise HTTPException(400, "ID Telegram non valido: inserisci solo numeri (es. 123456789)")
    cust = None
    if body.customer_id:
        cust = c.execute("SELECT * FROM customers WHERE id=?", (body.customer_id,)).fetchone()
        if not cust: c.close(); raise HTTPException(404, "Cliente non trovato")
    elif (body.telegram_id or "").strip():
        cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (body.telegram_id.strip(),)).fetchone()
    if not cust:
        if not (body.customer_name or "").strip(): c.close(); raise HTTPException(400, "Scegli un cliente o inserisci il nome")
        cur = c.execute("INSERT INTO customers(name,phone,telegram_id,created_at) VALUES(?,?,?,?)", (body.customer_name.strip(), "", (body.telegram_id or "").strip() or None, int(time.time())))
        cust = c.execute("SELECT * FROM customers WHERE id=?", (cur.lastrowid,)).fetchone()
    cid = cust["id"]; cname = cust["name"]
    _mrc = c.execute("UPDATE products SET stock=CASE WHEN stock>0 THEN stock-? ELSE stock END WHERE id=? AND (stock=-1 OR stock>=?) RETURNING stock", (body.qty, p["id"], body.qty)).fetchone()
    if _mrc is None:
        c.close(); raise HTTPException(409, "Disponibilità insufficiente: aggiorna le scorte o riduci la quantità")
    _mstock_after = int(_mrc["stock"])
    cur = c.execute("INSERT INTO orders(customer_id,customer_name,phone,note,seller_admin_id,total_cents,status,created_at,discount_cents,payment_method,balance_used_cents) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (cid, cname, "", body.note, admin["id"], total, "In attesa", int(time.time()), 0, "manuale", 0))
    oid = cur.lastrowid
    _moc = _new_order_code(c)
    c.execute("UPDATE orders SET public_code=? WHERE id=?", (_moc, oid))
    _rem = (total - price * body.qty) if plabel != "crediti" else 0
    if _rem and body.qty > 1:
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty,duration_days,plan_label,bonus_qty,plan_days) VALUES(?,?,?,?,?,?,?,?,?)", (oid, p["id"], iname, price, body.qty - 1, dur, plabel, bqty, _mpd))
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty,duration_days,plan_label,bonus_qty,plan_days) VALUES(?,?,?,?,?,?,?,?,?)", (oid, p["id"], iname, price + _rem, 1, dur, plabel, 0, _mpd))
    else:
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty,duration_days,plan_label,bonus_qty,plan_days) VALUES(?,?,?,?,?,?,?,?,?)", (oid, p["id"], iname, price, body.qty, dur, plabel, bqty, _mpd))
    log_admin(c, admin["username"], "manual_order", f"#{oid} {iname} {eur_fmt(total)} cliente {cid}")
    _ach_m = get_settings(c).get("auto_cancel_hours", "48")
    _idem_finish(c, ("manual:" + body.client_key) if body.client_key else "", {"ok": True, "order_id": oid, "public_code": _moc, "total_cents": total})
    c.commit(); c.close()
    _bust_lists()
    if _mstock_after == 0 or (_mstock_after <= 2 and _mstock_after + body.qty > 2):
        _cs = db(); _stock_alerts(_cs, [(iname, _mstock_after)]); _cs.close()
    if body.status != "In attesa":
        apply_order_status(oid, body.status, admin["username"], admin=admin)
    elif cust["telegram_id"]:
        notify_telegram(cust["telegram_id"], (f"🧾 <b>Order #{_moc} registered</b>\n\n{esc_html(iname)}\nTotal: <b>{eur_fmt(total)}</b>\n\nFor credentials and details, message us in support. Thank you! 🛍️" + _auto_cancel_line(_ach_m, en=True)) if (cust["lang"] or "it") == "en" else (f"🧾 <b>Ordine #{_moc} registrato</b>\n\n{esc_html(iname)}\nTotale: <b>{eur_fmt(total)}</b>\n\nPer le credenziali e i dettagli scrivici in assistenza. Grazie! 🛍️" + _auto_cancel_line(_ach_m)))
    return {"ok": True, "order_id": oid, "public_code": _moc, "total_cents": total}

@app.post("/api/orders/{oid}/cancel-mine")
def cancel_my_order(oid: int, x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    _, tg = current_admin(None, x_telegram_init_data)
    if not tg: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db(); r = c.execute("SELECT o.status, cu.telegram_id FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE o.id=?", (oid,)).fetchone()
    if not r or str(r["telegram_id"]) != str(tg.get("id")): c.close(); raise HTTPException(404, "Ordine non trovato")
    if r["status"] == "Annullato": c.close(); return {"ok": True, "already": True}
    if r["status"] not in ("In attesa", "Da verificare"): c.close(); raise HTTPException(400, "Questo ordine non può più essere annullato: scrivici in assistenza")
    c.close()
    # dl: il controllo qui sopra e fuori dal lock; expected_status lo
    # ripete atomicamente dentro, cosi un Completa arrivato nel
    # frattempo non viene annullato dal cliente.
    apply_order_status(oid, "Annullato", "customer:" + str(tg.get("id")), expected_status=("In attesa", "Da verificare"))
    return {"ok": True}

@app.post("/api/orders/{oid}/status")
def patch_order_post(oid: int, body: OrderPatch, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    return patch_order(oid, body, authorization, x_telegram_init_data)

@app.patch("/api/orders/{oid}")
def patch_order(oid: int, body: OrderPatch, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "orders")
    if body.status and body.status not in _ALL_STATUSES:
        raise HTTPException(400, "Stato non valido")
    c = db(); r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Ordine non trovato")
    old_status = r["status"]
    if body.status and body.status != old_status:
        c.close()
        return _db_retry(lambda: apply_order_status(oid, body.status, admin["username"], seller_admin_id=body.seller_admin_id, admin=admin))
    if body.seller_admin_id is not None:
        if admin["role"] != "owner": c.close(); raise HTTPException(403, "Solo il proprietario assegna gli ordini")
        c.execute("UPDATE orders SET seller_admin_id=? WHERE id=?", (body.seller_admin_id or None, oid))
        if r["customer_id"]: c.execute("UPDATE customers SET seller_admin_id=? WHERE id=?", (body.seller_admin_id or None, r["customer_id"]))
        log_admin(c, admin["username"], "order_seller", f"#{oid} venditore {body.seller_admin_id}")
    c.commit(); r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone(); out = order_with_items(c, r); c.close()
    _bust_lists()
    return out

@app.get("/api/customers")
def customers(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "customers")
    _own = admin["role"] == "owner"
    return _cached_swr("customers_list" if _own else "customers_list_helper", 30, lambda: _customers_load(admin))

def _customers_load(admin=None):
    _own = bool(admin and admin["role"] == "owner")
    c = db()
    out = []
    # fe: stessa popolazione canonica della Dashboard. Chi ha solo
    # l'identita bot (aperto mini app/bot, nessuna scheda cliente) compare
    # come utente con id negativo e bot_only=1: la UI mostra solo Scrivi,
    # niente azioni che richiedono una scheda cliente vera.
    for person in _canonical_people(c):
        r = person["customer"]
        if r is None:
            d = {"id": -int(person["telegram_id"]), "name": person["name"],
                 "telegram_id": person["telegram_id"], "blocked": 0,
                 "balance_cents": 0, "credits": 0, "vip_override": None,
                 "admin_note": "", "tags": [], "created_at": person["created_at"],
                 "bot_only": 1}
        else:
            d = dict(r); d["bot_only"] = 0
            # Duplicati stesso ID Telegram: saldo/tag/note fusi nella scheda
            # rappresentativa, aggregati acquisti gia sommati da canonico.
            if len(person["customer_ids"]) > 1:
                _rows = c.execute(
                    "SELECT * FROM customers WHERE id IN (%s)" % ",".join("?" * len(person["customer_ids"])),
                    tuple(person["customer_ids"])).fetchall()
                d["balance_cents"] = sum(int(x["balance_cents"] or 0) for x in _rows if "balance_cents" in x.keys())
                _tags = []
                for x in _rows:
                    for _t in _parse_tags(x["tags"] if "tags" in x.keys() else ""):
                        if _t not in _tags: _tags.append(_t)
                d["tags"] = _tags
                if not d.get("vip_override"):
                    d["vip_override"] = next((x["vip_override"] for x in _rows
                                              if "vip_override" in x.keys() and x["vip_override"]), None)
            else:
                d["tags"] = _parse_tags(d.get("tags"))
        # VIP dalla spesa canonica (duplicati inclusi), override invariato.
        _st = get_settings(c)
        lvl = _canonical_vip_level({**person, "vip_override": d.get("vip_override")}, _st)
        pct = max(0, min(90, {"Bronze": 0, "Silver": int(_st.get("vip_silver_pct", 5) or 0),
                              "Gold": int(_st.get("vip_gold_pct", 10) or 0),
                              "Platinum": int(_st.get("vip_platinum_pct", _st.get("vip_reseller_pct", 15)) or 0)}.get(lvl, 0)))
        d["vip_level"] = lvl; d["vip_pct"] = pct
        d["spent_cents"] = person["spent_cents"]
        d["orders_count"] = person["orders_count"]
        d["last_order_at"] = person["last_order_at"]
        d["username"] = person["username"]; d["prev_identities"] = []
        if person["telegram_id"]:
            d["prev_identities"] = prev_identities(c, person["telegram_id"])
        if not _own:
            # Saldi, note private, VIP, spesa e crediti pannello sono dati
            # del proprietario: non viaggiano verso gli aiutanti.
            for _k in ("balance_cents", "admin_note", "vip_override", "credits", "tags",
                       "vip_level", "vip_pct", "spent_cents"):
                d.pop(_k, None)
        out.append(d)
    c.close(); return {"customers": out}

class CreditsAdjust(BaseModel):
    delta: int; reason: str = ""; client_key: str = ""
class BlockIn(BaseModel):
    blocked: Optional[bool] = None

@app.patch("/api/customers/{cid}/credits-adjust")
def credits_adjust(cid: int, body: CreditsAdjust, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data)
    if admin["role"] != "owner": raise HTTPException(403, "Solo il proprietario modifica i crediti")
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    _prev = _idem_claim(c, body.client_key, "credits_adjust")
    if _prev is not None: return _prev
    new_val = max(0, int(r["credits"] or 0) + int(body.delta))
    c.execute("UPDATE customers SET credits=? WHERE id=?", (new_val, cid))
    log_admin(c, admin["username"], "credits_adjust", f"cliente {cid} {body.delta:+d} -> {new_val} {body.reason}")
    _idem_finish(c, body.client_key, {"credits": new_val})
    c.commit(); c.close()
    return {"credits": new_val}

@app.patch("/api/customers/{cid}/block")
def block_customer(cid: int, body: Optional[BlockIn] = None, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    _admin = require_admin(authorization, x_telegram_init_data); require_perm(_admin, "customers")
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    new_val = (1 if body.blocked else 0) if (body is not None and body.blocked is not None) else (0 if r["blocked"] else 1)
    c.execute("UPDATE customers SET blocked=? WHERE id=?", (new_val, cid))
    log_admin(c, _admin["username"], "customer_block" if new_val else "customer_unblock", f"cliente {cid}")
    c.commit()
    r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone(); c.close()
    _d = dict(r)
    if _admin["role"] != "owner":
        for _k in ("balance_cents", "admin_note", "vip_override", "credits", "tags"):
            _d.pop(_k, None)
    return {"customer": _d}

@app.patch("/api/customers/{cid}/balance")
def customer_balance(cid: int, body: BalanceIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    add_balance(c, cid, body.delta_cents, "manuale", "Accredito" if body.delta_cents >= 0 else "Sottrazione", None, admin["username"])
    log_admin(c, admin["username"], "balance_adjust", f"cliente {cid} {body.delta_cents}")
    c.commit()
    r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone(); c.close()
    _bust_lists()
    return dict(r)

@app.get("/api/admins")
def admins(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    return _cached_swr("admins_list", 30, _admins_load)

def _admins_load():
    c = db(); rows = c.execute("SELECT * FROM admins ORDER BY role DESC,name").fetchall(); c.close()
    return {"admins": [admin_public(r) for r in rows]}

@app.post("/api/admins")
def create_admin(body: AdminIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    _me = require_admin(authorization, x_telegram_init_data, owner_only=True)
    tid = (body.telegram_id or "").strip()
    if tid and not tid.isdigit(): raise HTTPException(400, "ID Telegram non valido: deve essere un numero")
    c = db()
    if tid and c.execute("SELECT 1 FROM admins WHERE telegram_id=?", (tid,)).fetchone():
        c.close(); raise HTTPException(409, "ID Telegram già collegato a un altro accesso")
    if tid:
        # Modalità ID Telegram: entra in Admin aprendo il negozio da Telegram.
        # Nome utente e PIN sono facoltativi (accesso di riserva dal browser).
        username = body.username.strip().lower() or slugify(body.name)
        has_pin = 1 if len(body.pin) >= 6 else 0
        pin_hash = hash_pin(body.pin) if has_pin else hash_pin(secrets.token_hex(16))
    else:
        # Modalità credenziali: nome utente e PIN obbligatori.
        if not body.username.strip(): c.close(); raise HTTPException(400, "Nome utente richiesto")
        if len(body.pin) < 6: c.close(); raise HTTPException(400, "PIN di almeno 6 cifre")
        username = body.username.strip().lower(); pin_hash = hash_pin(body.pin); has_pin = 1
    code = slugify(body.name)
    base = code; n = 2
    while c.execute("SELECT 1 FROM admins WHERE seller_code=?", (code,)).fetchone():
        code = f"{base}-{n}"; n += 1
    ubase = username; n = 2
    while c.execute("SELECT 1 FROM admins WHERE username=?", (username,)).fetchone():
        username = f"{ubase}-{n}"; n += 1
    try:
        cur = c.execute("INSERT INTO admins(username,name,pin_hash,role,seller_code,telegram_id,chat_id,has_pin,permissions) VALUES(?,?,?,?,?,?,?,?,?)",
                        (username, body.name, pin_hash, "subadmin", code, tid or None, body.chat_id or tid or None, has_pin, json.dumps([p for p in (body.permissions or []) if p in PERMS])))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Nome utente già esistente")
    log_admin(c, _me["username"], "helper_create", f"aiutante {body.name} (@{username}) · permessi {', '.join([p for p in (body.permissions or []) if p in PERMS]) or 'base'}")
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    return admin_public(r)

@app.patch("/api/admins/{aid}")
def patch_admin(aid: int, body: AdminPatch, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    _me = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM admins WHERE id=?", (aid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Admin non trovato")
    if body.name: c.execute("UPDATE admins SET name=? WHERE id=?", (body.name, aid))
    if body.active is not None: c.execute("UPDATE admins SET active=? WHERE id=?", (int(body.active), aid))
    if body.permissions is not None: c.execute("UPDATE admins SET permissions=? WHERE id=?", (json.dumps([p for p in body.permissions if p in PERMS]), aid))
    if body.pin:
        if len(body.pin) < 6: c.close(); raise HTTPException(400, "PIN di almeno 6 cifre")
        c.execute("UPDATE admins SET pin_hash=?, has_pin=1 WHERE id=?", (hash_pin(body.pin), aid))
    if body.telegram_id is not None: c.execute("UPDATE admins SET telegram_id=? WHERE id=?", (body.telegram_id or None, aid))
    if body.chat_id is not None: c.execute("UPDATE admins SET chat_id=? WHERE id=?", (body.chat_id or None, aid))
    # dn: disattivazione/cambio PIN/ID = revoca immediata sessioni e cache.
    if (body.active is False or body.pin or body.telegram_id is not None) and aid != _me["id"]:
        c.execute("DELETE FROM sessions WHERE admin_id=?", (aid,))
    _chg = []
    if body.name: _chg.append("nome")
    if body.active is not None: _chg.append("attivato" if body.active else "disattivato")
    if body.permissions is not None: _chg.append("permessi " + (", ".join([p for p in body.permissions if p in PERMS]) or "nessuno"))
    if body.pin: _chg.append("PIN cambiato")
    if body.telegram_id is not None: _chg.append("ID Telegram cambiato")
    if _chg: log_admin(c, _me["username"], "helper_update", f"aiutante {r['name']} (@{r['username']}) · " + ", ".join(_chg))
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (aid,)).fetchone(); c.close()
    for _t in (r["telegram_id"] if r else None,):
        if _t: _admin_cache.pop(str(_t), None)
    _admin_cache.clear()
    return admin_public(r)

@app.delete("/api/admins/{aid}")
def delete_admin(aid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    if aid == admin["id"]: raise HTTPException(400, "Non puoi eliminare te stesso")
    c = db(); _hr = c.execute("SELECT name,username FROM admins WHERE id=? AND role='subadmin'", (aid,)).fetchone()
    c.execute("UPDATE orders SET seller_admin_id=NULL WHERE seller_admin_id=?", (aid,))
    c.execute("UPDATE customers SET seller_admin_id=NULL WHERE seller_admin_id=?", (aid,))
    c.execute("DELETE FROM sessions WHERE admin_id=?", (aid,))
    c.execute("DELETE FROM admins WHERE id=? AND role='subadmin'", (aid,))
    if _hr: log_admin(c, admin["username"], "helper_delete", f"aiutante {_hr['name']} (@{_hr['username']}) eliminato")
    c.commit(); c.close()
    _admin_cache.clear()
    return {"ok": True}

@app.get("/")
def index():
    p = BASE / "static" / "index.html"
    if not p.exists(): p = BASE / "index.html"
    return FileResponse(p, headers={"Cache-Control": "public, max-age=600, stale-while-revalidate=86400"})

@app.get("/welcome.jpg")
def welcome_photo():
    p = BASE / "welcome.jpg"
    if not p.exists(): p = BASE / "static" / "welcome.jpg"
    return FileResponse(p, media_type="image/jpeg")

(BASE / "static").mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")

if os.environ.get("RUN_BOT") == "1" and BOT_TOKEN:
    import threading
    from bot import run_bot
    threading.Thread(target=run_bot, daemon=True).start()

# ---------- V3 endpoints ----------
_cust_tg_cache = {}
def tg_customer(x_telegram_init_data, create=False):
    tg = validate_init_data(x_telegram_init_data or "")
    if not tg: return None, None
    _tid = str(tg.get("id"))
    try:
        c = db()
        cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (_tid,)).fetchone()
        if not cust and create:
            cust = ensure_customer_by_tid(c, tg.get("id"), tg.get("first_name") or "Cliente", tg_lang(tg), tg.get("username") or "")
            c.commit()
        c.close()
    except BaseException:
        # Database hiccup: fall back to the last known customer row so
        # identity-bound screens keep working from memory.
        _cached = _cust_tg_cache.get(_tid)
        if _cached: return _cached, tg
        raise
    if cust:
        if len(_cust_tg_cache) > 500: _cust_tg_cache.clear()
        _cust_tg_cache[_tid] = cust
    return cust, tg

class LangIn(BaseModel):
    lang: str

@app.patch("/api/me/lang")
def set_my_lang(body: LangIn, x_telegram_init_data: Optional[str] = Header(None)):
    tg = validate_init_data(x_telegram_init_data or "")
    if not tg:
        raise HTTPException(401, "Apri il negozio da Telegram")
    _l = "en" if (body.lang or "").lower().startswith("en") else "it"
    try:
        c = db()
        c.execute("UPDATE customers SET lang=? WHERE telegram_id=?", (_l, str(tg.get("id", ""))))
        try:
            c.execute("UPDATE bot_users SET lang=? WHERE telegram_id=?", (_l, str(tg.get("id", ""))))
        except Exception:
            pass
        c.commit(); c.close()
    except BaseException:
        # Il telefono ha gia' cambiato lingua: un database lento non deve
        # trasformare il cambio lingua in un errore visibile.
        pass
    _cache_bust("profile_*")
    return {"ok": True, "lang": _l}

@app.get("/api/profile")
def profile(x_telegram_init_data: Optional[str] = Header(None)):
    try:
        cust, tg = tg_customer(x_telegram_init_data, create=True)
    except BaseException:
        raise HTTPException(503, "Database momentaneamente lento: riprova tra qualche secondo")
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    return _cached_swr("profile_%s" % cust["id"], 30, lambda: _profile_load(cust))

def _profile_load(cust):
    # Independent reads run in parallel on separate connections: the
    # sequential version stacked ~9 database round trips and the
    # Profile screen was the last slow one.
    from concurrent.futures import ThreadPoolExecutor as _TPE
    _cid = cust["id"]; _tid = cust["telegram_id"]
    def _q(sql, args=()):
        c = db()
        try:
            return c.execute(sql, args).fetchall()
        finally:
            c.close()
    def _q1(sql, args=()):
        c = db()
        try:
            return c.execute(sql, args).fetchone()
        finally:
            c.close()
    _ex = _TPE(max_workers=2)  # fa: profilo max 2 query parallele
    _f_cust = _ex.submit(_q1, "SELECT * FROM customers WHERE id=?", (_cid,))
    _f_subs = _ex.submit(_q, "SELECT s.*, COALESCE(p.maint_on,0) maint_on, COALESCE(p.maint_text,'') maint_text FROM subscriptions s LEFT JOIN products p ON p.id=s.product_id WHERE s.customer_id=? ORDER BY s.expires_at DESC", (_cid,))
    _f_orders = _ex.submit(_q, "SELECT o.*, (SELECT COUNT(*) FROM order_proofs pr WHERE pr.order_id=o.id) has_proof FROM orders o WHERE o.customer_id=? ORDER BY o.id DESC LIMIT 30", (_cid,))
    _f_moves = _ex.submit(_q, "SELECT * FROM balance_movements WHERE customer_id=? ORDER BY id DESC LIMIT 30", (_cid,))
    _f_ref = _ex.submit(_q1, "SELECT COUNT(*) total, COALESCE(SUM(bonus_paid),0) valid FROM referrals WHERE referrer_telegram_id=?", (_tid,))
    _f_bu = _ex.submit(_q1, "SELECT referral_code FROM bot_users WHERE telegram_id=?", (_tid,))
    _f_evrem = _ex.submit(_q, "SELECT ts, teams FROM event_reminders WHERE telegram_id=? AND sent=0 AND ts>?", (_tid, int(time.time()) - 3600))
    _f_spent = _ex.submit(_q1, "SELECT COALESCE(SUM(total_cents),0) s FROM orders WHERE customer_id=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato')", (_cid,))
    cust = _f_cust.result(); subs = _f_subs.result(); orders = _f_orders.result(); moves = _f_moves.result()
    ref_stats = _f_ref.result(); bu = _f_bu.result(); spent = int(_f_spent.result()["s"])
    try:
        _evrem = [f"{int(r['ts'])}|{r['teams']}" for r in _f_evrem.result()]
    except Exception:
        _evrem = []
    _ex.shutdown(wait=False)
    c = db(); st = get_settings(c)
    if cust["vip_override"]:
        lvl = "Platinum" if cust["vip_override"] == "Reseller" else cust["vip_override"]
    elif spent >= int(st.get("vip_platinum_cents", 50000)):
        lvl = "Platinum"
    elif spent >= int(st.get("vip_gold_cents", 15000)):
        lvl = "Gold"
    elif spent >= int(st.get("vip_silver_cents", 5000)):
        lvl = "Silver"
    else:
        lvl = "Bronze"
    pct = {"Bronze": 0, "Silver": int(st.get("vip_silver_pct", 5)), "Gold": int(st.get("vip_gold_pct", 10)), "Platinum": int(st.get("vip_platinum_pct", st.get("vip_reseller_pct", 15)))}.get(lvl, 0)
    ref_code = bu["referral_code"] if bu else None
    now = int(time.time())
    en = (cust["lang"] or "it") == "en"
    suggestions = []
    def _sg(_type, _it, _en, **_kw):
        _d = {"type": _type, "text": _it, "text_it": _it, "text_en": _en}
        _d.update(_kw)
        suggestions.append(_d)
    for r in subs:
        exp = int(r["expires_at"])
        if _is_trial_sub(r):
            if r["status"] == "active" and exp > now:
                _sg("renew", f"🎁 La tua prova gratuita di {r['product_name']} è attiva: se ti piace, abbonati ora e non perdi nulla.", f"🎁 Your free {r['product_name']} trial is active: if you like it, subscribe now and lose nothing.", product_id=r["product_id"], plan_days=0, plan_label="")
            elif r["status"] != "active" or exp < now:
                if spent > 0:
                    _sg("renew", f"🎁 La prova gratuita di {r['product_name']} è terminata: abbonati dal negozio per continuare a guardare.", f"🎁 Your free {r['product_name']} trial has ended: subscribe from the shop to keep watching.", product_id=r["product_id"], plan_days=0, plan_label="")
                else:
                    _sg("renew", f"🎁 La prova gratuita di {r['product_name']} è terminata: abbonati con BENVENUTO10 (-10% sul primo acquisto).", f"🎁 Your free {r['product_name']} trial has ended: subscribe with BENVENUTO10 (-10% on your first purchase).", product_id=r["product_id"], plan_days=0, plan_label="")
        elif r["status"] == "active" and 0 <= exp - now <= 5 * 86400:
            _dl = max(0, (exp - now) // 86400)
            _sg("renew", f"⏳ {r['product_name']} scade tra {_dl} {'giorno' if _dl == 1 else 'giorni'}: rinnova ora e conserva i giorni residui.", f"⏳ {r['product_name']} expires in {_dl} {'day' if _dl == 1 else 'days'}: renew now and keep your remaining days.", product_id=r["product_id"], plan_days=_sub_plan_days(r), plan_label=(r["plan_label"] if "plan_label" in r.keys() else ""))
        elif r["status"] != "active" or exp < now:
            _sg("renew", f"⏰ {r['product_name']} è scaduto: riattivalo in un tocco.", f"⏰ {r['product_name']} has expired: reactivate it in one tap.", product_id=r["product_id"], plan_days=_sub_plan_days(r), plan_label=(r["plan_label"] if "plan_label" in r.keys() else ""))
    if int(cust["balance_cents"]) > 0:
        _sg("balance", f"👑 Hai {eur_fmt(int(cust['balance_cents']))} di saldo: usalo nel prossimo ordine, anche in parte.", f"👑 You have {eur_fmt(int(cust['balance_cents']))} balance: use it on your next order, even partially.")
    if lvl == "Bronze" and spent > 0:
        _sg("vip", f"⭐ Ti mancano {eur_fmt(int(st.get('vip_silver_cents',5000)) - spent)} per diventare Silver e avere il {st.get('vip_silver_pct',5)}% di sconto.", f"⭐ You are {eur_fmt(int(st.get('vip_silver_cents',5000)) - spent)} away from Silver and its {st.get('vip_silver_pct',5)}% discount.")
    elif lvl == "Silver":
        _sg("vip", f"⭐ Ti mancano {eur_fmt(int(st.get('vip_gold_cents',15000)) - spent)} per diventare Gold e avere il {st.get('vip_gold_pct',10)}% di sconto.", f"⭐ You are {eur_fmt(int(st.get('vip_gold_cents',15000)) - spent)} away from Gold and its {st.get('vip_gold_pct',10)}% discount.")
    elif lvl == "Gold":
        _sg("vip", f"⭐ Ti mancano {eur_fmt(int(st.get('vip_platinum_cents',50000)) - spent)} per diventare Platinum e avere il {st.get('vip_platinum_pct',15)}% di sconto.", f"⭐ You are {eur_fmt(int(st.get('vip_platinum_cents',50000)) - spent)} away from Platinum and its {st.get('vip_platinum_pct',15)}% discount.")
    owned_active = {r["product_id"] for r in subs if r["status"] == "active" and int(r["expires_at"]) > now}
    bought_cats = [r["category"] for r in c.execute("SELECT DISTINCT p.category FROM order_items oi JOIN orders o ON o.id=oi.order_id JOIN products p ON p.id=oi.product_id WHERE o.customer_id=?", (cust["id"],)).fetchall()]
    recs = []
    if bought_cats:
        ph = ",".join("?" * len(bought_cats))
        recs = c.execute(f"SELECT * FROM products WHERE visible=1 AND category IN ({ph}) ORDER BY id DESC LIMIT 6", bought_cats).fetchall()
    if len(recs) < 3:
        top = c.execute("SELECT p.* FROM products p LEFT JOIN order_items oi ON oi.product_id=p.id WHERE p.visible=1 GROUP BY p.id ORDER BY COALESCE(SUM(oi.qty),0) DESC, p.id DESC LIMIT 6").fetchall()
        seen = {r["id"] for r in recs}
        recs = list(recs) + [r for r in top if r["id"] not in seen]
    recommended = [dict(r) for r in recs if r["id"] not in owned_active][:3]
    _cust_pub = dict(cust)
    for _k in ("admin_note", "vip_override", "seller_admin_id"):
        _cust_pub.pop(_k, None)
    _result = {"customer": _cust_pub, "vip_level": lvl, "vip_pct": pct, "spent_cents": spent,
            "suggestions": suggestions[:4], "recommended": recommended,
            "subscriptions": [dict(r) | {"days_left": max(0, (int(r["expires_at"]) - now) // 86400), "plan_days": _sub_plan_days(r)} for r in subs],
            "orders": [dict(r) | {"items": [dict(i) for i in c.execute("SELECT product_id, name, qty, price_cents, duration_days, plan_days, plan_label FROM order_items WHERE order_id=?", (r["id"],)).fetchall()]} for r in orders], "movements": [dict(r) for r in moves],
            "my_reviews": {f"{r['order_id']}_{r['product_id']}": r["stars"] for r in c.execute("SELECT order_id, product_id, stars FROM reviews WHERE customer_id=?", (_cid,)).fetchall()},
            "event_reminders": _evrem,
            "referral_code": ref_code, "referrals_total": ref_stats["total"], "referrals_valid": ref_stats["valid"],
            "bonus_daily_enabled": st.get("bonus_daily_enabled") == "1", "bonus_daily_cents": int(st.get("bonus_daily_cents", 10)),
            "vip_silver_cents": int(st.get("vip_silver_cents", 5000)), "vip_gold_cents": int(st.get("vip_gold_cents", 15000)), "vip_platinum_cents": int(st.get("vip_platinum_cents", 50000))}
    c.close(); return _result

@app.post("/api/profile/bonus")
def claim_bonus(x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    cust, tg = tg_customer(x_telegram_init_data, create=True)
    if not cust: raise HTTPException(401, "Apri il negozio da Telegram")
    c = db(); st = get_settings(c)
    if st.get("bonus_daily_enabled") != "1": c.close(); raise HTTPException(400, "Bonus giornaliero non attivo")
    now = int(time.time())
    from datetime import datetime as _dtb
    from zoneinfo import ZoneInfo as _zib
    _today = _dtb.now(_zib("Europe/Rome")).replace(hour=0, minute=0, second=0, microsecond=0)
    _day_start = int(_today.timestamp())
    amount = max(0, min(100000, int(st.get("bonus_daily_cents", 10) or 0)))
    # dn: claim atomico del giorno (ora italiana): tap paralleli = un solo bonus.
    _claim = c.execute("UPDATE customers SET last_bonus_claim=? WHERE id=? AND COALESCE(last_bonus_claim,0)<? RETURNING id", (now, cust["id"], _day_start)).fetchone()
    if _claim is None:
        c.close(); raise HTTPException(400, "Bonus già ritirato oggi")
    bal = add_balance(c, cust["id"], amount, "bonus", "Bonus giornaliero", None, "cliente")
    c.commit(); c.close()
    return {"balance_cents": bal, "amount_cents": amount}

@app.get("/api/coupons/public")
def coupons_public():
    c = db(); now = int(time.time())
    rows = c.execute("SELECT code, kind, value, min_order_cents FROM coupons WHERE active=1 AND COALESCE(public,1)=1 AND (expires_at IS NULL OR expires_at>?) AND (max_uses=0 OR (SELECT COUNT(*) FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=coupons.id AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))) < max_uses) ORDER BY id DESC LIMIT 5", (now,)).fetchall()
    c.close(); return {"coupons": [dict(r) for r in rows]}

@app.post("/api/coupons/validate")
def coupon_validate(body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    cust, tg = tg_customer(x_telegram_init_data)
    if not tg:
        _adm, _ = current_admin(authorization, x_telegram_init_data)
        if not _adm: raise HTTPException(401, "Apri il negozio da Telegram per ordinare")
    c = db()
    try:
        cp, amt = validate_coupon(c, body.get("code", ""), cust["id"] if cust else None, int(body.get("subtotal_cents", 0)))
    finally:
        c.close()
    return {"discount_cents": amt, "code": cp["code"] if cp else None, "kind": cp["kind"] if cp else None, "value": int(cp["value"]) if cp else 0}

@app.get("/api/coupons")
def coupons_list(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_perm(require_admin(authorization, x_telegram_init_data), "coupons")
    return _cached_swr("coupons_list", 30, _coupons_load)

def _coupons_load():
    c = db(); rows = c.execute("SELECT cp.*, (SELECT COUNT(*) FROM coupon_uses u LEFT JOIN orders o ON o.id=u.order_id WHERE u.coupon_id=cp.id AND (o.id IS NULL OR o.status NOT IN ('Annullato','Rifiutato','Rimborsato'))) uses FROM coupons cp ORDER BY id DESC").fetchall(); c.close()
    return {"coupons": [dict(r) for r in rows]}

def _clean_coupon_code(raw):
    _code = (raw or "").strip().upper()
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9_-]{1,31}", _code):
        raise HTTPException(400, "Codice coupon non valido: usa solo lettere, numeri, trattino e underscore (2-32 caratteri)")
    return _code

def _coupon_expiry_eod(ts):
    if not ts: return ts
    try:
        from datetime import datetime as _dte
        from zoneinfo import ZoneInfo as _zie
        _d = _dte.fromtimestamp(int(ts), _zie("Europe/Rome"))
        return int(_dte(_d.year, _d.month, _d.day, 23, 59, 59, tzinfo=_zie("Europe/Rome")).timestamp())
    except Exception:
        return ts

def _validate_coupon_input(body):
    if body.kind not in ("percent", "fixed"):
        raise HTTPException(400, "Tipo coupon non valido")
    if body.kind == "percent" and not (1 <= int(body.value) <= 100):
        raise HTTPException(400, "La percentuale deve essere tra 1 e 100")
    if body.kind == "fixed" and not (1 <= int(body.value) <= 10000000):
        raise HTTPException(400, "Importo coupon non valido")
    if int(body.max_uses) < 0 or int(body.max_per_customer) < 1 or int(body.min_order_cents) < 0:
        raise HTTPException(400, "Valori coupon non validi")

@app.post("/api/coupons")
def coupon_create(body: CouponIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "coupons")
    _validate_coupon_input(body)
    _code = _clean_coupon_code(body.code)
    c = db()
    try:
        cur = c.execute("INSERT INTO coupons(code,kind,value,expires_at,max_uses,max_per_customer,min_order_cents,active,created_at,first_order,public) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                        (_code, body.kind, body.value, _coupon_expiry_eod(body.expires_at), body.max_uses, body.max_per_customer, body.min_order_cents, int(body.active), int(time.time()), int(body.first_order), int(body.public)))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Codice coupon già esistente")
    log_admin(c, admin["username"], "coupon_create", _code)
    c.commit(); r = c.execute("SELECT * FROM coupons WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    _bust_lists()
    return dict(r)

@app.patch("/api/coupons/{cid}")
def coupon_patch(cid: int, body: CouponIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "coupons")
    _validate_coupon_input(body)
    _code = _clean_coupon_code(body.code)
    c = db()
    c.execute("UPDATE coupons SET code=?,kind=?,value=?,expires_at=?,max_uses=?,max_per_customer=?,min_order_cents=?,active=?,first_order=?,public=? WHERE id=?",
              (_code, body.kind, body.value, _coupon_expiry_eod(body.expires_at), body.max_uses, body.max_per_customer, body.min_order_cents, int(body.active), int(body.first_order), int(body.public), cid))
    log_admin(c, admin["username"], "coupon_update", _code)
    c.commit(); r = c.execute("SELECT * FROM coupons WHERE id=?", (cid,)).fetchone(); c.close()
    _bust_lists()
    if not r: raise HTTPException(404, "Coupon non trovato")
    return dict(r)

@app.delete("/api/coupons/{cid}")
def coupon_delete(cid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "coupons")
    c = db(); c.execute("DELETE FROM coupons WHERE id=?", (cid,))
    log_admin(c, admin["username"], "coupon_delete", str(cid))
    c.commit(); c.close(); _bust_lists(); return {"ok": True}

def _idem_get(c, key):
    if not key: return None
    try:
        r = c.execute("SELECT result FROM idempotency_keys WHERE key=?", (key,)).fetchone()
    except Exception:
        return None
    if not r: return None
    try: return json.loads(r["result"] or "{}")
    except Exception: return {}
def _idem_claim(c, key, kind):
    # Inserisce la chiave nella stessa transazione dell'effetto: se un'altra richiesta con la stessa chiave ha gia' committato, restituisce il suo risultato.
    if not key: return None
    try:
        c.execute("INSERT INTO idempotency_keys(key,kind,result,created_at) VALUES(?,?,?,?)", (key, kind, "{}", int(time.time())))
        return None
    except Exception:
        c.close()
        c2 = db(); prev = _idem_get(c2, key); c2.close()
        if prev: return prev
        raise HTTPException(503, "Database momentaneamente lento")
def _idem_finish(c, key, result):
    if not key: return
    c.execute("UPDATE idempotency_keys SET result=? WHERE key=?", (json.dumps(result), key))
@app.patch("/api/customers/{cid}/balance-adjust")
def balance_adjust(cid: int, body: BalanceAdjust, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    _prev = _idem_claim(c, body.client_key, "balance_adjust")
    if _prev is not None: return _prev
    bal = add_balance(c, cid, body.delta_cents, "manuale", body.reason or ("Accredito" if body.delta_cents >= 0 else "Sottrazione"), None, admin["username"])
    log_admin(c, admin["username"], "balance_adjust", f"cliente {cid} {body.delta_cents}")
    _idem_finish(c, body.client_key, {"balance_cents": bal})
    c.commit(); tid = r["telegram_id"]; c.close()
    if tid: notify_telegram(tid, f"{'➕' if body.delta_cents >= 0 else '➖'} <b>Balance updated</b>\\n\\nChange: <b>{eur_fmt(body.delta_cents)}</b>\\nCurrent balance: <b>{eur_fmt(bal)}</b>" if (r["lang"] or "it") == "en" else f"{'➕' if body.delta_cents >= 0 else '➖'} <b>Saldo aggiornato</b>\\n\\nVariazione: <b>{eur_fmt(body.delta_cents)}</b>\\nSaldo attuale: <b>{eur_fmt(bal)}</b>")
    return {"balance_cents": bal}

@app.patch("/api/customers/{cid}/vip")
def vip_set(cid: int, body: VipIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    if body.level and body.level not in ("Bronze", "Silver", "Gold", "Platinum"): raise HTTPException(400, "Livello non valido")
    c = db(); c.execute("UPDATE customers SET vip_override=? WHERE id=?", (body.level or None, cid))
    log_admin(c, admin["username"], "vip_set", f"cliente {cid} -> {body.level or 'automatico'}")
    c.commit(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone(); c.close()
    if not r: raise HTTPException(404, "Cliente non trovato")
    return {"customer": dict(r)}

@app.get("/api/subscriptions")
def subscriptions_list(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    return _cached_swr("subs_%s" % admin["id"], 30, lambda: _subs_load(admin))

def _subs_load(admin):
    c = db()
    if admin["role"] == "owner":
        rows = c.execute("SELECT s.*, cu.name customer_name FROM subscriptions s JOIN customers cu ON cu.id=s.customer_id ORDER BY s.expires_at ASC").fetchall()
    else:
        rows = c.execute("SELECT s.*, cu.name customer_name FROM subscriptions s JOIN customers cu ON cu.id=s.customer_id WHERE s.seller_admin_id=? ORDER BY s.expires_at ASC", (admin["id"],)).fetchall()
    c.close(); return {"subscriptions": [dict(r) for r in rows]}

@app.patch("/api/subscriptions/{sid}/credentials")
def sub_credentials(sid: int, body: CredentialsIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    c = db(); r = c.execute("SELECT s.*, cu.telegram_id, cu.lang FROM subscriptions s JOIN customers cu ON cu.id=s.customer_id WHERE s.id=?", (sid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Servizio non trovato")
    if admin["role"] != "owner" and r["seller_admin_id"] != admin["id"]: c.close(); raise HTTPException(403, "Servizio di un altro venditore")
    c.execute("UPDATE subscriptions SET credentials=? WHERE id=?", (body.credentials, sid))
    log_admin(c, admin["username"], "credentials_set", f"subscription {sid}")
    c.commit(); tid = r["telegram_id"]; c.close()
    if tid and body.credentials: notify_telegram(tid, f"🔑 <b>Credentials ready!</b>\\n\\nYour service <b>{esc_html(r['product_name'])}</b> is active. You will find your credentials in the <b>My services</b> section of the shop." if (r["lang"] or "it") == "en" else f"🔑 <b>Credenziali pronte!</b>\\n\\nIl tuo servizio <b>{esc_html(r['product_name'])}</b> è attivo. Trovi le credenziali nella sezione <b>I miei servizi</b> del negozio.")
    return {"ok": True}

@app.patch("/api/subscriptions/{sid}/extend")
def sub_extend(sid: int, body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    days = int(body.get("days", 0))
    c = db(); r = c.execute("SELECT * FROM subscriptions WHERE id=?", (sid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Servizio non trovato")
    if admin["role"] != "owner" and r["seller_admin_id"] != admin["id"]: c.close(); raise HTTPException(403, "Servizio di un altro venditore")
    new_exp = max(int(r["expires_at"]), int(time.time())) + days * 86400
    c.execute("UPDATE subscriptions SET expires_at=?, status='active', notified_3d=0, notified_0d=0, notified_expired=0 WHERE id=?", (new_exp, sid))
    log_admin(c, admin["username"], "sub_extend", f"subscription {sid} +{days}gg")
    c.commit(); c.close(); return {"expires_at": new_exp}

@app.post("/api/subscriptions")
def create_subscription(body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    name = (body.get("customer_name") or "").strip()
    pname = (body.get("product_name") or "").strip()
    exp = body.get("expires_at")
    if not name or not pname or not exp: raise HTTPException(400, "Cliente, servizio e scadenza sono obbligatori")
    if isinstance(exp, str) and "-" in exp:
        try:
            from datetime import datetime, timedelta
            from zoneinfo import ZoneInfo
            exp = int((datetime.strptime(exp, "%Y-%m-%d").replace(tzinfo=ZoneInfo("Europe/Rome")) + timedelta(hours=23, minutes=59)).timestamp())
        except Exception:
            raise HTTPException(400, "Data di scadenza non valida")
    exp = int(exp); now = int(time.time())
    tid = str(body.get("telegram_id") or "").strip()
    c = db()
    cust = None
    if tid:
        cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (tid,)).fetchone()
    if not cust:
        cust = c.execute("SELECT * FROM customers WHERE lower(name)=lower(?) ORDER BY id DESC", (name,)).fetchone()
    if not cust:
        cur = c.execute("INSERT INTO customers(name,telegram_id,created_at) VALUES(?,?,?)", (name, tid or None, now))
        cid = cur.lastrowid
    else:
        cid = cust["id"]
        if tid and not cust["telegram_id"]:
            c.execute("UPDATE customers SET telegram_id=? WHERE id=?", (tid, cid))
    cur = c.execute("INSERT INTO subscriptions(customer_id,product_id,product_name,order_id,seller_admin_id,started_at,expires_at,status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                    (cid, body.get("product_id"), pname, None, admin["id"], now, exp, "active" if exp > now else "expired", now))
    sid = cur.lastrowid
    log_admin(c, admin["username"], "subscription_add", f"{pname} per {name}")
    c.commit(); r = c.execute("SELECT * FROM subscriptions WHERE id=?", (sid,)).fetchone(); c.close()
    return {"subscription": dict(r)}

@app.post("/api/subscriptions/import")
def import_subscriptions(body: dict, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    text = body.get("text") or ""
    dry = bool(body.get("dry_run"))
    from datetime import datetime, timezone, timedelta
    from zoneinfo import ZoneInfo
    import re as _re
    if len(str(text)) > 200000: raise HTTPException(400, "Lista troppo lunga: incolla al massimo 500 righe per volta")
    _lines = str(text).splitlines()
    if len([x for x in _lines if x.strip()]) > 500: raise HTTPException(400, "Troppe righe: incolla al massimo 500 righe per volta")
    _now_ts = int(time.time())
    _seen_keys = set()
    rows, errors = [], []
    for i, raw in enumerate(_lines, 1):
        line = raw.strip()
        if not line: continue
        parts = [x.strip() for x in _re.split(r"\s*[—–;|\t]\s*|\s+-\s+", line) if x.strip()]
        if len(parts) < 3:
            errors.append({"line": i, "text": line, "error": "Servono almeno: Nome — Servizio — Scadenza"}); continue
        name, pname, dstr = parts[0], parts[1], parts[2]
        tid = parts[3] if len(parts) > 3 else ""
        if tid and not tid.isdigit():
            errors.append({"line": i, "text": line, "error": "ID Telegram non valido (solo numeri)"}); continue
        exp = None
        for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%y"):
            try:
                _d = datetime.strptime(dstr, fmt)
                exp = int((_d.replace(tzinfo=ZoneInfo("Europe/Rome")) + timedelta(hours=23, minutes=59)).timestamp()); break
            except Exception: pass
        if exp is None:
            errors.append({"line": i, "text": line, "error": "Data non valida (usa GG/MM/AAAA)"}); continue
        if exp <= _now_ts:
            errors.append({"line": i, "text": line, "error": "Data nel passato: controlla l'anno (la scadenza deve essere futura)"}); continue
        _key = (tid or name.lower(), pname.lower(), exp)
        if _key in _seen_keys:
            errors.append({"line": i, "text": line, "error": "Riga duplicata nella lista: verrà importata una sola volta"}); continue
        _seen_keys.add(_key)
        rows.append({"line": i, "customer_name": name, "product_name": pname, "expires_at": exp, "telegram_id": tid})
    if dry:
        return {"ok": True, "valid": len(rows), "errors": errors, "rows": rows}
    if not rows: raise HTTPException(400, "Nessuna riga valida da importare")
    now = int(time.time()); created = 0
    c = db()
    try:
        for r in rows:
            cust = None
            if r["telegram_id"]:
                cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (r["telegram_id"],)).fetchone()
            if not cust:
                cust = c.execute("SELECT * FROM customers WHERE lower(name)=lower(?) ORDER BY id DESC", (r["customer_name"],)).fetchone()
            if not cust:
                cur = c.execute("INSERT INTO customers(name,telegram_id,created_at) VALUES(?,?,?)", (r["customer_name"], r["telegram_id"] or None, now))
                cid = cur.lastrowid
            else:
                cid = cust["id"]
                if r["telegram_id"] and not cust["telegram_id"]:
                    c.execute("UPDATE customers SET telegram_id=? WHERE id=?", (r["telegram_id"], cid))
            _dup = c.execute("SELECT id FROM subscriptions WHERE customer_id=? AND lower(product_name)=lower(?) AND expires_at=? AND status='active'", (cid, r["product_name"], r["expires_at"])).fetchone()
            if _dup:
                errors.append({"line": r["line"], "text": "", "error": f"Già presente: {r['customer_name']} — {r['product_name']} con la stessa scadenza (non duplicato)"}); continue
            c.execute("INSERT INTO subscriptions(customer_id,product_id,product_name,order_id,seller_admin_id,started_at,expires_at,status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                      (cid, None, r["product_name"], None, admin["id"], now, r["expires_at"], "active" if r["expires_at"] > now else "expired", now))
            created += 1
        log_admin(c, admin["username"], "subscriptions_import", f"{created} servizi importati")
        c.commit()
    finally:
        c.close()
    return {"ok": True, "created": created, "errors": errors}

@app.delete("/api/subscriptions/{sid}")
def delete_subscription(sid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "services")
    c = db(); r = c.execute("SELECT * FROM subscriptions WHERE id=?", (sid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Servizio non trovato")
    if admin["role"] != "owner" and r["seller_admin_id"] != admin["id"]: c.close(); raise HTTPException(403, "Servizio di un altro venditore")
    c.execute("DELETE FROM subscriptions WHERE id=?", (sid,))
    log_admin(c, admin["username"], "sub_delete", f"subscription {sid}")
    c.commit(); c.close(); _bust_lists(); return {"ok": True}


# --- Category name hygiene (au): one canonical spelling per category, so
# "live", "Live" and the emoji spelling can never split into two tiles.
import re as _re_cat
def _cat_key(name):
    n = _re_cat.sub(r"^[\s\W_]+", "", str(name or ""), flags=_re_cat.UNICODE)
    n = _re_cat.sub(r"\s+", " ", n).strip().casefold()
    return n
def _all_category_names(c):
    names = [r["name"] for r in c.execute("SELECT name FROM categories ORDER BY sort, name").fetchall()]
    known = set(names)
    for r in c.execute("SELECT DISTINCT category FROM products WHERE category IS NOT NULL AND category<>''").fetchall():
        if r["category"] not in known:
            names.append(r["category"]); known.add(r["category"])
    return names
def _normalize_category(c, raw, create_row=True):
    """Return the canonical category name for a product being saved.
    Matches an existing category ignoring case and a leading emoji; a truly
    new name becomes a real categories row so Admin can rename/delete it
    directly. An empty value falls back to the first real category, never
    to a phantom bucket when real categories exist."""
    cleaned = _re_cat.sub(r"\s+", " ", str(raw or "")).strip()
    names = _all_category_names(c)
    if cleaned:
        key = _cat_key(cleaned)
        for n in names:
            if _cat_key(n) == key:
                if create_row:
                    try:
                        c.execute("INSERT INTO categories(name,sort,hidden) VALUES(?,(SELECT COALESCE(MAX(sort),0)+10 FROM categories),0)", (n,))
                    except Exception:
                        pass
                return n
        if create_row:
            try:
                c.execute("INSERT INTO categories(name,sort,hidden) VALUES(?,(SELECT COALESCE(MAX(sort),0)+10 FROM categories),0)", (cleaned,))
            except Exception:
                pass
        return cleaned
    real = [n for n in names if n != "Generale"]
    return real[0] if real else "Generale"

@app.get("/api/categories")
def categories_list():
    return _cached_swr("categories_list", 30, _categories_load)

def _categories_load():
    c = db(); rows = c.execute("SELECT * FROM categories ORDER BY sort, name").fetchall()
    cats = [dict(r) for r in rows]
    known = {r["name"] for r in cats}
    # Product categories always appear too, even without a categories row,
    # so the Admin list and the customer tiles can never lose one.
    for r in c.execute("SELECT DISTINCT category FROM products WHERE category IS NOT NULL AND category<>''").fetchall():
        if r["category"] not in known:
            cats.append({"id": None, "name": r["category"], "sort": 999, "hidden": 0, "from_products": 1})
    c.close()
    return {"categories": cats}

@app.post("/api/categories")
def category_create(body: CategoryIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    c = db()
    _nm = _re_cat.sub(r"\s+", " ", (body.name or "")).strip()
    if not _nm:
        c.close(); raise HTTPException(400, "Nome categoria vuoto")
    if any(_cat_key(n) == _cat_key(_nm) for n in _all_category_names(c)):
        c.close(); raise HTTPException(409, "Categoria già esistente")
    try:
        _eff_sort = body.sort if body.sort else int(c.execute("SELECT COALESCE(MAX(sort),0)+10 s FROM categories").fetchone()["s"])
        cur = c.execute("INSERT INTO categories(name,sort,hidden) VALUES(?,?,?)", (_nm, _eff_sort, int(body.hidden)))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Categoria già esistente")
    log_admin(c, admin["username"], "category_create", _nm)
    c.commit(); r = c.execute("SELECT * FROM categories WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    return dict(r)

@app.patch("/api/categories/{cid}")
def category_patch(cid: int, body: CategoryIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    c = db()
    if getattr(body, "move", "") in ("up", "down"):
        _all = [dict(r) for r in c.execute("SELECT * FROM categories ORDER BY sort, name").fetchall()]
        _known = {r["name"] for r in _all}
        for r in c.execute("SELECT DISTINCT category FROM products WHERE category IS NOT NULL AND category<>''").fetchall():
            if r["category"] not in _known:
                c.execute("INSERT INTO categories(name,sort,hidden) VALUES(?,?,0)", (r["category"], 999))
        _all = [dict(r) for r in c.execute("SELECT * FROM categories ORDER BY sort, name").fetchall()]
        for _i, _r in enumerate(_all):
            if _r["sort"] != (_i + 1) * 10:
                c.execute("UPDATE categories SET sort=? WHERE id=?", ((_i + 1) * 10, _r["id"])); _r["sort"] = (_i + 1) * 10
        _idx = next((_i for _i, _r in enumerate(_all) if _r["id"] == cid), None)
        if _idx is None:
            c.close(); raise HTTPException(404, "Categoria non trovata")
        _j = _idx - 1 if body.move == "up" else _idx + 1
        if 0 <= _j < len(_all):
            c.execute("UPDATE categories SET sort=? WHERE id=?", (_all[_j]["sort"], cid))
            c.execute("UPDATE categories SET sort=? WHERE id=?", (_all[_idx]["sort"], _all[_j]["id"]))
        _mvname = c.execute("SELECT name FROM categories WHERE id=?", (cid,)).fetchone()
        log_admin(c, admin["username"], "category_move", f"{(_mvname['name'] if _mvname else cid)} {'⬆️ su' if body.move=='up' else '⬇️ giù'}")
        c.commit(); r = c.execute("SELECT * FROM categories WHERE id=?", (cid,)).fetchone(); c.close()
        _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
        return dict(r)
    _old = c.execute("SELECT name FROM categories WHERE id=?", (cid,)).fetchone()
    if not _old:
        c.close(); raise HTTPException(404, "Categoria non trovata")
    _nm = _re_cat.sub(r"\s+", " ", (body.name or "")).strip()
    if not _nm:
        c.close(); raise HTTPException(400, "Nome categoria vuoto")
    _dup = c.execute("SELECT id FROM categories WHERE id<>? AND name=?", (cid, _nm)).fetchone()
    if _dup:
        c.close(); raise HTTPException(409, "Categoria già esistente: scegli un altro nome")
    try:
        c.execute("UPDATE categories SET name=?,sort=?,hidden=? WHERE id=?", (_nm, body.sort, int(body.hidden), cid))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Categoria già esistente: scegli un altro nome")
    if _old["name"] != _nm:
        c.execute("UPDATE products SET category=? WHERE category=?", (_nm, _old["name"]))
    log_admin(c, admin["username"], "category_update", _nm)
    c.commit(); r = c.execute("SELECT * FROM categories WHERE id=?", (cid,)).fetchone(); c.close()
    _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
    return dict(r)

@app.delete("/api/categories/{cid}")
def category_delete(cid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _bust_lists()
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "products")
    c = db()
    _row = c.execute("SELECT name FROM categories WHERE id=?", (cid,)).fetchone()
    if not _row:
        c.close(); raise HTTPException(404, "Categoria non trovata")
    _name = _row["name"]
    _nprod = c.execute("SELECT COUNT(*) n FROM products WHERE category=?", (_name,)).fetchone()["n"]
    _dest = None
    if _nprod:
        _others = [n for n in _all_category_names(c) if n != _name and n != "Generale"]
        if not _others:
            c.close(); raise HTTPException(409, "È l'unica categoria con prodotti: crea prima un'altra categoria, poi elimina questa")
        _dest = _others[0]
        c.execute("UPDATE products SET category=? WHERE category=?", (_dest, _name))
    c.execute("DELETE FROM categories WHERE id=?", (cid,))
    log_admin(c, admin["username"], "category_delete", _name + ((" -> " + _dest) if _dest else ""))
    c.commit(); c.close(); _bust_lists(); _cache_bust("products_pub"); _cache_bust("products_owner")
    return {"ok": True, "moved_to": _dest, "moved": int(_nprod)}

@app.post("/api/bonus/distribute")
def bonus_distribute(body: BonusIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); require_perm(admin, "bonus")
    if body.amount_cents <= 0: raise HTTPException(400, "Importo non valido")
    c = db(); rows = c.execute("SELECT * FROM customers WHERE blocked=0").fetchall()
    targets = []
    for r in rows:
        lvl, _ = vip_level(c, r)
        if body.target == "all": targets.append(r)
        elif body.target == "silver" and lvl in ("Silver", "Gold", "Platinum"): targets.append(r)
        elif body.target == "gold" and lvl in ("Gold", "Platinum"): targets.append(r)
        elif body.target == "reseller" and ((r["vip_override"] or "") == "Reseller" or int(r["credits"] or 0) > 0): targets.append(r)
    for r in targets:
        add_balance(c, r["id"], body.amount_cents, "bonus", body.reason, None, admin["username"])
        if r["telegram_id"]: notify_telegram(r["telegram_id"], f"🎁 <b>Bonus received!</b>\\n\\nYou received <b>{eur_fmt(body.amount_cents)}</b> of balance. {esc_html(body.reason)}" if (r["lang"] or "it") == "en" else f"🎁 <b>Bonus ricevuto!</b>\\n\\nHai ricevuto <b>{eur_fmt(body.amount_cents)}</b> di saldo. {esc_html(body.reason)}")
    log_admin(c, admin["username"], "bonus_distribute", f"{body.amount_cents} x {len(targets)} ({body.target})")
    c.commit(); c.close()
    return {"recipients": len(targets)}

def _dash_empty():
    return {"users": 0, "customers": 0, "orders_pending": 0, "orders_completed": 0,
            "revenue_day": 0, "revenue_week": 0, "revenue_month": 0, "visitors": 0,
            "buyers": 0, "visit_pct": 0, "buy_pct": 0, "conversion_pct": 0, "buyers_pct": 0,
            "top_revenue": [], "top_views": [], "pending_old": 0,
            "revenue_7d": [{"day": "", "cents": 0}] * 7, "revenue_14d": [{"day": "", "cents": 0}] * 14, "orders_by_status": [], "new_customers_14d": [{"day": "", "n": 0}] * 14, "balances_total": 0,
            "products_active": 0, "products_out": 0, "subs_active": 0, "subs_expiring": 0,
            "revenue_30d": 0, "revenue_prev_30d": 0,
            "trials_req": 0, "trials_done": 0, "trials_conv": 0, "trials_done_customers": 0, "growth_ready": 0,
            "reviews_count": 0, "reviews_avg": 0,
            "referrals_valid": 0, "bonus_total": 0, "top_products": [], "sources": [], "aov_cents": 0, "version": "20261214ff", "last_backup_at": 0, "inactive_30": 0, "inactive_60": 0, "inactive_90": 0, "uptime_s": 0, "process_start": 0, "server_now": 0, "db_mode": "", "expiring": [], "inactive": [], "expiring": [], "inactive": []}

def _dash_fresh(d):
    # ec: i valori "adesso" (uptime, versione, ora server) non devono
    # mai restare congelati nella copia in cache: li ricalcoliamo a
    # ogni risposta, anche quando il resto della Dashboard e servito
    # dalla copia SWR o dall'ultima copia nota durante uno stallo.
    try:
        out = dict(d or {})
    except Exception:
        out = {}
    now = time.time()
    out["version"] = "20261214ff"
    out["process_start"] = int(_PROCESS_START)
    out["server_now"] = int(now)
    out["uptime_s"] = max(0, int(now - _PROCESS_START))
    try:
        out["db_mode"] = "Neon Postgres" if __import__("dbconn").PG_MODE else "Locale/Turso"
    except Exception:
        pass
    return out

def _dash_peek():
    _v = _swr_peek("dashboard", 20, _dashboard_load, None)
    return _dash_fresh(_v) if _v is not None else None

@app.get("/api/dashboard")
def dashboard(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_perm(require_admin(authorization, x_telegram_init_data), "stats")
    # La Dashboard risponde sempre entro pochi secondi: se il database si
    # inceppa, serve l'ultima copia nota (o zeri) invece di far aspettare.
    try:
        return _dash_fresh(_cached_swr("dashboard", 20, _dashboard_load))
    except Exception:
        return _dash_fresh(_swr_last("dashboard", _dash_empty()))

def _dashboard_load():
    try:
        return _dashboard_load_inner()
    except BaseException as _e:
        print(f"DASHBOARD LOAD FAILED: {type(_e).__name__}: {_e}", flush=True)
        return _swr_last("dashboard", _dash_empty())

def _dashboard_load_inner():
    c = db(); now = int(time.time()); day = 86400
    from datetime import datetime as _dtm
    from zoneinfo import ZoneInfo as _ZIm
    _now_it = _dtm.now(_ZIm("Europe/Rome"))
    _midnight_it = int(_dtm(_now_it.year, _now_it.month, _now_it.day, tzinfo=_ZIm("Europe/Rome")).timestamp())
    agg = c.execute("""SELECT
      (SELECT COUNT(*) FROM orders WHERE status IN ('In attesa','Nuovo','Da verificare')) orders_pending,
      (SELECT COUNT(*) FROM orders WHERE status IN ('Completato','Consegnato') AND COALESCE(payment_method,'')<>'prova') orders_completed,
      (SELECT COALESCE(SUM(total_cents),0) FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova') revenue_day,
      (SELECT COALESCE(SUM(total_cents),0) FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova') revenue_week,
      (SELECT COALESCE(SUM(total_cents),0) FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova') revenue_month,
      (SELECT COALESCE(SUM(balance_cents),0) FROM customers) balances_total,
      (SELECT COUNT(*) FROM products WHERE visible=1) products_active,
      (SELECT COUNT(*) FROM products WHERE visible=1 AND stock=0) products_out,
      (SELECT COUNT(*) FROM subscriptions WHERE status='active' AND expires_at>? AND COALESCE(plan_label,'') NOT LIKE 'Prova%') subs_active,
      (SELECT COUNT(*) FROM subscriptions WHERE status='active' AND expires_at BETWEEN ? AND ? AND COALESCE(plan_label,'') NOT LIKE 'Prova%') subs_expiring,
      (SELECT COALESCE(SUM(total_cents),0) FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova' AND COALESCE(NULLIF(completed_at,0), created_at)>=? ) rev30,
      (SELECT COALESCE(SUM(total_cents),0) FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova' AND COALESCE(NULLIF(completed_at,0), created_at)>=? AND COALESCE(NULLIF(completed_at,0), created_at)<?) rev30prev,
      (SELECT MIN(COALESCE(NULLIF(completed_at,0), created_at)) FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova') first_sale_at,
      (SELECT COUNT(*) FROM orders WHERE COALESCE(payment_method,'')='prova' AND status NOT IN ('Annullato','Rifiutato','Rimborsato')) trials_req,
      (SELECT COUNT(*) FROM orders WHERE COALESCE(payment_method,'')='prova' AND status IN ('Completato','Consegnato')) trials_done,
      (SELECT COUNT(DISTINCT customer_id) FROM orders WHERE COALESCE(payment_method,'')='prova' AND status IN ('Completato','Consegnato')) trials_done_customers,
      (SELECT COUNT(DISTINCT t.customer_id) FROM orders t WHERE COALESCE(t.payment_method,'')='prova' AND t.status IN ('Completato','Consegnato') AND EXISTS (SELECT 1 FROM orders p WHERE p.customer_id=t.customer_id AND p.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(p.payment_method,'')<>'prova' AND COALESCE(NULLIF(p.completed_at,0), p.created_at) > COALESCE(NULLIF(t.completed_at,0), t.created_at))) trials_conv,
      (SELECT COUNT(*) FROM reviews WHERE visible=1) reviews_count,
      (SELECT COALESCE(AVG(stars),0) FROM reviews WHERE visible=1) reviews_avg,
      (SELECT COUNT(*) FROM referrals WHERE bonus_paid=1) referrals_valid,
      (SELECT COALESCE(SUM(delta_cents),0) FROM balance_movements WHERE type IN ('bonus','referral')) bonus_total
    """, (_midnight_it, now - 7 * day, now - 30 * day, now, now, now + 7 * day, now - 30 * day, now - 60 * day, now - 30 * day)).fetchone()
    _canon_people = _canonical_people(c)
    from datetime import datetime as _dt2, timedelta as _td2
    from zoneinfo import ZoneInfo as _ZI2
    _today_it = _dt2.now(_ZI2("Europe/Rome")).date()
    _starts = [int(_dt2(_d.year, _d.month, _d.day, tzinfo=_ZI2("Europe/Rome")).timestamp()) for _d in (_today_it - _td2(days=k) for k in range(6, -1, -1))]
    base = _starts[-1]
    _r7rows = c.execute("SELECT COALESCE(NULLIF(completed_at,0), created_at) eff_at, total_cents FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova'", (_starts[0],)).fetchall()
    r7 = {}
    for _rr in _r7rows:
        _ts = int(_rr["eff_at"] or 0)
        for _i in range(6, -1, -1):
            if _ts >= _starts[_i]:
                r7[_i] = r7.get(_i, 0) + int(_rr["total_cents"] or 0)
                break
    _starts14 = [int(_dt2(_d.year, _d.month, _d.day, tzinfo=_ZI2("Europe/Rome")).timestamp()) for _d in (_today_it - _td2(days=k) for k in range(13, -1, -1))]
    _r14rows = c.execute("SELECT COALESCE(NULLIF(completed_at,0), created_at) eff_at, total_cents FROM orders WHERE COALESCE(NULLIF(completed_at,0), created_at)>=? AND status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova'", (_starts14[0],)).fetchall()
    r14 = {}
    for _rr in _r14rows:
        _ts = int(_rr["eff_at"] or 0)
        for _i in range(13, -1, -1):
            if _ts >= _starts14[_i]:
                r14[_i] = r14.get(_i, 0) + int(_rr["total_cents"] or 0)
                break
    _st_rows = c.execute("SELECT status, COUNT(*) n FROM orders WHERE COALESCE(payment_method,'')<>'prova' GROUP BY status").fetchall()
    _st_map = {r["status"]: int(r["n"] or 0) for r in _st_rows}
    _st_order = ["In attesa", "Da verificare", "Confermato", "In lavorazione", "Pronto", "Completato", "Consegnato", "Rifiutato", "Rimborsato", "Annullato"]
    orders_by_status = [{"status": s, "n": _st_map.get(s, 0)} for s in _st_order if _st_map.get(s, 0) > 0]
    nc14 = {}
    for _person in _canon_people:
        _ts = int(_person["created_at"] or 0)
        if _ts < _starts14[0]:
            continue
        for _i in range(13, -1, -1):
            if _ts >= _starts14[_i]:
                nc14[_i] = nc14.get(_i, 0) + 1
                break
    _net_expr = "(CASE WHEN oi.plan_label='crediti' THEN oi.price_cents ELSE oi.price_cents*oi.qty END) * 1.0 * o.total_cents / NULLIF(o.total_cents + COALESCE(o.discount_cents,0), 0)"
    top = c.execute(f"SELECT COALESCE(p.name, oi.name) name, COUNT(DISTINCT oi.order_id) q, SUM({_net_expr}) s FROM order_items oi JOIN orders o ON o.id=oi.order_id LEFT JOIN products p ON p.id=oi.product_id WHERE o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova' GROUP BY oi.product_id, COALESCE(p.name, oi.name) ORDER BY q DESC, s DESC LIMIT 5").fetchall()
    top_rev = c.execute(f"SELECT COALESCE(p.name, oi.name) name, SUM({_net_expr}) s, COUNT(DISTINCT oi.order_id) n FROM order_items oi JOIN orders o ON o.id=oi.order_id LEFT JOIN products p ON p.id=oi.product_id WHERE o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova' GROUP BY oi.product_id, COALESCE(p.name, oi.name) ORDER BY s DESC LIMIT 5").fetchall()
    expiring = c.execute("SELECT s.product_name, s.expires_at, cu.name cname FROM subscriptions s JOIN customers cu ON cu.id=s.customer_id WHERE s.status='active' AND s.expires_at>? AND s.expires_at<? AND COALESCE(s.plan_label,'') NOT LIKE 'Prova%' ORDER BY s.expires_at LIMIT 10", (now, now + 7 * day)).fetchall()
    inactive = [{"name": p["name"], "last_o": p["last_order_at"]} for p in _canon_people
                if p["buyer"] and int(p["last_order_at"] or 0) < now - 30 * day][:10]
    try:
        _people_by_tid = {p["telegram_id"]: p for p in _canon_people if p["telegram_id"]}
        _src_map = {}
        for _bu in c.execute("SELECT telegram_id, COALESCE(NULLIF(source_channel,''),'diretto') ch FROM bot_users").fetchall():
            _person = _people_by_tid.get(str(_bu["telegram_id"]))
            if not _person:
                continue
            _slot = _src_map.setdefault(_bu["ch"], {"channel": _bu["ch"], "users": 0, "buyers": 0})
            _slot["users"] += 1
            if _person["buyer"]: _slot["buyers"] += 1
        sources = sorted(_src_map.values(), key=lambda x: -x["users"])[:12]
    except Exception:
        sources = []
    users = len(_canon_people); customers = users
    buyers = sum(1 for p in _canon_people if p["buyer"])
    data = {
        "users": users, "customers": customers,
        "orders_pending": int(agg["orders_pending"] or 0),
        "orders_completed": int(agg["orders_completed"] or 0),
        "revenue_day": int(agg["revenue_day"] or 0), "revenue_week": int(agg["revenue_week"] or 0), "revenue_month": int(agg["revenue_month"] or 0),
        "visitors": users,
        "buyers": buyers,
        "visit_pct": (min(100.0, round(100 * buyers / users, 1)) if users else 0),
        "buy_pct": (min(100.0, round(100 * buyers / users, 1)) if users else 0),
        "conversion_pct": (min(100.0, round(100 * buyers / users, 1)) if users else 0),
        "buyers_pct": (min(100.0, round(100 * buyers / users, 1)) if users else 0),
        "top_revenue": [{"name": r["name"], "cents": int(round(float(r["s"] or 0))), "orders": int(r["n"] or 0)} for r in top_rev],
        "top_views": [{"name": r["name"], "views": int(r["views"] or 0), "orders": int(r["orders"] or 0)} for r in c.execute("SELECT p.name, p.views, (SELECT COUNT(DISTINCT oi.order_id) FROM order_items oi JOIN orders o ON o.id=oi.order_id WHERE oi.product_id=p.id AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova') orders FROM products p WHERE COALESCE(p.views,0)>0 ORDER BY p.views DESC LIMIT 5").fetchall()],
        "pending_old": int(c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('In attesa','Da verificare') AND created_at<?", (int(time.time()) - 86400,)).fetchone()["n"] or 0),
        "revenue_7d": [{"day": (_today_it - _td2(days=6 - i)).strftime("%d/%m"), "cents": r7.get(i, 0)} for i in range(7)],
        "revenue_14d": [{"day": (_today_it - _td2(days=13 - i)).strftime("%d/%m"), "cents": r14.get(i, 0)} for i in range(14)],
        "orders_by_status": orders_by_status,
        "new_customers_14d": [{"day": (_today_it - _td2(days=13 - i)).strftime("%d/%m"), "n": nc14.get(i, 0)} for i in range(14)],
        "balances_total": sum(int(p["balance_cents"] or 0) for p in _canon_people),
        "products_active": int(agg["products_active"] or 0),
        "products_out": int(agg["products_out"] or 0),
        "subs_active": int(agg["subs_active"] or 0),
        "subs_expiring": int(agg["subs_expiring"] or 0),
        "revenue_30d": int(agg["rev30"] or 0), "revenue_prev_30d": int(agg["rev30prev"] or 0),
        "growth_ready": 1 if (agg["first_sale_at"] and now - int(agg["first_sale_at"]) >= 60 * day) else 0,
        "aov_cents": int(round(int(agg["rev30"] or 0) / max(1, int(c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(payment_method,'')<>'prova' AND COALESCE(NULLIF(completed_at,0), created_at)>=?", (now - 30 * day,)).fetchone()["n"] or 0)))) if int(agg["rev30"] or 0) else 0,
        "version": "20261214ff", "process_start": int(_PROCESS_START), "server_now": int(time.time()), "uptime_s": int(time.time() - _PROCESS_START), "db_mode": ("Neon Postgres" if __import__("dbconn").PG_MODE else "Locale/Turso"),
        "last_backup_at": int((c.execute("SELECT COALESCE(MAX(created_at),0) m FROM backups").fetchone() or {"m": 0})["m"] or 0),
        "inactive_30": sum(1 for p in _canon_people if p["buyer"] and int(p["last_order_at"] or 0) < now - 30 * day),
        "inactive_60": sum(1 for p in _canon_people if p["buyer"] and int(p["last_order_at"] or 0) < now - 60 * day),
        "inactive_90": sum(1 for p in _canon_people if p["buyer"] and int(p["last_order_at"] or 0) < now - 90 * day),
        "trials_req": int(agg["trials_req"] or 0), "trials_done": int(agg["trials_done"] or 0), "trials_conv": int(agg["trials_conv"] or 0),
        "trials_done_customers": int(agg["trials_done_customers"] or 0),
        "reviews_count": int(agg["reviews_count"] or 0),
        "reviews_avg": float(agg["reviews_avg"] or 0),
        "referrals_valid": int(agg["referrals_valid"] or 0),
        "bonus_total": int(agg["bonus_total"] or 0),
        "top_products": [{"name": r["name"], "q": int(r["q"] or 0), "s": int(round(float(r["s"] or 0)))} for r in top],
        "sources": sources,
        "expiring": [dict(r) for r in expiring],
        "inactive": inactive,
    }
    c.close(); return data

@app.get("/api/admin/sources/users")
def admin_sources_users(channel: str = "", q: str = "", authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    # ek: chi e arrivato da ogni link (nome, @username, ID, destinazione,
    # quando, diventato cliente?). Solo proprietario: gli aiutanti vedono
    # i conteggi in Dashboard, mai la lista delle persone.
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    ch = _clean_channel(channel) if channel and channel != "diretto" else ("diretto" if channel == "diretto" else "")
    qq = str(q or "").strip().lower()[:60]
    c = db()
    try:
        _source_tables(c); c.commit()
        rows = c.execute(
            "SELECT bu.telegram_id tid, bu.username uname, bu.first_name fname, "
            "COALESCE(NULLIF(bu.source_channel,''),'diretto') ch, COALESCE(bu.source_target,'') target, "
            "COALESCE(bu.source_at,0) source_at, COALESCE(bu.last_seen,0) last_seen, "
            "COALESCE(bu.last_source_channel,'') last_ch, COALESCE(bu.last_source_target,'') last_target, COALESCE(bu.last_source_at,0) last_at, "
            "(SELECT cu.name FROM customers cu WHERE cu.telegram_id=bu.telegram_id LIMIT 1) cname, "
            "(SELECT COUNT(*) FROM customers cu JOIN orders o ON o.customer_id=cu.id WHERE cu.telegram_id=bu.telegram_id "
            "AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') "
            "AND COALESCE(o.payment_method,'')<>'prova') paid_orders "
            "FROM bot_users bu ORDER BY COALESCE(NULLIF(bu.source_at,0), bu.last_seen, 0) DESC LIMIT 500").fetchall()
        prod_names = {}
        try:
            for pr in c.execute("SELECT id, name FROM products").fetchall():
                prod_names[int(pr["id"])] = pr["name"]
        except Exception:
            pass
        touches = {}
        try:
            for tr in c.execute("SELECT telegram_id,channel,target,at,via FROM source_touches ORDER BY at DESC LIMIT 1000").fetchall():
                touches.setdefault(str(tr["telegram_id"]), []).append(dict(tr))
        except Exception:
            touches = {}
        _canon_tids = {p["telegram_id"] for p in _canonical_people(c) if p["telegram_id"]}
    finally:
        c.close()
    out = []
    for r in rows:
        if str(r["tid"]) not in _canon_tids:
            continue
        if ch and r["ch"] != ch:
            continue
        name = (r["cname"] or r["fname"] or "").strip()
        uname = (r["uname"] or "").strip()
        if qq and qq not in (name + " " + uname + " " + str(r["tid"])).lower():
            continue
        def _tlabel(target, channel):
            kind, _, pid = str(target or "").partition(":")
            pname = prod_names.get(int(pid)) if pid.isdigit() else None
            if kind == "trial": return "🎁 Prova gratuita" + ((" · " + pname) if pname else "")
            if kind == "product": return "🛍️ " + (pname or "Prodotto")
            if kind == "events": return "📅 Eventi"
            if kind == "shop": return "🛍️ Shop"
            if kind == "referral": return "🎁 Referral"
            if channel == "diretto": return "🔗 Diretto (nessun link)"
            return "🔗 Link"
        label = _tlabel(r["target"], r["ch"])
        _hist = [{"channel": h["channel"], "target": _tlabel(h["target"], h["channel"]),
                  "at": int(h["at"] or 0), "via": h["via"] or ""} for h in touches.get(str(r["tid"]), [])[:20]]
        out.append({"name": name, "username": uname, "telegram_id": str(r["tid"]),
                    "channel": r["ch"], "target": label,
                    "source_at": int(r["source_at"] or 0), "last_seen": int(r["last_seen"] or 0),
                    "last_channel": r["last_ch"] or "", "last_target": _tlabel(r["last_target"], r["last_ch"]) if r["last_ch"] else "",
                    "last_at": int(r["last_at"] or 0), "touches": _hist,
                    "buyer": int(r["paid_orders"] or 0) > 0,
                    "paid_orders": int(r["paid_orders"] or 0)})
        if len(out) >= 200:
            break
    return {"users": out, "channel": ch, "q": qq}



class SourceResetIn(BaseModel):
    telegram_id: str = ""
    mine: bool = False

@app.post("/api/admin/sources/reset")
def admin_sources_reset(body: SourceResetIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    # el: azzera provenienza (propria o di un utente) per ritestare i link.
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    tid = str(body.telegram_id or "").strip()
    c = db()
    try:
        _source_tables(c)
        if body.mine or not tid:
            own = c.execute("SELECT telegram_id FROM admins WHERE id=?", (admin["id"],)).fetchone()
            tid = str((own["telegram_id"] if own else "") or "")
            if not tid:
                raise HTTPException(400, "Il tuo account non ha un ID Telegram collegato")
        if not tid.isdigit():
            raise HTTPException(400, "ID Telegram non valido")
        c.execute("INSERT INTO bot_users(telegram_id,last_seen) VALUES(?,?) ON CONFLICT(telegram_id) DO NOTHING", (tid, int(time.time())))
        c.execute("UPDATE bot_users SET source_channel='',source_target='',source_at=0,last_source_channel='',last_source_target='',last_source_at=0,provenance_reset_at=? WHERE telegram_id=?", (int(time.time()), tid))
        c.execute("DELETE FROM source_touches WHERE telegram_id=?", (tid,))
        log_admin(c, admin["username"], "sources_reset", f"provenienza azzerata per ID {tid}" + (" (propria)" if body.mine or not str(body.telegram_id or "").strip() else ""))
        c.commit()
    finally:
        c.close()
    try: _cache_bust("dashboard")
    except Exception: pass
    return {"ok": True, "telegram_id": tid}

# el: ricerche senza risultato (domanda nascosta). Solo aggregato anonimo:
# nessuna identita, nessun ID Telegram/IP salvato; proprietario soltanto in lettura.
class SearchMissIn(BaseModel):
    q: str = ""
    kind: str = "product"
    lang: str = "it"

def _search_miss_table(c):
    c.execute("CREATE TABLE IF NOT EXISTS search_misses(kind TEXT NOT NULL, query_norm TEXT NOT NULL, query TEXT NOT NULL, lang TEXT NOT NULL DEFAULT 'it', n INTEGER NOT NULL DEFAULT 0, first_at INTEGER NOT NULL DEFAULT 0, last_at INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(kind, query_norm, lang))")

def _search_norm(q):
    import unicodedata as _ud
    s = _ud.normalize("NFKD", str(q or "").strip().lower())
    s = "".join(ch for ch in s if not _ud.combining(ch))
    return re.sub(r"\s+", " ", s).strip()[:80]

@app.post("/api/search-miss")
def search_miss(body: SearchMissIn, x_telegram_init_data: Optional[str] = Header(None)):
    q = re.sub(r"\s+", " ", str(body.q or "").strip())[:80]
    kind = body.kind if body.kind in ("product", "event") else "product"
    lang = "en" if str(body.lang or "").lower().startswith("en") else "it"
    norm = _search_norm(q)
    # Privacy/abuso: niente contatti, link o numeri lunghi nelle ricerche salvate.
    if len(norm) < 2 or "@" in q or "http" in norm or len(re.sub(r"\D", "", q)) >= 7:
        return {"ok": True, "skipped": True}
    try:
        tg = validate_init_data(x_telegram_init_data or "")
        if tg and tg.get("id"):
            c0 = db(); own = c0.execute("SELECT telegram_id FROM admins WHERE role='owner' AND active=1").fetchone(); c0.close()
            if own and str(own["telegram_id"] or "") == str(tg["id"]):
                return {"ok": True, "skipped": "owner"}
    except Exception:
        pass
    now = int(time.time()); c = db()
    try:
        _search_miss_table(c)
        c.execute("INSERT INTO search_misses(kind,query_norm,query,lang,n,first_at,last_at) VALUES(?,?,?,?,1,?,?) "
                  "ON CONFLICT(kind,query_norm,lang) DO UPDATE SET n=n+1,last_at=excluded.last_at,query=excluded.query",
                  (kind, norm, q, lang, now, now))
        # Tetto righe: la tabella resta piccola anche sotto spam.
        c.execute("DELETE FROM search_misses WHERE rowid IN (SELECT rowid FROM search_misses ORDER BY n ASC,last_at ASC LIMIT MAX(0,(SELECT COUNT(*) FROM search_misses)-500))")
        c.commit()
    finally:
        c.close()
    return {"ok": True}

@app.get("/api/admin/search-misses")
def admin_search_misses(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    try:
        _search_miss_table(c)
        rows = c.execute("SELECT kind,query,lang,n,first_at,last_at FROM search_misses ORDER BY n DESC,last_at DESC LIMIT 50").fetchall()
        total = c.execute("SELECT COALESCE(SUM(n),0) s FROM search_misses").fetchone()["s"]
    finally:
        c.close()
    return {"items": [dict(r) for r in rows], "total": int(total or 0)}

@app.delete("/api/admin/search-misses")
def admin_search_misses_clear(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    try:
        _search_miss_table(c)
        _n = c.execute("SELECT COUNT(*) n FROM search_misses").fetchone()["n"]
        c.execute("DELETE FROM search_misses")
        log_admin(c, _admin["username"], "search_misses_clear", f"{_n} ricerche senza risultato cancellate")
        c.commit()
    finally:
        c.close()
    return {"ok": True}

@app.get("/api/logs")
def logs(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    return _logs_load()  # ff: mai Log vecchio in cache dopo un'azione

def _logs_load():
    import re as _re
    c = db(); rows = c.execute("SELECT * FROM admin_logs ORDER BY id DESC LIMIT 200").fetchall()
    _cust = {}
    try:
        for _r in c.execute("SELECT cu.id, cu.name, bu.username FROM customers cu LEFT JOIN bot_users bu ON bu.telegram_id=cu.telegram_id").fetchall():
            _cust[int(_r["id"])] = (_r["name"] or "", _r["username"] or "")
    except Exception:
        pass
    _ord = {}
    try:
        for _r in c.execute("SELECT id, public_code, customer_id, customer_name, total_cents, status FROM orders").fetchall():
            _ord[int(_r["id"])] = dict(_r)
    except Exception:
        pass
    c.close()
    def _cname(cid):
        nm, un = _cust.get(int(cid), ("", ""))
        if nm and un: return f"{nm} (@{un})"
        return nm or (f"@{un}" if un else f"cliente {cid}")
    out = []
    for r in rows:
        d = dict(r); det = str(d.get("detail") or "")
        _cid = None; _oid = None
        m = _re.search(r"cliente (\d+)", det)
        if m:
            _cid = int(m.group(1)); det = det.replace(f"cliente {_cid}", _cname(_cid))
        m = _re.search(r"#(\d+)\b", det)
        if m and d.get("action") not in ("announcement", "announcement_patch", "announcement_delete", "backup_create", "backup_download", "coupon_delete", "product_photo", "product_photo_delete", "product_delete", "qa_answer", "qa_delete", "review_mod", "review_del", "daily_post_sent", "daily_post_test", "daily_post_failed", "daily_post_test_failed", "broadcast_sent", "broadcast_failed", "broadcast_cancel"):
            _oid = int(m.group(1))
            _o = _ord.get(_oid)
            if _o and _o.get("public_code"):
                det = det.replace(f"#{_oid}", f"#{_o['public_code']}")
        if _oid and _oid in _ord:
            _o = _ord[_oid]
            d["order_id"] = _oid; d["order_code"] = _o.get("public_code") or ""
            d["order_total"] = eur_fmt(int(_o.get("total_cents") or 0)); d["order_status"] = _o.get("status") or ""
            if _o.get("customer_id"): _cid = int(_o["customer_id"])
            d["order_customer"] = _o.get("customer_name") or ""
        if _cid:
            d["customer_id"] = _cid; d["customer_name"] = _cname(_cid)
        d["detail"] = det
        out.append(d)
    return {"logs": out}

def _csv_safe(v):
    _s = str(v or "")
    return "'" + _s if _s[:1] in ("=", "+", "-", "@", "\t", "\r") else _s

def _fmt_csv_dt(ts, date_only=False):
    try:
        from datetime import datetime as _dtc
        from zoneinfo import ZoneInfo as _zic
        return _dtc.fromtimestamp(int(ts or 0), _zic("Europe/Rome")).strftime("%Y-%m-%d" if date_only else "%Y-%m-%d %H:%M")
    except Exception:
        return time.strftime("%Y-%m-%d" if date_only else "%Y-%m-%d %H:%M", time.localtime(int(ts or 0)))

@app.get("/api/admin/export/orders.csv")
def export_orders_csv(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    if admin["role"] != "owner": raise HTTPException(403, "Solo il proprietario esporta")
    import csv as _csv, io as _io
    from fastapi.responses import Response as _Resp
    c = db(); rows = c.execute("SELECT o.id, o.public_code, o.created_at, o.customer_name, o.status, o.total_cents, o.discount_cents, o.payment_method, o.balance_used_cents, o.coupon_code, bu.username, cu.telegram_id FROM orders o LEFT JOIN customers cu ON cu.id=o.customer_id LEFT JOIN bot_users bu ON bu.telegram_id=cu.telegram_id ORDER BY o.id DESC").fetchall()
    log_admin(c, admin["username"], "export_download", f"ordini.csv · {len(rows)} righe"); c.commit(); c.close()
    buf = _io.StringIO(); w = _csv.writer(buf, delimiter=";")
    w.writerow(["Ordine", "Data", "Cliente", "Username", "Telegram ID", "Stato", "Totale EUR", "Sconto EUR", "Pagamento", "Saldo usato EUR", "Coupon"])
    for r in rows:
        w.writerow([r["public_code"] or r["id"], _fmt_csv_dt(r["created_at"]), _csv_safe(r["customer_name"]), _csv_safe(r["username"] or ""), r["telegram_id"] or "", r["status"], f"{(r['total_cents'] or 0)/100:.2f}", f"{(r['discount_cents'] or 0)/100:.2f}", r["payment_method"] or "", f"{(r['balance_used_cents'] or 0)/100:.2f}", _csv_safe(r["coupon_code"] or "")])
    return _Resp(content=buf.getvalue(), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": "attachment; filename=ordini.csv"})

@app.get("/api/admin/export/customers.csv")
def export_customers_csv(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    if admin["role"] != "owner": raise HTTPException(403, "Solo il proprietario esporta")
    import csv as _csv, io as _io
    from fastapi.responses import Response as _Resp
    c = db(); rows = c.execute("SELECT cu.name, bu.username, cu.telegram_id, cu.balance_cents, cu.created_at, (SELECT COUNT(*) FROM orders o WHERE o.customer_id=cu.id AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova') orders_n, (SELECT COALESCE(SUM(o.total_cents),0) FROM orders o WHERE o.customer_id=cu.id AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') AND COALESCE(o.payment_method,'')<>'prova') spent FROM customers cu LEFT JOIN bot_users bu ON bu.telegram_id=cu.telegram_id ORDER BY spent DESC").fetchall()
    log_admin(c, admin["username"], "export_download", f"clienti.csv · {len(rows)} righe"); c.commit(); c.close()
    buf = _io.StringIO(); w = _csv.writer(buf, delimiter=";")
    w.writerow(["Nome", "Username", "Telegram ID", "Cliente dal", "Ordini validi", "Speso EUR", "Saldo EUR"])
    for r in rows:
        w.writerow([_csv_safe(r["name"]), _csv_safe(r["username"] or ""), r["telegram_id"] or "", _fmt_csv_dt(r["created_at"], date_only=True), r["orders_n"], f"{(r['spent'] or 0)/100:.2f}", f"{(r['balance_cents'] or 0)/100:.2f}"])
    return _Resp(content=buf.getvalue(), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": "attachment; filename=clienti.csv"})

@app.get("/api/export.json")
def export_json(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); out = build_backup(c); log_admin(c, _admin["username"], "export_download", "export.json completo"); c.commit(); c.close(); return out

@app.get("/api/orders/by-key/{key}")
def order_by_key(key: str, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    cust, _tg = tg_customer(x_telegram_init_data)
    if not cust:
        raise HTTPException(401, "Apri il negozio da Telegram")
    c = db()
    r = c.execute("SELECT id,status,total_cents,gift_customer_id,gift_username,public_code,payment_method,COALESCE(balance_used_cents,0) balance_used_cents FROM orders WHERE client_order_id=? AND customer_id=? ORDER BY id DESC LIMIT 1", (key, cust["id"])).fetchone()
    c.close()
    if not r:
        return {"found": False}
    _od = dict(r); _od["dead"] = r["status"] in _DEAD_STATUSES
    # Risposta persa di un ordine pagato con saldo: la verita e "pagato",
    # mai "paga in assistenza" (rischio doppio pagamento).
    _due = max(0, int(r["total_cents"] or 0) - int(r["balance_used_cents"] or 0))
    _paid = str(r["payment_method"] or "") == "saldo" or (int(r["total_cents"] or 0) > 0 and _due == 0)
    return {"found": True, "order": _od, "paid": _paid, "due_cents": _due}

@app.get("/api/backups")
def list_backups(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    return _cached_swr("backups_list", 30, _backups_load)

def _backups_load():
    c = db()
    rows = c.execute("SELECT id,created_at,size_bytes FROM backups ORDER BY id DESC").fetchall()
    c.close(); return {"backups": [dict(r) for r in rows]}

_backup_running = {"on": False, "last": 0}

class ReviewIn(BaseModel):
    product_id: int; order_id: int; stars: int; text: str = ""

@app.post("/api/reviews")
def create_review(body: ReviewIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin_auth, tg = current_admin(authorization, x_telegram_init_data)
    if not tg: raise HTTPException(401, "Apri il negozio da Telegram per recensire")
    if body.stars < 1 or body.stars > 5: raise HTTPException(400, "Scegli da 1 a 5 stelle")
    def _fn():
        c = db()
        cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (str(tg.get("id")),)).fetchone()
        if not cust: raise HTTPException(404, "Cliente non trovato")
        o = c.execute("SELECT * FROM orders WHERE id=? AND (customer_id=? OR gift_customer_id=?)", (body.order_id, cust["id"], cust["id"])).fetchone()
        if not o: raise HTTPException(400, "Ordine non trovato tra i tuoi")
        if str(o["payment_method"] or "") == "prova": raise HTTPException(400, "Le prove gratuite non si recensiscono: dopo l'acquisto potrai lasciare la tua recensione")
        if o["status"] not in ("Completato", "Consegnato"): raise HTTPException(400, "Puoi recensire solo ordini completati")
        it = c.execute("SELECT * FROM order_items WHERE order_id=? AND product_id=?", (body.order_id, body.product_id)).fetchone()
        if not it: raise HTTPException(400, "Prodotto non presente in questo ordine")
        _ex = c.execute("SELECT id, visible FROM reviews WHERE order_id=? AND product_id=?", (body.order_id, body.product_id)).fetchone()
        if _ex:
            # Modifica: la moderazione resta com'era (visible e data non si toccano).
            c.execute("UPDATE reviews SET stars=?, text=?, customer_id=? WHERE id=?", (body.stars, (body.text or "")[:500], cust["id"], _ex["id"]))
            _vis = int(_ex["visible"] or 0)
        else:
            c.execute("INSERT INTO reviews(product_id,customer_id,order_id,stars,text,visible,created_at) VALUES(?,?,?,?,?,1,?)", (body.product_id, cust["id"], body.order_id, body.stars, (body.text or "")[:500], int(time.time())))
            _vis = 1
        c.commit()
        c.close()
        return {"ok": True, "visible": _vis}
    out = _db_retry(_fn)
    _bust_lists()
    return out

@app.get("/api/products/{pid}/reviews")
def product_reviews(pid: int):
    def _fn():
        c = db()
        rows = c.execute("SELECT r.stars, r.text, r.created_at, cu.name, CASE WHEN o.id IS NOT NULL AND COALESCE(o.payment_method,'')<>'prova' AND o.status IN ('Completato','Confermato','In lavorazione','Pronto','Consegnato') THEN 1 ELSE 0 END AS verified FROM reviews r LEFT JOIN customers cu ON cu.id=r.customer_id LEFT JOIN orders o ON o.id=r.order_id WHERE r.product_id=? AND r.visible=1 ORDER BY r.created_at DESC LIMIT 20", (pid,)).fetchall()
        agg = c.execute("SELECT AVG(stars) a, COUNT(*) n FROM reviews WHERE product_id=? AND visible=1", (pid,)).fetchone()
        _pr = c.execute("SELECT seed_stars, seed_count FROM products WHERE id=?", (pid,)).fetchone()
        _ss = float(_pr["seed_stars"] or 0) if _pr else 0; _sc = int(_pr["seed_count"] or 0) if _pr else 0
        _n = int(agg["n"] or 0); _tot = _sc + _n
        return {"avg": round((_ss * _sc + float(agg["a"] or 0) * _n) / _tot, 1) if _tot else 0, "count": _tot, "real_count": _n,
                "reviews": [{"stars": r["stars"], "text": r["text"] or "", "created_at": r["created_at"], "name": (r["name"] or "Cliente"), "verified": int(r["verified"] or 0)} for r in rows]}
    return _db_retry(_fn)

@app.get("/api/admin/reviews")
def admin_reviews(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    def _fn():
        c = db()
        rows = c.execute("SELECT r.*, p.name AS pname, cu.name AS cname, o.public_code, CASE WHEN COALESCE(o.payment_method,'')='prova' THEN 1 ELSE 0 END AS is_trial FROM reviews r LEFT JOIN products p ON p.id=r.product_id LEFT JOIN customers cu ON cu.id=r.customer_id LEFT JOIN orders o ON o.id=r.order_id ORDER BY r.created_at DESC LIMIT 100").fetchall()
        return {"reviews": [dict(r) for r in rows]}
    return _db_retry(_fn)

class ReviewMod(BaseModel):
    visible: bool

@app.patch("/api/admin/reviews/{rid}")
def admin_review_mod(rid: int, body: ReviewMod, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    def _fn():
        c = db()
        c.execute("UPDATE reviews SET visible=? WHERE id=?", (1 if body.visible else 0, rid))
        log_admin(c, admin["username"], "review_mod", f"recensione {rid} {'mostrata' if body.visible else 'nascosta'}")
        c.commit()
        c.close()
        return {"ok": True}
    out = _db_retry(_fn)
    _bust_lists()
    return out

@app.delete("/api/admin/reviews/{rid}")
def admin_review_del(rid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    def _fn():
        c = db()
        c.execute("DELETE FROM reviews WHERE id=?", (rid,))
        log_admin(c, admin["username"], "review_del", f"recensione {rid} eliminata")
        c.commit()
        c.close()
        return {"ok": True}
    out = _db_retry(_fn)
    _bust_lists()
    return out

@app.get("/api/admin/expiring")
def admin_expiring(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _require_perm_any(require_admin(authorization, x_telegram_init_data), ("services", "stats"))
    def _fn():
        c = db()
        now = int(time.time())
        rows = c.execute("SELECT s.id, s.product_name, s.expires_at, s.status, s.remind_at, s.plan_label, cu.name AS cname, cu.telegram_id FROM subscriptions s LEFT JOIN customers cu ON cu.id=s.customer_id WHERE s.status='active' AND s.expires_at>=? AND s.expires_at<=? ORDER BY s.expires_at", (now - 3 * 86400, now + 7 * 86400)).fetchall()
        return {"expiring": [dict(r) | {"days_left": (int(r["expires_at"]) - now) // 86400, "is_trial": str(r["plan_label"] or "").startswith("Prova")} for r in rows]}
    return _db_retry(_fn)

@app.post("/api/admin/expiring/{sid}/remind")
def admin_expiring_remind(sid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data); _require_perm_any(admin, ("services", "stats"))
    def _fn():
        c = db()
        r = c.execute("SELECT s.*, cu.telegram_id, cu.lang FROM subscriptions s LEFT JOIN customers cu ON cu.id=s.customer_id WHERE s.id=?", (sid,)).fetchone()
        if not r: raise HTTPException(404, "Servizio non trovato")
        if int(r["remind_at"] or 0) > int(time.time()) - 20 * 3600: raise HTTPException(429, "Promemoria già inviato oggi")
        c.close()
        return r
    r = _db_retry(_fn)
    if r["telegram_id"]:
        _en = (r["lang"] or "it") == "en"
        _now2 = int(time.time())
        _exp2 = int(r["expires_at"] or 0)
        _dl = max(0, (_exp2 - _now2) // 86400)
        _pname = esc_html(r["product_name"])
        _kb = None
        if PUBLIC_URL and r["product_id"]:
            _rurl = PUBLIC_URL + "/?add=" + str(r["product_id"]) + "&days=" + str(_sub_plan_days(r)) + "&plan=" + urllib.parse.quote(r["plan_label"] or "")
            _kb = {"inline_keyboard": [[{"text": "🔄 Renew" if _en else "🔄 Rinnova", "web_app": {"url": _rurl}}]]}
        if _is_trial_sub(r):
            _cb = db(); _buyer = _is_buyer(_cb, r["customer_id"]); _cb.close()
            if _exp2 <= _now2:
                _txt = (f"🎁 <b>Your free {_pname} trial has ended</b> ({fmt_date(_exp2)}).\nSubscribe from the shop to keep watching" + (": with BENVENUTO10 you get -10% on your first purchase!" if not _buyer else "!")) if _en else (f"🎁 <b>La tua prova gratuita di {_pname} è terminata</b> ({fmt_date(_exp2)}).\nAbbonati dal negozio per continuare a guardare" + (": con BENVENUTO10 hai il -10% sul primo acquisto!" if not _buyer else "!"))
            else:
                _txt = (f"🎁 <b>Your free {_pname} trial is ending soon</b> ({fmt_date(_exp2)}).\nLike it? Subscribe from the shop" + (": with BENVENUTO10 you get -10% on your first purchase!" if not _buyer else " to keep watching!")) if _en else (f"🎁 <b>La tua prova gratuita di {_pname} sta per finire</b> ({fmt_date(_exp2)}).\nTi piace? Abbonati dal negozio" + (": con BENVENUTO10 hai il -10% sul primo acquisto!" if not _buyer else " per continuare a guardare!"))
            _sent = notify_telegram(r["telegram_id"], _txt, _kb)
        elif _exp2 <= _now2:
            _sent = notify_telegram(r["telegram_id"], f"⏰ <b>Your {_pname} expired on {fmt_date(_exp2)}</b>.\nRenew now to start watching again!" if _en else f"⏰ <b>Il tuo {_pname} è scaduto il {fmt_date(_exp2)}</b>.\nRinnova ora per tornare a guardare!", _kb)
        else:
            _sent = notify_telegram(r["telegram_id"], f"⏰ <b>Your {_pname} expires in {_dl} days</b> ({fmt_date(_exp2)}).\nRenew from the shop Profile to keep your remaining days!" if _en else f"⏰ <b>Il tuo {_pname} scade tra {_dl} giorni</b> ({fmt_date(_exp2)}).\nRinnova dal Profilo nel negozio per non perdere i giorni rimasti!", _kb)
        if not _sent:
            raise HTTPException(502, "Invio non riuscito: riprova tra poco")
        _cm = db(); _cm.execute("UPDATE subscriptions SET remind_at=? WHERE id=?", (int(time.time()), sid))
        log_admin(_cm, admin["username"], "renew_remind", f"promemoria rinnovo servizio {sid}")
        _cm.commit(); _cm.close()
    return {"ok": True}

@app.post("/api/backups")
def create_backup(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    if _backup_running["on"] or time.time() - _backup_running.get("last", 0) < 30:
        return {"ok": True, "started": False, "running": True}
    _backup_running["on"] = True
    def _job():
        try:
            c = db(); bid = make_backup(c)
            log_admin(c, admin["username"], "backup_create", str(bid)); c.commit(); c.close()
            _cache_bust("backups_list")
        except BaseException:
            pass
        finally:
            _backup_running["on"] = False
            _backup_running["last"] = time.time()
    threading.Thread(target=_job, daemon=True).start()
    return {"ok": True, "started": True}

@app.get("/api/backups/{bid}")
def download_backup(bid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    _admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT payload FROM backups WHERE id=?", (bid,)).fetchone()
    if r: log_admin(c, _admin["username"], "backup_download", f"backup {bid} scaricato"); c.commit()
    c.close()
    if not r: raise HTTPException(404, "Backup non trovato")
    return JSONResponse(content=json.loads(r["payload"]))

threading.Thread(target=_after_db_ready(_warm_caches), daemon=True).start()

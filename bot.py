#!/usr/bin/env python3
"""Polling bot for Rainbow Service Shop. Secrets only from env."""
import html, json, os, re, sqlite3, threading, time
import httpx

TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
SHOP_URL = (PUBLIC_URL + "/?v=20261214it") if PUBLIC_URL else ""
DB_PATH = os.environ.get("DATABASE_PATH", os.path.join(os.path.dirname(__file__), "shop.db"))
API = f"https://api.telegram.org/bot{TOKEN}"

_http = httpx.Client(timeout=15, trust_env=False, limits=httpx.Limits(max_connections=4, max_keepalive_connections=2))

def _poll_backoff(fails):
    """Attesa tra un getUpdates fallito e il prossimo: cresce e ha un
    tetto. Su conflitto 409 (deploy: due istanze in polling) riprovare
    senza attesa genera migliaia di richieste al minuto."""
    return min(5 * (2 ** max(0, int(fails) - 1)), 60)

def _tomorrow_10am_rome_ts(now=None):
    """Domani alle 10:00 ora italiana (Europe/Rome), non ora del server."""
    import datetime as _dt
    from zoneinfo import ZoneInfo as _zi
    _now = now or _dt.datetime.now(_zi("Europe/Rome"))
    _tom = (_now + _dt.timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    return int(_tom.timestamp())

def api_call(method, payload):
    # Rispetta i limiti Telegram: su 429 aspetta il tempo indicato e riprova.
    # Timeout breve e un secondo tentativo sugli errori di rete: un tocco
    # deve muoversi subito, mai restare appeso a una richiesta persa.
    for _att in range(3):
        try:
            r = _http.post(f"{API}/{method}", json=payload, timeout=8)
            d = r.json()
            if isinstance(d, dict) and d.get("error_code") == 429:
                _wait = ((d.get("parameters") or {}).get("retry_after") or 3)
                time.sleep(min(int(_wait) + 1, 30)); continue
            return d
        except Exception:
            # dn: niente retry rete sugli invii non idempotenti (sendMessage/
            # sendPhoto): se la risposta si perde, il retry duplica.
            if _att < 2 and method not in ("sendMessage", "sendPhoto", "sendDocument"):
                time.sleep(0.4); continue
            return None
    return None

def send_document(chat_id, filename, content, caption=""):
    try:
        r = _http.post(f"{API}/sendDocument", data={"chat_id": chat_id, "caption": caption},
                       files={"document": (filename, content.encode("utf-8"), "text/csv")}, timeout=30)
        return r.json()
    except Exception:
        return None

PENDING_BROADCAST = {}
PENDING_SUPPORT = {}

_rec_tables_ready = {"v": False}
_rec_seen = {}


_DL_RE = re.compile(r"^dl_([ptes])(?:_(\d{1,9}))?(?:_(\d{1,3}))?(?:_c-([a-z0-9][a-z0-9-]{0,23}))?$")
def _parse_dl(payload):
    """Link diretto ei: dl_p_<id>[_<plan>][_c-<canale>], dl_t_<id> prova,
    dl_e eventi. Ricostruisce il payload canonico (niente input sporco)."""
    try:
        m = _DL_RE.match(str(payload or "").strip()[:64])
        if not m: return None
        kind = {"p": "product", "t": "trial", "e": "events", "s": "shop"}[m.group(1)]
        pid = int(m.group(2)) if m.group(2) else 0
        plan = int(m.group(3)) if m.group(3) else -1
        if kind in ("product", "trial") and pid <= 0: return None
        ch = re.sub(r"[^a-z0-9-]", "", (m.group(4) or "").lower())[:24].strip("-")
        canon = "dl_" + m.group(1)
        if kind not in ("events", "shop"): canon += "_" + str(pid)
        if kind == "product" and plan >= 0: canon += "_" + str(plan)
        if ch: canon += "_c-" + ch
        return {"kind": kind, "product_id": pid, "plan": plan, "channel": ch, "payload": canon}
    except Exception:
        return None


_group_identity_seen = {}

def _real_tg_user(user):
    if not user or user.get("is_bot"):
        return False
    _uname = str(user.get("username") or "").strip().lstrip("@").lower()
    if str(user.get("id") or "") in ("1087968824", "777000", "136817688"):
        return False
    if _uname == "futuresolution" or (len(_uname) > 3 and _uname.endswith("bot")):
        return False
    return bool(str(user.get("id") or "").strip().isdigit())

def _store_group_identity(user, chat_id=""):
    """fg: username/nome visti nel gruppo completano l'identita senza
    creare un utente negozio: group_identities non entra nei conteggi
    canonici; se la persona e' gia' nota, bot_users viene aggiornato."""
    if not _real_tg_user(user):
        return False
    _tid = str(user.get("id"))
    _username = str(user.get("username") or "").strip().lstrip("@") or None
    _name = " ".join(x for x in [(user.get("first_name") or "").strip(),
                                  (user.get("last_name") or "").strip()] if x) or None
    if not _username and not _name:
        return False
    try:
        c = db()
        c.execute("CREATE TABLE IF NOT EXISTS group_identities(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, chat_id TEXT, updated_at INTEGER DEFAULT 0)")
        c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER, referral_code TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS identity_history(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, field TEXT NOT NULL, old_value TEXT, new_value TEXT, changed_at INTEGER NOT NULL)")
        c.execute("INSERT INTO group_identities(telegram_id,username,first_name,chat_id,updated_at) VALUES(?,?,?,?,?) "
                  "ON CONFLICT(telegram_id) DO UPDATE SET username=COALESCE(NULLIF(excluded.username,''),group_identities.username), "
                  "first_name=COALESCE(NULLIF(excluded.first_name,''),group_identities.first_name), "
                  "chat_id=COALESCE(NULLIF(excluded.chat_id,''),group_identities.chat_id), updated_at=excluded.updated_at",
                  (_tid, _username, _name, str(chat_id or ""), int(time.time())))
        _bu = c.execute("SELECT username, first_name FROM bot_users WHERE telegram_id=?", (_tid,)).fetchone()
        if _bu:
            _now = int(time.time())
            if _username and _bu["username"] and _bu["username"] != _username:
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)",
                          (_tid, "username", _bu["username"], _username, _now))
            if _name and _bu["first_name"] and _bu["first_name"] != _name:
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)",
                          (_tid, "name", _bu["first_name"], _name, _now))
            c.execute("UPDATE bot_users SET username=COALESCE(?,username), first_name=COALESCE(?,first_name) WHERE telegram_id=?",
                      (_username, _name, _tid))
        c.commit(); c.close()
        _USERNAME_STORE_LAST_ERROR["reason"] = ""
        try:
            import app as _app_id
            _app_id._cache_bust("customers_list", "customers_list_helper", "dashboard")
        except Exception:
            pass
        return True
    except Exception as _e:
        _USERNAME_STORE_LAST_ERROR["reason"] = _store_error_reason(_e)
        try:
            c._conn.rollback()
        except Exception:
            pass
        try:
            c.close()
        except Exception:
            pass
        return False

def capture_group_identity(user, chat, fetch=True):
    """Interazione nel gruppo: se l'update non porta @username (o lo
    porta vuoto), getChatMember lo recupera dal gruppo stesso."""
    _chat = chat or {}
    if str(_chat.get("type") or "") not in ("group", "supergroup"):
        return False
    if not _real_tg_user(user):
        return False
    _chat_id = _chat.get("id")
    _tid = str(user.get("id"))
    _username = str(user.get("username") or "").strip().lstrip("@")
    _name = " ".join(x for x in [(user.get("first_name") or "").strip(),
                                  (user.get("last_name") or "").strip()] if x)
    _key = (str(_chat_id), _tid, _username.lower(), _name)
    _now = time.time()
    if _now - _group_identity_seen.get(_key, 0) < 900:
        return False
    _group_identity_seen[_key] = _now
    if len(_group_identity_seen) > 2000:
        _group_identity_seen.clear(); _group_identity_seen[_key] = _now
    _merged = dict(user)
    if fetch and not _username and TOKEN and _chat_id:
        try:
            _r = api_call("getChatMember", {"chat_id": _chat_id, "user_id": int(_tid)})
            _member_user = (((_r or {}).get("result") or {}).get("user") or {})
            if _member_user:
                for _k in ("username", "first_name", "last_name", "is_bot"):
                    if _member_user.get(_k):
                        _merged[_k] = _member_user[_k]
        except Exception:
            pass
    return _store_group_identity(_merged, _chat_id)

def _norm_chat_ref(v):
    """fj: normalizza riferimento chat in ogni formato salvato:
    -100..., @username, t.me/username, t.me/c/<id>/... -> -100<id>."""
    v = str(v or "").strip().replace(" ", "")
    if not v:
        return ""
    m = re.fullmatch(r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/c/(\d+)(?:/\d+)?/?(?:\?.*)?", v)
    if m:
        return "-100" + m.group(1)
    m = re.fullmatch(r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/([A-Za-z][A-Za-z0-9_]{3,})/?(?:\?.*)?", v)
    if m:
        return "@" + m.group(1)
    if re.fullmatch(r"-?\d+", v):
        return v
    name = v[1:] if v.startswith("@") else v
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", name):
        return "@" + name
    return ""


# fm: username recovery must never turn a stale marker into a permanent
# skip.  The helpers below are deliberately tolerant of the shapes and
# timestamps already present in production (seconds/ms/ISO/future dates,
# result.user.username and result.username), while rejecting placeholders
# and identities belonging to a different Telegram id.
_USERNAME_BACKFILL_LOCK = threading.Lock()
_USERNAME_BACKFILL_LAST = {"ok": False, "candidates": 0, "checked_calls": 0, "error": "never_run"}
_USERNAME_STORE_LAST_ERROR = {"reason": ""}

def _store_error_reason(exc):
    """fn: aggregate-safe DB error class for logs (never values)."""
    msg = str(exc or "").lower()
    name = type(exc).__name__.lower() if exc is not None else ""
    if "column" in msg and ("does not exist" in msg or "no such column" in msg or "undefinedcolumn" in msg):
        return "undefined_column"
    if "relation" in msg and "does not exist" in msg or "no such table" in msg:
        return "undefined_table"
    if "unique" in msg or "duplicate" in msg or "constraint" in msg or "integrity" in name:
        return "integrity"
    if "busy" in msg or "timeout" in msg or "timed out" in msg or "pool" in msg or "semaphore" in msg:
        return "db_busy"
    if "readback" in msg:
        return "readback_mismatch"
    return name or "unknown"
_USERNAME_PLACEHOLDERS = {"", "none", "null", "undefined", "username",
                          "non_rilevato", "nonrilevato", "sconosciuto"}

def _clean_username(v):
    v = str(v or "").strip().lstrip("@").strip()
    if v.lower() in _USERNAME_PLACEHOLDERS:
        return ""
    return v if re.fullmatch(r"[A-Za-z0-9_]{3,64}", v) else ""

def _clean_tid(v):
    v = str(v or "").strip()
    if re.fullmatch(r"\d+\.0+", v):
        v = v.split(".", 1)[0]
    return v if re.fullmatch(r"[1-9]\d*", v) else ""

def _parse_check_ts(v, now=None):
    """Epoch seconds from int/float/numeric-string/ms/us/ISO values.

    Invalid, zero and implausibly future timestamps return 0, meaning
    'not fresh': they can never make a candidate look recently checked.
    """
    now = int(time.time()) if now is None else int(now)
    try:
        if isinstance(v, (int, float)):
            ts = float(v)
        else:
            raw = str(v or "").strip()
            if not raw:
                return 0
            try:
                ts = float(raw)
            except Exception:
                import datetime as _dt
                raw2 = raw.replace("Z", "+00:00")
                dt = _dt.datetime.fromisoformat(raw2)
                if dt.tzinfo is None:
                    # Legacy naive values were written by the server; treat
                    # them as UTC rather than letting timezone ambiguity
                    # create a future/fresh marker.
                    dt = dt.replace(tzinfo=_dt.timezone.utc)
                ts = dt.timestamp()
        # Milliseconds/microseconds accidentally stored as epoch seconds
        # used to produce a huge negative age, which compared as fresh.
        while ts > now + 300 and ts > 100000000000:
            ts /= 1000.0
        ts = int(ts)
    except Exception:
        return 0
    if ts <= 0 or ts > now + 300:
        return 0
    return ts

def _tg_error_reason(resp):
    if not isinstance(resp, dict):
        return "no_response"
    desc = str(resp.get("description") or "").strip()
    if desc:
        desc = re.sub(r"\b\d{6,}\b", "#", desc)
        desc = re.sub(r"[^A-Za-z0-9_ :./-]+", "", desc).strip()
        return ("telegram_" + re.sub(r"\s+", "_", desc.lower()))[:120]
    code = resp.get("error_code")
    return f"telegram_error_{code}" if code else "telegram_error"

def _tg_identity_from_response(resp, tid, method):
    """Classify getChatMember/getChat without assuming one exact shape."""
    tid = _clean_tid(tid)
    if not isinstance(resp, dict):
        return {"outcome": "error", "username": "", "user": {}, "status": "",
                "reason": "no_response", "description": ""}
    res = resp.get("result") if isinstance(resp.get("result"), dict) else {}
    user = res.get("user") if isinstance(res.get("user"), dict) else {}
    # Variants: getChat result.username; getChatMember result.user.username;
    # defensive result.username on a member object too.
    username = _clean_username(user.get("username") or res.get("username"))
    if not user and (username or res.get("first_name") or method == "getChat"):
        user = {"id": res.get("id") or tid, "username": username,
                "first_name": res.get("first_name") or "",
                "last_name": res.get("last_name") or "",
                "is_bot": bool(res.get("is_bot"))}
    status = str(res.get("status") or "").strip().lower()
    returned_id = _clean_tid(user.get("id")) if user else ""
    if method == "getChat" and not returned_id:
        returned_id = _clean_tid(res.get("id"))
    if username and returned_id and tid and returned_id != tid:
        return {"outcome": "error", "username": "", "user": user, "status": status,
                "reason": "id_mismatch", "description": _tg_error_reason(resp)}
    if user.get("is_bot"):
        return {"outcome": "error", "username": "", "user": user, "status": status,
                "reason": "bot_identity", "description": _tg_error_reason(resp)}
    if username:
        if not user.get("id"):
            user = dict(user); user["id"] = int(tid) if tid else 0
        user = dict(user); user["username"] = username
        return {"outcome": "found", "username": username, "user": user,
                "status": status, "reason": "recovered_" + method,
                "description": ""}
    if status in ("left", "kicked"):
        return {"outcome": "not_member", "username": "", "user": user,
                "status": status, "reason": "status_" + status, "description": ""}
    if resp.get("ok") is True:
        if status in ("creator", "administrator", "member", "restricted"):
            reason = "member_no_username_field"
        elif method == "getChat":
            reason = "getchat_no_username_field"
        elif status:
            reason = "status_no_username_field"
        else:
            reason = "ok_no_username_field"
        return {"outcome": "no_username", "username": "", "user": user,
                "status": status, "reason": reason, "description": ""}
    desc = str(resp.get("description") or "").lower()
    if any(x in desc for x in ("user not found", "chat not found",
                               "member not found", "participant",
                               "not a member", "user_not_participant")):
        return {"outcome": "not_member", "username": "", "user": user,
                "status": status, "reason": "description_not_member",
                "description": _tg_error_reason(resp)}
    return {"outcome": "error", "username": "", "user": user, "status": status,
            "reason": _tg_error_reason(resp), "description": _tg_error_reason(resp)}

def _username_check_skip_reason(prev, now=None):
    """Fresh-marker reason, or '' when a real check must happen."""
    if not prev:
        return ""
    now = int(time.time()) if now is None else int(now)
    checked_at = _parse_check_ts(prev[0], now=now)
    result = str(prev[1] or "").strip().lower()
    if not checked_at:
        return ""
    age = now - checked_at
    if result in ("no_username", "not_member") and 0 <= age < 3600:
        return "skipped_stale_" + result
    if result == "error" and 0 <= age < 300:
        return "skipped_stale_error"
    # A 'found' marker for someone who is again a no-username candidate is
    # inconsistent (store failed / username cleared): never skip on it.
    return ""

def _record_username_check(tid, chat_id, result):
    try:
        c = db()
        try:
            c.execute("CREATE TABLE IF NOT EXISTS username_backfill_checks(telegram_id TEXT NOT NULL, chat_id TEXT NOT NULL, checked_at INTEGER DEFAULT 0, result TEXT DEFAULT '', PRIMARY KEY(telegram_id, chat_id))")
            c.execute("INSERT INTO username_backfill_checks(telegram_id,chat_id,checked_at,result) VALUES(?,?,?,?) "
                      "ON CONFLICT(telegram_id,chat_id) DO UPDATE SET checked_at=excluded.checked_at, result=excluded.result",
                      (str(tid), str(chat_id), int(time.time()), str(result)))
            c.commit()
            row = c.execute("SELECT result FROM username_backfill_checks WHERE telegram_id=? AND chat_id=?",
                            (str(tid), str(chat_id))).fetchone()
            return bool(row and str(row["result"] or "") == str(result))
        finally:
            c.close()
    except Exception as _e:
        _USERNAME_STORE_LAST_ERROR["reason"] = _store_error_reason(_e)
        return False

def _persist_recovered_username(tid, username, name="", chat_id=""):
    """fn: persist + readback-verify, retrying transient DB failures.

    Root cause of fm store_failed: on Neon, inserts into
    group_identities/username_backfill_checks got an automatic
    RETURNING id although those tables have no id column (fixed by the
    dbconn whitelist).  Here every attempt uses a fresh connection,
    rolls back on error, updates group_identities and any existing
    bot_users row in one transaction, commits, then reads both back;
    recovered is claimed only when the readback matches.  A group-only
    person still does not become a shop user (counts stay canonical).
    """
    tid = _clean_tid(tid); username = _clean_username(username)
    if not tid or not username:
        _USERNAME_STORE_LAST_ERROR["reason"] = "invalid_identity"
        return False
    user = {"id": int(tid), "username": username,
            "first_name": str(name or "").strip() or "Cliente", "is_bot": False}
    last_reason = ""
    for attempt in range(3):
        try:
            _store_group_identity(user, chat_id)
        except Exception as _e:
            last_reason = _store_error_reason(_e)
        c = None
        try:
            c = db()
            c.execute("CREATE TABLE IF NOT EXISTS group_identities(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, chat_id TEXT, updated_at INTEGER DEFAULT 0)")
            c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER, referral_code TEXT)")
            c.execute("CREATE TABLE IF NOT EXISTS identity_history(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, field TEXT NOT NULL, old_value TEXT, new_value TEXT, changed_at INTEGER NOT NULL)")
            _bu = c.execute("SELECT username FROM bot_users WHERE telegram_id=?", (tid,)).fetchone()
            _old_uname = _clean_username(_bu["username"]) if _bu else ""
            c.execute("INSERT INTO group_identities(telegram_id,username,first_name,chat_id,updated_at) VALUES(?,?,?,?,?) "
                      "ON CONFLICT(telegram_id) DO UPDATE SET username=excluded.username, "
                      "first_name=COALESCE(NULLIF(excluded.first_name,''),group_identities.first_name), "
                      "chat_id=COALESCE(NULLIF(excluded.chat_id,''),group_identities.chat_id), updated_at=excluded.updated_at",
                      (tid, username, user["first_name"], str(chat_id or ""), int(time.time())))
            if _bu:
                c.execute("UPDATE bot_users SET username=? WHERE telegram_id=?", (username, tid))
                if _old_uname and _old_uname != username:
                    c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)",
                              (tid, "username", _old_uname, username, int(time.time())))
            c.commit()
            grow = c.execute("SELECT username FROM group_identities WHERE telegram_id=?", (tid,)).fetchone()
            brow = c.execute("SELECT username FROM bot_users WHERE telegram_id=?", (tid,)).fetchone()
            ok = bool(grow and _clean_username(grow["username"]) == username
                      and (brow is None or _clean_username(brow["username"]) == username))
            c.close(); c = None
            if ok:
                _USERNAME_STORE_LAST_ERROR["reason"] = ""
                try:
                    import app as _app_id
                    _app_id._cache_bust("customers_list", "customers_list_helper", "dashboard")
                except Exception:
                    pass
                return True
            last_reason = "readback_mismatch"
        except Exception as _e:
            last_reason = _store_error_reason(_e)
            if c is not None:
                try:
                    c._conn.rollback()
                except Exception:
                    pass
                try:
                    c.close()
                except Exception:
                    pass
        if attempt < 2:
            time.sleep(0.35 * (attempt + 1))
    _USERNAME_STORE_LAST_ERROR["reason"] = last_reason or "unknown"
    return False

def _backfill_chats():
    """Configured JoyTV group + known chats + chats identities came from."""
    _st = settings()
    _chats = []
    def _add(v):
        v = _norm_chat_ref(v)
        if v and v not in _chats:
            _chats.append(v)
    _add(_st.get("daily_post_channel"))
    try:
        _known = json.loads(_st.get("daily_post_known_chats") or "[]")
    except Exception:
        _known = []
    for _x in _known if isinstance(_known, list) else []:
        if isinstance(_x, dict):
            _type = str(_x.get("type") or "").strip().lower()
            # Legacy known-chat rows may have no type.  A negative id or a
            # username is still a usable group/channel reference; private
            # chats are the only ones that must not be probed as groups.
            if _type in ("group", "supergroup", "channel", ""):
                _add(_x.get("id"))
                _add(_x.get("username"))
        elif isinstance(_x, (str, int)):
            _add(_x)
    try:
        _c = db()
        for _r in _c.execute("SELECT DISTINCT chat_id FROM group_identities WHERE COALESCE(chat_id,'')<>''").fetchall():
            _add(_r["chat_id"])
        _c.close()
    except Exception:
        pass
    return _chats

def backfill_group_usernames(limit=None, force=False, reason="periodic"):
    """Recover usernames for already-known people; never create users.

    fm: force (first run after deploy / Admin customers open) deletes all
    stale check markers for the candidates first, then performs real
    getChatMember/getChat calls.  Non-force runs respect only genuinely
    fresh markers (valid epoch, not future/ms/ISO-corrupted); a 'found'
    marker on a still-missing username is inconsistent and never skips.
    Every run logs candidates/checked/recovered/skipped/remaining and
    aggregate reasons, with no names, usernames or Telegram ids.
    """
    if not _USERNAME_BACKFILL_LOCK.acquire(blocking=False):
        _USERNAME_BACKFILL_LAST.update(ok=False, candidates=0, checked_calls=0, error="already_running")
        print(f"Username backfill fo (20261214it): reason={reason} skipped_run=already_running", flush=True)
        return 0
    try:
        if not TOKEN:
            _USERNAME_BACKFILL_LAST.update(ok=False, candidates=0, checked_calls=0, error="no_token")
            print(f"Username backfill fo (20261214it): reason={reason} candidates=0 checked_calls=0 recovered=0 skipped=0 remaining=0 reasons=no_token:1", flush=True)
            return 0
        _chats = _backfill_chats()
        c = db()
        c.execute("CREATE TABLE IF NOT EXISTS group_identities(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, chat_id TEXT, updated_at INTEGER DEFAULT 0)")
        c.execute("CREATE TABLE IF NOT EXISTS username_backfill_checks(telegram_id TEXT NOT NULL, chat_id TEXT NOT NULL, checked_at INTEGER DEFAULT 0, result TEXT DEFAULT '', PRIMARY KEY(telegram_id, chat_id))")
        _people = {}
        def _note(tid, username, name):
            tid = _clean_tid(tid)
            if not tid:
                return
            _p = _people.setdefault(tid, {"username": "", "name": ""})
            _u = _clean_username(username)
            if _u and not _p["username"]:
                _p["username"] = _u
            if name and not _p["name"]:
                _p["name"] = str(name).strip()
        for _q in ("SELECT telegram_id, username, first_name FROM bot_users",
                   "SELECT telegram_id, NULL AS username, name AS first_name FROM customers WHERE COALESCE(telegram_id,'')<>''",
                   "SELECT telegram_id, username, first_name FROM group_identities",
                   "SELECT telegram_id, new_value AS username, NULL AS first_name FROM identity_history WHERE field='username' ORDER BY id DESC",
                   "SELECT telegram_id, old_value AS username, NULL AS first_name FROM identity_history WHERE field='username' ORDER BY id DESC",
                   "SELECT gift_tid AS telegram_id, gift_username AS username, NULL AS first_name FROM orders WHERE COALESCE(gift_tid,'')<>'' AND COALESCE(gift_username,'')<>''",
                   "SELECT telegram_id, substr(name,2) AS username, NULL AS first_name FROM customers WHERE COALESCE(telegram_id,'')<>'' AND name LIKE '@%'"):
            try:
                for _r in c.execute(_q).fetchall():
                    _note(_r["telegram_id"], _r["username"], _r["first_name"])
            except Exception:
                pass
        _checks = {}
        try:
            for _r in c.execute("SELECT telegram_id, chat_id, checked_at, result FROM username_backfill_checks").fetchall():
                _tid0 = _clean_tid(_r["telegram_id"])
                if _tid0:
                    _checks[(_tid0, str(_r["chat_id"]))] = (_r["checked_at"], str(_r["result"] or ""))
        except Exception:
            pass
        _stored_uname = set()
        for _q in ("SELECT telegram_id FROM bot_users WHERE COALESCE(username,'')<>''",
                   "SELECT telegram_id FROM group_identities WHERE COALESCE(username,'')<>''"):
            try:
                for _r in c.execute(_q).fetchall():
                    _stored_uname.add(str(_r["telegram_id"]))
            except Exception:
                pass
        c.commit(); c.close()

        from collections import Counter as _Counter
        _reasons = _Counter()
        _found = 0
        # Local sources first: persist a valid local username where the
        # canonical list reads it, verified before counting it recovered.
        for _tid, _p in list(_people.items()):
            if _p["username"] and _tid not in _stored_uname:
                if _real_tg_user({"id": _tid, "username": _p["username"], "first_name": _p["name"]}):
                    if _persist_recovered_username(_tid, _p["username"], _p["name"], ""):
                        _found += 1; _reasons["recovered_local"] += 1
                    else:
                        _reasons["local_store_failed_" + (_USERNAME_STORE_LAST_ERROR.get("reason") or "unknown")] += 1
                        _p["username"] = ""  # fall through to Telegram checks

        _todo = []
        for _tid, _p in _people.items():
            if _p["username"]:
                continue
            if not _real_tg_user({"id": _tid, "username": "", "first_name": _p["name"]}):
                _reasons["excluded_not_real_user"] += 1
                continue
            _todo.append(_tid)
        _todo.sort()
        _candidates_all = len(_todo)
        _todo = _todo[:int(limit)] if limit else _todo[:1000]

        _cleared = 0
        if force and _todo:
            # Clear stale markers in DB and in memory before any call, so
            # this run cannot report skipped for pre-fm checks.
            try:
                c = db()
                for _tid in _todo:
                    _cur = c.execute("DELETE FROM username_backfill_checks WHERE telegram_id=?", (_tid,))
                    try: _cleared += int(_cur.rowcount or 0)
                    except Exception: pass
                c.commit(); c.close()
            except Exception:
                _reasons["marker_clear_failed"] += 1
            _checks = {k: v for k, v in _checks.items() if k[0] not in set(_todo)}
            if _cleared:
                _reasons["stale_markers_cleared"] += _cleared

        _now = int(time.time())
        _checked_calls = _attempted = _skipped_candidates = 0
        _recovered_ids = set()
        for _tid in _todo:
            _candidate_checked = False
            _candidate_skipped = False
            _done = False
            for _chat in _chats:
                if not force:
                    _skip = _username_check_skip_reason(_checks.get((_tid, str(_chat))), now=_now)
                    if _skip:
                        _reasons[_skip] += 1; _candidate_skipped = True
                        continue
                _chat_id = int(_chat) if re.fullmatch(r"-?\d+", str(_chat)) else _chat
                _candidate_checked = True; _checked_calls += 1
                try:
                    _resp = api_call("getChatMember", {"chat_id": _chat_id, "user_id": int(_tid)})
                    _parsed = _tg_identity_from_response(_resp, _tid, "getChatMember")
                except Exception as _e:
                    _parsed = {"outcome": "error", "username": "", "user": {},
                               "reason": "exception_" + type(_e).__name__.lower()}
                _outcome = _parsed["outcome"]; _reasons[_parsed["reason"]] += 1
                if _outcome == "found":
                    _u = _parsed["user"]
                    _name = " ".join(x for x in [str(_u.get("first_name") or "").strip(),
                                                  str(_u.get("last_name") or "").strip()] if x)
                    if _persist_recovered_username(_tid, _parsed["username"], _name or _people[_tid]["name"], _chat_id):
                        _found += 1; _recovered_ids.add(_tid); _done = True
                        _record_username_check(_tid, _chat, "found")
                    else:
                        _reasons["store_failed_" + (_USERNAME_STORE_LAST_ERROR.get("reason") or "unknown")] += 1
                        _record_username_check(_tid, _chat, "error")
                elif _outcome == "no_username":
                    _u = _parsed.get("user") or {}
                    if _u.get("first_name"):
                        try: _store_group_identity({"id": int(_tid), "first_name": _u.get("first_name"),
                                                     "last_name": _u.get("last_name") or ""}, _chat_id)
                        except Exception: pass
                    _record_username_check(_tid, _chat, "no_username")
                elif _outcome == "not_member":
                    _record_username_check(_tid, _chat, "not_member")
                else:
                    _record_username_check(_tid, _chat, "error")
                time.sleep(0.3)
                if _done:
                    break
            if _done:
                if _candidate_checked: _attempted += 1
                continue
            if not _chats:
                _reasons["no_known_chats"] += 1
            # getChat(id) is always the final source unless its own marker
            # is genuinely fresh in a non-force run.  No _already/found
            # marker can block it.
            _skip_gc = "" if force else _username_check_skip_reason(_checks.get((_tid, "getchat")), now=_now)
            if _skip_gc:
                _reasons[_skip_gc] += 1; _candidate_skipped = True
            else:
                _candidate_checked = True; _checked_calls += 1
                try:
                    _resp = api_call("getChat", {"chat_id": int(_tid)})
                    _parsed = _tg_identity_from_response(_resp, _tid, "getChat")
                except Exception as _e:
                    _parsed = {"outcome": "error", "username": "", "user": {},
                               "reason": "exception_" + type(_e).__name__.lower()}
                _outcome = _parsed["outcome"]; _reasons[_parsed["reason"]] += 1
                if _outcome == "found":
                    _u = _parsed["user"]
                    _name = " ".join(x for x in [str(_u.get("first_name") or "").strip(),
                                                  str(_u.get("last_name") or "").strip()] if x)
                    if _persist_recovered_username(_tid, _parsed["username"], _name or _people[_tid]["name"], ""):
                        _found += 1; _recovered_ids.add(_tid)
                        _record_username_check(_tid, "getchat", "found")
                    else:
                        _reasons["store_failed_" + (_USERNAME_STORE_LAST_ERROR.get("reason") or "unknown")] += 1
                        _record_username_check(_tid, "getchat", "error")
                elif _outcome == "no_username":
                    _record_username_check(_tid, "getchat", "no_username")
                elif _outcome == "not_member":
                    _record_username_check(_tid, "getchat", "not_member")
                else:
                    _record_username_check(_tid, "getchat", "error")
                time.sleep(0.3)
            if _candidate_checked:
                _attempted += 1
            elif _candidate_skipped:
                _skipped_candidates += 1
        _remaining = max(0, len(_todo) - len(_recovered_ids))
        _reason_txt = ",".join(f"{k}:{_reasons[k]}" for k in sorted(_reasons)) or "none"
        _USERNAME_BACKFILL_LAST.update(ok=True, candidates=len(_todo),
                                       checked_calls=_checked_calls, error="")
        print(f"Username backfill fo (20261214it): reason={reason} force={1 if force else 0} "
              f"candidates={len(_todo)} candidates_all={_candidates_all} chats={len(_chats)} "
              f"attempted={_attempted} checked_calls={_checked_calls} recovered={_found} "
              f"skipped={_skipped_candidates} remaining={_remaining} cleared_markers={_cleared} "
              f"reasons={_reason_txt}", flush=True)
        return _found
    except Exception as _e:
        _USERNAME_BACKFILL_LAST.update(ok=False, candidates=0, checked_calls=0,
                                       error=type(_e).__name__)
        print(f"Username backfill fo (20261214it): reason={reason} error={type(_e).__name__}: {str(_e)[:160]}", flush=True)
        return 0
    finally:
        _USERNAME_BACKFILL_LOCK.release()

def record_user(user, start_payload="", chat_type="private"):
    # fe: bot (GroupAnonymousBot, altri bot nel gruppo) e interazioni
    # in gruppo/canale non sono utenti del negozio: prima inquinavano
    # Utenti/provenienza. Conta solo chat privata col bot (+ mini app).
    if not user or user.get("is_bot") or str(chat_type or "private") != "private":
        return
    _uname = str(user.get("username") or "").strip().lstrip("@").lower()
    if str(user.get("id") or "") in ("1087968824", "777000", "136817688") or _uname == "futuresolution" or (len(_uname) > 3 and _uname.endswith("bot")):
        return
    # Throttle: the same user tapping around does not need a database write
    # on every tap; identity changes are still recorded (checked when the
    # throttle window passes or the visible identity differs).
    _tid0 = str(user.get("id"))
    _sig = (_tid0, user.get("username") or "", (user.get("first_name") or "") + " " + (user.get("last_name") or ""), start_payload or "")
    _prev = _rec_seen.get(_tid0)
    if _prev and _prev[0] == _sig and time.time() - _prev[1] < 300 and not start_payload:
        return
    _rec_seen[_tid0] = (_sig, time.time())
    try:
        c = db()
        if not _rec_tables_ready["v"]:
            c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER, referral_code TEXT)")
            c.execute("CREATE TABLE IF NOT EXISTS identity_history(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, field TEXT NOT NULL, old_value TEXT, new_value TEXT, changed_at INTEGER NOT NULL)")
            for _sc, _st2 in (("source_channel", "TEXT DEFAULT ''"), ("source_target", "TEXT DEFAULT ''"), ("source_at", "INTEGER DEFAULT 0"), ("last_source_channel", "TEXT DEFAULT ''"), ("last_source_target", "TEXT DEFAULT ''"), ("last_source_at", "INTEGER DEFAULT 0"), ("provenance_reset_at", "INTEGER DEFAULT 0"), ("created_at", "INTEGER DEFAULT 0")):
                try: c.execute(f"ALTER TABLE bot_users ADD COLUMN {_sc} {_st2}")
                except Exception: pass
            _rec_tables_ready["v"] = True
        tid = str(user.get("id"))
        if not user.get("username") or not user.get("first_name"):
            try:
                c.execute("CREATE TABLE IF NOT EXISTS group_identities(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, chat_id TEXT, updated_at INTEGER DEFAULT 0)")
                _gi = c.execute("SELECT username, first_name FROM group_identities WHERE telegram_id=?", (tid,)).fetchone()
                if _gi:
                    user = dict(user)
                    if not user.get("username") and _gi["username"]:
                        user["username"] = _gi["username"]
                    if not user.get("first_name") and _gi["first_name"]:
                        user["first_name"] = _gi["first_name"]
            except Exception:
                pass
        existing = c.execute("SELECT referral_code, username, first_name FROM bot_users WHERE telegram_id=?", (tid,)).fetchone()
        if existing:
            _now = int(time.time())
            _full = " ".join(x for x in [(user.get("first_name") or "").strip(), (user.get("last_name") or "").strip()] if x)
            if user.get("username") and existing["username"] and existing["username"] != user.get("username"):
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (tid, "username", existing["username"], user.get("username"), _now))
            if _full and existing["first_name"] and existing["first_name"] != _full:
                c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (tid, "name", existing["first_name"], _full, _now))
            try:
                _cu = c.execute("SELECT id, name FROM customers WHERE telegram_id=?", (tid,)).fetchone()
                if _cu and _full and _cu["name"] and _cu["name"] != _full:
                    c.execute("INSERT INTO identity_history(telegram_id,field,old_value,new_value,changed_at) VALUES(?,?,?,?,?)", (tid, "name", _cu["name"], _full, _now))
                    c.execute("UPDATE customers SET name=? WHERE id=?", (_full, _cu["id"]))
            except Exception:
                pass
        is_new = existing is None
        code = (existing["referral_code"] if existing else None) or ("r" + format(int(tid) * 7919 % 1679616, "x").rjust(4, "0") + format(int(tid) % 1296, "x").rjust(2, "0"))
        c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen,referral_code,created_at) VALUES(?,?,?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET username=COALESCE(NULLIF(excluded.username,''),bot_users.username), first_name=COALESCE(NULLIF(excluded.first_name,''),bot_users.first_name), last_seen=excluded.last_seen",
                  (tid, user.get("username"), user.get("first_name"), int(time.time()), code, int(time.time())))
        try:
            if user.get("username"):
                _full2 = " ".join(x for x in [(user.get("first_name") or "").strip(), (user.get("last_name") or "").strip()] if x)
                c.execute("UPDATE customers SET telegram_id=?, name=? WHERE (telegram_id IS NULL OR telegram_id='') AND lower(name)=lower(?)", (tid, _full2 or ("@" + user.get("username")), "@" + user.get("username")))
        except Exception:
            pass
        _dl = _parse_dl(start_payload)
        _src_ch = (_dl or {}).get("channel") or ("referral" if start_payload.startswith("ref_") else "")
        if not _src_ch:
            # ff: chat privata senza link = first-touch Diretto esplicito,
            # mai sovrascritto da un link successivo.
            try:
                c.execute("UPDATE bot_users SET source_channel='diretto',source_target='diretto',source_at=?,provenance_reset_at=0 WHERE telegram_id=? AND COALESCE(source_channel,'')=''",
                          (int(time.time()), tid))
            except Exception:
                pass
        if _src_ch:
            try:
                _tgt = (((_dl or {}).get("kind") or "referral") + (((":" + str(_dl["product_id"])) if (_dl or {}).get("product_id") else "")))
                _now_s = int(time.time())
                c.execute("CREATE TABLE IF NOT EXISTS source_touches(id INTEGER PRIMARY KEY, telegram_id TEXT NOT NULL, channel TEXT NOT NULL, target TEXT DEFAULT '', at INTEGER NOT NULL DEFAULT 0, via TEXT DEFAULT '')")
                for _col, _typ in (("last_source_channel", "TEXT DEFAULT ''"), ("last_source_target", "TEXT DEFAULT ''"), ("last_source_at", "INTEGER DEFAULT 0"), ("provenance_reset_at", "INTEGER DEFAULT 0")):
                    try: c.execute(f"ALTER TABLE bot_users ADD COLUMN {_col} {_typ}")
                    except Exception: pass
                _srow = c.execute("SELECT COALESCE(source_channel,'') sc,COALESCE(provenance_reset_at,0) reset_at FROM bot_users WHERE telegram_id=?", (tid,)).fetchone()
                if _srow and not str(_srow["sc"] or ""):
                    # fi: riga gia esistente != arrivo diretto precedente;
                    # primo link tracciato = Primo (es. gruppo-joytv).
                    c.execute("UPDATE bot_users SET source_channel=?,source_target=?,source_at=?,provenance_reset_at=0 WHERE telegram_id=? AND COALESCE(source_channel,'')=''",
                              (_src_ch, _tgt, _now_s, tid))
                c.execute("UPDATE bot_users SET last_source_channel=?,last_source_target=?,last_source_at=? WHERE telegram_id=?",
                          (_src_ch, _tgt, _now_s, tid))
                _dup = c.execute("SELECT id FROM source_touches WHERE telegram_id=? AND channel=? AND target=? AND at>? LIMIT 1",
                                 (tid, _src_ch, _tgt, _now_s - 120)).fetchone()
                if not _dup:
                    c.execute("INSERT INTO source_touches(telegram_id,channel,target,at,via) VALUES(?,?,?,?,?)",
                              (tid, _src_ch, _tgt, _now_s, "bot"))
            except Exception:
                pass
        if start_payload.startswith("ref_"):
            ref_code = start_payload[4:]
            referrer = c.execute("SELECT telegram_id FROM bot_users WHERE referral_code=?", (ref_code,)).fetchone()
            if referrer and referrer["telegram_id"] != tid:
                c.execute("CREATE TABLE IF NOT EXISTS referrals(id INTEGER PRIMARY KEY, referrer_telegram_id TEXT NOT NULL, referred_telegram_id TEXT UNIQUE NOT NULL, status TEXT NOT NULL DEFAULT 'pending', bonus_paid INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL)")
                _has_ref = c.execute("SELECT COUNT(*) n FROM referrals WHERE referred_telegram_id=?", (tid,)).fetchone()["n"]
                _has_buy = c.execute("SELECT COUNT(*) n FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? AND o.status IN ('In lavorazione','Completato') AND COALESCE(o.payment_method,'')<>'prova'", (tid,)).fetchone()["n"]
                if not _has_ref and not _has_buy:
                    c.execute("INSERT OR IGNORE INTO referrals(referrer_telegram_id,referred_telegram_id,created_at) VALUES(?,?,?)", (referrer["telegram_id"], tid, int(time.time())))
        c.commit(); c.close()
        if is_new:
            # hh: nuovo utente dal bot = Dashboard/lista/segmenti subito
            # aggiornati, senza aspettare scadenza SWR/device.
            try:
                import app as _app_bust
                _app_bust._cache_bust("customers_list", "customers_list_helper", "dashboard", "segments")
            except Exception:
                pass
    except Exception:
        pass

def customer_of(tid):
    try:
        c = db()
        r = c.execute("SELECT * FROM customers WHERE telegram_id=?", (str(tid),)).fetchone()
        c.close(); return r
    except Exception:
        return None

def vip_of(cust):
    try:
        c = db()
        st = settings()
        spent = c.execute("SELECT COALESCE(SUM(total_cents),0) s FROM orders WHERE customer_id=? AND status IN ('In lavorazione','Completato') AND COALESCE(payment_method,'')<>'prova'", (cust["id"],)).fetchone()["s"]
        c.close()
        if cust["vip_override"]: return ("Platinum" if cust["vip_override"] == "Reseller" else cust["vip_override"]), spent
        def _vi(k, d):
            try: return int(float(str(st.get(k, d)).replace(",", ".")))
            except Exception: return d
        if spent >= _vi("vip_platinum_cents", 50000): return "Platinum", spent
        if spent >= _vi("vip_gold_cents", 15000): return "Gold", spent
        if spent >= _vi("vip_silver_cents", 5000): return "Silver", spent
        return "Bronze", spent
    except Exception:
        return "Bronze", 0

def profile_text(user):
    en = lang_of(user) == "en"
    cust = customer_of(user.get("id"))
    if not cust:
        return (f"👤 <b>Your profile</b>\n\nHi {html.escape(user.get('first_name') or '')}! You have not purchased anything yet.\nOpen the catalog to get started." if en else f"👤 <b>Il tuo profilo</b>\n\nCiao {html.escape(user.get('first_name') or '')}! Non hai ancora effettuato acquisti.\nApri il catalogo per iniziare.")
    lvl, spent = vip_of(cust)
    _st = settings()
    _next = ""
    if lvl == "Bronze": _next = ("🎯 " + (f"{eur(max(0,int(_st.get('vip_silver_cents',5000))-spent), 'en')} to Silver" if en else f"Ti mancano {eur(max(0,int(_st.get('vip_silver_cents',5000))-spent))} per Silver"))
    elif lvl == "Silver": _next = ("🎯 " + (f"{eur(max(0,int(_st.get('vip_gold_cents',15000))-spent), 'en')} to Gold" if en else f"Ti mancano {eur(max(0,int(_st.get('vip_gold_cents',15000))-spent))} per Gold"))
    elif lvl == "Gold": _next = ("🎯 " + (f"{eur(max(0,int(_st.get('vip_platinum_cents',50000))-spent), 'en')} to Platinum" if en else f"Ti mancano {eur(max(0,int(_st.get('vip_platinum_cents',50000))-spent))} per Platinum"))
    _credits_line = (f"🪙 {'Reseller credits' if en else 'Crediti Reseller'}: <b>{cust['credits'] or 0}</b>\n" if (cust["credits"] or 0) > 0 else "")
    try:
        c = db()
        subs = c.execute("SELECT product_name, expires_at FROM subscriptions WHERE customer_id=? AND status='active' ORDER BY expires_at", (cust["id"],)).fetchall()
        n_orders = c.execute("SELECT COUNT(*) n FROM orders WHERE customer_id=? AND status NOT IN ('Annullato','Rimborsato') AND COALESCE(payment_method,'')<>'prova'", (cust["id"],)).fetchone()["n"]
        c.close()
    except Exception:
        subs, n_orders = [], 0
    sub_txt = "\n".join(f"📺 {html.escape(r['product_name'])} — {'expires' if en else 'scade'} {time.strftime('%d/%m/%Y', time.localtime(r['expires_at']))}" for r in subs) or ("No active services." if en else "Nessun servizio attivo.")
    if en:
        return (f"👤 <b>Your profile</b>\n\n👑 VIP level: <b>{lvl}</b>\n{_next + chr(10) if _next else ''}💰 Balance: <b>{eur(cust['balance_cents'], "en")}</b>\n{_credits_line}🛒 Total spent: {eur(spent, "en")}\n📦 Orders: {n_orders}\n\n<b>Your services:</b>\n{sub_txt}")
    return (f"👤 <b>Il tuo profilo</b>\n\n👑 Livello VIP: <b>{lvl}</b>\n{_next + chr(10) if _next else ''}💰 Saldo: <b>{eur(cust['balance_cents'])}</b>\n{_credits_line}🛒 Totale speso: {eur(spent)}\n📦 Ordini: {n_orders}\n\n<b>I tuoi servizi:</b>\n{sub_txt}")

def balance_text(user):
    en = lang_of(user) == "en"
    cust = customer_of(user.get("id"))
    if not cust: return ("👑 <b>Balance</b>\n\nBalance: <b>€0.00</b>\nYour balance grows with bonuses and referrals." if en else "👑 <b>Saldo</b>\n\nSaldo: <b>0,00€</b>\nIl saldo si accumula con bonus e referral.")
    try:
        c = db()
        moves = c.execute("SELECT * FROM balance_movements WHERE customer_id=? ORDER BY id DESC LIMIT 8", (cust["id"],)).fetchall()
        c.close()
    except Exception:
        moves = []
    lines = "\n".join(f"{'➕' if m['delta_cents']>=0 else '➖'} {eur(abs(m['delta_cents']), 'en' if en else 'it')} — {html.escape(m['reason'] or m['type'])} ({time.strftime('%d/%m', time.localtime(m['created_at']))})" for m in moves) or ("No movements." if en else "Nessun movimento.")
    st = settings()
    pt = (st.get("payment_text_en") if en and (st.get("payment_text_en") or "").strip() else st.get("payment_text")) or ""
    if en:
        return f"👑 <b>Your balance: {eur(cust['balance_cents'], "en")}</b>\n\n<b>Latest movements:</b>\n{lines}\n\n💡 Your balance grows with bonuses and referrals and can pay for orders, even partially.\n\n💳 <b>Payments:</b>\n{_fmt_html(pt)}"
    return f"👑 <b>Il tuo saldo: {eur(cust['balance_cents'])}</b>\n\n<b>Ultimi movimenti:</b>\n{lines}\n\n💡 Il saldo si accumula con bonus e referral e puoi usarlo per pagare i tuoi ordini, anche in parte.\n\n💳 <b>Pagamenti:</b>\n{_fmt_html(pt)}"

def services_text(user):
    en = lang_of(user) == "en"
    cust = customer_of(user.get("id"))
    if not cust: return ("📺 <b>My services</b>\n\nNo active services. Open the catalog to buy." if en else "📺 <b>I miei servizi</b>\n\nNessun servizio attivo. Apri il catalogo per acquistare.")
    try:
        c = db()
        subs = c.execute("SELECT * FROM subscriptions WHERE customer_id=? ORDER BY expires_at DESC", (cust["id"],)).fetchall()
        c.close()
    except Exception:
        subs = []
    if not subs: return ("📺 <b>My services</b>\n\nNo active services. Open the catalog to buy." if en else "📺 <b>I miei servizi</b>\n\nNessun servizio attivo. Apri il catalogo per acquistare.")
    now = int(time.time()); out = []
    for r in subs:
        days = max(0, (int(r["expires_at"]) - now) // 86400)
        state = ("✅ Active" if en else "✅ Attivo") if r["status"] == "active" and int(r["expires_at"]) > now else ("⏰ Expired" if en else "⏰ Scaduto")
        cred = "\n🔑 For credentials, message us in support" if en else "\n🔑 Per le credenziali scrivici in assistenza"
        out.append(f"{state} <b>{html.escape(r['product_name'])}</b>\n{'Expires' if en else 'Scadenza'}: {time.strftime('%d/%m/%Y', time.localtime(r['expires_at']))} ({days} {('day' if days == 1 else 'days') if en else ('giorno' if days == 1 else 'giorni')}){cred}")
    return ("📺 <b>My services</b>\n\n" if en else "📺 <b>I miei servizi</b>\n\n") + "\n\n".join(out) + ("\n\nTo renew, open the catalog: remaining days are kept." if en else "\n\nPer rinnovare apri il catalogo: i giorni residui vengono conservati.")

def referral_text(user):
    try:
        c = db()
        bu = c.execute("SELECT referral_code FROM bot_users WHERE telegram_id=?", (str(user.get("id")),)).fetchone()
        st = settings()
        stats = c.execute("SELECT COUNT(*) total, COALESCE(SUM(bonus_paid),0) valid FROM referrals WHERE referrer_telegram_id=?", (str(user.get("id")),)).fetchone()
        c.close()
        code = bu["referral_code"] if bu else ""
        amount = eur(int(st.get("referral_amount_cents", 100)), "en" if lang_of(user) == "en" else "it")
        if lang_of(user) == "en":
            return (f"🎁 <b>Referral program</b>\n\nInvite your friends: on their first purchase you both get <b>{amount}</b> balance!\n\n🔗 Your link:\n<code>https://t.me/RainbowServiceShopBot?start=ref_{code}</code>\n\n👥 Invited: {stats['total']} · ✅ Valid: {stats['valid']}")
        return (f"🎁 <b>Programma referral</b>\n\nInvita i tuoi amici: al loro primo acquisto ricevete <b>{amount} a testa</b> di saldo!\n\n🔗 Il tuo link:\n<code>https://t.me/RainbowServiceShopBot?start=ref_{code}</code>\n\n👥 Invitati: {stats['total']} · ✅ Validi: {stats['valid']}")
    except Exception:
        return "Programma referral non disponibile."

def segment_recipients(segment, strict=False):
    try:
        c = db(); now = int(time.time())
        import app as _app_canon
        people = [p for p in _app_canon._canonical_people(c)
                  if p["telegram_id"] and not p["blocked"]]
        if segment == "all":
            keep = people
        elif segment == "customers":
            keep = [p for p in people if p["buyer"]]
        elif segment in ("expiring", "expired"):
            by_customer = {}
            for p in people:
                for cid in p["customer_ids"]:
                    by_customer[int(cid)] = p
            found = {}
            for r in c.execute("SELECT customer_id, status, expires_at FROM subscriptions").fetchall():
                p = by_customer.get(int(r["customer_id"])) if r["customer_id"] is not None else None
                if not p:
                    continue
                if segment == "expiring" and r["status"] == "active" and now <= int(r["expires_at"] or 0) <= now + 7 * 86400:
                    found[p["key"]] = p
                if segment == "expired" and (r["status"] == "expired" or int(r["expires_at"] or 0) < now):
                    found[p["key"]] = p
            keep = list(found.values())
        elif segment == "inactive":
            keep = [p for p in people if p["buyer"] and int(p["last_order_at"] or 0) < now - 30 * 86400]
        elif segment.startswith("tag:"):
            want = segment[4:].strip().lower()
            keep = [p for p in people if any(str(t).strip().lower() == want for t in (p.get("tags") or []))]
        elif segment in ("silver", "gold"):
            st = settings()
            levels = ("Silver", "Gold", "Platinum") if segment == "silver" else ("Gold", "Platinum")
            keep = [p for p in people if _app_canon._canonical_vip_level(p, st) in levels]
        else:
            keep = []
        c.close()
        return [p["telegram_id"] for p in keep]
    except Exception:
        # strict (broadcast programmati): l'errore deve emergere cosi il
        # job riprova, invece di segnare "inviato a 0 utenti".
        if strict: raise
        return []

def recipients():
    try:
        c = db()
        import app as _app_canon
        out = [p["telegram_id"] for p in _app_canon._canonical_people(c)
               if p["telegram_id"] and not p["blocked"]]
        c.close()
        return out
    except Exception:
        return []

def users_text():
    try:
        c = db()
        _canon = _canonical_counts_bot(c)
        tot = _canon["users"]; cust = _canon["buyers"]; blocked = _canon["blocked"]
        _last_people = sorted((p for p in _canon["people"] if p["buyer"]),
                              key=lambda p: -(p["last_order_at"] or 0))[:10]
        c.close()
        lines = "\n".join(f"• {html.escape(p['name'] or '')}" + (f" (@{html.escape(p['username'])})" if p["username"] else "") for p in _last_people) or "Nessun cliente ancora."
        return (f"👥 <b>Utenti e clienti</b>\n\n🙋 Utenti (aprono la mini app): <b>{tot}</b>\n🛍️ Clienti (hanno acquistato): <b>{cust}</b>\n🚫 Bloccati: <b>{blocked}</b>\n\n<b>Ultimi clienti:</b>\n{lines}")
    except Exception:
        return "Dati utenti non disponibili in questo momento."

def export_csv(chat_id):
    try:
        import csv as _csv, io as _io
        from datetime import datetime as _dtc
        from zoneinfo import ZoneInfo as _zic
        def _safe(v):
            _s = str(v or "")
            return "'" + _s if _s[:1] in ("=", "+", "-", "@", "\t", "\r") else _s
        def _fdt(ts):
            try: return _dtc.fromtimestamp(int(ts or 0), _zic("Europe/Rome")).strftime("%Y-%m-%d %H:%M")
            except Exception: return time.strftime("%Y-%m-%d %H:%M", time.localtime(int(ts or 0)))
        c = db()
        cust = c.execute("SELECT c.id, c.name, c.telegram_id, b.username, c.blocked, COUNT(CASE WHEN o.status IN ('In lavorazione','Completato') AND COALESCE(o.payment_method,'')<>'prova' THEN o.id END) orders, COALESCE(SUM(CASE WHEN o.status IN ('In lavorazione','Completato') AND COALESCE(o.payment_method,'')<>'prova' THEN o.total_cents ELSE 0 END),0) spent FROM customers c LEFT JOIN bot_users b ON b.telegram_id=c.telegram_id LEFT JOIN orders o ON o.customer_id=c.id GROUP BY c.id ORDER BY c.id").fetchall()
        ords = c.execute("SELECT o.id, o.public_code, o.customer_name, o.total_cents, o.status, o.payment_method, o.created_at FROM orders o ORDER BY o.id").fetchall()
        c.close()
        _b1 = _io.StringIO(); _w1 = _csv.writer(_b1, delimiter=";")
        _w1.writerow(["id", "nome", "telegram_id", "username", "bloccato", "ordini", "speso_eur"])
        for r in cust: _w1.writerow([r["id"], _safe(r["name"]), r["telegram_id"] or "", _safe(r["username"] or ""), r["blocked"], r["orders"], f"{r['spent']/100:.2f}"])
        _b2 = _io.StringIO(); _w2 = _csv.writer(_b2, delimiter=";")
        _w2.writerow(["ordine", "cliente", "totale_eur", "stato", "pagamento", "data"])
        for r in ords: _w2.writerow([r["public_code"] or r["id"], _safe(r["customer_name"]), f"{r['total_cents']/100:.2f}", _canon_status_bot(r["status"]), r["payment_method"] or "", _fdt(r["created_at"])])
        send_document(chat_id, "clienti.csv", _b1.getvalue(), "📋 Lista clienti")
        send_document(chat_id, "ordini.csv", _b2.getvalue(), "📦 Lista ordini")
    except Exception:
        send(chat_id, "Esportazione non riuscita, riprova.")

def stats_alert_text():
    try:
        c = db()
        p = c.execute("SELECT COUNT(*) n FROM products WHERE visible=1").fetchone()["n"]
        o = c.execute("SELECT COUNT(*) n, COALESCE(SUM(CASE WHEN status IN ('In lavorazione','Completato') AND COALESCE(payment_method,'')<>'prova' THEN total_cents ELSE 0 END),0) s FROM orders").fetchone()
        nu = c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('In attesa','Da verificare')").fetchone()["n"]
        _canon = _canonical_counts_bot(c); cu = _canon["buyers"]; ut = _canon["users"]
        c.close()
        return f"📊 STATISTICHE\n\n🙋 Utenti: {ut}\n🛍️ Clienti: {cu}\n📦 Ordini totali: {o['n']}\n🆕 Nuovi da gestire: {nu}\n💶 Incassi confermati: {eur(o['s'])}\n🛍️ Prodotti attivi: {p}"
    except Exception:
        return "Statistiche non disponibili."

def _ocode(oid):
    try:
        c = db(); r = c.execute("SELECT public_code FROM orders WHERE id=?", (oid,)).fetchone(); c.close()
        return (r[0] if r and r[0] else str(oid))
    except Exception:
        return str(oid)

def _bot_log(actor, action, detail=""):
    try:
        c = db()
        c.execute("INSERT INTO admin_logs(actor,action,detail,created_at) VALUES(?,?,?,?)", (str(actor), action, str(detail)[:500], int(time.time())))
        c.commit(); c.close()
    except Exception:
        pass

def do_broadcast(chat_id, pending, mid=None, has_photo=False):
    # dn: testo grezzo -> fmt_to_html una sola volta (come broadcast programmato).
    try:
        import app as _app_fmt
        pending = dict(pending); pending["text"] = _app_fmt.fmt_to_html(pending.get("text", ""))
    except Exception:
        pending = dict(pending); pending["text"] = html.escape(pending.get("text", ""))
    targets = segment_recipients(pending.get("segment", "all"))
    ok = fail = 0
    _kb_bc = {"inline_keyboard": [[{"text": "🛍️ Apri il negozio", "web_app": {"url": SHOP_URL}}]]} if PUBLIC_URL else None
    for tid in targets:
        if pending.get("photo"):
            _pl = {"chat_id": tid, "photo": pending["photo"], "caption": _safe_truncate_html(pending.get("text", "")), "parse_mode": "HTML"}
            if _kb_bc: _pl["reply_markup"] = _kb_bc
            r = api_call("sendPhoto", _pl)
        else:
            r = send(tid, pending.get("text", ""), _kb_bc)
        if r and r.get("ok"): ok += 1
        else: fail += 1
        time.sleep(0.05)
    _bot_log("bot:" + str(chat_id), "broadcast_sent", f"da bot · segmento {pending.get('segment','all')} · consegnato {ok}/{len(targets)}")
    report = f"📣 <b>Broadcast completato</b>\n\n✅ Inviati: {ok}\n❌ Non recapitati: {fail}\n👥 Totale destinatari: {len(targets)}"
    if mid: edit_msg(chat_id, mid, report, welcome_keyboard("owner"), has_photo)
    else: send(chat_id, report, welcome_keyboard("owner"))

def send(chat_id, text, reply_markup=None):
    # dl: testi oltre il limite Telegram (4096) inviati a pezzi, bottoni
    # sull'ultimo: mai un messaggio muto per testo lungo.
    _chunks = _html_chunks(text)
    _res = None
    for _i, _chunk in enumerate(_chunks):
        payload = {"chat_id": chat_id, "text": _chunk, "parse_mode": "HTML"}
        if reply_markup and _i == len(_chunks) - 1: payload["reply_markup"] = reply_markup
        _res = api_call("sendMessage", payload)
    return _res

def db():
    import dbconn
    return dbconn.connect(DB_PATH)

_adm_cache = {}
def _admin_info(telegram_id):
    key = str(telegram_id); now = time.time()
    hit = _adm_cache.get(key)
    if hit and now - hit[0] < 10: return hit[1], hit[2]
    role, perms = None, []
    try:
        c = db()
        r = c.execute("SELECT role, permissions FROM admins WHERE telegram_id=? AND active=1", (key,)).fetchone()
        c.close()
        if r:
            role = r["role"]
            if role == "owner": perms = ["orders","services","customers","products","coupons","bonus","broadcast","stats"]
            else:
                import json as _json
                v = _json.loads(r["permissions"] or "[]")
                perms = v if isinstance(v, list) else []
    except Exception:
        pass
    _adm_cache[key] = (now, role, perms)
    return role, perms

def admin_perms(telegram_id):
    return _admin_info(telegram_id)[1]

def admin_role(telegram_id):
    return _admin_info(telegram_id)[0]

_st_cache = {"t": 0, "d": {}}
def settings():
    now = time.time()
    if now - _st_cache["t"] < 5: return _st_cache["d"]
    try:
        c = db()
        d = {r["key"]: r["value"] for r in c.execute("SELECT key,value FROM settings")}
        c.close(); _st_cache.update(t=now, d=d); return d
    except Exception:
        return _st_cache["d"]


# fb: gruppi/canali dove il bot e' presente/admin, rilevati da
# my_chat_member (aggiunta/promozione), channel_post e comando
# /idgruppo nel gruppo. Servono in Admin per scegliere il gruppo JoyTV
# con un tocco: i gruppi privati non hanno @username e l'ID numerico
# non e' visibile nell'app, era la causa probabile dell'invio fallito.
def record_known_chat(chat, status=""):
    try:
        _id = str((chat or {}).get("id") or "")
        _type = str((chat or {}).get("type") or "")
        if not _id or _type not in ("group", "supergroup", "channel"):
            return
        c = db()
        try:
            _row = c.execute("SELECT value FROM settings WHERE key='daily_post_known_chats'").fetchone()
            _lst = json.loads(_row["value"]) if _row and _row["value"] else []
            if not isinstance(_lst, list):
                _lst = []
        except Exception:
            _lst = []
        _was_known = any(isinstance(x, dict) and str(x.get("id")) == _id for x in _lst)
        _lst = [x for x in _lst if isinstance(x, dict) and str(x.get("id")) != _id]
        if status not in ("left", "kicked"):
            _lst.insert(0, {"id": _id, "title": str((chat or {}).get("title") or "")[:80],
                            "type": _type, "username": str((chat or {}).get("username") or ""),
                            "status": status or "", "at": int(time.time())})
        _lst = _lst[:10]
        _val = json.dumps(_lst, ensure_ascii=False)
        try:
            c.execute("INSERT INTO settings(key,value) VALUES('daily_post_known_chats',?) "
                      "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (_val,))
        except Exception:
            c.execute("UPDATE settings SET value=? WHERE key='daily_post_known_chats'", (_val,))
        if not _was_known and status not in ("left", "kicked"):
            try: c.execute("INSERT INTO admin_logs(actor,action,detail,created_at) VALUES('sistema','daily_chat_detected',?,?)", (f"gruppo rilevato dal bot: {str((chat or {}).get('title') or _id)[:80]} ({_id})", int(time.time())))
            except Exception: pass
        c.commit(); c.close()
        print(f"KNOWN CHAT {_type} {_id} status={status}", flush=True)
    except Exception as _e:
        print("KNOWN CHAT errore:", _e, flush=True)

def eur(cents, lang="it"):
    # ij (Giacomo 01/01): simbolo attaccato alla cifra, 10,00€ in
    # italiano e €10.00 in inglese, migliaia separate, segno davanti.
    try: cents = int(float(cents or 0))
    except Exception: cents = 0
    sign = "-" if cents < 0 else ""
    whole, frac = divmod(abs(cents), 100)
    if lang == "en":
        return "%s€%s.%02d" % (sign, format(whole, ","), frac)
    return "%s%s,%02d€" % (sign, format(whole, ",").replace(",", "."), frac)

def _fmt_html(txt):
    try:
        import app as _appf
        return _appf.fmt_to_html(txt or "")
    except Exception:
        return html.escape(txt or "")

def _canonical_counts_bot(c):
    # fe: stessa popolazione canonica di app.py (Dashboard/lista), staff e
    # identita di prova esclusi. Import pigro: bot e importato da app.
    import app as _app_canon
    return _app_canon._canonical_counts(c)

def _users_count(c):
    return _canonical_counts_bot(c)["users"]

def mention(user):
    name = html.escape(user.get("first_name") or "amico")
    return f'<a href="tg://user?id={user.get("id")}">{name}</a>'

def lang_of(user):
    try:
        _cu = customer_of((user or {}).get("id"))
        if _cu is not None and "lang" in _cu.keys() and _cu["lang"] in ("it", "en"):
            return _cu["lang"]
    except Exception:
        pass
    lc = ((user or {}).get("language_code") or "it").lower()
    return "en" if lc.startswith("en") else "it"

STATUS_EN = {'In attesa':'Pending','Da verificare':'To verify','In lavorazione':'Processing','Completato':'Completed','Annullato':'Cancelled','Rimborsato':'Refunded'}
_LEGACY_STATUS_BOT = {'Confermato':'In lavorazione','Pronto':'In lavorazione','Consegnato':'Completato','Rifiutato':'Annullato','Nuovo':'In attesa'}
def _canon_status_bot(v):
    v = str(v or '').strip()
    return _LEGACY_STATUS_BOT.get(v, v)


# gm: stessi valori canonici dello shop nei testi bot (FAQ/welcome).
# Settings VIP/referral + specchio coupon welcome_coupon_*.
def _eur_text(cents, lang="it"):
    try: cents = int(float(cents or 0))
    except Exception: cents = 0
    sign = "-" if cents < 0 else ""
    whole, frac = divmod(abs(cents), 100)
    if lang == "en":
        w = format(whole, ",")
        return "%s€%s" % (sign, w) if frac == 0 else "%s€%s.%02d" % (sign, w, frac)
    w = format(whole, ",").replace(",", ".")
    return "%s%s€" % (sign, w) if frac == 0 else "%s%s,%02d€" % (sign, w, frac)

def _render_business_text(text, st, lang="it"):
    if not text: return text or ""
    st = st or {}
    def _i(k, d):
        try: return int(float(st.get(k) or d))
        except Exception: return d
    amt = r"(?:€\s*)?\d+(?:[.,]\d{1,2})?\s*€?"
    out = text
    vip_it = ("Silver da %s di spesa (%d%% di sconto), Gold da %s (%d%%), Platinum da %s (%d%%)") % (
        _eur_text(_i("vip_silver_cents", 5000)), _i("vip_silver_pct", 5),
        _eur_text(_i("vip_gold_cents", 15000)), _i("vip_gold_pct", 10),
        _eur_text(_i("vip_platinum_cents", 50000)), _i("vip_platinum_pct", 15))
    vip_en = ("Silver from %s spent (%d%% off), Gold from %s (%d%%), Platinum from %s (%d%%)") % (
        _eur_text(_i("vip_silver_cents", 5000), "en"), _i("vip_silver_pct", 5),
        _eur_text(_i("vip_gold_cents", 15000), "en"), _i("vip_gold_pct", 10),
        _eur_text(_i("vip_platinum_cents", 50000), "en"), _i("vip_platinum_pct", 15))
    out = re.sub(r"Silver\s+da\s+" + amt + r"\s+di\s+spesa\s*\(\d+%\s+di\s+sconto\)\s*,\s*Gold\s+da\s+" + amt + r"\s*\(\d+%\)\s*,\s*Platinum\s+da\s+" + amt + r"\s*\(\d+%\)", vip_it, out, flags=re.I)
    out = re.sub(r"Silver\s+from\s+" + amt + r"\s+spent\s*\(\d+%\s+off\)\s*,\s*Gold\s+from\s+" + amt + r"\s*\(\d+%\)\s*,\s*Platinum\s+from\s+" + amt + r"\s*\(\d+%\)", vip_en, out, flags=re.I)
    r_it = _eur_text(_i("referral_amount_cents", 100)); r_en = _eur_text(_i("referral_amount_cents", 100), "en")
    out = re.sub(amt + r"\s+per\s+te\s+e\s+" + amt + r"\s+per\s+(?:lui|lei|il\s+tuo\s+amico)", r_it + " per te e " + r_it + " per lui", out, flags=re.I)
    out = re.sub(amt + r"\s+for\s+you\s+and\s+" + amt + r"\s+for\s+(?:them|him|her|your\s+friend)", r_en + " for you and " + r_en + " for them", out, flags=re.I)
    code = str(st.get("welcome_coupon_code") or "BENVENUTO10")
    if str(st.get("welcome_coupon_active", "1")) == "1":
        val = _eur_text(_i("welcome_coupon_value", 10), lang) if st.get("welcome_coupon_kind") == "fixed" else "%d%%" % _i("welcome_coupon_value", 10)
        out = re.sub(r"(" + re.escape(code) + r"(?:</b>)?[^.\n]{0,48}?)-?\d+(?:[.,]\d+)?\s*%",
                     lambda m: m.group(1) + val, out, flags=re.I)
        out = re.sub(r"-?\d+(?:[.,]\d+)?\s*%\s+(?:di\s+sconto\s+)?(?:sul|sullo)\s+primo\s+(?:ordine|acquisto)([^.\n]*?con\s+)" + re.escape(code),
                     lambda m: val + " sul primo ordine" + m.group(1) + code, out, flags=re.I)
    else:
        out = re.sub(r"[^.\n!]*" + re.escape(code) + r"[^.\n!]*[.!]\s*", "", out, flags=re.I)
    # ij: simbolo attaccato alla cifra anche nei testi scritti in Admin
    if lang == "en":
        out = re.sub(r"(\d{1,3}(?:\.\d{3})*),(\d{2})\s*€",
                     lambda m: "€" + m.group(1).replace(".", ",") + "." + m.group(2), out)
        out = re.sub(r"€\s?(\d{1,3}(?:\.\d{3})*),(\d{2})",
                     lambda m: "€" + m.group(1).replace(".", ",") + "." + m.group(2), out)
        out = re.sub(r"(\d+(?:[.,]\d+)?)\s€", r"€\1", out)
        out = re.sub(r"€\s(\d)", r"€\1", out)
    else:
        out = re.sub(r"(\d)\s€", r"\1€", out)
        out = re.sub(r"€\s?(\d+(?:[.,]\d+)?)", r"\1€", out)
    return out

def faq_blocks(user):
    _st = settings(); _en = lang_of(user) == "en"
    _faq = (_st.get("faq_text_en") if _en and (_st.get("faq_text_en") or "").strip() else _st.get("faq_text")) or ""
    _faq = _render_business_text(_faq, _st, "en" if _en else "it")
    out = []
    for b in _faq.split("\n\n"):
        ls = [x for x in b.strip().split("\n") if x.strip()]
        if ls: out.append((ls[0], " ".join(ls[1:])))
    return out

def welcome_keyboard(role, perms=None, lang="it", shop_url=None):
    en = lang == "en"
    rows = []
    if PUBLIC_URL:
        rows.append([{"text": "🛍️ OPEN THE SHOP" if en else "🛍️ APRI IL NEGOZIO", "web_app": {"url": shop_url or SHOP_URL}}])
    rows.append([{"text": "📦 My Orders" if en else "📦 I miei ordini", "callback_data": "orders"},
                 {"text": "📺 My Services" if en else "📺 I miei servizi", "callback_data": "services"}])
    _r3 = [{"text": "👤 My Account" if en else "👤 Il mio account", "callback_data": "account"},
           {"text": "🆘 Help" if en else "🆘 Aiuto", "callback_data": "help"}]
    rows.append(_r3)
    if PUBLIC_URL:
        rows.append([{"text": "🎁 Gifts" if en else "🎁 Regali", "web_app": {"url": PUBLIC_URL + "/?view=gifts"}},
                     {"text": "📢 Announcements" if en else "📢 Annunci", "callback_data": "annunci"}])
    if role in ("owner", "subadmin"):
        rows.append([{"text": "⚙️ Impostazioni", "callback_data": "settings"}])
    return {"inline_keyboard": rows}

def account_keyboard(lang="it"):
    en = lang == "en"
    return {"inline_keyboard": [
        [{"text": "👤 Profile" if en else "👤 Profilo", "callback_data": "profile"},
         {"text": "👑 Balance" if en else "👑 Saldo", "callback_data": "balance"}],
        [{"text": "🎁 Referral", "callback_data": "referral"},
         {"text": "🆔 My ID" if en else "🆔 Il mio ID", "callback_data": "myid"}],
        [{"text": "⬅️ Back" if en else "⬅️ Indietro", "callback_data": "welcome"}]]}

def help_keyboard(lang="it"):
    en = lang == "en"
    return {"inline_keyboard": [
        [{"text": "❓ FAQ", "callback_data": "faq"},
         {"text": "📢 Announcements" if en else "📢 Annunci", "callback_data": "annunci"}],
        [{"text": "🆘 Support" if en else "🆘 Assistenza", "callback_data": "support"}],
        [{"text": "⬅️ Back" if en else "⬅️ Indietro", "callback_data": "welcome"}]]}

def settings_keyboard(role, perms=None):
    perms = perms or []
    rows = [[{"text": "💳 Pagamenti", "callback_data": "payments"}]]
    row2 = []
    if role == "owner" or "stats" in perms: row2.append({"text": "📊 Statistiche", "callback_data": "stats"})
    if role == "owner" or "broadcast" in perms: row2.append({"text": "📣 Broadcast", "callback_data": "broadcast"})
    if row2: rows.append(row2)
    if role == "owner":
        rows.append([{"text": "👥 Utenti e clienti", "callback_data": "users"},
                     {"text": "📋 Esporta liste", "callback_data": "export"}])
    rows.append([{"text": "⬅️ Indietro", "callback_data": "welcome"}])
    return {"inline_keyboard": rows}

def welcome_caption(user):
    bal = eur((customer_of(user.get('id')) or {'balance_cents':0})['balance_cents'], lang_of(user))
    _st = settings()
    maint = ""
    try:
        _c = db(); _w = _c.execute("SELECT code,kind,value FROM coupons WHERE code='BENVENUTO10' AND active=1").fetchone(); _c.close()
        if _w:
            _wv = _eur_text(_w["value"], lang_of(user)) if _w["kind"] == "fixed" else "%d%%" % int(_w["value"])
            maint += (("\n\n🎟️ <b>%s off your first order (on streaming services)</b> with code <b>BENVENUTO10</b>" % _wv) if lang_of(user) == "en" else ("\n\n🎟️ <b>-%s sul primo ordine (sui servizi streaming)</b> con il codice <b>BENVENUTO10</b>" % _wv))
        _st = settings()
        if _st.get("promo_enabled") == "1" and int(time.time()) <= int(_st.get("promo_until") or 0):
            _pct = int(_st.get("promo_pct") or 0)
            maint += (f"\n\n🎄 <b>{html.escape(_st.get('promo_name','Promo'))} is on!</b>" + (f" <b>-{_pct}%</b> on streaming services (credits excluded)," if _pct else "") + " free bonus days on 3/6/12-month plans and free reseller credits. Open the shop!" if lang_of(user) == "en" else f"\n\n🎄 <b>{html.escape(_st.get('promo_name','Promo'))} attiva!</b>" + (f" <b>-{_pct}%</b> sui servizi streaming (crediti esclusi)," if _pct else "") + " giorni gratis sui piani 3/6/12 mesi e crediti reseller in omaggio. Apri il negozio!")
    except Exception: pass
    try:
        _role = admin_role(user.get("id"))
        if _role == "owner" or "orders" in admin_perms(user.get("id")):
            _c = db()
            _pend = _c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('In attesa','Da verificare')").fetchone()["n"]
            _exp = _c.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='active' AND expires_at>? AND expires_at<? AND COALESCE(plan_label,'') NOT LIKE 'Prova%'", (int(time.time()), int(time.time()) + 3*86400)).fetchone()["n"]
            _c.close()
            maint += f"\n\n🧑‍💼 <b>Team:</b> 📦 {_pend} ordini in attesa · ⏳ {_exp} servizi in scadenza (3gg)"
    except Exception: pass
    if _st.get("maintenance") == "1":
        maint = ("\n\n🛠 <b>Shop under maintenance</b>\n" + html.escape(_st.get("maintenance_msg") or "")) if lang_of(user) == "en" else ("\n\n🛠 <b>Negozio in manutenzione</b>\n" + html.escape(_st.get("maintenance_msg") or ""))
    if lang_of(user) == "en":
        return (
            "🌐 <b>RAINBOW SERVICE</b> 🌈\n"
            "━━━━━━━━━━━━━━━\n\n"
            f"👋 Welcome {mention(user)} ⚽ to our <b>Automated ShopBot</b> 🛍️\n\n"
            "✨ <i>The ultimate streaming experience.</i>\n"
            "✅ Premium quality, exclusive catalog.\n"
            "🛒 Order in a few taps, right from Telegram.\n"
            f"👑 <b>Your balance: {bal}</b>\n"
            "━━━━━━━━━━━━━━━\n"
            "👇 <b>Choose an option:</b>" + maint
        )
    return (
        "🌐 <b>RAINBOW SERVICE</b> 🌈\n"
        "━━━━━━━━━━━━━━━\n\n"
        f"👋 Benvenuto {mention(user)} ⚽ nel nostro <b>ShopBot Automatizzato</b> 🛍️\n\n"
        "✨ <i>Un'esperienza streaming definitiva.</i>\n"
        "✅ Qualità premium, catalogo esclusivo.\n"
        "🛒 Ordina in pochi tocchi, direttamente da Telegram.\n"
        f"👑 <b>Il tuo saldo: {bal}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        "👇 <b>Seleziona un'opzione:</b>" + maint
    )

def send_welcome(chat_id, user, shop_url=None):
    role = admin_role(user.get("id"))
    caption = welcome_caption(user)
    kb = welcome_keyboard(role, admin_perms(user.get('id')), lang_of(user), shop_url)
    if PUBLIC_URL:
        # dl: caption oltre 1024 (manutenzione/promo lunghe) troncata in
        # sicurezza e, se la foto fallisce comunque, fallback testo:
        # /start non deve mai restare muto.
        _r = api_call("sendPhoto", {"chat_id": chat_id, "photo": PUBLIC_URL + "/welcome.jpg?v=20261213e",
                               "caption": _safe_truncate_html(caption), "parse_mode": "HTML", "reply_markup": kb})
        if not (_r and _r.get("ok")):
            send(chat_id, caption, kb)
    else:
        send(chat_id, caption, kb)

def send_dl(chat_id, user, dl):
    """ej: messaggio dedicato link diretto. Prima send_welcome generico:
    per chi aveva gia avviato il bot sembrava 'non fa altro' (foto uguale,
    pulsante generico). Ora testo e pulsante dicono la destinazione."""
    en = lang_of(user) == "en"
    name = ""
    if dl.get("product_id"):
        try:
            c = db(); r = c.execute("SELECT name FROM products WHERE id=?", (dl["product_id"],)).fetchone(); c.close()
            name = (r["name"] if r else "") or ""
        except Exception:
            name = ""
    _note = ""
    if name == "JoyTV":
        _note = ("\n\n📺 JoyTV includes live channels, sport, movies and TV series. ⚠️ It does not work on iPhone/iPad (iOS) or Samsung/LG Smart TVs: on those devices choose NOWPTV for live." if en else "\n\n📺 JoyTV include canali live, sport, film e serie TV. ⚠️ Non funziona su iPhone/iPad (iOS) né su Smart TV Samsung/LG: su quei dispositivi per il live scegli NOWPTV.")
    elif name == "Emby":
        _note = ("\n\n🍿 Emby is movies and TV series only: no live channels, no live sport." if en else "\n\n🍿 Emby è solo film e serie TV: niente canali live, niente sport in diretta.")
    if dl["kind"] == "trial":
        txt = (f"🎁 <b>Free trial{(' · ' + html.escape(name)) if name else ''}</b>\nTap the button: the shop opens right on the product, then tap 🎁 Free trial." if en else f"🎁 <b>Prova gratuita{(' · ' + html.escape(name)) if name else ''}</b>\nTocca il pulsante: il negozio si apre già sul prodotto, poi tocca 🎁 Prova gratuita.")
        txt += _note
        btn = "🎁 Open the free trial" if en else "🎁 Apri la prova gratuita"
    elif dl["kind"] == "shop":
        txt = "🛍️ <b>Rainbow Service Shop</b>\nTap the button to open the shop." if en else "🛍️ <b>Rainbow Service Shop</b>\nTocca il pulsante per aprire il negozio."
        btn = "🛍️ Open the shop" if en else "🛍️ Apri lo Shop"
    elif dl["kind"] == "events":
        txt = "📅 <b>Events</b>\nTap the button to open the match calendar." if en else "📅 <b>Eventi</b>\nTocca il pulsante per aprire il calendario partite."
        btn = "📅 Open Events" if en else "📅 Apri gli Eventi"
    else:
        txt = (f"🛍️ <b>{html.escape(name) if name else 'Product'}</b>\nTap the button: the shop opens right on this product." if en else f"🛍️ <b>{html.escape(name) if name else 'Prodotto'}</b>\nTocca il pulsante: il negozio si apre già su questo prodotto.")
        txt += _note
        btn = "🛍️ Open the product" if en else "🛍️ Apri il prodotto"
    kb = None
    if PUBLIC_URL:
        url = PUBLIC_URL + "/?dl=" + dl["payload"] + ("&view=matches" if dl["kind"] == "events" else "&view=shop")
        kb = {"inline_keyboard": [[{"text": btn, "web_app": {"url": url}}],
                                  [{"text": "🛍️ Open the shop" if en else "🛍️ Apri il negozio", "web_app": {"url": SHOP_URL}}]]}
    send(chat_id, txt, kb)

def my_orders(telegram_id, lang="it"):
    try:
        c = db()
        rows = c.execute("SELECT o.id,o.public_code,o.total_cents,o.status FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? ORDER BY o.id DESC LIMIT 10", (str(telegram_id),)).fetchall()
        c.close()
        if not rows: return ("📦 You have no orders yet. Open the catalog to place your first order." if lang == "en" else "📦 Non hai ancora ordini. Apri il catalogo per fare il primo ordine.")
        return ("📦 <b>Your orders</b>\n\n" if lang == "en" else "📦 <b>I tuoi ordini</b>\n\n") + "\n".join(f"{'Order' if lang=='en' else 'Ordine'} #{r['public_code'] or r['id']}: {eur(r['total_cents'], lang)} — {html.escape(STATUS_EN.get(_canon_status_bot(r['status']), _canon_status_bot(r['status'])) if lang=='en' else _canon_status_bot(r['status']))}" for r in rows)
    except Exception:
        return "Apri il negozio per vedere i tuoi ordini."

def stats_text():
    try:
        c = db()
        p = c.execute("SELECT COUNT(*) n FROM products WHERE visible=1").fetchone()["n"]
        o = c.execute("SELECT COUNT(*) n, COALESCE(SUM(CASE WHEN status IN ('In lavorazione','Completato') AND COALESCE(payment_method,'')<>'prova' THEN total_cents ELSE 0 END),0) s FROM orders").fetchone()
        _canon = _canonical_counts_bot(c); ut = _canon["users"]; cu = _canon["buyers"]
        c.close()
        return ("📊 <b>Statistiche negozio</b>\n\n"
                f"🛍️ Prodotti attivi: {p}\n"
                f"📦 Ordini totali: {o['n']}\n"
                f"💶 Incassi (ordini confermati): {eur(o['s'])}\n"
                f"🙋 Utenti: {ut}\n🛍️ Clienti: {cu}")
    except Exception:
        return "Statistiche non disponibili in questo momento."

def payments_text(telegram_id):
    note = _fmt_html(settings().get("delivery_note") or "Scrivici in assistenza per le istruzioni di pagamento.")
    return ("💳 <b>Pagamenti</b>\n\n"
            f"{note}\n\n"
"Dopo l'ordine scrivici in assistenza per l'attivazione e le credenziali.")

def with_back(kb, target="welcome", lang="it"):
    for _row in kb["inline_keyboard"]:
        for _b in _row:
            if "Indietro" in (_b.get("text") or "") or "Back" in (_b.get("text") or ""):
                return kb
    rows = list(kb["inline_keyboard"]) + [[{"text": "⬅️ Back" if lang == "en" else "⬅️ Indietro", "callback_data": target}]]
    return {"inline_keyboard": rows}

def _safe_truncate_html(text, limit=1024):
    if len(text) <= limit: return text
    cut = text[:limit]
    # niente tag spezzati a meta
    _lt = cut.rfind("<"); _gt = cut.rfind(">")
    if _lt > _gt: cut = cut[:_lt]
    # chiudi i tag rimasti aperti
    import re as _re
    _stack = []
    for _m in _re.finditer(r"<(/?)(b|i|u|s|code|pre|a)(?:\s[^>]*)?>", cut):
        if _m.group(1):
            if _stack and _stack[-1] == _m.group(2): _stack.pop()
        else:
            _stack.append(_m.group(2))
    _close = "".join(f"</{_t}>" for _t in reversed(_stack))
    while len(cut) + len(_close) > limit:
        cut = cut[:-1]
        _lt = cut.rfind("<"); _gt = cut.rfind(">")
        if _lt > _gt: cut = cut[:_lt]
    return cut + _close

def _html_stack(s, stack):
    import re as _re
    for _m in _re.finditer(r"<(/?)(b|i|u|s|code|pre|a)(?:\s[^>]*)?>", s):
        if _m.group(1):
            if stack and stack[-1][0] == _m.group(2): stack.pop()
        else:
            stack.append((_m.group(2), _m.group(0)))
    return stack

def _html_chunks(text, limit=4000):
    """dl: spezza un testo HTML in messaggi sotto il limite Telegram
    (4096), ai confini di riga, chiudendo/riaprendo i tag a cavallo."""
    text = str(text or "")
    if len(text) <= limit: return [text]
    chunks = []; stack = []; cur = ""
    def _flush():
        nonlocal cur, stack
        if not cur: return
        _st = _html_stack(cur, list(stack))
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

def _html_split_first(text, limit=1000):
    """Prima pagina entro `limit` (caption foto) + resto con i tag
    riaperti, per continuare in messaggi sotto. (testo, '') se corto."""
    text = str(text or "")
    if len(text) <= limit: return text, ""
    _cut = text[:limit]
    _nl = _cut.rfind("\n")
    if _nl > limit // 2: _cut = _cut[:_nl]
    _lt = _cut.rfind("<"); _gt = _cut.rfind(">")
    if _lt > _gt: _cut = _cut[:_lt]
    _rest = text[len(_cut):].lstrip("\n")
    _st = _html_stack(_cut, [])
    _first = _cut + "".join(f"</{n}>" for n, _ in reversed(_st))
    if len(_first) > 1024: _first = _safe_truncate_html(_first)
    _rest = "".join(t for _, t in _st) + _rest
    return _first, _rest

def edit_msg(chat_id, message_id, text, kb=None, has_photo=False):
    # dl: testi lunghi paginati con grazia. Foto: prima pagina nella
    # caption (1024), resto in messaggi sotto con i bottoni in fondo.
    # Testo: prima pagina editata in posto (4096), resto sotto.
    # Fallback sempre: se l'edit fallisce si invia a pezzi.
    text = str(text or "")
    if has_photo:
        _first, _rest = _html_split_first(text)
        payload = {"chat_id": chat_id, "message_id": message_id, "parse_mode": "HTML", "caption": _first}
        if kb and not _rest: payload["reply_markup"] = kb
        r = api_call("editMessageCaption", payload)
        if r and r.get("ok"):
            if _rest: send(chat_id, _rest, kb)
            return True
        desc = (r or {}).get("description", "")
        if "not modified" in desc: return True
        send(chat_id, text, kb)
        return False
    _chunks = _html_chunks(text)
    payload = {"chat_id": chat_id, "message_id": message_id, "parse_mode": "HTML", "text": _chunks[0]}
    if kb and len(_chunks) == 1: payload["reply_markup"] = kb
    r = api_call("editMessageText", payload)
    if r and r.get("ok"):
        for _i, _chunk in enumerate(_chunks[1:], start=1):
            send(chat_id, _chunk, kb if _i == len(_chunks) - 1 else None)
        return True
    desc = (r or {}).get("description", "")
    if "not modified" in desc: return True
    send(chat_id, text, kb)
    return False

_flood = {}
def flood_ok(uid):
    import time as _t
    now = _t.time()
    hits = [t for t in _flood.get(uid, []) if now - t < 10]
    if len(hits) >= 25:
        _flood[uid] = hits
        return False
    hits.append(now); _flood[uid] = hits
    return True

def handle_callback(cq):
    data = cq.get("data") or ""
    user = cq.get("from") or {}
    if not flood_ok((cq.get("from") or {}).get("id")):
        api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "⏳ Troppo veloce: aspetta un attimo", "show_alert": True})
        return
    msg0 = cq.get("message") or {}
    chat = (msg0.get("chat") or {}).get("id")
    mid = msg0.get("message_id")
    has_photo = bool(msg0.get("photo"))
    role = admin_role(user.get("id"))
    # dn: per i pulsanti ordine la risposta la danno i rami ord* (Telegram
    # accetta una sola answerCallbackQuery: la seconda, con l'esito, si perdeva).
    if not data.startswith(("ordok_", "orddone_", "ordcanc_", "ordref_", "orddoneok_", "ordcancok_", "ordrefok_", "ordkeep_")):
        api_call("answerCallbackQuery", {"callback_query_id": cq.get("id")})
    if not chat: return
    if str((msg0.get("chat") or {}).get("type") or "") in ("group", "supergroup"):
        threading.Thread(target=capture_group_identity, args=(user, msg0.get("chat") or {}), daemon=True).start()
    else:
        threading.Thread(target=record_user, args=(user, "", (msg0.get("chat") or {}).get("type") or "private"), daemon=True).start()
    if data.startswith(("ordok_", "orddone_", "ordcanc_", "ordref_", "orddoneok_", "ordcancok_", "ordrefok_", "ordkeep_")):
        _oid = data.split("_", 1)[1]
        _act = data.split("_")[0]
        if not (role == "owner" or "orders" in admin_perms(user.get("id"))):
            api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "⛔ Non hai il permesso per gestire gli ordini", "show_alert": True}); return
        if _act in ("orddone", "ordcanc", "ordref"):
            _cur_st = ""
            try:
                _cc = db(); _orow = _cc.execute("SELECT status FROM orders WHERE id=?", (int(_oid),)).fetchone(); _cc.close()
                _cur_st = {"Confermato":"In lavorazione","Pronto":"In lavorazione","Consegnato":"Completato","Rifiutato":"Annullato","Nuovo":"In attesa"}.get(_orow["status"], _orow["status"]) if _orow else ""
            except Exception: pass
            if _act == "orddone" and _cur_st == "Completato":
                api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "Ordine già completato ✅", "show_alert": True}); return
            if _act in ("ordcanc", "ordref") and _cur_st in ("Annullato", "Rimborsato"):
                api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "Ordine già " + _cur_st.lower(), "show_alert": True}); return
            if _act == "orddone" and _cur_st in ("Annullato", "Rimborsato"):
                _q = "🎉 Ri-completare l'ordine #" + _ocode(_oid) + " (ora " + _cur_st.lower() + ")? Il saldo usato verrà riaddebitato, lo stock ri-prenotato e il servizio riattivato."
            elif _act == "orddone":
                _q = "🎉 Completare l'ordine #" + _ocode(_oid) + "? Il servizio verrà attivato o rinnovato per il cliente."
            elif _act == "ordref":
                _q = "↩️ Rimborsare l'ordine #" + _ocode(_oid) + "? Il servizio verrà disattivato e il saldo usato restituito al cliente."
            else:
                _q = "❌ Annullare l'ordine #" + _ocode(_oid) + "? Se il cliente ha usato il saldo, gli verrà rimborsato."
            _kbq = {"inline_keyboard": [[{"text": "✅ Sì, continua", "callback_data": _act + "ok_" + _oid}, {"text": "⬅️ No, lascia così", "callback_data": "ordkeep_" + _oid}]]}
            api_call("answerCallbackQuery", {"callback_query_id": cq.get("id")})
            edit_msg(chat, mid, (msg0.get("text") or msg0.get("caption") or "") + "\n\n" + _q, _kbq, has_photo)
            return
        if _act == "ordkeep":
            api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "Nessuna modifica"})
            _cur_st = ""
            try:
                _cc = db(); _orow = _cc.execute("SELECT status FROM orders WHERE id=?", (int(_oid),)).fetchone(); _cc.close()
                _cur_st = {"Confermato":"In lavorazione","Pronto":"In lavorazione","Consegnato":"Completato","Rifiutato":"Annullato","Nuovo":"In attesa"}.get(_orow["status"], _orow["status"]) if _orow else ""
            except Exception: pass
            if _cur_st in ("Annullato", "Rimborsato"):
                _kb0 = {"inline_keyboard": [[{"text": "🎉 Ri-completa", "callback_data": "orddone_" + _oid}]]}
            elif _cur_st == "Completato":
                _kb0 = {"inline_keyboard": [[{"text": "❌ Annulla", "callback_data": "ordcanc_" + _oid}, {"text": "↩️ Rimborsa", "callback_data": "ordref_" + _oid}]]}
            else:
                _kb0 = {"inline_keyboard": [[{"text": "✅ Presa in carico", "callback_data": "ordok_" + _oid}, {"text": "🎉 Completa", "callback_data": "orddone_" + _oid}, {"text": "❌ Annulla", "callback_data": "ordcanc_" + _oid}]]}
            try:
                import app as _app_keep
                _app_keep._register_order_bot_message(int(_oid), chat, mid, msg0.get("text") or msg0.get("caption") or "", "photo" if has_photo else "text", _cur_st)
                if not _app_keep._sync_order_bot_messages_now(int(_oid), "bot:" + str(user.get("id"))):
                    raise RuntimeError("sync")
            except Exception:
                edit_msg(chat, mid, (msg0.get("text") or msg0.get("caption") or "").split("\n\n🎉 Completare")[0].split("\n\n❌ Annullare")[0].split("\n\n↩️ Rimborsare")[0], _kb0, has_photo)
            return
        _st = {"ordok": "In lavorazione", "orddoneok": "Completato", "ordcancok": "Annullato", "ordrefok": "Rimborsato"}[_act]
        # Instant feedback: the message changes the moment the button is
        # tapped; the database work follows right behind it.
        edit_msg(chat, mid, (msg0.get("text") or msg0.get("caption") or "") + "\n\n⏳ <b>Aggiorno l'ordine…</b>", None, has_photo)
        try:
            import app as _app
            _app._register_order_bot_message(int(_oid), chat, mid, msg0.get("text") or msg0.get("caption") or "", "photo" if has_photo else "text")
            _app._db_retry(lambda: _app.apply_order_status(int(_oid), _st, "bot:" + str(user.get("id"))))
            api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": f"Ordine #{_ocode(_oid)} → {_st} ✅"})
            # gd: sincronizza TUTTI i messaggi team (questo incluso) sullo
            # stato canonico; fallback locale solo se la sync fallisce.
            if not _app._process_order_bot_syncs(order_id=int(_oid)):
                _orig = (msg0.get("text") or msg0.get("caption") or "")
                _kb2 = {"inline_keyboard": [[{"text": "📦 Apri gli ordini", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=orders"}}]]} if PUBLIC_URL else None
                edit_msg(chat, mid, _orig + f"\n\n➡️ <b>Stato aggiornato: {_st}</b>", _kb2, has_photo)
        except Exception as e:
            _det = getattr(e, "detail", None) or str(e)
            api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": "⚠️ " + str(_det)[:180], "show_alert": True})
            # dn: ripristina messaggio e pulsanti: mai un messaggio morto.
            _kb_err = {"inline_keyboard": [[{"text": "✅ Presa in carico", "callback_data": "ordok_" + _oid}, {"text": "🎉 Completa", "callback_data": "orddone_" + _oid}, {"text": "❌ Annulla", "callback_data": "ordcanc_" + _oid}]]}
            edit_msg(chat, mid, (msg0.get("text") or msg0.get("caption") or "") + "\n\n⚠️ <b>Non riuscito:</b> " + html.escape(str(_det)[:200]) + "\nRiprova con i pulsanti qui sotto.", _kb_err, has_photo)
        return
    if data == "orders":
        _en = lang_of(user) == "en"
        _rows = []
        try:
            _c = db()
            _items = _c.execute("SELECT oi.product_id, oi.duration_days, oi.plan_days, oi.plan_label, oi.name FROM order_items oi JOIN orders o ON o.id=oi.order_id JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? AND o.status IN ('Completato') AND COALESCE(o.payment_method,'')<>'prova' AND oi.product_id IS NOT NULL ORDER BY o.id DESC LIMIT 4", (str(user.get("id")),)).fetchall()
            _c.close()
            _seen = set()
            for _it in _items:
                if _it["product_id"] in _seen: continue
                _seen.add(_it["product_id"])
                _pd = 0
                try: _pd = int(_it["plan_days"] or 0)
                except Exception: _pd = 0
                from urllib.parse import quote as _qplan
                _plbl = ""
                try: _plbl = str(_it["plan_label"] or "")
                except Exception: _plbl = ""
                _url = PUBLIC_URL + "/?add=" + str(_it["product_id"]) + "&days=" + str(_pd or _it["duration_days"] or 0) + (("&plan=" + _qplan(_plbl)) if _plbl else "")
                _rows.append([{"text": ("🔁 Renew: " if _en else "🔁 Rinnova: ") + (_it["name"] or "")[:28], "web_app": {"url": _url}}])
        except Exception: pass
        _kb = {"inline_keyboard": _rows + [[{"text": "⬅️ Back" if _en else "⬅️ Indietro", "callback_data": "help"}]]} if _rows else with_back(welcome_keyboard(role, None, lang_of(user)), "welcome", lang_of(user))
        edit_msg(chat, mid, my_orders(user.get("id"), lang_of(user)), _kb, has_photo)
    elif data == "myid":
        edit_msg(chat, mid, (f"🆔 Your Telegram ID is: <code>{user.get('id')}</code>" if lang_of(user) == "en" else f"🆔 Il tuo ID Telegram è: <code>{user.get('id')}</code>"), account_keyboard(lang_of(user)), has_photo)
    elif data == "payments":
        edit_msg(chat, mid, payments_text(user.get("id")), with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
    elif data == "stats" and (role == "owner" or "stats" in admin_perms(user.get("id"))):
        edit_msg(chat, mid, stats_text(), with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
    elif data == "broadcast" and (role == "owner" or "broadcast" in admin_perms(user.get("id"))):
        kb = {"inline_keyboard": [
            [{"text": "👥 Tutti", "callback_data": "bcseg_all"}, {"text": "🛒 Clienti", "callback_data": "bcseg_customers"}],
            [{"text": "🥈 Silver+", "callback_data": "bcseg_silver"}, {"text": "🥇 Gold+", "callback_data": "bcseg_gold"}],
            [{"text": "⏳ Scadenza vicina", "callback_data": "bcseg_expiring"}, {"text": "⏰ Scaduti", "callback_data": "bcseg_expired"}],
            [{"text": "😴 Inattivi 30gg", "callback_data": "bcseg_inactive"}],
            [{"text": "❌ Annulla", "callback_data": "broadcast_cancel"}]]}
        edit_msg(chat, mid, "📣 <b>Nuovo broadcast</b>\n\nA chi vuoi inviarlo?", kb, has_photo)
    elif data.startswith("bcseg_") and (role == "owner" or "broadcast" in admin_perms(user.get("id"))):
        segment = data[6:]
        PENDING_BROADCAST[chat] = {"step": "await_content", "segment": segment, "mid": mid, "photo": has_photo, "at": int(time.time())}
        edit_msg(chat, mid, f"📣 Destinatari: <b>{len(segment_recipients(segment))}</b>\n\nInvia ora il messaggio: testo, oppure foto con didascalia.\n\nScrivi /annulla per annullare.", {"inline_keyboard": [[{"text": "❌ Annulla", "callback_data": "broadcast_cancel"}]]}, has_photo)
    elif data == "broadcast_confirm" and (role == "owner" or "broadcast" in admin_perms(user.get("id"))):
        pending = PENDING_BROADCAST.pop(chat, None)
        if pending and pending.get("step") == "await_confirm":
            edit_msg(chat, mid, "⏳ Invio in corso…", None, has_photo)
            do_broadcast(chat, pending, mid, has_photo)
        else:
            edit_msg(chat, mid, "⌛ <b>Broadcast scaduto</b>\n\nL'anteprima non è più valida (riavvio o troppo tempo): ricrea il broadcast da Impostazioni.", welcome_keyboard(role), has_photo)
    elif data in ("broadcast_sched_1h", "broadcast_sched_tom") and (role == "owner" or "broadcast" in admin_perms(user.get("id"))):
        pending = PENDING_BROADCAST.pop(chat, None)
        if pending and pending.get("step") == "await_confirm":
            now = int(time.time())
            if data == "broadcast_sched_1h": send_at = now + 3600
            else:
                send_at = _tomorrow_10am_rome_ts()
            try:
                c = db(); _cur = c.execute("INSERT INTO scheduled_broadcasts(text,photo,segment,send_at,created_by,created_at) VALUES(?,?,?,?,?,?)", (pending.get("text", ""), pending.get("photo", "") or "", pending.get("segment", "all"), send_at, str(user.get("id")), now))
                try: c.execute("INSERT INTO admin_logs(actor,action,detail,created_at) VALUES(?,?,?,?)", ("bot:" + str(user.get("id")), "broadcast", f"broadcast {_cur.lastrowid} da bot · segmento {pending.get('segment','all')} · programmato {send_at}", now))
                except Exception: pass
                c.commit(); c.close()
                try:
                    import app as _app_bc; _app_bc._broadcast_wake.set()
                except Exception: pass
                import datetime as _dtw
                from zoneinfo import ZoneInfo as _ziw
                when = _dtw.datetime.fromtimestamp(send_at, _ziw("Europe/Rome")).strftime("%d/%m %H:%M")
                edit_msg(chat, mid, f"🕐 <b>Broadcast programmato</b>\n\nVerrà inviato il {when} a {len(segment_recipients(pending.get('segment', 'all')))} utenti.\n\nTi avviserò quando parte.", with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
            except Exception as e:
                edit_msg(chat, mid, "Errore nella programmazione: " + str(e), with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
    elif data == "broadcast_cancel" and (role == "owner" or "broadcast" in admin_perms(user.get("id"))):
        PENDING_BROADCAST.pop(chat, None)
        edit_msg(chat, mid, "❌ Broadcast annullato.", welcome_keyboard(role), has_photo)
    elif data == "users" and role == "owner" and (msg0.get("chat") or {}).get("type") == "private":
        edit_msg(chat, mid, users_text(), with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
    elif data == "export" and role == "owner" and (msg0.get("chat") or {}).get("type") == "private":
        edit_msg(chat, mid, "📋 <b>Esportazione in corso…</b>\n\nTi invio qui sotto i file con clienti e ordini.", with_back(settings_keyboard(role, admin_perms(user.get("id"))), "settings"), has_photo)
        export_csv(chat)
    elif data == "settings" and role in ("owner", "subadmin"):
        edit_msg(chat, mid, "⚙️ <b>Impostazioni</b>\n\nScegli cosa vuoi gestire:", settings_keyboard(role, admin_perms(user.get("id"))), has_photo)
    elif data == "account":
        _en = lang_of(user) == "en"
        edit_msg(chat, mid, ("👤 <b>My Account</b>\n\nProfile, balance, referral and your Telegram ID." if _en else "👤 <b>Il mio account</b>\n\nProfilo, saldo, referral e il tuo ID Telegram."), account_keyboard(lang_of(user)), has_photo)
    elif data == "help":
        _en = lang_of(user) == "en"
        edit_msg(chat, mid, ("🆘 <b>Help</b>\n\nFrequently asked questions, announcements and support." if _en else "🆘 <b>Aiuto</b>\n\nDomande frequenti, annunci e assistenza."), help_keyboard(lang_of(user)), has_photo)
    elif data == "welcome":
        edit_msg(chat, mid, welcome_caption(user), welcome_keyboard(role, admin_perms(user.get("id")), lang_of(user)), has_photo)
    elif data == "profile":
        edit_msg(chat, mid, profile_text(user), account_keyboard(lang_of(user)), has_photo)
    elif data == "balance":
        edit_msg(chat, mid, balance_text(user), account_keyboard(lang_of(user)), has_photo)
    elif data == "services":
        _en = lang_of(user) == "en"; _rows = []
        try:
            _cust = customer_of(user.get("id"))
            if _cust and PUBLIC_URL:
                _c = db(); _subs = _c.execute("SELECT product_id, product_name, started_at, expires_at, plan_days, plan_label FROM subscriptions WHERE customer_id=? AND status='active' AND product_id IS NOT NULL ORDER BY expires_at LIMIT 5", (_cust["id"],)).fetchall(); _c.close()
                def _rpd(r):
                    try:
                        _v = int(r["plan_days"] or 0)
                    except Exception:
                        _v = 0
                    return _v if _v > 0 else max(0, (int(r["expires_at"]) - int(r["started_at"])) // 86400)
                from urllib.parse import quote as _qplan2
                def _rurl(r):
                    _l = ""
                    try: _l = str(r["plan_label"] or "")
                    except Exception: _l = ""
                    return PUBLIC_URL + "/?add=" + str(r["product_id"]) + "&days=" + str(_rpd(r)) + (("&plan=" + _qplan2(_l)) if _l else "")
                _rows = [[{"text": ("🔁 Renew " if _en else "🔁 Rinnova ") + r["product_name"][:24], "web_app": {"url": _rurl(r)}}] for r in _subs]
        except Exception: pass
        edit_msg(chat, mid, services_text(user), with_back({"inline_keyboard": _rows}, "welcome", lang_of(user)), has_photo)
    elif data == "referral":
        from urllib.parse import quote as _q
        _code = ""
        try:
            _c = db(); _bu = _c.execute("SELECT referral_code FROM bot_users WHERE telegram_id=?", (str(user.get("id")),)).fetchone(); _c.close()
            _code = _bu["referral_code"] if _bu else ""
        except Exception: pass
        _rlink = f"https://t.me/RainbowServiceShopBot?start=ref_{_code}" if _code else ""
        _enr = lang_of(user) == "en"
        _rows = ([[{"text": ("📤 Share my link" if _enr else "📤 Condividi il mio link"), "url": "https://t.me/share/url?url=" + _q(_rlink) + "&text=" + _q("Try Rainbow Service Shop: premium streaming subscriptions 🌈" if _enr else "Prova Rainbow Service Shop: abbonamenti streaming premium 🌈")}]] if _rlink else [])
        edit_msg(chat, mid, referral_text(user), with_back({"inline_keyboard": _rows}, "account", lang_of(user)), has_photo)
    elif data == "annunci":
        try:
            c = db(); _rows = c.execute("SELECT title,text,title_en,text_en,pinned,created_at FROM announcements WHERE active=1 AND COALESCE(publish_at,0)<=? AND (COALESCE(ends_at,0)=0 OR ends_at>?) ORDER BY pinned DESC, id DESC LIMIT 10", (int(time.time()), int(time.time()))).fetchall(); c.close()
        except Exception:
            _rows = []
        _ena = lang_of(user) == "en"
        def _at(r): return _render_business_text((r["title_en"] if _ena and r["title_en"] else r["title"]) or ("Announcement" if _ena else "Annuncio"), settings(), "en" if _ena else "it")
        def _ax(r): return _render_business_text((r["text_en"] if _ena and r["text_en"] else r["text"]) or "", settings(), "en" if _ena else "it")
        if _rows:
            import app as _app2
            _txt = ("📢 <b>Announcements</b>\n\n" if _ena else "📢 <b>Annunci</b>\n\n") + "\n\n".join(("📌 " if r["pinned"] else "") + f"<b>{html.escape(_at(r))}</b>\n{_app2.fmt_to_html(_ax(r))}" for r in _rows)
        else:
            _txt = "📢 <b>Announcements</b>\n\nNo announcements yet." if _ena else "📢 <b>Annunci</b>\n\nNessun annuncio al momento."
        _kb = {"inline_keyboard": [[{"text": ("🛍️ Open the shop" if _ena else "🛍️ Apri il negozio"), "web_app": {"url": SHOP_URL}}], [{"text": ("⬅️ Back" if _ena else "⬅️ Indietro"), "callback_data": "help"}]]} if PUBLIC_URL else help_keyboard(lang_of(user))
        edit_msg(chat, mid, _txt, _kb, has_photo); return
    elif data == "faq":
        _en = lang_of(user) == "en"
        _blocks = faq_blocks(user)
        if _blocks:
            _rows = [[{"text": q[:60], "callback_data": f"faq_q_{i}"}] for i, (q, a) in enumerate(_blocks)]
            _rows.append([{"text": "⬅️ Back" if _en else "⬅️ Indietro", "callback_data": "help"}])
            edit_msg(chat, mid, ("❓ <b>Frequently asked questions</b>\n\nTap a question:" if _en else "❓ <b>Domande frequenti</b>\n\nTocca una domanda:"), {"inline_keyboard": _rows}, has_photo)
        else:
            edit_msg(chat, mid, ("❓ <b>FAQ</b>\n\nNo questions yet." if _en else "❓ <b>FAQ</b>\n\nNessuna domanda ancora."), help_keyboard(lang_of(user)), has_photo)
    elif data.startswith("faq_q_"):
        _en = lang_of(user) == "en"
        _blocks = faq_blocks(user)
        try: _i = int(data[6:])
        except Exception: _i = -1
        if 0 <= _i < len(_blocks):
            _q, _a = _blocks[_i]
            _kb = {"inline_keyboard": [[{"text": "❓ " + ("All questions" if _en else "Tutte le domande"), "callback_data": "faq"}], [{"text": "⬅️ Back" if _en else "⬅️ Indietro", "callback_data": "welcome"}]]}
            edit_msg(chat, mid, f"❓ <b>{html.escape(_q)}</b>\n\n{_fmt_html(_a)}", _kb, has_photo)
    elif data == "support":
        _st = settings(); _en = lang_of(user) == "en"
        surl = _st.get("support_url") or "https://t.me/embyrainbow_bot"
        kb = {"inline_keyboard": [[{"text": "💬 Message support" if _en else "💬 Scrivi all'assistenza", "url": surl}], [{"text": "⬅️ Back" if _en else "⬅️ Indietro", "callback_data": "welcome"}]]}
        _sup = (_st.get("support_text_en") if _en and (_st.get("support_text_en") or "").strip() else _st.get("support_text")) or ""
        edit_msg(chat, mid, ("🆘 <b>Support</b>\n\n" if _en else "🆘 <b>Assistenza</b>\n\n") + _fmt_html(_sup) + ("\n\nFor credentials, renewals and questions, message us in chat." if _en else "\n\nPer credenziali, rinnovi e domande scrivici in chat: ti rispondiamo noi."), kb, has_photo)


def _configure_bot_commands(_api=None):
    """fe: menu comandi SOLO in chat privata col bot. Nei gruppi
    (clienti JoyTV) niente menu comandi del negozio: scope gruppo e
    amministratori vuoti + default rimosso, cosi non ricade il menu
    generale. /idgruppo resta digitabile a mano per configurazione."""
    _call = _api or api_call
    _cmds = [
        {"command": "start", "description": "Avvia il bot"},
        {"command": "negozio", "description": "Apri il negozio"},
        {"command": "ordini", "description": "I miei ordini"},
        {"command": "servizi", "description": "I miei servizi e scadenze"},
        {"command": "profilo", "description": "Il mio profilo e livello VIP"},
        {"command": "saldo", "description": "Il mio saldo"},
        {"command": "id", "description": "Il mio ID Telegram"},
        {"command": "oggi", "description": "Riepilogo di oggi (proprietario)"}]
    _results = {}
    for _method, _payload in (
            ("setMyCommands", {"commands": _cmds, "scope": {"type": "all_private_chats"}}),
            ("setMyCommands", {"commands": [], "scope": {"type": "all_group_chats"}}),
            ("setMyCommands", {"commands": [], "scope": {"type": "all_chat_administrators"}}),
            ("deleteMyCommands", {"scope": {"type": "default"}})):
        try:
            _r = _call(_method, _payload)
            _results[_payload["scope"]["type"]] = bool((_r or {}).get("ok"))
        except Exception as _e:
            _results[_payload["scope"]["type"]] = False
            print("Comandi scope errore", _payload["scope"]["type"], _e)
    print("Comandi solo privati:", _results)
    return _results

def run_bot():
    if not TOKEN:
        print("TELEGRAM_BOT_TOKEN mancante: bot non avviato"); return
    offset = 0
    print("Bot in ascolto…")
    try:
        _configure_bot_commands()
        api_call("setMyShortDescription", {"short_description": "Rainbow Service Shop: abbonamenti streaming premium, ordini in pochi tocchi."})
        api_call("setMyDescription", {"description": "Benvenuto in Rainbow Service Shop 🌈\nAbbonamenti streaming premium con attivazione rapida.\n\nTocca 🛍️ APRI IL NEGOZIO per vedere il catalogo, ordina e scrivici in assistenza per l'attivazione."})
        print("Comandi e descrizioni impostati")
    except Exception as e:
        print("Comandi errore:", e)
    if PUBLIC_URL and PUBLIC_URL.startswith("https://"):
        try:
            cur = api_call("getChatMenuButton", {})
            btn = (cur.get("result") or {})
            want = {"type": "web_app", "text": "Negozio", "web_app": {"url": SHOP_URL}}
            if btn.get("type") != "web_app" or btn.get("text") != "Negozio" or (btn.get("web_app") or {}).get("url") != SHOP_URL:
                r2 = api_call("setChatMenuButton", {"menu_button": want})
                print("Menu button impostato:", r2.get("ok"))
            else:
                print("Menu button già corretto")
            chk = api_call("getChatMenuButton", {})
            print("Menu button attuale:", (chk.get("result") or {}).get("type"), (chk.get("result") or {}).get("text"))
        except Exception as e:
            print("Menu button errore:", e)
    if PUBLIC_URL and PUBLIC_URL.startswith("https://"):
        # dn: aggiornamento menu per-utente in background: il polling non
        # deve restare muto minuti dopo un riavvio.
        def _menu_bg():
            # fa: refresh menu ritardato, limitato e distanziato: non
            # deve sommarsi a boot/dashboard subito dopo un deploy.
            time.sleep(30)
            try:
                import app as _app_menu
                _c = db(); _uids = [p["telegram_id"] for p in _app_menu._canonical_people(_c) if p["telegram_id"]][:100]; _c.close()
                for _uid in _uids:
                    try: api_call("setChatMenuButton", {"chat_id": int(_uid), "menu_button": {"type": "web_app", "text": "Negozio", "web_app": {"url": SHOP_URL}}})
                    except Exception: pass
                    time.sleep(0.25)
                print("Menu button utenti aggiornati:", len(_uids))
            except Exception as e:
                print("Menu button utenti errore:", e)
        threading.Thread(target=_menu_bg, daemon=True).start()
    def _username_bg():
        # fh: recupero username di tutti i noti senza username, in
        # background e distanziato dal boot; poi ogni ora solo i nuovi
        # o i controlli scaduti (mai sul percorso critico).
        # fk: primo giro presto ma con retry ravvicinati finche DB/gruppo
        # non rispondono (fj: un giro a boot+20s, poi 1h: se DB non era
        # pronto gli username restavano "non rilevato" per un'ora).
        time.sleep(10)
        _wait = 60
        _first = True
        while True:
            try:
                # fm: first run after deploy/restart is a real forced
                # recheck (stale markers cleared); later runs are periodic
                # and respect fresh markers, so Telegram is not hammered.
                backfill_group_usernames(force=_first,
                                         reason="boot_first" if _first else "periodic")
                # Consume the forced first run only after it really ran:
                # DB-not-ready/already-running at boot must not burn it.
                if _first and _USERNAME_BACKFILL_LAST.get("ok"):
                    _first = False
            except Exception:
                pass
            # hk: giro orario allineato agli altri job idle (Neon
            # si sospende tra una finestra e l'altra); retry boot brevi.
            if _wait >= 3600:
                _r = (time.time() - 55) % 3600
                time.sleep(max(60.0, 3600 - _r))
            else:
                time.sleep(_wait)
            _wait = min(3600, _wait * 3)
    threading.Thread(target=_username_bg, daemon=True).start()
    from concurrent.futures import ThreadPoolExecutor
    import threading as _th
    _pool = ThreadPoolExecutor(max_workers=2)  # fa: bot max 2 update paralleli
    _locks = {}; _locks_guard = _th.Lock()
    def _chat_lock(cid):
        with _locks_guard:
            return _locks.setdefault(cid, _th.Lock())
    def _dispatch(upd):
        _msg = upd.get("message") or (upd.get("callback_query") or {}).get("message") or {}
        _cid = (_msg.get("chat") or {}).get("id") or 0
        with _chat_lock(_cid):
            try: _handle_update(upd)
            except Exception as e: print("Errore update:", e)
    def _handle_update(upd):
                if upd.get("my_chat_member"):
                    _mcm = upd["my_chat_member"] or {}
                    _st = str(((_mcm.get("new_chat_member") or {}).get("status")) or "")
                    record_known_chat(_mcm.get("chat") or {}, _st)
                    return
                if upd.get("channel_post"):
                    record_known_chat((upd["channel_post"] or {}).get("chat") or {}, "administrator")
                    return
                if upd.get("chat_member"):
                    _cm = upd["chat_member"] or {}
                    _cm_user = ((_cm.get("new_chat_member") or {}).get("user") or {})
                    threading.Thread(target=capture_group_identity, args=(_cm_user, _cm.get("chat") or {}), daemon=True).start()
                    return
                if upd.get("callback_query"):
                    handle_callback(upd["callback_query"]); return
                msg = upd.get("message") or {}
                chat = (msg.get("chat") or {}).get("id")
                user = msg.get("from") or {}
                text = (msg.get("text") or "").strip()
                if not chat: return
                if str((msg.get("chat") or {}).get("type") or "") in ("group", "supergroup"):
                    # gn: gruppo gia' esistente prima del rilevamento:
                    # registralo anche da un normale messaggio gruppo
                    # (una volta per processo/chat, niente scritture a raffica).
                    _seen_chats = globals().setdefault("_known_chat_seen", set())
                    if chat not in _seen_chats:
                        _seen_chats.add(chat)
                        threading.Thread(target=record_known_chat, args=(msg.get("chat") or {}, ""), daemon=True).start()
                    threading.Thread(target=capture_group_identity, args=(user, msg.get("chat") or {}), daemon=True).start()
                    for _new_member in (msg.get("new_chat_members") or []):
                        threading.Thread(target=capture_group_identity, args=(_new_member, msg.get("chat") or {}), daemon=True).start()
                if not flood_ok(user.get("id")): return
                if re.match(r"^/idgruppo(?:@\w+)?\b", text):
                    _chat_obj = msg.get("chat") or {}
                    record_known_chat(_chat_obj, "")
                    if str(_chat_obj.get("type") or "") in ("group", "supergroup", "channel"):
                        send(chat, f"🆔 ID di questo gruppo/canale: <code>{chat}</code>\nIncollalo in Admin → Post giornaliero, oppure scegli il gruppo dall'elenco rilevato.")
                    else:
                        send(chat, f"🆔 ID di questa chat: <code>{chat}</code>")
                    return
                _sm = re.match(r"^/start(?:@\w+)?(?:\s+(\S+))?", text)
                payload = (_sm.group(1) or "") if _sm else ""
                threading.Thread(target=record_user, args=(user, payload, (msg.get("chat") or {}).get("type") or "private"), daemon=True).start()
                _dl0 = _parse_dl(payload)
                if _dl0:
                    send_dl(chat, user, _dl0)
                    return
                if payload.startswith("prod_") and PUBLIC_URL:
                    _parts = payload[5:].strip().split("_")
                    if _parts and _parts[0].isdigit():
                        _pid = _parts[0]
                        _days = _parts[1] if len(_parts) > 1 and _parts[1].isdigit() else ""
                        _pidx = _parts[2] if len(_parts) > 2 and _parts[2].isdigit() else ""
                        _plbl = ""
                        try:
                            _cp = db(); _prow = _cp.execute("SELECT plans FROM products WHERE id=?", (int(_pid),)).fetchone(); _cp.close()
                            import json as _jsonp
                            _plans = _jsonp.loads(_prow["plans"] or "[]") if _prow else []
                            if isinstance(_plans, list) and _plans:
                                _sel = None
                                if _pidx and int(_pidx) < len(_plans): _sel = _plans[int(_pidx)]
                                if _sel is None and _days:
                                    _sel = next((_x for _x in _plans if isinstance(_x, dict) and int(_x.get("days") or 0) == int(_days)), None)
                                if isinstance(_sel, dict):
                                    _plbl = str(_sel.get("label") or "")
                                    if not _days: _days = str(int(_sel.get("days") or 0))
                        except Exception:
                            pass
                        from urllib.parse import quote as _qp3
                        _url = PUBLIC_URL + "/?add=" + _pid + "&view=shop"
                        if _days: _url += "&days=" + _days
                        if _plbl: _url += "&plan=" + _qp3(_plbl)
                        send_welcome(chat, user, _url)
                        return
                if chat in PENDING_SUPPORT and text and not text.startswith("/"):
                    PENDING_SUPPORT.pop(chat, None)
                    surl = settings().get("support_url") or "https://t.me/embyrainbow_bot"
                    send(chat, "🆘 Per l'assistenza scrivici qui: " + surl)
                    return
                if chat in PENDING_BROADCAST and int(time.time()) - int(PENDING_BROADCAST[chat].get("at") or 0) > 900 and PENDING_BROADCAST[chat].get("at"):
                    PENDING_BROADCAST.pop(chat, None)
                if chat in PENDING_BROADCAST and (admin_role(user.get("id")) == "owner" or "broadcast" in admin_perms(user.get("id"))):
                    if text.startswith("/") and not text.startswith("/annulla"):
                        PENDING_BROADCAST.pop(chat, None)
                    elif text.startswith("/annulla"):
                        PENDING_BROADCAST.pop(chat, None)
                        send(chat, "❌ Broadcast annullato.", welcome_keyboard("owner")); return
                    photo = (msg.get("photo") or [{}])[-1].get("file_id")
                    content = text or (msg.get("caption") or "").strip()
                    if not content and not photo:
                        send(chat, "Invia un testo oppure una foto con didascalia, o /annulla."); return
                    prev = PENDING_BROADCAST[chat]
                    PENDING_BROADCAST[chat] = {"step": "await_confirm", "text": content, "photo": photo, "segment": prev.get("segment", "all"), "at": int(time.time())}
                    kb = {"inline_keyboard": [[{"text": "✅ Invia ora", "callback_data": "broadcast_confirm"}, {"text": "❌ Annulla", "callback_data": "broadcast_cancel"}], [{"text": "🕐 Tra 1 ora", "callback_data": "broadcast_sched_1h"}, {"text": "🌅 Domani 10:00", "callback_data": "broadcast_sched_tom"}]]}
                    n = len(segment_recipients(prev.get("segment", "all")))
                    if photo:
                        _pr = api_call("sendPhoto", {"chat_id": chat, "photo": photo, "caption": _safe_truncate_html(f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}"), "parse_mode": "HTML", "reply_markup": kb})
                        if not (_pr and _pr.get("ok")):
                            send(chat, f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}", kb)
                    elif prev.get("mid"):
                        edit_msg(chat, prev["mid"], f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}", kb, prev.get("photo", False))
                    else:
                        send(chat, f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}", kb)
                    return
                if msg.get("photo") and chat not in PENDING_BROADCAST:
                    _fid = (msg.get("photo") or [{}])[-1].get("file_id")
                    _en = lang_of(user) == "en"
                    try:
                        import re as _re2
                        _cap = (msg.get("caption") or "").strip()
                        _mcode = _re2.search(r"R\d{5,6}", _cap.upper())
                        _c = db()
                        _pend = _c.execute("SELECT o.id, o.public_code, o.status FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? AND o.status IN ('In attesa','Da verificare') AND COALESCE(o.payment_method,'')<>'prova' ORDER BY o.id DESC", (str(user.get("id")),)).fetchall()
                        _o = None; _updated = False
                        if _mcode:
                            _o = next((x for x in _pend if (x["public_code"] or "") == _mcode.group(0)), None)
                            if _o is None:
                                send(chat, (f"⚠️ I could not find a pending order #{_mcode.group(0)}: check the code in the shop Profile and resend the photo." if _en else f"⚠️ Non trovo un ordine in attesa #{_mcode.group(0)}: controlla il codice nel Profilo del negozio e rimanda la foto."))
                                _c.close(); return
                        elif len(_pend) == 1:
                            _o = _pend[0]
                        elif len(_pend) > 1:
                            _codes = ", ".join("#" + (x["public_code"] or str(x["id"])) for x in _pend[:5])
                            send(chat, (f"📎 You have more than one pending order ({_codes}): resend the photo with the order code in the caption, e.g. R12345." if _en else f"📎 Hai più ordini in attesa ({_codes}): rimanda la foto scrivendo il codice ordine nella didascalia, es. R12345."))
                            _c.close(); return
                        if _o and _fid:
                            _updated = _o["status"] == "Da verificare"
                            _f = api_call("getFile", {"file_id": _fid})
                            _fp = ((_f or {}).get("result") or {}).get("file_path")
                            _raw = None
                            if _fp:
                                import urllib.request as _ur
                                with _ur.urlopen(f"https://api.telegram.org/file/bot{TOKEN}/{_fp}", timeout=20) as _r:
                                    _raw = _r.read(3_100_000)
                            if _raw and len(_raw) > 3_000_000:
                                send(chat, ("⚠️ Photo too large: send a smaller one." if _en else "⚠️ Foto troppo grande: inviane una più piccola."))
                                _c.close(); return
                            if _raw:
                                _prev_proof = _c.execute("SELECT created_at FROM order_proofs WHERE order_id=?", (_o["id"],)).fetchone()
                                _notify_owner = not _prev_proof or int(time.time()) - int(_prev_proof["created_at"] or 0) > 600
                                _c.execute("INSERT INTO order_proofs(order_id,mime,data,created_at) VALUES(?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET mime=excluded.mime, data=excluded.data, created_at=excluded.created_at", (_o["id"], "image/jpeg", _raw, int(time.time())))
                                _was_waiting = _o["status"] == "In attesa"
                                _c.execute("UPDATE orders SET status='Da verificare' WHERE id=? AND status='In attesa'", (_o["id"],))
                                _amt = _c.execute("SELECT total_cents - COALESCE(balance_used_cents,0) due FROM orders WHERE id=?", (_o["id"],)).fetchone()
                                _ord_full = _c.execute("SELECT * FROM orders WHERE id=?", (_o["id"],)).fetchone()
                                _c.commit()
                                try:
                                    import app as _app_proof
                                    if _was_waiting:
                                        _cp = _app_proof.db(); _app_proof._queue_order_bot_sync(_cp, _o["id"], "In attesa", "Da verificare", "customer:" + str(user.get("id"))); _cp.commit(); _cp.close()
                                    if _notify_owner:
                                        _kbp = {"inline_keyboard": [[{"text": "✅ Presa in carico", "callback_data": "ordok_" + str(_o["id"])}, {"text": "🎉 Completa", "callback_data": "orddone_" + str(_o["id"])}, {"text": "❌ Annulla", "callback_data": "ordcanc_" + str(_o["id"])}]]}
                                        _cap = f"📎 <b>Prova di pagamento</b> — ordine #{_ocode(_o['id'])} · da incassare {eur(_amt['due'] if _amt else 0)}"
                                        _ccp = _app_proof.db(); _chats = _app_proof._order_bot_recipients(_ccp, _ord_full); _ccp.close()
                                        for _chat_p in _chats:
                                            _rp = api_call("sendPhoto", {"chat_id": _chat_p, "photo": _fid, "caption": _cap, "parse_mode": "HTML", "reply_markup": _kbp})
                                            _mid_p = (((_rp or {}).get("result") or {}).get("message_id"))
                                            if _mid_p: _app_proof._register_order_bot_message(_o["id"], _chat_p, _mid_p, _cap, "photo", "Da verificare")
                                    _app_proof._process_order_bot_syncs(order_id=int(_o["id"]))
                                except Exception:
                                    pass
                                send(chat, ((f"✅ Updated payment proof for order #{_ocode(_o['id'])}. We will check it soon!" if _updated else f"✅ Payment proof received for order #{_ocode(_o['id'])}. We will check it soon!") if _en else (f"✅ Prova di pagamento aggiornata per l'ordine #{_ocode(_o['id'])}. La verifichiamo presto!" if _updated else f"✅ Prova di pagamento ricevuta per l'ordine #{_ocode(_o['id'])}. La verifichiamo presto!")))
                            else:
                                send(chat, ("⚠️ Could not save the photo, please try from the shop profile." if _en else "⚠️ Non sono riuscito a salvare la foto, riprova dal profilo del negozio."))
                        else:
                            _closed = _c.execute("SELECT COUNT(*) n FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? AND COALESCE(o.payment_method,'')<>'prova'", (str(user.get("id")),)).fetchone()["n"]
                            if _closed:
                                send(chat, ("📎 You have no pending orders right now: this photo was not attached to any order. If you just ordered, check the order status in the shop Profile." if _en else "📎 Al momento non hai ordini in attesa: questa foto non è stata agganciata a nessun ordine. Se hai appena ordinato, controlla lo stato nel Profilo del negozio."))
                            else:
                                send(chat, ("📎 To send a payment proof, first place an order in the shop." if _en else "📎 Per inviare la prova di pagamento, prima fai un ordine nel negozio."))
                        _c.close()
                    except Exception:
                        send(chat, ("⚠️ Something went wrong, please try again." if _en else "⚠️ Qualcosa è andato storto, riprova."))
                    return
                if text.startswith("/id"):
                    send(chat, f"🆔 Il tuo ID Telegram è: <code>{user.get('id')}</code>\nSe fai parte del team del negozio, comunica questo numero al proprietario per essere aggiunto come sotto-admin.", welcome_keyboard(admin_role(user.get("id"))))
                elif text.startswith("/ordini"):
                    send(chat, my_orders(user.get("id"), lang_of(user)), welcome_keyboard(admin_role(user.get("id")), None, lang_of(user)))
                elif text.startswith("/servizi"):
                    send(chat, services_text(user), welcome_keyboard(admin_role(user.get("id")), None, lang_of(user)))
                elif text.startswith("/profilo"):
                    send(chat, profile_text(user), welcome_keyboard(admin_role(user.get("id")), None, lang_of(user)))
                elif text.startswith("/oggi"):
                    if admin_role(user.get("id")) == "owner":
                        try:
                            _c = db(); _now = int(time.time())
                            from datetime import datetime as _dtn
                            from zoneinfo import ZoneInfo as _zin
                            _mid = int(_dtn.now(_zin("Europe/Rome")).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
                            _o = _c.execute("SELECT COUNT(*) n FROM orders WHERE created_at>=? AND status NOT IN ('Annullato','Rimborsato')", (_mid,)).fetchone()
                            _inc = _c.execute("SELECT COALESCE(SUM(total_cents),0) tot FROM orders WHERE status IN ('In lavorazione','Completato') AND COALESCE(payment_method,'')<>'prova' AND COALESCE(NULLIF(completed_at,0), created_at)>=?", (_mid,)).fetchone()
                            _p = _c.execute("SELECT COUNT(*) n FROM orders WHERE status IN ('In attesa','Da verificare')").fetchone()["n"]
                            _e = _c.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='active' AND expires_at>? AND expires_at<? AND COALESCE(plan_label,'') NOT LIKE 'Prova%'", (_now, _now + 3*86400)).fetchone()["n"]
                            try:
                                import app as _app_canon
                                _u = sum(1 for p in _app_canon._canonical_people(_c)
                                         if int(p["created_at"] or 0) >= _mid)
                            except Exception:
                                _u = 0
                            _c.close()
                            send(chat, f"📊 <b>Oggi nel negozio</b>\n\n📦 Ordini di oggi: <b>{_o['n']}</b> · Incassi di oggi: <b>{eur(_inc['tot'])}</b>\n⏳ Ordini da gestire: <b>{_p}</b>\n⏰ Servizi in scadenza (3 giorni): <b>{_e}</b>\n🙋 Nuovi utenti: <b>{_u}</b>", welcome_keyboard("owner"))
                        except Exception:
                            send(chat, "⚠️ Riepilogo non disponibile in questo momento.", welcome_keyboard("owner"))
                    else:
                        send_welcome(chat, user)
                elif text.startswith("/saldo"):
                    send(chat, balance_text(user), welcome_keyboard(admin_role(user.get("id")), None, lang_of(user)))
                elif text.startswith("/start") or text.startswith("/negozio") or text.startswith("/menu"):
                    if PUBLIC_URL:
                        try: api_call("setChatMenuButton", {"chat_id": chat, "menu_button": {"type": "web_app", "text": "Negozio", "web_app": {"url": SHOP_URL}}})
                        except Exception: pass
                    send_welcome(chat, user)
                elif msg.get("web_app_data"):
                    send(chat, "✅ Ordine ricevuto, grazie! Ti aggiorniamo qui sullo stato.", welcome_keyboard(admin_role(user.get("id"))))
                else:
                    send_welcome(chat, user)
    _poll_fails = 0
    while True:
        try:
            r = _http.get(f"{API}/getUpdates", params={"offset": offset, "timeout": 25, "allowed_updates": '["message","callback_query","my_chat_member","channel_post","chat_member"]'}, timeout=35)
            data = r.json()
            if not isinstance(data, dict) or not data.get("ok"):
                # 409 = altra istanza in polling (deploy in corso): attesa
                # crescente, mai loop stretto. 429: rispetta retry_after.
                _poll_fails += 1
                _code = (data or {}).get("error_code") if isinstance(data, dict) else None
                _wait = _poll_backoff(_poll_fails)
                if _code == 429:
                    _wait = max(_wait, min(int(((data.get("parameters") or {}).get("retry_after") or 5)) + 1, 60))
                if _poll_fails == 1 or _poll_fails % 10 == 0:
                    print(f"Bot polling non ok (codice {_code}): riprovo tra {_wait}s (tentativo {_poll_fails})")
                time.sleep(_wait)
                continue
            _poll_fails = 0
            for upd in data.get("result", []):
                offset = upd["update_id"] + 1
                _pool.submit(_dispatch, upd)
        except Exception as e:
            # Timeout transitori: attesa crescente e, dopo 3 fallimenti di
            # fila, connessioni ricreate (quelle vecchie possono restare
            # appese e far fallire anche i tentativi successivi).
            _poll_fails += 1
            print("Errore bot:", e)
            if _poll_fails >= 3:
                try:
                    _http.close()
                except Exception:
                    pass
                globals()["_http"] = httpx.Client(timeout=15, trust_env=False, limits=httpx.Limits(max_connections=4, max_keepalive_connections=2))
                _poll_fails = 0
            time.sleep(_poll_backoff(_poll_fails))

if __name__ == "__main__":
    run_bot()

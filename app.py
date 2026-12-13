#!/usr/bin/env python3
"""Rainbow Service Shop — Telegram Mini App shop backend (FastAPI + SQLite)."""
import hashlib, hmac, json, os, re, secrets, sqlite3, threading, time
from pathlib import Path
from typing import Optional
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

app = FastAPI(title="Telegram Shop")

def db():
    import dbconn
    return dbconn.connect(DB_PATH)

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
      created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS customers(
      id INTEGER PRIMARY KEY, name TEXT NOT NULL, phone TEXT DEFAULT '',
      telegram_id TEXT, seller_admin_id INTEGER REFERENCES admins(id));
    CREATE TABLE IF NOT EXISTS orders(
      id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id),
      customer_name TEXT NOT NULL, phone TEXT DEFAULT '', note TEXT DEFAULT '',
      seller_admin_id INTEGER REFERENCES admins(id), total_cents INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'Nuovo', created_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS order_items(
      id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES orders(id),
      product_id INTEGER, name TEXT NOT NULL, price_cents INTEGER NOT NULL, qty INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, admin_id INTEGER NOT NULL, expires INTEGER NOT NULL);
    """)
    acols = [r["name"] for r in c.execute("PRAGMA table_info(admins)")]
    if "has_pin" not in acols:
        c.execute("ALTER TABLE admins ADD COLUMN has_pin INTEGER NOT NULL DEFAULT 0")
    cols = [r["name"] for r in c.execute("PRAGMA table_info(customers)")]
    if "balance_cents" not in cols:
        c.execute("ALTER TABLE customers ADD COLUMN balance_cents INTEGER NOT NULL DEFAULT 0")
    if "blocked" not in cols:
        c.execute("ALTER TABLE customers ADD COLUMN blocked INTEGER NOT NULL DEFAULT 0")
    c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER)")
    defaults = {"shop_name": "Rainbow Service Shop", "telegram_username": "RainbowServiceShopBot",
                "delivery_note": "Dopo l'ordine ti scriviamo su Telegram per attivazione e credenziali."}
    for k, v in defaults.items():
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
    c.commit(); c.close()

init_db()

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
    d = dict(r); d.pop("pin_hash", None); d["active"] = bool(d["active"]); return d

def get_settings(c):
    return {r["key"]: r["value"] for r in c.execute("SELECT key,value FROM settings")}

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
        user = json.loads(pairs.get("user", "{}"))
        return user
    except Exception:
        return None

def current_admin(authorization: Optional[str], x_telegram_init_data: Optional[str]):
    c = db()
    # Telegram auth
    tg_user = validate_init_data(x_telegram_init_data or "")
    if tg_user:
        tid = str(tg_user.get("id", ""))
        r = c.execute("SELECT * FROM admins WHERE telegram_id=? AND active=1", (tid,)).fetchone()
        if r: c.close(); return r, tg_user
        if OWNER_TELEGRAM_ID and tid == str(OWNER_TELEGRAM_ID):
            owner = c.execute("SELECT * FROM admins WHERE role='owner'").fetchone()
            if not owner:
                name = (tg_user.get("first_name") or "Proprietario")
                cur = c.execute("INSERT INTO admins(username,name,pin_hash,role,seller_code,telegram_id) VALUES(?,?,?,?,?,?)",
                                ("owner", name, hash_pin(secrets.token_hex(16)), "owner", "owner", tid))
                c.commit(); owner = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone()
            c.close(); return owner, tg_user
        c.close(); return None, tg_user
    # Session auth
    if authorization and authorization.startswith("Bearer "):
        tok = authorization[7:]
        r = c.execute("SELECT a.* FROM sessions s JOIN admins a ON a.id=s.admin_id WHERE s.token=? AND s.expires>? AND a.active=1",
                      (tok, int(time.time()))).fetchone()
        c.close(); return r, None
    c.close(); return None, None

def require_admin(authorization, init_data, owner_only=False):
    admin, _ = current_admin(authorization, init_data)
    if not admin: raise HTTPException(401, "Accesso admin richiesto")
    if owner_only and admin["role"] != "owner": raise HTTPException(403, "Solo il proprietario può farlo")
    return admin

def notify_telegram(chat_id, text, reply_markup=None):
    if not BOT_TOKEN or not chat_id: return
    try:
        import httpx
        payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
        if reply_markup: payload["reply_markup"] = reply_markup
        httpx.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=10)
    except Exception:
        pass

def eur_fmt(cents):
    return f"€{cents/100:.2f}".replace(".", ",")

def esc_html(t):
    return str(t or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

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
    description: str = ""; category: str = "Generale"; stock: int = 0
    photo_url: str = ""; visible: bool = True
class AdminIn(BaseModel):
    name: str; username: str = ""; pin: str = ""; telegram_id: str = ""; chat_id: str = ""
class AdminPatch(BaseModel):
    name: Optional[str] = None; active: Optional[bool] = None; pin: Optional[str] = None
    telegram_id: Optional[str] = None; chat_id: Optional[str] = None
class OrderItemIn(BaseModel):
    product_id: int; qty: int = 1
class OrderIn(BaseModel):
    customer_name: str; phone: str = ""; note: str = ""
    seller_code: str = ""; items: list[OrderItemIn]
class OrderPatch(BaseModel):
    status: Optional[str] = None; seller_admin_id: Optional[int] = None
class SettingsIn(BaseModel):
    shop_name: Optional[str] = None; telegram_username: Optional[str] = None; delivery_note: Optional[str] = None

# ---------- Routes ----------
@app.get("/api/health")
def health(): return {"ok": True}

def _keepalive_loop():
    import httpx
    url = PUBLIC_URL + "/api/health"
    while True:
        time.sleep(600)
        try: httpx.get(url, timeout=20)
        except Exception: pass

@app.on_event("startup")
def _start_keepalive():
    if PUBLIC_URL:
        threading.Thread(target=_keepalive_loop, daemon=True).start()

@app.get("/api/settings")
def settings():
    c = db(); s = get_settings(c); c.close(); return s

@app.put("/api/settings")
def update_settings(body: SettingsIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    for k, v in body.model_dump(exclude_none=True).items():
        c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (k, v))
    c.commit(); s = get_settings(c); c.close(); return s

@app.get("/api/me")
def me(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin, tg = current_admin(authorization, x_telegram_init_data)
    c = db(); has_owner = c.execute("SELECT COUNT(*) n FROM admins WHERE role='owner'").fetchone()["n"] > 0; c.close()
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
    c.commit(); admin = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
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
    other = c.execute("SELECT * FROM admins WHERE telegram_id=? AND id<>?", (tid, owner["id"])).fetchone()
    if other:
        c.close(); raise HTTPException(409, "Questo ID Telegram è già collegato a un altro accesso")
    c.execute("UPDATE admins SET telegram_id=? WHERE id=?", (tid, owner["id"]))
    tok = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions(token,admin_id,expires) VALUES(?,?,?)", (tok, owner["id"], int(time.time()) + 7*86400))
    c.commit(); admin = c.execute("SELECT * FROM admins WHERE id=?", (owner["id"],)).fetchone(); c.close()
    return {"admin": admin_public(admin), "token": tok}

LOGIN_FAILS = {}
@app.post("/api/auth/login")
def login(body: Login, request: Request):
    key = (body.username.strip().lower(), request.client.host if request.client else "")
    now = int(time.time())
    fails = [t for t in LOGIN_FAILS.get(key, []) if now - t < 300]
    if len(fails) >= 5:
        raise HTTPException(429, "Troppi tentativi: riprova tra 5 minuti")
    c = db()
    r = c.execute("SELECT * FROM admins WHERE username=? AND active=1", (body.username.strip().lower(),)).fetchone()
    if not r or not r["has_pin"] or not check_pin(body.pin, r["pin_hash"]):
        fails.append(now); LOGIN_FAILS[key] = fails
        c.close(); raise HTTPException(401, "Nome utente o PIN errati")
    LOGIN_FAILS.pop(key, None)
    tok = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions(token,admin_id,expires) VALUES(?,?,?)", (tok, r["id"], int(time.time()) + 7*86400))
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
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (admin["id"],)).fetchone(); c.close()
    return {"admin": admin_public(r)}

@app.get("/api/products")
def products(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin, _ = current_admin(authorization, x_telegram_init_data)
    c = db()
    if admin and admin["role"] == "owner":
        rows = c.execute("SELECT * FROM products ORDER BY category,name").fetchall()
    else:
        rows = c.execute("SELECT * FROM products WHERE visible=1 ORDER BY category,name").fetchall()
    c.close(); return {"products": [dict(r) | {"visible": bool(r["visible"])} for r in rows]}

@app.post("/api/products")
def create_product(body: ProductIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    cur = c.execute("INSERT INTO products(name,price_cents,compare_at_cents,description,category,stock,photo_url,visible,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                    (body.name, body.price_cents, body.compare_at_cents, body.description, body.category, body.stock, body.photo_url, int(body.visible), int(time.time())))
    c.commit(); r = c.execute("SELECT * FROM products WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    return dict(r) | {"visible": bool(r["visible"])}

@app.patch("/api/products/{pid}")
def patch_product(pid: int, body: ProductIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db()
    c.execute("UPDATE products SET name=?,price_cents=?,compare_at_cents=?,description=?,category=?,stock=?,photo_url=?,visible=? WHERE id=?",
              (body.name, body.price_cents, body.compare_at_cents, body.description, body.category, body.stock, body.photo_url, int(body.visible), pid))
    c.commit(); r = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone(); c.close()
    if not r: raise HTTPException(404, "Prodotto non trovato")
    return dict(r) | {"visible": bool(r["visible"])}

@app.delete("/api/products/{pid}")
def delete_product(pid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); c.execute("DELETE FROM products WHERE id=?", (pid,)); c.commit(); c.close()
    return {"ok": True}

@app.get("/api/sellers")
def sellers():
    c = db(); rows = c.execute("SELECT id,name,seller_code FROM admins WHERE role='subadmin' AND active=1 ORDER BY name").fetchall(); c.close()
    return {"sellers": [dict(r) for r in rows]}

@app.post("/api/orders")
def create_order(body: OrderIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    if not body.items: raise HTTPException(400, "Carrello vuoto")
    _, tg = current_admin(authorization, x_telegram_init_data)
    c = db()
    seller = None
    if body.seller_code:
        seller = c.execute("SELECT * FROM admins WHERE seller_code=? AND role='subadmin' AND active=1", (body.seller_code,)).fetchone()
    total = 0; items = []
    for it in body.items:
        p = c.execute("SELECT * FROM products WHERE id=? AND visible=1", (it.product_id,)).fetchone()
        if not p: c.close(); raise HTTPException(400, f"Prodotto {it.product_id} non disponibile")
        if it.qty < 1: c.close(); raise HTTPException(400, "Quantità non valida")
        total += p["price_cents"] * it.qty
        items.append((p["id"], p["name"], p["price_cents"], it.qty))
    tid = str(tg.get("id")) if tg else None
    cust = None
    if tid: cust = c.execute("SELECT * FROM customers WHERE telegram_id=?", (tid,)).fetchone()
    if not cust and body.phone: cust = c.execute("SELECT * FROM customers WHERE phone=?", (body.phone,)).fetchone()
    if cust and cust["blocked"]:
        c.close(); raise HTTPException(403, "Non puoi effettuare ordini. Contatta il proprietario del negozio.")
    if cust:
        cid = cust["id"]
        if seller: c.execute("UPDATE customers SET seller_admin_id=?, name=? WHERE id=?", (seller["id"], body.customer_name, cid))
    else:
        cur = c.execute("INSERT INTO customers(name,phone,telegram_id,seller_admin_id) VALUES(?,?,?,?)",
                        (body.customer_name, body.phone, tid, seller["id"] if seller else None))
        cid = cur.lastrowid
    cur = c.execute("INSERT INTO orders(customer_id,customer_name,phone,note,seller_admin_id,total_cents,status,created_at) VALUES(?,?,?,?,?,?,?,?)",
                    (cid, body.customer_name, body.phone, body.note, seller["id"] if seller else None, total, "Nuovo", int(time.time())))
    oid = cur.lastrowid
    for pid_, name, price, qty in items:
        c.execute("INSERT INTO order_items(order_id,product_id,name,price_cents,qty) VALUES(?,?,?,?,?)", (oid, pid_, name, price, qty))
        c.execute("UPDATE products SET stock=MAX(stock-?,0) WHERE id=?", (qty, pid_))
    c.commit()
    order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    owner_row = c.execute("SELECT telegram_id, chat_id FROM admins WHERE role='owner' AND active=1").fetchone()
    c.close()
    owner_chat = OWNER_CHAT_ID or (owner_row["chat_id"] or owner_row["telegram_id"] if owner_row else "")
    uname = (tg or {}).get("username")
    who = esc_html(body.customer_name)
    if uname: who += f" (@{esc_html(uname)})"
    lines = "\n".join(f"• {esc_html(n)} ×{q}: <b>{eur_fmt(p*q)}</b>" for _, n, p, q in items)
    msg = (f"🔔 <b>NUOVO ORDINE #{oid}</b>\n\n"
           f"👤 Cliente: <b>{who}</b>\n")
    if seller: msg += f"🧑‍💼 Venditore: {esc_html(seller['name'])}\n"
    msg += f"\n🛒 <b>Prodotti:</b>\n{lines}\n\n💰 <b>TOTALE: {eur_fmt(total)}</b>"
    if body.note: msg += f"\n\n📝 Nota: {esc_html(body.note)}"
    msg += "\n\n✉️ Scrivi al cliente su Telegram per attivazione e credenziali."
    kb = {"inline_keyboard": [[{"text": "📦 Apri gli ordini", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=orders"}}]]} if PUBLIC_URL else None
    if owner_chat: notify_telegram(owner_chat, msg, kb)
    if seller and seller["chat_id"] and str(seller["chat_id"]) != str(owner_chat): notify_telegram(seller["chat_id"], msg, kb)
    return {"order": dict(order), "items": [{"name": n, "price_cents": p, "qty": q} for _, n, p, q in items]}

def order_with_items(c, r):
    items = c.execute("SELECT * FROM order_items WHERE order_id=?", (r["id"],)).fetchall()
    d = dict(r); d["items"] = [dict(i) for i in items]; return d

@app.get("/api/orders")
def orders(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    c = db()
    if admin["role"] == "owner":
        rows = c.execute("SELECT * FROM orders ORDER BY id DESC").fetchall()
    else:
        rows = c.execute("SELECT * FROM orders WHERE seller_admin_id=? ORDER BY id DESC", (admin["id"],)).fetchall()
    out = [order_with_items(c, r) for r in rows]; c.close(); return {"orders": out}

@app.patch("/api/orders/{oid}")
def patch_order(oid: int, body: OrderPatch, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    c = db(); r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Ordine non trovato")
    if admin["role"] != "owner" and r["seller_admin_id"] != admin["id"]:
        c.close(); raise HTTPException(403, "Ordine di un altro venditore")
    if body.status: c.execute("UPDATE orders SET status=? WHERE id=?", (body.status, oid))
    if body.seller_admin_id is not None:
        if admin["role"] != "owner": c.close(); raise HTTPException(403, "Solo il proprietario assegna gli ordini")
        c.execute("UPDATE orders SET seller_admin_id=? WHERE id=?", (body.seller_admin_id or None, oid))
        if r["customer_id"]: c.execute("UPDATE customers SET seller_admin_id=? WHERE id=?", (body.seller_admin_id or None, r["customer_id"]))
    c.commit(); r = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone(); out = order_with_items(c, r); c.close(); return out

@app.get("/api/customers")
def customers(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data)
    c = db()
    if admin["role"] == "owner":
        rows = c.execute("SELECT * FROM customers ORDER BY id DESC").fetchall()
    else:
        rows = c.execute("SELECT DISTINCT cu.* FROM customers cu LEFT JOIN orders o ON o.customer_id=cu.id WHERE cu.seller_admin_id=? OR o.seller_admin_id=? ORDER BY cu.id DESC",
                         (admin["id"], admin["id"])).fetchall()
    c.close(); return {"customers": [dict(r) for r in rows]}

@app.patch("/api/customers/{cid}/block")
def block_customer(cid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    new_val = 0 if r["blocked"] else 1
    c.execute("UPDATE customers SET blocked=? WHERE id=?", (new_val, cid)); c.commit()
    r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone(); c.close()
    return {"customer": dict(r)}

@app.patch("/api/customers/{cid}/balance")
def customer_balance(cid: int, body: BalanceIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Cliente non trovato")
    new_balance = max(0, (r["balance_cents"] or 0) + body.delta_cents)
    c.execute("UPDATE customers SET balance_cents=? WHERE id=?", (new_balance, cid)); c.commit()
    r = c.execute("SELECT * FROM customers WHERE id=?", (cid,)).fetchone(); c.close()
    return dict(r)

@app.get("/api/admins")
def admins(authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); rows = c.execute("SELECT * FROM admins ORDER BY role DESC,name").fetchall(); c.close()
    return {"admins": [admin_public(r) for r in rows]}

@app.post("/api/admins")
def create_admin(body: AdminIn, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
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
        cur = c.execute("INSERT INTO admins(username,name,pin_hash,role,seller_code,telegram_id,chat_id,has_pin) VALUES(?,?,?,?,?,?,?,?)",
                        (username, body.name, pin_hash, "subadmin", code, tid or None, body.chat_id or tid or None, has_pin))
    except sqlite3.IntegrityError:
        c.close(); raise HTTPException(409, "Nome utente già esistente")
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (cur.lastrowid,)).fetchone(); c.close()
    return admin_public(r)

@app.patch("/api/admins/{aid}")
def patch_admin(aid: int, body: AdminPatch, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    require_admin(authorization, x_telegram_init_data, owner_only=True)
    c = db(); r = c.execute("SELECT * FROM admins WHERE id=?", (aid,)).fetchone()
    if not r: c.close(); raise HTTPException(404, "Admin non trovato")
    if body.name: c.execute("UPDATE admins SET name=? WHERE id=?", (body.name, aid))
    if body.active is not None: c.execute("UPDATE admins SET active=? WHERE id=?", (int(body.active), aid))
    if body.pin:
        if len(body.pin) < 6: c.close(); raise HTTPException(400, "PIN di almeno 6 cifre")
        c.execute("UPDATE admins SET pin_hash=?, has_pin=1 WHERE id=?", (hash_pin(body.pin), aid))
    if body.telegram_id is not None: c.execute("UPDATE admins SET telegram_id=? WHERE id=?", (body.telegram_id or None, aid))
    if body.chat_id is not None: c.execute("UPDATE admins SET chat_id=? WHERE id=?", (body.chat_id or None, aid))
    c.commit(); r = c.execute("SELECT * FROM admins WHERE id=?", (aid,)).fetchone(); c.close(); return admin_public(r)

@app.delete("/api/admins/{aid}")
def delete_admin(aid: int, authorization: Optional[str] = Header(None), x_telegram_init_data: Optional[str] = Header(None)):
    admin = require_admin(authorization, x_telegram_init_data, owner_only=True)
    if aid == admin["id"]: raise HTTPException(400, "Non puoi eliminare te stesso")
    c = db(); c.execute("UPDATE orders SET seller_admin_id=NULL WHERE seller_admin_id=?", (aid,))
    c.execute("UPDATE customers SET seller_admin_id=NULL WHERE seller_admin_id=?", (aid,))
    c.execute("DELETE FROM admins WHERE id=? AND role='subadmin'", (aid,)); c.commit(); c.close(); return {"ok": True}

@app.get("/")
def index():
    p = BASE / "static" / "index.html"
    if not p.exists(): p = BASE / "index.html"
    return FileResponse(p)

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

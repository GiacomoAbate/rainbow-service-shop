#!/usr/bin/env python3
"""Polling bot for Rainbow Service Shop. Secrets only from env."""
import html, os, sqlite3, time
import httpx

TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
DB_PATH = os.environ.get("DATABASE_PATH", os.path.join(os.path.dirname(__file__), "shop.db"))
API = f"https://api.telegram.org/bot{TOKEN}"

def api_call(method, payload):
    try:
        httpx.post(f"{API}/{method}", json=payload, timeout=15)
    except Exception:
        pass

def send(chat_id, text, reply_markup=None):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    if reply_markup: payload["reply_markup"] = reply_markup
    api_call("sendMessage", payload)

def db():
    c = sqlite3.connect(DB_PATH); c.row_factory = sqlite3.Row; return c

def admin_role(telegram_id):
    try:
        c = db()
        r = c.execute("SELECT role FROM admins WHERE telegram_id=? AND active=1", (str(telegram_id),)).fetchone()
        c.close(); return r["role"] if r else None
    except Exception:
        return None

def balance_cents(telegram_id):
    try:
        c = db()
        r = c.execute("SELECT balance_cents FROM customers WHERE telegram_id=?", (str(telegram_id),)).fetchone()
        c.close(); return int(r["balance_cents"] or 0) if r else 0
    except Exception:
        return 0

def settings():
    try:
        c = db()
        d = {r["key"]: r["value"] for r in c.execute("SELECT key,value FROM settings")}
        c.close(); return d
    except Exception:
        return {}

def eur(cents):
    return f"{cents/100:.2f}€".replace(".", ",")

def mention(user):
    name = html.escape(user.get("first_name") or "amico")
    return f'<a href="tg://user?id={user.get("id")}">{name}</a>'

def welcome_keyboard(role):
    rows = []
    if PUBLIC_URL:
        rows.append([{"text": "💎 APRI IL CATALOGO", "web_app": {"url": PUBLIC_URL}}])
    if role == "owner" and PUBLIC_URL:
        rows.append([{"text": "⚙️ Pannello Admin", "web_app": {"url": PUBLIC_URL + "/?admin=1"}},
                     {"text": "👥 Gestione Utenti", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=team"}}])
        rows.append([{"text": "💳 Pagamenti", "callback_data": "payments"},
                     {"text": "📊 Statistiche", "callback_data": "stats"}])
    elif role == "subadmin" and PUBLIC_URL:
        rows.append([{"text": "⚙️ I Miei Clienti", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=customers"}},
                     {"text": "📦 I Miei Ordini", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=orders"}}])
    rows.append([{"text": "📦 I Miei Ordini", "callback_data": "orders"},
                 {"text": "👑 Il Mio Saldo", "callback_data": "balance"}])
    return {"inline_keyboard": rows}

def send_welcome(chat_id, user):
    role = admin_role(user.get("id"))
    saldo = eur(balance_cents(user.get("id")))
    caption = (
        "🌐 <b>RAINBOW SERVICE</b> 🌈\n"
        "━━━━━━━━━━━━━━━\n\n"
        f"👋 Benvenuto {mention(user)} ⚽ nel nostro <b>ShopBot Automatizzato</b> 🛍️\n\n"
        "✨ <i>Un'esperienza streaming definitiva.</i>\n"
        "✅ Qualità premium, catalogo esclusivo.\n"
        "🛒 Ordina in pochi tocchi, direttamente da Telegram.\n\n"
        f"👑 <b>Il tuo Saldo: {saldo}</b>\n"
        "━━━━━━━━━━━━━━━\n\n"
        "👇 <b>Seleziona un'opzione:</b>"
    )
    kb = welcome_keyboard(role)
    if PUBLIC_URL:
        api_call("sendPhoto", {"chat_id": chat_id, "photo": PUBLIC_URL + "/welcome.jpg",
                               "caption": caption, "parse_mode": "HTML", "reply_markup": kb})
    else:
        send(chat_id, caption, kb)

def my_orders(telegram_id):
    try:
        c = db()
        rows = c.execute("SELECT o.id,o.total_cents,o.status FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? ORDER BY o.id DESC LIMIT 10", (str(telegram_id),)).fetchall()
        c.close()
        if not rows: return "📦 Non hai ancora ordini. Apri il catalogo per fare il primo ordine."
        return "📦 <b>I tuoi ordini</b>\n\n" + "\n".join(f"Ordine #{r['id']}: {eur(r['total_cents'])} — {html.escape(r['status'])}" for r in rows)
    except Exception:
        return "Apri il negozio per vedere i tuoi ordini."

def stats_text():
    try:
        c = db()
        p = c.execute("SELECT COUNT(*) n FROM products WHERE visible=1").fetchone()["n"]
        o = c.execute("SELECT COUNT(*) n, COALESCE(SUM(total_cents),0) s FROM orders").fetchone()
        cu = c.execute("SELECT COUNT(*) n FROM customers").fetchone()["n"]
        subs = c.execute("SELECT COUNT(*) n FROM admins WHERE role='subadmin' AND active=1").fetchone()["n"]
        c.close()
        return ("📊 <b>Statistiche negozio</b>\n\n"
                f"🛍️ Prodotti attivi: {p}\n"
                f"📦 Ordini totali: {o['n']}\n"
                f"💶 Valore ordini: {eur(o['s'])}\n"
                f"👥 Clienti: {cu}\n"
                f"🧑‍💼 Sotto-admin attivi: {subs}")
    except Exception:
        return "Statistiche non disponibili in questo momento."

def payments_text(telegram_id):
    note = html.escape(settings().get("delivery_note") or "Pagamento al ritiro o alla consegna.")
    return ("💳 <b>Pagamenti</b>\n\n"
            f"{note}\n\n"
            f"👑 Il tuo saldo attuale: <b>{eur(balance_cents(telegram_id))}</b>\n"
            "Per ricaricare il saldo o per assistenza, contatta il proprietario del negozio.")

def handle_callback(cq):
    data = cq.get("data") or ""
    user = cq.get("from") or {}
    chat = (cq.get("message") or {}).get("chat", {}).get("id")
    api_call("answerCallbackQuery", {"callback_query_id": cq.get("id")})
    if not chat: return
    role = admin_role(user.get("id"))
    if data == "orders":
        send(chat, my_orders(user.get("id")), welcome_keyboard(role))
    elif data == "balance":
        send(chat, f"👑 <b>Il tuo Saldo: {eur(balance_cents(user.get('id')))}</b>\n\nPer ricaricare il saldo contatta il proprietario del negozio.", welcome_keyboard(role))
    elif data == "payments":
        send(chat, payments_text(user.get("id")), welcome_keyboard(role))
    elif data == "stats" and role == "owner":
        send(chat, stats_text(), welcome_keyboard(role))
    elif data == "welcome":
        send_welcome(chat, user)

def run_bot():
    if not TOKEN:
        print("TELEGRAM_BOT_TOKEN mancante: bot non avviato"); return
    offset = 0
    print("Bot in ascolto…")
    while True:
        try:
            r = httpx.get(f"{API}/getUpdates", params={"offset": offset, "timeout": 25}, timeout=35)
            data = r.json()
            for upd in data.get("result", []):
                offset = upd["update_id"] + 1
                if upd.get("callback_query"):
                    handle_callback(upd["callback_query"]); continue
                msg = upd.get("message") or {}
                chat = (msg.get("chat") or {}).get("id")
                user = msg.get("from") or {}
                text = (msg.get("text") or "").strip()
                if not chat: continue
                if text.startswith("/id"):
                    send(chat, f"🆔 Il tuo ID Telegram è: <code>{user.get('id')}</code>\nSe fai parte del team del negozio, comunica questo numero al proprietario per essere aggiunto come sotto-admin.", welcome_keyboard(admin_role(user.get("id"))))
                elif text.startswith("/saldo"):
                    send(chat, f"👑 <b>Il tuo Saldo: {eur(balance_cents(user.get('id')))}</b>", welcome_keyboard(admin_role(user.get("id"))))
                elif text.startswith("/ordini"):
                    send(chat, my_orders(user.get("id")), welcome_keyboard(admin_role(user.get("id"))))
                elif text.startswith("/start") or text.startswith("/negozio") or text.startswith("/menu"):
                    send_welcome(chat, user)
                elif msg.get("web_app_data"):
                    send(chat, "✅ Ordine ricevuto, grazie! Ti aggiorniamo qui sullo stato.", welcome_keyboard(admin_role(user.get("id"))))
                else:
                    send_welcome(chat, user)
        except Exception as e:
            print("Errore bot:", e); time.sleep(3)

if __name__ == "__main__":
    run_bot()

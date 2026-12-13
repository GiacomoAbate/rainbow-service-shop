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
        r = httpx.post(f"{API}/{method}", json=payload, timeout=15)
        return r.json()
    except Exception:
        return None

def send_document(chat_id, filename, content, caption=""):
    try:
        r = httpx.post(f"{API}/sendDocument", data={"chat_id": chat_id, "caption": caption},
                       files={"document": (filename, content.encode("utf-8"), "text/csv")}, timeout=30)
        return r.json()
    except Exception:
        return None

PENDING_BROADCAST = {}

def record_user(user):
    try:
        c = db()
        c.execute("CREATE TABLE IF NOT EXISTS bot_users(telegram_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, last_seen INTEGER)")
        c.execute("INSERT INTO bot_users(telegram_id,username,first_name,last_seen) VALUES(?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET username=excluded.username, first_name=excluded.first_name, last_seen=excluded.last_seen",
                  (str(user.get("id")), user.get("username"), user.get("first_name"), int(time.time())))
        c.commit(); c.close()
    except Exception:
        pass

def recipients():
    try:
        c = db()
        rows = c.execute("SELECT telegram_id FROM bot_users UNION SELECT telegram_id FROM customers WHERE telegram_id IS NOT NULL AND telegram_id<>''").fetchall()
        c.close()
        return [r["telegram_id"] for r in rows]
    except Exception:
        return []

def users_text():
    try:
        c = db()
        tot = c.execute("SELECT COUNT(*) n FROM bot_users").fetchone()["n"]
        cust = c.execute("SELECT COUNT(*) n FROM customers").fetchone()["n"]
        blocked = c.execute("SELECT COUNT(*) n FROM customers WHERE blocked=1").fetchone()["n"]
        last = c.execute("SELECT c.name, c.telegram_id, b.username FROM customers c LEFT JOIN bot_users b ON b.telegram_id=c.telegram_id ORDER BY c.id DESC LIMIT 10").fetchall()
        c.close()
        lines = "\n".join(f"• {html.escape(r['name'] or '')}" + (f" (@{html.escape(r['username'])})" if r["username"] else "") for r in last) or "Nessun cliente ancora."
        return (f"👥 <b>Utenti e clienti</b>\n\n🤖 Utenti del bot: <b>{tot}</b>\n🛒 Clienti: <b>{cust}</b>\n🚫 Bloccati: <b>{blocked}</b>\n\n<b>Ultimi clienti:</b>\n{lines}")
    except Exception:
        return "Dati utenti non disponibili in questo momento."

def export_csv(chat_id):
    try:
        c = db()
        cust = c.execute("SELECT c.id, c.name, c.telegram_id, b.username, c.blocked, COUNT(o.id) orders, COALESCE(SUM(o.total_cents),0) spent FROM customers c LEFT JOIN bot_users b ON b.telegram_id=c.telegram_id LEFT JOIN orders o ON o.customer_id=c.id GROUP BY c.id ORDER BY c.id").fetchall()
        ords = c.execute("SELECT o.id, o.customer_name, o.total_cents, o.status, o.created_at FROM orders o ORDER BY o.id").fetchall()
        c.close()
        c1 = "id;nome;telegram_id;username;bloccato;ordini;speso_eur\n" + "\n".join(f"{r['id']};{r['name']};{r['telegram_id'] or ''};{r['username'] or ''};{r['blocked']};{r['orders']};{r['spent']/100:.2f}" for r in cust)
        c2 = "id;cliente;totale_eur;stato;data\n" + "\n".join(f"{r['id']};{r['customer_name']};{r['total_cents']/100:.2f};{r['status']};{time.strftime('%Y-%m-%d %H:%M', time.localtime(r['created_at']))}" for r in ords)
        send_document(chat_id, "clienti.csv", c1, "📋 Lista clienti")
        send_document(chat_id, "ordini.csv", c2, "📦 Lista ordini")
    except Exception:
        send(chat_id, "Esportazione non riuscita, riprova.")

def stats_alert_text():
    try:
        c = db()
        p = c.execute("SELECT COUNT(*) n FROM products WHERE visible=1").fetchone()["n"]
        o = c.execute("SELECT COUNT(*) n, COALESCE(SUM(total_cents),0) s FROM orders").fetchone()
        nu = c.execute("SELECT COUNT(*) n FROM orders WHERE status='Nuovo'").fetchone()["n"]
        cu = c.execute("SELECT COUNT(*) n FROM customers").fetchone()["n"]
        c.close()
        return f"📊 STATISTICHE\n\n👥 Clienti: {cu}\n📦 Ordini totali: {o['n']}\n🆕 Nuovi da gestire: {nu}\n💶 Valore ordini: {eur(o['s'])}\n🛍️ Prodotti attivi: {p}"
    except Exception:
        return "Statistiche non disponibili."

def do_broadcast(chat_id, pending):
    targets = recipients()
    ok = fail = 0
    for tid in targets:
        if pending.get("photo"):
            r = api_call("sendPhoto", {"chat_id": tid, "photo": pending["photo"], "caption": pending.get("text", ""), "parse_mode": "HTML"})
        else:
            r = api_call("sendMessage", {"chat_id": tid, "text": pending.get("text", ""), "parse_mode": "HTML"})
        if r and r.get("ok"): ok += 1
        else: fail += 1
        time.sleep(0.05)
    send(chat_id, f"📣 <b>Broadcast completato</b>\n\n✅ Inviati: {ok}\n❌ Non recapitati: {fail}\n👥 Totale destinatari: {len(targets)}", welcome_keyboard("owner"))

def send(chat_id, text, reply_markup=None):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    if reply_markup: payload["reply_markup"] = reply_markup
    api_call("sendMessage", payload)

def db():
    import dbconn
    return dbconn.connect(DB_PATH)

def admin_role(telegram_id):
    try:
        c = db()
        r = c.execute("SELECT role FROM admins WHERE telegram_id=? AND active=1", (str(telegram_id),)).fetchone()
        c.close(); return r["role"] if r else None
    except Exception:
        return None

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
        rows.append([{"text": "📣 Broadcast", "callback_data": "broadcast"},
                     {"text": "👥 Utenti", "callback_data": "users"}])
        rows.append([{"text": "📋 Esporta liste", "callback_data": "export"}])
    elif role == "subadmin" and PUBLIC_URL:
        rows.append([{"text": "⚙️ I Miei Clienti", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=customers"}},
                     {"text": "📦 I Miei Ordini", "web_app": {"url": PUBLIC_URL + "/?admin=1&tab=orders"}}])
    rows.append([{"text": "📦 I Miei Ordini", "callback_data": "orders"},
                 {"text": "🆔 Il Mio ID", "callback_data": "myid"}])
    return {"inline_keyboard": rows}

def send_welcome(chat_id, user):
    role = admin_role(user.get("id"))
    caption = (
        "🌐 <b>RAINBOW SERVICE</b> 🌈\n"
        "━━━━━━━━━━━━━━━\n\n"
        f"👋 Benvenuto {mention(user)} ⚽ nel nostro <b>ShopBot Automatizzato</b> 🛍️\n\n"
        "✨ <i>Un'esperienza streaming definitiva.</i>\n"
        "✅ Qualità premium, catalogo esclusivo.\n"
        "🛒 Ordina in pochi tocchi, direttamente da Telegram.\n\n"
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
"Dopo l'ordine ti scriviamo qui su Telegram per l'attivazione e le credenziali.")

def handle_callback(cq):
    data = cq.get("data") or ""
    user = cq.get("from") or {}
    chat = (cq.get("message") or {}).get("chat", {}).get("id")
    role = admin_role(user.get("id"))
    if data == "stats" and role == "owner":
        api_call("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": stats_alert_text(), "show_alert": True})
    else:
        api_call("answerCallbackQuery", {"callback_query_id": cq.get("id")})
    if not chat: return
    record_user(user)
    if data == "orders":
        send(chat, my_orders(user.get("id")), welcome_keyboard(role))
    elif data == "myid":
        send(chat, f"🆔 Il tuo ID Telegram è: <code>{user.get('id')}</code>", welcome_keyboard(role))
    elif data == "payments":
        send(chat, payments_text(user.get("id")), welcome_keyboard(role))
    elif data == "stats" and role == "owner":
        send(chat, stats_text(), welcome_keyboard(role))
    elif data == "broadcast" and role == "owner":
        PENDING_BROADCAST[chat] = {"step": "await_content"}
        send(chat, "📣 <b>Nuovo broadcast</b>\n\nInvia ora il messaggio da trasmettere a tutti gli utenti del bot: testo, oppure foto con didascalia.\n\nScrivi /annulla per annullare.")
    elif data == "broadcast_confirm" and role == "owner":
        pending = PENDING_BROADCAST.pop(chat, None)
        if pending and pending.get("step") == "await_confirm":
            send(chat, "⏳ Invio in corso…")
            do_broadcast(chat, pending)
    elif data == "broadcast_cancel" and role == "owner":
        PENDING_BROADCAST.pop(chat, None)
        send(chat, "❌ Broadcast annullato.", welcome_keyboard(role))
    elif data == "users" and role == "owner":
        send(chat, users_text(), welcome_keyboard(role))
    elif data == "export" and role == "owner":
        export_csv(chat)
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
                record_user(user)
                if chat in PENDING_BROADCAST and admin_role(user.get("id")) == "owner":
                    if text.startswith("/annulla"):
                        PENDING_BROADCAST.pop(chat, None)
                        send(chat, "❌ Broadcast annullato.", welcome_keyboard("owner")); continue
                    photo = (msg.get("photo") or [{}])[-1].get("file_id")
                    content = text or (msg.get("caption") or "").strip()
                    if not content and not photo:
                        send(chat, "Invia un testo oppure una foto con didascalia, o /annulla."); continue
                    PENDING_BROADCAST[chat] = {"step": "await_confirm", "text": html.escape(content), "photo": photo}
                    kb = {"inline_keyboard": [[{"text": "✅ Invia a tutti", "callback_data": "broadcast_confirm"}, {"text": "❌ Annulla", "callback_data": "broadcast_cancel"}]]}
                    n = len(recipients())
                    if photo:
                        api_call("sendPhoto", {"chat_id": chat, "photo": photo, "caption": f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}", "parse_mode": "HTML", "reply_markup": kb})
                    else:
                        send(chat, f"👁 <b>Anteprima broadcast</b> (destinatari: {n})\n\n{html.escape(content)}", kb)
                    continue
                if text.startswith("/id"):
                    send(chat, f"🆔 Il tuo ID Telegram è: <code>{user.get('id')}</code>\nSe fai parte del team del negozio, comunica questo numero al proprietario per essere aggiunto come sotto-admin.", welcome_keyboard(admin_role(user.get("id"))))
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

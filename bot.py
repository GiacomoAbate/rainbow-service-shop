#!/usr/bin/env python3
"""Polling bot for Rainbow Service Shop. Secrets only from env."""
import os, sqlite3, time
import httpx

TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "")
DB_PATH = os.environ.get("DATABASE_PATH", os.path.join(os.path.dirname(__file__), "shop.db"))
API = f"https://api.telegram.org/bot{TOKEN}"

def send(chat_id, text, webapp=False):
    payload = {"chat_id": chat_id, "text": text}
    if webapp and PUBLIC_URL:
        payload["reply_markup"] = {"inline_keyboard": [[{"text": "🛍 Apri il negozio", "web_app": {"url": PUBLIC_URL}}]]}
    try:
        httpx.post(f"{API}/sendMessage", json=payload, timeout=15)
    except Exception:
        pass

def my_orders(telegram_id):
    try:
        c = sqlite3.connect(DB_PATH); c.row_factory = sqlite3.Row
        rows = c.execute("SELECT o.id,o.total_cents,o.status FROM orders o JOIN customers cu ON cu.id=o.customer_id WHERE cu.telegram_id=? ORDER BY o.id DESC LIMIT 10", (str(telegram_id),)).fetchall()
        c.close()
        if not rows: return "Non hai ancora ordini. Apri il negozio per fare il primo ordine."
        return "\n".join(f"Ordine #{r['id']}: {r['total_cents']/100:.2f} € — {r['status']}" for r in rows)
    except Exception:
        return "Apri il negozio per vedere i tuoi ordini."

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
                msg = upd.get("message") or {}
                chat = (msg.get("chat") or {}).get("id")
                user = (msg.get("from") or {}).get("id")
                text = (msg.get("text") or "").strip()
                if not chat: continue
                if text.startswith("/id"):
                    send(chat, f"Il tuo ID Telegram è: {user}\nSe fai parte del team del negozio, comunica questo numero al proprietario per essere aggiunto come sotto-admin.", webapp=True)
                elif text.startswith("/ordini"):
                    send(chat, my_orders(user), webapp=True)
                elif text.startswith("/start") or text.startswith("/negozio"):
                    send(chat, "Benvenuto in Rainbow Service Shop! Tocca il pulsante per vedere il catalogo e ordinare.", webapp=True)
                elif msg.get("web_app_data"):
                    send(chat, "Ordine ricevuto, grazie! Ti aggiorniamo qui sullo stato.", webapp=True)
                else:
                    send(chat, "Tocca il pulsante per aprire il negozio, oppure scrivi /ordini per i tuoi ordini.", webapp=True)
        except Exception as e:
            print("Errore bot:", e); time.sleep(3)

if __name__ == "__main__":
    run_bot()

---
title: Rainbow Service Shop
emoji: 🌈
colorFrom: blue
colorTo: green
sdk: docker
app_port: 7860
---

# Rainbow Service Shop — Negozio Telegram

Mini app Telegram con catalogo, carrello, ordini, Admin proprietario e sotto-admin che vedono solo i propri clienti.

- Bot: **@RainbowServiceShopBot** — https://t.me/RainbowServiceShopBot
- Nome negozio predefinito: **Rainbow Service Shop** (modificabile in Admin → Negozio, non è bloccato nel codice)

## Regola di sicurezza sul token

Il token del bot è la chiave completa del bot. Va inserito **solo** nelle Environment Variables di Render (o nel file `.env` locale, che non va mai condiviso). Mai in chat, mai nel codice, mai in uno screenshot. Se un token è mai stato incollato in una chat, va annullato: su @BotFather scrivi `/token`, scegli il bot e genera un nuovo token; quello vecchio smette subito di funzionare.

## Deploy su Render (5 passi)

1. **Crea il bot (se non esiste già):** su Telegram apri @BotFather, scrivi `/newbot`, scegli nome visibile `Rainbow Service Shop` e username `RainbowServiceShopBot`. Conserva il token solo per il passo 3.
2. **Metti il progetto su Render:** crea un nuovo Web Service da questo progetto (Docker). Render legge `render.yaml` / `Dockerfile`.
3. **Inserisci i segreti su Render:** in *Environment* aggiungi `TELEGRAM_BOT_TOKEN` (incollalo solo lì), `SETUP_CODE` (un codice lungo scelto da te), e facoltativamente `OWNER_TELEGRAM_ID` e `OWNER_CHAT_ID` (il tuo ID Telegram, per diventare proprietario automaticamente e ricevere gli avvisi ordine).
4. **Imposta l'indirizzo pubblico:** dopo il primo deploy Render ti dà un URL HTTPS tipo `https://rainbow-service-shop.onrender.com`. Mettilo in `PUBLIC_URL` su Render e fai *Redeploy*.
5. **Collega il pulsante in Telegram:** su @BotFather scrivi `/setmenubutton`, scegli @RainbowServiceShopBot, incolla l'URL HTTPS di Render e come testo del pulsante `Negozio`. In alternativa `/newapp` crea un link diretto `t.me/RainbowServiceShopBot/negozio` con lo stesso URL.

## Primo avvio: crea il tuo accesso proprietario

1. Apri l'URL di Render (o il bot su Telegram) e tocca **Admin**.
2. Al primo avvio compare *Crea accesso proprietario*: inserisci il `SETUP_CODE` impostato su Render, il tuo nome, un nome utente e un PIN di almeno 4 cifre.
3. Solo tu, proprietario, vedi Prodotti, prezzi, Impostazioni, tutti i clienti e tutti gli ordini. I clienti normali non vedono nessuna sezione Admin.

Se hai impostato `OWNER_TELEGRAM_ID`, aprendo la mini app da Telegram con il tuo account diventi proprietario automaticamente.

## Test dei ruoli (5 minuti)

1. Admin → **Prodotti**: aggiungi `Prodotto di prova`, prezzo `1,00`, categoria `Test`, magazzino `5`.
2. Admin → **Team**: aggiungi un sotto-admin di prova (nome `Prova`, nome utente `prova`, PIN a scelta). Nota il suo codice venditore.
3. Esci dall'Admin, vai nel catalogo, metti il prodotto di prova nel carrello e fai un ordine scegliendo **Prova** come venditore.
4. Accedi come `prova`: deve vedere solo quell'ordine e quel cliente, e non deve poter creare prodotti né vedere le impostazioni.
5. Accedi come proprietario: devi vedere l'ordine tra tutti gli ordini.
6. Pulizia: elimina ordine, sotto-admin e prodotto di prova.

## Inserire i prodotti veri

Da Admin → Prodotti inserisci manualmente: nome, prezzo, prezzo barrato (facoltativo), descrizione, categoria, magazzino, foto (URL) e visibilità. Formato comodo per prepararteli prima:

```
Nome prodotto - 12,50 € - breve descrizione - Categoria - magazzino 10
```

## Sotto-admin e clienti

- Li crea solo il proprietario, da Admin → Team, con nome, nome utente e PIN.
- Un cliente diventa di un sotto-admin quando lo sceglie come venditore al momento dell'ordine, oppure quando il proprietario gli assegna un ordine da Admin → Ordini.
- Il sotto-admin vede solo i propri clienti e i loro ordini, può cambiarne lo stato, ma non può toccare prodotti, prezzi o impostazioni.
- Il proprietario può disattivare, resettare il PIN o eliminare un sotto-admin in qualsiasi momento.

## Avvisi ordine

Con `TELEGRAM_BOT_TOKEN` impostato, a ogni nuovo ordine il bot avvisa `OWNER_CHAT_ID` e, se noto, il chat ID del sotto-admin assegnato. Comandi del bot: `/start` apre il negozio, `/ordini` mostra gli ordini del cliente.

## Esecuzione locale

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # inserisci i tuoi valori, non condividere questo file
export $(grep -v '^#' .env | xargs)
uvicorn app:app --host 0.0.0.0 --port 8000
```

Apri http://localhost:8000 — in locale, senza Telegram, l'Admin funziona con nome utente e PIN.

## Limiti da conoscere

- **SQLite su Render free:** il disco è effimero, quindi prodotti e ordini possono perdersi a ogni redeploy o riavvio. Per un negozio vero aggiungi un Persistent Disk su Render (mount `/data`, `DATABASE_PATH=/data/shop.db`) o passa a un database esterno.
- **Pagamenti:** l'app registra l'ordine senza incassare. Il pagamento avviene al ritiro/consegna, salvo collegare in seguito un provider di pagamento.
- **Render free si addormenta** dopo un periodo senza visite: la prima apertura dopo la pausa può richiedere qualche decina di secondi.

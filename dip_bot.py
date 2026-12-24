"""
Dip Bot - paper trading for two tested strategies (no real money, no Binance account needed).

  Panic Dip : coins with $20M+ traded in the last 24h. Buy 6%   below the 24h low. +3% target, -10% stop,
              sell after 24h if neither. Up to 5 trades at once, 20% of the account each.
  Daily Dip : coins with $10M+ traded in the last 24h. Buy 5.5% below the 24h low. +3% target, -10% stop,
              sell after 24h if neither. Up to 10 trades at once, 10% each.

The rules, costs and fill assumptions are exactly the ones used in the backtest ("strict" version):
  - an order only counts as filled if the price trades 0.5% THROUGH it (so a bare touch is not a fill)
  - 0.15% fee on every buy and sell, plus 0.15% slippage on market-style fills (stop-loss and time exits)
  - a 15-minute candle that reaches both the stop and the target counts as the stop (pessimistic)
  - dollar-pegged coins and coins that barely move are skipped; one trade per coin per strategy
  - safety: after 3 stop-losses in one day (Lagos time) a strategy opens no new trades until the next day

It runs every 15 minutes on GitHub Actions, reads public Binance prices from data-api.binance.vision,
replays every 15-minute candle since the last run (so a late run misses nothing) and saves its state
in state.json. Telegram gets a message for every buy and sell and a scoreboard each evening.

Modes:  python dip_bot.py run | test | report | reset
Secrets (environment): TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, optional EMAIL_ADDRESS, EMAIL_APP_PASSWORD, EMAIL_TO
"""
import json, os, sys, time, math, csv, smtplib, ssl, urllib.request, urllib.parse, concurrent.futures as cf
from datetime import datetime, timedelta, timezone
from email.mime.text import MIMEText

# ----------------------------------------------------------------------------- settings
STRATEGIES = {
    "panic": dict(name="Panic Dip", deep=0.06, min_vol=20e6, tp=0.03, sl=0.10, hold=96, slots=5, start=100.0),
    "daily": dict(name="Daily Dip", deep=0.055, min_vol=10e6, tp=0.03, sl=0.10, hold=96, slots=10, start=100.0),
}
FEE = 0.0015               # per buy and per sell (strict; Binance's normal fee is 0.1%)
SLIP = 0.0015              # extra cost on market-style fills
THROUGH = 0.005            # price must trade 0.5% through the order before it counts as filled
MAX_STOPS_PER_DAY = int(os.environ.get("DIPBOT_MAX_STOPS", "3"))   # circuit breaker per strategy
PREFILTER_VOL = 3e6        # download candles for coins with at least this 24h volume now (the real $10M/$20M rules are checked per candle)
MIN_RANGE_24H = 0.006      # skip coins whose last-24h high/low range is under 0.6% (dollar-pegged coins)
REPORT_HOUR_LAGOS = 21     # evening scoreboard time (Lagos)
CANDLE_MS = 15 * 60 * 1000
WINDOW = 96                # 24 hours of 15-minute candles
MAX_CATCHUP = 900          # never replay more than ~9 days of candles in one run
API = os.environ.get("BINANCE_DATA_API", "https://data-api.binance.vision")
STATE_FILE = "state.json"
TRADES_FILE = "trades.csv"
LAGOS = timezone(timedelta(hours=1))

STABLE = {"USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "PAX", "EUR", "AEUR", "USD1", "EURI", "XUSD", "BFUSD",
          "PYUSD", "RLUSD", "USDE", "GBP", "AUD", "TRY", "BRL", "USDS", "SUSD", "UST", "USTC", "IDRT", "BIDR", "NGN",
          "RUB", "UAH", "ZAR", "JPY", "PAXG", "XAUT", "WBTC", "WBETH", "BETH", "BNSOL", "U", "USDT", "FRAX", "LUSD"}


# ----------------------------------------------------------------------------- small helpers
def log(*a):
    print(datetime.now(LAGOS).strftime("%H:%M:%S"), *a, flush=True)


def http_json(url, data=None, timeout=30, tries=3):
    for k in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers={"User-Agent": "dip-bot/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            if k == tries - 1: raise
            time.sleep(2 * (k + 1))


def lagos(ms):
    return datetime.fromtimestamp(ms / 1000, LAGOS)


def money(x):
    return f"${x:,.2f}"


def pct(x):
    return f"{x * 100:+.2f}%"


def fmt_price(p):
    if p >= 100: return f"{p:,.2f}"
    if p >= 1: return f"{p:.4f}"
    return f"{p:.6g}"


# ----------------------------------------------------------------------------- market data
def get_tickers():
    """24h volume (USDT) for every USDT pair."""
    rows = http_json(f"{API}/api/v3/ticker/24hr?type=MINI")
    out = {}
    for r in rows:
        s = r["symbol"]
        if not s.endswith("USDT"): continue
        base = s[:-4]
        if base in STABLE or base.endswith(("UP", "DOWN", "BULL", "BEAR")): continue
        try: out[s] = float(r["quoteVolume"])
        except Exception: pass
    return out


def get_klines(symbol, limit):
    """Closed 15-minute candles: list of [open_ms, o, h, l, c, quote_volume]."""
    raw = http_json(f"{API}/api/v3/klines?symbol={urllib.parse.quote(symbol)}&interval=15m&limit={min(1000, limit)}")
    now = int(time.time() * 1000)
    return [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])] for k in raw if int(k[6]) < now]


# ----------------------------------------------------------------------------- state
def new_state(now_ms):
    return {"version": 1, "started_ms": now_ms, "last_t": None, "btc_start": None, "report_date": "",
            "tg_offset": 0, "accounts": {k: {"cash": v["start"], "open": [], "closed": 0, "wins": 0, "losses": 0,
                                               "pnl": 0.0, "stop_day": "", "stops_today": 0, "paused_day": ""}
                                           for k, v in STRATEGIES.items()},
            "today": {"date": "", "events": []}}


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f: return json.load(f)
    return None


def save_state(st):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f: json.dump(st, f, indent=1)
    os.replace(tmp, STATE_FILE)


def log_trade(row):
    new = not os.path.exists(TRADES_FILE)
    with open(TRADES_FILE, "a", newline="") as f:
        w = csv.writer(f)
        if new: w.writerow(["strategy", "coin", "bought_lagos", "buy_price", "sold_lagos", "sell_price", "reason",
                            "amount_usd", "profit_usd", "return_pct"])
        w.writerow(row)


# ----------------------------------------------------------------------------- the trading logic (mirrors the backtest)
def entry_signal(cfg, candles, i):
    """Order level and fill price for candle i, using only the 96 candles before it."""
    if i < WINDOW: return None
    prev = candles[i - WINDOW:i]
    low24 = min(c[3] for c in prev); high24 = max(c[2] for c in prev); vol24 = sum(c[5] for c in prev)
    if vol24 < cfg["min_vol"] or high24 / low24 - 1 < MIN_RANGE_24H: return None
    level = low24 * (1 - cfg["deep"])
    o, h, l, c = candles[i][1:5]
    if l <= level * (1 - THROUGH):
        return dict(level=level, low24=low24, price=min(o, level), vol24=vol24)
    return None


def exit_check(pos, candle, idx_since_entry):
    """Exit price and reason for a later candle, or None. Same order of checks as the backtest."""
    o, h, l, c = candle[1:5]
    stop, tgt = pos["stop"], pos["target"]
    if o <= stop: return o * (1 - SLIP), "stop-loss"
    if o >= tgt: return o, "target"
    if l <= stop: return stop * (1 - SLIP), "stop-loss"
    if h >= tgt: return tgt, "target"
    if idx_since_entry >= pos["hold"]: return c * (1 - SLIP), "24h time limit"
    return None


def net_return(buy, sell):
    return sell * (1 - FEE) / (buy * (1 + FEE)) - 1


def process(st, data, messages):
    """Replay every closed candle newer than st['last_t'] across all coins, in time order."""
    last_t = st["last_t"]
    index = {s: {c[0]: k for k, c in enumerate(cs)} for s, cs in data.items()}
    times = sorted({c[0] for cs in data.values() for c in cs if c[0] > last_t})
    if len(times) > MAX_CATCHUP: times = times[-MAX_CATCHUP:]
    for T in times:
        day = lagos(T).strftime("%Y-%m-%d")
        for key, cfg in STRATEGIES.items():
            acc = st["accounts"][key]
            if acc["stop_day"] != day: acc["stop_day"] = day; acc["stops_today"] = 0
            # 1) work out exits on this candle (cash comes back after this candle, as in the backtest)
            exiting = []
            for pos in acc["open"]:
                k = index.get(pos["symbol"], {}).get(T)
                if k is None or T <= pos["entry_t"]: continue
                n_since = (T - pos["entry_t"]) // CANDLE_MS
                r = exit_check(pos, data[pos["symbol"]][k], n_since)
                if r: exiting.append((pos, r[0], r[1]))
            # 2) new entries on this candle
            if acc["stops_today"] < MAX_STOPS_PER_DAY:
                cands = []
                for s, cs in data.items():
                    k = index[s].get(T)
                    if k is None: continue
                    sig = entry_signal(cfg, cs, k)
                    if sig: cands.append((sig["vol24"], s, k, sig))
                for _, s, k, sig in sorted(cands, reverse=True):
                    if len(acc["open"]) >= cfg["slots"] or any(p["symbol"] == s for p in acc["open"]): continue
                    equity = acc["cash"] + sum(p["amount"] for p in acc["open"])
                    amount = min(acc["cash"], equity / cfg["slots"])
                    if amount < 0.01: continue
                    px = sig["price"]
                    pos = dict(symbol=s, entry_t=T, entry_px=px, amount=amount, level=sig["level"], low24=sig["low24"],
                               target=px * (1 + cfg["tp"]), stop=px * (1 - cfg["sl"]), hold=cfg["hold"])
                    acc["cash"] -= amount; acc["open"].append(pos)
                    messages.append(("buy", key, pos))
                    if data[s][k][3] <= pos["stop"]:            # crashed straight through the stop in the same candle
                        exiting.append((pos, pos["stop"] * (1 - SLIP), "stop-loss"))
            # 3) apply exits
            for pos, px, why in exiting:
                if pos not in acc["open"]: continue
                ret = net_return(pos["entry_px"], px); profit = pos["amount"] * ret
                acc["cash"] += pos["amount"] + profit; acc["open"].remove(pos)
                acc["closed"] += 1; acc["pnl"] += profit
                if profit > 0: acc["wins"] += 1
                else: acc["losses"] += 1
                if why == "stop-loss":
                    acc["stops_today"] += 1
                    if acc["stops_today"] == MAX_STOPS_PER_DAY:
                        acc["paused_day"] = day; messages.append(("pause", key, day))
                done = dict(pos, exit_t=T, exit_px=px, reason=why, ret=ret, profit=profit)
                messages.append(("sell", key, done))
                log_trade([cfg["name"], pos["symbol"], lagos(pos["entry_t"]).strftime("%Y-%m-%d %H:%M"), f"{pos['entry_px']:.8g}",
                           lagos(T).strftime("%Y-%m-%d %H:%M"), f"{px:.8g}", why, f"{pos['amount']:.2f}", f"{profit:.4f}", f"{ret*100:.2f}"])
                if st["today"]["date"] != day: st["today"] = {"date": day, "events": []}
                st["today"]["events"].append([key, round(profit, 4)])
        st["last_t"] = T
    return len(times)


# ----------------------------------------------------------------------------- valuation and messages
def account_value(acc, last_price):
    v = acc["cash"]
    for p in acc["open"]:
        px = last_price.get(p["symbol"], p["entry_px"])
        v += p["amount"] * (1 + net_return(p["entry_px"], px * (1 - SLIP)))
    return v


def trade_text(kind, key, x):
    name = STRATEGIES[key]["name"]
    if kind == "buy":
        return (f"🟢 <b>{name} BUY {x['symbol'][:-4]}</b> at {fmt_price(x['entry_px'])} "
                f"(dip {(1 - x['entry_px'] / x['low24']) * 100:.1f}% below its 24h low)\n"
                f"   Size {money(x['amount'])} · target {fmt_price(x['target'])} (+3%) · stop {fmt_price(x['stop'])} (−10%) · "
                f"sell by {lagos(x['entry_t'] + 96 * CANDLE_MS).strftime('%a %H:%M')}")
    if kind == "sell":
        icon = "✅" if x["profit"] > 0 else "🔴"
        held = (x["exit_t"] - x["entry_t"]) / 3600000
        return (f"{icon} <b>{name} SELL {x['symbol'][:-4]}</b> at {fmt_price(x['exit_px'])} – {x['reason']}\n"
                f"   {pct(x['ret'])} after costs = {'+' if x['profit'] >= 0 else '−'}{money(abs(x['profit']))} · held {held:.1f}h")
    if kind == "pause":
        return f"⏸ <b>{name}</b>: 3 stop-losses today – no new trades until tomorrow (safety rule)."
    return str(x)


def scoreboard(st, last_price, title="📊 Dip Bot scoreboard"):
    days = (time.time() * 1000 - st["started_ms"]) / 86400000
    lines = [f"<b>{title}</b> – paper trading, day {max(1, math.ceil(days))}", ""]
    total = 0.0; start_total = 0.0
    for key, cfg in STRATEGIES.items():
        acc = st["accounts"][key]; v = account_value(acc, last_price); total += v; start_total += cfg["start"]
        wr = f"{acc['wins']}/{acc['closed']} won" if acc["closed"] else "no trades yet"
        lines.append(f"<b>{cfg['name']}</b>: {money(v)} ({pct(v / cfg['start'] - 1)}) · {wr} · open {len(acc['open'])}")
    lines.append(f"<b>Dip Duo (both)</b>: {money(total)} ({pct(total / start_total - 1)})")
    if st.get("btc_start") and last_price.get("BTCUSDT"):
        lines.append(f"Bitcoin since start: {pct(last_price['BTCUSDT'] / st['btc_start'] - 1)}")
    today = st.get("today", {}); ev = today.get("events", []) if today.get("date") == datetime.now(LAGOS).strftime("%Y-%m-%d") else []
    if ev:
        lines.append(f"Today: {len(ev)} trades closed, {'+' if sum(e[1] for e in ev) >= 0 else '−'}{money(abs(sum(e[1] for e in ev)))}")
    else:
        lines.append("Today: no trades closed (quiet days are normal – the bot waits for real panics)")
    opens = [p for acc in st["accounts"].values() for p in acc["open"]]
    if opens:
        lines.append(""); lines.append("<b>Open trades</b>:")
        for key, cfg in STRATEGIES.items():
            for p in st["accounts"][key]["open"]:
                now_px = last_price.get(p["symbol"], p["entry_px"])
                lines.append(f"   {cfg['name']} {p['symbol'][:-4]}: bought {fmt_price(p['entry_px'])}, now {fmt_price(now_px)} ({pct(now_px / p['entry_px'] - 1)})")
    lines.append(""); lines.append("Backtest guide: about +1% a month on average, with flat or losing weeks along the way.")
    return "\n".join(lines)


def send_telegram(text):
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if os.environ.get("DIPBOT_DRY_RUN") or not token or not chat:
        log("[telegram]", text.replace("\n", " | ")[:300]); return True
    for chunk in [text[i:i + 3900] for i in range(0, len(text), 3900)]:
        try:
            http_json(f"https://api.telegram.org/bot{token}/sendMessage",
                      data=urllib.parse.urlencode({"chat_id": chat, "text": chunk, "parse_mode": "HTML",
                                                   "disable_web_page_preview": "true"}).encode())
        except Exception as e:
            log("Telegram failed:", e); return False
    return True


def send_email(subject, html_text):
    user, pwd = os.environ.get("EMAIL_ADDRESS"), os.environ.get("EMAIL_APP_PASSWORD")
    to = os.environ.get("EMAIL_TO") or user
    if not user or not pwd: return False
    if os.environ.get("DIPBOT_DRY_RUN"): log("[email]", subject); return True
    msg = MIMEText("<div style='font-family:Arial,sans-serif;font-size:14px'>" + html_text.replace("\n", "<br>") + "</div>", "html")
    msg["Subject"], msg["From"], msg["To"] = subject, user, to
    try:
        with smtplib.SMTP_SSL(os.environ.get("SMTP_HOST", "smtp.gmail.com"), int(os.environ.get("SMTP_PORT", "465")),
                              context=ssl.create_default_context()) as s:
            s.login(user, pwd); s.sendmail(user, [x.strip() for x in to.split(",")], msg.as_string())
        return True
    except Exception as e:
        log("Email failed:", e); return False


def read_commands(st, last_price):
    """Answer /status and /open sent to the bot since the last run."""
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat or os.environ.get("DIPBOT_DRY_RUN"): return
    try:
        r = http_json(f"https://api.telegram.org/bot{token}/getUpdates?timeout=0&offset={st.get('tg_offset', 0)}")
    except Exception as e:
        log("getUpdates failed:", e); return
    for u in r.get("result", []):
        st["tg_offset"] = u["update_id"] + 1
        m = u.get("message") or {}
        if str(m.get("chat", {}).get("id")) != str(chat): continue
        txt = (m.get("text") or "").strip().lower()
        if txt.startswith("/status") or txt.startswith("/open") or txt.startswith("/score"):
            send_telegram(scoreboard(st, last_price, "📊 Dip Bot status"))


# ----------------------------------------------------------------------------- modes
def collect(st, tickers):
    held = {p["symbol"] for acc in st["accounts"].values() for p in acc["open"]}
    syms = sorted({s for s, v in tickers.items() if v >= PREFILTER_VOL} | held | {"BTCUSDT"})
    n_new = 1 if st["last_t"] is None else max(1, int((time.time() * 1000 - st["last_t"]) // CANDLE_MS) + 1)
    limit = min(1000, WINDOW + min(n_new, MAX_CATCHUP) + 2)
    data = {}
    def one(s):
        try: return s, get_klines(s, limit)
        except Exception as e: log("candles failed", s, e); return s, None
    with cf.ThreadPoolExecutor(8) as ex:
        for s, cs in ex.map(one, syms):
            if cs: data[s] = cs
    return data


def run(mode):
    now_ms = int(time.time() * 1000)
    st = load_state()
    if mode == "reset" or st is None:
        st = new_state(now_ms)
        for f in (TRADES_FILE,):
            if mode == "reset" and os.path.exists(f): os.remove(f)
    tickers = get_tickers()
    data = collect(st, tickers)
    last_price = {s: cs[-1][4] for s, cs in data.items() if cs}
    if st["last_t"] is None:                         # first run: start from now, no backfilling
        st["last_t"] = max(cs[-1][0] for cs in data.values())
        st["btc_start"] = last_price.get("BTCUSDT")
        send_telegram("🚀 <b>Dip Bot started</b> – paper trading with two pretend $100 accounts (Panic Dip and Daily Dip).\n"
                      f"Watching {sum(1 for s in data if s != 'BTCUSDT')} liquid coins every 15 minutes. "
                      "You'll get a message for every buy and sell, and a scoreboard each evening around 21:00.\n"
                      "Send /status any time for the latest numbers (answered within 15 minutes).")
        save_state(st)
        if mode not in ("test",): return
    if mode == "test":
        msg = [f"🧪 <b>Dip Bot test</b> (nothing is traded)",
               f"✅ Binance price data: {len(tickers)} USDT coins found, {len(data)} liquid ones downloaded",
               f"✅ Bitcoin now {fmt_price(last_price.get('BTCUSDT', 0))}"]
        # how close each coin is to triggering right now
        close = []
        for s, cs in data.items():
            if len(cs) < WINDOW + 1 or s == "BTCUSDT": continue
            prev = cs[-WINDOW - 1:-1]; low24 = min(c[3] for c in prev); vol24 = sum(c[5] for c in prev)
            if vol24 < 10e6: continue
            close.append((cs[-1][4] / (low24 * (1 - 0.055)) - 1, s, low24, cs[-1][4]))
        close.sort()
        if close:
            msg.append("Closest coins to a Daily Dip buy right now:")
            for d, s, low24, px in close[:5]:
                msg.append(f"   {s[:-4]}: price {fmt_price(px)}, buy level {fmt_price(low24 * 0.945)} ({d * 100:.1f}% away)")
        ok_mail = send_email("Dip Bot test email", "This is a test email from your Dip Bot. Daily scoreboards will arrive like this.")
        msg.append("✅ Test e-mail sent" if ok_mail else "ℹ️ E-mail not set up (optional)")
        send_telegram("\n".join(msg)); save_state(st); return
    messages = []
    n = process(st, data, messages)
    log(f"processed {n} new 15-minute candles across {len(data)} coins; {len(messages)} events")
    if messages:
        text = "\n\n".join(trade_text(*m) for m in messages[:40])
        if len(messages) > 40: text += f"\n\n…and {len(messages) - 40} more (see trades.csv)."
        send_telegram(text)
    read_commands(st, last_price)
    now_l = datetime.now(LAGOS)
    if mode == "report" or (now_l.hour >= REPORT_HOUR_LAGOS and st.get("report_date") != now_l.strftime("%Y-%m-%d")):
        board = scoreboard(st, last_price)
        send_telegram(board); send_email(f"Dip Bot scoreboard {now_l.strftime('%d %b %Y')}", board)
        if mode != "report": st["report_date"] = now_l.strftime("%Y-%m-%d")
    save_state(st)


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "run")

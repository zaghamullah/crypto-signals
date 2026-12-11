"""
Crypto Signal Bot v2 - RUN-ONCE version for GitHub Actions (no pip packages).
Scans the top Binance USDT coins, sends styled Telegram alerts, and reports
when each signal hits its Stop-Loss or Target.

NOT financial advice. Never places orders. Signals can be wrong.

Secrets (never commit them): env vars TELEGRAM_TOKEN / TELEGRAM_CHAT_ID
(or a local secrets.json with the same keys).
"""
import html
import json
import os
import statistics
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# ---------------- settings ----------------
TOP_N = 100              # top coins by 24h USDT volume
INTERVAL = "1h"          # signal timeframe: 15m, 1h, 4h, 1d
MIN_SCORE = 3            # |score| needed for a signal (max 5)
MAX_ALERTS = 25          # max new signals per run (strongest first)
WORKERS = 8
EXPIRE_HOURS = 72        # close a trade as "expired" after this long
STABLES = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "USDE", "USD1", "XUSD",
           "PYUSD", "EUR", "AEUR", "EURI", "UST", "USDS", "BFUSD", "RLUSD"}
HOSTS = ["https://data-api.binance.vision", "https://api.binance.com"]
# ------------------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(HERE, "state.json")


def load_secrets():
    token, chat = os.getenv("TELEGRAM_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    path = os.path.join(HERE, "secrets.json")
    if (not token or not chat) and os.path.exists(path):
        with open(path) as f:
            d = json.load(f)
        token, chat = token or d.get("TELEGRAM_TOKEN"), chat or d.get("TELEGRAM_CHAT_ID")
    return token, chat


TOKEN, CHAT_ID = load_secrets()


# ---------------- network ----------------
def http_json(url, data=None):
    req = urllib.request.Request(url, headers={"User-Agent": "signal-bot"})
    if data is not None:
        req.data = json.dumps(data).encode()
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode())


def binance(path):
    err = None
    for host in HOSTS:
        try:
            return http_json(host + path)
        except Exception as e:
            err = e
    raise err


def get_klines(symbol, interval, limit=300):
    rows = binance(f"/api/v3/klines?symbol={symbol}&interval={interval}&limit={limit}")
    return {
        "high": [float(r[2]) for r in rows],
        "low": [float(r[3]) for r in rows],
        "close": [float(r[4]) for r in rows],
        "volume": [float(r[5]) for r in rows],
    }


def get_top_symbols(n=TOP_N):
    out = []
    for r in binance("/api/v3/ticker/24hr"):
        sym = r["symbol"]
        if not sym.endswith("USDT") or sym[:-4] in STABLES or float(r["lastPrice"]) <= 0:
            continue
        out.append((float(r["quoteVolume"]), sym))
    out.sort(reverse=True)
    return [s for _, s in out[:n]]


def send_telegram(text):
    if not TOKEN or not CHAT_ID:
        print("[Telegram not configured]\n" + text)
        return
    try:
        http_json(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                  {"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True})
    except Exception as e:
        print("Telegram error:", e)


def send_long(blocks, header="", footer=""):
    """Split into several Telegram messages (limit 4096 chars)."""
    chunk = header
    for b in blocks:
        if len(chunk) + len(b) + len(footer) > 3700:
            send_telegram(chunk.strip())
            chunk = ""
        chunk += "\n\n" + b if chunk else b
    send_telegram((chunk + "\n\n" + footer).strip())


# ---------------- indicators ----------------
def ema(values, span):
    a, out = 2 / (span + 1), [values[0]]
    for v in values[1:]:
        out.append(a * v + (1 - a) * out[-1])
    return out


def rsi(close, n=14):
    up = down = 0.0
    a = 1 / n
    out = [50.0]
    for i in range(1, len(close)):
        d = close[i] - close[i - 1]
        up = (1 - a) * up + a * max(d, 0)
        down = (1 - a) * down + a * max(-d, 0)
        out.append(100.0 if down == 0 else 100 - 100 / (1 + up / down))
    return out


def analyze(k):
    c, v = k["close"], k["volume"]
    macd = [x - y for x, y in zip(ema(c, 12), ema(c, 26))]
    sig = ema(macd, 9)
    e50, e200 = ema(c, 50)[-1], ema(c, 200)[-1]
    r = rsi(c)[-1]
    w = c[-20:]
    ma, sd = statistics.mean(w), statistics.pstdev(w)
    lower, upper = ma - 2 * sd, ma + 2 * sd
    atr = statistics.mean(h - l for h, l in zip(k["high"][-14:], k["low"][-14:]))

    score, why = 0, []
    if r < 30:
        score += 1; why.append(f"RSI {r:.0f} (oversold)")
    elif r > 70:
        score -= 1; why.append(f"RSI {r:.0f} (overbought)")
    if macd[-2] <= sig[-2] and macd[-1] > sig[-1]:
        score += 1; why.append("MACD bullish cross")
    elif macd[-2] >= sig[-2] and macd[-1] < sig[-1]:
        score -= 1; why.append("MACD bearish cross")
    if e50 > e200:
        score += 1; why.append("Uptrend (EMA50 above EMA200)")
    else:
        score -= 1; why.append("Downtrend (EMA50 below EMA200)")
    if c[-1] < lower:
        score += 1; why.append("Price below lower Bollinger band")
    elif c[-1] > upper:
        score -= 1; why.append("Price above upper Bollinger band")
    if v[-1] > 1.5 * statistics.mean(v[-20:]):
        score += 1 if c[-1] > c[-2] else -1
        why.append("High volume move")
    return score, why, c[-1], atr


# ---------------- formatting ----------------
def fmt(p):
    if p >= 1000:
        s = f"{p:,.2f}"
    elif p >= 1:
        s = f"{p:.4f}"
    elif p >= 0.01:
        s = f"{p:.5f}"
    else:
        s = f"{p:.8f}"
    return s.rstrip("0").rstrip(".") if "." in s else s


def pair(sym):
    return f"{sym[:-4]}/USDT"


def pct(a, b):
    return (a - b) / b * 100


def bar(score):
    n = min(abs(score), 5)
    return "▰" * n + "▱" * (5 - n)


def dur(seconds):
    m = int(seconds // 60)
    d, rem = divmod(m, 1440)
    h, mm = divmod(rem, 60)
    return (f"{d}d " if d else "") + (f"{h}h " if h or d else "") + f"{mm}m"


def record_line(stats):
    done = stats["tp"] + stats["sl"] + stats["exp"]
    if not done:
        return ""
    decided = stats["tp"] + stats["sl"]
    wr = f" · Win rate {stats['tp'] / decided * 100:.0f}%" if decided else ""
    return (f"📊 <b>Record:</b> ✅ {stats['tp']}  ❌ {stats['sl']}  ⌛ {stats['exp']}{wr}\n"
            f"💼 Net P/L (sum of trades): <b>{stats['pnl']:+.2f}%</b>")


def signal_block(t):
    buy = t["side"] == "BUY"
    head = ("🟢 <b>BUY" if buy else "🔴 <b>SELL") + f" · {pair(t['sym'])}</b>"
    sl_p, tp_p = pct(t["sl"], t["entry"]), pct(t["tp"], t["entry"])
    why = "\n".join("   • " + html.escape(x) for x in t["why"])
    return (f"{head}\n"
            f"💰 Entry: <code>{fmt(t['entry'])}</code>\n"
            f"🛑 Stop-loss: <code>{fmt(t['sl'])}</code> ({sl_p:+.2f}%)\n"
            f"🎯 Target: <code>{fmt(t['tp'])}</code> ({tp_p:+.2f}%)\n"
            f"⚖️ Risk : Reward = 1 : 2\n"
            f"💪 Strength: {bar(t['score'])} {abs(t['score'])}/5\n"
            f"📝 Why:\n{why}")


def result_block(t, kind, exit_price, pnl, stats):
    pair_s = pair(t["sym"])
    if kind == "tp":
        head = f"✅ <b>TARGET HIT · {pair_s}</b> ({t['side']})"
    elif kind == "sl":
        head = f"❌ <b>STOP-LOSS HIT · {pair_s}</b> ({t['side']})"
    else:
        head = f"⌛ <b>TRADE EXPIRED · {pair_s}</b> ({t['side']})"
    return (f"{head}\n"
            f"➡️ Entry: <code>{fmt(t['entry'])}</code>\n"
            f"⬅️ Exit: <code>{fmt(exit_price)}</code>\n"
            f"📈 Result: <b>{pnl:+.2f}%</b>\n"
            f"⏱ Duration: {dur(time.time() - t['time'])}")


# ---------------- state ----------------
def load_state():
    try:
        with open(STATE_FILE) as f:
            st = json.load(f)
    except Exception:
        st = {}
    if "signals" not in st:                      # migrate from the old flat format
        st = {"signals": {k: v for k, v in st.items() if isinstance(v, str)}}
    st.setdefault("open", {})
    st.setdefault("stats", {"tp": 0, "sl": 0, "exp": 0, "pnl": 0.0})
    return st


# ---------------- trade tracking ----------------
def check_trade(item):
    """Walk 5m candles since entry; first of SL / TP wins (SL if same candle)."""
    sym, t = item
    try:
        start = (int(t["time"] // 300) + 1) * 300 * 1000   # next 5m boundary
        rows = binance(f"/api/v3/klines?symbol={sym}&interval=5m&startTime={start}&limit=1000")
    except Exception as e:
        print(f"{sym} result-check error: {e}", flush=True)
        return sym, None
    buy = t["side"] == "BUY"
    last = t["entry"]
    for r in rows:
        hi, lo, last = float(r[2]), float(r[3]), float(r[4])
        hit_sl = lo <= t["sl"] if buy else hi >= t["sl"]
        hit_tp = hi >= t["tp"] if buy else lo <= t["tp"]
        if hit_sl:
            return sym, ("sl", t["sl"])
        if hit_tp:
            return sym, ("tp", t["tp"])
    if time.time() - t["time"] > EXPIRE_HOURS * 3600:
        return sym, ("exp", last)
    return sym, None


def update_open_trades(st):
    items = list(st["open"].items())
    if not items:
        return
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        outcomes = list(ex.map(check_trade, items))
    blocks = []
    for sym, res in outcomes:
        if not res:
            continue
        kind, exit_p = res
        t = st["open"].pop(sym)
        pnl = pct(exit_p, t["entry"]) if t["side"] == "BUY" else pct(t["entry"], exit_p)
        st["stats"][kind] += 1
        st["stats"]["pnl"] = round(st["stats"]["pnl"] + pnl, 4)
        blocks.append(result_block(t, kind, exit_p, pnl, st["stats"]))
        print(f"{sym} closed: {kind} {pnl:+.2f}%", flush=True)
    if blocks:
        send_long(blocks, header=f"📣 <b>Trade results</b> · {len(blocks)} closed",
                  footer=record_line(st["stats"]))


# ---------------- scanning ----------------
def check(sym):
    try:
        k = get_klines(sym, INTERVAL)
        if len(k["close"]) < 210:           # too new for EMA200
            return sym, None
        return sym, analyze(k)
    except Exception as e:
        print(f"{sym} error: {e}", flush=True)
        return sym, "error"


def main():
    st = load_state()
    update_open_trades(st)                  # 1) report SL/TP results first

    symbols = get_top_symbols()             # 2) scan for new signals
    print(f"Analyzing {len(symbols)} coins ({INTERVAL})", flush=True)
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(check, symbols))

    old_sig, new_sig, fresh, errors = st["signals"], {}, [], 0
    for sym, r in results:
        if r == "error":
            errors += 1
            if sym in old_sig:
                new_sig[sym] = old_sig[sym]
            continue
        if r is None:
            continue
        score, why, price, atr = r
        side = "BUY" if score >= MIN_SCORE else "SELL" if score <= -MIN_SCORE else None
        if side is None:
            continue
        if old_sig.get(sym) == side or sym in st["open"]:
            if sym in old_sig:
                new_sig[sym] = old_sig[sym]
            continue
        fresh.append((abs(score), sym, side, score, why, price, atr))

    fresh.sort(reverse=True)
    sent_now = fresh[:MAX_ALERTS]
    blocks = []
    for _, sym, side, score, why, price, atr in sent_now:
        sl = price - 1.5 * atr if side == "BUY" else price + 1.5 * atr
        tp = price + 3 * atr if side == "BUY" else price - 3 * atr
        t = {"sym": sym, "side": side, "entry": price, "sl": sl, "tp": tp,
             "score": score, "why": why, "time": time.time()}
        st["open"][sym] = {k: t[k] for k in ("side", "entry", "sl", "tp", "time")} | {"sym": sym}
        new_sig[sym] = side
        blocks.append(signal_block(t))

    if blocks:
        more = f" · {len(fresh) - len(sent_now)} more next run" if len(fresh) > len(sent_now) else ""
        header = (f"📡 <b>{len(blocks)} new signal{'s' if len(blocks) > 1 else ''}</b> · "
                  f"{INTERVAL} · Top {len(symbols)} Binance{more}\n"
                  f"🕒 {time.strftime('%H:%M UTC', time.gmtime())}")
        footer = ((record_line(st["stats"]) + "\n\n") if record_line(st["stats"]) else "") + \
                 "⚠️ <i>Not financial advice. Signals can be wrong.</i>"
        send_long(blocks, header=header, footer=footer)

    st["signals"] = new_sig
    print(f"new signals: {len(blocks)}, open trades: {len(st['open'])}, errors: {errors}", flush=True)
    with open(STATE_FILE, "w") as f:
        json.dump(st, f, indent=1, sort_keys=True)
    if errors > len(symbols) // 2:
        sys.exit(1)


if __name__ == "__main__":
    main()

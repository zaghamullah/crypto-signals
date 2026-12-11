"""
Crypto Signal Bot - RUN-ONCE version for GitHub Actions (no pip packages).
Binance public data + Telegram alerts. NOT financial advice. Never places orders.

Secrets (never commit them to GitHub):
  Option A: environment variables TELEGRAM_TOKEN and TELEGRAM_CHAT_ID
  Option B: a file named secrets.json next to this script:
            {"TELEGRAM_TOKEN": "123:ABC", "TELEGRAM_CHAT_ID": "123456789"}
            (add secrets.json to .gitignore)
"""
import json
import os
import sys
import statistics
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor

TOP_N = 100              # top coins by 24h USDT trading volume on Binance
MAX_ALERTS = 25          # max new signals per run (strongest first); rest go next run
WORKERS = 8              # parallel requests
STABLES = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "USDE", "USD1", "XUSD",
           "PYUSD", "EUR", "AEUR", "EURI", "UST", "USDS", "BFUSD", "RLUSD"}
INTERVAL = "1h"          # 15m, 1h, 4h, 1d
CHECK_EVERY_SEC = 300
MIN_SCORE = 3            # |score| needed to alert (max 5)
HOSTS = ["https://data-api.binance.vision", "https://api.binance.com"]


def load_secrets():
    token, chat = os.getenv("TELEGRAM_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "secrets.json")
    if (not token or not chat) and os.path.exists(path):
        with open(path) as f:
            d = json.load(f)
        token, chat = token or d.get("TELEGRAM_TOKEN"), chat or d.get("TELEGRAM_CHAT_ID")
    return token, chat


TOKEN, CHAT_ID = load_secrets()


def http_json(url, data=None):
    req = urllib.request.Request(url, headers={"User-Agent": "signal-bot"})
    if data is not None:
        req.data = json.dumps(data).encode()
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode())


def get_klines(symbol, interval, limit=300):
    err = None
    for host in HOSTS:
        try:
            rows = http_json(f"{host}/api/v3/klines?symbol={symbol}&interval={interval}&limit={limit}")
            return {
                "high": [float(r[2]) for r in rows],
                "low": [float(r[3]) for r in rows],
                "close": [float(r[4]) for r in rows],
                "volume": [float(r[5]) for r in rows],
            }
        except Exception as e:
            err = e
    raise err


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
        score += 1; why.append("Uptrend (EMA50 > EMA200)")
    else:
        score -= 1; why.append("Downtrend (EMA50 < EMA200)")
    if c[-1] < lower:
        score += 1; why.append("Price below lower Bollinger band")
    elif c[-1] > upper:
        score -= 1; why.append("Price above upper Bollinger band")
    if v[-1] > 1.5 * statistics.mean(v[-20:]):
        score += 1 if c[-1] > c[-2] else -1
        why.append("High volume move")
    return score, why, c[-1], atr


def send_telegram(text):
    if not TOKEN or not CHAT_ID:
        print("[Telegram not configured]\n" + text)
        return
    try:
        http_json(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                  {"chat_id": CHAT_ID, "text": text})
    except Exception as e:
        print("Telegram error:", e)


STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def get_top_symbols(n=TOP_N):
    err = None
    for host in HOSTS:
        try:
            rows = http_json(f"{host}/api/v3/ticker/24hr")
            out = []
            for r in rows:
                sym = r["symbol"]
                if not sym.endswith("USDT"):
                    continue
                if sym[:-4] in STABLES:
                    continue
                if float(r["lastPrice"]) <= 0:
                    continue
                out.append((float(r["quoteVolume"]), sym))
            out.sort(reverse=True)
            return [sym for _, sym in out[:n]]
        except Exception as e:
            err = e
    raise err


def check(sym):
    try:
        k = get_klines(sym, INTERVAL)
        if len(k["close"]) < 210:      # too new: EMA200 would be meaningless
            return sym, None
        return sym, analyze(k)
    except Exception as e:
        print(f"{sym} error: {e}", flush=True)
        return sym, "error"


def send_long(text):
    """Telegram limit is 4096 chars: split on blank lines."""
    chunk = ""
    for block in text.split("\n\n"):
        if len(chunk) + len(block) + 2 > 3800:
            send_telegram(chunk)
            chunk = ""
        chunk += block + "\n\n"
    if chunk.strip():
        send_telegram(chunk)


def main():
    symbols = get_top_symbols()
    print(f"Analyzing {len(symbols)} coins ({INTERVAL})", flush=True)
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(check, symbols))

    last = load_state()
    errors = sum(1 for _, r in results if r == "error")
    new_state, fresh = {}, []
    for sym, r in results:
        if r == "error":                      # keep old state on failure
            if sym in last:
                new_state[sym] = last[sym]
            continue
        if r is None:
            continue
        score, why, price, atr = r
        side = "BUY" if score >= MIN_SCORE else "SELL" if score <= -MIN_SCORE else None
        if side is None:
            continue
        if last.get(sym) == side:
            new_state[sym] = side             # already alerted, stay quiet
        else:
            fresh.append((abs(score), sym, side, score, why, price, atr))

    fresh.sort(reverse=True)
    sent_now = fresh[:MAX_ALERTS]
    for _, sym, side, *_ in sent_now:
        new_state[sym] = side                 # unsent ones are retried next run

    if sent_now:
        parts = [f"{len(sent_now)} new signal(s) | {INTERVAL} | top {len(symbols)} Binance coins"
                 + (f" | {len(fresh) - len(sent_now)} more next run" if len(fresh) > len(sent_now) else "")]
        for _, sym, side, score, why, price, atr in sent_now:
            sl = price - 1.5 * atr if side == "BUY" else price + 1.5 * atr
            tp = price + 3 * atr if side == "BUY" else price - 3 * atr
            parts.append(f"{side} {sym}  score {score}/5\nPrice {price:.6g} | SL {sl:.6g} | TP {tp:.6g}\n"
                         + ", ".join(why))
        parts.append("Not financial advice. Signals can be wrong.")
        send_long("\n\n".join(parts))

    print(f"signals sent: {len(sent_now)}, errors: {errors}", flush=True)
    with open(STATE_FILE, "w") as f:
        json.dump(new_state, f, indent=1, sort_keys=True)
    if errors > len(symbols) // 2:
        sys.exit(1)


if __name__ == "__main__":
    main()

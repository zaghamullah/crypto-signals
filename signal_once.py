"""
Crypto Signal Bot v4 - confluence strategy (GitHub Actions, run-once, no pip packages)

Pipeline every run:
  1. Top-N Binance USDT coins by volume.
  2. STAGE 1 - full technical + SMC score of the 1h CLOSED candles (-88..+88):
       Trend, Momentum, Levels/Volatility, Volume/Flow, Candle patterns, ICT/SMC.
  3. STAGE 2 - strongest candidates only:
       * top-down multi-timeframe check: 1M,1w,1d | 12h,4h | 30m,15m,5m | 3m,1m | 1s
       * order-book imbalance, futures funding / open interest / long-short ratio (if reachable),
         Fear & Greed, economic policy uncertainty, killzone timing, ADX, BTC correlation.
  4. Final score -100..+100 -> grade GOOD / GREAT. Risk: structure-based stop, R:R 1:RR.
  5. Tracks every signal until Stop-Loss / Target and reports the result.
  6. Every signal (open + closed) is appended to signals_log.json (never deleted).

NOT financial advice. Never places orders. Signals can be wrong.
Secrets (never commit): env TELEGRAM_TOKEN / TELEGRAM_CHAT_ID / REPORT_TOKEN / REPORT_CHAT_ID
                        (or local secrets.json).
"""
import html
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# ======================= settings =======================
TOP_N = 250                # top coins by 24h USDT volume (was 1000)
INTERVAL = "1h"            # setup timeframe
PRE_SCORE = 25             # stage-1 score needed to earn the deep check (max 88)
GOOD_SCORE = 50            # final score for a GOOD signal  (max 100)   (was 40)
GREAT_SCORE = 70           # final score for a GREAT signal            (was 60)
MIN_CONFIRM_LAYERS = 4     # of the 5 timeframe layers, how many must agree (was 3)
ALERT_ONLY_GREAT = False   # True -> only GREAT signals are sent
MAX_ALERTS = 15            # max new signals per run
MAX_DEEP = 30              # max candidates given the deep check per run
MAX_SL_PCT = 4.0           # skip setups whose stop would be wider than this %
RR = 2.0                   # reward : risk
MIN_STOP_ATR = 1.5         # stop is never tighter than this many ATR (hourly noise)
MAX_STOP_ATR = 3.0         # ...nor wider than this
EXPIRE_HOURS = 72
STATUS_EVERY_MIN = 5       # 'bot is alive' report cadence (was 60)
WORKERS = 8
KILLZONES_UTC = [(7, 10), (12, 15)]   # London open, New York open (hours, UTC)
STABLES = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "USDE", "USD1", "XUSD",
           "PYUSD", "EUR", "AEUR", "EURI", "UST", "USDS", "BFUSD", "RLUSD"}
HOSTS = ["https://data-api.binance.vision", "https://api.binance.com"]
FUTURES_HOST = "https://fapi.binance.com"
LAYERS = [
    ("Macro",   [("1M", 60), ("1w", 100), ("1d", 120)]),
    ("Trend",   [("12h", 120), ("4h", 120)]),
    ("Timing",  [("30m", 120), ("15m", 120), ("5m", 120)]),
    ("Entry",   [("3m", 120), ("1m", 120)]),
    ("Seconds", [("1s", 300)]),
]
CAPS = {"Trend": 20, "Momentum": 15, "Levels": 15, "Flow": 15,
        "Patterns": 8, "SMC": 20, "Macro": 12}

# ---- new strategy filters ----
MIN_VOLUME_RATIO = 1.0     # current candle volume >= avg (anti low-volume breakouts)
MIN_ATR_PCT = 0.3          # atr/entry*100 must be >= this (anti-dead markets)
MAX_RSI_BUY = 75           # BUY rsi > this  -> skip
MIN_RSI_SELL = 25          # SELL rsi < this -> skip
MIN_ADX = 20               # ADX filter (trending markets only)
BTC_CORR_FILTER = True     # skip if BTC 1h trend is against the signal
# ========================================================

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(HERE, "state.json")
SIGNALS_LOG = os.path.join(HERE, "signals_log.json")
_DERIV_BLOCKED = False


# ======================= secrets =======================
def load_secrets():
    """Load signal bot + report bot credentials."""
    path = os.path.join(HERE, "secrets.json")
    data = {}
    if os.path.exists(path):
        try:
            with open(path) as f:
                data = json.load(f)
        except Exception:
            data = {}
    sig_token = os.getenv("TELEGRAM_TOKEN") or data.get("TELEGRAM_TOKEN")
    sig_chat = os.getenv("TELEGRAM_CHAT_ID") or data.get("TELEGRAM_CHAT_ID")
    rep_token = os.getenv("REPORT_TOKEN") or data.get("REPORT_TOKEN")
    rep_chat = os.getenv("REPORT_CHAT_ID") or data.get("REPORT_CHAT_ID")
    if not rep_token or not rep_chat:
        # fallback: if report bot is not configured, use the signal bot
        rep_token, rep_chat = sig_token, sig_chat
    return sig_token, sig_chat, rep_token, rep_chat


TOKEN, CHAT_ID, REPORT_TOKEN, REPORT_CHAT_ID = load_secrets()


# ======================= network =======================
def http_json(url, data=None, retries=2):
    """GET/POST JSON with retry + backoff. retries=0 for Telegram (no duplicate sends)."""
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "signal-bot"})
            if data is not None:
                req.data = json.dumps(data).encode()
                req.add_header("Content-Type", "application/json")
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            last = e
            if attempt < retries:
                time.sleep(1 + attempt * 2)
    raise last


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
    now_price = float(rows[-1][4])            # live price (candle still forming)
    rows = rows[:-1]                          # CLOSED candles only
    return {
        "now": now_price,
        "t": [int(r[0]) for r in rows],
        "o": [float(r[1]) for r in rows],
        "h": [float(r[2]) for r in rows],
        "l": [float(r[3]) for r in rows],
        "c": [float(r[4]) for r in rows],
        "v": [float(r[5]) for r in rows],
        "tb": [float(r[9]) if len(r) > 9 else float(r[5]) / 2 for r in rows],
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


def send_telegram(text, target="signal"):
    """Send to the signal bot (default) or the report bot."""
    if target == "report":
        token, chat = REPORT_TOKEN, REPORT_CHAT_ID
    else:
        token, chat = TOKEN, CHAT_ID
    if not token or not chat:
        print(f"[Telegram '{target}' not configured]\n" + text)
        return
    try:
        http_json(f"https://api.telegram.org/bot{token}/sendMessage",
                  {"chat_id": chat, "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True}, retries=0)
    except Exception as e:
        print(f"Telegram '{target}' error:", e)


def send_long(blocks, header="", footer="", target="signal"):
    chunk = header
    for b in blocks:
        if len(chunk) + len(b) + len(footer) > 3700:
            send_telegram(chunk.strip(), target=target)
            chunk = ""
        chunk += "\n\n" + b if chunk else b
    send_telegram((chunk + "\n\n" + footer).strip(), target=target)


# ======================= maths helpers =======================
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


def macd_lines(c):
    macd = [x - y for x, y in zip(ema(c, 12), ema(c, 26))]
    return macd, ema(macd, 9)


def atr_of(d, n=14):
    h, l, c = d["h"], d["l"], d["c"]
    trs = [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
           for i in range(len(c) - n, len(c))]
    return sum(trs) / n


def adx_of(d, n=14):
    """Average Directional Index: trend strength (>20 trending, <20 choppy)."""
    h, l, c = d["h"], d["l"], d["c"]
    if len(c) < n + 2:
        return 0.0
    trs, plus_dm, minus_dm = [], [], []
    for i in range(1, len(c)):
        up = h[i] - h[i - 1]
        down = l[i - 1] - l[i]
        plus_dm.append(up if (up > down and up > 0) else 0.0)
        minus_dm.append(down if (down > up and down > 0) else 0.0)
        trs.append(max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])))
    atr = sum(trs[-n:]) / n
    if atr == 0:
        return 0.0
    pdi = 100 * sum(plus_dm[-n:]) / n / atr
    mdi = 100 * sum(minus_dm[-n:]) / n / atr
    if pdi + mdi == 0:
        return 0.0
    return 100 * abs(pdi - mdi) / (pdi + mdi)


def pivots(h, l, left=3, right=3):
    """Confirmed swing highs / lows as [(index, price), ...]."""
    ph, pl = [], []
    for i in range(left, len(h) - right):
        if h[i] > max(h[i - left:i]) and h[i] >= max(h[i + 1:i + right + 1]):
            ph.append((i, h[i]))
        if l[i] < min(l[i - left:i]) and l[i] <= min(l[i + 1:i + right + 1]):
            pl.append((i, l[i]))
    return ph, pl


def divergence(h, l, ind, lookback=60, fresh=10):
    """+1 bullish / -1 bearish regular divergence between price pivots and an indicator."""
    n = len(l)
    ph, pl = pivots(h, l, 3, 3)
    ph = [(i, p) for i, p in ph if i >= n - lookback]
    pl = [(i, p) for i, p in pl if i >= n - lookback]
    bull = bear = None
    if len(pl) >= 2:
        (i1, p1), (i2, p2) = pl[-2], pl[-1]
        if p2 < p1 and ind[i2] > ind[i1] and n - 1 - i2 <= fresh:
            bull = i2
    if len(ph) >= 2:
        (i1, p1), (i2, p2) = ph[-2], ph[-1]
        if p2 > p1 and ind[i2] < ind[i1] and n - 1 - i2 <= fresh:
            bear = i2
    if bull is not None and (bear is None or bull >= bear):
        return 1
    if bear is not None:
        return -1
    return 0


def boll(c, n=20, k=2, span=130):
    L = len(c)
    mid, up, lo, bw = [None] * L, [None] * L, [None] * L, [None] * L
    for i in range(max(n - 1, L - span), L):
        w = c[i - n + 1:i + 1]
        m, s = sum(w) / n, statistics.pstdev(w)
        mid[i], up[i], lo[i] = m, m + k * s, m - k * s
        bw[i] = (2 * k * s) / m if m else 0
    return mid, up, lo, bw


# ======================= STAGE 1 components =======================
def comp_trend(d):
    c, out = d["c"], []
    e50, e200 = ema(c, 50), ema(c, 200)
    out.append((8, "Uptrend: EMA50 above EMA200") if e50[-1] > e200[-1]
               else (-8, "Downtrend: EMA50 below EMA200"))
    out.append((4, "Price above EMA50") if c[-1] > e50[-1] else (-4, "Price below EMA50"))
    for i in range(len(c) - 1, len(c) - 21, -1):
        a, b = e50[i - 1] - e200[i - 1], e50[i] - e200[i]
        if a <= 0 < b:
            out.append((4, "Golden cross (EMA50/200) recently")); break
        if a >= 0 > b:
            out.append((-4, "Death cross (EMA50/200) recently")); break
    n = 50
    ys = c[-n:]
    mx, my = (n - 1) / 2, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in range(n))
    sxy = sum((x - mx) * (y - my) for x, y in zip(range(n), ys))
    sst = sum((y - my) ** 2 for y in ys)
    r2 = (sxy * sxy / sxx) / sst if sst else 0
    slope_pct = sxy / sxx / my * 100
    if r2 >= 0.6 and abs(slope_pct) > 0.03:
        out.append((4, "Clean rising trendline") if slope_pct > 0 else (-4, "Clean falling trendline"))
    return out


def comp_momentum(d):
    c, h, l, out = d["c"], d["h"], d["l"], []
    r = rsi(c)
    if r[-1] < 30:
        out.append((4, f"RSI {r[-1]:.0f} oversold"))
    elif r[-1] > 70:
        out.append((-4, f"RSI {r[-1]:.0f} overbought"))
    elif r[-1] > 50:
        out.append((2, f"RSI {r[-1]:.0f} bullish momentum"))
    else:
        out.append((-2, f"RSI {r[-1]:.0f} bearish momentum"))
    macd, sig = macd_lines(c)
    for i in range(len(c) - 1, len(c) - 4, -1):
        if macd[i - 1] <= sig[i - 1] and macd[i] > sig[i]:
            out.append((3, "MACD bullish crossover")); break
        if macd[i - 1] >= sig[i - 1] and macd[i] < sig[i]:
            out.append((-3, "MACD bearish crossover")); break
    dv = divergence(h, l, r)
    if dv:
        out.append((5 * dv, "Bullish RSI divergence" if dv > 0 else "Bearish RSI divergence"))
    dm = divergence(h, l, macd)
    if dm:
        out.append((4 * dm, "Bullish MACD divergence" if dm > 0 else "Bearish MACD divergence"))
    return out


def comp_levels(d, atr):
    o, h, l, c = d["o"], d["h"], d["l"], d["c"]
    n, out = len(c), []
    mid, up, lo, bw = boll(c)
    valid = [b for b in bw[-100:] if b is not None]
    if len(valid) >= 50 and up[-1] is not None and lo[-1] is not None:
        thr = sorted(valid)[int(len(valid) * 0.2)]
        recent = [b for b in bw[-7:-1] if b is not None]
        if recent and min(recent) <= thr:
            if c[-1] > up[-1]:
                out.append((5, "Bollinger squeeze breakout up"))
            elif c[-1] < lo[-1]:
                out.append((-5, "Bollinger squeeze breakout down"))
    if up[-1] is not None and all(up[-i] is not None and c[-i] > up[-i] for i in (1, 2, 3)):
        out.append((3, "Walking the upper Bollinger band"))
    elif lo[-1] is not None and all(lo[-i] is not None and c[-i] < lo[-i] for i in (1, 2, 3)):
        out.append((-3, "Walking the lower Bollinger band"))
    ph, pl = pivots(h, l, 4, 4)
    res = [p for i, p in ph if i >= n - 150]
    sup = [p for i, p in pl if i >= n - 150]
    prev = c[-4:-1]
    brk = [x for x in res if max(prev) < x <= c[-1]]
    brd = [x for x in sup if c[-1] <= x < min(prev)]
    if brk:
        out.append((5, f"Breakout above resistance {fmt(brk[-1])}"))
    if brd:
        out.append((-5, f"Breakdown below support {fmt(brd[-1])}"))
    if not brk and any(abs(l[-1] - x) <= 0.3 * atr and c[-1] > o[-1] and c[-1] > x for x in sup):
        out.append((3, "Bounce from support"))
    if not brd and any(abs(h[-1] - x) <= 0.3 * atr and c[-1] < o[-1] and c[-1] < x for x in res):
        out.append((-3, "Rejection at resistance"))
    return out


def comp_flow(d):
    v, tb, o, c, out = d["v"], d["tb"], d["o"], d["c"], []
    avg = sum(v[-21:-1]) / 20
    if avg > 0 and v[-1] > 1.5 * avg:
        out.append((4, "High-volume bullish candle (confirmation)") if c[-1] > o[-1]
                   else (-4, "High-volume bearish candle (confirmation)"))
    tv = sum(v[-3:])
    if tv > 0:
        r = sum(tb[-3:]) / tv
        if r >= 0.55:
            out.append((4, f"Aggressive buying (taker buy {r:.0%})"))
        elif r <= 0.45:
            out.append((-4, f"Aggressive selling (taker buy {r:.0%})"))
    return out


def comp_patterns(d):
    o, h, l, c, out = d["o"], d["h"], d["l"], d["c"], []
    o0, c0, o1, c1, o2, c2 = o[-3], c[-3], o[-2], c[-2], o[-1], c[-1]
    b0, b1, b2 = abs(c0 - o0), abs(c1 - o1), abs(c2 - o2)
    if c1 < o1 and c2 > o2 and o2 <= c1 and c2 >= o1 and b2 > b1 > 0:
        out.append((4, "Bullish engulfing"))
    elif c1 > o1 and c2 < o2 and o2 >= c1 and c2 <= o1 and b2 > b1 > 0:
        out.append((-4, "Bearish engulfing"))
    lw, uw = min(o2, c2) - l[-1], h[-1] - max(o2, c2)
    if b2 > 0:
        # "prior trend" measured by EMA9 slope over the last 5 candles
        c_ema = ema(c, 9)
        trend_prior = c_ema[-2] - c_ema[-6]
        if lw >= 2 * b2 and uw <= 0.5 * b2 and trend_prior < 0:
            out.append((3, "Hammer after decline"))
        elif uw >= 2 * b2 and lw <= 0.5 * b2 and trend_prior > 0:
            out.append((-3, "Shooting star after rally"))
    big0 = b0 >= 0.5 * (h[-3] - l[-3]) and b0 > 0
    if big0 and c0 < o0 and b1 <= 0.5 * b0 and c2 > o2 and c2 > (o0 + c0) / 2:
        out.append((4, "Morning star"))
    elif big0 and c0 > o0 and b1 <= 0.5 * b0 and c2 < o2 and c2 < (o0 + c0) / 2:
        out.append((-4, "Evening star"))
    return out


def comp_smc(d, atr):
    o, h, l, c = d["o"], d["h"], d["l"], d["c"]
    n, out = len(c), []
    ph, pl = pivots(h, l, 3, 3)
    ph = [(i, p) for i, p in ph if i >= n - 120]
    pl = [(i, p) for i, p in pl if i >= n - 120]
    for i in range(n - 1, n - 4, -1):
        lows = [p for j, p in pl if j <= i - 4]
        highs = [p for j, p in ph if j <= i - 4]
        if lows and l[i] < lows[-1] < c[i]:
            out.append((6, "Sell-side liquidity sweep (stops hunted below lows)")); break
        if highs and h[i] > highs[-1] > c[i]:
            out.append((-6, "Buy-side liquidity sweep (stops hunted above highs)")); break
    bull_s = bear_s = False
    if len(ph) >= 2 and len(pl) >= 2:
        bull_s = ph[-1][1] > ph[-2][1] and pl[-1][1] > pl[-2][1]
        bear_s = ph[-1][1] < ph[-2][1] and pl[-1][1] < pl[-2][1]
    if ph and c[-1] > ph[-1][1] >= max(c[-4:-1]):
        out.append((5, "Bullish CHoCH/MSS (structure flips up)") if bear_s
                    else (3, "Bullish BOS (structure high broken)"))
    if pl and c[-1] < pl[-1][1] <= min(c[-4:-1]):
        out.append((-5, "Bearish CHoCH/MSS (structure flips down)") if bull_s
                    else (-3, "Bearish BOS (structure low broken)"))
    for i in range(n - 1, max(n - 21, 2), -1):
        if l[i] > h[i - 2]:
            zl, zt = h[i - 2], l[i]
            if (i == n - 1 or min(l[i + 1:]) > zl) and zl <= c[-1] <= zt + 0.3 * atr:
                out.append((4, "Price at bullish Fair Value Gap")); break
    for i in range(n - 1, max(n - 21, 2), -1):
        if h[i] < l[i - 2]:
            zb, zt = h[i], l[i - 2]
            if (i == n - 1 or max(h[i + 1:]) < zt) and zb - 0.3 * atr <= c[-1] <= zt:
                out.append((-4, "Price at bearish Fair Value Gap")); break
    for j in range(n - 5, max(n - 31, 0), -1):
        if c[j] < o[j] and max(c[j + 1:j + 4]) > h[j] + 0.8 * atr:
            if l[-1] <= h[j] and c[-1] >= l[j]:
                out.append((4, "Retesting bullish Order Block"))
            break
    for j in range(n - 5, max(n - 31, 0), -1):
        if c[j] > o[j] and min(c[j + 1:j + 4]) < l[j] - 0.8 * atr:
            if h[-1] >= l[j] and c[-1] <= h[j]:
                out.append((-4, "Retesting bearish Order Block"))
            break
    hi, lo = max(h[-60:]), min(l[-60:])
    if hi > lo:
        pos = (c[-1] - lo) / (hi - lo)
        if pos <= 0.35:
            out.append((3, f"Discount zone ({pos:.0%} of range = cheap)"))
        elif pos >= 0.65:
            out.append((-3, f"Premium zone ({pos:.0%} of range = expensive)"))
    return out


def analyze_full(d):
    atr = atr_of(d)
    parts = {"Trend": comp_trend(d), "Momentum": comp_momentum(d),
             "Levels": comp_levels(d, atr), "Flow": comp_flow(d),
             "Patterns": comp_patterns(d), "SMC": comp_smc(d, atr)}
    score = sum(max(-CAPS[k], min(CAPS[k], sum(p for p, _ in v))) for k, v in parts.items())
    return {"score": score, "parts": parts, "atr": atr, "entry": d["now"], "d": d,
            "adx": adx_of(d)}


def trade_levels(d, side, entry, atr):
    """Structure-based stop (beyond the NEAREST swing, 0.25 ATR buffer), clamped MIN..MAX ATR."""
    ph, pl = pivots(d["h"], d["l"], 3, 3)
    if side == "BUY":
        lows = [p for _, p in pl if p < entry]
        swing = max(lows) if lows else None
        dist = entry - (swing - 0.25 * atr) if swing else MIN_STOP_ATR * atr
    else:
        highs = [p for _, p in ph if p > entry]
        swing = min(highs) if highs else None
        dist = (swing + 0.25 * atr) - entry if swing else MIN_STOP_ATR * atr
    dist = max(MIN_STOP_ATR * atr, min(dist, MAX_STOP_ATR * atr))
    if side == "BUY":
        return entry - dist, entry + RR * dist, dist
    return entry + dist, entry - RR * dist, dist


# ======================= STAGE 2 =======================
def tf_closes(sym, interval, limit):
    try:
        rows = binance(f"/api/v3/klines?symbol={sym}&interval={interval}&limit={limit}")
    except Exception:
        return None
    c = [float(r[4]) for r in rows[:-1]]
    return c if len(c) >= 35 else None


def trend_dir(c):
    e9, e21 = ema(c, 9)[-1], ema(c, 21)[-1]
    macd, sig = macd_lines(c)
    votes = (1 if e9 > e21 else -1) + (1 if macd[-1] > sig[-1] else -1) + (1 if c[-1] > e21 else -1)
    return 1 if votes > 0 else -1


def confirm(sym, side):
    s = 1 if side == "BUY" else -1
    dirs, layer_ok = {}, {}
    for name, tfs in LAYERS:
        agree = oppose = 0
        have = False
        for interval, limit in tfs:
            c = tf_closes(sym, interval, limit)
            dd = None if c is None else trend_dir(c)
            dirs[interval] = dd
            if dd is not None:
                have = True
                agree += dd == s
                oppose += dd == -s
        layer_ok[name] = None if not have else agree > oppose
    avail = [v for v in layer_ok.values() if v is not None]
    passed = sum(1 for v in avail if v)
    # Trend (12h/4h) and Macro (1d) must both agree (or have no data).
    ok = (layer_ok.get("Trend") is True
          and layer_ok.get("Macro") is not False
          and passed >= min(MIN_CONFIRM_LAYERS, len(avail)))
    return {"ok": ok, "dirs": dirs, "passed": passed, "avail": len(avail),
            "side": s, "layer_ok": layer_ok}


def btc_agrees(side):
    """True if BTC 1h trend is on the same side (or neutral)."""
    try:
        k = get_klines("BTCUSDT", INTERVAL, limit=120)
        if len(k["c"]) < 35:
            return True
        t = trend_dir(k["c"])
        return (side == "BUY" and t >= 0) or (side == "SELL" and t <= 0)
    except Exception:
        return True


def ladder(m):
    def ic(tf):
        dd = m["dirs"].get(tf)
        return "⚪" if dd is None else "✅" if dd == m["side"] else "❌"
    rows = []
    for name, tfs in LAYERS:
        rows.append(f"   {name}: " + " · ".join(f"{tf} {ic(tf)}" for tf, _ in tfs))
        if name == "Trend":
            rows.append("   Setup: 1h ✅")
    return (f"🔭 <b>Multi-timeframe</b> · {m['passed']}/{m['avail']} layers agree\n"
            + "\n".join(rows))


def orderbook_imbalance(sym):
    try:
        ob = binance(f"/api/v3/depth?symbol={sym}&limit=100")
        bids = [(float(p), float(q)) for p, q in ob["bids"]]
        asks = [(float(p), float(q)) for p, q in ob["asks"]]
        mid = (bids[0][0] + asks[0][0]) / 2
        b = sum(p * q for p, q in bids if p >= mid * 0.99)
        a = sum(p * q for p, q in asks if p <= mid * 1.01)
        return (b - a) / (b + a) if b + a else 0.0
    except Exception:
        return None


def get_derivs(sym):
    """Funding rate, open-interest change (6h), long/short account ratio. None if unreachable."""
    global _DERIV_BLOCKED
    if _DERIV_BLOCKED:
        return None
    out = {}
    try:
        out["funding"] = float(http_json(f"{FUTURES_HOST}/fapi/v1/premiumIndex?symbol={sym}")["lastFundingRate"])
    except urllib.error.HTTPError as e:
        if e.code in (451, 403):
            _DERIV_BLOCKED = True
        return None
    except Exception:
        return None
    try:
        oi = http_json(f"{FUTURES_HOST}/futures/data/openInterestHist?symbol={sym}&period=1h&limit=7")
        vals = [float(x["sumOpenInterest"]) for x in oi]
        if len(vals) >= 2 and vals[0]:
            out["oi_chg"] = vals[-1] / vals[0] - 1
    except Exception:
        pass
    try:
        ls = http_json(f"{FUTURES_HOST}/futures/data/globalLongShortAccountRatio?symbol={sym}&period=1h&limit=1")
        out["lsr"] = float(ls[-1]["longShortRatio"])
    except Exception:
        pass
    return out


def fetch_macro():
    out = {"fng": None, "epu_z": None}
    try:
        out["fng"] = int(http_json("https://api.alternative.me/fng/?limit=1")["data"][0]["value"])
    except Exception:
        pass
    try:
        req = urllib.request.Request("https://fred.stlouisfed.org/graph/fredgraph.csv?id=USEPUINDXD",
                                     headers={"User-Agent": "signal-bot"})
        with urllib.request.urlopen(req, timeout=20) as r:
            lines = r.read().decode().strip().splitlines()[1:]
        vals = [float(x.split(",")[1]) for x in lines
                if "," in x and x.split(",")[1].strip() not in ("", ".")][-90:]
        sd = statistics.pstdev(vals)
        out["epu_z"] = (sum(vals[-7:]) / 7 - statistics.mean(vals)) / sd if sd else 0.0
    except Exception:
        pass
    return out


def in_killzone():
    hr = time.gmtime().tm_hour
    return any(a <= hr < b for a, b in KILLZONES_UTC)


def finalize(c1, mtf, ob, deriv, macro):
    """Combine stage-1 parts with stage-2 evidence -> signed total, breakdown, reasons."""
    s = 1 if c1["score"] > 0 else -1
    parts = {k: list(v) for k, v in c1["parts"].items()}
    if ob is not None:
        if ob >= 0.2:
            parts["Flow"].append((3, f"Order book bid-heavy ({ob:+.0%})"))
        elif ob <= -0.2:
            parts["Flow"].append((-3, f"Order book ask-heavy ({ob:+.0%})"))
    m, notes = [], []
    if deriv:
        f = deriv.get("funding")
        if f is not None:
            notes.append(f"Funding {f * 100:+.3f}%")
            if f >= 0.0005:
                m.append((-3, "Funding rate extreme: longs crowded"))
            elif f <= -0.0003:
                m.append((3, "Funding rate negative: shorts crowded"))
        oc = deriv.get("oi_chg")
        if oc is not None:
            notes.append(f"OI 6h {oc:+.1%}")
            pc = c1["d"]["c"][-1] / c1["d"]["c"][-7] - 1
            if oc > 0.02 and pc > 0.01:
                m.append((2, "Open interest rising with price (new longs)"))
            elif oc > 0.02 and pc < -0.01:
                m.append((-2, "Open interest rising as price falls (new shorts)"))
        ls = deriv.get("lsr")
        if ls is not None:
            notes.append(f"L/S {ls:.2f}")
            if ls > 2.0:
                m.append((-2, "Crowd heavily long (contrarian)"))
            elif ls < 0.7:
                m.append((2, "Crowd heavily short (contrarian)"))
    if macro:
        if macro.get("fng") is not None:
            notes.append(f"Fear&Greed {macro['fng']}")
            if macro["fng"] <= 20:
                m.append((2, "Extreme fear (contrarian bullish)"))
            elif macro["fng"] >= 80:
                m.append((-2, "Extreme greed (contrarian bearish)"))
        if macro.get("epu_z") is not None:
            notes.append(f"EPU z {macro['epu_z']:+.1f}")
            if macro["epu_z"] >= 1.5:
                m.append((-2, "High economic policy uncertainty (risk-off)"))
    parts["Macro"] = m
    capped = {k: max(-CAPS[k], min(CAPS[k], sum(p for p, _ in v))) for k, v in parts.items()}
    mtf_pts = s * min(10, 2 * mtf["passed"])
    kz = s * 3 if in_killzone() else 0
    total = max(-100, min(100, sum(capped.values()) + mtf_pts + kz))
    items = [(k, p * s, txt) for k, v in parts.items() for p, txt in v]
    if kz:
        items.append(("Time", 3, "Inside London/New York killzone"))
    return {"total": total, "capped": capped, "mtf_pts": mtf_pts, "kz": kz,
            "items": items, "notes": notes, "side_sign": s}


# ======================= formatting =======================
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


def bar10(score):
    n = max(0, min(10, round(abs(score) / 10)))
    return "▰" * n + "▱" * (10 - n)


def dur(seconds):
    m = int(seconds // 60)
    dd, rem = divmod(m, 1440)
    hh, mm = divmod(rem, 60)
    return (f"{dd}d " if dd else "") + (f"{hh}h " if hh or dd else "") + f"{mm}m"


def record_line(stats):
    done = stats["tp"] + stats["sl"] + stats["exp"]
    if not done:
        return ""
    decided = stats["tp"] + stats["sl"]
    wr = f" · Win rate {stats['tp'] / decided * 100:.0f}%" if decided else ""
    txt = (f"📊 <b>Record:</b> ✅ {stats['tp']}  ❌ {stats['sl']}  ⌛ {stats['exp']}{wr}\n"
           f"💼 Net P/L (sum of trades): <b>{stats['pnl']:+.2f}%</b>")
    if stats.get("post_n"):
        txt += (f"\n🔄 Fake-outs: {stats.get('fake', 0)} of {stats['post_n']} stopped trades "
                f"still reached the target within 24h")
    sides = stats.get("sides", {})
    if sides:
        txt += "\n" + " | ".join(
            f"{'🟢' if k == 'BUY' else '🔴'} {k}: ✅ {v['tp']}  ❌ {v['sl']}  ⌛ {v['exp']}"
            for k, v in sorted(sides.items()))
    for g, icon in (("GREAT", "🏆"), ("GOOD", "✅")):
        gs = stats.get("grades", {}).get(g)
        if gs and (gs["tp"] + gs["sl"] + gs["exp"]):
            txt += f"\n{icon} {g}: ✅ {gs['tp']}  ❌ {gs['sl']}  ⌛ {gs['exp']}"
    return txt


def signal_block(t):
    buy = t["side"] == "BUY"
    icon = "🏆" if t["grade"] == "GREAT" else "✅"
    head = f"{icon} <b>{t['grade']} · {'🟢 BUY' if buy else '🔴 SELL'} · {pair(t['sym'])}</b>"
    sl_p, tp_p = pct(t["sl"], t["entry"]), pct(t["tp"], t["entry"])
    f = t["fin"]
    s = f["side_sign"]
    br = [f"{k} {v * s:+d}" for k, v in f["capped"].items() if v]
    br.append(f"Timeframes {f['mtf_pts'] * s:+d}")
    if f["kz"]:
        br.append("Killzone +3")
    pros = sorted([i for i in f["items"] if i[1] > 0], key=lambda x: -x[1])[:6]
    cons = sorted([i for i in f["items"] if i[1] < 0], key=lambda x: x[1])[:2]
    txt = (f"{head}\n"
           f"💯 Score: <b>{abs(f['total'])}/100</b> {bar10(f['total'])}\n"
           f"💰 Entry: <code>{fmt(t['entry'])}</code>\n"
           f"🛑 Stop-loss: <code>{fmt(t['sl'])}</code> ({sl_p:+.2f}%)\n"
           f"🎯 Target: <code>{fmt(t['tp'])}</code> ({tp_p:+.2f}%) · R:R 1:{RR:g}\n"
           f"🧮 {' · '.join(br)}\n"
           f"📝 <b>Why:</b>\n" + "\n".join(f"   • {html.escape(x[2])}" for x in pros))
    if cons:
        txt += "\n⚠️ <b>Against:</b>\n" + "\n".join(f"   • {html.escape(x[2])}" for x in cons)
    if f["notes"]:
        txt += "\n🌐 " + html.escape(" · ".join(f["notes"]))
    txt += "\n" + ladder(t["mtf"]) + "\n   <i>✅ agrees · ❌ against · ⚪ no data</i>"
    return txt


def result_block(t, kind, exit_price, pnl, mfe=None):
    tag = f"{t['side']}" + (f" · {t['grade']}" if t.get("grade") else "")
    if kind == "tp":
        head = f"✅ <b>TARGET HIT · {pair(t['sym'])}</b> ({tag})"
    elif kind == "sl":
        head = f"❌ <b>STOP-LOSS HIT · {pair(t['sym'])}</b> ({tag})"
    else:
        head = f"⌛ <b>TRADE EXPIRED · {pair(t['sym'])}</b> ({tag})"
    return (f"{head}\n➡️ Entry: <code>{fmt(t['entry'])}</code>\n"
            f"⬅️ Exit: <code>{fmt(exit_price)}</code>\n"
            f"📈 Result: <b>{pnl:+.2f}%</b>\n"
            + (f"🏔 Best move in your favor before exit: {mfe:+.2f}%\n" if mfe is not None else "")
            + f"⏱ Duration: {dur(time.time() - t['time'])}")


# ======================= state & trade tracking =======================
def load_state():
    try:
        with open(STATE_FILE) as f:
            st = json.load(f)
    except Exception:
        st = {}
    if "signals" not in st:
        st = {"signals": {k: v for k, v in st.items() if isinstance(v, str)}}
    st.setdefault("open", {})
    st.setdefault("stats", {"tp": 0, "sl": 0, "exp": 0, "pnl": 0.0})
    st["stats"].setdefault("grades", {})
    return st


def _clean(o):
    """Recursively replace NaN/inf so json.dump(allow_nan=False) never crashes."""
    if isinstance(o, float):
        if o != o or o in (float("inf"), float("-inf")):
            return 0.0
        return o
    if isinstance(o, dict):
        return {k: _clean(v) for k, v in o.items()}
    if isinstance(o, list):
        return [_clean(v) for v in o]
    return o


# ---- signals_log.json (append-only, never deletes) ----
def load_signals_log():
    try:
        with open(SIGNALS_LOG) as f:
            d = json.load(f)
    except Exception:
        d = {}
    d.setdefault("version", 1)
    d.setdefault("signals", [])
    d.setdefault("index", {})
    return d


def save_signals_log(log):
    tmp = SIGNALS_LOG + ".tmp"
    with open(tmp, "w") as f:
        json.dump(_clean(log), f, indent=1, sort_keys=False, allow_nan=False)
    os.replace(tmp, SIGNALS_LOG)


def log_new_signal(t, extra):
    log = load_signals_log()
    sid = f"{t['sym']}_{int(t['time'])}_{t['side']}"
    entry = {"id": sid, "sym": t["sym"], "side": t["side"], "grade": t["grade"],
             "status": "open", "entry": t["entry"], "sl": t["sl"], "tp": t["tp"],
             "time": t["time"], "closed_time": None, "exit_price": None,
             "pnl": None, "mfe": None}
    entry.update(extra)
    log["signals"].append(entry)
    log["index"][sid] = {"sym": t["sym"], "status": "open",
                         "pnl": None, "time": t["time"]}
    save_signals_log(log)


def log_close_signal(sym, kind, exit_price, pnl, mfe, closed_time):
    log = load_signals_log()
    for entry in reversed(log["signals"]):
        if entry["sym"] == sym and entry["status"] == "open":
            entry["status"] = kind
            entry["closed_time"] = int(closed_time)
            entry["exit_price"] = exit_price
            entry["pnl"] = round(pnl, 4)
            entry["mfe"] = round(mfe, 4) if mfe is not None else None
            log["index"][entry["id"]] = {"sym": sym, "status": kind,
                                          "pnl": entry["pnl"], "time": entry["time"]}
            break
    save_signals_log(log)


def check_trade(item):
    sym, t = item
    try:
        start = (int(t["time"] // 300) + 1) * 300 * 1000
        rows = binance(f"/api/v3/klines?symbol={sym}&interval=5m&startTime={start}&limit=1000")
    except Exception as e:
        print(f"{sym} result-check error: {e}", flush=True)
        return sym, None
    buy = t["side"] == "BUY"
    last, mfe = t["entry"], 0.0
    for r in rows:
        hi, lo, last = float(r[2]), float(r[3]), float(r[4])
        hit_sl = lo <= t["sl"] if buy else hi >= t["sl"]
        hit_tp = hi >= t["tp"] if buy else lo <= t["tp"]
        fav = (hi - t["entry"]) / t["entry"] * 100 if buy else (t["entry"] - lo) / t["entry"] * 100
        if hit_sl:
            return sym, ("sl", t["sl"], mfe)
        mfe = max(mfe, fav)
        if hit_tp:
            return sym, ("tp", t["tp"], mfe)
    if time.time() - t["time"] > EXPIRE_HOURS * 3600:
        return sym, ("exp", last, mfe)
    return sym, None


def check_post(item):
    i, p = item
    try:
        start = (int(p["t"] // 300) + 1) * 300 * 1000
        rows = binance(f"/api/v3/klines?symbol={p['sym']}&interval=5m&startTime={start}&limit=1000")
    except Exception:
        return i, None
    buy = p["side"] == "BUY"
    for r in rows:
        if (buy and float(r[2]) >= p["tp"]) or (not buy and float(r[3]) <= p["tp"]):
            return i, True
    return i, (False if time.time() - p["t"] > 24 * 3600 else None)


def update_post(st):
    post = st.get("post", [])
    if not post:
        return
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        res = list(ex.map(check_post, list(enumerate(post))))
    keep = []
    for p, (_, r) in zip(post, res):
        if r is None:
            keep.append(p)
            continue
        st["stats"]["post_n"] = st["stats"].get("post_n", 0) + 1
        if r:
            st["stats"]["fake"] = st["stats"].get("fake", 0) + 1
    st["post"] = keep[-200:]          # cap


def update_open_trades(st):
    items = list(st["open"].items())
    if not items:
        return 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        outcomes = list(ex.map(check_trade, items))
    blocks = []
    for sym, res in outcomes:
        if not res:
            continue
        kind, exit_p, mfe = res
        t = st["open"].pop(sym)
        pnl = pct(exit_p, t["entry"]) if t["side"] == "BUY" else pct(t["entry"], exit_p)
        st["stats"][kind] += 1
        st["stats"]["pnl"] = round(st["stats"]["pnl"] + pnl, 4)
        if t.get("grade"):
            g = st["stats"]["grades"].setdefault(t["grade"], {"tp": 0, "sl": 0, "exp": 0})
            g[kind] += 1
        sd = st["stats"].setdefault("sides", {}).setdefault(t["side"], {"tp": 0, "sl": 0, "exp": 0})
        sd[kind] += 1
        if kind == "sl":
            st.setdefault("post", []).append({"sym": sym, "side": t["side"],
                                              "tp": t["tp"], "t": time.time()})
        hist = st.setdefault("history", [])
        hist.append({"sym": sym, "side": t["side"], "grade": t.get("grade"), "result": kind,
                     "pnl": round(pnl, 3), "mfe": round(mfe, 3), "opened": int(t["time"]),
                     "closed": int(time.time()), **(t.get("feat") or {})})
        del hist[:-10000]                       # keep the last 10000 trades (was 1000)
        log_close_signal(sym, kind, exit_p, pnl, mfe, time.time())
        blocks.append(result_block(t, kind, exit_p, pnl, mfe))
        print(f"{sym} closed: {kind} {pnl:+.2f}%", flush=True)
    if blocks:
        send_long(blocks, header=f"📣 <b>Trade results</b> · {len(blocks)} closed",
                  footer=record_line(st["stats"]))
    return len(blocks)


# ======================= scanning =======================
def stage1(sym):
    try:
        k = get_klines(sym, INTERVAL)
        if len(k["c"]) < 300:
            return sym, None
        return sym, analyze_full(k)
    except Exception as e:
        print(f"{sym} error: {e}", flush=True)
        return sym, "error"


def deep_check(cand):
    mtf = confirm(cand["sym"], cand["side"])
    ob = orderbook_imbalance(cand["sym"])
    dv = get_derivs(cand["sym"])
    return mtf, ob, dv


def status_message(st, scanned, n_pre, n_sent, near, err_syms, skipped_vol):
    near_txt = f"\n🔍 Closest miss: {near}" if near else ""
    rec = record_line(st["stats"])
    mac = st.get("macro") or {}
    mk = []
    if mac.get("fng") is not None:
        mk.append(f"Fear&Greed {mac['fng']}")
    if mac.get("epu_z") is not None:
        mk.append(f"EPU z {mac['epu_z']:+.1f}")
    return (f"💓 <b>Bot status</b> · {time.strftime('%H:%M UTC', time.gmtime())}\n"
            f"✅ Running normally · {st.get('runs', 0)} check{'s' if st.get('runs', 0) != 1 else ''} since the last status\n"
            f"🔎 Last check: {scanned} coins scanned · {n_pre} strong setups · {n_sent} signals sent{near_txt}\n"
            f"📡 Since last status: {st.get('sent_hour', 0)} signals sent · {st.get('closed_hour', 0)} trades closed\n"
            f"📂 Open trades: {len(st['open'])}"
            + (f"\n🌐 {' · '.join(mk)}" if mk else "")
            + (f"\n🌪 Skipped as too volatile (stop wider than {MAX_SL_PCT:g}%): {skipped_vol}" if skipped_vol else "")
            + (f"\n⚠️ Data errors last check: {len(err_syms)} ({', '.join(x[:-4] for x in err_syms[:5])})" if err_syms else "")
            + (f"\n\n{rec}" if rec else ""))


def main():
    st = load_state()
    closed_now = update_open_trades(st)
    update_post(st)

    if time.time() - st.get("macro", {}).get("t", 0) > 3 * 3600:
        mac = fetch_macro()
        mac["t"] = time.time()
        st["macro"] = mac
    macro = st.get("macro")

    symbols = get_top_symbols()
    print(f"Analyzing {len(symbols)} coins ({INTERVAL})", flush=True)
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(stage1, symbols))

    old_sig, new_sig, cands, errors = st["signals"], {}, [], 0
    err_syms, skipped_vol = [], 0
    for sym, r in results:
        if r == "error":
            errors += 1
            err_syms.append(sym)
            if sym in old_sig:
                new_sig[sym] = old_sig[sym]
            continue
        if r is None:
            continue
        if abs(r["score"]) < PRE_SCORE:
            continue
        side = "BUY" if r["score"] > 0 else "SELL"
        if old_sig.get(sym) == side or sym in st["open"]:
            if sym in old_sig:
                new_sig[sym] = old_sig[sym]
            continue

        # ---------------- new strategy filters ----------------
        d = r["d"]
        rsi_val = rsi(d["c"])[-1]
        atr_pct = r["atr"] / r["entry"] * 100
        avg_vol = sum(d["v"][-21:-1]) / 20
        vol_ok = avg_vol > 0 and d["v"][-1] >= MIN_VOLUME_RATIO * avg_vol
        atr_ok = atr_pct >= MIN_ATR_PCT
        rsi_ok = not ((side == "BUY" and rsi_val > MAX_RSI_BUY) or
                      (side == "SELL" and rsi_val < MIN_RSI_SELL))
        adx_ok = r.get("adx", 0) >= MIN_ADX
        btc_ok = btc_agrees(side) if BTC_CORR_FILTER else True
        if not (vol_ok and atr_ok and rsi_ok and adx_ok and btc_ok):
            print(f"{sym} {side} skipped (filters): vol={vol_ok} atr={atr_ok} "
                  f"rsi={rsi_ok} adx={adx_ok} btc={btc_ok}", flush=True)
            continue
        # ------------------------------------------------------

        sl, tp, dist = trade_levels(d, side, r["entry"], r["atr"])
        if dist / r["entry"] * 100 > MAX_SL_PCT:
            skipped_vol += 1
            print(f"{sym} {side} skipped: stop {dist / r['entry'] * 100:.1f}% > {MAX_SL_PCT:g}%", flush=True)
            continue
        cands.append({"sym": sym, "side": side, "c1": r, "sl": sl, "tp": tp})

    cands.sort(key=lambda x: -abs(x["c1"]["score"]))
    deep = cands[:MAX_DEEP]
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        deeps = list(ex.map(deep_check, deep))

    final, near = [], None
    for cand, (mtf, ob, dv) in zip(deep, deeps):
        fin = finalize(cand["c1"], mtf, ob, dv, macro)
        total = fin["total"]
        grade = "GREAT" if abs(total) >= GREAT_SCORE else "GOOD" if abs(total) >= GOOD_SCORE else None
        aligned = total * fin["side_sign"] > 0
        ok = mtf["ok"] and aligned and grade is not None
        if ok and ALERT_ONLY_GREAT and grade != "GREAT":
            ok = False
        print(f"{cand['sym']} {cand['side']} stage1={cand['c1']['score']} final={total} "
              f"layers={mtf['passed']}/{mtf['avail']} -> {grade if ok else 'rejected'}", flush=True)
        if ok:
            cand.update({"fin": fin, "mtf": mtf, "grade": grade})
            final.append(cand)
        elif near is None or abs(total) > near[0]:
            near = (abs(total), f"{cand['side']} {pair(cand['sym'])} (score {abs(total)}/100, "
                                f"{mtf['passed']}/{mtf['avail']} layers)")
    final.sort(key=lambda x: (-abs(x["fin"]["total"]), -x["mtf"]["passed"]))
    sent_now = final[:MAX_ALERTS]

    blocks = []
    for c in sent_now:
        t = {"sym": c["sym"], "side": c["side"], "entry": c["c1"]["entry"],
             "sl": c["sl"], "tp": c["tp"], "grade": c["grade"], "time": time.time(),
             "fin": c["fin"], "mtf": c["mtf"]}
        sgn = c["fin"]["side_sign"]
        feat = {"score": abs(c["fin"]["total"]), "s1": abs(c["c1"]["score"]),
                "parts": {k: v * sgn for k, v in c["fin"]["capped"].items()},
                "layers": c["mtf"]["passed"], "layers_avail": c["mtf"]["avail"],
                "killzone": 1 if c["fin"]["kz"] else 0, "hour": time.gmtime().tm_hour,
                "stop_pct": round(abs(c["sl"] - c["c1"]["entry"]) / c["c1"]["entry"] * 100, 3),
                "adx": round(c["c1"].get("adx", 0.0), 2),
                "btc_agree": btc_agrees(c["side"])}
        st["open"][c["sym"]] = {k: t[k] for k in ("sym", "side", "entry", "sl", "tp", "time", "grade")}
        st["open"][c["sym"]]["feat"] = feat
        new_sig[c["sym"]] = c["side"]

        # ---- append to signals_log.json (never deleted) ----
        log_new_signal(t, extra={
            "score": abs(c["fin"]["total"]),
            "stage1_score": abs(c["c1"]["score"]),
            "parts": {k: v * sgn for k, v in c["fin"]["capped"].items()},
            "mtf_layers": dict(c["mtf"].get("layer_ok", {})),
            "layers_passed": c["mtf"]["passed"],
            "layers_avail": c["mtf"]["avail"],
            "killzone": 1 if c["fin"]["kz"] else 0,
            "hour": time.gmtime().tm_hour,
            "stop_pct": feat["stop_pct"],
            "adx": feat["adx"],
            "btc_agree": feat["btc_agree"],
            "reasons": [x[2] for x in sorted([i for i in c["fin"]["items"] if i[1] > 0],
                                              key=lambda x: -x[1])[:6]],
            "against": [x[2] for x in sorted([i for i in c["fin"]["items"] if i[1] < 0],
                                              key=lambda x: x[1])[:2]],
            "notes": c["fin"]["notes"],
        })
        blocks.append(signal_block(t))

    if blocks:
        n_great = sum(1 for c in sent_now if c["grade"] == "GREAT")
        more = f" · {len(final) - len(sent_now)} more next run" if len(final) > len(sent_now) else ""
        header = (f"📡 <b>{len(blocks)} new signal{'s' if len(blocks) > 1 else ''}</b>"
                  f"{f' (🏆 {n_great} GREAT)' if n_great else ''} · Top {len(symbols)} Binance{more}\n"
                  f"🕒 {time.strftime('%H:%M UTC', time.gmtime())}")
        rec = record_line(st["stats"])
        footer = (rec + "\n\n" if rec else "") + "⚠️ <i>Not financial advice. Signals can be wrong.</i>"
        send_long(blocks, header=header, footer=footer)

    st["signals"] = new_sig
    st["runs"] = st.get("runs", 0) + 1
    st["sent_hour"] = st.get("sent_hour", 0) + len(blocks)
    st["closed_hour"] = st.get("closed_hour", 0) + closed_now
    if STATUS_EVERY_MIN and time.time() - st.get("last_status", 0) >= STATUS_EVERY_MIN * 60:
        send_telegram(status_message(st, len(symbols), len(cands), len(blocks),
                                     near[1] if near else None, err_syms, skipped_vol),
                      target="report")
        st["last_status"] = time.time()
        st["runs"] = st["sent_hour"] = st["closed_hour"] = 0
    print(f"strong setups: {len(cands)}, graded: {len(final)}, sent: {len(blocks)}, "
          f"open: {len(st['open'])}, volatile-skipped: {skipped_vol}, errors: {errors} {err_syms}", flush=True)
    with open(STATE_FILE, "w") as f:
        json.dump(_clean(st), f, indent=1, sort_keys=True, allow_nan=False)
    if errors > len(symbols) // 2:
        sys.exit(1)


if __name__ == "__main__":
    main()

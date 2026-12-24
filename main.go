import asyncio, json, time, os, requests
from collections import defaultdict, deque
import websockets

DEFAULTS = {
    "volume_filter_enabled": False,
    "volume_min": 10000,
    "rsi_filter_enabled": False,
    "rvol_filter_enabled": False,
    "rvol_multiplier": 3.0,
    "rvol_by_timeframe": {"1m": 3.0, "3m": 3.0, "5m": 2.5, "15m": 1.5, "30m": 1.0, "1h": 1.0, "2h": 1.0, "4h": 1.0},
    "timeframe": "3m",
    "min_up_buckets": 3,
    "rsi_min": 30,
    "rsi_max": 75,
    "sound_alert": True,
    "money_in_threshold": 50000,
}
# RVOL suggested values per timeframe (editable starting points, stored in settings too):
# 1m: 3.0 | 3m: 3.0 | 5m: 2.5 | 15m: 1.5 | 30m: 1.0 | 1h: 1.0 | 2h: 1.0 | 4h: 1.0

if os.path.exists("settings.json"):
    with open("settings.json") as f:
        cfg = {**DEFAULTS, **json.load(f)}
else:
    cfg = DEFAULTS
    with open("settings.json", "w") as f:
        json.dump(DEFAULTS, f, indent=2)

VOLUME_FILTER_ENABLED = cfg["volume_filter_enabled"]
VOLUME_MIN = cfg["volume_min"]
RSI_FILTER_ENABLED = cfg["rsi_filter_enabled"]
TIMEFRAME = cfg["timeframe"]
TF_MAP = {"1m":60, "3m":180, "5m":300, "15m":900, "30m":1800, "1h":3600, "2h":7200, "4h":14400}
WINDOW_SEC = TF_MAP.get(TIMEFRAME, 180)
BUCKET_SEC = 15
MIN_UP_BUCKETS = cfg["min_up_buckets"]
RSI_PERIOD = 14
RSI_MIN = cfg["rsi_min"]
RSI_MAX = cfg["rsi_max"]
SOUND_ALERT = cfg["sound_alert"]
MONEY_IN_THRESHOLD = cfg["money_in_threshold"]
RVOL_FILTER_ENABLED = cfg["rvol_filter_enabled"]
RVOL_MULTIPLIER = cfg["rvol_multiplier"]
RVOL_BY_TF = cfg.get("rvol_by_timeframe", {})
ACTIVE_RVOL = RVOL_BY_TF.get(TIMEFRAME, RVOL_MULTIPLIER)

# --- DUAL WEBSOCKET: try primary, fall back to secondary if blocked ---
# FIX 1: '!' in stream name must be URL-encoded as %21
# FIX 2: !ticker@arr was DISCONTINUED by Binance on Nov 18, 2025.
#         Official replacement: !miniTicker@arr (24h ticker stats, lighter payload)
# FIX 3: Server pings every 20s (changed Feb 2025), must pong within 1 min
# FIX 4: Connection dies after exactly 24h - force reconnect before that
URLS = [
    "wss://stream.binance.com:9443/ws/%21miniTicker@arr",      # primary (encoded !)
    "wss://data-stream.binance.vision/ws/%21miniTicker@arr",  # fallback (encoded ! too)
]
MAX_CONN_LIFETIME = 23 * 3600  # reconnect 1h before the 24h kill
# ------------------------------------------------------------------

MAX_BUCKETS = WINDOW_SEC // BUCKET_SEC
MAX_PRICES = 200
MAX_MACD = 9
MAX_VOL = 48

tickers = defaultdict(float)
volumes = defaultdict(float)
prev_volumes = defaultdict(float)
buckets = defaultdict(lambda: deque())
prices_hist = defaultdict(lambda: deque())
ema_fast = defaultdict(lambda: None)
ema_slow = defaultdict(lambda: None)
macd_hist = defaultdict(lambda: deque())
vol_hist = defaultdict(lambda: deque())

def _trim(d, n):
    while len(d) > n: d.popleft()

def ema(prev, price, period):
    if prev is None: return price
    k = 2/(period+1)
    return price*k + prev*(1-k)

def handle(d):
    # miniTicker fields: s=symbol, c=close, q=quote volume, h=high, l=low, o=open, v=base volume
    sym, price = d["s"], float(d["c"])
    tickers[sym] = price
    prev_volumes[sym] = volumes[sym]
    volumes[sym] = float(d["q"])
    now = time.time(); bk = int(now // BUCKET_SEC)
    b = buckets[sym]
    if not b or b[-1][0] != bk:
        b.append([bk, price, price, volumes[sym]])
    else:
        b[-1][1] = min(b[-1][1], price)
        b[-1][2] = max(b[-1][2], price)
        b[-1][3] = volumes[sym]
    _trim(b, MAX_BUCKETS)
    prices_hist[sym].append(price)
    _trim(prices_hist[sym], MAX_PRICES)
    ema_fast[sym] = ema(ema_fast[sym], price, 9)
    ema_slow[sym] = ema(ema_slow[sym], price, 21)
    if ema_fast[sym] and ema_slow[sym]:
        macd_hist[sym].append(ema_fast[sym] - ema_slow[sym])
        _trim(macd_hist[sym], MAX_MACD)
    if len(b) >= 2 and b[-2][0] != bk:
        prev_bucket_vol = b[-3][3] if len(b) > 2 else 0
        vol_hist[sym].append(max(b[-2][3] - prev_bucket_vol, 0))
        _trim(vol_hist[sym], MAX_VOL)

def rsi(sym):
    ph = list(prices_hist[sym])
    if len(ph) < RSI_PERIOD+1: return None
    recent = ph[-(RSI_PERIOD+1):]
    g = [max(recent[i]-recent[i-1],0) for i in range(1,len(recent))]
    l = [max(recent[i-1]-recent[i],0) for i in range(1,len(recent))]
    ag, al = sum(g)/RSI_PERIOD, sum(l)/RSI_PERIOD
    return 100 if al==0 else 100-100/(1+ag/al)

def rvol(sym):
    vh = list(vol_hist[sym])
    if len(vh) < 10: return None
    med = sorted(vh)[len(vh)//2]
    if med <= 0: return None
    cur = vh[-1]
    return cur / med

def macd_signal(sym):
    h = list(macd_hist[sym])
    if len(h) < 9: return None, None
    signal = sum(h[-9:])/9
    return h[-1], signal

async def analyze():
    res = []
    for sym, vol in volumes.items():
        if VOLUME_FILTER_ENABLED:
            b = buckets[sym]
            if len(b) < 2: continue
            recent_vol = b[-1][3] - b[-2][3]
            if recent_vol < VOLUME_MIN: continue
        b = buckets[sym]
        if len(b) < 2: continue
        ups = sum(1 for i in range(1,len(b)) if b[i][2] > b[i-1][2])
        if ups < MIN_UP_BUCKETS: continue
        r = rsi(sym)
        if RSI_FILTER_ENABLED:
            if r is None or r < RSI_MIN or r > RSI_MAX: continue
        elif r is None: continue
        rv = rvol(sym)
        if RVOL_FILTER_ENABLED:
            if rv is None or rv < ACTIVE_RVOL: continue
        elif rv is None: rv = 0
        ml, ms = macd_signal(sym)
        if ml is None or ms is None: continue
        if ml <= ms: continue
        ef, es = ema_fast[sym], ema_slow[sym]
        if ef is None or es is None: continue
        jump = volumes[sym] - prev_volumes.get(sym, volumes[sym])
        if jump >= MONEY_IN_THRESHOLD:
            money_in = f"Money In: {jump/1e3:.1f}K" if jump < 1_000_000 else f"Money In: {jump/1e6:.1f}M"
        elif jump > 0:
            money_in = f"Money In: {jump/1e3:.1f}K"
        else:
            money_in = "Quiet"
        res.append((sym, ups, r, rv, ef, es, vol, tickers[sym], money_in))
    res.sort(key=lambda x: -x[1])
    print(f"[DATA] tracking {len(volumes)} symbols | buckets filled: {sum(1 for b in buckets.values() if len(b)>=2)}")
    if res:
        print("\n=== Opportunities ===")
        for sym, ups, r, rv, ef, es, vol, p, money_in in res[:12]:
            tag = "Bullish" if ef > es else "Watch"
            print(f"{sym} | {p:.6f} | Ups {ups}/{len(buckets[sym])} | RSI {r:.0f} | RVOL {rv:.1f}x | MACD {tag} | Vol {vol/1e6:.1f}M | {money_in}")
        if SOUND_ALERT:
            print("\a")

def load_history():
    print("Loading historical candles...")
    try:
        r = requests.get(f"https://api.binance.com/api/v3/exchangeInfo", timeout=15)
        symbols = [s["symbol"] for s in r.json()["symbols"] if s["status"] == "TRADING" and s["quoteAsset"] == "USDT" and s["isSpotTradingAllowed"]]
    except Exception as e:
        print(f"Failed to fetch symbols: {e}")
        return
    loaded = 0
    for sym in symbols:
        try:
            k = requests.get(f"https://api.binance.com/api/v3/klines?symbol={sym}&interval={TIMEFRAME}&limit=50", timeout=10).json()
            for c in k:
                prices_hist[sym].append(float(c[4]))
                vol_hist[sym].append(float(c[5]))
                ema_fast[sym] = ema(ema_fast[sym], float(c[4]), 9)
                ema_slow[sym] = ema(ema_slow[sym], float(c[4]), 21)
                if ema_fast[sym] and ema_slow[sym]:
                    macd_hist[sym].append(ema_fast[sym] - ema_slow[sym])
            loaded += 1
            if loaded % 50 == 0:
                print(f"  loaded {loaded}/{len(symbols)}")
        except Exception:
            pass
    print(f"History loaded for {loaded} symbols")

async def scanner():
    asyncio.create_task(asyncio.to_thread(load_history))
    for url in URLS:
        conn_start = time.time()
        while True:
            # force reconnect before Binance's 24h kill switch
            if time.time() - conn_start > MAX_CONN_LIFETIME:
                print(f"Approaching 24h limit on {url}, forcing reconnect...")
                break
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,   # Binance pings every 20s (Feb 2025 change)
                    ping_timeout=60,    # must respond within 1 minute
                ) as ws:
                    print(f"WebSocket connected via {url}, waiting for data...")
                    while True:
                        msg = await asyncio.wait_for(ws.recv(), timeout=65)
                        data = json.loads(msg)
                        # miniTicker comes as a single object, not an array
                        if isinstance(data, list):
                            for d in data:
                                handle(d)
                        else:
                            handle(data)
                        await analyze()
                        await asyncio.sleep(5)
            except Exception as e:
                print(f"Connection error on {url}: {e}, trying next URL...")
                break  # move to next URL in the list
    print("All WebSocket URLs failed. Exiting.")

asyncio.run(scanner())

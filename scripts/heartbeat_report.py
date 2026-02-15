#!/usr/bin/env python3
import csv
import io
import json
import math
import os
import statistics
import urllib.parse
import urllib.request
from datetime import datetime, timezone

STOOQ_QUOTE = "https://stooq.com/q/l/?s={sym}&f=sd2t2ohlcv&h&e=csv"
STOOQ_DAILY = "https://stooq.com/q/d/l/?s={sym}&i=d"
_FETCH_CACHE = {}

SYMS = {
    "SLV": "slv.us",
    "GLD": "gld.us",
    "SPY": "spy.us",
    "QQQ": "qqq.us",
    "IWV": "iwv.us",
    "BTC": "btcusd",
    "UUP": "uup.us",
}

FIB = {
    "slv_down_50": 68.20,
    "slv_down_618": 58.36,
    "slv_up_236": 90.18,
    "slv_prev_high": 109.83,
}

ALERT_CAP_PER_DAY = 6
STATE_PATH = "memory/heartbeat-state.json"

# Phase-2 scaling scaffold (major indexes / broad universe)
UNIVERSE_SCaffold = {
    "index_proxies": ["SPY", "QQQ", "IWV"],
    "core_assets": ["SLV", "GLD", "BTC", "UUP"],
}

UNIVERSE_BATCH = {
    # liquid cross-sector starter basket (fast, low-noise)
    "AAPL": "aapl.us", "MSFT": "msft.us", "NVDA": "nvda.us", "AMZN": "amzn.us",
    "GOOGL": "googl.us", "META": "meta.us", "JPM": "jpm.us", "XOM": "xom.us",
}


def fetch_csv(url):
    if url in _FETCH_CACHE:
        return _FETCH_CACHE[url]
    with urllib.request.urlopen(url, timeout=6) as r:
        txt = r.read().decode("utf-8", errors="ignore")
    _FETCH_CACHE[url] = txt
    return txt


def parse_quote(sym):
    txt = fetch_csv(STOOQ_QUOTE.format(sym=sym))
    row = list(csv.DictReader(io.StringIO(txt)))[0]
    if row.get("Close") in (None, "N/D", ""):
        return None
    return {
        "date": row["Date"],
        "open": float(row["Open"]),
        "high": float(row["High"]),
        "low": float(row["Low"]),
        "close": float(row["Close"]),
        "volume": float(row["Volume"]) if row.get("Volume") not in (None, "", "N/D") else None,
    }


def parse_daily(sym):
    txt = fetch_csv(STOOQ_DAILY.format(sym=sym))
    out = []
    for r in csv.DictReader(io.StringIO(txt)):
        try:
            c = float(r["Close"])
            v = float(r["Volume"]) if r.get("Volume") not in (None, "", "N/D") else None
            out.append({"date": r["Date"], "close": c, "volume": v})
        except Exception:
            continue
    return out


def pct(a, b):
    if not b:
        return 0.0
    return (a / b - 1.0) * 100.0


def returns(series):
    rets = []
    for i in range(1, len(series)):
        if series[i - 1] > 0:
            rets.append(series[i] / series[i - 1] - 1.0)
    return rets


def corr(a, b):
    n = min(len(a), len(b))
    if n < 5:
        return None
    xa, xb = a[-n:], b[-n:]
    ma, mb = statistics.fmean(xa), statistics.fmean(xb)
    da = [x - ma for x in xa]
    db = [x - mb for x in xb]
    va = math.sqrt(sum(x * x for x in da))
    vb = math.sqrt(sum(x * x for x in db))
    if va == 0 or vb == 0:
        return None
    return sum(x * y for x, y in zip(da, db)) / (va * vb)


def load_state():
    try:
        if os.path.exists(STATE_PATH):
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        pass
    return {"date": None, "alertsSent": 0, "prevConfidence": 52}


def save_state(state):
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(state, f)


def fetch_yahoo_options_summary(symbol="SLV"):
    # Free/lean best-effort options check; may fail/rate-limit.
    try:
        url = f"https://query2.finance.yahoo.com/v7/finance/options/{urllib.parse.quote(symbol)}"
        with urllib.request.urlopen(url, timeout=20) as r:
            data = json.load(r)
        result = data["optionChain"]["result"][0]
        opts = result.get("options", [])
        if not opts:
            return None
        chain = opts[0]
        calls = chain.get("calls", [])
        puts = chain.get("puts", [])
        call_vol = sum(x.get("volume") or 0 for x in calls)
        put_vol = sum(x.get("volume") or 0 for x in puts)
        call_oi = sum(x.get("openInterest") or 0 for x in calls)
        put_oi = sum(x.get("openInterest") or 0 for x in puts)
        return {
            "callVol": call_vol,
            "putVol": put_vol,
            "callOI": call_oi,
            "putOI": put_oi,
            "putCallVol": (put_vol / call_vol) if call_vol else None,
        }
    except Exception:
        return None


def analyze_universe_batch():
    leaders = []
    for ticker, sym in UNIVERSE_BATCH.items():
        try:
            d = parse_daily(sym)
            if len(d) < 60:
                continue
            closes = [x["close"] for x in d]
            r1 = pct(closes[-1], closes[-2])
            sma20 = statistics.fmean(closes[-20:])
            sma50 = statistics.fmean(closes[-50:])
            score = 0
            if closes[-1] > sma20:
                score += 1
            if sma20 > sma50:
                score += 1
            if r1 > 1.25:
                score += 1
            if r1 < -1.25:
                score -= 1
            leaders.append({"ticker": ticker, "r1": r1, "score": score})
        except Exception:
            continue
    leaders.sort(key=lambda x: (x["score"], x["r1"]), reverse=True)
    laggards = sorted(leaders, key=lambda x: (x["score"], x["r1"]))
    return leaders[:3], laggards[:3]


def market_profile_spy(spy_daily, bins=24, lookback=60):
    rows = [r for r in spy_daily[-lookback:] if r.get("close") and r.get("volume")]
    if len(rows) < 20:
        return None
    closes = [r["close"] for r in rows]
    vols = [r["volume"] for r in rows]
    lo, hi = min(closes), max(closes)
    if hi <= lo:
        return None
    step = (hi - lo) / bins
    bucket_vol = [0.0 for _ in range(bins)]
    for c, v in zip(closes, vols):
        idx = min(bins - 1, max(0, int((c - lo) / step)))
        bucket_vol[idx] += v

    poc_idx = max(range(bins), key=lambda i: bucket_vol[i])
    poc_price = lo + (poc_idx + 0.5) * step

    total = sum(bucket_vol)
    target = total * 0.70
    used = bucket_vol[poc_idx]
    selected = {poc_idx}
    l, r = poc_idx - 1, poc_idx + 1
    while used < target and (l >= 0 or r < bins):
        lv = bucket_vol[l] if l >= 0 else -1
        rv = bucket_vol[r] if r < bins else -1
        if rv >= lv:
            if r < bins:
                selected.add(r)
                used += bucket_vol[r]
                r += 1
            elif l >= 0:
                selected.add(l)
                used += bucket_vol[l]
                l -= 1
        else:
            if l >= 0:
                selected.add(l)
                used += bucket_vol[l]
                l -= 1
            elif r < bins:
                selected.add(r)
                used += bucket_vol[r]
                r += 1

    val_idx = min(selected)
    vah_idx = max(selected)
    val = lo + val_idx * step
    vah = lo + (vah_idx + 1) * step
    return {"poc": round(poc_price, 2), "val": round(val, 2), "vah": round(vah, 2), "lookbackDays": lookback}


def main():
    quotes = {}
    hist = {}
    data_errors = []
    for k, v in SYMS.items():
        try:
            quotes[k] = parse_quote(v)
        except Exception as e:
            quotes[k] = None
            data_errors.append(f"quote:{k}")
        try:
            hist[k] = parse_daily(v)
        except Exception:
            hist[k] = []
            data_errors.append(f"daily:{k}")

    slv = quotes.get("SLV")
    triggers = []
    drivers = []

    # Fib breach checks
    if slv:
        c = slv["close"]
        if c < FIB["slv_down_50"]:
            triggers.append(f"SLV below 50% fib ({c:.2f} < {FIB['slv_down_50']:.2f})")
        if c < FIB["slv_down_618"]:
            triggers.append(f"SLV below 61.8% fib ({c:.2f} < {FIB['slv_down_618']:.2f})")
        if c > FIB["slv_up_236"]:
            triggers.append(f"SLV above 23.6% fib resistance ({c:.2f} > {FIB['slv_up_236']:.2f})")

    # Volume anomaly (SLV)
    slv_hist = hist["SLV"]
    if len(slv_hist) >= 21 and slv and slv["volume"]:
        vols = [x["volume"] for x in slv_hist[-21:-1] if x["volume"]]
        if vols:
            avg20 = statistics.fmean(vols)
            ratio = slv["volume"] / avg20 if avg20 else 0
            if ratio >= 1.8:
                triggers.append(f"SLV volume anomaly: {ratio:.2f}x 20d avg")
            drivers.append(f"SLV vol ratio {ratio:.2f}x vs 20d")

    # Vol regime proxy using SPY realized vol
    spy_closes = [x["close"] for x in hist["SPY"]]
    if len(spy_closes) >= 61:
        r = returns(spy_closes)
        rv20 = statistics.pstdev(r[-20:]) * math.sqrt(252) * 100
        rv60 = statistics.pstdev(r[-60:]) * math.sqrt(252) * 100
        if rv20 > rv60 * 1.25:
            triggers.append(f"Vol regime shift proxy: SPY RV20 {rv20:.1f}% > 1.25x RV60 {rv60:.1f}%")
        drivers.append(f"SPY RV20 {rv20:.1f}% vs RV60 {rv60:.1f}%")

    # Correlation break (SLV with SPY/QQQ/UUP)
    slv_r = returns([x["close"] for x in hist.get("SLV", [])])
    for k in ("SPY", "QQQ", "UUP"):
        r2 = returns([x["close"] for x in hist[k]])
        c20 = corr(slv_r[-20:], r2[-20:]) if len(slv_r) >= 20 and len(r2) >= 20 else None
        c60 = corr(slv_r[-60:], r2[-60:]) if len(slv_r) >= 60 and len(r2) >= 60 else None
        if c20 is not None and c60 is not None:
            delta = abs(c20 - c60)
            if delta >= 0.35:
                triggers.append(f"Corr break SLV-{k}: 20d {c20:+.2f} vs 60d {c60:+.2f}")

    # Market profile proxy (SPY as S&P proxy): POC / Value Area
    mp = market_profile_spy(hist.get("SPY", []), bins=24, lookback=60)
    if mp:
        drivers.append(f"SPY profile POC {mp['poc']} | VA {mp['val']}-{mp['vah']}")

    # Options activity: primary (Yahoo options summary), fallback (underlying proxy)
    options_mode = "fallback-proxy"
    opt = fetch_yahoo_options_summary("SLV")
    if opt:
        options_mode = "yahoo-chain"
        pcv = opt.get("putCallVol")
        tot_vol = (opt.get("callVol") or 0) + (opt.get("putVol") or 0)
        if tot_vol >= 50000:
            if pcv is not None and (pcv >= 1.8 or pcv <= 0.55):
                triggers.append(f"SLV unusual options activity: put/call vol skew {pcv:.2f} on high chain volume")
            drivers.append(f"SLV options vol C/P: {opt.get('callVol',0)}/{opt.get('putVol',0)}")
    elif slv and len(slv_hist) >= 6 and slv["volume"]:
        recent = [x["volume"] for x in slv_hist[-6:-1] if x["volume"]]
        if recent:
            avg5 = statistics.fmean(recent)
            if avg5 and (slv["volume"] / avg5) >= 2.2:
                triggers.append("SLV unusual options ACTIVITY PROXY: outsized underlying volume shock")

    # Score (stabilized confidence to reduce noisy swings)
    raw_conf = 50 + min(30, len(triggers) * 7)
    if slv and slv["close"] < FIB["slv_down_50"]:
        raw_conf += 4
    if any("Vol regime shift" in t for t in triggers):
        raw_conf += 3
    raw_conf = max(40, min(85, raw_conf))

    state = load_state()
    today = datetime.now().strftime("%Y-%m-%d")
    if state.get("date") != today:
        state = {"date": today, "alertsSent": 0, "prevConfidence": 52}

    prev_conf = state.get("prevConfidence", 52)
    conf = round(prev_conf * 0.7 + raw_conf * 0.3)
    state["prevConfidence"] = conf

    if len(triggers) >= 3:
        light = "Bear"
    elif len(triggers) == 2:
        light = "Neutral"
    elif len(triggers) == 1:
        light = "Neutral"
    else:
        light = "Neutral"

    top = []
    if slv:
        top.append(f"SLV close {slv['close']:.2f} vs fib 50% {FIB['slv_down_50']:.2f}")
    top.extend(drivers[:2])
    while len(top) < 3:
        top.append("No high-confidence trigger detected")

    is_major_fib = any("below 50% fib" in t or "below 61.8% fib" in t or "above 23.6% fib" in t for t in triggers)
    has_vol_confirm = any("volume anomaly" in t for t in triggers)
    has_volreg_confirm = any("Vol regime shift" in t for t in triggers)
    critical = bool(is_major_fib and (has_vol_confirm or has_volreg_confirm))

    trigger_count = len(triggers)
    should_alert = trigger_count > 0 and (state["alertsSent"] < ALERT_CAP_PER_DAY or critical)
    if should_alert:
        state["alertsSent"] += 1

    leaders, laggards = analyze_universe_batch()
    save_state(state)

    out = {
        "asOf": datetime.now(timezone.utc).isoformat(),
        "trafficLight": light,
        "confidence": conf,
        "topDrivers": top[:3],
        "triggers": triggers,
        "critical": critical,
        "shouldAlert": should_alert,
        "alertsSentToday": state["alertsSent"],
        "alertCap": ALERT_CAP_PER_DAY,
        "optionsMode": options_mode,
        "universeLeaders": leaders,
        "universeLaggards": laggards,
        "marketProfileSPY": mp,
        "dataQuality": {"errors": data_errors, "errorCount": len(data_errors)},
        "notes": [
            "Lean mode data source: Stooq (free) + Yahoo options best-effort.",
            "Index-universe batch scan active on a liquid cross-sector starter basket."
        ]
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

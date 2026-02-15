#!/usr/bin/env python3
import csv
import io
import json
import math
import statistics
import urllib.request
from datetime import datetime, timezone

STOOQ_QUOTE = "https://stooq.com/q/l/?s={sym}&f=sd2t2ohlcv&h&e=csv"
STOOQ_DAILY = "https://stooq.com/q/d/l/?s={sym}&i=d"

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


def fetch_csv(url):
    with urllib.request.urlopen(url, timeout=20) as r:
        return r.read().decode("utf-8", errors="ignore")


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


def main():
    quotes = {k: parse_quote(v) for k, v in SYMS.items()}
    hist = {k: parse_daily(v) for k, v in SYMS.items()}

    slv = quotes["SLV"]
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
    slv_r = returns([x["close"] for x in hist["SLV"]])
    for k in ("SPY", "QQQ", "UUP"):
        r2 = returns([x["close"] for x in hist[k]])
        c20 = corr(slv_r[-20:], r2[-20:]) if len(slv_r) >= 20 and len(r2) >= 20 else None
        c60 = corr(slv_r[-60:], r2[-60:]) if len(slv_r) >= 60 and len(r2) >= 60 else None
        if c20 is not None and c60 is not None:
            delta = abs(c20 - c60)
            if delta >= 0.35:
                triggers.append(f"Corr break SLV-{k}: 20d {c20:+.2f} vs 60d {c60:+.2f}")

    # Options activity proxy (lean mode)
    # NOTE: true options flow not available in this free feed; use a conservative proxy.
    if slv and len(slv_hist) >= 6 and slv["volume"]:
        recent = [x["volume"] for x in slv_hist[-6:-1] if x["volume"]]
        if recent:
            avg5 = statistics.fmean(recent)
            if avg5 and (slv["volume"] / avg5) >= 2.2:
                triggers.append("SLV unusual options ACTIVITY PROXY: outsized underlying volume shock")

    # Score
    if len(triggers) >= 3:
        light = "Bear"
        conf = 73
    elif len(triggers) == 2:
        light = "Neutral"
        conf = 62
    elif len(triggers) == 1:
        light = "Neutral"
        conf = 56
    else:
        light = "Neutral"
        conf = 52

    top = []
    if slv:
        top.append(f"SLV close {slv['close']:.2f} vs fib 50% {FIB['slv_down_50']:.2f}")
    top.extend(drivers[:2])
    while len(top) < 3:
        top.append("No high-confidence trigger detected")

    out = {
        "asOf": datetime.now(timezone.utc).isoformat(),
        "trafficLight": light,
        "confidence": conf,
        "topDrivers": top[:3],
        "triggers": triggers,
        "notes": [
            "Lean mode data source: Stooq (free).",
            "Unusual options uses proxy until dedicated options flow/OI feed is wired."
        ]
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()

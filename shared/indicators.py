"""Reference implementation of the Node1 indicator set (same definitions as migration 0011).

Pure Python, one function per indicator, written independently of the SQL loop so the two
can check each other. Input: bars as dicts with open/high/low/close/base_volume/quote_volume
(numbers or Decimals) and bucket_start (datetime), ordered by time. Output lists are aligned with
the input; None where an indicator is not defined yet.
"""
from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC
from math import sqrt

Series = list[float | None]


def sma(values: Sequence[float], n: int) -> Series:
    return [None if i + 1 < n else sum(values[i + 1 - n:i + 1]) / n for i in range(len(values))]


def ema(values: Sequence[float | None], n: int) -> Series:
    """EMA over the defined (non-None) tail of values; SMA of the first n as seed."""
    out: Series = [None] * len(values)
    alpha = 2.0 / (n + 1)
    defined = [i for i, v in enumerate(values) if v is not None]
    if len(defined) < n:
        return out
    seed_at = defined[n - 1]
    e = sum(values[i] for i in defined[:n]) / n
    out[seed_at] = e
    for i in defined[n:]:
        e = e + (values[i] - e) * alpha
        out[i] = e
    return out


def wilder(values: Sequence[float], n: int) -> Series:
    """Wilder smoothing: mean of the first n values, then (prev * (n-1) + x) / n."""
    out: Series = [None] * len(values)
    if len(values) < n:
        return out
    a = sum(values[:n]) / n
    out[n - 1] = a
    for i in range(n, len(values)):
        a = (a * (n - 1) + values[i]) / n
        out[i] = a
    return out


def rsi(closes: Sequence[float], n: int = 14) -> Series:
    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = wilder([max(c, 0.0) for c in changes], n)
    losses = wilder([max(-c, 0.0) for c in changes], n)
    out: Series = [None]
    for g, loss in zip(gains, losses, strict=True):
        if g is None:
            out.append(None)
        elif loss == 0:
            out.append(50.0 if g == 0 else 100.0)
        else:
            out.append(100 - 100 / (1 + g / loss))
    return out


def macd(closes: Sequence[float]) -> tuple[Series, Series, Series]:
    e12, e26 = ema(closes, 12), ema(closes, 26)
    line = [None if b is None else a - b for a, b in zip(e12, e26, strict=True)]
    signal = ema(line, 9)
    hist = [None if s is None else m - s for m, s in zip(line, signal, strict=True)]
    return line, signal, hist


def stochastic(highs, lows, closes, n: int = 14, smooth_k: int = 3, smooth_d: int = 3):
    raw: Series = []
    for i in range(len(closes)):
        if i + 1 < n:
            raw.append(None)
            continue
        hh, ll = max(highs[i + 1 - n:i + 1]), min(lows[i + 1 - n:i + 1])
        raw.append(50.0 if hh == ll else 100 * (closes[i] - ll) / (hh - ll))
    return _sma_defined(raw, smooth_k), _sma_defined(_sma_defined(raw, smooth_k), smooth_d)


def _sma_defined(values: Series, n: int) -> Series:
    out: Series = []
    for i in range(len(values)):
        window = values[max(0, i + 1 - n):i + 1]
        out.append(sum(window) / n if len(window) == n and None not in window else None)
    return out


def bollinger(closes: Sequence[float], n: int = 20, k: float = 2.0):
    mid = sma(closes, n)
    upper: Series = []
    lower: Series = []
    for i, m in enumerate(mid):
        if m is None:
            upper.append(None)
            lower.append(None)
            continue
        window = closes[i + 1 - n:i + 1]
        sd = sqrt(sum((x - m) ** 2 for x in window) / n)
        upper.append(m + k * sd)
        lower.append(m - k * sd)
    return mid, upper, lower


def atr(highs, lows, closes, n: int = 14) -> Series:
    tr = [highs[0] - lows[0]] + [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))]
    return wilder(tr, n)


def vwap(bars: Sequence[dict], interval: str) -> Series:
    def pv(b):
        q = b.get("quote_volume")
        if q is not None:
            return float(q)
        typical = (float(b["high"]) + float(b["low"]) + float(b["close"])) / 3
        return typical * float(b["base_volume"])
    out: Series = []
    if interval in ("1m", "1h"):
        day, spv, sv = None, 0.0, 0.0
        for b in bars:
            d = b["bucket_start"].astimezone(UTC).date()
            if d != day:
                day, spv, sv = d, 0.0, 0.0
            spv += pv(b)
            sv += float(b["base_volume"])
            out.append(spv / sv if sv else None)
        return out
    for i in range(len(bars)):
        window = bars[max(0, i - 19):i + 1]
        sv = sum(float(b["base_volume"]) for b in window)
        out.append(sum(pv(b) for b in window) / sv if sv else None)
    return out


def compute(bars: Sequence[dict], interval: str) -> list[dict]:
    """All indicators of migration 0011 for bars (oldest first)."""
    h = [float(b["high"]) for b in bars]
    lo = [float(b["low"]) for b in bars]
    c = [float(b["close"]) for b in bars]
    line, signal, hist = macd(c)
    k, d = stochastic(h, lo, c)
    mid, up, low = bollinger(c)
    cols = {
        "sma_20": sma(c, 20), "sma_50": sma(c, 50), "sma_200": sma(c, 200),
        "ema_12": ema(c, 12), "ema_26": ema(c, 26), "vwap": vwap(bars, interval),
        "rsi_14": rsi(c), "macd": line, "macd_signal": signal, "macd_hist": hist,
        "stoch_k": k, "stoch_d": d, "bb_middle": mid, "bb_upper": up, "bb_lower": low,
        "atr_14": atr(h, lo, c),
    }
    return [{name: values[i] for name, values in cols.items()} for i in range(len(bars))]

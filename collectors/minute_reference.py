"""Minute BTC/USD reference price from several venues, 2018 -> (design decisions 2026-10-29/31).

Venues: Bitstamp BTC/USD, Coinbase BTC-USD (USD quoted), Binance BTCUSDC, OKX BTC-USDT
(stablecoin quoted). Kraken is not a minute venue. Rules (METHOD_VERSION):
  * per venue only OBSERVED minutes count (trades happened); the venue's 1m close is its price;
  * stablecoin quotes are taken at par, 1 USDC = 1 USDT = 1 USD (design decision 2026-10-31,
    "Mindig 1:1"); Binance minutes filled from USDT (substituted_from = 'USDT') are used, also
    at par, flagged `binance_substituted_usdt`;
  * 3+ venues: a venue more than OUTLIER (1 %) away from the median of the OTHER venues is
    dropped for that minute, flag `excluded_outlier:<venue>`; if that would drop every venue,
    all are kept and the minute is flagged `divergent`;
  * 2 venues more than 1 % apart: a USD-quoted venue wins over a stablecoin-quoted one (the
    other is dropped, `excluded_outlier:<venue>`); two venues of the same kind are both kept,
    flag `divergent`;
  * the reference is the arithmetic mean of the remaining closes; 1 venue -> `single_source`;
  * a minute without any venue has no row (no interpolation, never 0).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

METHOD_VERSION = "minute-mean-closes/1"
OUTLIER = Decimal("0.01")
USD_VENUES = frozenset({"bitstamp", "coinbase"})
STABLE_VENUES = frozenset({"binance", "okx"})
VENUES = ("binance", "bitstamp", "coinbase", "okx")
Q = Decimal("0.00000001")


@dataclass(frozen=True)
class Obs:
    price: Decimal
    substituted: bool = False  # Binance minute filled from USDT


@dataclass(frozen=True)
class RefMinute:
    minute: int  # epoch seconds, start of [minute, minute + 60)
    price: Decimal
    sources: dict  # venue -> close used in the mean
    spread: Decimal  # (max - min) / mean of the used closes
    flags: tuple[str, ...]


def _median(values: list[Decimal]) -> Decimal:
    v = sorted(values)
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def reference_minute(minute: int, obs: dict[str, Obs]) -> RefMinute | None:
    if not obs:
        return None
    unknown = set(obs) - set(VENUES)
    if unknown:
        raise ValueError(f"unknown venue(s) {sorted(unknown)}")
    prices = {v: o.price for v, o in obs.items()}
    flags: list[str] = []
    keep = dict(prices)
    if len(prices) >= 3:
        out = [v for v, p in prices.items()
               if abs(p / _median([q for w, q in prices.items() if w != v]) - 1) > OUTLIER]
        if len(out) == len(prices):
            flags.append("divergent")
        else:
            for v in sorted(out):
                del keep[v]
                flags.append(f"excluded_outlier:{v}")
    elif len(prices) == 2:
        (a, pa), (b, pb) = sorted(prices.items())
        if abs(pa / pb - 1) > OUTLIER or abs(pb / pa - 1) > OUTLIER:
            usd = [v for v in (a, b) if v in USD_VENUES]
            if len(usd) == 1:
                lost = b if usd[0] == a else a
                del keep[lost]
                flags.append(f"excluded_outlier:{lost}")
            else:
                flags.append("divergent")
    if len(keep) == 1:
        flags.insert(0, "single_source")
    if "binance" in keep and obs["binance"].substituted:
        flags.append("binance_substituted_usdt")
    mean = sum(keep.values()) / len(keep)
    spread = (max(keep.values()) - min(keep.values())) / mean
    return RefMinute(minute, mean.quantize(Q), {v: keep[v] for v in sorted(keep)},
                     spread.quantize(Q), tuple(flags))


@dataclass
class Summary:
    minutes: int = 0
    by_sources: dict = field(default_factory=dict)  # used venues -> minutes
    by_available: dict = field(default_factory=dict)  # observed venues -> minutes
    excluded: dict = field(default_factory=dict)  # venue -> minutes dropped as outlier
    divergent: int = 0
    substituted: int = 0
    venue_minutes: dict = field(default_factory=dict)  # venue -> minutes observed

    def add(self, r: RefMinute, available: int, observed: list[str]) -> None:
        self.minutes += 1
        n = len(r.sources)
        self.by_sources[n] = self.by_sources.get(n, 0) + 1
        self.by_available[available] = self.by_available.get(available, 0) + 1
        for v in observed:
            self.venue_minutes[v] = self.venue_minutes.get(v, 0) + 1
        for f in r.flags:
            if f.startswith("excluded_outlier:"):
                v = f.split(":", 1)[1]
                self.excluded[v] = self.excluded.get(v, 0) + 1
        self.divergent += "divergent" in r.flags
        self.substituted += "binance_substituted_usdt" in r.flags

    def merge(self, other: Summary) -> None:
        self.minutes += other.minutes
        self.divergent += other.divergent
        self.substituted += other.substituted
        for name in ("by_sources", "by_available", "excluded", "venue_minutes"):
            mine = getattr(self, name)
            for k, v in getattr(other, name).items():
                mine[k] = mine.get(k, 0) + v

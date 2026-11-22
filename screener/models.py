"""Shared, provider-neutral value objects."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class Candle:
    symbol: str
    timestamp: datetime  # candle open, Asia/Kolkata timezone
    open: float
    high: float
    low: float
    close: float
    volume: int
    volume_complete: bool = True
    source: str = "unknown"


@dataclass(frozen=True)
class Tick:
    symbol: str
    timestamp: datetime
    price: float
    cumulative_volume: int | None = None
    last_quantity: int | None = None
    session_open: float | None = None
    source: str = "unknown"


@dataclass(frozen=True)
class OrderBookSnapshot:
    """Provider-neutral top-five bid/ask depth for one instrument."""

    symbol: str
    timestamp: datetime
    bid_prices: tuple[float, ...]
    bid_sizes: tuple[float, ...]
    ask_prices: tuple[float, ...]
    ask_sizes: tuple[float, ...]
    source: str = "unknown"


@dataclass
class AlertEvent:
    event_id: str
    symbol: str
    timeframe: str
    candle_time: datetime
    matched_rules: list[str]
    values: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Gap:
    symbol: str
    session_date: str
    reason: str
    status: str = "missing"

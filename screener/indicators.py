"""Extensible single-value indicators; register a function to add a feature."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

import numpy as np
import pandas as pd

IndicatorFunction = Callable[[pd.DataFrame, dict], float | int | None]


@dataclass(frozen=True)
class Indicator:
    key: str
    description: str
    calculate: IndicatorFunction


INDICATORS: dict[str, Indicator] = {}


def register_indicator(key: str, description: str) -> Callable[[IndicatorFunction], IndicatorFunction]:
    """Decorator for registering a provider-neutral indicator implementation."""
    def decorate(function: IndicatorFunction) -> IndicatorFunction:
        if key in INDICATORS:
            raise ValueError(f"Indicator already registered: {key}")
        INDICATORS[key] = Indicator(key, description, function)
        return function
    return decorate


@register_indicator("percent_change", "Latest close change in percent versus the preceding candle")
def percent_change(frame: pd.DataFrame, parameters: dict) -> float | None:
    if len(frame) < 2:
        return None
    previous, current = float(frame.close.iloc[-2]), float(frame.close.iloc[-1])
    return None if previous == 0 else 100.0 * (current / previous - 1.0)


@register_indicator("relative_volume", "Volume versus the mean volume at the same session minute on prior days")
def relative_volume(frame: pd.DataFrame, parameters: dict) -> float | None:
    if frame.empty:
        return None
    lookback = max(1, int(parameters.get("lookback_sessions", 20)))
    stamp = frame.index[-1].tz_convert("Asia/Kolkata")
    same_slot = frame[(frame.index.tz_convert("Asia/Kolkata").hour == stamp.hour) &
                      (frame.index.tz_convert("Asia/Kolkata").minute == stamp.minute)]
    prior = same_slot[same_slot.index.date < stamp.date()]["volume"].tail(lookback)
    if len(prior) < max(3, min(lookback, 5)):
        return None
    average = float(prior.mean())
    return None if average <= 0 else float(frame.volume.iloc[-1]) / average


@register_indicator("orb_breakout", "Returns 1 above the opening range, -1 below it, and 0 otherwise")
def orb_breakout(frame: pd.DataFrame, parameters: dict) -> int | None:
    if frame.empty:
        return None
    opening_minutes = max(1, int(parameters.get("opening_minutes", 30)))
    latest = frame.index[-1].tz_convert("Asia/Kolkata")
    expected_open = pd.Timestamp(latest.date()).tz_localize(frame.index.tz) + pd.Timedelta(hours=9, minutes=15)
    day_end = expected_open + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
    today = frame.loc[expected_open:day_end]
    if len(today) <= opening_minutes:
        return None
    local_index = today.index.tz_convert("Asia/Kolkata")
    opening_index = local_index[:opening_minutes]
    if opening_index[0] != expected_open:
        return None
    if opening_minutes > 1 and not ((opening_index[1:] - opening_index[:-1]) == pd.Timedelta(minutes=1)).all():
        return None
    opening = today.iloc[:opening_minutes]
    upper, lower = float(opening.high.max()), float(opening.low.min())
    current_high, current_low = float(today.high.iloc[-1]), float(today.low.iloc[-1])
    previous_high, previous_low = float(today.high.iloc[-2]), float(today.low.iloc[-2])
    return 1 if current_high >= upper and previous_high <= upper else -1 if current_low <= lower and previous_low >= lower else 0


@register_indicator("orb_5m_close_breakout", "Signals when a 5m candle closes across the first 15m or 30m range")
def orb_5m_close_breakout(frame: pd.DataFrame, parameters: dict) -> int | None:
    """Return +1/-1 on the first 5m close above/below the opening range.

    Use this indicator with the 5m timeframe. `range_minutes` must be 15 or 30.
    """
    if frame.empty:
        return None
    range_minutes = int(parameters.get("range_minutes", 30))
    if range_minutes not in {15, 30}:
        return None
    range_bars = range_minutes // 5
    latest = frame.index[-1].tz_convert("Asia/Kolkata")
    # Build timestamps in the frame's own timezone object. Comparing a
    # ZoneInfo index with a separately constructed pytz DatetimeIndex makes
    # DatetimeIndex.equals return False despite identical instants.
    session_open = pd.Timestamp(latest.date()).tz_localize(frame.index.tz) + pd.Timedelta(hours=9, minutes=15)
    day_end = session_open + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
    today = frame.loc[session_open:day_end]
    if len(today) <= range_bars:
        return None
    expected_range = pd.date_range(session_open, periods=range_bars, freq="5min")
    opening_range = today.iloc[:range_bars]
    if not opening_range.index.equals(expected_range):
        return None
    # Only signal on a genuine adjacent-candle close crossing; never use a wick.
    if today.index[-1] - today.index[-2] != pd.Timedelta(minutes=5):
        return None
    upper = float(opening_range.high.max())
    lower = float(opening_range.low.min())
    previous_close = float(today.close.iloc[-2])
    current_close = float(today.close.iloc[-1])
    if current_close > upper and previous_close <= upper:
        return 1
    if current_close < lower and previous_close >= lower:
        return -1
    return 0


@register_indicator("rsi", "Simple rolling RSI for the latest close")
def rsi(frame: pd.DataFrame, parameters: dict) -> float | None:
    period = max(2, int(parameters.get("period", 14)))
    if len(frame) < period + 1:
        return None
    changes = frame.close.astype(float).diff().tail(period)
    gains = changes.clip(lower=0).mean()
    losses = -changes.clip(upper=0).mean()
    if losses == 0:
        return 100.0 if gains > 0 else 50.0
    return float(100 - (100 / (1 + gains / losses)))


@register_indicator("sma_distance_pct", "Latest close distance from its simple moving average")
def sma_distance_pct(frame: pd.DataFrame, parameters: dict) -> float | None:
    period = max(2, int(parameters.get("period", 20)))
    if len(frame) < period:
        return None
    average = float(frame.close.tail(period).mean())
    return None if average == 0 else 100 * (float(frame.close.iloc[-1]) / average - 1)


def compare(value: float | int | None, operator: str, threshold: float) -> bool:
    if value is None or not np.isfinite(value):
        return False
    if operator == ">":
        return value > threshold
    if operator == ">=":
        return value >= threshold
    if operator == "<":
        return value < threshold
    if operator == "<=":
        return value <= threshold
    if operator == "==":
        return value == threshold
    if operator == "!=":
        return value != threshold
    if operator == "abs>":
        return abs(value) > threshold
    if operator == "abs>=":
        return abs(value) >= threshold
    raise ValueError(f"Unsupported operator: {operator}")

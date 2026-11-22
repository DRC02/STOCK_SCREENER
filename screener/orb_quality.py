"""ORB confirmation factors, scoring, and the optional post-breakout retest.

All market decisions use completed 5-minute candles. The order-book and NIFTY
snapshots are the only live tick-level inputs. This module has no FYERS imports;
it accepts provider-neutral values and is easy to reuse with another broker.
"""

from __future__ import annotations

import threading
from collections import defaultdict, deque
from datetime import datetime, timedelta
from typing import Any

import pandas as pd

from screener.models import OrderBookSnapshot, Tick
from screener.settings import AppConfig
from screener.timeframes import IST


class OrbQualityEvaluator:
    FACTORS = (
        "time_normalized_rvol", "vwap_position_slope", "nifty_relative_strength",
        "retest_volume", "level5_order_book",
    )

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.benchmark_symbols = [config.orb_quality_benchmark_symbol]
        self._lock = threading.RLock()
        self._benchmarks: dict[str, Tick] = {}
        self._depth: dict[str, deque[OrderBookSnapshot]] = defaultdict(lambda: deque(maxlen=60))

    def add_benchmark_tick(self, tick: Tick) -> None:
        with self._lock:
            self._benchmarks[tick.symbol.upper()] = tick

    def add_depth(self, snapshot: OrderBookSnapshot) -> None:
        with self._lock:
            samples = self._depth[snapshot.symbol.upper()]
            # Keep the latest book for each second. This bounds memory and lets
            # the persistence check span several seconds even on busy symbols.
            second = snapshot.timestamp.replace(microsecond=0)
            if samples and samples[-1].timestamp.replace(microsecond=0) == second:
                samples[-1] = snapshot
            else:
                samples.append(snapshot)

    def retest_candidate(self, frame: pd.DataFrame, range_minutes: int) -> dict[str, Any] | None:
        """Return a fresh retest on the latest completed bar, if one exists."""
        if frame.empty or range_minutes not in {15, 30}:
            return None
        latest = frame.index[-1].tz_convert(IST)
        session_open = pd.Timestamp(latest.date()).tz_localize(frame.index.tz) + pd.Timedelta(hours=9, minutes=15)
        session_end = session_open + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
        today = frame.loc[session_open:session_end]
        range_bars = range_minutes // 5
        if len(today) <= range_bars + 1:
            return None
        expected_range = pd.date_range(session_open, periods=range_bars, freq="5min")
        if not today.index[:range_bars].equals(expected_range):
            return None
        upper = float(today.high.iloc[:range_bars].max())
        lower = float(today.low.iloc[:range_bars].min())
        last = len(today) - 1
        tolerance = max(0.0, float(self.config.orb_quality_retest_tolerance_bps)) / 10_000.0
        # Find the most recent completed close-crossing before the latest candle.
        breakout: tuple[int, int] | None = None
        for index in range(range_bars, last):
            if today.index[index] - today.index[index - 1] != pd.Timedelta(minutes=5):
                continue
            if ("volume_complete" in today.columns and
                    (not bool(today.volume_complete.iloc[index - 1]) or
                     not bool(today.volume_complete.iloc[index]))):
                continue
            prior_close = float(today.close.iloc[index - 1])
            close = float(today.close.iloc[index])
            if close > upper and prior_close <= upper:
                breakout = (index, 1)
            elif close < lower and prior_close >= lower:
                breakout = (index, -1)
        if breakout is None:
            return None
        breakout_index, direction = breakout
        age = last - breakout_index
        if age < 1 or age > max(1, int(self.config.orb_quality_retest_max_bars)):
            return None
        if not ((today.index[breakout_index:last + 1][1:] - today.index[breakout_index:last + 1][:-1]) ==
                pd.Timedelta(minutes=5)).all():
            return None
        # The previous close must still be outside the ORB; a close back inside
        # followed by another close through the level is a breakout, not a retest.
        previous_close = float(today.close.iloc[-2])
        current_close = float(today.close.iloc[-1])
        if "volume_complete" in today.columns and not bool(today.volume_complete.iloc[-2]):
            return None
        volume = float(today.volume.iloc[-1])
        if direction > 0:
            touched = float(today.low.iloc[-1]) <= upper * (1.0 + tolerance)
            held = previous_close > upper and current_close > upper
            level = upper
        else:
            touched = float(today.high.iloc[-1]) >= lower * (1.0 - tolerance)
            held = previous_close < lower and current_close < lower
            level = lower
        if not (touched and held):
            return None
        return {
            "direction": direction,
            "level": level,
            "breakout_volume": float(today.volume.iloc[breakout_index]),
            "breakout_time": today.index[breakout_index].isoformat(),
            "bars_after_breakout": age,
            "range_high": upper,
            "range_low": lower,
            "volume": volume,
        }

    def evaluate(self, symbol: str, frames: dict[str, pd.DataFrame], direction: int,
                 signal_type: str, evaluation_time: datetime,
                 retest: dict[str, Any] | None = None) -> tuple[float, bool, dict[str, Any]]:
        """Score an ORB event and return (score, passes_minimum, factor details)."""
        frame = frames.get("5m", pd.DataFrame())
        factors = {
            "time_normalized_rvol": self._rvol(frame),
            "vwap_position_slope": self._vwap(frame, direction),
            "nifty_relative_strength": self._relative_strength(symbol, frame, direction, evaluation_time),
            "retest_volume": self._retest_volume(retest),
            "level5_order_book": self._order_book(symbol, direction, evaluation_time),
        }
        total_weight = 0.0
        earned = 0.0
        available = 0
        weight_config = self.config.orb_quality_weights
        details: dict[str, Any] = {}
        for name, factor in factors.items():
            weight = max(0.0, float(weight_config.get(name, 0.0)))
            factor["weight"] = weight
            details[name] = factor
            if factor["available"] and weight > 0:
                available += 1
                total_weight += weight
                if factor["passed"]:
                    earned += weight
        score = round(100.0 * earned / total_weight, 1) if total_weight > 0 else 0.0
        required = max(1, int(self.config.orb_quality_min_available_factors))
        passed = (available >= required and score >= float(self.config.orb_quality_min_score))
        details["summary"] = {
            "score": score,
            "minimum_score": float(self.config.orb_quality_min_score),
            "available_factors": available,
            "required_available_factors": required,
            "signal_type": signal_type,
            "direction": "long" if direction > 0 else "short",
        }
        return score, passed, details

    def _rvol(self, frame: pd.DataFrame) -> dict[str, Any]:
        result = self._factor(False, None, "Need the same 5-minute slot from 20 prior sessions.")
        if frame.empty or "volume" not in frame:
            return result
        latest = frame.index[-1].tz_convert(IST)
        local_index = frame.index.tz_convert(IST)
        same_slot = ((local_index.hour == latest.hour) & (local_index.minute == latest.minute) &
                     (local_index.date < latest.date()))
        prior = frame.loc[same_slot, "volume"]
        dates = pd.Index(local_index[same_slot].date)
        recent_dates = list(dates.drop_duplicates())[-20:]
        if len(recent_dates) < 20:
            return result
        recent_date_set = set(recent_dates)
        selected = prior.loc[[stamp.date() in recent_date_set for stamp in prior.index.tz_convert(IST)]]
        if len(selected) < 20:
            return result
        average = float(selected.tail(20).mean())
        if average <= 0:
            return self._factor(False, None, "Prior-slot average volume is zero.")
        value = float(frame.volume.iloc[-1]) / average
        return self._factor(value >= float(self.config.orb_quality_min_rvol), value,
                            f"Threshold {self.config.orb_quality_min_rvol:.2f}x; prior 20 sessions.")

    @staticmethod
    def _session_rows(frame: pd.DataFrame) -> pd.DataFrame:
        if frame.empty:
            return frame
        local = frame.index.tz_convert(IST)
        current_date = local[-1].date()
        mask = local.date == current_date
        return frame.loc[mask]

    def _vwap(self, frame: pd.DataFrame, direction: int) -> dict[str, Any]:
        result = self._factor(False, None, "Need at least four completed 5-minute bars today.")
        today = self._session_rows(frame)
        if len(today) < 4:
            return result
        typical = (today.high.astype(float) + today.low.astype(float) + today.close.astype(float)) / 3.0
        volume = today.volume.astype(float)
        denominator = volume.cumsum()
        vwap = (typical * volume).cumsum() / denominator.where(denominator != 0)
        if vwap.tail(4).isna().any():
            return result
        current_vwap = float(vwap.iloc[-1])
        prior_vwap = float(vwap.iloc[-4])
        close = float(today.close.iloc[-1])
        passed = (close > current_vwap and current_vwap > prior_vwap) if direction > 0 else (
            close < current_vwap and current_vwap < prior_vwap)
        return self._factor(passed, {"close": close, "vwap": current_vwap,
                                     "vwap_3_bars_ago": prior_vwap},
                            "Requires price position and VWAP slope in the signal direction.")

    def _relative_strength(self, symbol: str, frame: pd.DataFrame, direction: int,
                           evaluation_time: datetime) -> dict[str, Any]:
        result = self._factor(False, None, "Live NIFTY open and quote are unavailable.")
        today = self._session_rows(frame)
        if today.empty or float(today.open.iloc[0]) <= 0:
            return result
        with self._lock:
            tick = self._benchmarks.get(self.config.orb_quality_benchmark_symbol.upper())
        if tick is None or tick.session_open is None or tick.session_open <= 0 or tick.price <= 0:
            return result
        stamp = tick.timestamp if tick.timestamp.tzinfo else tick.timestamp.replace(tzinfo=IST)
        eval_stamp = evaluation_time if evaluation_time.tzinfo else evaluation_time.replace(tzinfo=IST)
        if stamp.date() != today.index[-1].date() or stamp > eval_stamp or eval_stamp - stamp > timedelta(minutes=5):
            return result
        stock_return = 100.0 * (float(today.close.iloc[-1]) / float(today.open.iloc[0]) - 1.0)
        nifty_return = 100.0 * (tick.price / tick.session_open - 1.0)
        passed = stock_return > nifty_return if direction > 0 else stock_return < nifty_return
        return self._factor(passed, {"stock_return_pct": stock_return, "nifty_return_pct": nifty_return,
                                     "outperformance_pct": stock_return - nifty_return},
                            "Stock return must outperform NIFTY for long or underperform for short.")

    def _retest_volume(self, retest: dict[str, Any] | None) -> dict[str, Any]:
        if retest is None:
            return self._factor(False, None, "Not applicable to the initial breakout; measured on retest alerts.")
        breakout_volume = float(retest.get("breakout_volume", 0))
        if breakout_volume <= 0:
            return self._factor(False, None, "Breakout candle volume is unavailable or zero.")
        ratio = float(retest.get("volume", 0)) / breakout_volume
        return self._factor(ratio <= float(self.config.orb_quality_retest_volume_ratio), ratio,
                            f"Retest/breakout volume must be ≤ {self.config.orb_quality_retest_volume_ratio:.2f}.")

    def _order_book(self, symbol: str, direction: int, evaluation_time: datetime) -> dict[str, Any]:
        result = self._factor(False, None, "Recent persistent level-5 depth is unavailable.")
        eval_stamp = pd.Timestamp(evaluation_time)
        if eval_stamp.tz is None:
            eval_stamp = eval_stamp.tz_localize(IST)
        else:
            eval_stamp = eval_stamp.tz_convert(IST)
        cutoff = eval_stamp - pd.Timedelta(seconds=max(1, int(self.config.orb_quality_book_window_seconds)))
        with self._lock:
            samples = list(self._depth.get(symbol.upper(), ()))
        recent = [item for item in samples if cutoff <= pd.Timestamp(item.timestamp).tz_convert(IST) <= eval_stamp]
        recent.sort(key=lambda item: item.timestamp)
        count = max(1, int(self.config.orb_quality_book_persistence))
        if len(recent) < count:
            return result
        required_span = max(0, int(self.config.orb_quality_book_persistence_seconds))
        persistence_cutoff = eval_stamp - pd.Timedelta(seconds=max(1, required_span))
        persistent = [item for item in recent if pd.Timestamp(item.timestamp).tz_convert(IST) >= persistence_cutoff]
        if len(persistent) < count:
            return result
        if required_span > 0:
            first = pd.Timestamp(persistent[0].timestamp).tz_convert(IST)
            last = pd.Timestamp(persistent[-1].timestamp).tz_convert(IST)
            if (last - first).total_seconds() < required_span:
                return result
        observations: list[dict[str, float]] = []
        threshold = float(self.config.orb_quality_book_imbalance)
        for item in persistent:
            bid_total, ask_total = sum(item.bid_sizes[:5]), sum(item.ask_sizes[:5])
            denominator = bid_total + ask_total
            if denominator <= 0 or not item.bid_prices or not item.ask_prices:
                continue
            bid, ask = item.bid_prices[0], item.ask_prices[0]
            midpoint = (bid + ask) / 2.0
            if midpoint <= 0 or ask < bid:
                continue
            imbalance = (bid_total - ask_total) / denominator
            spread_bps = 10_000.0 * (ask - bid) / midpoint
            observations.append({"imbalance": imbalance, "spread_bps": spread_bps})
        if len(observations) != len(persistent):
            return result
        aligned = all((item["imbalance"] >= threshold if direction > 0 else item["imbalance"] <= -threshold)
                      for item in observations)
        spread_ok = all(item["spread_bps"] <= float(self.config.orb_quality_book_max_spread_bps)
                        for item in observations)
        passed = aligned and spread_ok
        return self._factor(passed, {
            "imbalance": [round(item["imbalance"], 3) for item in observations],
            "spread_bps": [round(item["spread_bps"], 2) for item in observations],
            "samples": len(observations),
        }, "All recent samples must align with direction and stay within the spread limit.")

    @staticmethod
    def _factor(passed: bool, value: Any, reason: str) -> dict[str, Any]:
        return {"available": value is not None, "passed": bool(passed), "value": value, "reason": reason}

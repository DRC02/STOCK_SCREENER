"""Rule evaluation and deduplicated alert journaling."""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from screener.indicators import INDICATORS, compare
from screener.models import AlertEvent
from screener.orb_quality import OrbQualityEvaluator
from screener.storage import SQLiteState


class ScreeningEngine:
    def __init__(self, rules: list[dict[str, Any]], state: SQLiteState,
                 orb_quality: OrbQualityEvaluator | None = None) -> None:
        self.rules = rules
        self.state = state
        self.orb_quality = orb_quality
        self._diagnostics_lock = threading.Lock()
        self._diagnostics: dict[str, dict[str, dict[str, Any]]] = {}

    def diagnostics_snapshot(self, symbol: str, timeframes: set[str] | None = None) -> dict[str, dict[str, Any]]:
        """Return the latest completed-candle rule readings for a symbol."""
        with self._diagnostics_lock:
            by_timeframe = self._diagnostics.get(symbol, {})
            return {
                timeframe: {**result, "rules": [dict(row) for row in result.get("rules", [])]}
                for timeframe, result in by_timeframe.items()
                if timeframes is None or timeframe in timeframes
            }

    def _save_diagnostics(self, symbol: str, rows: list[dict[str, Any]], evaluated_at: datetime | None) -> None:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            grouped.setdefault(str(row["timeframe"]), []).append(row)
        with self._diagnostics_lock:
            current = self._diagnostics.setdefault(symbol, {})
            for timeframe, rules in grouped.items():
                current[timeframe] = {"evaluated_at": evaluated_at, "rules": rules}

    def evaluate_latest(self, symbol: str, frames: dict[str, pd.DataFrame],
                        evaluation_time: datetime | None = None,
                        updated_timeframes: set[str] | None = None) -> list[AlertEvent]:
        matches: list[tuple[str, str, Any]] = []
        quality_values: dict[str, Any] = {}
        orb_specs: set[tuple[str, int]] = set()
        latest = []
        calculated: dict[tuple[str, str, str], Any] = {}
        diagnostics: list[dict[str, Any]] = []
        for rule in self.rules:
            if not rule.get("enabled", True):
                continue
            timeframe = str(rule.get("timeframe", "1m"))
            if updated_timeframes is not None and timeframe not in updated_timeframes:
                continue
            frame = frames.get(timeframe)
            indicator = INDICATORS.get(str(rule.get("indicator", "")))
            if frame is None or frame.empty or indicator is None:
                continue
            latest.append(frame.index[-1].to_pydatetime())
            # The live builder uses this quality flag for the opening subscription
            # minute, socket interruptions, and forced shutdown of a partial bar.
            volume_complete = ("volume_complete" not in frame.columns or bool(frame.volume_complete.iloc[-1]))
            parameters = dict(rule.get("parameters", {}))
            if indicator.key == "orb_5m_close_breakout":
                range_minutes = int(parameters.get("range_minutes", 30))
                orb_specs.add((timeframe, range_minutes))
            cache_key = (indicator.key, timeframe, json.dumps(parameters, sort_keys=True, default=str))
            if cache_key not in calculated:
                calculated[cache_key] = indicator.calculate(frame, parameters)
            value = calculated[cache_key]
            threshold = float(rule.get("threshold", 0))
            operator = str(rule.get("operator", ">="))
            condition_passed = compare(value, operator, threshold)
            diagnostic = {
                "name": str(rule.get("name", indicator.key)),
                "indicator": indicator.key,
                "timeframe": timeframe,
                "value": value.item() if hasattr(value, "item") else value,
                "operator": operator,
                "threshold": threshold,
                "passed": condition_passed,
                "status": ("condition passed" if condition_passed else "condition not met")
                          if volume_complete else "skipped: incomplete candle volume",
            }
            if value is None and indicator.key == "orb_5m_close_breakout" and volume_complete:
                range_minutes = int(parameters.get("range_minutes", 30))
                if range_minutes not in {15, 30}:
                    diagnostic["status"] = "invalid ORB range; choose 15 or 30 minutes"
                else:
                    range_bars = range_minutes // 5
                    latest_stamp = frame.index[-1].tz_convert("Asia/Kolkata")
                    session_open = pd.Timestamp(latest_stamp.date()).tz_localize(frame.index.tz) + pd.Timedelta(hours=9, minutes=15)
                    session_end = session_open + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
                    today = frame.loc[session_open:session_end]
                    expected = pd.date_range(session_open, periods=range_bars, freq="5min")
                    if not today.empty and today.index[0] != session_open:
                        diagnostic["status"] = "opening range data missing from 09:15; ORB cannot evaluate"
                    elif len(today) < range_bars:
                        diagnostic["status"] = f"waiting for completed {range_minutes}m opening range"
                    elif not today.index[:range_bars].equals(expected):
                        diagnostic["status"] = "opening range data missing from 09:15; ORB cannot evaluate"
                    elif len(today) == range_bars:
                        diagnostic["status"] = "opening range built; waiting for first post-range 5m candle"
                    elif today.index[-1] - today.index[-2] != pd.Timedelta(minutes=5):
                        diagnostic["status"] = "latest 5m candles are not contiguous; ORB cannot evaluate"
            diagnostics.append(diagnostic)
            if not volume_complete:
                continue
            if condition_passed:
                name = str(rule.get("name", indicator.key))
                if indicator.key == "orb_5m_close_breakout" and self.orb_quality is not None:
                    direction = int(value)
                    signal_time = evaluation_time or frame.index[-1].to_pydatetime() + timedelta(minutes=5)
                    quality_score, accepted, detail = self.orb_quality.evaluate(
                        symbol, frames, direction, "breakout", signal_time,
                    )
                    quality_values[f"ORB quality [{timeframe}, {range_minutes}m]"] = detail
                    diagnostic["quality_score"] = quality_score
                    diagnostic["quality_passed"] = accepted
                    diagnostic["status"] = ("condition passed; quality accepted" if accepted else
                                             "condition passed; quality filter rejected")
                    if not accepted:
                        continue
                    quality_values[f"ORB quality score [{timeframe}, {range_minutes}m]"] = quality_score
                matches.append((name, timeframe, value))
        if self.orb_quality is not None and (updated_timeframes is None or "5m" in updated_timeframes):
            for timeframe, range_minutes in sorted(orb_specs):
                if timeframe != "5m":
                    continue
                frame = frames.get("5m")
                if frame is None or frame.empty:
                    continue
                retest = self.orb_quality.retest_candidate(frame, range_minutes)
                if retest is None:
                    continue
                quality_score, accepted, detail = self.orb_quality.evaluate(
                    symbol, frames, int(retest["direction"]), "retest",
                    evaluation_time or frame.index[-1].to_pydatetime() + timedelta(minutes=5), retest,
                )
                quality_key = f"ORB retest quality [{timeframe}, {range_minutes}m]"
                quality_values[quality_key] = detail
                if accepted:
                    direction = "up" if retest["direction"] > 0 else "down"
                    name = f"ORB {range_minutes}m {direction} retest"
                    matches.append((name, timeframe, retest["volume"]))
                    quality_values[f"ORB retest score [{timeframe}, {range_minutes}m]"] = quality_score
                    quality_values[f"ORB retest details [{timeframe}, {range_minutes}m]"] = retest
        if evaluation_time is None:
            evaluation_time = max(latest) + timedelta(minutes=1) if latest else None
        self._save_diagnostics(symbol, diagnostics, evaluation_time)
        if not matches:
            return []
        if evaluation_time is None:
            # A match always has a non-empty frame, but retain a defensive fallback.
            evaluation_time = datetime.now().astimezone()
        timeframes = sorted({timeframe for _, timeframe, _ in matches})
        timeframe_label = timeframes[0] if len(timeframes) == 1 else "multi"
        names = [f"{name} [{timeframe}]" for name, timeframe, _ in matches]
        values = {f"{name} [{timeframe}]": value for name, timeframe, value in matches}
        values.update(quality_values)
        stable = f"{symbol}|{timeframe_label}|{evaluation_time.isoformat()}|{'|'.join(sorted(names))}"
        event_id = hashlib.sha256(stable.encode("utf-8")).hexdigest()
        event = AlertEvent(event_id, symbol, timeframe_label, evaluation_time, names, values)
        return [event] if self.state.record_alert(event) else []

    @staticmethod
    def event_message(event: AlertEvent) -> str:
        local = event.candle_time.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M")
        lines = [f"{event.symbol} | {event.timeframe} | {local}",
                 f"{len(event.matched_rules)} rule(s) matched: " + ", ".join(event.matched_rules)]
        for name, value in event.values.items():
            lines.append(f"{name}: {value}")
        return "\n".join(lines)

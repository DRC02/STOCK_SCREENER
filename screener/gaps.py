"""Find missing sessions, request a bounded amount of repair data, and track decisions."""

from __future__ import annotations

import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Callable

import pandas as pd

from screener.models import Candle, Gap
from screener.providers.base import MarketDataProvider
from screener.storage import MarketRepository, SQLiteState

MIN_REPORTED_INTRADAY_GAP_MINUTES = 5


class GapAuditor:
    def __init__(self, state: SQLiteState, repository: MarketRepository) -> None:
        self.state = state
        self.repository = repository

    def audit(self, frames: dict[str, pd.DataFrame], start: date, end: date,
              holidays: set[str]) -> list[Gap]:
        """Missing weekdays inside each symbol's observed listing span are candidates only."""
        gaps: list[Gap] = []
        for symbol, frame in frames.items():
            if frame.empty:
                continue
            first = max(start, frame.index[0].date())
            last = min(end, frame.index[-1].date())
            # If the latest row is recent, inspect through yesterday to detect a
            # missing tail; older/delisted symbols stop at their last observed day.
            if (end - frame.index[-1].date()).days <= 14:
                last = end
            by_day = {day: group for day, group in frame.groupby(frame.index.date)}
            cursor = first
            while cursor <= last:
                key = cursor.isoformat()
                if cursor.weekday() < 5:
                    if key in holidays:
                        self.state.set_day_status(Gap(symbol, key, "Configured exchange holiday"), "confirmed_holiday")
                    elif cursor not in by_day:
                        previous = self.state.get_day_status(symbol, key)
                        if not previous or previous[0] not in {"possible_holiday", "unavailable_history", "fetch_error", "confirmed_holiday"}:
                            self.state.set_day_status(Gap(symbol, key, "No one-minute candles in local data"), "missing")
                    else:
                        day_frame = by_day[cursor]
                        local = day_frame.index.tz_convert("Asia/Kolkata")
                        session_start = pd.Timestamp(f"{key} 09:15", tz="Asia/Kolkata")
                        session_end = pd.Timestamp(f"{key} 15:29", tz="Asia/Kolkata")
                        minute_of_day = local.hour * 60 + local.minute
                        observed = day_frame.index[(minute_of_day >= 9 * 60 + 15) & (minute_of_day <= 15 * 60 + 29)]
                        holes: list[tuple[pd.Timestamp, pd.Timestamp, int]] = []
                        if len(observed) > 1:
                            expected = pd.date_range(max(session_start, observed[0]), min(session_end, observed[-1]),
                                                     freq="1min", tz="Asia/Kolkata")
                            missing = expected.difference(observed)
                            if len(missing):
                                run_start = run_previous = missing[0]
                                run_length = 1
                                for stamp in missing[1:]:
                                    if stamp - run_previous == pd.Timedelta(minutes=1):
                                        run_length += 1
                                    else:
                                        if run_length >= MIN_REPORTED_INTRADAY_GAP_MINUTES:
                                            holes.append((run_start, run_previous, run_length))
                                        run_start, run_length = stamp, 1
                                    run_previous = stamp
                                if run_length >= MIN_REPORTED_INTRADAY_GAP_MINUTES:
                                    holes.append((run_start, run_previous, run_length))
                        previous = self.state.get_day_status(symbol, key)
                        incomplete = []
                        if "volume_complete" in day_frame.columns:
                            incomplete = list(day_frame.index[day_frame["volume_complete"].fillna(True) == False])
                        if holes or incomplete:
                            summary = "; ".join(f"{a.strftime('%H:%M')}–{b.strftime('%H:%M')} ({count} missing)" for a, b, count in holes)
                            if incomplete:
                                times = ", ".join(stamp.strftime("%H:%M") for stamp in incomplete)
                                summary = "; ".join(part for part in (summary, f"incomplete recovered candle(s): {times}") if part)
                            self.state.set_day_status(Gap(symbol, key, f"In-session minute gaps: {summary}"), "minute_gap")
                        elif previous and previous[0] not in {"confirmed_holiday"}:
                            self.state.set_day_status(Gap(symbol, key, "Candle session present; no reported gap remains"), "resolved")
                cursor += timedelta(days=1)
            # A symbol with a live or imported row can resolve an old missing-day record.
            # Current-session minute gaps are left as diagnostics, not guessed as no-trade bars.
        stored = self.state.list_gaps()
        gaps.extend(Gap(symbol, session_date, reason, status) for symbol, session_date, status, reason in stored)
        return gaps

    def confirm_holiday(self, symbol: str, session_date: str) -> None:
        self.state.set_day_status(Gap(symbol, session_date, "User confirmed exchange holiday"), "confirmed_holiday")

    def repair(self, gaps: list[Gap], provider: MarketDataProvider, frames: dict[str, pd.DataFrame],
               plan: str, requests_per_minute: int, startup_budget: int,
               progress: Callable[[str], None] | None = None) -> tuple[list[Candle], int]:
        """Fetch one-day holes under current plan history and rate limits."""
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        history_days = 365 if plan.lower() == "standard" else 5 * 365
        earliest = today - timedelta(days=history_days)
        candidates = sorted((g for g in gaps if g.status in {"missing", "minute_gap", "fetch_error"}),
                            key=lambda gap: gap.session_date, reverse=True)
        requested: list[Candle] = []
        errors = 0
        interval = 60.0 / max(1, requests_per_minute)
        for index, gap in enumerate(candidates[:max(0, startup_budget)]):
            day = date.fromisoformat(gap.session_date)
            if day < earliest:
                self.state.set_day_status(gap, "unavailable_history", "Outside the configured FYERS intraday-history window")
                continue
            if index:
                time.sleep(interval)
            try:
                candles = provider.fetch_candles(gap.symbol, day, day)
                if candles:
                    requested.extend(candles)
                    self.state.set_day_status(gap, "resolved", f"Retrieved {len(candles)} FYERS minute candles")
                elif gap.status in {"minute_gap", "fetch_error"}:
                    # An empty response does not resolve an in-session gap or an
                    # earlier API failure as a holiday; keep it available to retry.
                    self.state.set_day_status(gap, "fetch_error", "FYERS returned no candles for a session with unresolved missing data")
                else:
                    self.state.set_day_status(gap, "possible_holiday", "FYERS returned no candles; confirm the exchange calendar")
            except Exception as exc:
                errors += 1
                self.state.set_day_status(gap, "fetch_error", str(exc)[:500])
                if progress:
                    progress(f"Repair failed for {gap.symbol} on {day}: {exc}")
            if progress and (index + 1) % 5 == 0:
                progress(f"Historical repair checked {index + 1}/{min(len(candidates), startup_budget)} missing sessions")
        if requested:
            self.repository.merge_candles(frames, requested)
            self.repository.write_frames({symbol: frames[symbol] for symbol in {c.symbol for c in requested}})
        return requested, errors

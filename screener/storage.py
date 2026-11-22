"""SQLite write-ahead state, durable alerts, and Parquet market-data partitions."""

from __future__ import annotations

import json
import re
import sqlite3
import threading
from datetime import datetime
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

import pandas as pd

from screener.models import AlertEvent, Candle, Gap


class SQLiteState:
    """Small durable state database. WAL recovery protects live candles at process exit."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.RLock()
        self._connection = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript("""
            CREATE TABLE IF NOT EXISTS live_candles (
                symbol TEXT NOT NULL, timestamp TEXT NOT NULL, open REAL NOT NULL,
                high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                volume INTEGER NOT NULL, volume_complete INTEGER NOT NULL,
                source TEXT NOT NULL, checkpointed INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(symbol, timestamp)
            );
            CREATE TABLE IF NOT EXISTS alerts (
                event_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
                candle_time TEXT NOT NULL, matched_rules TEXT NOT NULL, values_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS day_status (
                symbol TEXT NOT NULL, session_date TEXT NOT NULL, status TEXT NOT NULL,
                reason TEXT NOT NULL, updated_at TEXT NOT NULL,
                PRIMARY KEY(symbol, session_date)
            );
        """)
        self._connection.commit()

    def save_live_candle(self, candle: Candle) -> None:
        stamp = candle.timestamp.isoformat()
        with self._lock, self._connection:
            self._connection.execute("""
                INSERT INTO live_candles(symbol,timestamp,open,high,low,close,volume,volume_complete,source,checkpointed)
                VALUES(?,?,?,?,?,?,?,?,?,0)
                ON CONFLICT(symbol,timestamp) DO UPDATE SET
                    open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
                    volume=excluded.volume,volume_complete=excluded.volume_complete,source=excluded.source,
                    checkpointed=0
            """, (candle.symbol, stamp, candle.open, candle.high, candle.low, candle.close,
                  candle.volume, int(candle.volume_complete), candle.source))

    def uncheckpointed_live_candles(self) -> list[Candle]:
        with self._lock:
            rows = self._connection.execute("""
                SELECT symbol,timestamp,open,high,low,close,volume,volume_complete,source
                FROM live_candles WHERE checkpointed=0 ORDER BY symbol,timestamp
            """).fetchall()
        return [Candle(r[0], datetime.fromisoformat(r[1]), r[2], r[3], r[4], r[5], r[6], bool(r[7]), r[8]) for r in rows]

    def mark_checkpointed(self, candles: Iterable[Candle]) -> None:
        values = [(c.symbol, c.timestamp.isoformat()) for c in candles]
        if not values:
            return
        with self._lock, self._connection:
            # Parquet is durable now; remove its rows from the recovery buffer so
            # SQLite remains small instead of duplicating years of market history.
            self._connection.executemany("DELETE FROM live_candles WHERE symbol=? AND timestamp=?", values)

    def record_alert(self, event: AlertEvent) -> bool:
        with self._lock, self._connection:
            cursor = self._connection.execute("""
                INSERT OR IGNORE INTO alerts(event_id,symbol,timeframe,candle_time,matched_rules,values_json,created_at)
                VALUES(?,?,?,?,?,?,?)
            """, (event.event_id, event.symbol, event.timeframe, event.candle_time.isoformat(),
                  json.dumps(event.matched_rules), json.dumps(event.values, default=str), datetime.now(ZoneInfo("Asia/Kolkata")).isoformat()))
            return cursor.rowcount == 1

    def list_alerts(self, limit: int = 500) -> list[tuple]:
        with self._lock:
            return self._connection.execute("""
                SELECT created_at,symbol,timeframe,candle_time,matched_rules,values_json
                FROM alerts ORDER BY created_at DESC LIMIT ?
            """, (limit,)).fetchall()

    def set_day_status(self, gap: Gap, status: str, reason: str | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("""
                INSERT INTO day_status(symbol,session_date,status,reason,updated_at) VALUES(?,?,?,?,?)
                ON CONFLICT(symbol,session_date) DO UPDATE SET status=excluded.status,
                    reason=excluded.reason,updated_at=excluded.updated_at
            """, (gap.symbol, gap.session_date, status, reason or gap.reason, datetime.now(ZoneInfo("Asia/Kolkata")).isoformat()))

    def get_day_status(self, symbol: str, session_date: str) -> tuple[str, str] | None:
        with self._lock:
            return self._connection.execute("SELECT status,reason FROM day_status WHERE symbol=? AND session_date=?",
                                            (symbol, session_date)).fetchone()

    def list_gaps(self, statuses: tuple[str, ...] = ("missing", "minute_gap", "possible_holiday", "unavailable_history", "fetch_error")) -> list[tuple]:
        marks = ",".join("?" for _ in statuses)
        with self._lock:
            return self._connection.execute(f"SELECT symbol,session_date,status,reason FROM day_status WHERE status IN ({marks}) ORDER BY session_date,symbol",
                                            statuses).fetchall()

    def close(self) -> None:
        with self._lock:
            self._connection.close()


def safe_symbol_path(symbol: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "__", symbol).strip("_") or "unknown"


class MarketRepository:
    """Own Parquet store. Imported source files are never modified."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def load_all(self, start: pd.Timestamp, end: pd.Timestamp) -> dict[str, pd.DataFrame]:
        frames: dict[str, list[pd.DataFrame]] = {}
        if not self.root.exists():
            return {}
        for path in self.root.rglob("*.parquet"):
            frame = pd.read_parquet(path)
            if "timestamp" in frame.columns:
                frame = frame.set_index("timestamp")
            symbol = str(frame["symbol"].iloc[0]) if "symbol" in frame.columns and not frame.empty else path.parent.name.replace("__", ":")
            if "symbol" in frame.columns:
                frame = frame.drop(columns="symbol")
            frame.index = _normalize_market_index(frame.index)
            frame = frame[(frame.index >= start) & (frame.index <= end)]
            if not frame.empty:
                columns = ["open", "high", "low", "close", "volume"]
                columns.extend(name for name in ("volume_complete", "source") if name in frame.columns)
                frames.setdefault(symbol, []).append(frame[columns])
        return {symbol: _merge_frames(parts) for symbol, parts in frames.items()}

    def write_frames(self, frames: dict[str, pd.DataFrame]) -> None:
        for symbol, frame in frames.items():
            if frame.empty:
                continue
            indexed = frame.copy()
            indexed.index = _normalize_market_index(indexed.index)
            indexed = indexed.sort_index()
            years = pd.Series(indexed.index.year, index=indexed.index).unique()
            for year in years:
                part = indexed[indexed.index.year == year].copy()
                path = self.root / safe_symbol_path(symbol) / f"{year}.parquet"
                path.parent.mkdir(parents=True, exist_ok=True)
                output = part.reset_index(names="timestamp")
                output.insert(0, "symbol", symbol)
                temporary = path.with_suffix(".parquet.tmp")
                output.to_parquet(temporary, index=False, compression="zstd")
                temporary.replace(path)

    def merge_candles(self, frame_by_symbol: dict[str, pd.DataFrame], candles: list[Candle]) -> None:
        incoming: dict[str, list[dict]] = {}
        for c in candles:
            incoming.setdefault(c.symbol, []).append({"timestamp": c.timestamp, "open": c.open, "high": c.high,
                "low": c.low, "close": c.close, "volume": c.volume,
                "volume_complete": c.volume_complete, "source": c.source})
        for symbol, rows in incoming.items():
            add = pd.DataFrame(rows).set_index("timestamp")
            if add.index.tz is None:
                add.index = add.index.tz_localize("Asia/Kolkata")
            existing = frame_by_symbol.get(symbol)
            frame_by_symbol[symbol] = _merge_frames([existing, add] if existing is not None else [add])


def _merge_frames(parts: list[pd.DataFrame]) -> pd.DataFrame:
    nonempty = [part for part in parts if part is not None and not part.empty]
    if not nonempty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"],
                            index=pd.DatetimeIndex([], tz="Asia/Kolkata", name="timestamp"))
    normalized: list[pd.DataFrame] = []
    for part in nonempty:
        frame = part.copy()
        frame.index = _normalize_market_index(frame.index)
        frame = frame.loc[~frame.index.isna()]
        if not frame.empty:
            normalized.append(frame)
    if not normalized:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"],
                            index=pd.DatetimeIndex([], tz="Asia/Kolkata", name="timestamp"))
    result = pd.concat(normalized).sort_index()
    result = result[~result.index.duplicated(keep="last")]
    result.index.name = "timestamp"
    for col in ("open", "high", "low", "close"):
        result[col] = pd.to_numeric(result[col], errors="coerce").astype("float32")
    result["volume"] = pd.to_numeric(result["volume"], errors="coerce").fillna(0).astype("int64")
    return result.dropna(subset=["open", "high", "low", "close"])


def _normalize_market_index(index: pd.Index) -> pd.DatetimeIndex:
    """Normalize candle indexes to timezone-aware NSE timestamps.

    Numeric generic indexes are treated as Unix seconds, milliseconds, or
    nanoseconds by magnitude. Naive datetime values are interpreted as IST.
    """
    if isinstance(index, pd.DatetimeIndex):
        return index.tz_localize("Asia/Kolkata") if index.tz is None else index.tz_convert("Asia/Kolkata")
    if pd.api.types.is_numeric_dtype(index.dtype):
        values = pd.Series(index).dropna()
        median = abs(float(values.median())) if not values.empty else 0
        unit = "ns" if median > 10**14 else "ms" if median > 10**11 else "s"
        parsed = pd.to_datetime(index, unit=unit, errors="coerce", utc=True)
        return pd.DatetimeIndex(parsed).tz_convert("Asia/Kolkata")
    parsed = pd.to_datetime(index, errors="coerce", format="mixed")
    if isinstance(parsed, pd.DatetimeIndex):
        return (parsed.tz_localize("Asia/Kolkata", ambiguous="NaT", nonexistent="NaT")
                if parsed.tz is None else parsed.tz_convert("Asia/Kolkata"))
    normalized = []
    for value in parsed:
        if pd.isna(value):
            normalized.append(pd.NaT)
            continue
        stamp = pd.Timestamp(value)
        normalized.append(stamp.tz_localize("Asia/Kolkata") if stamp.tz is None else stamp.tz_convert("Asia/Kolkata"))
    return pd.DatetimeIndex(normalized)

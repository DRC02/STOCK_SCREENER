"""Read user-owned Parquet data into normalized one-minute frames."""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from screener.storage import _merge_frames

ALIASES = {
    "timestamp": ("timestamp", "datetime", "date_time", "ts"),
    "date": ("date", "trading_date"), "clock_time": ("time", "clock_time"),
    "open": ("open", "o"), "high": ("high", "h"), "low": ("low", "l"),
    "close": ("close", "c", "ltp"), "volume": ("volume", "vol", "qty", "quantity"),
    "symbol": ("symbol", "ticker", "tradingsymbol", "instrument"),
}


def _column_lookup(frame: pd.DataFrame) -> dict[str, str]:
    lower = {str(column).strip().lower(): str(column) for column in frame.columns}
    found: dict[str, str] = {}
    for target, candidates in ALIASES.items():
        for candidate in candidates:
            if candidate in lower:
                found[target] = lower[candidate]
                break
    return found


def _parse_timestamps(values: pd.Series) -> pd.DatetimeIndex:
    if pd.api.types.is_numeric_dtype(values):
        nonnull = values.dropna()
        median = float(nonnull.median()) if not nonnull.empty else 0
        unit = "ns" if median > 10**14 else "ms" if median > 10**11 else "s"
        return pd.DatetimeIndex(pd.to_datetime(values, unit=unit, utc=True).dt.tz_convert("Asia/Kolkata"))
    parsed = pd.to_datetime(values, errors="coerce", format="mixed")
    try:
        timezone = parsed.dt.tz
        if timezone is None:
            return pd.DatetimeIndex(parsed.dt.tz_localize("Asia/Kolkata", ambiguous="NaT", nonexistent="NaT"))
        return pd.DatetimeIndex(parsed.dt.tz_convert("Asia/Kolkata"))
    except AttributeError:
        # Mixed aware/naive ISO strings produce object dtype; normalize each value
        # while keeping naive timestamps in the market's local timezone.
        normalized = []
        for value in parsed:
            if pd.isna(value):
                normalized.append(pd.NaT)
            else:
                stamp = pd.Timestamp(value)
                normalized.append(stamp.tz_localize("Asia/Kolkata") if stamp.tz is None else stamp.tz_convert("Asia/Kolkata"))
        return pd.DatetimeIndex(normalized)


def _symbol_from_path(path: Path) -> str:
    candidate = path.stem
    if candidate.lower() in {"data", "part", "1m", "candles", "ohlcv"} or candidate.isdigit():
        candidate = path.parent.name
        if candidate.isdigit() or candidate.lower() in {"data", "part", "1m", "candles", "ohlcv"}:
            candidate = path.parent.parent.name
    candidate = candidate.replace("__", ":")
    return candidate if candidate.upper().startswith("NSE:") else f"NSE:{candidate}-EQ"


def _normalize_file(path: Path) -> dict[str, pd.DataFrame]:
    source = pd.read_parquet(path)
    columns = _column_lookup(source)
    if "timestamp" not in columns and "clock_time" in columns and "date" not in columns:
        columns["timestamp"] = columns["clock_time"]
    if "timestamp" not in columns and "date" in columns:
        date_values = source[columns["date"]].astype(str)
        if "clock_time" in columns:
            source = source.copy()
            source["__combined_timestamp"] = date_values + " " + source[columns["clock_time"]].astype(str)
            columns["timestamp"] = "__combined_timestamp"
        else:
            source = source.copy()
            source["__combined_timestamp"] = date_values
            columns["timestamp"] = "__combined_timestamp"
    if "timestamp" not in columns and isinstance(source.index, pd.DatetimeIndex):
        source = source.reset_index().rename(columns={source.index.name or "index": "timestamp"})
        columns = _column_lookup(source)
    required = {"timestamp", "open", "high", "low", "close", "volume"}
    missing = required - columns.keys()
    if missing:
        raise ValueError(f"{path.name}: missing columns {', '.join(sorted(missing))}")
    symbols: pd.Series
    if "symbol" in columns:
        symbols = source[columns["symbol"]].astype(str)
    else:
        symbols = pd.Series(_symbol_from_path(path), index=source.index)
    frame = pd.DataFrame(index=source.index)
    frame["timestamp"] = _parse_timestamps(source[columns["timestamp"]])
    for name in ("open", "high", "low", "close", "volume"):
        frame[name] = pd.to_numeric(source[columns[name]], errors="coerce")
    frame["symbol"] = symbols.to_numpy()
    frame = frame.dropna(subset=["timestamp", "open", "high", "low", "close", "volume"])
    output: dict[str, pd.DataFrame] = {}
    for symbol, group in frame.groupby("symbol", sort=False):
        data = group.set_index("timestamp")[["open", "high", "low", "close", "volume"]]
        normalized_symbol = str(symbol).strip().upper()
        if not normalized_symbol.upper().startswith("NSE:"):
            normalized_symbol = f"NSE:{normalized_symbol.removesuffix('-EQ')}-EQ"
        output[normalized_symbol] = _merge_frames([data])
    return output


def load_parquet_folder(folder: Path, start: pd.Timestamp, end: pd.Timestamp,
                        progress=None) -> dict[str, pd.DataFrame]:
    files = sorted(folder.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No .parquet files found under {folder}")
    merged: dict[str, list[pd.DataFrame]] = {}
    failures: list[str] = []
    for number, path in enumerate(files, start=1):
        try:
            for symbol, frame in _normalize_file(path).items():
                clipped = frame[(frame.index >= start) & (frame.index <= end)]
                if not clipped.empty:
                    merged.setdefault(symbol, []).append(clipped)
        except Exception as exc:
            failures.append(f"{path}: {exc}")
        if progress:
            progress(number, len(files), path.name)
    if failures and not merged:
        raise RuntimeError("No readable Parquet data found:\n" + "\n".join(failures[:8]))
    result = {symbol: _merge_frames(parts) for symbol, parts in merged.items()}
    if failures:
        result["__loader_warnings__"] = pd.DataFrame({"warning": failures})
    return result

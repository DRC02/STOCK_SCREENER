"""NSE-session-aware aggregation from one-minute candle-open timestamps."""

from __future__ import annotations

from datetime import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

IST = ZoneInfo("Asia/Kolkata")
MARKET_OPEN = time(9, 15)
MARKET_CLOSE = time(15, 30)
TIMEFRAMES: dict[str, int | None] = {
    "1m": 1, "2m": 2, "3m": 3, "5m": 5, "15m": 15,
    "30m": 30, "1h": 60, "4h": 240, "1d": None,
}


def _session_offsets(index: pd.DatetimeIndex) -> tuple[pd.Series, pd.Series]:
    local = index.tz_convert(IST)
    dates = pd.Series(local.date, index=index)
    mins = pd.Series(local.hour * 60 + local.minute - (9 * 60 + 15), index=index)
    return dates, mins


def aggregate_minutes(frame: pd.DataFrame, timeframe: str) -> pd.DataFrame:
    """Aggregate valid complete bars with vectorized session-aligned grouping.

    A 4h session consists of a full 09:15–13:15 candle and a final partial
    13:15–15:30 candle. All intraday bars are aligned to 09:15, not midnight.
    Count and endpoint checks discard buckets containing missing minutes.
    """
    if timeframe not in TIMEFRAMES:
        raise ValueError(f"Unsupported timeframe: {timeframe}")
    if frame.empty:
        return frame.copy()
    source = frame.sort_index()
    days, offsets = _session_offsets(source.index)
    market_start = 9 * 60 + 15
    market_end = 15 * 60 + 30
    in_session = ((offsets >= 0) & (offsets < market_end - market_start)).to_numpy()
    source_columns = ["open", "high", "low", "close", "volume"]
    if "volume_complete" in source.columns:
        source_columns.append("volume_complete")
    work = source.iloc[np.flatnonzero(in_session)][source_columns].copy()
    if work.empty:
        return work
    work["_day"] = np.asarray(days, dtype=str)[in_session]
    work["_minute"] = offsets.to_numpy(dtype="int64")[in_session]
    if "volume_complete" not in work.columns:
        work["volume_complete"] = True
    else:
        work["volume_complete"] = work["volume_complete"].fillna(True).astype(bool)
    minutes = TIMEFRAMES[timeframe]
    if minutes is None:
        work["_bucket"] = 0
    else:
        work["_bucket"] = (work["_minute"] // minutes).astype(int)
    grouped = work.groupby(["_day", "_bucket"], sort=True, observed=True).agg(
        open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"),
        volume=("volume", "sum"), source_minutes=("_minute", "size"),
        first_offset=("_minute", "min"), last_offset=("_minute", "max"),
        volume_complete=("volume_complete", "all"),
    )
    bucket_number = grouped.index.get_level_values("_bucket").to_numpy(dtype="int64")
    bucket_start = bucket_number * (minutes or 0)
    expected_count = (np.full(len(grouped), 375, dtype="int64") if minutes is None
                      else np.minimum(minutes, 375 - bucket_start))
    valid = (
        (grouped["source_minutes"].to_numpy(dtype="int64") == expected_count) &
        (grouped["first_offset"].to_numpy(dtype="int64") == bucket_start) &
        (grouped["last_offset"].to_numpy(dtype="int64") == bucket_start + expected_count - 1)
    )
    grouped = grouped.loc[valid]
    bucket_start = bucket_start[valid]
    if grouped.empty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume", "complete", "source_minutes", "volume_complete"],
                            index=pd.DatetimeIndex([], tz=IST, name="timestamp"))
    day_values = pd.DatetimeIndex(pd.to_datetime(grouped.index.get_level_values("_day"))).tz_localize(IST)
    indexes = day_values + pd.Timedelta(minutes=market_start) + pd.to_timedelta(bucket_start, unit="m")
    result = grouped[["open", "high", "low", "close", "volume", "source_minutes", "volume_complete"]].copy()
    result.insert(5, "complete", True)
    result.index = pd.DatetimeIndex(indexes, name="timestamp")
    result = result.sort_index()
    result["volume"] = result["volume"].astype("int64")
    result["volume_complete"] = result["volume_complete"].astype(bool)
    return result

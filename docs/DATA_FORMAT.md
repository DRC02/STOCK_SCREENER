# Parquet input and stored data

## Input folder

Set the folder in **Settings & learning** with **Browse…**, then choose **Load / refresh data**. If the configured folder does not exist, the app asks you to select one. It searches that directory recursively for `*.parquet`; it does not modify those source files. Each file needs these values:

| Meaning | Accepted column names |
| --- | --- |
| Candle open timestamp | `timestamp`, `datetime`, `date_time`, `ts`; or separate `date` + `time` |
| Open | `open`, `o` |
| High | `high`, `h` |
| Low | `low`, `l` |
| Close | `close`, `c`, `ltp` |
| Traded volume | `volume`, `vol`, `qty`, `quantity` |
| Symbol (optional) | `symbol`, `ticker`, `tradingsymbol`, `instrument` |

If there is no symbol column, the app infers it from the Parquet filename or symbol directory. `SBIN` is normalized to `NSE:SBIN-EQ`; a full FYERS-style `NSE:SBIN-EQ` stays as is. A date/time string without a timezone is interpreted as Asia/Kolkata local time. Numeric timestamps are interpreted as Unix seconds, milliseconds, or nanoseconds by magnitude, then converted to Asia/Kolkata.

The supplied `ADANIENT.parquet` example has `ts` (Unix seconds), `open`, `high`, `low`, `close`, and `volume`, with no symbol column. Its filename supplies the symbol, which becomes `NSE:ADANIENT-EQ`.

Expected values are one-minute candle **open** timestamps during the NSE equity session, prices as numbers, and volume in shares. Duplicate timestamps are collapsed, keeping the last row. Rows without a timestamp or OHLCV value are skipped. Files that cannot be parsed are listed as load warnings while other valid files are still loaded.

## Example shape

```text
timestamp                 symbol          open   high   low    close  volume
2025-01-02T09:15:00+05:30 NSE:SBIN-EQ     600.0  601.2  599.7  600.8  18231
2025-01-02T09:16:00+05:30 NSE:SBIN-EQ     600.8  601.0  600.3  600.4  10570
```

The `symbol` column is optional when a file contains one stock and is named `NSE_SB...` / `SBIN` or placed beneath a symbol directory. Prefer including a `symbol` column for multi-stock files.

## Time and aggregation rules

- Input timestamps identify the minute's open, e.g. the 09:15 row covers 09:15:00–09:15:59.
- NSE equity regular session is treated as 09:15–15:30 local time (375 minute slots).
- Multi-minute bars start at 09:15; they do not align to the wall-clock hour.
- For example, 30m buckets begin 09:15, 09:45, 10:15, and so on.
- A missing minute is left missing. Larger buckets are created only when all expected constituent minutes are present.
- The gap report flags continuous missing runs of at least five minutes between the first and last observed bar; this threshold reduces no-trade false positives.
- The last 4h candle is the partial 13:15–15:30 session tail. A daily candle is created only when all 375 one-minute rows exist.

This means no-trade rows must be present in the input if you want every larger timeframe candle for a stock with sparse trades. The app intentionally does not forward-fill prices or guess a volume of zero.

## App-owned files

The configured `app_data_dir` defaults to `data/`:

```text
data/
  market/
    NSE__SBIN-EQ/
      2025.parquet
      2026.parquet
  state.sqlite3
  state.sqlite3-wal
  state.sqlite3-shm
```

The app-owned Parquet store contains merged/repaired/live candles. `state.sqlite3` stores only uncheckpointed live recovery candles, day-status decisions, and alert records. After Parquet has been written, its recovery rows are removed from SQLite. SQLite WAL files are part of normal operation; do not delete them while the app is running. A clean shutdown checkpoints pending candle rows and saves the config.

# Verification status

Last local verification: 2026-11-17, using the project's Python 3.12 virtual environment.

## Checks completed

- `python -m compileall -q screener` completed successfully.
- Imports for the GUI module, rule engine, ORB quality evaluator, FYERS adapter, and configuration completed successfully.
- Synthetic data smoke checks exercised 1m-to-5m aggregation, the 30-minute ORB close-crossing, the retest condition, factor calculations, score filtering, and alert-event creation.
- A fake FYERS socket exercised subscription setup and the documented `sf`, `if`, and `dp` message normalization. This did not open a network connection or authenticate.
- Temporary local checks exercised config save/load, SQLite alert insertion/deduplication, and a Parquet write/read round-trip.
- A simulated provider was run through `LiveRuntime`: seven quote ticks produced seven 1m candles, one completed 5m bar, eight rule evaluations, and visible per-symbol indicator readings in the monitor snapshot. This confirms the internal tick-to-candle-to-rule-monitor path with synthetic data only.
- A delayed-start simulation buffered live ticks while seeding 09:15–09:17 history; it produced the expected 09:50 30m ORB breakout alert. This covers the opening-range bootstrap and cumulative-volume baseline in the internal runtime, not a real FYERS history or socket response.
- A startup-history retry simulation omitted 09:16 from its first response and returned it on retry. A separate live-runtime simulation omitted 09:16 from history but supplied it in buffered ticks; it restored the 09:15 5m bar with complete volume and generated the 09:50 ORB alert.
- A fail-safe simulation omitted the same opening minute from both history and ticks; no ORB alert was created, and the rule diagnostic reported that opening data was missing from 09:15. The program does not fabricate the unknown high/low for a missing interval.
- `python -m compileall -q screener` completed successfully after adding the Live Feed monitor.

## No-alert investigation (Nov 16)

The active configuration had one enabled rule: 30m ORB close breakout. The journal had no rows recorded after Nov 10. End-of-day Parquet data contained all 375 1m rows for each of the 218 symbols on Nov 12, Nov 13, and Nov 16. Applying the configured close-crossing condition to the stored bars found hundreds of raw crossings on each date, so the absence of alerts was not explained by an absence of price crossings in the final stored data.

The FYERS socket log initialized its index mapping at 09:18 on Nov 16, and the saved `RELIANCE` 09:17 candle was marked volume-incomplete, consistent with the stream beginning after the first minutes. Before the startup backfill fix, a late-starting live cache had no 09:15 5m opening bar; `orb_5m_close_breakout` requires the 5m sequence to start at 09:15 and therefore returned no signal for the session. End-of-day reconciliation filled those historical bars only after live scanning had ended. Startup now backfills completed current-session candles while buffering the live stream, then resumes evaluation. This diagnosis is strongly supported for Nov 16; the saved logs do not establish the exact stream start time on Nov 12 or 13.

For sample stored crossings in 360ONE, ABB, ABCAPITAL, and RELIANCE, the historical RVOL/VWAP factors alone produced scores of 50–100 and passed the configured minimum of 50 with two available factors. That does not reproduce each live-only NIFTY/depth reading, but it shows the quality threshold was not automatically rejecting every sampled crossing.

These are targeted local smoke checks. They are not a comprehensive test suite. `unittest discover` found zero test cases in this project.

## Candle/chart discrepancy observed

On 2026-11-10, the alert journal contained an APOLLOHOSP 30m ORB event with candle time 2026-11-09 15:30 IST and a recorded time of 2026-11-10 01:28:30 IST. That timing indicates a manual latest-candle scan after the session, not a live alert at 15:30.

The app-owned `NSE:APOLLOHOSP-EQ` Parquet data for 2026-11-09 aggregates to a 30m ORB high of 8546.0. Its 15:20 5m close is 8485.5; the 15:25–15:30 5m bar closes at 8549.5. The stored 15:28 1m row has a high/close of 8549.5 and volume 27,895. The ORB code therefore detects an adjacent-candle close crossing in the stored data. The chart reportedly did not show this breakout, so the stored data/chart discrepancy remains unresolved; these local values do not prove the chart or exchange feed was wrong. The last portion of the stored minute series also contains several flat, zero-volume rows before the 15:28 move, which should be checked against the chart's source data.

The same session's stored 5m candles contain earlier close-crossings at 10:20 and 10:45. The rule can signal again after price has closed back inside the range and later crosses it again. Scan now only evaluates the latest candle, so it can surface the final recross without replaying the earlier ones. This behavior and the distinction between signal candle time and recorded/notification time are now documented in [`ORB_QUALITY.md`](ORB_QUALITY.md).

## Not verified

- The Tkinter GUI has not been launched and clicked through as part of this verification.
- The full 218-symbol Parquet collection has not been loaded and audited during this check.
- FYERS OAuth, profile verification, real subscription acceptance, reconnection behavior, or live `sf`/`if`/`dp` delivery has not been exercised with the user's account.
- Telegram and Discord were not contacted.
- The new Live Feed monitor and opening-range history bootstrap have not yet been observed with a real FYERS session; synthetic runtime checks do not verify socket payload compatibility, history availability during market hours, or account subscriptions.
- Processing latency was not benchmarked on the target computer.

Therefore this verification does not establish that the entire project is production-ready or that every account, plan, dataset, and socket response will work. Before relying on live alerts, connect FYERS, confirm the selected symbols fit the remaining Data Socket allowance, compare generated candles with a trusted chart, observe the 09:45–09:50 ORB close, inspect factor values in the journal, and confirm notification delivery.

## Latency and Python

Millisecond calculation for 218 symbols is not inherently impossible in Python. The result depends on the number of distinct indicator/timeframe/parameter combinations, the number of rows each calculation scans, hardware, callback/queue delay, and how much work is done in Python versus vectorized native libraries. The current live runtime has one ordered tick/candle input path and dispatches completed-candle work to up to eight FIFO symbol lanes. This permits concurrency and preserves per-symbol order; it does not prove that 218 symbols finish in a particular number of milliseconds. Python CPU-bound code is also affected by the interpreter's GIL; a thread pool should not be treated as guaranteed all-core parallel calculation.

The application has no measured p50/p95/p99 latency target. A meaningful benchmark should use the full 218-symbol dataset and the intended enabled rules on the target PC, measure from completed-candle receipt through rule evaluation separately from network and notification delivery, and report median and tail latency. Profile before moving a hot path to incremental state, NumPy/vectorized operations, Numba, or C++; do not infer performance from source-level estimates alone.

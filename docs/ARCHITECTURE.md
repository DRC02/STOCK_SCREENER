# How the screener works

This prototype separates the GUI, broker, data store, candle builder, rule engine, and alert delivery. The screening code never needs to know which broker supplied a candle.

## Startup and live flow

```text
Windows GUI
  ├─ reads config.json (no secrets)
  ├─ FYERS OAuth → Profile API verification
  ├─ loads recent local Parquet + app-owned Parquet + SQLite recovery bars
  ├─ checks missing weekdays → bounded FYERS repair requests → gap review
  └─ chosen symbols → FYERS Data Socket callback → thread-safe queue
                                              ├─ one-minute candle builder
                                              ├─ SQLite write-ahead candle save
                                              ├─ 1m and session-aligned timeframe cache
                                              ├─ indicators → rules → alert event
                                              └─ SQLite alert journal → UI / Discord / Telegram
```

The GUI (`screener/app.py`) owns widgets and user choices. Slow disk work, OAuth exchanges, scans, and socket processing run in background threads. Tkinter itself is only updated on its main thread through a queue.

### 1. Authentication

Enter the FYERS Client ID, app secret, and registered redirect URL in **Settings & learning**. The Client ID and redirect URL are kept in `config.json`; the secret is stored in Windows Credential Manager through the `keyring` library. Environment variables remain an optional developer fallback. The GUI starts FYERS' authorization-code flow; the user signs in in the browser and pastes the redirected URL/code. `FyersProvider` exchanges the code and calls the Profile API; a successful profile response is the connection check. Access tokens live only in the running process. FYERS documents that access tokens expire daily at 6:30 AM, so the app requests authorization again after expiry. See [FYERS authentication](https://fyers.in/api-docs/v3/api/authentication/) and [Quickstart](https://fyers.in/api-docs/v3/getting-started/quickstart/).

When the variables are missing, the app still opens for local Parquet loading and scanning. It cannot call FYERS or stream until authenticated.

After authentication and data load, the app starts the current selected watchlist during 09:15–15:30 IST, or waits for 09:15 if it was opened earlier. Pressing **Stop live** pauses automatic restarts for that session date; the user can still start manually.

### 2. Historical load and repair

The effective start date is `max(today - lookback_days, dataset_start)`. The default `dataset_start` is 2025-01-01 because that is the start of the supplied local dataset; the rolling lookback defaults to 730 days. Only the chosen date window is retained in memory. The raw input folder is read-only.

Source and app-owned Parquet files are merged by symbol and candle timestamp. SQLite's uncheckpointed live bars are merged back on startup, then checkpointed. The app checks weekdays inside each symbol's observed data span. A weekday with no bars is a candidate gap. It may be a holiday, IPO/listing boundary, delisting, or data problem; it is not called a holiday automatically.

Each repair request covers one symbol on one date. Batch size and requests per minute are configurable in Settings. Standard-safe defaults are 25 requests per batch and 45/minute. When an existing config is already set to Prime but still has those untouched defaults, the app upgrades it to 500 per batch and 450/minute; 450/minute stays below FYERS' current Prime cap of 500/minute and 10/second. Current FYERS docs list Standard intraday history as one year and Prime as five or more years, so older local data cannot necessarily be repaired through the Standard plan. An empty response becomes `possible_holiday`; an API error is retained as `fetch_error`. Neither case creates fabricated candles. See the [official rate limits](https://support.fyers.in/portal/en/kb/articles/what-are-the-fyers-api-rate-limits-for-standard-and-prime-plans) and [historical-data guide](https://fyers.in/api-docs/v3/getting-started/guides/work-with-historical-market-data/).

The data-quality tab lets you confirm a holiday. That decision is saved both in SQLite and in `config.json`'s holiday list. A current-day partial session is not audited as a missing day. Within a session, continuous holes of five or more minutes between the first and last observed bars are reported as `minute_gap` and can be repaired with one full-day history request. Shorter holes and leading/trailing no-trade intervals are left alone to reduce false positives for illiquid shares.

### 3. Live ticks and candles

The app uses FYERS' **regular Data Socket** and subscribes to the selected symbols. Current docs list 100 symbols for Standard and 5,000 for Prime Data Socket. The 15-symbol maximum is for Prime Tick-by-Tick (TBT), which this application does not use. With a 5m ORB rule active, one of those symbol slots is used by NIFTY 50. Standard therefore suits a selected 10–20-stock watchlist; screening all 218 equities plus NIFTY live needs a plan that permits at least 219 Data Socket symbols. The cap is shared across a user's Data Socket connections. See the [Data Socket overview](https://fyers.in/api-docs/v3/api/websockets/data-socket/overview/), [Symbol Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-symbol-update/), [Indices Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-indices-update/), [Market Depth Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-depth-update/), and [Plans & Limits](https://fyers.in/api-docs/v3/getting-started/plans-and-limits/).

Socket callbacks normalize FYERS messages into the common `Tick` model and enqueue them. When an enabled 5m ORB rule is active, the same FYERS socket also subscribes to `NSE:NIFTY50-INDEX` and the selected equities' `DepthUpdate` stream. Index ticks and top-five depth snapshots go directly to the quality evaluator; only equity quotes enter the candle builder. FYERS-specific symbol aliases belong in `providers/fyers.py`; they translate local keys such as `NSE:GVT_D-EQ` and `NSE:M_M-EQ` to FYERS' exact symbols while keeping stored rows and alert keys stable. The worker groups prices by minute open time. OHLC comes from the received updates; volume comes from changes in cumulative traded volume when available. The first minute after subscription has unknown starting volume and is flagged incomplete, so indicators skip it. A socket interruption also flags the affected in-progress candles as incomplete. Missing minutes are never synthesized. Regular quote updates are not the separate TBT socket, so the app automatically replaces all loaded symbols' live bars with FYERS historical candles after 15:30 IST when it stays open. The **Reconcile today's candles** button starts the same repair manually for the selected watchlist.

The **Live Feed** tab separates socket status from actual quote delivery. The provider reports connect, error, and disconnect transitions; a connected state means subscription setup returned, while tick counts and per-symbol tick ages show whether quotes are arriving. The 1m candle is always built; other timeframe bars are built when an enabled rule needs them, so a 5m rule is required to populate the 5m columns. Candle close/time fields show candle-builder and timeframe-cache progress. The rule table shows each selected symbol's latest completed-candle indicator value, comparison result, and ORB quality decision where applicable. A `STALE` quote is more than 15 seconds old; `NO TICKS` means no update has arrived for that symbol. Outside market hours these states are expected. A small locked runtime snapshot feeds this view once per second, so the GUI does not receive a UI event for every market tick.

If live ORB starts at or after 09:15, the socket is started first while its tick queue is held. The app fetches the current session's completed 1m candles at the configured history request rate, retries a symbol once if any already-completed minute in the opening prefix is absent, merges the results into memory, and rebuilds required timeframes before releasing queued ticks. Only buffered ticks for exact minutes already present in history are skipped; buffered ticks for a minute history missed are kept so they can fill that gap. When the fetched opening prefix is continuous, its summed volume seeds the live cumulative-volume baseline. If both history and the buffered stream lack an opening minute, the app leaves the ORB invalid and reports the missing 09:15 range data instead of inventing a range. If the app starts before 09:15, it streams from the open without this backfill.

Each completed candle is committed to SQLite with full synchronous writes before it reaches the rule engine. Graceful shutdown checkpoints touched symbols to Parquet. SQLite WAL and the recovery table preserve completed live candles after an unexpected exit; rows are removed from the recovery table after a successful Parquet checkpoint so SQLite does not grow into a second historical database.

### 4. Timeframes and indicator evaluation

One-minute candles are the canonical market data. The app creates 2m, 3m, 5m, 15m, 30m, 1h, 4h, and 1d candles aligned to NSE's 09:15 open. The final 4h bar covers 13:15–15:30 and is shorter than four hours. A larger bar is emitted only when all expected minute rows in that bucket exist; a gap does not get filled with a fake flat candle. Daily bars require all 375 expected rows. This conservative choice may omit bars for instruments whose source does not include every minute.

On historical load, data stays in per-symbol Pandas frames. When live streaming begins, `TimeframeCache` builds only the historical timeframes used by enabled rules in the background across up to eight workers, then updates only the bucket closed by each new 1m bar. The tick candle builder keeps its ordered input queue; completed-candle work is sent to up to eight FIFO symbol lanes, so one symbol stays in order while different symbols can be calculated concurrently. Live rules are evaluated only when their own timeframe gets a newly completed candle, so a 5m rule does not run against the same 5m bar on each intervening 1m close. The manual **Scan now** action also evaluates selected symbols in a bounded pool of up to eight workers and builds each symbol's required timeframes in that worker. Identical indicator/timeframe/parameter combinations are calculated once per symbol, then compared against every matching rule threshold. ORB only slices the latest session instead of scanning the full two-year index. Notification HTTP calls use a separate pool, so slow Telegram or Discord responses do not delay scan completion. `ScreeningEngine` evaluates the latest value for each enabled rule. A single event groups all matched rules across timeframes for that symbol/evaluation minute.

The first registered indicators are ORB breakout, a 5m close crossing the first 15m or 30m range, relative volume at the same session minute, percent change, RSI, and distance from a simple moving average. The GUI includes 30m and 15m ORB presets; the 15m preset starts disabled so the user can choose either or enable both. To switch, edit the preset's Enabled checkbox in **Rules & indicators**. Both scan and live processing apply each rule independently to every selected symbol. On Prime, the old default first-20 watchlist is migrated to all loaded symbols once, while custom lists are kept. Configure `orb_5m_close_breakout` on `5m` with `{"range_minutes": 15}` or `{"range_minutes": 30}`. Its value is +1 for an upside close crossing and -1 for a downside close crossing; it emits only on the crossing candle. Rules select indicator, parameters, timeframe, comparison, and threshold. Add an indicator in `screener/indicators.py`, add a rule in the GUI or JSON, and the engine can use it without a provider change. See [ORB quality and retest details](ORB_QUALITY.md) for formulas, score behavior, defaults, and extension points.

#### ORB quality confirmations and retests

The 30m opening range is 09:15–09:45 IST; the earliest 5m breakout close is 09:50. The existing close-crossing calculation is unchanged. A separate retest signal uses the same range and does not replace the breakout. Factor formulas, missing-data behavior, score normalization, UI controls, configuration defaults, and broker data flow are documented in [ORB quality and retests](ORB_QUALITY.md).

The score is included in the SQLite alert journal. The Alerts table displays and sorts by score. In historical **Scan now**, live-only NIFTY and depth inputs are unavailable; the factor details show N/A rather than fabricated values. The section also documents limitations such as no replay of every historical session event.

#### Python processing latency

Live candle processing dispatches completed work to up to eight FIFO symbol lanes. That supports concurrent symbol processing and keeps each symbol ordered; it does not provide an all-symbol millisecond guarantee. The number and implementation of enabled indicators, the rows they scan, the target CPU, and socket/queue delay all matter. Python is not inherently incapable of millisecond-scale calculations for 218 symbols, but this project has no measured latency benchmark. See [Verification status](VERIFICATION.md) for the current checks and a benchmarking approach.

### 5. Alerts and persistence

The event is inserted into the SQLite `alerts` table with a stable ID before any notification is attempted. One event can show e.g. `50 rule(s) matched`, with each rule and timeframe listed. A repeated rule hit on a later evaluation minute is a new event. A repeated delivery for the same event ID is ignored.

The GUI shows a popup and beeps. Discord webhooks and Telegram `sendMessage` are optional. Network delivery happens after journal insertion on a small worker pool; a failed webhook is logged and the journal row remains. Configure destinations in the GUI's **Notifications** tab. Bot tokens and webhook URLs use Windows Credential Manager; the Telegram chat ID is in `config.json`. Environment-variable configuration remains available as an optional developer fallback. This project has no order-placement path.

## Main modules

| File | Responsibility |
| --- | --- |
| `screener/app.py` | Tkinter screens, user actions, and background worker coordination |
| `screener/providers/base.py` | Stable broker-independent interface |
| `screener/providers/fyers.py` | FYERS OAuth, profile, history, socket parsing |
| `screener/data_loader.py` | User Parquet parsing and normalization |
| `screener/storage.py` | SQLite journal/WAL and app-owned Parquet |
| `screener/gaps.py` | Missing-day tracking and rate-limited repair |
| `screener/runtime.py` | Tick queue, candle builder, cached timeframes, alert processing |
| `screener/timeframes.py` | NSE session-aligned historical aggregation |
| `screener/indicators.py` | Indicator registry and comparisons |
| `screener/engine.py` | Rule evaluation, alert grouping, deduplication |
| `screener/orb_quality.py` | ORB confirmations, configurable quality score, retest detection |
| `docs/ORB_QUALITY.md` | ORB timing, formulas, score defaults, provider flow, extension guide |
| `screener/notifications.py` | Optional Telegram and Discord delivery |

## Provider replacement and a later C++ core

Implement `MarketDataProvider` for another broker: authenticate, verify, return `Candle` records, normalize the new socket into `Tick`, and honor that provider's own limits. Rules, journal, GUI, and Parquet remain unchanged.

For a future C++ implementation, the clean boundary is the value contract in `screener/models.py` plus the indicator contract (a symbol, timeframe, ordered candles, parameters, and one result). Keep Python as the orchestration/UI prototype and replace the hot candle/indicator path behind that contract when profiling demonstrates a need. The app currently favors correctness and changeability over claiming that Python is faster than C++.

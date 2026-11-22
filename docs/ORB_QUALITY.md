# ORB confirmations, retests, and scoring

This page describes the 5-minute Opening Range Breakout (ORB) behavior, every confirmation factor, its defaults, how a score becomes an alert, and where to change the code. The calculations are provider-neutral; FYERS-specific message parsing stays in the provider adapter.

## 1. The existing ORB rule and its clock

The current 30-minute ORB uses the first six complete 5-minute candles of the NSE session:

| Candle open | Candle interval | Purpose |
| --- | --- | --- |
| 09:15 | 09:15–09:20 | Opening range |
| 09:20 | 09:20–09:25 | Opening range |
| 09:25 | 09:25–09:30 | Opening range |
| 09:30 | 09:30–09:35 | Opening range |
| 09:35 | 09:35–09:40 | Opening range |
| 09:40 | 09:40–09:45 | Opening range |
| 09:45 | 09:45–09:50 | Earliest possible breakout close |

The range high is the maximum high of the six opening candles; the range low is their minimum low. The existing `orb_5m_close_breakout` indicator in `screener/indicators.py` returns `+1` when a completed 5-minute close crosses above the range high from at or below it, `-1` when it crosses below the range low from at or above it, and `0` otherwise. A wick through the level is not enough. The opening range and close-crossing rules remain unchanged by the quality feature.

The indicator is an edge/crossing condition. If price closes back inside the range and crosses it again later, that later adjacent-candle crossing can also signal. It does not maintain a one-alert-per-session lockout. The 15-minute preset uses the first three completed 5-minute candles and is disabled by default.

The 5-minute index is the candle **open** time. The close of the 09:45 candle is available at 09:50 IST. In live mode the engine evaluates the 5-minute rule only when the final constituent 1-minute candle has completed.

## 2. Live data path

When an enabled 5-minute ORB rule is configured:

1. The provider subscribes to `SymbolUpdate` for selected equities and `NSE:NIFTY50-INDEX`.
2. It subscribes to `DepthUpdate` for selected equities.
3. Equity quote updates become provider-neutral `Tick` objects and enter the existing ordered tick queue. Index updates are sent to the quality evaluator and do not enter the equity candle builder. Depth updates become `OrderBookSnapshot` objects and are kept in a bounded, per-symbol buffer.
4. The ticker builder derives 1-minute candles from received quotes. It does not invent missing minutes. Unknown first-minute volume and disconnect-affected candles are marked incomplete.
5. Complete 1-minute candles update only the timeframe buckets that just closed. For each symbol, the engine evaluates rules only on a newly completed rule timeframe.
6. On each new 5-minute candle, the retest detector checks the current session for an earlier ORB close-crossing. When a breakout or retest candidate qualifies, the five quality factors are calculated and the score is applied.
7. The alert event and its factor details are written to the SQLite journal before GUI, Telegram, or Discord delivery.

FYERS documents `sf` as an equity/option update, `if` as an index update, and `dp` as a depth update. The provider normalizes these into `Tick` and `OrderBookSnapshot`; the engine does not import FYERS SDK types. See the [Data Socket overview](https://fyers.in/api-docs/v3/api/websockets/data-socket/overview/), [Symbol Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-symbol-update/), [Indices Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-indices-update/), and [Market Depth Update](https://fyers.in/api-docs/v3/api/websockets/data-socket/data-socket-depth-update/).

The Data Socket limit counts symbols for the user's Data Socket connections. Equities are subscribed to both quote and depth streams, but each equity symbol is counted once. NIFTY consumes one additional symbol slot. Therefore 218 equities plus NIFTY requires room for 219 symbols when ORB quality is enabled. A user may have other connections using part of the same allowance; this app cannot see those external subscriptions.

## 3. Confirmation factors

| Factor key | Calculation | Pass condition | When unavailable |
| --- | --- | --- | --- |
| `time_normalized_rvol` | Latest completed 5-minute volume divided by the mean volume for the same candle-open time over the previous 20 available sessions. | Ratio is at least `orb_quality_min_rvol`. | Fewer than 20 prior dates with that slot, zero baseline volume, or missing 5-minute volume. |
| `vwap_position_slope` | Session VWAP from 5-minute typical price `(high + low + close) / 3`, volume-weighted from the session open. Compare latest close with current VWAP and current VWAP with VWAP three bars earlier. | Long: close above VWAP and VWAP rising. Short: close below VWAP and VWAP falling. | Fewer than four completed 5-minute bars or zero cumulative volume. |
| `nifty_relative_strength` | Stock return from its first 5-minute open of the session to the current completed close; NIFTY return from FYERS `open_price` to the most recent `ltp`. | Long: stock return exceeds NIFTY return. Short: stock return is below NIFTY return. | No same-session NIFTY update, no open price, quote older than five minutes, or quote later than the candle evaluation time. |
| `retest_volume` | Retest candle volume divided by the volume of the breakout candle that established the range crossing. | Ratio is at or below `orb_quality_retest_volume_ratio`. | Not applicable to an initial breakout; missing/zero breakout volume. |
| `level5_order_book` | Imbalance is `(sum of top-five bid sizes - sum of top-five ask sizes) / (sum of both sides)`. Spread is `(best ask - best bid) / midpoint × 10,000` basis points. | Every sample in the persistence interval has direction-aligned imbalance at or beyond the configured threshold, and spread at or below the configured maximum. | Fewer than the required recent depth samples, invalid/empty book, or no depth update in the configured age window. |

Relative strength currently uses NIFTY 50 only. Sector-relative strength is not implemented because the user deferred stock-to-sector mapping. A future sector factor can be added in `OrbQualityEvaluator` after that mapping exists.

### Depth persistence details

The provider's depth message may not contain an exchange timestamp. In that case `providers/fyers.py` records callback receipt time. The evaluator retains at most 60 snapshots per symbol and coalesces multiple updates within one second to the latest book for that second. It checks the recent-age window, then checks the configured persistence interval. With defaults, it requires at least three distinct-second samples spanning the last five seconds; every sample must pass both the imbalance-direction and spread tests. Depth is not saved as historical market data.

## 4. Separate retest alert

The new retest detector does not replace or change the existing breakout signal. For an enabled 15-minute or 30-minute ORB rule, it:

1. Rebuilds that session's range from the first three or six completed 5-minute candles.
2. Finds the most recent complete close-crossing before the current candle.
3. Requires the current candle to be within `orb_quality_retest_max_bars` after that crossing, with no missing 5-minute steps between the crossing and retest.
4. For a long retest, requires the candle's low to return to the ORB high within the configured basis-point tolerance, while the previous and current closes remain above the ORB high. For a short retest, it mirrors the test at the ORB low.
5. Compares current retest volume with breakout-candle volume and scores the retest as its own signal.

The retest appears as a separate matched rule such as `ORB 30m up retest [5m]`. It is journaled and notified through the same path as other alerts. The latest 5-minute candle must be complete; incomplete breakout or retest volume bars are not used.

## 5. Quality score and filtering

Each available positive-weight factor contributes its configured weight when it passes. The score is:

```text
100 × passing available weight / all available positive weight
```

Unavailable factors are marked `available: false` and excluded from both numerator and denominator. This lets historical **Scan now** use candle-only factors even though it has no live NIFTY or order-book snapshots. At least `orb_quality_min_available_factors` positive-weight factors must be available; the default is two. The score must also reach `orb_quality_min_score`.

The score filters only the ORB breakout or retest signal. If another enabled rule also matches the same stock and candle, that non-ORB rule may still create an alert. An accepted event stores each factor's availability, result, value, reason, and weight, plus the summary score. The Alerts table displays the highest ORB score in an event and its score column can sort the journal.

### Defaults

| Setting | Default | Editable in |
| --- | ---: | --- |
| `orb_quality_min_score` | 60 | Settings & learning |
| `orb_quality_min_available_factors` | 2 | `config.json` |
| `orb_quality_min_rvol` | 1.5× | Settings & learning |
| `orb_quality_retest_max_bars` | 6 completed 5m bars | Settings & learning |
| `orb_quality_retest_volume_ratio` | 0.8 | Settings & learning |
| `orb_quality_retest_tolerance_bps` | 5 bps | `config.json` |
| `orb_quality_book_imbalance` | 0.2 | Settings & learning |
| `orb_quality_book_persistence` | 3 samples | `config.json` |
| `orb_quality_book_persistence_seconds` | 5 seconds | `config.json` |
| `orb_quality_book_window_seconds` | 30 seconds | `config.json` |
| `orb_quality_book_max_spread_bps` | 10 bps | Settings & learning |
| `orb_quality_benchmark_symbol` | `NSE:NIFTY50-INDEX` | `config.json` |

Default factor weights are 20 each:

```json
{
  "time_normalized_rvol": 20,
  "vwap_position_slope": 20,
  "nifty_relative_strength": 20,
  "retest_volume": 20,
  "level5_order_book": 20
}
```

The GUI lets you edit the minimum score, RVOL threshold, retest window/ratio, L5 threshold/spread, and all five weights. It validates those values before saving. For other settings, close the app before editing the corresponding `config.json` fields. Do not put FYERS or notification secrets in this file.

## 6. Historical scan versus live scan

**Scan now** evaluates the latest available completed candles in local/app-owned history. It does not have a live NIFTY quote or live depth buffer, so those factors show as unavailable. It evaluates the latest completed bar; it does not replay every historical ORB event for the session. The latest bar can produce an alert only if it itself is a breakout crossing or retest candidate.

Because Scan now evaluates the latest stored candle regardless of its age, it can create and send an alert after the session for a signal whose candle time is from an earlier session. The message's candle time is the signal candle's close/evaluation time, not the notification send time. In the GUI alert journal, compare **Candle** with **Recorded (IST)**. Telegram/Discord currently show the candle time but do not label the message as a historical scan result. Check chart prices against the exact stored candle before treating an after-hours Scan now message as a live trigger.

Live mode receives NIFTY and depth updates only while the app is connected. It uses their timestamps to reject benchmark/depth observations later than the completed candle being evaluated. A missing observation remains N/A; the system does not invent a value.

## 7. Code map for modifications

| Change | File/location |
| --- | --- |
| Change the baseline 15m/30m close-crossing calculation | `screener/indicators.py`, `orb_5m_close_breakout` |
| Change confirmation formulas, factor pass rules, or retest pattern | `screener/orb_quality.py`, `OrbQualityEvaluator` |
| Change event filtering, journal event composition, or grouping | `screener/engine.py`, `ScreeningEngine.evaluate_latest` |
| Change broker-neutral tick/depth data shapes | `screener/models.py` |
| Change FYERS symbol mapping, timestamp and depth parsing, subscriptions | `screener/providers/fyers.py` |
| Change provider contract for a different broker | `screener/providers/base.py` |
| Change defaults and persisted settings | `screener/settings.py`, `AppConfig` |
| Change Settings controls and score display/sorting | `screener/app.py` |
| Change candles/timeframe alignment | `screener/timeframes.py` and `screener/runtime.py` |

To add a factor, give it a stable key, calculate it only from information available by the completed candle close, return a clear N/A reason when inputs are missing, add a default weight, add it to the Settings validator, and document its formula here. To add a broker, produce the same provider-neutral `Tick` (including benchmark `session_open`) and `OrderBookSnapshot` values; keep SDK parsing out of the evaluator.

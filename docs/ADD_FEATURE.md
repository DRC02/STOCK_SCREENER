# Add or change indicators and rules

The easiest way to add a condition is to add an indicator function, then use it in a rule. Indicators are independent from FYERS and return the latest numeric result for one symbol/timeframe frame.

## 1. Add an indicator function

Open `screener/indicators.py`. The `register_indicator` decorator adds the function to the list shown in the Rules tab and makes it available to JSON rules.

Example: percent distance from the lowest low in the last `period` bars:

```python
@register_indicator("distance_from_low_pct", "Close distance from recent rolling low")
def distance_from_low_pct(frame: pd.DataFrame, parameters: dict) -> float | None:
    period = max(2, int(parameters.get("period", 20)))
    if len(frame) < period:
        return None  # Not enough history; the rule should not fire.
    recent_low = float(frame.low.tail(period).min())
    if recent_low == 0:
        return None
    return 100.0 * (float(frame.close.iloc[-1]) / recent_low - 1.0)
```

The function receives a timestamp-sorted Pandas frame with `open`, `high`, `low`, `close`, and `volume`. It should return one finite number or `None`. Keep calculations limited to the rows needed for the latest result where possible. Matching rules that share an indicator, timeframe, and parameters reuse one calculated value for that symbol and update.

When a rule using the indicator is enabled, the **Live Feed** tab automatically shows its latest completed-candle value, comparison threshold, pass/fail state, and any ORB quality decision. This is useful for checking new indicator code on live data before relying on its alerts; no separate GUI change is needed for standard numeric indicators.

## 2. Create the rule in the GUI

1. Open **Rules & indicators** → **Add rule**.
2. Give it a distinct name, choose `distance_from_low_pct`, then choose a timeframe.
3. Select a comparison and threshold. For example `>= 8` means the latest close is at least 8% above its 20-bar low.
4. Enter `{"period": 20}` in Parameters JSON.
5. Save rules. `config.json` stores the rule; the Python function lives in source control.

Supported comparisons are `>`, `>=`, `<`, `<=`, `==`, `!=`, `abs>`, and `abs>=`. Rule parameters are passed to the indicator function as a dictionary. Add validations/defaults in the indicator function.

## 3. Rule file shape

The Rules tab writes this structure to `config.json`:

```json
{
  "name": "Close far above recent low",
  "indicator": "distance_from_low_pct",
  "timeframe": "15m",
  "operator": ">=",
  "threshold": 8,
  "enabled": true,
  "parameters": {"period": 20}
}
```

Duplicate rules can use the same indicator with separate timeframes, thresholds, and parameters. A single alert groups every rule that matches that stock during the same evaluation minute, even if those rules use different timeframes. Its count is the number of matched rules, and the journal records each name, timeframe, and measured value.

## 4. Add a new broker

Implement the methods in `screener/providers/base.py` in a new file such as `providers/other_broker.py`. Translate the broker's history rows to `Candle` and socket updates to `Tick`. Do not import broker code from the engine or indicators. Update the provider selection in `app.py` only after the adapter handles authentication, history, stream lifecycle, and its own plan limits.

## 5. Change defaults and timeframe behavior

- Starter rules live in `screener/settings.py` (`DEFAULT_RULES`). The config file takes over after first launch.
- Available timeframes live in `screener/timeframes.py` (`TIMEFRAMES`). Aggregation alignment and completeness checks are in `aggregate_minutes`.
- Storage normalization and input aliases live in `screener/data_loader.py`.
- Alert deduplication and grouping live in `screener/engine.py`.
- Notifications are isolated in `screener/notifications.py`.

## 6. Keep behavior understandable

- Do not fill missing data silently. If a study needs forward-filled candles, make that an explicit named option and keep original data intact.
- Use the local exchange timezone for session rules.
- Decide whether a condition is per-bar or an edge/crossing before enabling it. The ORB indicator fires on a range crossing; percent move and RSI can remain true on more than one candle.
- Store enough alert context to explain the signal later.
- Broker rate limits, subscription caps, token expiry, and market data fields belong in the provider adapter or configuration—not in the indicator code.

## 7. Change ORB confirmations and score

The baseline 5m ORB close-crossing logic stays in `screener/indicators.py`. `screener/orb_quality.py` owns confirmation math and the separate retest detector; FYERS decoding stays in `screener/providers/fyers.py`.

- `AppConfig` in `screener/settings.py` stores score thresholds and factor weights. The GUI edits the main thresholds and the five weights in **Settings & learning**.
- The five weight keys are `time_normalized_rvol`, `vwap_position_slope`, `nifty_relative_strength`, `retest_volume`, and `level5_order_book`. Weights are normalized over available factors; unavailable live-only inputs are visible as N/A in the alert journal. At least two positive-weight factors must be available by default.
- The retest window is in completed 5m bars. A long retest touches the ORB high within the configured tolerance and closes above it while the previous close remained above. Short rules mirror that behavior at the ORB low. Retest volume is divided by breakout-candle volume.
- Add a factor by implementing a provider-neutral calculation in `OrbQualityEvaluator.evaluate`, adding its name to `FACTORS`, adding its default weight in `DEFAULT_ORB_QUALITY_WEIGHTS`, and displaying its input in the GUI if users should edit it there.
- Add a broker by normalizing its index updates to `Tick.session_open` and its five depth levels to `OrderBookSnapshot`; do not add broker-specific parsing to the evaluator.

All confirmation inputs must be timestamped at or before the completed 5m candle's close. Sector-relative strength is intentionally omitted until a stock-to-sector-index mapping exists.

For the exact 09:15–09:45 clock, all default values, factor equations, N/A handling, score filtering behavior, and retest edge cases, use [`docs/ORB_QUALITY.md`](ORB_QUALITY.md). For the checks run and the parts that still need an account/GUI/live-feed pass, use [`docs/VERIFICATION.md`](VERIFICATION.md).

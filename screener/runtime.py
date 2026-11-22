"""Live tick queue, minute-candle builder, incremental timeframes, and alert worker."""

from __future__ import annotations

import queue
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from typing import Any, Callable, Iterable

import pandas as pd

from screener.engine import ScreeningEngine
from screener.models import Candle, Tick
from screener.notifications import Notifier
from screener.providers.base import MarketDataProvider
from screener.storage import MarketRepository, SQLiteState
from screener.timeframes import IST, TIMEFRAMES, aggregate_minutes


class TimeframeCache:
    """Build history once and append only completed session-aligned bars while live."""

    def __init__(self, base_frames: dict[str, pd.DataFrame], symbols: Iterable[str] | None = None,
                 timeframes: Iterable[str] | None = None, workers: int = 1) -> None:
        self.frames: dict[str, dict[str, pd.DataFrame]] = {}
        chosen = set(symbols) if symbols is not None else set(base_frames)
        requested = set(timeframes) if timeframes is not None else set(TIMEFRAMES)
        requested.add("1m")
        unknown = requested - TIMEFRAMES.keys()
        if unknown:
            raise ValueError(f"Unsupported timeframes: {', '.join(sorted(unknown))}")
        def build_symbol(symbol: str) -> tuple[str, dict[str, pd.DataFrame]] | None:
            base = base_frames.get(symbol)
            if base is None or symbol.startswith("__"):
                return None
            return symbol, {tf: (base if tf == "1m" else aggregate_minutes(base, tf)) for tf in requested}

        symbols_to_build = list(chosen)
        if workers > 1 and len(symbols_to_build) > 1:
            with ThreadPoolExecutor(max_workers=min(workers, len(symbols_to_build)),
                                    thread_name_prefix="timeframe-build") as pool:
                for result in pool.map(build_symbol, symbols_to_build):
                    if result is not None:
                        self.frames[result[0]] = result[1]
        else:
            for symbol in symbols_to_build:
                result = build_symbol(symbol)
                if result is not None:
                    self.frames[result[0]] = result[1]

    @staticmethod
    def _append(frame: pd.DataFrame, stamp: pd.Timestamp, row: dict[str, Any]) -> pd.DataFrame:
        if stamp in frame.index:
            for name, value in row.items():
                frame.loc[stamp, name] = value
        else:
            frame.loc[stamp, list(row)] = list(row.values())
        return frame if frame.index.is_monotonic_increasing else frame.sort_index()

    def append_candle(self, candle: Candle, base: pd.DataFrame) -> set[str]:
        by_tf = self.frames.setdefault(candle.symbol, {tf: pd.DataFrame() for tf in TIMEFRAMES})
        updated = {"1m"}
        stamp = pd.Timestamp(candle.timestamp).tz_convert(IST)
        row = {"open": candle.open, "high": candle.high, "low": candle.low, "close": candle.close,
               "volume": candle.volume, "volume_complete": candle.volume_complete}
        by_tf["1m"] = self._append(by_tf["1m"], stamp, row)
        local = stamp.tz_convert(IST)
        session_start = pd.Timestamp(local.date()).tz_localize(IST) + pd.Timedelta(hours=9, minutes=15)
        offset = int((stamp - session_start).total_seconds() // 60)
        if not 0 <= offset < 375:
            return updated
        for timeframe, minutes in TIMEFRAMES.items():
            if timeframe == "1m" or timeframe not in by_tf:
                continue
            if minutes is None:
                if offset != 374:
                    continue
                bucket_start, expected = 0, 375
            else:
                bucket = offset // minutes
                bucket_start = bucket * minutes
                expected = min(minutes, 375 - bucket_start)
                if offset + 1 < bucket_start + expected:
                    continue
            start = session_start + pd.Timedelta(minutes=bucket_start)
            bucket_frame = base.loc[start:stamp]
            if len(bucket_frame) != expected:
                continue
            if expected > 1 and not ((bucket_frame.index[1:] - bucket_frame.index[:-1]) == pd.Timedelta(minutes=1)).all():
                continue
            bucket_row = {
                "open": float(bucket_frame.open.iloc[0]), "high": float(bucket_frame.high.max()),
                "low": float(bucket_frame.low.min()), "close": float(bucket_frame.close.iloc[-1]),
                "volume": int(bucket_frame.volume.sum()),
                "volume_complete": bool(bucket_frame.get("volume_complete", pd.Series(True, index=bucket_frame.index)).all()),
            }
            by_tf[timeframe] = self._append(by_tf[timeframe], start, bucket_row)
            updated.add(timeframe)
        return updated


class TickCandleBuilder:
    """Builds received quote updates into minute OHLCV; it never invents missing candles."""

    def __init__(self) -> None:
        self.current: dict[str, dict[str, Any]] = {}
        self.last_volume: dict[str, tuple[datetime.date, int]] = {}
        self.last_closed: dict[str, pd.Timestamp] = {}
        self.invalid_after_disconnect: set[str] = set()

    def seed_volume(self, symbol: str, session_date: date, cumulative_volume: int) -> None:
        """Seed the FYERS day-volume baseline from a complete history prefix."""
        self.last_volume[symbol] = (session_date, max(0, int(cumulative_volume)))

    def mark_discontinuity(self, symbols: Iterable[str]) -> None:
        self.invalid_after_disconnect.update(symbols)
        for symbol in symbols:
            if symbol in self.current:
                self.current[symbol]["volume_complete"] = False

    def add(self, tick: Tick) -> list[Candle]:
        stamp = pd.Timestamp(tick.timestamp)
        if stamp.tz is None:
            stamp = stamp.tz_localize(IST)
        else:
            stamp = stamp.tz_convert(IST)
        stamp = stamp.floor("min")
        local = stamp.to_pydatetime()
        if local.time() < time(9, 15) or local.time() >= time(15, 30):
            return []
        if tick.symbol in self.last_closed and stamp <= self.last_closed[tick.symbol]:
            return []
        state = self.current.get(tick.symbol)
        if state and stamp < state["timestamp"]:
            return []
        completed: list[Candle] = []
        if state and stamp > state["timestamp"]:
            completed.append(self._freeze(tick.symbol, state))
            self.last_closed[tick.symbol] = state["timestamp"]
            state = None
        if tick.cumulative_volume is not None:
            previous = self.last_volume.get(tick.symbol)
            if previous is None or previous[0] != local.date():
                delta, volume_complete = 0, False
            elif tick.cumulative_volume >= previous[1]:
                delta, volume_complete = tick.cumulative_volume - previous[1], state["volume_complete"] if state else True
            else:
                delta, volume_complete = 0, False
            self.last_volume[tick.symbol] = (local.date(), tick.cumulative_volume)
        else:
            delta = max(0, int(tick.last_quantity or 0))
            volume_complete = False
        if tick.symbol in self.invalid_after_disconnect:
            volume_complete = False
            self.invalid_after_disconnect.discard(tick.symbol)
        if state is None:
            state = {"timestamp": stamp, "open": tick.price, "high": tick.price, "low": tick.price,
                     "close": tick.price, "volume": delta, "volume_complete": volume_complete,
                     "source": tick.source}
            self.current[tick.symbol] = state
        else:
            state["high"] = max(state["high"], tick.price)
            state["low"] = min(state["low"], tick.price)
            state["close"] = tick.price
            state["volume"] += delta
            state["volume_complete"] = bool(state["volume_complete"] and volume_complete)
        return completed

    @staticmethod
    def _freeze(symbol: str, state: dict[str, Any], force_incomplete: bool = False) -> Candle:
        return Candle(symbol, state["timestamp"].to_pydatetime(), state["open"], state["high"], state["low"],
                      state["close"], int(state["volume"]), bool(state["volume_complete"] and not force_incomplete), state["source"])

    def close_due(self, now: datetime, force: bool = False) -> list[Candle]:
        now_stamp = pd.Timestamp(now)
        if now_stamp.tz is None:
            now_stamp = now_stamp.tz_localize(IST)
        else:
            now_stamp = now_stamp.tz_convert(IST)
        result = []
        for symbol, state in list(self.current.items()):
            if force or now_stamp >= state["timestamp"] + pd.Timedelta(minutes=1):
                result.append(self._freeze(symbol, state, force_incomplete=force))
                self.last_closed[symbol] = state["timestamp"]
                del self.current[symbol]
        return result


class LiveRuntime:
    def __init__(self, provider: MarketDataProvider, symbols: list[str], frames: dict[str, pd.DataFrame],
                 repository: MarketRepository, state: SQLiteState, engine: ScreeningEngine,
                 notifier: Notifier, ui_queue: queue.Queue) -> None:
        self.provider, self.symbols = provider, symbols
        self.frames = frames
        self.repository, self.state, self.engine = repository, state, engine
        self.notifier, self.ui_queue = notifier, ui_queue
        self._ticks: queue.Queue[Tick | None] = queue.Queue()
        self._thread: threading.Thread | None = None
        self._stopped = threading.Event()
        self._startup_ready = threading.Event()
        self._candle_queues: list[queue.Queue[Candle | None]] = []
        self._candle_threads: list[threading.Thread] = []
        self._notifications = ThreadPoolExecutor(max_workers=3, thread_name_prefix="notify")
        self._touched: set[str] = set()
        self._discontinuity = threading.Event()
        self._monitor_lock = threading.Lock()
        self._history_minutes: dict[str, set[pd.Timestamp]] = {}
        self._seeded_volumes: dict[str, tuple[date, int]] = {}
        self._monitor: dict[str, Any] = {
            "state": "stopped", "started_at": None, "equity_ticks": 0, "index_ticks": 0,
            "depth_updates": 0, "candles_1m": 0, "candles_5m": 0,
            "rule_evaluations": 0, "rule_matches": 0, "alerts": 0,
            "last_equity_tick": None, "last_index_tick": None, "last_error": "",
            "symbols": {symbol: {
                "ticks": 0, "last_tick_at": None, "ltp": None, "depth_updates": 0,
                "candle_1m_time": None, "candle_1m_close": None,
                "candle_5m_time": None, "candle_5m_close": None, "rules": {},
            } for symbol in symbols},
        }
        self._orb_quality_active = bool(engine.orb_quality and any(
            rule.get("enabled", True) and rule.get("indicator") == "orb_5m_close_breakout"
            for rule in engine.rules
        ))
        self._required_timeframes = {str(rule.get("timeframe", "1m"))
                                     for rule in engine.rules if rule.get("enabled", True)}
        self.cache = TimeframeCache(frames, symbols, self._required_timeframes, workers=8)

    def start(self, bootstrap: Callable[[], None] | None = None) -> None:
        index_symbols = self.engine.orb_quality.benchmark_symbols if self._orb_quality_active else []
        if len(self.symbols) + len(index_symbols) > self.provider.max_stream_symbols:
            raise ValueError(f"FYERS plan allows {self.provider.max_stream_symbols} subscriptions, selected "
                             f"{len(self.symbols)} equities plus {len(index_symbols)} benchmark symbols.")
        self._stopped.clear()
        with self._monitor_lock:
            self._monitor["state"] = "connecting"
            self._monitor["started_at"] = datetime.now(IST)
            self._monitor["last_error"] = ""
        worker_count = min(8, max(1, len(self.symbols)))
        self._candle_queues = [queue.Queue() for _ in range(worker_count)]
        self._candle_threads = [
            threading.Thread(target=self._candle_worker, args=(lane,), name=f"candle-lane-{index}", daemon=True)
            for index, lane in enumerate(self._candle_queues)
        ]
        for worker in self._candle_threads:
            worker.start()
        self._thread = threading.Thread(target=self._process, name="market-candle-worker", daemon=True)
        self._thread.start()
        try:
            self.provider.start_stream(
                self.symbols, self._on_tick, self._on_stream_error,
                index_symbols=index_symbols,
                on_index_tick=self._on_index_tick,
                on_depth=self._on_depth if self._orb_quality_active else None,
                on_status=self._on_stream_status,
            )
            if bootstrap is not None:
                try:
                    # The socket is already collecting ticks. The candle worker
                    # waits while history fills the opening range and discards
                    # buffered updates covered by that history.
                    bootstrap()
                except Exception as exc:
                    self.ui_queue.put(("log", f"Live history bootstrap failed: {exc}"))
        except Exception:
            self._on_stream_status("error")
            self._startup_ready.set()
            self._ticks.put(None)
            self._thread.join(timeout=3)
            raise
        finally:
            self._startup_ready.set()

    def seed_history(self, candles: list[Candle]) -> None:
        """Merge today's completed history before queued live ticks are processed."""
        if not candles:
            return
        by_symbol: dict[str, list[Candle]] = {}
        for candle in candles:
            stamp = pd.Timestamp(candle.timestamp)
            stamp = stamp.tz_localize(IST) if stamp.tz is None else stamp.tz_convert(IST)
            minute = stamp.floor("min")
            normalized = Candle(candle.symbol, minute.to_pydatetime(), candle.open, candle.high,
                                candle.low, candle.close, candle.volume, candle.volume_complete, candle.source)
            by_symbol.setdefault(candle.symbol, []).append(normalized)
        for symbol, group in by_symbol.items():
            by_stamp = {pd.Timestamp(c.timestamp): c for c in group}
            by_symbol[symbol] = [by_stamp[stamp] for stamp in sorted(by_stamp)]
        normalized_candles = [candle for group in by_symbol.values() for candle in group]
        self.repository.merge_candles(self.frames, normalized_candles)
        for symbol, group in by_symbol.items():
            stamps = sorted({pd.Timestamp(c.timestamp).tz_convert(IST) for c in group})
            if not stamps:
                continue
            cutoff = stamps[-1]
            self._history_minutes[symbol] = set(stamps)
            self._touched.add(symbol)
            session_open = pd.Timestamp(datetime.combine(cutoff.date(), time(9, 15))).tz_localize(IST)
            by_stamp = {pd.Timestamp(c.timestamp).tz_convert(IST): c for c in group}
            prefix_volume = 0
            next_stamp = session_open
            while next_stamp in by_stamp and by_stamp[next_stamp].volume_complete:
                prefix_volume += by_stamp[next_stamp].volume
                next_stamp += pd.Timedelta(minutes=1)
            if next_stamp > session_open:
                self._seeded_volumes[symbol] = (cutoff.date(), prefix_volume)
        self.cache = TimeframeCache(self.frames, self.symbols, self._required_timeframes, workers=8)

    def _on_tick(self, tick: Tick) -> None:
        with self._monitor_lock:
            self._monitor["equity_ticks"] += 1
            self._monitor["last_equity_tick"] = tick.timestamp
            item = self._monitor["symbols"].setdefault(tick.symbol, {
                "ticks": 0, "last_tick_at": None, "ltp": None, "depth_updates": 0,
                "candle_1m_time": None, "candle_1m_close": None,
                "candle_5m_time": None, "candle_5m_close": None, "rules": {},
            })
            item["ticks"] += 1
            item["last_tick_at"] = tick.timestamp
            item["ltp"] = tick.price
        self._ticks.put(tick)

    def _on_stream_status(self, status: str) -> None:
        with self._monitor_lock:
            self._monitor["state"] = status
            if status == "connected":
                self._monitor["last_error"] = ""

    def _on_depth(self, snapshot) -> None:
        if self.engine.orb_quality:
            self.engine.orb_quality.add_depth(snapshot)
        with self._monitor_lock:
            self._monitor["depth_updates"] += 1
            item = self._monitor["symbols"].setdefault(snapshot.symbol, {
                "ticks": 0, "last_tick_at": None, "ltp": None, "depth_updates": 0,
                "candle_1m_time": None, "candle_1m_close": None,
                "candle_5m_time": None, "candle_5m_close": None, "rules": {},
            })
            item["depth_updates"] += 1

    def _process(self) -> None:
        self._startup_ready.wait()
        builder = TickCandleBuilder()
        for symbol, (session_date, cumulative_volume) in self._seeded_volumes.items():
            builder.seed_volume(symbol, session_date, cumulative_volume)
        try:
            while True:
                try:
                    tick = self._ticks.get(timeout=0.25)
                except queue.Empty:
                    tick = ...
                if self._discontinuity.is_set():
                    builder.mark_discontinuity(self.symbols)
                    self._discontinuity.clear()
                if tick is None:
                    break
                if tick is not ...:
                    try:
                        history_minutes = self._history_minutes.get(tick.symbol)
                        if history_minutes:
                            stamp = pd.Timestamp(tick.timestamp)
                            stamp = stamp.tz_localize(IST) if stamp.tz is None else stamp.tz_convert(IST)
                            if stamp.floor("min") in history_minutes:
                                if tick.cumulative_volume is not None:
                                    builder.seed_volume(tick.symbol, stamp.date(), tick.cumulative_volume)
                                continue
                        for candle in builder.add(tick):
                            self._enqueue_candle(candle)
                    except Exception as exc:
                        self.ui_queue.put(("log", f"Candle processing error: {exc}"))
                for candle in builder.close_due(datetime.now().astimezone()):
                    self._enqueue_candle(candle)
        except Exception as exc:
            self.ui_queue.put(("log", f"Market candle worker error: {exc}"))
        finally:
            for candle in builder.close_due(datetime.now().astimezone(), force=True):
                self._enqueue_candle(candle)
            for lane in self._candle_queues:
                lane.put(None)
            for worker in self._candle_threads:
                worker.join()
            self._stopped.set()

    def _enqueue_candle(self, candle: Candle) -> None:
        if not self._candle_queues:
            self._finish(candle)
            return
        lane_index = hash(candle.symbol) % len(self._candle_queues)
        self._candle_queues[lane_index].put(candle)

    def _candle_worker(self, lane: queue.Queue[Candle | None]) -> None:
        while True:
            candle = lane.get()
            if candle is None:
                return
            try:
                self._finish(candle)
            except Exception as exc:
                self.ui_queue.put(("log", f"Candle calculation failed for {candle.symbol}: {exc}"))

    def _on_stream_error(self, error: str) -> None:
        self._discontinuity.set()
        with self._monitor_lock:
            self._monitor["state"] = "error"
            self._monitor["last_error"] = error
        self.ui_queue.put(("log", error))

    def _on_index_tick(self, tick: Tick) -> None:
        if self._orb_quality_active and self.engine.orb_quality:
            self.engine.orb_quality.add_benchmark_tick(tick)
        with self._monitor_lock:
            self._monitor["index_ticks"] += 1
            self._monitor["last_index_tick"] = tick.timestamp

    def _finish(self, candle: Candle) -> None:
        self.state.save_live_candle(candle)
        base = self.frames.get(candle.symbol)
        if base is None:
            base = pd.DataFrame(columns=["open", "high", "low", "close", "volume", "volume_complete"],
                                index=pd.DatetimeIndex([], tz=IST, name="timestamp"))
            self.frames[candle.symbol] = base
        stamp = pd.Timestamp(candle.timestamp).tz_convert(IST)
        row = {"open": candle.open, "high": candle.high, "low": candle.low, "close": candle.close,
               "volume": candle.volume, "volume_complete": candle.volume_complete}
        base.loc[stamp, list(row)] = list(row.values())
        # Startup history can be followed by a buffered tick that fills a
        # missing earlier minute. Keep the canonical frame sorted before
        # slicing it to build a higher-timeframe bucket.
        if not base.index.is_monotonic_increasing:
            base = base.sort_index()
        self.frames[candle.symbol] = base
        self._touched.add(candle.symbol)
        updated_timeframes = self.cache.append_candle(candle, base)
        matched = self.engine.evaluate_latest(candle.symbol, self.cache.frames[candle.symbol],
            evaluation_time=candle.timestamp + timedelta(minutes=1), updated_timeframes=updated_timeframes)
        diagnostics = self.engine.diagnostics_snapshot(candle.symbol, updated_timeframes)
        current_rules = [row for timeframe in updated_timeframes
                         for row in diagnostics.get(timeframe, {}).get("rules", [])]
        with self._monitor_lock:
            self._monitor["candles_1m"] += 1
            symbol_monitor = self._monitor["symbols"].setdefault(candle.symbol, {
                "ticks": 0, "last_tick_at": None, "ltp": None, "depth_updates": 0,
                "candle_1m_time": None, "candle_1m_close": None,
                "candle_5m_time": None, "candle_5m_close": None, "rules": {},
            })
            symbol_monitor["candle_1m_time"] = candle.timestamp + timedelta(minutes=1)
            symbol_monitor["candle_1m_close"] = candle.close
            if "5m" in updated_timeframes:
                five_minute = self.cache.frames[candle.symbol]["5m"].iloc[-1]
                five_minute_start = self.cache.frames[candle.symbol]["5m"].index[-1].to_pydatetime()
                self._monitor["candles_5m"] += 1
                symbol_monitor["candle_5m_time"] = five_minute_start + timedelta(minutes=5)
                symbol_monitor["candle_5m_close"] = float(five_minute.close)
            self._monitor["rule_evaluations"] += len(current_rules)
            self._monitor["rule_matches"] += sum(
                bool(row.get("passed")) and row.get("quality_passed", True) for row in current_rules
            )
            symbol_monitor["rules"].update(diagnostics)
        self.ui_queue.put(("candle", candle))
        for event in matched:
            with self._monitor_lock:
                self._monitor["alerts"] += 1
            self.ui_queue.put(("alert", event))
            self._notifications.submit(self._send_notification, event)

    def monitor_snapshot(self) -> dict[str, Any]:
        """Return a small thread-safe snapshot for the UI; no per-tick UI events are queued."""
        with self._monitor_lock:
            snapshot = {key: value for key, value in self._monitor.items() if key != "symbols"}
            snapshot["symbols"] = {
                symbol: {**item, "rules": {
                    timeframe: {**result, "rules": [dict(row) for row in result.get("rules", [])]}
                    for timeframe, result in item.get("rules", {}).items()
                }} for symbol, item in self._monitor["symbols"].items()
            }
        snapshot["tick_queue_depth"] = self._ticks.qsize()
        return snapshot

    def _send_notification(self, event) -> None:
        for error in self.notifier.send(event):
            self.ui_queue.put(("log", error))

    def stop(self) -> None:
        self._on_stream_status("stopping")
        try:
            self.provider.stop_stream()
        finally:
            self._ticks.put(None)
            if self._thread:
                # The market worker drains every symbol lane before returning;
                # wait for that drain before checkpointing shared candle frames.
                self._thread.join()
            self._notifications.shutdown(wait=False, cancel_futures=False)
            if self._touched:
                self.repository.write_frames({symbol: self.frames[symbol] for symbol in self._touched})
                self.state.mark_checkpointed(self.state.uncheckpointed_live_candles())
            self._on_stream_status("stopped")

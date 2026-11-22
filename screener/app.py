"""Tkinter desktop interface; slow I/O and market calculations run in workers."""

from __future__ import annotations

import json
import math
import os
import queue
import threading
import urllib.request
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time, timedelta
from pathlib import Path
from tkinter import filedialog, messagebox, simpledialog, ttk
from typing import Any
import tkinter as tk

import pandas as pd

from screener.data_loader import load_parquet_folder
from screener.credentials import get_fyers_secret, save_fyers_secret
from screener.engine import ScreeningEngine
from screener.gaps import GapAuditor
from screener.indicators import INDICATORS
from screener.models import AlertEvent, Candle, Gap
from screener.notifications import Notifier
from screener.orb_quality import OrbQualityEvaluator
from screener.providers.fyers import FyersProvider
from screener.runtime import LiveRuntime, TimeframeCache
from screener.settings import AppConfig
from screener.storage import MarketRepository, SQLiteState, _merge_frames
from screener.timeframes import IST, TIMEFRAMES


def _as_path(root: Path, value: str) -> Path:
    path = Path(value).expanduser()
    return path if path.is_absolute() else root / path


class ScreenerApp:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("NSE Market Screener · Python prototype")
        self.root.geometry("1180x820")
        self.root.minsize(980, 680)
        self.project_root = Path(__file__).resolve().parent.parent
        self.config_path = self.project_root / "config.json"
        self.config = AppConfig.load(self.config_path)
        self.fyers_client_id_var = tk.StringVar(value=self.config.fyers_client_id)
        self.fyers_secret_var = tk.StringVar(value="")
        self.fyers_redirect_var = tk.StringVar(value=self.config.fyers_redirect_uri)
        self.telegram_token_var = tk.StringVar(value="")
        self.telegram_chat_id_var = tk.StringVar(value=self.config.telegram_chat_id)
        self.discord_webhook_var = tk.StringVar(value="")
        self.app_data = _as_path(self.project_root, self.config.app_data_dir)
        self.repository = MarketRepository(self.app_data / "market")
        self.state = SQLiteState(self.app_data / "state.sqlite3")
        self.auditor = GapAuditor(self.state, self.repository)
        self.ui_queue: queue.Queue = queue.Queue()
        self.frames: dict[str, pd.DataFrame] = {}
        self.symbols: list[str] = []
        self.provider: FyersProvider | None = None
        self.runtime: LiveRuntime | None = None
        self._live_monitor_snapshot: dict[str, Any] | None = None
        self.authenticated = False
        self._closing = False
        self._runtime_starting = False
        self._worker_threads: list[threading.Thread] = []
        self._scan_notifications = ThreadPoolExecutor(max_workers=4, thread_name_prefix="scan-notify")
        self._auto_eod_date: str = ""
        self._eod_completed: set[str] = set()
        self._eod_attempted: set[str] = set()
        self._eod_in_progress = False
        self._auto_stream_date: str = ""
        self._auto_stream_paused = False
        self._toast_window: tk.Toplevel | None = None
        self._build_ui()
        self._refresh_alerts()
        self._refresh_gaps()
        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self.root.after(200, self._drain_queue)
        self.root.after(1000, self._refresh_live_monitor)
        self.root.after(30_000, self._check_market_open)
        self.root.after(30_000, self._check_automatic_eod)
        if self.config.fyers_credentials_present:
            self.root.after(350, self.connect_fyers)
        else:
            self._log("Enter your FYERS app values in Settings & learning to connect. Local Parquet mode is available now.")

    def _build_ui(self) -> None:
        style = ttk.Style(self.root)
        if "vista" in style.theme_names():
            style.theme_use("vista")
        header = ttk.Frame(self.root, padding=(14, 10))
        header.pack(fill="x")
        ttk.Label(header, text="Market Screener", font=("Segoe UI", 17, "bold")).pack(side="left")
        self.status_var = tk.StringVar(value="Not connected · local data can be loaded")
        ttk.Label(header, textvariable=self.status_var).pack(side="right")

        toolbar = ttk.Frame(self.root, padding=(12, 0, 12, 8))
        toolbar.pack(fill="x")
        self.connect_button = ttk.Button(toolbar, text="Connect FYERS", command=self.connect_fyers)
        self.connect_button.pack(side="left", padx=(0, 6))
        ttk.Button(toolbar, text="Load / refresh data", command=self.load_data).pack(side="left", padx=6)
        self.start_button = ttk.Button(toolbar, text="Start live", command=self.start_live, state="disabled")
        self.start_button.pack(side="left", padx=6)
        self.stop_button = ttk.Button(toolbar, text="Stop live", command=self.stop_live, state="disabled")
        self.stop_button.pack(side="left", padx=6)
        self.scan_button = ttk.Button(toolbar, text="Scan now", command=self.scan_now)
        self.scan_button.pack(side="left", padx=6)
        ttk.Button(toolbar, text="Reconcile today's candles", command=self.reconcile_today).pack(side="left", padx=6)

        self.notebook = ttk.Notebook(self.root)
        self.notebook.pack(fill="both", expand=True, padx=12, pady=(0, 10))
        self.dashboard_tab = ttk.Frame(self.notebook, padding=10)
        self.live_tab = ttk.Frame(self.notebook, padding=10)
        self.rules_tab = ttk.Frame(self.notebook, padding=10)
        self.alerts_tab = ttk.Frame(self.notebook, padding=10)
        self.quality_tab = ttk.Frame(self.notebook, padding=10)
        self.settings_tab = ttk.Frame(self.notebook, padding=10)
        self.notifications_tab = ttk.Frame(self.notebook, padding=10)
        self.notebook.add(self.dashboard_tab, text="Dashboard")
        self.notebook.add(self.live_tab, text="Live Feed")
        self.notebook.add(self.rules_tab, text="Rules & indicators")
        self.notebook.add(self.alerts_tab, text="Alert journal")
        self.notebook.add(self.quality_tab, text="Data quality")
        self.notebook.add(self.settings_tab, text="Settings & learning")
        self.notebook.add(self.notifications_tab, text="Notifications")
        self._build_dashboard()
        self._build_live_monitor()
        self._build_rules()
        self._build_alerts()
        self._build_quality()
        self._build_settings()
        self._build_notifications()

        log_frame = ttk.LabelFrame(self.root, text="Activity", padding=(8, 4))
        log_frame.pack(fill="x", padx=12, pady=(0, 10))
        self.log_text = tk.Text(log_frame, height=5, wrap="word", state="disabled", font=("Consolas", 9))
        scroll = ttk.Scrollbar(log_frame, orient="vertical", command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=scroll.set)
        self.log_text.pack(side="left", fill="both", expand=True)
        scroll.pack(side="right", fill="y")

    def _build_dashboard(self) -> None:
        tab = self.dashboard_tab
        ttk.Label(tab, text="Choose the stocks the live socket should follow. Ctrl-click or Shift-click to select several.").pack(anchor="w")
        top = ttk.Frame(tab)
        top.pack(fill="x", pady=(8, 6))
        ttk.Button(top, text="Select first 20", command=self._select_first_20).pack(side="left")
        ttk.Button(top, text="Select all", command=self._select_all).pack(side="left", padx=6)
        ttk.Button(top, text="Clear", command=lambda: self.symbol_list.selection_clear(0, "end")).pack(side="left")
        self.symbol_count_var = tk.StringVar(value="0 loaded · 0 selected")
        ttk.Label(top, textvariable=self.symbol_count_var).pack(side="right")
        body = ttk.Panedwindow(tab, orient="horizontal")
        body.pack(fill="both", expand=True)
        left = ttk.Frame(body, padding=(0, 0, 8, 0))
        right = ttk.Frame(body)
        body.add(left, weight=1)
        body.add(right, weight=3)
        self.symbol_list = tk.Listbox(left, selectmode="extended", exportselection=False, height=25)
        symbol_scroll = ttk.Scrollbar(left, orient="vertical", command=self.symbol_list.yview)
        self.symbol_list.configure(yscrollcommand=symbol_scroll.set)
        self.symbol_list.pack(side="left", fill="both", expand=True)
        symbol_scroll.pack(side="right", fill="y")
        self.symbol_list.bind("<<ListboxSelect>>", lambda _event: self._update_symbol_count())
        ttk.Label(right, text="Latest loaded candles and screen status").pack(anchor="w", pady=(0, 6))
        self.dashboard_tree = self._tree(right, ("symbol", "time", "close", "volume", "status"),
                                         ("Symbol", "Last candle (IST)", "Close", "Volume", "Status"), height=25)
        self.last_alert_var = tk.StringVar(value="No alerts yet")
        ttk.Label(tab, textvariable=self.last_alert_var, font=("Segoe UI", 10, "bold")).pack(anchor="w", pady=(8, 0))

    def _build_live_monitor(self) -> None:
        ttk.Label(self.live_tab,
                  text="Socket health and quote activity are separate: connected means subscribed; tick age shows whether quotes arrive. Candles are built for enabled rule timeframes, so enable a 5m rule to populate the 5m columns.",
                  wraplength=1100).pack(anchor="w", pady=(0, 6))
        self.live_summary_var = tk.StringVar(value="Live has not been started.")
        ttk.Label(self.live_tab, textvariable=self.live_summary_var, font=("Segoe UI", 10, "bold"),
                  wraplength=1100).pack(anchor="w", pady=(0, 4))
        self.live_error_var = tk.StringVar(value="")
        ttk.Label(self.live_tab, textvariable=self.live_error_var, foreground="#a12622",
                  wraplength=1100).pack(anchor="w", pady=(0, 6))
        self.live_tree = self._tree(self.live_tab,
            ("symbol", "tick_age", "tick_time", "ltp", "one_close", "one_end", "five_close", "five_end", "ticks", "depth"),
            ("Symbol", "Tick age", "Last quote (IST)", "LTP", "1m close", "1m complete (IST)",
             "5m close", "5m complete (IST)", "Tick count", "Depth updates"), height=12)
        for key, width in (("symbol", 155), ("tick_age", 88), ("tick_time", 150), ("ltp", 90),
                           ("one_close", 90), ("one_end", 150), ("five_close", 90),
                           ("five_end", 150), ("ticks", 95), ("depth", 100)):
            self.live_tree.column(key, width=width, stretch=False)
        self.live_tree.bind("<<TreeviewSelect>>", self._show_live_rule_details)
        ttk.Label(self.live_tab, text="Latest completed-candle indicator and condition readings for the selected symbol").pack(anchor="w", pady=(8, 4))
        self.live_rule_tree = self._tree(self.live_tab,
            ("timeframe", "evaluated", "rule", "indicator", "value", "condition", "quality", "status"),
            ("TF", "Evaluated (IST)", "Rule", "Indicator", "Latest value", "Condition", "Quality", "Status"), height=8)
        for key, width in (("timeframe", 55), ("evaluated", 145), ("rule", 190), ("indicator", 160),
                           ("value", 110), ("condition", 110), ("quality", 100), ("status", 220)):
            self.live_rule_tree.column(key, width=width, stretch=False)

    @staticmethod
    def _live_time(value: Any) -> str:
        if value is None:
            return "—"
        try:
            stamp = pd.Timestamp(value)
            stamp = stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
            return stamp.strftime("%Y-%m-%d %H:%M:%S")
        except (TypeError, ValueError):
            return str(value)

    @staticmethod
    def _live_value(value: Any) -> str:
        if value is None:
            return "—"
        if isinstance(value, float):
            return f"{value:.4g}"
        return str(value)

    def _refresh_live_monitor(self) -> None:
        if self._closing:
            return
        if self.runtime is not None:
            self._live_monitor_snapshot = self.runtime.monitor_snapshot()
        snapshot = self._live_monitor_snapshot or {
            "state": "stopped", "equity_ticks": 0, "index_ticks": 0, "depth_updates": 0,
            "candles_1m": 0, "candles_5m": 0, "rule_evaluations": 0, "rule_matches": 0,
            "alerts": 0, "tick_queue_depth": 0, "last_error": "", "symbols": {},
        }
        symbols = snapshot.get("symbols", {})
        ticked = sum(1 for item in symbols.values() if item.get("ticks", 0))
        self.live_summary_var.set(
            f"Socket: {snapshot.get('state', 'unknown')} · Quotes: {snapshot.get('equity_ticks', 0)}"
            f" ({ticked}/{len(symbols)} symbols) · 1m candles: {snapshot.get('candles_1m', 0)}"
            f" · 5m bars: {snapshot.get('candles_5m', 0)} · Rule checks: {snapshot.get('rule_evaluations', 0)}"
            f" · Conditions passed: {snapshot.get('rule_matches', 0)} · Alerts: {snapshot.get('alerts', 0)}"
            f" · Index ticks: {snapshot.get('index_ticks', 0)} · Depth: {snapshot.get('depth_updates', 0)}"
            f" · Tick queue: {snapshot.get('tick_queue_depth', 0)}"
        )
        self.live_error_var.set(snapshot.get("last_error", ""))
        now = datetime.now(IST)
        for symbol, item in symbols.items():
            tick_stamp = item.get("last_tick_at")
            if tick_stamp is None:
                age_text = "NO TICKS"
            else:
                try:
                    stamp = pd.Timestamp(tick_stamp)
                    stamp = stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
                    age = max(0.0, (pd.Timestamp(now) - stamp).total_seconds())
                    age_text = f"STALE {age:.0f}s" if age > 15 else f"{age:.1f}s"
                except (TypeError, ValueError):
                    age_text = "unknown"
            values = (symbol, age_text, self._live_time(tick_stamp), self._live_value(item.get("ltp")),
                      self._live_value(item.get("candle_1m_close")), self._live_time(item.get("candle_1m_time")),
                      self._live_value(item.get("candle_5m_close")), self._live_time(item.get("candle_5m_time")),
                      item.get("ticks", 0), item.get("depth_updates", 0))
            if self.live_tree.exists(symbol):
                self.live_tree.item(symbol, values=values)
            else:
                self.live_tree.insert("", "end", iid=symbol, values=values)
        for symbol in self.live_tree.get_children():
            if symbol not in symbols:
                self.live_tree.delete(symbol)
        self._show_live_rule_details()
        self.root.after(1000, self._refresh_live_monitor)

    def _show_live_rule_details(self, _event=None) -> None:
        selection = self.live_tree.selection()
        symbol = selection[0] if selection else None
        snapshot = self._live_monitor_snapshot or {}
        item = snapshot.get("symbols", {}).get(symbol, {}) if symbol else {}
        self.live_rule_tree.delete(*self.live_rule_tree.get_children())
        rules_by_tf = item.get("rules", {})
        for timeframe in sorted(rules_by_tf):
            result = rules_by_tf[timeframe]
            evaluated = self._live_time(result.get("evaluated_at"))
            for index, rule in enumerate(result.get("rules", [])):
                value = self._live_value(rule.get("value"))
                condition = f"{rule.get('operator')} {self._live_value(rule.get('threshold'))}"
                quality = "—"
                if rule.get("quality_score") is not None:
                    quality = f"{rule['quality_score']:.1f} {'pass' if rule.get('quality_passed') else 'reject'}"
                status = rule.get("status", "ready")
                if rule.get("passed") and rule.get("quality_passed") is False:
                    status = "condition passed; quality filter rejected"
                iid = f"{timeframe}-{index}"
                self.live_rule_tree.insert("", "end", iid=iid, values=(timeframe, evaluated,
                    rule.get("name", ""), rule.get("indicator", ""), value, condition, quality, status))
        if symbol and not self.live_rule_tree.get_children():
            self.live_rule_tree.insert("", "end", values=("—", "—", "No completed rule evaluation yet", "—", "—", "—", "—", "Waiting for a completed candle"))

    def _build_rules(self) -> None:
        tab = self.rules_tab
        ttk.Label(tab, text="Each enabled rule is evaluated independently. Alerts group every rule that matched the same symbol, timeframe, and candle.").pack(anchor="w")
        self.rules_tree = self._tree(tab, ("enabled", "name", "indicator", "timeframe", "operator", "threshold", "parameters"),
            ("On", "Rule", "Indicator", "Timeframe", "Compare", "Value", "Parameters"), height=20)
        controls = ttk.Frame(tab)
        controls.pack(fill="x", pady=8)
        ttk.Button(controls, text="Add rule", command=self._add_rule).pack(side="left")
        ttk.Button(controls, text="Edit selected", command=self._edit_rule).pack(side="left", padx=6)
        ttk.Button(controls, text="Delete selected", command=self._delete_rule).pack(side="left", padx=6)
        ttk.Button(controls, text="Save rules", command=self._save_rules).pack(side="left", padx=6)
        ttk.Label(tab, text="Available indicator keys: " + ", ".join(INDICATORS), wraplength=1000).pack(anchor="w", pady=4)
        ttk.Label(tab, text="For orb_5m_close_breakout, use timeframe 5m and parameters {\"range_minutes\": 15} or {\"range_minutes\": 30}. Its value is +1 for an upside close break and -1 for a downside close break.", wraplength=1000).pack(anchor="w")
        self._refresh_rules()

    def _build_alerts(self) -> None:
        self.alerts_tree = self._tree(self.alerts_tab, ("created", "symbol", "timeframe", "candle", "quality", "rules", "values"),
            ("Recorded (IST)", "Symbol", "TF", "Candle", "ORB score", "Matched rules", "Values"), height=24)
        self.alerts_tree.heading("quality", text="ORB score ↓", command=self._sort_alerts_by_quality)
        self.alerts_tree.column("quality", width=85, anchor="center")
        self.alerts_tree.column("values", width=420)
        ttk.Button(self.alerts_tab, text="Refresh journal", command=self._refresh_alerts).pack(anchor="w", pady=6)

    def _build_quality(self) -> None:
        ttk.Label(self.quality_tab, text="Weekdays with no candles are candidates for a gap or holiday. Empty broker responses are never silently treated as confirmed holidays.").pack(anchor="w", pady=(0, 8))
        self.gaps_tree = self._tree(self.quality_tab, ("symbol", "date", "status", "reason"),
            ("Symbol", "Session date", "Status", "Reason"), height=22)
        controls = ttk.Frame(self.quality_tab)
        controls.pack(fill="x", pady=8)
        ttk.Button(controls, text="Confirm selected holiday", command=self._confirm_holiday).pack(side="left")
        self.retry_repair_button = ttk.Button(controls,
            text=f"Retry next batch (up to {self.config.max_repair_requests_per_startup})",
            command=self._retry_repairs)
        self.retry_repair_button.pack(side="left", padx=6)
        ttk.Button(controls, text="Refresh view", command=self._refresh_gaps).pack(side="left", padx=6)

    def _build_settings(self) -> None:
        tab = self.settings_tab
        tab.columnconfigure(1, weight=1)
        ttk.Label(tab, text="Local 1m Parquet folder").grid(row=0, column=0, sticky="w", pady=5)
        self.data_path_var = tk.StringVar(value=self.config.data_dir)
        ttk.Entry(tab, textvariable=self.data_path_var).grid(row=0, column=1, sticky="ew", padx=8)
        ttk.Button(tab, text="Browse…", command=self._browse_data).grid(row=0, column=2)
        ttk.Label(tab, text="Dataset start floor").grid(row=1, column=0, sticky="w", pady=5)
        self.start_date_var = tk.StringVar(value=self.config.dataset_start)
        ttk.Entry(tab, textvariable=self.start_date_var, width=16).grid(row=1, column=1, sticky="w", padx=8)
        ttk.Label(tab, text="Rolling lookback (days)").grid(row=2, column=0, sticky="w", pady=5)
        self.lookback_var = tk.StringVar(value=str(self.config.lookback_days))
        ttk.Entry(tab, textvariable=self.lookback_var, width=12).grid(row=2, column=1, sticky="w", padx=8)
        ttk.Label(tab, text="FYERS Data Socket plan").grid(row=3, column=0, sticky="w", pady=5)
        self.plan_var = tk.StringVar(value=self.config.socket_plan)
        ttk.Combobox(tab, textvariable=self.plan_var, values=("standard", "prime"), state="readonly", width=14).grid(row=3, column=1, sticky="w", padx=8)
        self.repair_var = tk.BooleanVar(value=self.config.repair_missing_days)
        self.repair_batch_var = tk.StringVar(value=str(self.config.max_repair_requests_per_startup))
        self.repair_rate_var = tk.StringVar(value=str(self.config.max_repair_requests_per_minute))
        ttk.Checkbutton(tab, text="Repair a small batch of missing sessions after load (rate-limited)", variable=self.repair_var).grid(row=4, column=1, sticky="w", padx=8, pady=5)
        ttk.Label(tab, text="Repair requests per batch").grid(row=5, column=0, sticky="w", pady=5)
        ttk.Entry(tab, textvariable=self.repair_batch_var, width=10).grid(row=5, column=1, sticky="w", padx=8)
        ttk.Label(tab, text="FYERS Data API requests/min").grid(row=5, column=2, sticky="w", padx=(12, 0))
        ttk.Entry(tab, textvariable=self.repair_rate_var, width=10).grid(row=5, column=3, sticky="w", padx=8)
        ttk.Label(tab, text="Current documented caps: Standard 50/min; Prime 500/min and 10/sec.",
                  wraplength=900).grid(row=6, column=0, columnspan=4, sticky="w", padx=8, pady=(0, 4))
        quality = ttk.LabelFrame(tab, text="ORB quality score and confirmations", padding=8)
        quality.grid(row=7, column=0, columnspan=4, sticky="ew", pady=(6, 2))
        quality.columnconfigure(1, weight=1)
        quality.columnconfigure(3, weight=1)
        quality_defaults = {
            "minimum score": str(self.config.orb_quality_min_score),
            "minimum time-slot RVOL": str(self.config.orb_quality_min_rvol),
            "retest window (5m bars)": str(self.config.orb_quality_retest_max_bars),
            "retest/breakout volume max": str(self.config.orb_quality_retest_volume_ratio),
            "L5 imbalance threshold": str(self.config.orb_quality_book_imbalance),
            "L5 maximum spread (bps)": str(self.config.orb_quality_book_max_spread_bps),
        }
        self.orb_quality_vars = {name: tk.StringVar(value=value) for name, value in quality_defaults.items()}
        for index, (name, variable) in enumerate(self.orb_quality_vars.items()):
            row, col = divmod(index, 2)
            col *= 2
            ttk.Label(quality, text=name).grid(row=row, column=col, sticky="w", pady=3)
            ttk.Entry(quality, textvariable=variable, width=12).grid(row=row, column=col + 1, sticky="w", padx=8)
        ttk.Label(quality, text="Factor weights (JSON)").grid(row=3, column=0, sticky="w", pady=3)
        self.orb_weights_var = tk.StringVar(value=json.dumps(self.config.orb_quality_weights, separators=(",", ":")))
        ttk.Entry(quality, textvariable=self.orb_weights_var, width=96).grid(row=3, column=1, columnspan=3, sticky="ew", padx=8)
        ttk.Label(quality, text="Weights: time_normalized_rvol, vwap_position_slope, nifty_relative_strength, retest_volume, level5_order_book. Sector mapping is deferred.",
                  wraplength=1000).grid(row=4, column=0, columnspan=4, sticky="w", padx=2, pady=(2, 0))
        ttk.Button(tab, text="Save settings", command=self._save_settings).grid(row=8, column=1, sticky="w", padx=8, pady=8)
        credentials = ttk.LabelFrame(tab, text="FYERS app login", padding=8)
        credentials.grid(row=9, column=0, columnspan=4, sticky="ew", pady=(8, 4))
        credentials.columnconfigure(1, weight=1)
        ttk.Label(credentials, text="Client ID").grid(row=0, column=0, sticky="w", pady=3)
        ttk.Entry(credentials, textvariable=self.fyers_client_id_var).grid(row=0, column=1, sticky="ew", padx=8, pady=3)
        ttk.Label(credentials, text="App secret").grid(row=1, column=0, sticky="w", pady=3)
        ttk.Entry(credentials, textvariable=self.fyers_secret_var, show="*").grid(row=1, column=1, sticky="ew", padx=8, pady=3)
        ttk.Label(credentials, text="Redirect URL").grid(row=2, column=0, sticky="w", pady=3)
        ttk.Entry(credentials, textvariable=self.fyers_redirect_var).grid(row=2, column=1, sticky="ew", padx=8, pady=3)
        ttk.Button(credentials, text="Save securely and connect", command=self.connect_fyers).grid(row=3, column=1, sticky="w", padx=8, pady=(7, 3))
        try:
            secret_is_stored = bool(get_fyers_secret())
        except Exception:
            secret_is_stored = False
        if secret_is_stored and self.config.fyers_client_id and self.config.fyers_redirect_uri:
            credential_status = "Client ID and Redirect URL are in config.json; the App secret is in Windows Credential Manager."
        elif secret_is_stored:
            credential_status = "The App secret is stored securely. Enter the Client ID and registered Redirect URL to connect."
        else:
            credential_status = "Enter the FYERS app values here. The App secret is stored in Windows Credential Manager, not config.json."
        ttk.Label(credentials, text=credential_status, wraplength=900).grid(row=4, column=0, columnspan=2, sticky="w", pady=(4, 0))
        ttk.Label(tab, text="Set up Telegram or Discord in the Notifications tab.", wraplength=900).grid(row=10, column=0, columnspan=4, sticky="w", pady=(8, 12))
        about = (
            "How the pieces fit together\n"
            "1. FYERS OAuth verifies the account. The provider turns FYERS replies into common candles/ticks.\n"
            "2. Parquet is loaded into per-symbol one-minute frames. SQLite keeps crash-safe live candles and the alert journal.\n"
            "3. Completed 1m bars feed session-aligned 2m–1d aggregations. Indicators read those bars; rules compare values.\n"
            "4. One alert groups all rule names that matched a symbol/timeframe/candle, then saves before notifying.\n\n"
            "Read docs/ARCHITECTURE.md, docs/DATA_FORMAT.md, and docs/ADD_FEATURE.md to change providers, columns, indicators, or rules.\n"
            "The app only screens and alerts; it does not send orders."
        )
        ttk.Label(tab, text=about, justify="left", wraplength=1000).grid(row=11, column=0, columnspan=4, sticky="w", pady=10)

    def _build_notifications(self) -> None:
        tab = self.notifications_tab
        tab.columnconfigure(1, weight=1)
        ttk.Label(tab, text="Configure either service or both. Alerts are saved to the journal before delivery.",
                  wraplength=1000).grid(row=0, column=0, columnspan=2, sticky="w", pady=(0, 10))
        ttk.Label(tab, text="Telegram bot token").grid(row=1, column=0, sticky="w", pady=4)
        ttk.Entry(tab, textvariable=self.telegram_token_var, show="*").grid(row=1, column=1, sticky="ew", padx=8, pady=4)
        ttk.Label(tab, text="Telegram chat ID").grid(row=2, column=0, sticky="w", pady=4)
        ttk.Entry(tab, textvariable=self.telegram_chat_id_var).grid(row=2, column=1, sticky="ew", padx=8, pady=4)
        ttk.Button(tab, text="Find chat ID", command=self._find_telegram_chat_id).grid(row=2, column=2, sticky="w", padx=4, pady=4)
        ttk.Label(tab, text="Discord webhook URL").grid(row=3, column=0, sticky="w", pady=4)
        ttk.Entry(tab, textvariable=self.discord_webhook_var, show="*").grid(row=3, column=1, sticky="ew", padx=8, pady=4)
        ttk.Button(tab, text="Save alert destinations", command=self._save_notification_settings).grid(row=4, column=1, sticky="w", padx=8, pady=8)
        ttk.Label(tab, text="Telegram: create a bot with @BotFather, send it /start, and enter the bot token and your chat ID.\n"
                  "After /start, use Find chat ID to fill your Telegram chat ID.\n"
                  "Discord: create a webhook for the channel where alerts should appear, then paste its URL.\n"
                  "Leave a token or webhook blank to keep its saved value. Secrets are stored in Windows Credential Manager.",
                  justify="left", wraplength=1000).grid(row=5, column=0, columnspan=2, sticky="w", pady=12)

    @staticmethod
    def _tree(parent, keys, headings, height=15):
        frame = ttk.Frame(parent)
        frame.pack(fill="both", expand=True)
        tree = ttk.Treeview(frame, columns=keys, show="headings", height=height)
        for key, heading in zip(keys, headings):
            tree.heading(key, text=heading)
            tree.column(key, width=140 if key != "reason" else 360, anchor="w")
        yscroll = ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
        xscroll = ttk.Scrollbar(frame, orient="horizontal", command=tree.xview)
        tree.configure(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)
        tree.grid(row=0, column=0, sticky="nsew")
        yscroll.grid(row=0, column=1, sticky="ns")
        xscroll.grid(row=1, column=0, sticky="ew")
        frame.rowconfigure(0, weight=1)
        frame.columnconfigure(0, weight=1)
        return tree

    def _log(self, message: str) -> None:
        self.log_text.configure(state="normal")
        stamp = datetime.now(IST).strftime("%H:%M:%S")
        self.log_text.insert("end", f"{stamp}  {message}\n")
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def _set_status(self, message: str) -> None:
        self.status_var.set(message)
        self._log(message)

    def _run_thread(self, target, *args) -> None:
        thread = threading.Thread(target=target, args=args, daemon=True)
        self._worker_threads = [worker for worker in self._worker_threads if worker.is_alive()]
        self._worker_threads.append(thread)
        thread.start()

    def connect_fyers(self) -> None:
        if self.runtime or self._runtime_starting:
            messagebox.showinfo("Live stream", "Stop the live stream before changing the FYERS session.")
            return
        try:
            client_id = self.fyers_client_id_var.get().strip() or self.config.fyers_client_id or os.getenv("FYERS_CLIENT_ID", "")
            redirect_uri = self.fyers_redirect_var.get().strip() or self.config.fyers_redirect_uri or os.getenv("FYERS_REDIRECT_URI", "")
            typed_secret = self.fyers_secret_var.get().strip()
            secret = typed_secret or os.getenv("FYERS_SECRET_KEY", "")
            if not secret:
                secret = get_fyers_secret()
            if not client_id or not redirect_uri or not secret:
                messagebox.showinfo("FYERS app setup", "Enter your FYERS Client ID, App secret, and registered Redirect URL in Settings & learning, then choose Save securely and connect.")
                self.notebook.select(self.settings_tab)
                return
            if typed_secret:
                save_fyers_secret(typed_secret)
                self.fyers_secret_var.set("")
            self.config.fyers_client_id = client_id
            self.config.fyers_redirect_uri = redirect_uri
            self.config.save(self.config_path)
            self.fyers_client_id_var.set(client_id)
            self.fyers_redirect_var.set(redirect_uri)
            self.provider = FyersProvider(self.config.active_socket_limit, client_id, secret, redirect_uri)
        except Exception as exc:
            messagebox.showerror("FYERS app setup", str(exc))
            return
        self.connect_button.configure(state="disabled")
        self._set_status("Preparing FYERS login…")
        self._run_thread(self._begin_fyers_login)

    def _begin_fyers_login(self) -> None:
        try:
            assert self.provider
            self.ui_queue.put(("auth_url", self.provider.begin_login()))
        except Exception as exc:
            self.ui_queue.put(("connect_error", str(exc)))

    def _complete_fyers_login(self, authorization_response: str) -> None:
        try:
            assert self.provider
            self.provider.finish_login(authorization_response)
            account = self.provider.verify()
            self.ui_queue.put(("provider_ready", account))
        except Exception as exc:
            self.ui_queue.put(("connect_error", str(exc)))

    def load_data(self) -> None:
        self._save_settings(silent=True)
        folder = _as_path(self.project_root, self.config.data_dir)
        if not folder.exists():
            selected = filedialog.askdirectory(title="Choose the folder containing your 1-minute Parquet data")
            if not selected:
                return
            self.config.data_dir = selected
            self.data_path_var.set(selected)
            self.config.save(self.config_path)
            folder = Path(selected)
        self._set_status("Loading the configured two-year Parquet window…")
        self.start_button.configure(state="disabled")
        self._run_thread(self._load_worker, folder)

    def _load_worker(self, folder: Path) -> None:
        try:
            today = datetime.now(IST).date()
            rolling_start = today - timedelta(days=max(1, self.config.lookback_days))
            floor = date.fromisoformat(self.config.dataset_start)
            start_day = max(rolling_start, floor)
            start = pd.Timestamp(datetime.combine(start_day, datetime.min.time()), tz=IST)
            end = pd.Timestamp.now(tz=IST)
            def progress(number, total, name):
                if number % 25 == 0 or number == total:
                    self.ui_queue.put(("log", f"Read {number}/{total} Parquet files ({name})"))
            imported = load_parquet_folder(folder, start, end, progress)
            warnings_frame = imported.pop("__loader_warnings__", None)
            internal = self.repository.load_all(start, end)
            frames: dict[str, pd.DataFrame] = {}
            for symbol in set(imported) | set(internal):
                parts = [f for f in (imported.get(symbol), internal.get(symbol)) if f is not None]
                frames[symbol] = _merge_frames(parts)
            recovered = self.state.uncheckpointed_live_candles()
            if recovered:
                self.repository.merge_candles(frames, recovered)
                self.repository.write_frames({symbol: frames[symbol] for symbol in {c.symbol for c in recovered}})
                self.state.mark_checkpointed(recovered)
            gaps = self.auditor.audit(frames, start_day, min(end.date(), today - timedelta(days=1)), set(self.config.holidays))
            repair_summary = ""
            if self.provider and self.authenticated and self.config.repair_missing_days and gaps:
                fetched, failed = self.auditor.repair(gaps, self.provider, frames, self.config.socket_plan,
                    self.config.max_repair_requests_per_minute, self.config.max_repair_requests_per_startup,
                    lambda text: self.ui_queue.put(("log", text)))
                repair_summary = f"; repaired {len(fetched)} candles across startup batch, {failed} request errors"
                gaps = self.auditor.audit(frames, start_day, min(end.date(), today - timedelta(days=1)), set(self.config.holidays))
            warning_count = len(warnings_frame) if warnings_frame is not None else 0
            self.frames = frames
            self.ui_queue.put(("loaded", {"symbols": sorted(frames), "gaps": gaps,
                "start": start_day.isoformat(), "end": end.date().isoformat(), "warnings": warning_count,
                "repair": repair_summary}))
        except Exception as exc:
            self.ui_queue.put(("load_error", str(exc)))

    def _on_loaded(self, info: dict) -> None:
        self.symbols = [symbol for symbol in info["symbols"] if not symbol.startswith("__")]
        self._refresh_symbol_list()
        self._refresh_dashboard()
        self._refresh_gaps()
        suffix = f" · {info['warnings']} unreadable source file(s)" if info["warnings"] else ""
        self._set_status(f"Loaded {len(self.symbols)} symbols · {info['start']} through {info['end']}{info['repair']}{suffix}")
        self.start_button.configure(state="normal" if self.authenticated and self.symbols else "disabled")

    def _refresh_symbol_list(self) -> None:
        if not self.config.default_watchlist_migrated:
            old_default = set(self.symbols[:20])
            current_watchlist = set(self.config.watchlist)
            if (self.config.socket_plan.lower() == "prime" and len(self.symbols) > 20 and
                    (not current_watchlist or current_watchlist == old_default)):
                self.config.watchlist = self.symbols.copy()
                self._log(f"Prime default watchlist updated to all {len(self.symbols)} loaded symbols")
            self.config.default_watchlist_migrated = True
            self.config.save(self.config_path)
        selected = set(self.config.watchlist)
        self.symbol_list.delete(0, "end")
        selected_count = 0
        for index, symbol in enumerate(self.symbols):
            self.symbol_list.insert("end", symbol)
            if symbol in selected or (not selected and index < 20):
                self.symbol_list.selection_set(index)
                selected_count += 1
        if selected and not selected_count:
            for index in range(min(20, len(self.symbols))):
                self.symbol_list.selection_set(index)
            selected_count = min(20, len(self.symbols))
        if (not selected or not selected_count) and self.symbols:
            self.config.watchlist = self.symbols[:20]
            self.config.save(self.config_path)
        self._update_symbol_count()

    def _selected_symbols(self) -> list[str]:
        return [self.symbol_list.get(i) for i in self.symbol_list.curselection()]

    def _update_symbol_count(self) -> None:
        selected = len(self.symbol_list.curselection()) if hasattr(self, "symbol_list") else 0
        benchmark_slots = 1 if any(rule.get("enabled", True) and rule.get("indicator") == "orb_5m_close_breakout"
                                   for rule in self.config.rules) else 0
        equity_cap = max(0, self.config.active_socket_limit - benchmark_slots)
        suffix = " + NIFTY50" if benchmark_slots else ""
        self.symbol_count_var.set(f"{len(self.symbols)} loaded · {selected} selected · cap {equity_cap} equities{suffix}")

    def _select_first_20(self) -> None:
        self.symbol_list.selection_clear(0, "end")
        for index in range(min(20, self.symbol_list.size())):
            self.symbol_list.selection_set(index)
        self._update_symbol_count()

    def _select_all(self) -> None:
        self.symbol_list.selection_set(0, "end")
        self._update_symbol_count()

    def _refresh_dashboard(self) -> None:
        self.dashboard_tree.delete(*self.dashboard_tree.get_children())
        for symbol in self.symbols:
            frame = self.frames.get(symbol)
            if frame is None or frame.empty:
                continue
            last = frame.iloc[-1]
            self.dashboard_tree.insert("", "end", iid=symbol, values=(symbol, frame.index[-1].strftime("%Y-%m-%d %H:%M"),
                f"{float(last.close):.2f}", int(last.volume), "Loaded"))

    def _update_dashboard_symbol(self, symbol: str) -> None:
        frame = self.frames.get(symbol)
        if frame is None or frame.empty:
            return
        last = frame.iloc[-1]
        values = (symbol, frame.index[-1].strftime("%Y-%m-%d %H:%M"), f"{float(last.close):.2f}",
                  int(last.volume), "Live")
        if self.dashboard_tree.exists(symbol):
            self.dashboard_tree.item(symbol, values=values)
        else:
            self.dashboard_tree.insert("", "end", iid=symbol, values=values)

    def start_live(self) -> None:
        if self._runtime_starting or self.runtime:
            return
        self._auto_stream_paused = False
        selected = self._selected_symbols()
        if not self.authenticated or not self.provider:
            messagebox.showerror("FYERS required", "Connect and verify your FYERS session before starting live data.")
            return
        if not self.frames:
            messagebox.showerror("Data required", "Load the local Parquet history first.")
            return
        if not selected:
            messagebox.showerror("Watchlist required", "Select one or more symbols in the Dashboard tab.")
            return
        benchmark_slots = 1 if any(rule.get("enabled", True) and rule.get("indicator") == "orb_5m_close_breakout"
                                   for rule in self.config.rules) else 0
        if len(selected) + benchmark_slots > self.config.active_socket_limit:
            messagebox.showerror("FYERS plan limit", f"Selected {len(selected)} equities plus {benchmark_slots} benchmark symbols; the configured {self.config.socket_plan} cap is {self.config.active_socket_limit}.")
            return
        self.config.watchlist = selected
        self.config.save(self.config_path)
        token, chat, discord = self.config.notification_secrets()
        rules = json.loads(json.dumps(self.config.rules))
        notifier = Notifier(token, chat, discord)
        self._runtime_starting = True
        self._set_status(f"Preparing timeframes and starting FYERS for {len(selected)} symbols…")
        self.start_button.configure(state="disabled")
        self._run_thread(self._start_runtime_worker, selected, rules, notifier)

    def _start_runtime_worker(self, selected: list[str], rules: list[dict], notifier: Notifier) -> None:
        runtime = None
        try:
            engine = ScreeningEngine(rules, self.state, OrbQualityEvaluator(self.config))
            runtime = LiveRuntime(self.provider, selected, self.frames, self.repository, self.state, engine, notifier, self.ui_queue)
            self.runtime = runtime
            needs_orb_range = any(rule.get("enabled", True) and
                                  rule.get("indicator") == "orb_5m_close_breakout" for rule in rules)
            now = datetime.now(IST)
            bootstrap = (lambda: self._backfill_live_session(runtime, selected)) if (
                needs_orb_range and time(9, 15) <= now.time() < time(15, 30)
            ) else None
            runtime.start(bootstrap=bootstrap)
            self.ui_queue.put(("live_started", None))
        except Exception as exc:
            if runtime:
                try:
                    runtime.stop()
                except Exception:
                    pass
            self.runtime = None
            self._runtime_starting = False
            self._auto_stream_paused = True
            self.ui_queue.put(("live_error", (str(exc), runtime.monitor_snapshot() if runtime else None)))

    def _backfill_live_session(self, runtime: LiveRuntime, selected: list[str]) -> None:
        """Fetch the current session's completed bars while the socket buffers live ticks."""
        from time import monotonic, sleep

        session = datetime.now(IST).date()
        session_open = pd.Timestamp(datetime.combine(session, time(9, 15)), tz=IST)
        session_close = pd.Timestamp(datetime.combine(session, time(15, 30)), tz=IST)
        request_delay = max(0.1, 60.0 / max(1, int(self.config.max_repair_requests_per_minute)))
        history_by_symbol: dict[str, dict[pd.Timestamp, Candle]] = {}
        fetched_symbols: set[str] = set()
        request_errors = 0
        empty = 0
        retried = 0
        unresolved_opening_gaps = 0
        last_request_at: float | None = None

        def fetch(symbol: str) -> list[Candle]:
            nonlocal last_request_at
            if last_request_at is not None:
                sleep(max(0.0, request_delay - (monotonic() - last_request_at)))
            last_request_at = monotonic()
            return self.provider.fetch_candles(symbol, session, session)

        def normalize(candles: list[Candle]) -> dict[pd.Timestamp, Candle]:
            completed_before = pd.Timestamp(datetime.now(IST)).floor("min")
            result: dict[pd.Timestamp, Candle] = {}
            for candle in candles:
                stamp = pd.Timestamp(candle.timestamp)
                stamp = stamp.tz_localize(IST) if stamp.tz is None else stamp.tz_convert(IST)
                stamp = stamp.floor("min")
                if session_open <= stamp < min(completed_before, session_close):
                    result[stamp] = Candle(candle.symbol, stamp.to_pydatetime(), candle.open, candle.high,
                                           candle.low, candle.close, candle.volume,
                                           candle.volume_complete, candle.source)
            return result

        def missing_opening_minutes(candles: dict[pd.Timestamp, Candle]) -> pd.DatetimeIndex:
            completed_before = pd.Timestamp(datetime.now(IST)).floor("min")
            prefix_end = min(completed_before, session_open + pd.Timedelta(minutes=30))
            if prefix_end <= session_open:
                return pd.DatetimeIndex([], tz=IST)
            expected = pd.date_range(session_open, prefix_end - pd.Timedelta(minutes=1), freq="min")
            available = pd.DatetimeIndex(candles)
            available = available.tz_localize(IST) if available.tz is None else available.tz_convert(IST)
            return expected.difference(available)

        self.ui_queue.put(("log", f"Streaming started; fetching today's completed candles for the {len(selected)}-symbol ORB opening range…"))
        for index, symbol in enumerate(selected, start=1):
            candles: dict[pd.Timestamp, Candle] = {}
            try:
                candles.update(normalize(fetch(symbol)))
            except Exception as exc:
                request_errors += 1
                self.ui_queue.put(("log", f"Opening-range history request failed for {symbol}; retrying once: {exc}"))
            missing = missing_opening_minutes(candles)
            # Retry only when a completed minute in the fixed 09:15 opening
            # prefix is absent. This never shifts or shortens the ORB window.
            if len(missing):
                retried += 1
                try:
                    candles.update(normalize(fetch(symbol)))
                    missing = missing_opening_minutes(candles)
                except Exception as exc:
                    self.ui_queue.put(("log", f"Opening-range retry failed for {symbol}: {exc}"))
                    request_errors += 1
            if candles:
                history_by_symbol[symbol] = candles
                if any(session_open <= stamp < session_open + pd.Timedelta(minutes=30)
                       for stamp in candles):
                    fetched_symbols.add(symbol)
            if not candles and len(missing):
                empty += 1
            if len(missing):
                unresolved_opening_gaps += 1
                self.ui_queue.put(("log", f"{symbol}: {len(missing)} opening minute(s) still missing from FYERS history; buffered ticks may fill them"))
            if not candles and not len(missing):
                empty += 1
            if index % 50 == 0 or index == len(selected):
                self.ui_queue.put(("log", f"Opening-range history checked {index}/{len(selected)} symbols"))
        history = [candle for candles in history_by_symbol.values() for candle in candles.values()]
        runtime.seed_history(history)
        self.ui_queue.put(("log", f"Opening-range backfill complete · {len(history)} candles for "
                                  f"{len(fetched_symbols)}/{len(selected)} symbols · "
                                  f"{empty} empty responses · {request_errors} request errors · "
                                  f"{retried} opening-gap retries · {unresolved_opening_gaps} unresolved opening gaps"))

    def stop_live(self) -> None:
        if self.runtime:
            self._auto_stream_paused = True
            self._set_status("Stopping socket and checkpointing live candles…")
            self.stop_button.configure(state="disabled")
            self._run_thread(self._stop_runtime_worker)

    def _check_market_open(self) -> None:
        if self._closing:
            return
        now = datetime.now(IST)
        session_date = now.date().isoformat()
        if session_date != self._auto_stream_date:
            self._auto_stream_date = session_date
            self._auto_stream_paused = False
        minute_of_day = now.hour * 60 + now.minute
        if (now.weekday() < 5 and 9 * 60 + 15 <= minute_of_day < 15 * 60 + 30
                and self.authenticated and self.provider and self.frames and not self.runtime
                and not self._runtime_starting
                and not self._auto_stream_paused and not self._eod_in_progress):
            selected = self._selected_symbols()
            benchmark_slots = 1 if any(rule.get("enabled", True) and rule.get("indicator") == "orb_5m_close_breakout"
                                       for rule in self.config.rules) else 0
            if 0 < len(selected) + benchmark_slots <= self.config.active_socket_limit:
                self._set_status(f"Market session is open; starting the selected {len(selected)}-symbol watchlist")
                self.start_live()
            elif len(selected) + benchmark_slots > self.config.active_socket_limit:
                self._log(f"Auto-start skipped: select at most {self.config.active_socket_limit - benchmark_slots} equities for the configured FYERS plan")
                self._auto_stream_paused = True
        self.root.after(30_000, self._check_market_open)

    def _stop_runtime_worker(self) -> None:
        try:
            runtime = self.runtime
            if runtime:
                runtime.stop()
            self.ui_queue.put(("live_stopped", runtime.monitor_snapshot() if runtime else None))
        except Exception as exc:
            self.ui_queue.put(("log", f"Stop/checkpoint error: {exc}"))

    def scan_now(self) -> None:
        if not self.frames:
            messagebox.showinfo("Load data", "Load local Parquet history first.")
            return
        selected = self._selected_symbols() or self.symbols[:20]
        if not selected:
            messagebox.showinfo("No symbols", "Load at least one symbol before scanning.")
            return
        workers = min(8, len(selected))
        self._set_status(f"Scanning {len(selected)} symbols across {workers} workers…")
        self.scan_button.configure(state="disabled")
        token, chat, discord = self.config.notification_secrets()
        rules = json.loads(json.dumps(self.config.rules))
        self._run_thread(self._scan_worker, selected, rules, Notifier(token, chat, discord))

    def _evaluate_scan_symbol(self, symbol: str, needed: set[str], engine: ScreeningEngine) -> list[AlertEvent]:
        cache = TimeframeCache(self.frames, (symbol,), needed)
        by_tf = cache.frames.get(symbol, {})
        base = self.frames.get(symbol)
        evaluation_time = base.index[-1].to_pydatetime() + timedelta(minutes=1) if base is not None and not base.empty else None
        return engine.evaluate_latest(symbol, by_tf, evaluation_time=evaluation_time)

    def _send_scan_notification(self, notifier: Notifier, event: AlertEvent) -> None:
        try:
            for error in notifier.send(event):
                self.ui_queue.put(("log", error))
        except Exception as exc:
            self.ui_queue.put(("log", f"Notification error: {exc}"))

    def _scan_worker(self, selected: list[str], rules: list[dict], notifier: Notifier) -> None:
        try:
            needed = {str(rule.get("timeframe", "1m")) for rule in rules if rule.get("enabled", True)}
            engine = ScreeningEngine(rules, self.state, OrbQualityEvaluator(self.config))
            count = 0
            errors = 0
            with ThreadPoolExecutor(max_workers=min(8, len(selected)), thread_name_prefix="symbol-scan") as pool:
                futures = {pool.submit(self._evaluate_scan_symbol, symbol, needed, engine): symbol for symbol in selected}
                for index, future in enumerate(as_completed(futures), start=1):
                    symbol = futures[future]
                    try:
                        events = future.result()
                    except Exception as exc:
                        errors += 1
                        self.ui_queue.put(("log", f"Scan failed for {symbol}: {exc}"))
                        continue
                    for event in events:
                        count += 1
                        self.ui_queue.put(("alert", event))
                        self._scan_notifications.submit(self._send_scan_notification, notifier, event)
                    if index % 50 == 0 or index == len(selected):
                        self.ui_queue.put(("log", f"Scan evaluated {index}/{len(selected)} symbols"))
            self.ui_queue.put(("scan_done", (count, errors)))
        except Exception as exc:
            self.ui_queue.put(("scan_error", str(exc)))

    def reconcile_today(self) -> None:
        if not self.provider or not self.authenticated:
            messagebox.showerror("FYERS required", "Connect and verify FYERS before historical reconciliation.")
            return
        if not self.frames:
            messagebox.showerror("Data required", "Load your Parquet data first.")
            return
        if self.runtime:
            messagebox.showinfo("Stop live first", "Stop the live socket before reconciling today's final candles.")
            return
        if self._eod_in_progress:
            messagebox.showinfo("Reconciliation in progress", "Wait for the automatic end-of-day update to finish first.")
            return
        symbols = self._selected_symbols()
        if not symbols:
            messagebox.showinfo("Watchlist", "Select the symbols to reconcile on the Dashboard tab.")
            return
        if len(symbols) > 50 and not messagebox.askyesno("Rate-limited update", f"This may take several minutes for {len(symbols)} symbols. Continue?"):
            return
        self._set_status("Re-fetching today's one-minute candles from FYERS…")
        self._run_thread(self._reconcile_worker, symbols)

    def _reconcile_worker(self, symbols: list[str]) -> None:
        from time import sleep
        today = datetime.now(IST).date()
        candles = []
        for i, symbol in enumerate(symbols):
            try:
                candles.extend(self.provider.fetch_candles(symbol, today, today))
            except Exception as exc:
                self.ui_queue.put(("log", f"EOD fetch failed for {symbol}: {exc}"))
            if i + 1 < len(symbols):
                sleep(60 / self.config.max_repair_requests_per_minute)
        self.repository.merge_candles(self.frames, candles)
        if candles:
            symbols_to_save = {c.symbol for c in candles}
            self.repository.write_frames({symbol: self.frames[symbol] for symbol in symbols_to_save})
        self.ui_queue.put(("reconciled", len(candles)))

    def _check_automatic_eod(self) -> None:
        if self._closing:
            return
        now = datetime.now(IST)
        session_date = now.date().isoformat()
        should_sync = (now.weekday() < 5 and now.time().hour * 60 + now.time().minute >= 15 * 60 + 30
            and session_date not in self.config.holidays and self.authenticated and self.provider is not None
            and bool(self.frames) and bool(self.config.watchlist) and session_date != self.config.eod_last_sync_date
            and not self._eod_in_progress and not any(worker.is_alive() for worker in self._worker_threads))
        if should_sync:
            if session_date != self._auto_eod_date:
                self._auto_eod_date = session_date
                self._eod_completed.clear()
                self._eod_attempted.clear()
            symbols = [symbol for symbol in self.symbols if symbol in self.frames]
            remaining = [symbol for symbol in symbols if symbol not in self._eod_completed and symbol not in self._eod_attempted]
            if remaining:
                self._eod_in_progress = True
                self.start_button.configure(state="disabled")
                self.stop_button.configure(state="disabled")
                self.ui_queue.put(("log", f"Starting automatic end-of-day candle reconciliation for {len(remaining)} symbols"))
                self._run_thread(self._automatic_eod_worker, session_date, remaining)
        self.root.after(30_000, self._check_automatic_eod)

    def _automatic_eod_worker(self, session_date: str, symbols: list[str]) -> None:
        from time import sleep
        persisted = []
        try:
            if self.runtime:
                self.runtime.stop()
                self.runtime = None
                self.ui_queue.put(("live_stopped", None))
            day = date.fromisoformat(session_date)
            for index, symbol in enumerate(symbols):
                self._eod_attempted.add(symbol)
                try:
                    candles = self.provider.fetch_candles(symbol, day, day)
                    if candles:
                        for candle in candles:
                            self.state.save_live_candle(candle)
                        self.repository.merge_candles(self.frames, candles)
                        self.repository.write_frames({symbol: self.frames[symbol]})
                        self.state.mark_checkpointed(candles)
                    self._eod_completed.add(symbol)
                    self.ui_queue.put(("eod_progress", (symbol, len(candles))))
                except Exception as exc:
                    self.ui_queue.put(("log", f"EOD reconciliation failed for {symbol}: {exc}"))
                if index + 1 < len(symbols):
                    sleep(60 / self.config.max_repair_requests_per_minute)
            persisted = [symbol for symbol in self.symbols if symbol in self._eod_completed]
            if len(persisted) == len([symbol for symbol in self.symbols if symbol in self.frames]):
                self.config.eod_last_sync_date = session_date
                self.config.save(self.config_path)
                self.ui_queue.put(("eod_done", (session_date, len(persisted))))
            else:
                self.ui_queue.put(("eod_partial", (session_date, len(persisted), len(self.symbols))))
        except Exception as exc:
            self.ui_queue.put(("log", f"Automatic EOD sync stopped: {exc}"))
            self.ui_queue.put(("eod_error", str(exc)))
        finally:
            self._eod_in_progress = False

    def _refresh_alerts(self) -> None:
        if not hasattr(self, "alerts_tree"):
            return
        self.alerts_tree.delete(*self.alerts_tree.get_children())
        for created, symbol, timeframe, candle, rules, values in self.state.list_alerts():
            decoded_values = json.loads(values)
            self.alerts_tree.insert("", "end", values=(created, symbol, timeframe, candle,
                self._alert_quality_score(decoded_values), ", ".join(json.loads(rules)), values))

    @staticmethod
    def _alert_quality_score(values: dict[str, Any]) -> str:
        scores = [float(value) for key, value in values.items()
                  if ("quality score [" in key.lower() or "retest score [" in key.lower())
                  and isinstance(value, (int, float))]
        return f"{max(scores):.1f}" if scores else ""

    def _sort_alerts_by_quality(self) -> None:
        rows = []
        for item in self.alerts_tree.get_children(""):
            values = self.alerts_tree.item(item, "values")
            try:
                score = float(values[4])
            except (ValueError, IndexError):
                score = float("-inf")
            rows.append((score, item))
        for position, (_, item) in enumerate(sorted(rows, reverse=True)):
            self.alerts_tree.move(item, "", position)

    def _refresh_gaps(self) -> None:
        if not hasattr(self, "gaps_tree"):
            return
        self.gaps_tree.delete(*self.gaps_tree.get_children())
        for symbol, session_date, status, reason in self.state.list_gaps():
            self.gaps_tree.insert("", "end", values=(symbol, session_date, status, reason))

    def _confirm_holiday(self) -> None:
        selection = self.gaps_tree.selection()
        if not selection:
            return
        symbol, session_date, status, *_ = self.gaps_tree.item(selection[0], "values")
        if status == "minute_gap":
            messagebox.showinfo("Minute gap", "This session contains candles, so it cannot be confirmed as a full exchange holiday.")
            return
        if messagebox.askyesno("Confirm exchange holiday", f"Mark {session_date} as an exchange holiday for all loaded symbols?"):
            for loaded_symbol in self.symbols or [symbol]:
                self.auditor.confirm_holiday(loaded_symbol, session_date)
            if session_date not in self.config.holidays:
                self.config.holidays.append(session_date)
                self.config.save(self.config_path)
            self._refresh_gaps()

    def _retry_repairs(self) -> None:
        if not self.provider or not self.authenticated or not self.frames:
            messagebox.showinfo("FYERS required", "Connect to FYERS and load data first.")
            return
        rows = self.state.list_gaps(("missing", "minute_gap", "fetch_error"))
        gaps = [Gap(symbol, day, reason, status) for symbol, day, status, reason in rows]
        if not gaps:
            messagebox.showinfo("No missing data", "There are no unresolved fetchable gaps.")
            return
        self.retry_repair_button.configure(state="disabled")
        self._set_status(f"Repairing the next batch of up to {min(len(gaps), self.config.max_repair_requests_per_startup)} stock-days…")
        self._run_thread(self._repair_worker, gaps)

    def _repair_worker(self, gaps: list[Gap]) -> None:
        try:
            fetched, errors = self.auditor.repair(gaps, self.provider, self.frames, self.config.socket_plan,
                self.config.max_repair_requests_per_minute, self.config.max_repair_requests_per_startup,
                lambda text: self.ui_queue.put(("log", text)))
            today = datetime.now(IST).date()
            start_day = max(today - timedelta(days=max(1, self.config.lookback_days)),
                            date.fromisoformat(self.config.dataset_start))
            self.auditor.audit(self.frames, start_day, today - timedelta(days=1), set(self.config.holidays))
            remaining = len(self.state.list_gaps(("missing", "minute_gap", "fetch_error")))
            self.ui_queue.put(("repair_done", (len(fetched), errors, remaining)))
        except Exception as exc:
            self.ui_queue.put(("repair_error", str(exc)))

    def _browse_data(self) -> None:
        selected = filedialog.askdirectory(title="Choose local Parquet folder")
        if selected:
            self.data_path_var.set(selected)

    def _save_settings(self, silent: bool = False) -> None:
        try:
            self.config.data_dir = self.data_path_var.get().strip() or "data/parquet"
            self.config.dataset_start = date.fromisoformat(self.start_date_var.get().strip()).isoformat()
            self.config.lookback_days = max(1, int(self.lookback_var.get()))
            self.config.socket_plan = self.plan_var.get().lower()
            self.config.max_repair_requests_per_startup = max(1, int(self.repair_batch_var.get()))
            self.config.max_repair_requests_per_minute = max(1, int(self.repair_rate_var.get()))
            plan_rate_limit = 500 if self.config.socket_plan == "prime" else 50
            if self.config.max_repair_requests_per_minute > plan_rate_limit:
                raise ValueError(f"Requests per minute cannot exceed the configured {self.config.socket_plan} plan limit of {plan_rate_limit}.")
            self.config.repair_missing_days = bool(self.repair_var.get())
            self.config.orb_quality_min_score = float(self.orb_quality_vars["minimum score"].get())
            self.config.orb_quality_min_rvol = float(self.orb_quality_vars["minimum time-slot RVOL"].get())
            self.config.orb_quality_retest_max_bars = int(self.orb_quality_vars["retest window (5m bars)"].get())
            self.config.orb_quality_retest_volume_ratio = float(self.orb_quality_vars["retest/breakout volume max"].get())
            self.config.orb_quality_book_imbalance = float(self.orb_quality_vars["L5 imbalance threshold"].get())
            self.config.orb_quality_book_max_spread_bps = float(self.orb_quality_vars["L5 maximum spread (bps)"].get())
            weights = json.loads(self.orb_weights_var.get())
            required_weights = set(OrbQualityEvaluator.FACTORS)
            if not isinstance(weights, dict) or set(weights) != required_weights:
                raise ValueError("Factor weights must be a JSON object containing all five documented factor names.")
            self.config.orb_quality_weights = {key: float(value) for key, value in weights.items()}
            if any(not math.isfinite(value) or value < 0 for value in self.config.orb_quality_weights.values()) or not any(self.config.orb_quality_weights.values()):
                raise ValueError("Factor weights must be non-negative and at least one weight must be positive.")
            if not math.isfinite(self.config.orb_quality_min_score) or not 0 <= self.config.orb_quality_min_score <= 100:
                raise ValueError("ORB minimum score must be between 0 and 100.")
            if not math.isfinite(self.config.orb_quality_min_rvol) or self.config.orb_quality_min_rvol < 0 or self.config.orb_quality_retest_max_bars < 1:
                raise ValueError("RVOL must be non-negative and the retest window must be at least one bar.")
            if (not math.isfinite(self.config.orb_quality_retest_volume_ratio) or self.config.orb_quality_retest_volume_ratio < 0 or
                    not math.isfinite(self.config.orb_quality_book_imbalance) or not 0 <= self.config.orb_quality_book_imbalance < 1):
                raise ValueError("Retest volume ratio must be non-negative and L5 imbalance must be between 0 and 1.")
            if not math.isfinite(self.config.orb_quality_book_max_spread_bps) or self.config.orb_quality_book_max_spread_bps < 0:
                raise ValueError("L5 maximum spread must be non-negative.")
            self.config.save(self.config_path)
            self.repair_batch_var.set(str(self.config.max_repair_requests_per_startup))
            self.repair_rate_var.set(str(self.config.max_repair_requests_per_minute))
            self.retry_repair_button.configure(text=f"Retry next batch (up to {self.config.max_repair_requests_per_startup})")
            if self.provider:
                self.provider.max_stream_symbols = self.config.active_socket_limit
            self._update_symbol_count()
            if not silent:
                messagebox.showinfo("Settings saved", "Settings saved to config.json. FYERS and notification secrets stay in Windows Credential Manager.")
        except Exception as exc:
            if not silent:
                messagebox.showerror("Invalid settings", str(exc))

    def _find_telegram_chat_id(self) -> None:
        from screener.credentials import get_secret
        token = self.telegram_token_var.get().strip() or os.getenv("SCREENER_TELEGRAM_BOT_TOKEN", "")
        if not token:
            try:
                token = get_secret("Telegram bot token")
            except Exception as exc:
                messagebox.showerror("Telegram setup", str(exc))
                return
        if not token:
            messagebox.showinfo("Telegram setup", "Enter your bot token, or save it first, then use Find chat ID.")
            return
        self._set_status("Checking Telegram for a recent message to your bot…")
        self._run_thread(self._telegram_chat_id_worker, token)

    def _telegram_chat_id_worker(self, token: str) -> None:
        try:
            url = f"https://api.telegram.org/bot{token}/getUpdates"
            with urllib.request.urlopen(url, timeout=8) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not payload.get("ok"):
                raise RuntimeError(str(payload.get("description", "Telegram rejected the bot token.")))
            for update in reversed(payload.get("result", [])):
                message = (update.get("message") or update.get("channel_post") or
                           update.get("edited_message") or update.get("edited_channel_post"))
                chat = message.get("chat", {}) if message else {}
                if chat.get("id") is not None:
                    self.ui_queue.put(("telegram_chat_id_found", str(chat["id"])))
                    return
            self.ui_queue.put(("telegram_chat_id_error", "No chat message found. Open your bot in Telegram, send /start, then try again."))
        except Exception:
            # Do not include the request URL in an error; it contains the secret bot token.
            self.ui_queue.put(("telegram_chat_id_error", "Telegram lookup failed. Check the bot token and connection, then try again."))

    def _save_notification_settings(self) -> None:
        from screener.credentials import save_secret
        try:
            telegram_token = self.telegram_token_var.get().strip()
            discord_webhook = self.discord_webhook_var.get().strip()
            if telegram_token:
                save_secret("Telegram bot token", telegram_token)
                self.telegram_token_var.set("")
            if discord_webhook:
                save_secret("Discord webhook", discord_webhook)
                self.discord_webhook_var.set("")
            self.config.telegram_chat_id = self.telegram_chat_id_var.get().strip()
            self.config.save(self.config_path)
            messagebox.showinfo("Alert destinations saved", "Telegram and Discord settings saved. Secrets are stored in Windows Credential Manager.")
        except Exception as exc:
            messagebox.showerror("Alert destination setup", str(exc))

    def _refresh_rules(self) -> None:
        self.rules_tree.delete(*self.rules_tree.get_children())
        for index, rule in enumerate(self.config.rules):
            self.rules_tree.insert("", "end", iid=str(index), values=("Yes" if rule.get("enabled", True) else "No",
                rule.get("name", ""), rule.get("indicator", ""), rule.get("timeframe", "1m"),
                rule.get("operator", ">="), rule.get("threshold", 0), json.dumps(rule.get("parameters", {}))))

    def _rule_dialog(self, rule: dict | None = None) -> dict | None:
        current = rule or {"name": "New rule", "indicator": "relative_volume", "timeframe": "1m",
            "operator": ">=", "threshold": 2.0, "enabled": True, "parameters": {}}
        dialog = tk.Toplevel(self.root)
        dialog.title("Add or edit rule")
        dialog.transient(self.root)
        dialog.grab_set()
        fields = {
            "name": tk.StringVar(value=current.get("name", "")),
            "indicator": tk.StringVar(value=current.get("indicator", "relative_volume")),
            "timeframe": tk.StringVar(value=current.get("timeframe", "1m")),
            "operator": tk.StringVar(value=current.get("operator", ">=")),
            "threshold": tk.StringVar(value=str(current.get("threshold", 0))),
            "parameters": tk.StringVar(value=json.dumps(current.get("parameters", {}))),
        }
        labels = (("name", "Rule name"), ("indicator", "Indicator key"), ("timeframe", "Timeframe"),
                  ("operator", "Comparison"), ("threshold", "Threshold"), ("parameters", "Parameters JSON"))
        for row, (key, label) in enumerate(labels):
            ttk.Label(dialog, text=label).grid(row=row, column=0, sticky="w", padx=10, pady=5)
            if key == "indicator":
                widget = ttk.Combobox(dialog, textvariable=fields[key], values=tuple(INDICATORS), state="readonly", width=36)
            elif key == "timeframe":
                widget = ttk.Combobox(dialog, textvariable=fields[key], values=tuple(TIMEFRAMES), state="readonly", width=36)
            elif key == "operator":
                widget = ttk.Combobox(dialog, textvariable=fields[key], values=(">", ">=", "<", "<=", "==", "!=", "abs>", "abs>="), state="readonly", width=36)
            else:
                widget = ttk.Entry(dialog, textvariable=fields[key], width=40)
            widget.grid(row=row, column=1, sticky="ew", padx=10, pady=5)
        enabled = tk.BooleanVar(value=current.get("enabled", True))
        ttk.Checkbutton(dialog, text="Enabled", variable=enabled).grid(row=len(labels), column=1, sticky="w", padx=10)
        answer: list[dict | None] = [None]
        def save() -> None:
            try:
                parameters = json.loads(fields["parameters"].get() or "{}")
                if not isinstance(parameters, dict):
                    raise ValueError("Parameters must be a JSON object.")
                key = fields["indicator"].get()
                if key not in INDICATORS:
                    raise ValueError("Choose an indicator key from the list.")
                if key == "orb_5m_close_breakout":
                    if fields["timeframe"].get() != "5m":
                        raise ValueError("The opening-range close-break indicator requires the 5m timeframe.")
                    if parameters.get("range_minutes", 30) not in (15, 30):
                        raise ValueError("range_minutes must be either 15 or 30.")
                answer[0] = {"name": fields["name"].get().strip(), "indicator": key,
                    "timeframe": fields["timeframe"].get(), "operator": fields["operator"].get(),
                    "threshold": float(fields["threshold"].get()), "enabled": enabled.get(), "parameters": parameters}
                if not answer[0]["name"]:
                    raise ValueError("Rule name cannot be empty.")
                dialog.destroy()
            except Exception as exc:
                messagebox.showerror("Rule error", str(exc), parent=dialog)
        buttons = ttk.Frame(dialog)
        buttons.grid(row=len(labels) + 1, column=0, columnspan=2, sticky="e", padx=10, pady=10)
        ttk.Button(buttons, text="Cancel", command=dialog.destroy).pack(side="right")
        ttk.Button(buttons, text="Save", command=save).pack(side="right", padx=6)
        dialog.wait_window()
        return answer[0]

    def _add_rule(self) -> None:
        rule = self._rule_dialog()
        if rule:
            self.config.rules.append(rule)
            self._refresh_rules()

    def _edit_rule(self) -> None:
        selection = self.rules_tree.selection()
        if not selection:
            return
        index = int(selection[0])
        rule = self._rule_dialog(self.config.rules[index])
        if rule:
            self.config.rules[index] = rule
            self._refresh_rules()

    def _delete_rule(self) -> None:
        selection = self.rules_tree.selection()
        if selection:
            del self.config.rules[int(selection[0])]
            self._refresh_rules()

    def _save_rules(self) -> None:
        try:
            self.config.save(self.config_path)
            self._update_symbol_count()
            self._set_status(f"Saved {len(self.config.rules)} rules")
        except Exception as exc:
            messagebox.showerror("Save rules", str(exc))

    def _display_alert(self, event: AlertEvent) -> None:
        if not self.alerts_tree.exists(event.event_id):
            self.alerts_tree.insert("", 0, iid=event.event_id, values=(datetime.now(IST).isoformat(timespec="seconds"),
                event.symbol, event.timeframe, event.candle_time.isoformat(timespec="minutes"),
                self._alert_quality_score(event.values), ", ".join(event.matched_rules),
                json.dumps(event.values, default=str)))
        self.last_alert_var.set(f"{event.symbol} · {event.timeframe} · {len(event.matched_rules)} rule(s): {', '.join(event.matched_rules)}")
        try:
            if self._toast_window is not None and self._toast_window.winfo_exists():
                self._toast_window.destroy()
            popup = tk.Toplevel(self.root)
            popup.title("Screener alert")
            popup.transient(self.root)
            popup.attributes("-topmost", True)
            ttk.Label(popup, text=f"{event.symbol} · {event.timeframe}\n{len(event.matched_rules)} rule(s): " + ", ".join(event.matched_rules),
                      wraplength=440, padding=14).pack(fill="both", expand=True)
            popup.after(8000, popup.destroy)
            self._toast_window = popup
        except tk.TclError:
            pass
        try:
            self.root.bell()
        except tk.TclError:
            pass

    def _drain_queue(self) -> None:
        if self._closing:
            return
        while True:
            try:
                name, payload = self.ui_queue.get_nowait()
            except queue.Empty:
                break
            if name == "log":
                self._log(str(payload))
            elif name == "auth_url":
                webbrowser.open(str(payload))
                response = simpledialog.askstring("FYERS authorization", "Sign in to FYERS in your browser, then paste the complete redirected URL here:", parent=self.root)
                if response:
                    self._set_status("Exchanging authorization code and verifying Profile API…")
                    self._run_thread(self._complete_fyers_login, response)
                else:
                    self.connect_button.configure(state="normal")
                    self._set_status("FYERS login cancelled")
            elif name == "provider_ready":
                self.authenticated = True
                self.connect_button.configure(state="normal", text="FYERS verified")
                self._set_status(f"FYERS profile verified ({payload})")
                self.start_button.configure(state="normal" if self.frames else "disabled")
                if not self.frames:
                    self.load_data()
            elif name == "connect_error":
                self.authenticated = False
                self.connect_button.configure(state="normal", text="Connect FYERS")
                self._set_status(f"FYERS connection failed: {payload}")
                messagebox.showerror("FYERS connection", str(payload))
            elif name == "loaded":
                self._on_loaded(payload)
            elif name == "load_error":
                self.start_button.configure(state="disabled")
                self._set_status(f"Data load failed: {payload}")
                messagebox.showerror("Load Parquet data", str(payload))
            elif name == "live_started":
                self._runtime_starting = False
                self.stop_button.configure(state="normal")
                self._set_status("FYERS live runtime started · check Live Feed for socket, quotes, candles, and rule status")
            elif name == "live_error":
                self._runtime_starting = False
                error, snapshot = payload if isinstance(payload, tuple) else (payload, None)
                if snapshot:
                    self._live_monitor_snapshot = snapshot
                self.runtime = None
                self.start_button.configure(state="normal")
                self.stop_button.configure(state="disabled")
                self._set_status(f"Live stream failed: {error}")
                messagebox.showerror("Live stream", str(error))
            elif name == "live_stopped":
                self._runtime_starting = False
                if payload:
                    self._live_monitor_snapshot = payload
                self.runtime = None
                self.stop_button.configure(state="disabled")
                self.start_button.configure(state="normal" if self.authenticated and self.frames else "disabled")
                self._refresh_dashboard()
                self._set_status("Live stream stopped; live candles checkpointed")
            elif name == "alert":
                self._display_alert(payload)
            elif name == "candle":
                self._update_dashboard_symbol(payload.symbol)
            elif name == "scan_done":
                self.scan_button.configure(state="normal")
                self._refresh_alerts()
                self._set_status(f"Scan complete · {payload[0]} new alert(s) · {payload[1]} symbol error(s)")
            elif name == "scan_error":
                self.scan_button.configure(state="normal")
                self._set_status(f"Scan failed: {payload}")
                self._log(f"Scan error: {payload}")
            elif name == "reconciled":
                self._refresh_dashboard()
                self._set_status(f"FYERS reconciliation saved {payload} candles")
            elif name == "eod_progress":
                self._update_dashboard_symbol(payload[0])
            elif name == "eod_done":
                self._refresh_dashboard()
                self.start_button.configure(state="normal" if self.authenticated and self.frames else "disabled")
                self.stop_button.configure(state="disabled")
                self._set_status(f"Automatic EOD reconciliation saved {payload[1]} symbols for {payload[0]}")
            elif name == "eod_partial":
                self._refresh_dashboard()
                self.start_button.configure(state="normal" if self.authenticated and self.frames else "disabled")
                self.stop_button.configure(state="disabled")
                self._set_status(f"EOD reconciliation completed for {payload[1]}/{payload[2]} symbols; review failures and retry manually")
            elif name == "eod_error":
                self.start_button.configure(state="normal" if self.authenticated and self.frames and not self.runtime else "disabled")
                self.stop_button.configure(state="normal" if self.runtime else "disabled")
                self._set_status(f"Automatic EOD reconciliation failed: {payload}")
            elif name == "repair_done":
                self.retry_repair_button.configure(state="normal")
                self._refresh_gaps()
                self._refresh_dashboard()
                self._set_status(f"Batch complete · {payload[0]} candles fetched · {payload[1]} request errors · {payload[2]} retryable stock-days remain")
            elif name == "repair_error":
                self.retry_repair_button.configure(state="normal")
                self._set_status(f"Repair batch failed: {payload}")
            elif name == "telegram_chat_id_found":
                self.telegram_chat_id_var.set(str(payload))
                self._set_status(f"Telegram chat ID found: {payload}")
            elif name == "telegram_chat_id_error":
                self._set_status(str(payload))
                messagebox.showinfo("Telegram setup", str(payload))
        self.root.after(250, self._drain_queue)

    def close(self) -> None:
        if self._closing:
            return
        active_workers = [worker for worker in self._worker_threads if worker.is_alive() and worker is not threading.current_thread()]
        if active_workers:
            self._set_status("Waiting for the current background operation before saving and closing…")
            self.root.after(500, self.close)
            return
        self._closing = True
        try:
            self._scan_notifications.shutdown(wait=False, cancel_futures=False)
            if self.runtime:
                self.runtime.stop()
                self.runtime = None
            pending = self.state.uncheckpointed_live_candles()
            if pending:
                self.repository.merge_candles(self.frames, pending)
                self.repository.write_frames({symbol: self.frames[symbol] for symbol in {c.symbol for c in pending}})
                self.state.mark_checkpointed(pending)
            self.config.save(self.config_path)
            self.state.close()
        except Exception as exc:
            messagebox.showerror("Shutdown checkpoint", f"Could not fully checkpoint live state: {exc}")
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    ScreenerApp(root)
    root.mainloop()

"""Non-secret application settings stored as plain JSON."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any


DEFAULT_RULES: list[dict[str, Any]] = [
    {
        "name": "ORB 30m range break (+1 up, -1 down)",
        "indicator": "orb_5m_close_breakout",
        "timeframe": "5m",
        "operator": "!=",
        "threshold": 0,
        "enabled": True,
        "parameters": {"range_minutes": 30},
    },
    {
        "name": "ORB 15m range break (+1 up, -1 down)",
        "indicator": "orb_5m_close_breakout",
        "timeframe": "5m",
        "operator": "!=",
        "threshold": 0,
        "enabled": False,
        "parameters": {"range_minutes": 15},
    },
    {
        "name": "Relative volume > 2x",
        "indicator": "relative_volume",
        "timeframe": "1m",
        "operator": ">=",
        "threshold": 2.0,
        "enabled": True,
        "parameters": {"lookback_sessions": 20},
    },
    {
        "name": "Large candle move > 2%",
        "indicator": "percent_change",
        "timeframe": "1m",
        "operator": "abs>=",
        "threshold": 2.0,
        "enabled": True,
        "parameters": {},
    },
]

DEFAULT_ORB_QUALITY_WEIGHTS = {
    "time_normalized_rvol": 20,
    "vwap_position_slope": 20,
    "nifty_relative_strength": 20,
    "retest_volume": 20,
    "level5_order_book": 20,
}


@dataclass
class AppConfig:
    provider: str = "fyers"
    data_dir: str = "data/parquet"
    app_data_dir: str = "data"
    dataset_start: str = "2025-01-01"
    lookback_days: int = 730
    fyers_client_id: str = ""
    fyers_redirect_uri: str = ""
    telegram_chat_id: str = ""
    socket_plan: str = "standard"
    standard_socket_limit: int = 100
    prime_socket_limit: int = 5000
    watchlist: list[str] = field(default_factory=list)
    default_watchlist_migrated: bool = False
    holidays: list[str] = field(default_factory=list)
    rules: list[dict[str, Any]] = field(default_factory=lambda: [dict(r) for r in DEFAULT_RULES])
    repair_missing_days: bool = True
    max_repair_requests_per_minute: int = 45
    max_repair_requests_per_startup: int = 25
    eod_last_sync_date: str = ""
    orb_quality_min_score: float = 60.0
    orb_quality_min_available_factors: int = 2
    orb_quality_min_rvol: float = 1.5
    orb_quality_retest_max_bars: int = 6
    orb_quality_retest_volume_ratio: float = 0.8
    orb_quality_retest_tolerance_bps: float = 5.0
    orb_quality_book_imbalance: float = 0.2
    orb_quality_book_persistence: int = 3
    orb_quality_book_persistence_seconds: int = 5
    orb_quality_book_window_seconds: int = 30
    orb_quality_book_max_spread_bps: float = 10.0
    orb_quality_benchmark_symbol: str = "NSE:NIFTY50-INDEX"
    orb_quality_weights: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_ORB_QUALITY_WEIGHTS))

    @property
    def active_socket_limit(self) -> int:
        return self.prime_socket_limit if self.socket_plan.lower() == "prime" else self.standard_socket_limit

    @property
    def fyers_credentials_present(self) -> bool:
        client_id = self.fyers_client_id or os.getenv("FYERS_CLIENT_ID", "")
        redirect_uri = self.fyers_redirect_uri or os.getenv("FYERS_REDIRECT_URI", "")
        if not (client_id and redirect_uri):
            return False
        if os.getenv("FYERS_SECRET_KEY"):
            return True
        try:
            from screener.credentials import get_fyers_secret
            return bool(get_fyers_secret())
        except Exception:
            return False

    @classmethod
    def load(cls, path: Path) -> "AppConfig":
        if not path.exists():
            cfg = cls()
            cfg.save(path)
            return cfg
        raw = json.loads(path.read_text(encoding="utf-8"))
        allowed = cls.__dataclass_fields__.keys()
        cfg = cls(**{k: v for k, v in raw.items() if k in allowed})
        # Older app builds used the Standard-safe defaults for every plan.
        # Upgrade those untouched defaults when the user already selected Prime.
        migrated = False
        orb_migrated = False
        for rule in cfg.rules:
            if (rule.get("name") == "ORB 30m break" and
                    rule.get("indicator") == "orb_breakout" and
                    rule.get("timeframe") == "1m" and
                    rule.get("parameters") == {"opening_minutes": 30}):
                rule.update({
                    "name": "ORB 30m range break (+1 up, -1 down)",
                    "indicator": "orb_5m_close_breakout",
                    "timeframe": "5m",
                    "parameters": {"range_minutes": 30},
                })
                migrated = True
                orb_migrated = True
        if orb_migrated and not any(
                rule.get("indicator") == "orb_5m_close_breakout" and
                isinstance(rule.get("parameters"), dict) and
                rule["parameters"].get("range_minutes") == 15
                for rule in cfg.rules):
            cfg.rules.append({
                "name": "ORB 15m range break (+1 up, -1 down)",
                "indicator": "orb_5m_close_breakout",
                "timeframe": "5m",
                "operator": "!=",
                "threshold": 0,
                "enabled": False,
                "parameters": {"range_minutes": 15},
            })
            migrated = True
        if (cfg.socket_plan.lower() == "prime" and
                cfg.max_repair_requests_per_startup == 25 and
                cfg.max_repair_requests_per_minute == 45):
            cfg.max_repair_requests_per_startup = 500
            cfg.max_repair_requests_per_minute = 450
            migrated = True
        if migrated:
            cfg.save(path)
        return cfg

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_text(json.dumps(asdict(self), indent=2), encoding="utf-8")
        temporary.replace(path)

    def notification_secrets(self) -> tuple[str, str, str]:
        from screener.credentials import get_secret

        def stored(name: str) -> str:
            try:
                return get_secret(name)
            except Exception:
                return ""

        return (
            os.getenv("SCREENER_TELEGRAM_BOT_TOKEN", "") or stored("Telegram bot token"),
            os.getenv("SCREENER_TELEGRAM_CHAT_ID", "") or self.telegram_chat_id,
            os.getenv("SCREENER_DISCORD_WEBHOOK", "") or stored("Discord webhook"),
        )

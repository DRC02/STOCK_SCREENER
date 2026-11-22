"""The only broker contract used by the rest of the app."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date
from typing import Callable

from screener.models import Candle, OrderBookSnapshot, Tick


TickCallback = Callable[[Tick], None]
ErrorCallback = Callable[[str], None]
DepthCallback = Callable[[OrderBookSnapshot], None]
StatusCallback = Callable[[str], None]


class MarketDataProvider(ABC):
    name = "provider"
    max_stream_symbols = 0

    @abstractmethod
    def begin_login(self) -> str:
        """Return a browser URL for the user to authorize."""

    @abstractmethod
    def finish_login(self, authorization_response: str) -> str:
        """Exchange the redirected URL/code and return an access token."""

    @abstractmethod
    def verify(self) -> str:
        """Verify authentication and return a display-safe account label."""

    @abstractmethod
    def fetch_candles(self, symbol: str, start: date, end: date) -> list[Candle]:
        """Fetch one-minute candles for an inclusive date range."""

    @abstractmethod
    def start_stream(self, symbols: list[str], on_tick: TickCallback, on_error: ErrorCallback,
                     index_symbols: list[str] | None = None,
                     on_index_tick: TickCallback | None = None,
                     on_depth: DepthCallback | None = None,
                     on_status: StatusCallback | None = None) -> None:
        """Subscribe to equity updates and optional benchmark/depth streams."""

    @abstractmethod
    def stop_stream(self) -> None:
        """Close the streaming connection."""

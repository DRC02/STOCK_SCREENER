"""FYERS v3 SDK adapter. Keep vendor-specific response parsing in this file."""

from __future__ import annotations

import os
import secrets
import threading
from datetime import date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

from screener.models import Candle, OrderBookSnapshot, Tick
from screener.providers.base import DepthCallback, ErrorCallback, MarketDataProvider, StatusCallback, TickCallback

IST = ZoneInfo("Asia/Kolkata")

# Local data filenames may replace punctuation with underscores. Keep the
# application's stable symbol key while translating to FYERS' exact ticker.
FYERS_SYMBOL_ALIASES = {
    "NSE:GVT_D-EQ": "NSE:GVT&D-EQ",
    "NSE:M_M-EQ": "NSE:M&M-EQ",
}
LOCAL_SYMBOL_ALIASES = {broker: local for local, broker in FYERS_SYMBOL_ALIASES.items()}


def _broker_symbol(symbol: str) -> str:
    return FYERS_SYMBOL_ALIASES.get(symbol.upper(), symbol)


def _local_symbol(symbol: str) -> str:
    normalized = symbol.upper()
    return LOCAL_SYMBOL_ALIASES.get(normalized, normalized)


def _get_field(message: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in message and message[name] is not None:
            return message[name]
    return None


def _feed_datetime(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        return raw.astimezone(IST) if raw.tzinfo else raw.replace(tzinfo=IST)
    if isinstance(raw, str):
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return parsed.astimezone(IST) if parsed.tzinfo else parsed.replace(tzinfo=IST)
        except ValueError:
            pass
    # FYERS feed timestamps are Unix seconds; millisecond values are accepted too.
    stamp = float(raw)
    if stamp > 10_000_000_000:
        stamp /= 1000
    return datetime.fromtimestamp(stamp, tz=IST)


class FyersProvider(MarketDataProvider):
    name = "FYERS"

    def __init__(self, socket_symbol_limit: int = 100, client_id: str = "",
                 secret_key: str = "", redirect_uri: str = "") -> None:
        self.max_stream_symbols = socket_symbol_limit
        self.client_id = client_id or os.getenv("FYERS_CLIENT_ID", "")
        self.secret_key = secret_key or os.getenv("FYERS_SECRET_KEY", "")
        self.redirect_uri = redirect_uri or os.getenv("FYERS_REDIRECT_URI", "")
        if not all((self.client_id, self.secret_key, self.redirect_uri)):
            raise RuntimeError("Enter your FYERS Client ID, App secret, and registered Redirect URL in Settings & learning first.")
        self._session: Any = None
        self._client: Any = None
        self._socket: Any = None
        self._socket_thread: threading.Thread | None = None
        self._access_token = ""
        self._oauth_state = ""

    @staticmethod
    def _sdk() -> tuple[Any, Any]:
        try:
            from fyers_apiv3 import fyersModel  # type: ignore
            from fyers_apiv3.FyersWebsocket import data_ws  # type: ignore
        except ImportError as exc:
            raise RuntimeError("FYERS SDK is not installed. Run: python -m pip install -r requirements.txt") from exc
        return fyersModel, data_ws.FyersDataSocket

    def begin_login(self) -> str:
        fyers_model, _ = self._sdk()
        self._oauth_state = secrets.token_urlsafe(18)
        self._session = fyers_model.SessionModel(
            client_id=self.client_id,
            secret_key=self.secret_key,
            redirect_uri=self.redirect_uri,
            response_type="code",
            state=self._oauth_state,
            grant_type="authorization_code",
        )
        return self._session.generate_authcode()

    def finish_login(self, authorization_response: str) -> str:
        if self._session is None:
            raise RuntimeError("Begin the FYERS login before exchanging the authorization code.")
        value = authorization_response.strip()
        parsed = parse_qs(urlparse(value).query)
        returned_state = (parsed.get("state") or [""])[0]
        if returned_state and not secrets.compare_digest(returned_state, self._oauth_state):
            raise ValueError("The FYERS redirect state did not match this login attempt. Start a new login.")
        code = (parsed.get("auth_code") or parsed.get("code") or [value])[0]
        if not code:
            raise ValueError("Paste the full redirected URL or only its auth_code value.")
        self._session.set_token(code)
        response = self._session.generate_token()
        if not isinstance(response, dict) or response.get("s") == "error" or not response.get("access_token"):
            message = response.get("message", "No access token returned") if isinstance(response, dict) else "Unexpected response"
            raise RuntimeError(f"FYERS token exchange failed: {message}")
        self._access_token = str(response["access_token"])
        fyers_model, _ = self._sdk()
        self._client = fyers_model.FyersModel(client_id=self.client_id, token=self._access_token, log_path="")
        return self._access_token

    def verify(self) -> str:
        if self._client is None:
            raise RuntimeError("FYERS login has not completed.")
        response = self._client.get_profile()
        if not isinstance(response, dict) or response.get("s") != "ok":
            raise RuntimeError(f"FYERS profile verification failed: {response}")
        profile = response.get("data", {})
        return str(profile.get("name") or profile.get("fy_id") or "FYERS account")

    def fetch_candles(self, symbol: str, start: date, end: date) -> list[Candle]:
        if self._client is None:
            raise RuntimeError("Authenticate before downloading candles.")
        request = {
            "symbol": _broker_symbol(symbol),
            "resolution": "1",
            "date_format": "1",
            "range_from": start.isoformat(),
            "range_to": end.isoformat(),
            "cont_flag": "1",
        }
        response = self._client.history(request)
        if not isinstance(response, dict) or response.get("s") != "ok":
            message = response.get("message", str(response)) if isinstance(response, dict) else str(response)
            raise RuntimeError(f"FYERS history failed for {symbol} ({start}–{end}): {message}")
        output: list[Candle] = []
        for row in response.get("candles", []):
            if len(row) < 6:
                continue
            output.append(Candle(
                symbol=symbol,
                timestamp=datetime.fromtimestamp(float(row[0]), tz=IST),
                open=float(row[1]), high=float(row[2]), low=float(row[3]), close=float(row[4]),
                volume=int(row[5]), source="fyers",
            ))
        return output

    def start_stream(self, symbols: list[str], on_tick: TickCallback, on_error: ErrorCallback,
                     index_symbols: list[str] | None = None,
                     on_index_tick: TickCallback | None = None,
                     on_depth: DepthCallback | None = None,
                     on_status: StatusCallback | None = None) -> None:
        if self._client is None or not self._access_token:
            raise RuntimeError("Authenticate before starting the FYERS Data Socket.")
        index_symbols = index_symbols or []
        subscription_count = len(symbols) + len(index_symbols)
        if subscription_count > self.max_stream_symbols:
            raise ValueError(f"Selected {len(symbols)} equities plus {len(index_symbols)} benchmark symbols, "
                             f"but the configured socket limit is {self.max_stream_symbols}.")
        if self._socket is not None:
            raise RuntimeError("FYERS stream is already running.")
        _, socket_class = self._sdk()
        index_keys = {symbol.upper() for symbol in index_symbols}

        def depth_snapshot(message: dict[str, Any]) -> OrderBookSnapshot | None:
            symbol = _get_field(message, "symbol", "s")
            stamp = _get_field(message, "exch_feed_time", "last_traded_time", "timestamp")
            if not symbol:
                return None
            # FYERS' documented depth payload may omit an exchange timestamp;
            # callback arrival time is then the safest available observation time.
            snapshot_time = _feed_datetime(stamp) if stamp is not None else datetime.now(IST)
            def levels(side: str, field: str) -> tuple[float, ...]:
                values = []
                for level in range(1, 6):
                    raw = _get_field(message, f"{side}_{field}{level}", f"{side}{field}{level}")
                    values.append(float(raw or 0))
                return tuple(values)
            return OrderBookSnapshot(
                symbol=_local_symbol(str(symbol)), timestamp=snapshot_time,
                bid_prices=levels("bid", "price"), bid_sizes=levels("bid", "size"),
                ask_prices=levels("ask", "price"), ask_sizes=levels("ask", "size"), source="fyers",
            )

        def on_message(message: Any) -> None:
            try:
                if not isinstance(message, dict):
                    return
                message_type = message.get("type")
                if message_type in {"cn", "sub"}:
                    return
                if message_type == "dp":
                    if on_depth:
                        snapshot = depth_snapshot(message)
                        if snapshot is not None:
                            on_depth(snapshot)
                    return
                if message_type not in {"sf", "if"}:
                    return
                symbol = _get_field(message, "symbol", "s")
                price = _get_field(message, "ltp", "last_traded_price")
                stamp = _get_field(message, "exch_feed_time", "last_traded_time", "timestamp")
                if not (symbol and price is not None and stamp is not None):
                    return
                cumulative = _get_field(message, "vol_traded_today", "volume_traded_today")
                quantity = _get_field(message, "last_traded_qty", "last_traded_quantity")
                tick = Tick(
                    symbol=_local_symbol(str(symbol)), timestamp=_feed_datetime(stamp), price=float(price),
                    cumulative_volume=int(cumulative) if cumulative is not None else None,
                    last_quantity=int(quantity) if quantity is not None else None,
                    session_open=float(_get_field(message, "open_price", "open"))
                    if _get_field(message, "open_price", "open") is not None else None,
                    source="fyers",
                )
                if tick.symbol.upper() in index_keys and on_index_tick:
                    on_index_tick(tick)
                else:
                    on_tick(tick)
            except Exception as exc:  # malformed provider messages must not kill the socket callback
                on_error(f"Could not normalize FYERS socket message: {exc}")

        def on_open() -> None:
            try:
                fyers_symbols = [_broker_symbol(symbol) for symbol in symbols]
                all_quote_symbols = fyers_symbols + [_broker_symbol(symbol) for symbol in index_symbols]
                self._socket.subscribe(symbols=all_quote_symbols, data_type="SymbolUpdate")
                if on_depth:
                    self._socket.subscribe(symbols=fyers_symbols, data_type="DepthUpdate")
                if on_status:
                    on_status("connected")
                self._socket.keep_running()
            except Exception as exc:
                if on_status:
                    on_status("error")
                on_error(f"FYERS subscription failed: {exc}")

        def on_close(message: Any) -> None:
            if on_status:
                on_status("disconnected")
            on_error(f"FYERS Data Socket closed: {message}")

        def on_socket_error(message: Any) -> None:
            if on_status:
                on_status("error")
            on_error(f"FYERS socket error: {message}")

        self._socket = socket_class(
            access_token=f"{self.client_id}:{self._access_token}",
            log_path="",
            litemode=False,
            write_to_file=False,
            reconnect=True,
            on_connect=on_open,
            on_close=on_close,
            on_error=on_socket_error,
            on_message=on_message,
            reconnect_retry=10,
        )
        self._socket_thread = threading.Thread(target=self._socket.connect, name="fyers-data-socket", daemon=True)
        self._socket_thread.start()

    def stop_stream(self) -> None:
        if self._socket is not None:
            socket = self._socket
            thread = self._socket_thread
            try:
                close = getattr(socket, "close_connection", None) or getattr(socket, "close", None)
                if close:
                    close()
            finally:
                self._socket = None
                self._socket_thread = None
                if thread and thread is not threading.current_thread():
                    thread.join(timeout=3)

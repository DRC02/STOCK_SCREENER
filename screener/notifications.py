"""Optional notifications. Journal first; a network failure never loses an alert."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request

from screener.engine import ScreeningEngine
from screener.models import AlertEvent


class Notifier:
    def __init__(self, telegram_token: str = "", telegram_chat_id: str = "", discord_webhook: str = "") -> None:
        self.telegram_token = telegram_token
        self.telegram_chat_id = telegram_chat_id
        self.discord_webhook = discord_webhook

    @staticmethod
    def _post(url: str, payload: bytes, content_type: str) -> None:
        request = urllib.request.Request(url, data=payload, headers={"Content-Type": content_type}, method="POST")
        with urllib.request.urlopen(request, timeout=8) as response:
            if response.status >= 300:
                raise RuntimeError(f"Notification endpoint returned HTTP {response.status}")

    def send(self, event: AlertEvent) -> list[str]:
        message = ScreeningEngine.event_message(event)
        errors: list[str] = []
        if self.discord_webhook:
            try:
                self._post(self.discord_webhook, json.dumps({"content": message}).encode(), "application/json")
            except (OSError, urllib.error.URLError, RuntimeError) as exc:
                errors.append(f"Discord: {exc}")
        if self.telegram_token and self.telegram_chat_id:
            try:
                url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
                body = urllib.parse.urlencode({"chat_id": self.telegram_chat_id, "text": message}).encode()
                self._post(url, body, "application/x-www-form-urlencoded")
            except (OSError, urllib.error.URLError, RuntimeError) as exc:
                errors.append(f"Telegram: {exc}")
        return errors

"""A very small Telegram Bot API client. Plain text only, so nothing needs escaping."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from pathlib import Path

import requests

API = "https://api.telegram.org"
MAX_TEXT = 4000  # Telegram allows 4096 characters per message
ATTEMPTS = 4


class TelegramError(RuntimeError):
    """A Telegram call failed. The message never contains the bot token."""


def chunks(text: str, size: int = MAX_TEXT) -> list[str]:
    """Split text into pieces Telegram accepts, breaking at new lines where possible."""
    text = text.strip() or "(empty)"
    parts: list[str] = []
    while len(text) > size:
        cut = text.rfind("\n", 0, size)
        if cut < size // 2:
            cut = size
        parts.append(text[:cut].rstrip())
        text = text[cut:].lstrip("\n")
    parts.append(text)
    return parts


class Telegram:
    def __init__(
        self,
        token: str,
        chat_id: str,
        session: requests.Session | None = None,
        api: str = API,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._base = f"{api}/bot{token}"
        self.chat_id = str(chat_id)
        self._session = session or requests.Session()
        self._sleep = sleep

    def call(self, method: str, data: dict | None = None, files: dict | None = None, timeout: float = 30):
        for attempt in range(ATTEMPTS):
            last = attempt == ATTEMPTS - 1
            try:
                resp = self._session.post(f"{self._base}/{method}", data=data, files=files, timeout=timeout)
            except requests.RequestException as exc:
                # Never show the request URL: it contains the bot token.
                if last:
                    raise TelegramError(f"{method}: network error ({type(exc).__name__})") from None
                self._sleep(2**attempt)
                continue

            try:
                payload = resp.json()
            except ValueError:
                payload = {"ok": False, "description": f"HTTP {resp.status_code}"}
            if payload.get("ok"):
                return payload.get("result")

            retry_after = (payload.get("parameters") or {}).get("retry_after")
            if not last and resp.status_code == 429 and retry_after:
                self._sleep(min(float(retry_after), 60))
                continue
            if not last and resp.status_code >= 500:
                self._sleep(2**attempt)
                continue
            raise TelegramError(f"{method}: {payload.get('description', resp.status_code)}")
        raise TelegramError(f"{method}: failed after {ATTEMPTS} attempts")  # pragma: no cover

    def send(self, text: str) -> None:
        for part in chunks(text):
            self.call(
                "sendMessage",
                data={
                    "chat_id": self.chat_id,
                    "text": part,
                    "link_preview_options": json.dumps({"is_disabled": True}),
                },
            )

    def send_file(self, path: Path, caption: str | None = None) -> None:
        content = Path(path).read_bytes()  # read once, so a retry sends the whole file again
        data = {"chat_id": self.chat_id}
        if caption:
            data["caption"] = caption[:1000]
        self.call("sendDocument", data=data, files={"document": (Path(path).name, content)}, timeout=120)

    def get_updates(self, offset: int | None, timeout: int = 50) -> list[dict]:
        data: dict = {"timeout": timeout, "allowed_updates": json.dumps(["message"])}
        if offset is not None:
            data["offset"] = offset
        return self.call("getUpdates", data=data, timeout=timeout + 15) or []

    def delete_webhook(self) -> None:
        self.call("deleteWebhook", data={"drop_pending_updates": "false"})

    def get_me(self) -> dict:
        return self.call("getMe") or {}

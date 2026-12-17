from __future__ import annotations

import dataclasses
import sys
from pathlib import Path

import pytest

from ops.config import load_settings


class FakeTelegram:
    """Records what would have been sent to Telegram."""

    def __init__(self, chat_id: str = "42"):
        self.chat_id = chat_id
        self.messages: list[str] = []
        self.files: list[tuple[str, str | None]] = []

    def send(self, text: str) -> None:
        self.messages.append(text)

    def send_file(self, path: Path, caption: str | None = None) -> None:
        self.files.append((Path(path).name, caption))

    def get_me(self) -> dict:
        return {"username": "test_bot"}


@pytest.fixture
def telegram() -> FakeTelegram:
    return FakeTelegram()


@pytest.fixture
def make_settings(tmp_path: Path):
    """Settings pointing at a temp data folder and a small Python script as 'the pipeline'."""

    def factory(script: str = "print('done')", **overrides):
        data = tmp_path / "data"
        data.mkdir(exist_ok=True)
        pipeline = tmp_path / "pipeline.py"
        pipeline.write_text(script, encoding="utf-8")
        settings = load_settings(
            {
                "COTPIPE_DATA_DIR": str(data),
                "COTPIPE_PIPELINE_CMD": f"{sys.executable} {pipeline}",
                "COTPIPE_PRESETS": '{"update": "update", "nofetch": "update --no-fetch"}',
                "COTPIPE_TIMEZONE": "Africa/Lagos",
            }
        )
        return dataclasses.replace(settings, **overrides)

    return factory

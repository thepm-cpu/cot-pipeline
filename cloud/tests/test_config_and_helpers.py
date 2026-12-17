from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
import requests

from ops.config import ConfigError, load_secrets, load_settings
from ops.telegram import Telegram, TelegramError, chunks
from ops.timeutil import fmt_duration, fmt_next, next_run

LAGOS = ZoneInfo("Africa/Lagos")


# ---------------------------------------------------------------- settings


def test_default_settings_match_the_laptop_schedule():
    s = load_settings({})
    assert s.schedule == ("11:15", "12:30", "23:30")
    assert s.command("update") == ["python", "/app/pipeline/pipeline.py", "update", "--yes"]
    assert s.command("nofetch")[-2:] == ["--no-fetch", "--yes"]
    assert s.zone_label == "Lagos time"


def test_bad_presets_json_is_a_clear_error():
    with pytest.raises(ConfigError, match="COTPIPE_PRESETS"):
        load_settings({"COTPIPE_PRESETS": "{not json"})


class FakeSSM:
    def __init__(self, values):
        self.values = values
        self.asked = []

    def get_parameters(self, Names, WithDecryption):
        assert WithDecryption is True
        self.asked += Names
        return {"Parameters": [{"Name": n, "Value": self.values[n]} for n in Names if n in self.values]}


def test_secrets_come_from_env_first_then_parameter_store():
    settings = load_settings({})
    ssm = FakeSSM({"/cotpipe/telegram_chat_id": "42", "/cotpipe/databento_api_key": "db"})
    secrets = load_secrets(settings, env={"TELEGRAM_BOT_TOKEN": "tok"}, ssm_client=ssm)
    assert secrets == {"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "42", "DATABENTO_API_KEY": "db"}
    assert "/cotpipe/telegram_bot_token" not in ssm.asked


def test_missing_or_placeholder_secrets_are_named():
    settings = load_settings({})
    ssm = FakeSSM({"/cotpipe/telegram_bot_token": "CHANGE_ME", "/cotpipe/telegram_chat_id": "42"})
    with pytest.raises(ConfigError) as err:
        load_secrets(settings, env={}, ssm_client=ssm)
    assert "/cotpipe/telegram_bot_token" in str(err.value)
    assert "/cotpipe/databento_api_key" in str(err.value)
    assert "/cotpipe/telegram_chat_id" not in str(err.value)


# ---------------------------------------------------------------- telegram


def test_long_text_is_split_at_line_breaks():
    text = "\n".join(f"line {i:04d}" for i in range(1000))
    parts = chunks(text, size=500)
    assert all(len(p) <= 500 for p in parts)
    assert "\n".join(parts) == text


class FakeResponse:
    def __init__(self, status, payload):
        self.status_code = status
        self._payload = payload

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def post(self, url, **kwargs):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_rate_limits_are_waited_out():
    session = FakeSession(
        [
            FakeResponse(429, {"ok": False, "parameters": {"retry_after": 3}}),
            FakeResponse(200, {"ok": True, "result": {"username": "bot"}}),
        ]
    )
    waits = []
    tg = Telegram("SECRET-TOKEN", "42", session=session, sleep=waits.append)
    assert tg.get_me() == {"username": "bot"}
    assert waits == [3.0]


def test_network_errors_never_show_the_token():
    error = requests.ConnectionError("https://api.telegram.org/botSECRET-TOKEN/getMe failed")
    session = FakeSession([error] * 4)
    tg = Telegram("SECRET-TOKEN", "42", session=session, sleep=lambda s: None)
    with pytest.raises(TelegramError) as err:
        tg.get_me()
    assert "SECRET-TOKEN" not in str(err.value)
    assert err.value.__cause__ is None


# ---------------------------------------------------------------- time


def test_next_run_later_today_and_tomorrow():
    times = ("11:15", "12:30", "23:30")
    morning = datetime(2026, 10, 27, 9, 0, tzinfo=LAGOS)
    late = datetime(2026, 10, 27, 23, 45, tzinfo=LAGOS)
    assert fmt_next(next_run(morning, times), morning) == "today at 11:15"
    assert fmt_next(next_run(late, times), late) == "tomorrow at 11:15"


@pytest.mark.parametrize(("seconds", "text"), [(5, "5s"), (75, "1m 15s"), (3600, "1h 00m"), (3725, "1h 02m")])
def test_durations_read_naturally(seconds, text):
    assert fmt_duration(seconds) == text

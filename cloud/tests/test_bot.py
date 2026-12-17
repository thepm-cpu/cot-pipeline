from __future__ import annotations

import json
import os
import sys
import time

import pytest

from ops.bot import Bot
from ops.run import release, try_lock

NOW = 1_800_000_000.0  # a fixed "now" for the tests


def message(text: str, chat_id: int = 42, date: float = NOW) -> dict:
    return {"chat": {"id": chat_id}, "text": text, "date": int(date)}


@pytest.fixture
def spawned():
    return []


@pytest.fixture
def bot(make_settings, telegram, spawned):
    def spawn(cmd):
        spawned.append(cmd)

        class Done:
            def poll(self):
                return 0

        return Done()

    return Bot(make_settings(), telegram, spawn=spawn, clock=lambda: NOW)


def test_messages_from_other_chats_are_ignored(bot, telegram, spawned):
    bot.handle(message("/run", chat_id=999))
    assert telegram.messages == []
    assert spawned == []


def test_help_lists_every_preset(bot, telegram):
    bot.handle(message("/help"))
    assert "/run - get new data" in telegram.messages[0]
    assert "/run nofetch" in telegram.messages[0]


def test_run_starts_the_runner_with_the_preset(bot, telegram, spawned):
    bot.handle(message("/run nofetch"))
    assert spawned == [[sys.executable, "-m", "ops.run", "nofetch", "--trigger", "telegram"]]
    assert telegram.messages[-1].startswith("Started /run nofetch")


def test_bot_username_suffix_is_accepted(bot, spawned):
    bot.handle(message("/run@cot_pipeline_bot"))
    assert spawned[0][3] == "update"


def test_unknown_preset_is_refused(bot, telegram, spawned):
    bot.handle(message("/run rm -rf"))
    assert spawned == []
    assert "I don't know 'rm -rf'" in telegram.messages[0]


def test_run_is_refused_while_another_is_going(bot, telegram, spawned):
    held = try_lock(bot.s.lock_path)
    try:
        bot.handle(message("/run"))
    finally:
        release(held)
    assert spawned == []
    assert "already going" in telegram.messages[0]


def test_old_run_commands_are_skipped(bot, telegram, spawned):
    bot.handle(message("/run", date=NOW - 3600))
    assert spawned == []
    assert "while I was offline" in telegram.messages[0]


def test_plain_text_gets_a_hint(bot, telegram):
    bot.handle(message("hello"))
    assert telegram.messages == ["Send /help to see what I can do."]


def test_status_shows_the_last_run_and_the_next_one(bot, telegram):
    bot.s.status_path.write_text(
        json.dumps(
            {
                "running": None,
                "last": {
                    "result": "failed",
                    "trigger": "schedule",
                    "preset": "update",
                    "finished_at": NOW,
                    "duration_s": 75,
                },
                "last_success_at": NOW - 86400,
            }
        )
    )
    bot.handle(message("/status"))
    text = telegram.messages[0]
    assert "❌ Last run: update, scheduled" in text
    assert "took 1m 15s" in text
    assert "Last success:" in text
    assert "Next scheduled run:" in text and "(Lagos time)" in text


def test_status_flags_a_run_that_was_cut_off(bot, telegram):
    bot.s.status_path.write_text(
        json.dumps({"running": {"started_at": NOW, "trigger": "schedule", "preset": "update"}})
    )
    bot.handle(message("/status"))
    assert "cut off" in telegram.messages[0]


def test_latest_sends_the_three_newest_tables(bot, telegram):
    tables = bot.s.data_dir / "tables"
    tables.mkdir()
    for i, name in enumerate(["AUD", "CAD", "EUR", "JPY"]):
        path = tables / f"{name}_weekly.csv"
        path.write_text("x")
        stamp = time.time() - 1000 + i
        os.utime(path, (stamp, stamp))
    bot.handle(message("/latest"))
    assert [name for name, _ in telegram.files] == ["JPY_weekly.csv", "EUR_weekly.csv", "CAD_weekly.csv"]


def test_latest_without_results(bot, telegram):
    bot.handle(message("/latest"))
    assert telegram.messages == ["No results yet."]


def test_log_sends_the_end_of_the_newest_log(bot, telegram):
    bot.s.log_dir.mkdir()
    (bot.s.log_dir / "20260101-000000-schedule-update.log").write_text("old\n")
    (bot.s.log_dir / "20260102-000000-schedule-update.log").write_text("line 1\nline 2\n")
    bot.handle(message("/log"))
    assert telegram.messages[0].startswith("20260102-000000-schedule-update.log")
    assert "line 2" in telegram.messages[0]

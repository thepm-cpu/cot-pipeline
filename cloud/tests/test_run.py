from __future__ import annotations

import json
import os

import pytest

from ops.config import ConfigError
from ops.run import (
    EXIT_ERROR,
    EXIT_OK,
    EXIT_PIPELINE_FAILED,
    EXIT_TIMEOUT,
    changed,
    release,
    run_checks,
    run_once,
    try_lock,
)

WRITES_WEEKLY_TABLE = """
import pathlib, sys
pathlib.Path('tables').mkdir(exist_ok=True)
pathlib.Path('tables/EUR_weekly.csv').write_text('week,delta\\n1,2\\n')
print('EUR: delta flipped to +')
print('args:', ' '.join(sys.argv[1:]))
"""


def test_lock_is_exclusive(tmp_path):
    first = try_lock(tmp_path / "x.lock")
    assert first is not None
    assert try_lock(tmp_path / "x.lock") is None
    release(first)
    second = try_lock(tmp_path / "x.lock")
    assert second is not None
    release(second)


def test_changed_lists_new_and_modified_files_newest_first():
    before = {"a.csv": (1, 10), "b.csv": (2, 10)}
    after = {"a.csv": (1, 10), "b.csv": (5, 11), "c.csv": (9, 3)}
    assert changed(before, after) == ["c.csv", "b.csv"]


def test_successful_run_reports_and_sends_new_tables(make_settings, telegram):
    settings = make_settings(WRITES_WEEKLY_TABLE)

    code = run_once(settings, "nofetch", "telegram", telegram)

    assert code == EXIT_OK
    assert telegram.messages[0].startswith("✅ Pipeline nofetch finished")
    assert "EUR: delta flipped to +" in telegram.messages[0]
    assert "args: update --no-fetch" in telegram.messages[0]
    assert telegram.files == [("EUR_weekly.csv", "tables/EUR_weekly.csv")]
    status = json.loads(settings.status_path.read_text())
    assert status["running"] is None
    assert status["last"]["result"] == "ok"
    assert status["last_success_at"] == status["last"]["finished_at"]
    assert len(list(settings.log_dir.glob("*.log"))) == 1


def test_failed_run_reports_the_end_of_the_log(make_settings, telegram):
    settings = make_settings("print('fetching EUR'); print('HTTP 403 from CFTC'); raise SystemExit(2)")

    code = run_once(settings, "update", "schedule", telegram)

    assert code == EXIT_PIPELINE_FAILED
    assert "FAILED (exit code 2)" in telegram.messages[0]
    assert "HTTP 403 from CFTC" in telegram.messages[0]
    status = json.loads(settings.status_path.read_text())
    assert status["last"]["result"] == "failed"
    assert status.get("last_success_at") is None


def test_run_is_stopped_at_the_time_limit(make_settings, telegram):
    settings = make_settings("import time; print('working'); time.sleep(30)", run_timeout_s=1)

    code = run_once(settings, "update", "schedule", telegram)

    assert code == EXIT_TIMEOUT
    assert "was stopped" in telegram.messages[0]


def test_quiet_scheduled_run_with_no_new_results_sends_nothing(make_settings, telegram):
    settings = make_settings("print('nothing new')")
    assert run_once(settings, "update", "schedule", telegram) == EXIT_OK
    assert telegram.messages == []


def test_manual_run_with_no_new_results_still_reports(make_settings, telegram):
    settings = make_settings("print('nothing new')")
    assert run_once(settings, "update", "telegram", telegram) == EXIT_OK
    assert "No new results this time." in telegram.messages[0]


def test_second_run_is_skipped_while_one_is_going(make_settings, telegram):
    settings = make_settings()
    held = try_lock(settings.lock_path)
    try:
        assert run_once(settings, "update", "telegram", telegram) == EXIT_OK
    finally:
        release(held)
    assert "already going" in telegram.messages[0]


def test_backup_failure_is_reported_but_the_run_still_counts(make_settings, telegram):
    class BrokenStorage:
        def backup(self, data_dir):
            raise OSError("no network")

    settings = make_settings(WRITES_WEEKLY_TABLE)
    assert run_once(settings, "update", "schedule", telegram, storage=BrokenStorage()) == EXIT_OK
    assert "Backup to S3 failed (OSError)" in telegram.messages[0]


def test_secrets_reach_the_pipeline_but_not_the_log(make_settings, telegram):
    script = "import os; print('key set:', bool(os.environ.get('DATABENTO_API_KEY')))"
    settings = make_settings(script)
    run_once(settings, "update", "telegram", telegram, extra_env={"DATABENTO_API_KEY": "db-secret"})
    log_text = next(settings.log_dir.glob("*.log")).read_text()
    assert "key set: True" in log_text
    assert "db-secret" not in log_text


def test_unknown_preset_is_refused(make_settings, telegram):
    with pytest.raises(ConfigError):
        run_once(make_settings(), "delete-everything", "telegram", telegram)


def test_checks_fail_when_secrets_are_still_placeholders(make_settings, capsys, monkeypatch):
    for key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "DATABENTO_API_KEY"):
        monkeypatch.delenv(key, raising=False)

    class FakeSSM:
        def get_parameters(self, Names, WithDecryption):
            return {"Parameters": [{"Name": name, "Value": "CHANGE_ME"} for name in Names]}

    code = run_checks(make_settings(), ssm_client=FakeSSM())
    out = capsys.readouterr().out
    assert code == EXIT_ERROR
    assert "FAIL secrets" in out
    assert "OK   data folder" in out


def test_checks_pass_when_everything_is_set(make_settings, capsys, monkeypatch, telegram):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "t")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    monkeypatch.setenv("DATABENTO_API_KEY", "d")

    code = run_checks(make_settings(), telegram_cls=lambda token, chat: telegram)
    assert code == EXIT_OK, capsys.readouterr().out


def test_old_logs_are_trimmed(make_settings, telegram, monkeypatch):
    import ops.run

    monkeypatch.setattr(ops.run, "KEEP_LOGS", 2)
    settings = make_settings()
    settings.log_dir.mkdir(parents=True)
    for i in range(5):
        (settings.log_dir / f"2026010{i}-000000-schedule-update.log").write_text("x")
    ops.run.rotate_logs(settings.log_dir, keep=2)
    assert sorted(os.listdir(settings.log_dir)) == [
        "20260103-000000-schedule-update.log",
        "20260104-000000-schedule-update.log",
    ]

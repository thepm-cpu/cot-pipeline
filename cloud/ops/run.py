"""Run the pipeline once: take the lock, run it, keep a log, report on Telegram, back up to S3.

Usage:
    python -m ops.run [preset] [--trigger schedule|telegram|github|manual]
    python -m ops.run --check      # check settings, secrets, Telegram and S3, then exit

Exit codes (systemd uses them):
    0  success, or skipped because another run was in progress
    3  the pipeline failed (already reported on Telegram)
    4  the pipeline ran past the time limit (already reported on Telegram)
    1  anything else (systemd's OnFailure alert takes over)
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

from .config import ConfigError, Settings, load_secrets, load_settings
from .storage import S3Storage, write_atomic
from .telegram import Telegram, TelegramError
from .timeutil import fmt_duration, fmt_when, stamp

EXIT_OK, EXIT_ERROR, EXIT_PIPELINE_FAILED, EXIT_TIMEOUT = 0, 1, 3, 4
EXIT_CODES = {"ok": EXIT_OK, "failed": EXIT_PIPELINE_FAILED, "timeout": EXIT_TIMEOUT}
TRIGGERS = {
    "schedule": "scheduled",
    "telegram": "from Telegram",
    "github": "from GitHub",
    "manual": "started by hand",
}
MAX_FILES_SENT = 5
KEEP_LOGS = 60


# ---------------------------------------------------------------- locking


def try_lock(path: Path) -> int | None:
    """Take the run lock without waiting. Returns a file descriptor, or None if it is taken."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_CREAT, 0o664)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def release(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)


def is_running(path: Path) -> bool:
    fd = try_lock(path)
    if fd is None:
        return True
    release(fd)
    return False


# ---------------------------------------------------------------- files and status


def snapshot(data_dir: Path, patterns: tuple[str, ...]) -> dict[str, tuple[int, int]]:
    """Result files and their (mtime, size), keyed by path relative to data_dir."""
    found: dict[str, tuple[int, int]] = {}
    for pattern in patterns:
        for path in data_dir.glob(pattern):
            if path.is_file():
                st = path.stat()
                found[path.relative_to(data_dir).as_posix()] = (st.st_mtime_ns, st.st_size)
    return found


def changed(before: dict, after: dict) -> list[str]:
    """Files that are new or different, newest first."""
    names = [name for name, sig in after.items() if before.get(name) != sig]
    return sorted(names, key=lambda name: after[name][0], reverse=True)


def read_status(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


def write_status(path: Path, data: dict) -> None:
    write_atomic(path, json.dumps(data, indent=2))


def tail(path: Path, lines: int = 25) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return "".join(deque(fh, maxlen=lines)).strip()
    except FileNotFoundError:
        return ""


def rotate_logs(log_dir: Path, keep: int = KEEP_LOGS) -> None:
    logs = sorted(log_dir.glob("*.log"))
    for old in logs[:-keep] if keep else logs:
        old.unlink(missing_ok=True)


# ---------------------------------------------------------------- running


def execute(cmd: list[str], cwd: Path, env: dict, log_path: Path, timeout_s: int) -> tuple[int, bool]:
    """Run cmd, copying its output to log_path and stdout. Returns (exit code, timed out)."""
    with open(log_path, "w", encoding="utf-8", errors="replace") as log:
        log.write(f"$ {' '.join(cmd)}\n")
        log.flush()
        proc = subprocess.Popen(
            cmd,
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )

        def pump() -> None:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                log.write(line)
                log.flush()
                sys.stdout.write(line)
                sys.stdout.flush()

        reader = threading.Thread(target=pump, daemon=True)
        reader.start()
        try:
            code, timed_out = proc.wait(timeout=timeout_s), False
        except subprocess.TimeoutExpired:
            proc.kill()
            code, timed_out = proc.wait(), True
        reader.join(timeout=10)
        if timed_out:
            log.write(f"\n[stopped after {timeout_s // 60} minutes: time limit reached]\n")
    return code, timed_out


def format_report(run: dict, log_tail: str, tz: str, backup_note: str | None = None) -> str:
    who = TRIGGERS.get(run["trigger"], run["trigger"])
    line2 = f"{who} · took {fmt_duration(run['duration_s'])} · {fmt_when(run['finished_at'], tz)}"
    if run["result"] == "ok":
        files = run["changed_files"]
        head = f"✅ Pipeline {run['preset']} finished"
        body = (
            f"New or updated results: {len(files)} file(s), sent below."
            if files
            else "No new results this time."
        )
        tail_title = "Last lines of the output:"
    elif run["result"] == "timeout":
        head = f"⏱️ Pipeline {run['preset']} was stopped after {run['timeout_min']} minutes"
        body = "It ran past the time limit. Send /log to see more, or /run to try again."
        tail_title = "Last lines of the log:"
    else:
        head = f"❌ Pipeline {run['preset']} FAILED (exit code {run['exit_code']})"
        body = "Send /log to see more, or /run to try again."
        tail_title = "Last lines of the log:"

    parts = [head, line2, body]
    if backup_note:
        parts.append(f"⚠️ {backup_note}")
    if log_tail:
        parts += ["", tail_title, log_tail]
    return "\n".join(parts)


def should_notify(run: dict, quiet_schedule: bool) -> bool:
    if run["result"] != "ok" or run["changed_files"]:
        return True
    return not (run["trigger"] == "schedule" and quiet_schedule)


def run_once(
    settings: Settings,
    preset: str,
    trigger: str,
    telegram: Telegram | None,
    storage: S3Storage | None = None,
    extra_env: dict | None = None,
    clock=time.time,
) -> int:
    cmd = settings.command(preset)  # raises ConfigError for an unknown preset
    fd = try_lock(settings.lock_path)
    if fd is None:
        print("Another run is in progress, so this one was skipped.")
        if telegram is not None and trigger in ("telegram", "github"):
            telegram.send(
                "Another run was already going, so I skipped this one. Its result will come shortly."
            )
        return EXIT_OK
    try:
        settings.log_dir.mkdir(parents=True, exist_ok=True)
        started = clock()
        log_path = settings.log_dir / f"{stamp(started, settings.timezone)}-{trigger}-{preset}.log"
        status = read_status(settings.status_path)
        status["running"] = {"started_at": started, "trigger": trigger, "preset": preset}
        write_status(settings.status_path, status)

        before = snapshot(settings.data_dir, settings.result_globs)
        env = {**os.environ, **(extra_env or {}), "PYTHONUNBUFFERED": "1"}
        code, timed_out = execute(cmd, settings.work_dir, env, log_path, settings.run_timeout_s)
        finished = clock()
        files = changed(before, snapshot(settings.data_dir, settings.result_globs))

        result = "timeout" if timed_out else ("ok" if code == 0 else "failed")
        run = {
            "result": result,
            "exit_code": code,
            "trigger": trigger,
            "preset": preset,
            "started_at": started,
            "finished_at": finished,
            "duration_s": round(finished - started, 1),
            "changed_files": files,
            "log": log_path.name,
            "timeout_min": settings.run_timeout_s // 60,
            "version": settings.version,
        }
        status = {
            "running": None,
            "last": run,
            "last_success_at": finished if result == "ok" else status.get("last_success_at"),
        }
        write_status(settings.status_path, status)
        rotate_logs(settings.log_dir)

        backup_note = None
        if storage is not None:
            try:
                count = storage.backup(settings.data_dir)
                print(f"Backed up {count} changed file(s) to S3.")
            except Exception as exc:  # a failed backup must not hide the run result
                backup_note = (
                    f"Backup to S3 failed ({type(exc).__name__}). The results are still on the server."
                )
                print(backup_note, file=sys.stderr)

        if telegram is not None and should_notify(run, settings.quiet_schedule):
            lines = 12 if result == "ok" else 25
            telegram.send(format_report(run, tail(log_path, lines), settings.timezone, backup_note))
            for name in files[:MAX_FILES_SENT]:
                telegram.send_file(settings.data_dir / name, caption=name)
        return EXIT_CODES[result]
    finally:
        release(fd)


# ---------------------------------------------------------------- checks


def run_checks(settings: Settings, ssm_client=None, s3_client=None, telegram_cls=Telegram) -> int:
    """Check everything a run needs. Prints one line per check; returns 0 only if all pass."""
    failures = 0

    def report(name: str, passed: bool, detail: str = "") -> None:
        nonlocal failures
        failures += 0 if passed else 1
        print(f"{'OK  ' if passed else 'FAIL'} {name}" + (f": {detail}" if detail else ""))

    try:
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        probe = settings.data_dir / ".write-test"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
        report("data folder", True, str(settings.data_dir))
    except OSError as exc:
        report("data folder", False, f"{settings.data_dir}: {exc.strerror}")

    script = next((Path(arg) for arg in settings.pipeline_cmd if arg.endswith(".py")), None)
    if script is not None:
        report("pipeline script", script.exists(), str(script) if script.exists() else f"{script} not found")

    secrets = None
    try:
        secrets = load_secrets(settings, ssm_client=ssm_client)
        report("secrets", True, "all set")
    except ConfigError as exc:
        report("secrets", False, str(exc))
    except Exception as exc:  # e.g. no AWS permission
        report("secrets", False, f"could not read Parameter Store ({type(exc).__name__})")

    if secrets:
        try:
            me = telegram_cls(secrets["TELEGRAM_BOT_TOKEN"], secrets["TELEGRAM_CHAT_ID"]).get_me()
            report("telegram", True, f"bot @{me.get('username', '?')}")
        except TelegramError as exc:
            report("telegram", False, str(exc))

    if settings.s3_bucket:
        try:
            if s3_client is None:
                import boto3

                s3_client = boto3.client("s3", region_name=settings.aws_region)
            s3_client.head_bucket(Bucket=settings.s3_bucket)
            report("s3 bucket", True, settings.s3_bucket)
        except Exception as exc:
            report("s3 bucket", False, f"{settings.s3_bucket} ({type(exc).__name__})")
    else:
        report("s3 bucket", True, "not set, backups are off")

    return EXIT_OK if failures == 0 else EXIT_ERROR


# ---------------------------------------------------------------- entry point


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ops.run", description="Run the COT pipeline once.")
    parser.add_argument("preset", nargs="?", default="update", help="which preset to run (default: update)")
    parser.add_argument("--trigger", choices=sorted(TRIGGERS), default="manual")
    parser.add_argument("--check", action="store_true", help="check settings, secrets, Telegram and S3")
    args = parser.parse_args(argv)

    try:
        settings = load_settings()
        if args.check:
            return run_checks(settings)
        settings.preset_args(args.preset)
        secrets = load_secrets(settings)
    except ConfigError as exc:
        print(f"Settings problem: {exc}", file=sys.stderr)
        return EXIT_ERROR

    telegram = Telegram(secrets["TELEGRAM_BOT_TOKEN"], secrets["TELEGRAM_CHAT_ID"])
    storage = (
        S3Storage(settings.s3_bucket, settings.s3_prefix, region=settings.aws_region)
        if settings.s3_bucket
        else None
    )
    extra_env = {"DATABENTO_API_KEY": secrets["DATABENTO_API_KEY"]}
    return run_once(settings, args.preset, args.trigger, telegram, storage, extra_env)


if __name__ == "__main__":
    sys.exit(main())

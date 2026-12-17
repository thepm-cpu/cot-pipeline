"""Telegram bot: run the pipeline and see results from your phone.

It long-polls Telegram, so the server needs no open ports, and it only answers
the one chat ID stored in Parameter Store. Runs it starts go through the same
lock as scheduled runs, so two runs never overlap.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

from .config import TELEGRAM_ONLY, ConfigError, Settings, load_secrets, load_settings
from .run import TRIGGERS, is_running, read_status, tail
from .telegram import Telegram, TelegramError
from .timeutil import fmt_duration, fmt_next, fmt_when, next_run, now

STALE_AFTER_S = 600  # a /run older than this was sent while the bot was offline
LATEST_COUNT = 3
PRESET_HELP = {
    "update": "get new data and update the tables",
    "nofetch": "rebuild the tables from data already here (no Databento cost)",
    "retry": "try again for days that failed before",
}


def run_label(preset: str) -> str:
    return "/run" if preset == "update" else f"/run {preset}"


class Bot:
    def __init__(self, settings: Settings, telegram: Telegram, spawn=subprocess.Popen, clock=time.time):
        self.s = settings
        self.tg = telegram
        self._spawn = spawn
        self._clock = clock
        self._children: list = []

    # ------------------------------------------------------------ commands

    def help_text(self) -> str:
        lines = ["Commands:"]
        for preset in self.s.presets:
            lines.append(f"{run_label(preset)} - {PRESET_HELP.get(preset, 'run ' + preset)}")
        lines += [
            "/status - last run, next run and disk space",
            "/latest - send the newest weekly tables",
            "/log - the end of the latest run log",
            "/help - this list",
        ]
        return "\n".join(lines)

    def cmd_help(self, _arg: str = "") -> None:
        self.tg.send(self.help_text())

    def cmd_run(self, arg: str) -> None:
        preset = arg.lower() or "update"
        if preset not in self.s.presets:
            options = ", ".join(run_label(p) for p in self.s.presets)
            self.tg.send(f"I don't know '{preset}'. Use one of: {options}")
            return
        if is_running(self.s.lock_path):
            self.tg.send("A run is already going. I'll message you when it's done.")
            return
        self._children.append(self._spawn([sys.executable, "-m", "ops.run", preset, "--trigger", "telegram"]))
        self.tg.send(f"Started {run_label(preset)}. I'll message you when it's done.")

    def cmd_status(self, _arg: str = "") -> None:
        tz = self.s.timezone
        status = read_status(self.s.status_path)
        lines = []

        running = status.get("running")
        if running and is_running(self.s.lock_path):
            who = TRIGGERS.get(running["trigger"], running["trigger"])
            lines.append(
                f"🔄 Running now: {running['preset']} ({who}), since {fmt_when(running['started_at'], tz)}"
            )
        elif running:
            lines.append("⚠️ The last run was cut off before it finished (server restart?).")

        last = status.get("last")
        if last:
            icon = {"ok": "✅", "failed": "❌", "timeout": "⏱️"}.get(last["result"], "•")
            who = TRIGGERS.get(last["trigger"], last["trigger"])
            lines.append(
                f"{icon} Last run: {last['preset']}, {who}, {fmt_when(last['finished_at'], tz)}, "
                f"took {fmt_duration(last['duration_s'])}"
            )
        else:
            lines.append("No runs yet.")
        if status.get("last_success_at") and (not last or last["result"] != "ok"):
            lines.append(f"Last success: {fmt_when(status['last_success_at'], tz)}")

        current = now(tz)
        upcoming = next_run(current, self.s.schedule)
        if upcoming:
            lines.append(f"⏰ Next scheduled run: {fmt_next(upcoming, current)} ({self.s.zone_label})")
        try:
            free_gb = shutil.disk_usage(self.s.data_dir).free / 1e9
            lines.append(f"💾 Disk free: {free_gb:.1f} GB")
        except OSError:
            pass
        lines.append(f"Version: {self.s.version[:7]}")
        self.tg.send("\n".join(lines))

    def cmd_latest(self, _arg: str = "") -> None:
        found: set[Path] = set()
        for pattern in self.s.result_globs:
            found.update(p for p in self.s.data_dir.glob(pattern) if p.is_file())
        if not found:
            self.tg.send("No results yet.")
            return
        newest = sorted(found, key=lambda p: p.stat().st_mtime, reverse=True)[:LATEST_COUNT]
        self.tg.send(f"Newest results ({len(newest)}):")
        for path in newest:
            name = path.relative_to(self.s.data_dir).as_posix()
            self.tg.send_file(path, caption=f"{name} · {fmt_when(path.stat().st_mtime, self.s.timezone)}")

    def cmd_log(self, _arg: str = "") -> None:
        logs = sorted(self.s.log_dir.glob("*.log")) if self.s.log_dir.exists() else []
        if not logs:
            self.tg.send("No logs yet.")
            return
        self.tg.send(f"{logs[-1].name}\n\n{tail(logs[-1], 40) or '(empty)'}")

    # ------------------------------------------------------------ dispatch

    def handle(self, message: dict) -> None:
        chat_id = str((message.get("chat") or {}).get("id"))
        if chat_id != self.tg.chat_id:
            print(f"Ignored a message from chat {chat_id}: not the allowed chat.", flush=True)
            return
        text = (message.get("text") or "").strip()
        if not text.startswith("/"):
            self.tg.send("Send /help to see what I can do.")
            return

        word, _, arg = text.partition(" ")
        command = word[1:].split("@", 1)[0].lower()
        handlers = {
            "start": self.cmd_help,
            "help": self.cmd_help,
            "run": self.cmd_run,
            "status": self.cmd_status,
            "latest": self.cmd_latest,
            "log": self.cmd_log,
        }
        handler = handlers.get(command)
        if handler is None:
            self.tg.send(f"I don't know /{command}. Send /help for the list.")
            return
        sent_at = message.get("date", self._clock())
        if command == "run" and self._clock() - sent_at > STALE_AFTER_S:
            self.tg.send(
                "That /run was sent while I was offline, so I skipped it. Send it again if you still need it."
            )
            return
        handler(arg.strip())

    def reap(self) -> None:
        """Collect finished runs so they don't linger as zombie processes."""
        self._children = [child for child in self._children if child.poll() is None]

    def poll_forever(self) -> None:
        self.tg.delete_webhook()
        if self.s.announce_start:
            self.tg.send(f"🤖 Bot is online (version {self.s.version[:7]}). Send /help for commands.")
        offset = None
        backoff = 1
        while True:
            self.reap()
            try:
                updates = self.tg.get_updates(offset)
                backoff = 1
            except TelegramError as exc:
                print(f"Telegram error: {exc}. Retrying in {backoff}s.", flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
                continue
            for update in updates:
                offset = update["update_id"] + 1
                message = update.get("message")
                if not message:
                    continue
                try:
                    self.handle(message)
                except Exception as exc:
                    traceback.print_exc()
                    try:
                        self.tg.send(f"Something went wrong ({type(exc).__name__}). Check the server logs.")
                    except TelegramError:
                        pass


def main() -> int:
    try:
        settings = load_settings()
        secrets = load_secrets(settings, required=TELEGRAM_ONLY)
    except ConfigError as exc:
        print(f"Settings problem: {exc}", file=sys.stderr, flush=True)
        time.sleep(30)  # don't restart in a tight loop while secrets are missing
        return 1
    bot = Bot(settings, Telegram(secrets["TELEGRAM_BOT_TOKEN"], secrets["TELEGRAM_CHAT_ID"]))
    try:
        bot.poll_forever()
    except KeyboardInterrupt:
        return 0
    return 0  # pragma: no cover


if __name__ == "__main__":
    sys.exit(main())

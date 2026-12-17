"""Settings for the runner and the Telegram bot.

Plain settings come from environment variables (on the server they live in
/opt/cotpipe/cotpipe.env, written by Terraform). Secrets - the Telegram token,
the Telegram chat ID and the Databento key - are read from AWS SSM Parameter
Store when they are not already in the environment, so they never live in the
code, the Docker image or the Terraform state.
"""

from __future__ import annotations

import json
import os
import shlex
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

# Environment variable -> parameter name under COTPIPE_SSM_PREFIX.
SECRETS = {
    "TELEGRAM_BOT_TOKEN": "telegram_bot_token",
    "TELEGRAM_CHAT_ID": "telegram_chat_id",
    "DATABENTO_API_KEY": "databento_api_key",
}
TELEGRAM_ONLY = ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID")
PLACEHOLDER = "CHANGE_ME"

# Named ways to run the pipeline. Telegram's /run and the GitHub "run-now"
# workflow can only choose one of these names; they never pass raw arguments.
DEFAULT_PRESETS = {
    "update": "update --yes",
    "nofetch": "update --no-fetch --yes",
    "retry": "update --repair-oi --yes",
}


class ConfigError(RuntimeError):
    """A setting or a secret is missing or wrong."""


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    work_dir: Path
    pipeline_cmd: tuple[str, ...]
    presets: dict[str, tuple[str, ...]]
    result_globs: tuple[str, ...]
    run_timeout_s: int
    schedule: tuple[str, ...]
    timezone: str
    quiet_schedule: bool
    s3_bucket: str | None
    s3_prefix: str
    ssm_prefix: str
    aws_region: str | None
    version: str
    announce_start: bool

    def preset_args(self, name: str) -> tuple[str, ...]:
        try:
            return self.presets[name]
        except KeyError:
            choices = ", ".join(self.presets)
            raise ConfigError(f"Unknown preset {name!r}. Choose one of: {choices}") from None

    def command(self, preset: str) -> list[str]:
        return [*self.pipeline_cmd, *self.preset_args(preset)]

    @property
    def lock_path(self) -> Path:
        return self.data_dir / ".cotpipe.lock"

    @property
    def status_path(self) -> Path:
        return self.data_dir / "status.json"

    @property
    def log_dir(self) -> Path:
        return self.data_dir / "logs"

    @property
    def zone_label(self) -> str:
        """'Lagos time' for 'Africa/Lagos'."""
        return self.timezone.rsplit("/", 1)[-1].replace("_", " ") + " time"


def _bool(value: str | None, default: bool) -> bool:
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _split(value: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in value.split(",") if part.strip())


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    env = os.environ if env is None else env
    data_dir = Path(env.get("COTPIPE_DATA_DIR", "/data"))

    raw_presets = env.get("COTPIPE_PRESETS")
    try:
        preset_source = json.loads(raw_presets) if raw_presets else DEFAULT_PRESETS
    except ValueError as exc:
        raise ConfigError(f"COTPIPE_PRESETS is not valid JSON: {exc}") from None
    presets = {str(name): tuple(shlex.split(str(args))) for name, args in preset_source.items()}
    if not presets:
        raise ConfigError("COTPIPE_PRESETS must define at least one preset")

    return Settings(
        data_dir=data_dir,
        work_dir=Path(env.get("COTPIPE_WORK_DIR", str(data_dir))),
        pipeline_cmd=tuple(shlex.split(env.get("COTPIPE_PIPELINE_CMD", "python /app/pipeline/pipeline.py"))),
        presets=presets,
        result_globs=_split(env.get("COTPIPE_RESULT_GLOBS", "**/*weekly*.csv")),
        run_timeout_s=int(env.get("COTPIPE_RUN_TIMEOUT_MIN", "60")) * 60,
        schedule=_split(env.get("COTPIPE_SCHEDULE", "11:15,12:30,23:30")),
        timezone=env.get("COTPIPE_TIMEZONE", "Africa/Lagos"),
        quiet_schedule=_bool(env.get("COTPIPE_QUIET_SCHEDULE"), True),
        s3_bucket=env.get("COTPIPE_S3_BUCKET") or None,
        s3_prefix=env.get("COTPIPE_S3_PREFIX", "data/"),
        ssm_prefix=env.get("COTPIPE_SSM_PREFIX", "/cotpipe").rstrip("/"),
        aws_region=env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or None,
        version=env.get("COTPIPE_VERSION", "dev"),
        announce_start=_bool(env.get("COTPIPE_ANNOUNCE_START"), True),
    )


def load_secrets(
    settings: Settings,
    required: Iterable[str] = tuple(SECRETS),
    env: Mapping[str, str] | None = None,
    ssm_client=None,
) -> dict[str, str]:
    """Return the required secrets, reading from Parameter Store any not set in env."""
    env = os.environ if env is None else env
    required = tuple(required)
    secrets = {key: env[key] for key in required if env.get(key)}
    missing = [key for key in required if key not in secrets]

    if missing:
        if ssm_client is None:
            import boto3  # only needed on AWS

            ssm_client = boto3.client("ssm", region_name=settings.aws_region)
        names = {f"{settings.ssm_prefix}/{SECRETS[key]}": key for key in missing}
        response = ssm_client.get_parameters(Names=list(names), WithDecryption=True)
        for param in response.get("Parameters", []):
            secrets[names[param["Name"]]] = param["Value"]

    unset = [key for key in required if secrets.get(key, PLACEHOLDER) in ("", PLACEHOLDER)]
    if unset:
        where = ", ".join(f"{settings.ssm_prefix}/{SECRETS[key]}" for key in unset)
        raise ConfigError(f"These secrets are not set yet: {where}. Set them in AWS Parameter Store.")
    return secrets

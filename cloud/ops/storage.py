"""Back up the data folder to S3 after each run, and restore it on a fresh server.

The server is disposable: if it is replaced, the deploy script restores the
data folder from S3 before the first run. Only changed files are uploaded.
Usage: python -m ops.storage backup|restore
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Iterator
from pathlib import Path

from .config import load_settings

MANIFEST = ".backup-manifest.json"
SKIP_NAMES = {".cotpipe.lock", MANIFEST}
SKIP_SUFFIXES = (".tmp", ".partial")


def write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def data_files(data_dir: Path) -> Iterator[Path]:
    for path in sorted(data_dir.rglob("*")):
        if path.is_file() and path.name not in SKIP_NAMES and not path.name.endswith(SKIP_SUFFIXES):
            yield path


def signatures(data_dir: Path) -> dict[str, list[int]]:
    sigs = {}
    for path in data_files(data_dir):
        st = path.stat()
        sigs[path.relative_to(data_dir).as_posix()] = [st.st_size, st.st_mtime_ns]
    return sigs


class S3Storage:
    def __init__(self, bucket: str, prefix: str = "data/", client=None, region: str | None = None):
        self.bucket = bucket
        self.prefix = prefix if (not prefix or prefix.endswith("/")) else prefix + "/"
        if client is None:
            import boto3  # only needed on AWS

            client = boto3.client("s3", region_name=region)
        self.client = client

    def backup(self, data_dir: Path) -> int:
        """Upload files that changed since the last backup. Returns how many were uploaded."""
        manifest_path = data_dir / MANIFEST
        try:
            previous = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            previous = {}
        current = signatures(data_dir)
        uploaded = 0
        for rel, sig in current.items():
            if previous.get(rel) != sig:
                self.client.upload_file(str(data_dir / rel), self.bucket, self.prefix + rel)
                uploaded += 1
        write_atomic(manifest_path, json.dumps(current))
        return uploaded

    def restore(self, data_dir: Path) -> int:
        """Download every backed-up file into data_dir. Returns how many were downloaded."""
        data_dir.mkdir(parents=True, exist_ok=True)
        root = data_dir.resolve()
        count = 0
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
            for obj in page.get("Contents", []):
                rel = obj["Key"][len(self.prefix) :]
                if not rel or rel.endswith("/"):
                    continue
                target = (data_dir / rel).resolve()
                if root not in target.parents:  # ignore keys like '../x'
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                self.client.download_file(self.bucket, obj["Key"], str(target))
                count += 1
        # Record what is here now, so the next backup only uploads real changes.
        write_atomic(data_dir / MANIFEST, json.dumps(signatures(data_dir)))
        return count


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ops.storage", description=__doc__)
    parser.add_argument("action", choices=["backup", "restore"])
    args = parser.parse_args(argv)

    settings = load_settings()
    if not settings.s3_bucket:
        print("COTPIPE_S3_BUCKET is not set, so there is nothing to do.", file=sys.stderr)
        return 1
    storage = S3Storage(settings.s3_bucket, settings.s3_prefix, region=settings.aws_region)
    if args.action == "backup":
        count = storage.backup(settings.data_dir)
        print(f"Uploaded {count} changed file(s) to s3://{settings.s3_bucket}/{storage.prefix}")
    else:
        count = storage.restore(settings.data_dir)
        print(f"Restored {count} file(s) from s3://{settings.s3_bucket}/{storage.prefix}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

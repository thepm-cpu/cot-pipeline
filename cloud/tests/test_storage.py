from __future__ import annotations

import os

from ops.storage import MANIFEST, S3Storage


class FakeS3:
    def __init__(self, objects: dict[str, bytes] | None = None):
        self.objects = dict(objects or {})
        self.uploads: list[str] = []

    def upload_file(self, filename, bucket, key):
        self.uploads.append(key)
        with open(filename, "rb") as fh:
            self.objects[key] = fh.read()

    def download_file(self, bucket, key, filename):
        with open(filename, "wb") as fh:
            fh.write(self.objects[key])

    def get_paginator(self, name):
        objects = self.objects

        class Paginator:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}

        return Paginator()


def test_backup_uploads_only_what_changed(tmp_path):
    data = tmp_path / "data"
    (data / "tables").mkdir(parents=True)
    (data / "tables" / "EUR_weekly.csv").write_text("a")
    (data / "status.json").write_text("{}")
    (data / ".cotpipe.lock").write_text("")
    s3 = FakeS3()
    storage = S3Storage("bucket", "data", client=s3)

    assert storage.backup(data) == 2
    assert sorted(s3.uploads) == ["data/status.json", "data/tables/EUR_weekly.csv"]

    s3.uploads.clear()
    assert storage.backup(data) == 0

    table = data / "tables" / "EUR_weekly.csv"
    table.write_text("ab")
    os.utime(table, ns=(1, 2))
    assert storage.backup(data) == 1
    assert s3.uploads == ["data/tables/EUR_weekly.csv"]


def test_restore_brings_back_files_and_ignores_unsafe_keys(tmp_path):
    s3 = FakeS3(
        {
            "data/tables/EUR_weekly.csv": b"week,delta",
            "data/../escape.txt": b"nope",
            "data/": b"",
            "other/file.csv": b"not ours",
        }
    )
    data = tmp_path / "data"
    storage = S3Storage("bucket", "data/", client=s3)

    assert storage.restore(data) == 1
    assert (data / "tables" / "EUR_weekly.csv").read_bytes() == b"week,delta"
    assert not (tmp_path / "escape.txt").exists()
    assert (data / MANIFEST).exists()

    # Nothing changed since the restore, so nothing needs uploading.
    assert storage.backup(data) == 0

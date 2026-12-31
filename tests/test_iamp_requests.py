"""iamp: which requests go to IA, and with which headers (no network: iamp.request is replaced)."""
import base64
import hashlib
import io
import json
import os
import re
import sys
import threading
import time
import urllib.error

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import iamp  # noqa: E402

MIB = 1024 * 1024
INIT = b"<InitiateMultipartUploadResult><UploadId>u-1</UploadId></InitiateMultipartUploadResult>"


def err(code, reason="no", body=b""):
    return urllib.error.HTTPError("https://s3.us.archive.org/x", code, reason, {}, io.BytesIO(body))


class FakeS3:
    """Records the calls, keeps the parts, joins them at the completion. fail(method, url) may return an error to raise."""

    def __init__(self, fail=lambda m, u: None):
        self.calls, self.parts, self.joined, self.fail = [], {}, None, fail

    def request(self, method, url, data=None, headers=None, timeout=1800):
        body = b"".join(iter(lambda: data.read(MIB), b"")) if hasattr(data, "read") else data
        self.calls.append((method, url.split("s3.us.archive.org/", 1)[1], dict(headers or {}), body))
        e = self.fail(method, url)
        if e:
            raise e
        m = re.search(r"partNumber=(\d+)", url)
        if m:
            self.parts[int(m.group(1))] = body
        elif method == "POST" and "uploadId=" in url:
            want = re.findall(rb'<PartNumber>(\d+)</PartNumber><ETag>"(\w+)"', body)
            assert [(int(n), t.decode()) for n, t in want] == \
                [(n, hashlib.md5(self.parts[n]).hexdigest()) for n in sorted(self.parts)]
            self.joined = b"".join(self.parts[n] for n in sorted(self.parts))
        return 200, INIT if url.endswith("?uploads") else b""

    def steps(self):
        return [(m, u.split("?", 1)[1] if "?" in u else "whole") for m, u, _, _ in self.calls]


@pytest.fixture(autouse=True)
def quiet(monkeypatch):
    for v in ("IAMP_PART_MB", "IAMP_PARALLEL", "IAMP_WHOLE_MAX_GB"):
        monkeypatch.delenv(v, raising=False)


def run(monkeypatch, src, *args, s3=None, parallel="1"):
    s3 = s3 or FakeS3()
    monkeypatch.setattr(iamp, "request", s3.request)
    monkeypatch.setattr(sys, "argv", ["iamp.py", "item", str(src), "--parallel", parallel, *args])
    return s3, iamp.main()


def make(tmp_path, size):
    src = tmp_path / "f.bin"
    src.write_bytes(os.urandom(size))
    return src


DERIVE0 = ("--header", "x-archive-queue-derive:0")


def test_file_that_fits_in_one_part_is_one_put_with_md5_and_headers(monkeypatch, tmp_path):
    src = make(tmp_path, 1000)
    s3, _ = run(monkeypatch, src, *DERIVE0, "--metadata", "collection:test_collection")
    assert [(m, u) for m, u, _, _ in s3.calls] == [("PUT", "item/f.bin")]
    h = s3.calls[0][2]
    assert h["x-archive-queue-derive"] == "0"
    assert h["x-archive-auto-make-bucket"] == "1" and h["x-archive-meta-collection"] == "test_collection"
    assert h["Content-MD5"] == base64.b64encode(hashlib.md5(src.read_bytes()).digest()).decode()
    assert s3.calls[0][3] == src.read_bytes()
    assert not (tmp_path / "f.bin.iamp.json").exists()


@pytest.mark.parametrize("flag", [DERIVE0, ("--no-derive",)])
def test_multipart_completion_carries_the_headers(monkeypatch, tmp_path, flag):
    src = make(tmp_path, 6 * MIB)
    s3, _ = run(monkeypatch, src, *flag, "--part-mb", "5")    # two parts
    assert s3.steps() == [("POST", "uploads"), ("PUT", "partNumber=1&uploadId=u-1"),
                          ("PUT", "partNumber=2&uploadId=u-1"), ("POST", "uploadId=u-1")]
    assert s3.calls[0][2]["x-archive-queue-derive"] == "0"           # initiate
    assert s3.calls[-1][2] == {"x-archive-queue-derive": "0"}         # completion: the header, not the item metadata
    assert s3.joined == src.read_bytes()


def test_derive_is_left_alone_unless_asked(monkeypatch, tmp_path):
    s3, _ = run(monkeypatch, make(tmp_path, 6 * MIB), "--part-mb", "5")
    assert not any("x-archive-queue-derive" in h for _, _, h, _ in s3.calls)


def test_multipart_flag_keeps_the_old_path_for_a_small_file(monkeypatch, tmp_path):
    s3, _ = run(monkeypatch, make(tmp_path, 1000), "--multipart")
    assert [m for m, _, _, _ in s3.calls] == ["POST", "PUT", "POST"]


def test_empty_file_is_one_put(monkeypatch, tmp_path):
    s3, _ = run(monkeypatch, make(tmp_path, 0))
    assert [(m, d) for m, _, _, d in s3.calls] == [("PUT", b"")]


def test_parallel_parts_join_in_order(monkeypatch, tmp_path):
    src = make(tmp_path, 23 * MIB)
    s3, _ = run(monkeypatch, src, "--part-mb", "5", parallel="4")
    assert len(s3.parts) == 5 and s3.joined == src.read_bytes()


def test_a_killed_upload_resumes_and_sends_only_the_missing_part(monkeypatch, tmp_path):
    src = make(tmp_path, 12 * MIB)
    dead = FakeS3(lambda m, u: err(400) if "partNumber=3" in u else None)
    with pytest.raises(urllib.error.HTTPError):
        run(monkeypatch, src, "--part-mb", "5", "--retries", "1", s3=dead)
    again = FakeS3()
    again.parts = dict(dead.parts)
    # no --part-mb this time: the journal's own part size is kept, not the default
    run(monkeypatch, src, s3=again)
    assert again.steps() == [("PUT", "partNumber=3&uploadId=u-1"), ("POST", "uploadId=u-1")]
    assert again.joined == src.read_bytes()


def test_a_changed_file_or_part_size_starts_fresh(monkeypatch, tmp_path):
    src = make(tmp_path, 12 * MIB)
    dead = FakeS3(lambda m, u: err(400) if "partNumber=3" in u else None)
    for change in ("part", "file"):
        with pytest.raises(urllib.error.HTTPError):
            run(monkeypatch, src, "--part-mb", "5", "--retries", "1", s3=dead)
        if change == "file":
            src.write_bytes(os.urandom(13 * MIB))
        s3, _ = run(monkeypatch, src, "--part-mb", "6" if change == "part" else "5")
        assert s3.steps()[0] == ("POST", "uploads") and s3.joined == src.read_bytes()


def test_auto_part_size():
    assert iamp.auto_part_mb(150 * MIB) == 100
    assert iamp.auto_part_mb(1600 * MIB) == 100
    assert iamp.auto_part_mb(16000 * MIB) == 1000             # 16 parts, not 160
    assert iamp.auto_part_mb(16000 * MIB, parallel=16) == 500  # enough parts to keep 16 workers busy
    assert iamp.auto_part_mb(10 ** 13) == 5120                # S3's limit


def test_whole_max_sends_one_put_and_falls_back_to_parts(monkeypatch, tmp_path):
    monkeypatch.setattr(iamp.time, "sleep", lambda s: None)
    src = make(tmp_path, 12 * MIB)
    opts = ("--whole-max-gb", "1", "--part-mb", "5")
    assert run(monkeypatch, src, *opts)[0].steps() == [("PUT", "whole")]
    for e in (lambda: err(503), lambda: urllib.error.URLError("dropped")):
        s3, _ = run(monkeypatch, src, *opts, s3=FakeS3(lambda m, u: e() if "?" not in u else None))
        assert s3.steps()[:3] == [("PUT", "whole")] * 2 + [("POST", "uploads")]
        assert s3.joined == src.read_bytes()
    refused = FakeS3(lambda m, u: err(403))
    with pytest.raises(urllib.error.HTTPError):
        run(monkeypatch, src, *opts, s3=refused)
    assert refused.steps() == [("PUT", "whole")] * 2           # a refusal is not a reason to try in parts


def test_chase_uploads_a_growing_file(monkeypatch, tmp_path):
    src, marker = tmp_path / "f.bin", tmp_path / "done"
    src.write_bytes(b"")
    chunks = [bytes([i]) * (3 * MIB) for i in range(5)]

    def writer():
        for c in chunks:
            with open(src, "ab") as f:
                f.write(c)
            time.sleep(0.1)
        marker.touch()
    w = threading.Thread(target=writer)
    w.start()
    s3, rc = run(monkeypatch, src, "--chase", "--final-marker", str(marker), "--poll", "0.02", "--part-mb", "5")
    w.join()
    assert not rc and s3.joined == b"".join(chunks)
    assert not (tmp_path / "f.bin.iamp.json").exists()


@pytest.mark.parametrize("again", ["chase", "plain"])
def test_chase_timeout_keeps_the_journal_and_a_rerun_finishes(monkeypatch, tmp_path, again):
    src, marker = make(tmp_path, 6 * MIB), tmp_path / "done"
    opts = ("--chase", "--final-marker", str(marker), "--poll", "0.02", "--part-mb", "5")
    s3, rc = run(monkeypatch, src, *opts, "--chase-timeout", "0.1")
    assert rc == 3 and s3.joined is None and list(s3.parts) == [1]
    marker.touch()
    if again == "plain":       # as left by a death between the last part and the completion
        j = tmp_path / "f.bin.iamp.json"
        st = json.loads(j.read_text())
        st["sig"] = {"size": src.stat().st_size, "mtime": int(src.stat().st_mtime), "item": "item",
                     "remote": "f.bin", "part_bytes": 5 * MIB}
        j.write_text(json.dumps(st))
    s3.calls.clear()
    run(monkeypatch, src, *opts, s3=s3)
    assert s3.steps() == [("PUT", "partNumber=2&uploadId=u-1"), ("POST", "uploadId=u-1")]
    assert s3.joined == src.read_bytes()

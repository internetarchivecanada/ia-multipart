"""iamp: SlowDown means wait, a lost reply never queues a second completion, one iamp per file, whose keys are used,
and part bodies stream from disk."""
import hashlib
import http.server
import io
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import iamp  # noqa: E402


def err(code, reason, body=b""):
    return urllib.error.HTTPError("https://s3.us.archive.org/x", code, reason, {}, io.BytesIO(body))


def script(*answers):
    left = list(answers)

    def fn():
        a = left.pop(0)
        if isinstance(a, Exception):
            raise a
        return a
    return fn


# --- SlowDown

def test_slowdown_waits_past_the_tries():
    slept = []
    fn = script(*[err(503, "Slow Down") for _ in range(30)], "up")
    assert iamp.retrying(fn, 6, "part 1", slow_max=iamp.SLOW_MAX, sleep=slept.append) == "up"
    assert len(slept) == 30 and max(slept) <= 360


def test_slowdown_is_known_by_its_body_too():
    fn = script(*[err(503, "Service Unavailable", b"<Error><Code>SlowDown</Code>") for _ in range(9)], "up")
    assert iamp.retrying(fn, 6, "part 1", slow_max=iamp.SLOW_MAX, sleep=lambda s: None) == "up"


def test_other_errors_use_the_tries():
    with pytest.raises(urllib.error.HTTPError):
        iamp.retrying(script(*[err(500, "oops") for _ in range(6)], "up"), 6, "part 1", slow_max=iamp.SLOW_MAX,
                      sleep=lambda s: None)


def test_the_wait_has_an_end():
    slept = []
    with pytest.raises(urllib.error.HTTPError):
        iamp.retrying(lambda: (_ for _ in ()).throw(err(503, "Slow Down")), 6, "part 1", slow_max=3600,
                      sleep=slept.append)
    assert 3600 <= sum(slept) < 3600 + 2 * 360 + 6 * 90


# --- the completion is sent at most once per accepted upload

def finish(tmp_path, post, queued, state=None, tries=4):
    return iamp.finish_upload("it", "uid-1", {} if state is None else state, tmp_path / "j", tries, post, queued=queued,
                              sleep=lambda s: None)


def test_a_lost_reply_is_not_resent_when_the_task_is_queued(tmp_path):
    posts = []

    def post():
        posts.append(1)
        raise TimeoutError("the read timed out")
    assert finish(tmp_path, post, lambda: True) == "already"
    assert len(posts) == 1 and "complete_sent" in (tmp_path / "j").read_text()


def test_a_completion_that_never_arrived_is_sent_again(tmp_path):
    assert finish(tmp_path, script(TimeoutError(), "ok"), lambda: False) == "sent"


def test_a_rerun_after_a_crash_asks_before_its_first_post(tmp_path):
    assert finish(tmp_path, script(), lambda: True, state={"complete_sent": 1}) == "already"


def test_a_first_completion_does_not_ask(tmp_path):
    asked = []
    assert finish(tmp_path, script("ok"), lambda: asked.append(1)) == "sent" and asked == []


def test_a_completion_told_to_slow_down_uses_no_try(tmp_path):
    post = script(*[err(503, "Slow Down") for _ in range(9)], "ok")
    assert finish(tmp_path, post, lambda: False, tries=3) == "sent"


def test_the_task_queue_is_read_for_the_upload_id(monkeypatch):
    body = json.dumps({"value": {"catalog": [{"args": {"complete_multipart_upload_id": "other"}}],
                                 "history": [{"args": {"complete_multipart_upload_id": "uid-1"}}, {"args": []}]}})
    monkeypatch.setattr(iamp, "request", lambda *a, **k: (200, body.encode()))
    assert iamp.complete_task_queued("it", "uid-1") is True
    assert iamp.complete_task_queued("it", "uid-2") is False


def test_an_unreachable_task_queue_refuses_to_guess(monkeypatch):
    def down(*a, **k):
        raise TimeoutError("down")
    monkeypatch.setattr(iamp, "request", down)
    monkeypatch.setattr(iamp.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="journal kept"):
        iamp.complete_task_queued("it", "uid-1", tries=2)


# --- one iamp per file

@pytest.mark.skipif(iamp.fcntl is None, reason="no fcntl here")
def test_a_second_iamp_of_the_same_file_waits_for_the_first(tmp_path):
    src = tmp_path / "f.tsv"
    src.write_text("x\n")
    first = iamp.hold_file_lock(src)
    probe = ("import fcntl,sys; f=open(sys.argv[1],'a')\n"
             "try:\n fcntl.flock(f, fcntl.LOCK_EX|fcntl.LOCK_NB); print('got')\n"
             "except BlockingIOError: print('blocked')")

    def other():
        return subprocess.run([sys.executable, "-c", probe, str(src) + ".iamp.lock"],
                              capture_output=True, text=True).stdout.strip()
    assert other() == "blocked"
    first.close()
    assert other() == "got"


@pytest.mark.skipif(iamp.fcntl is None, reason="no fcntl here")
@pytest.mark.parametrize("sig", [{"chase": True}, {"size": 10, "mtime": 1000}])
def test_a_file_the_other_iamp_just_sent_is_not_sent_again(tmp_path, sig):
    src, j = tmp_path / "f.bin", tmp_path / "f.bin.iamp.json"
    src.write_bytes(b"x" * 10)
    os.utime(src, (1000, 1000))
    j.write_text(json.dumps({"sig": {**sig, "item": "it", "remote": "r"}}))
    first = iamp.hold_file_lock(src)

    def end():
        time.sleep(0.3)
        j.unlink()                                   # as main() does after the completion
        first.close()
    t = threading.Thread(target=end)
    t.start()
    seen = {}
    second = iamp.hold_file_lock(src, seen, poll=0.05)
    t.join()
    assert iamp.sent_by_the_other(src, "it", "r", seen)
    assert not iamp.sent_by_the_other(src, "it", "OTHER", seen)        # another name: upload
    assert not iamp.sent_by_the_other(src, "it", "r", {})              # no journal seen: upload
    j.write_text("{}")
    assert not iamp.sent_by_the_other(src, "it", "r", seen)            # the other run died: resume or redo
    j.unlink()
    os.utime(src, (time.time() + 60,) * 2)
    assert not iamp.sent_by_the_other(src, "it", "r", seen)            # the file is newer: upload
    second.close()


# --- whose keys

def ini(path, name):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"[s3]\naccess = {name}\nsecret = s\n[cookies]\nlogged-in-user = a%40b\n")
    return path


def test_config_beats_the_environment_beats_the_default(tmp_path, monkeypatch):
    monkeypatch.setattr(iamp, "CONFIG", None)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.delenv("IA_CONFIG_FILE", raising=False)
    with pytest.raises(SystemExit, match="ia configure"):
        iamp.auth_header()
    ini(tmp_path / ".config" / "internetarchive" / "ia.ini", "DEFAULT")
    assert iamp.auth_header() == "LOW DEFAULT:s"
    monkeypatch.setenv("IA_CONFIG_FILE", str(ini(tmp_path / "env.ini", "ENV")))
    assert iamp.auth_header() == "LOW ENV:s"
    monkeypatch.setattr(iamp, "CONFIG", ini(tmp_path / "other.ini", "OTHER"))
    assert iamp.auth_header() == "LOW OTHER:s"


# --- bodies stream from disk

def test_put_streams_exactly_the_part(tmp_path, monkeypatch):
    p = tmp_path / "f.bin"
    data = os.urandom(5_000_000)
    p.write_bytes(data)
    seen = {}

    class H(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            seen["body"] = self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *a):
            pass
    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.handle_request, daemon=True).start()
    monkeypatch.setattr(iamp, "auth_header", lambda: "LOW x:y")
    off, length = 2_000_000, 2_500_000
    st, _ = iamp.request("PUT", f"http://127.0.0.1:{srv.server_port}/part", data=iamp.PartReader(p, off, length),
                         headers={"Content-Length": str(length)})
    srv.server_close()
    assert st == 200 and seen["body"] == data[off:off + length]
    assert hashlib.md5(seen["body"]).hexdigest() == iamp.file_md5(p, off, length)
    assert iamp.file_md5(p) == hashlib.md5(data).hexdigest()

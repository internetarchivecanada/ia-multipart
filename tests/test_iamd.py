"""iamd: parallel, resumable, verified downloads (the twin of iamp).

Served by a tiny local HTTP server that honours Range, plus a metadata stub,
so the test exercises real sockets, pwrite at offsets, the journal, and the
route rotation -- not mocks of urlopen.
"""
import hashlib
import http.server
import json
import os
import random
import socketserver
import sys
import threading
import time

import pytest

_REAL_SLEEP = time.sleep      # tests no-op time.sleep for iamd's backoff; the
                              # throttled test server must still really sleep

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
import iamd                                                       # noqa: E402

random.seed(11)
BODY = bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024 + 12345))
MD5 = hashlib.md5(BODY).hexdigest()


class Srv(http.server.BaseHTTPRequestHandler):
    fail_first_n = {"n": 0}          # route "/bad/..." fails this many times
    served = {}                      # route prefix -> bytes served
    SLOW_SLEEP = 0.02                # per 16KB on "/slow/..." (~800KB/s)

    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path.startswith("/bad/") and Srv.fail_first_n["n"] > 0:
            Srv.fail_first_n["n"] -= 1
            self.send_error(500); return
        rng = self.headers.get("Range")
        if not rng:
            self.send_response(200); self.send_header("Content-Length", str(len(BODY)))
            self.end_headers(); self.wfile.write(BODY); return
        a, b = rng.split("=")[1].split("-"); a, b = int(a), int(b)
        chunk = BODY[a:b + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {a}-{b}/{len(BODY)}")
        self.send_header("Content-Length", str(len(chunk))); self.end_headers()
        pfx = self.path.split("/")[1]
        try:
            if pfx == "slow":
                for i in range(0, len(chunk), 16384):
                    self.wfile.write(chunk[i:i + 16384]); self.wfile.flush()
                    Srv.served[pfx] = Srv.served.get(pfx, 0) + len(chunk[i:i + 16384])
                    _REAL_SLEEP(Srv.SLOW_SLEEP)
            else:
                self.wfile.write(chunk)
                Srv.served[pfx] = Srv.served.get(pfx, 0) + len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass


@pytest.fixture(scope="module")
def server():
    httpd = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Srv)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def _stub_manifest(monkeypatch, routes):
    monkeypatch.setattr(iamd, "manifest", lambda item, name, hdr=None: (len(BODY), MD5, routes))
    monkeypatch.setattr(iamd.time, "sleep", lambda s: None)


def test_parallel_download_is_byte_exact(server, monkeypatch, tmp_path):
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    dest = str(tmp_path / "f")
    got = iamd.download("i", "f", dest, jobs=4, part_mb=1, progress=lambda s: None)
    assert got == MD5 and open(dest, "rb").read() == BODY
    assert not os.path.exists(dest + ".part") and not os.path.exists(dest + ".parts.json")


def test_resume_fetches_only_the_missing_parts(server, monkeypatch, tmp_path):
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    dest = str(tmp_path / "f")
    parts = iamd.plan_parts(len(BODY), 1)
    # simulate a death after parts 0 and 2 landed
    with open(dest + ".part", "wb") as f:
        f.truncate(len(BODY))
        for i, s, e in parts:
            if i in (0, 2):
                f.seek(s); f.write(BODY[s:e + 1])
    json.dump({"size": len(BODY), "md5": MD5, "part_mb": 1, "done": [0, 2]},
              open(dest + ".parts.json", "w"))
    fetched = []
    real = iamd._fetch_part
    def spy(router, s, e, fd, hdr):
        fetched.append(s); return real(router, s, e, fd, hdr)
    monkeypatch.setattr(iamd, "_fetch_part", spy)
    iamd.download("i", "f", dest, jobs=3, part_mb=1, progress=lambda s: None)
    assert open(dest, "rb").read() == BODY
    assert sorted(fetched) == [parts[i][1] for i in (1, 3)], fetched


def test_a_failing_route_is_bypassed_by_the_next_one(server, monkeypatch, tmp_path):
    """Two routes, like a datanode pair: the first 500s a few times."""
    Srv.fail_first_n["n"] = 3
    _stub_manifest(monkeypatch, [f"{server}/bad/f", f"{server}/good/f"])
    dest = str(tmp_path / "f")
    iamd.download("i", "f", dest, jobs=2, part_mb=1, progress=lambda s: None)
    assert open(dest, "rb").read() == BODY


def test_md5_mismatch_keeps_the_partial_and_raises(server, monkeypatch, tmp_path):
    monkeypatch.setattr(iamd, "manifest", lambda item, name, hdr=None: (len(BODY), "0" * 32, [f"{server}/good/f"]))
    monkeypatch.setattr(iamd.time, "sleep", lambda s: None)
    dest = str(tmp_path / "f")
    with pytest.raises(IOError, match="md5 mismatch"):
        iamd.download("i", "f", dest, jobs=2, part_mb=1, progress=lambda s: None)
    assert os.path.exists(dest + ".part") and not os.path.exists(dest)


def test_streams_per_file_are_capped(server, monkeypatch, tmp_path):
    """Brewster: the cap is per item/file ('items generally live on different
    machines'), default 4, ceiling 8 -- asking for 16 gets 8."""
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    seen = []
    real = iamd.ThreadPoolExecutor
    class Spy(real):
        def __init__(self, max_workers=None, **kw):
            seen.append(max_workers); super().__init__(max_workers=max_workers, **kw)
    monkeypatch.setattr(iamd, "ThreadPoolExecutor", Spy)
    iamd.download("i", "f", str(tmp_path / "f"), jobs=16, part_mb=1, progress=lambda s: None)
    assert seen == [8]
    assert iamd.MAX_JOBS == 8 and iamd.DEFAULT_JOBS == 4


def test_a_slow_node_is_abandoned_for_the_fast_one(server, monkeypatch, tmp_path):
    """Brewster: 'not all servers serve at the same rate, so this has to be
    adaptable.' A datanode pair where one node crawls: after the one probe
    each route gets, streams switch mid-part and the bulk comes from the
    fast node."""
    Srv.served.clear()
    monkeypatch.setattr(iamd, "CHECK_EVERY", 0.25)
    monkeypatch.setattr(iamd, "CHUNK", 65536)
    _stub_manifest(monkeypatch, [f"{server}/slow/f", f"{server}/good/f"])
    dest = str(tmp_path / "f")
    iamd.download("i", "f", dest, jobs=4, part_mb=1, progress=lambda s: None)
    assert open(dest, "rb").read() == BODY
    slow, good = Srv.served.get("slow", 0), Srv.served.get("good", 0)
    assert good > 2 * slow, (slow, good)
    assert slow > 0                              # it WAS probed, not ignored


def test_manifest_collapses_a_solo_node(monkeypatch):
    """A solo-node item has d1 == d2: one direct route, plus the redirect."""
    import io, json as _json
    body = _json.dumps({"d1": "ia1.us.archive.org", "d2": "ia1.us.archive.org",
                        "dir": "/7/items/x", "files": [{"name": "f", "size": "10", "md5": "m"}]})
    class R(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): pass
    monkeypatch.setattr(iamd.urllib.request, "urlopen", lambda req, timeout=0: R(body.encode()))
    size, md5, routes = iamd.manifest("x", "f")
    assert (size, md5) == (10, "m")
    assert routes == ["https://ia1.us.archive.org/7/items/x/f", "https://archive.org/download/x/f"]


def test_manifest_adds_workable_alternate_locations(monkeypatch):
    """alternate_locations.workable replicas (e.g. a .ca.archive.org node)
    become routes after the US pair and before the front-door redirect."""
    import io, json as _json
    body = _json.dumps({"d1": "ia600600.us.archive.org", "d2": "ia800600.us.archive.org",
                        "dir": "/11/items/x", "files": [{"name": "f", "size": "10", "md5": "m"}],
                        "alternate_locations": {
                            "servers": [{"server": "dn1.ca.archive.org", "dir": "/0/items/x"},
                                        {"server": "dn9.ca.archive.org", "dir": "/0/items/x"}],
                            "workable": [{"server": "dn1.ca.archive.org", "dir": "/0/items/x"}]}})
    class R(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): pass
    monkeypatch.setattr(iamd.urllib.request, "urlopen", lambda req, timeout=0: R(body.encode()))
    monkeypatch.setenv("IAMD_PREFER", "none")      # the host's own site would reorder
    _, _, routes = iamd.manifest("x", "f")
    assert routes == ["https://ia600600.us.archive.org/11/items/x/f",
                      "https://ia800600.us.archive.org/11/items/x/f",
                      "https://dn1.ca.archive.org/0/items/x/f",
                      "https://archive.org/download/x/f"]
    # on a .ca.archive.org host the local replica is probed first;
    # the rest keep their order
    monkeypatch.setenv("IAMD_PREFER", ".ca.archive.org")
    _, _, routes = iamd.manifest("x", "f")
    assert routes == ["https://dn1.ca.archive.org/0/items/x/f",
                      "https://ia600600.us.archive.org/11/items/x/f",
                      "https://ia800600.us.archive.org/11/items/x/f",
                      "https://archive.org/download/x/f"]


def test_prefer_suffix_from_this_hosts_archive_org_site(monkeypatch):
    monkeypatch.delenv("IAMD_PREFER", raising=False)
    for fqdn, want in (("node1.ca.archive.org", ".ca.archive.org"),
                       ("laptop.local", ""), ("Mac", ""),
                       ("archive.org", "")):
        monkeypatch.setattr(iamd, "_PREFER", None)
        monkeypatch.setattr(iamd.socket, "getfqdn", lambda f=fqdn: f)
        assert iamd._prefer_suffix() == want, fqdn


def test_router_probes_each_route_once_then_prefers_the_fastest():
    r = iamd.Router(["a", "b", "b"])
    assert r.routes == ["a", "b"]
    assert r.pick() == "a" and r.pick() == "b"                    # each probed once
    assert r.pick() == "a"                                         # both probing: first
    r.observe("a", 1_000_000, 1.0); assert r.best() == "a"        # b still probing
    r.failed("b");                  assert r.best() == "a"        # b probed: 0
    r.observe("b", 5_000_000, 1.0); assert r.best() == "b"        # EWMA 0.7*0+0.3*5 = 1.5MB/s
    r.failed("b"); r.failed("b");   assert r.best() == "a"        # failures halve it


def test_a_contiguous_prefix_seeds_the_journal(server, monkeypatch, tmp_path):
    """A curl -C - partial is moved in and its whole parts credited."""
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    dest = str(tmp_path / "f"); seed = str(tmp_path / "f.curl")
    have = 2 * 1024 * 1024 + 777
    open(seed, "wb").write(BODY[:have])
    fetched = []
    real = iamd._fetch_part
    def spy(router, s, e, fd, hdr):
        fetched.append(s); return real(router, s, e, fd, hdr)
    monkeypatch.setattr(iamd, "_fetch_part", spy)
    monkeypatch.setattr(iamd, "_fetch_part", lambda *a, **k: (_ for _ in ()).throw(IOError("died")))
    with pytest.raises(IOError):                          # dies before any fetched part
        iamd.download("i", "f", dest, jobs=2, part_mb=1, seed=seed, progress=lambda s: None)
    assert json.load(open(dest + ".parts.json"))["done"] == [0, 1], "seed journaled at once"
    monkeypatch.setattr(iamd, "_fetch_part", spy)
    iamd.download("i", "f", dest, jobs=2, part_mb=1, progress=lambda s: None)
    assert open(dest, "rb").read() == BODY and not os.path.exists(seed)
    assert sorted(fetched) == [2 * 1024 * 1024, 3 * 1024 * 1024]   # parts 0,1 credited


def test_a_finished_file_is_not_refetched(server, monkeypatch, tmp_path):
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    dest = str(tmp_path / "f"); open(dest, "wb").write(BODY)
    monkeypatch.setattr(iamd, "_fetch_part", lambda *a, **k: pytest.fail("fetched"))
    assert iamd.download("i", "f", dest, progress=lambda s: None) == MD5


def test_plan_parts_covers_the_file_exactly():
    ps = iamd.plan_parts(len(BODY), 1)
    assert ps[0][1] == 0 and ps[-1][2] == len(BODY) - 1
    assert sum(e - s + 1 for _, s, e in ps) == len(BODY)
    assert all(ps[i][2] + 1 == ps[i + 1][1] for i in range(len(ps) - 1))


def test_after_an_md5_mismatch_a_rerun_fetches_every_part_again(server, monkeypatch, tmp_path):
    """The journal kept every part as done, so each rerun skipped to the md5 check and failed the
    same way forever. A mismatch now empties the journal; the rerun refetches and, with the right md5, verifies."""
    monkeypatch.setattr(iamd.time, "sleep", lambda s: None)
    dest = str(tmp_path / "f")
    monkeypatch.setattr(iamd, "manifest", lambda item, name, hdr=None: (len(BODY), MD5, [f"{server}/good/f"]))
    real = iamd._fetch_part
    def corrupt(router, s, e, fd, hdr):
        n = real(router, s, e, fd, hdr)
        if s == 0:
            os.pwrite(fd, b"\0" * 16, 0)                   # one bad part, as a flaky node would leave it
        return n
    monkeypatch.setattr(iamd, "_fetch_part", corrupt)
    with pytest.raises(IOError, match="journal reset"):
        iamd.download("i", "f", dest, jobs=2, part_mb=1, progress=lambda s: None)
    assert json.load(open(dest + ".parts.json"))["done"] == []
    fetched = []
    def spy(router, s, e, fd, hdr):
        fetched.append(s)
        return real(router, s, e, fd, hdr)
    monkeypatch.setattr(iamd, "_fetch_part", spy)
    assert iamd.download("i", "f", dest, jobs=2, part_mb=1, progress=lambda s: None) == MD5
    assert len(fetched) == len(iamd.plan_parts(len(BODY), 1))


@pytest.mark.parametrize("url, want", [
    ("https://archive.org/download/an-item/a.mrc", ("an-item", "a.mrc")),
    ("http://www.archive.org/download/an-item/sub%20dir/it%27s%20100%25.gz?x=1#top", ("an-item", "sub dir/it's 100%.gz")),
    ("archive.org/details/an-item/a+b.mp3", ("an-item", "a+b.mp3")),
    ("https://ia600600.us.archive.org/12/items/an-item/d/a.zip", ("an-item", "d/a.zip")),
])
def test_a_link_names_its_item_and_file(url, want):
    assert iamd.parse_url(url) == want


@pytest.mark.parametrize("url", [
    "https://archive.org/download/an-item", "https://archive.org/details/an-item/", "https://archive.org/search?query=x",
    "https://web.archive.org/web/2020/https://x.org/a.pdf", "https://example.org/download/an-item/a.mrc",
    "https://notarchive.org/download/an-item/a.mrc", "https://archive.org.example.org/download/an-item/a.mrc",
])
def test_other_links_are_refused(url):
    with pytest.raises(ValueError):
        iamd.parse_url(url)


def test_the_command_line_takes_both_forms(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    url = "https://archive.org/download/an-item/d/a%20b.gz"
    assert iamd.target(["an-item", "d/a b.gz", "out.gz"]) == ("an-item", "d/a b.gz", "out.gz")
    assert iamd.target([url, "out.gz"]) == ("an-item", "d/a b.gz", "out.gz")
    assert iamd.target([url]) == ("an-item", "d/a b.gz", os.path.join(".", "a b.gz"))
    assert iamd.target([url, str(tmp_path)])[2] == str(tmp_path / "a b.gz")
    for bad in (["an-item", "a.gz"], [url, "x", "y"]):
        with pytest.raises(ValueError):
            iamd.target(bad)


def test_a_link_downloads(monkeypatch, tmp_path):
    got = {}
    monkeypatch.setattr(iamd, "download", lambda i, n, d, **k: got.update(i=i, n=n, d=d))
    monkeypatch.setattr(iamd, "ia_headers", lambda c=None: {})
    monkeypatch.setattr(sys, "argv", ["iamd.py", "https://archive.org/download/an-item/a.gz", str(tmp_path), "--jobs", "2"])
    assert iamd.main() == 0 and got == {"i": "an-item", "n": "a.gz", "d": str(tmp_path / "a.gz")}


def test_a_small_file_still_has_parts_enough_to_measure_every_route():
    """Files of ~66 MB went as one 64 MiB part each, all over whichever node came first."""
    assert iamd.part_size(66_000_000) == 4 and iamd.part_size(31_281_527_327) == 64
    assert len(iamd.plan_parts(66_000_000, iamd.part_size(66_000_000))) == 16
    assert iamd.part_size(1000) == iamd.MIN_PART_MB


def test_a_file_of_one_part_leaves_a_slow_first_route(monkeypatch, tmp_path):
    """One stream, nothing measured yet: a crawl on the first route must send it to look at the second."""
    body = bytes(range(256)) * 4096                        # 1 MiB
    asked = []

    class R:
        status = 206

        def __init__(self, url, start):
            self.slow, self.pos = "slow" in url, start

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self, n):
            if self.slow:
                time.sleep(0.02)
            b = body[self.pos:self.pos + n]
            self.pos += len(b)
            return b

    def urlopen(req, timeout=None):
        asked.append(req.full_url)
        return R(req.full_url, int(req.get_header("Range")[6:].split("-")[0]))
    monkeypatch.setattr(iamd.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(iamd, "CHECK_EVERY", 0.03)
    monkeypatch.setattr(iamd, "TRY_OTHERS_BELOW", 20e6)
    monkeypatch.setattr(iamd, "manifest", lambda item, name, hdr=None: (
        len(body), hashlib.md5(body).hexdigest(), ["http://slow/f", "http://fast/f"]))
    dest = tmp_path / "f"
    iamd.download("i", "f", str(dest), progress=lambda s: None)
    assert dest.read_bytes() == body and asked == ["http://slow/f", "http://fast/f"]


@pytest.mark.parametrize("named, first", [(None, [2 * 1024 * 1024, 3 * 1024 * 1024]), (2, [0, 2 * 1024 * 1024])])
def test_a_partial_keeps_its_part_size_unless_another_is_named(server, monkeypatch, tmp_path, named, first):
    _stub_manifest(monkeypatch, [f"{server}/good/f"])
    dest = str(tmp_path / "f")
    open(dest + ".part", "wb").write(BODY[:2 * 1024 * 1024].ljust(len(BODY), b"\0"))
    json.dump({"size": len(BODY), "md5": MD5, "part_mb": 1, "done": [0, 1]}, open(dest + ".parts.json", "w"))
    fetched, real = [], iamd._fetch_part
    monkeypatch.setattr(iamd, "_fetch_part", lambda ro, s, e, fd, hdr: fetched.append(s) or real(ro, s, e, fd, hdr))
    assert iamd.download("i", "f", dest, part_mb=named, progress=lambda s: None) == MD5
    assert sorted(fetched) == first


def test_the_manifest_is_asked_again_after_a_hiccup_but_not_after_a_refusal(monkeypatch):
    import io
    import urllib.error
    left, slept = [], []

    def urlopen(req, timeout=0):
        a = left.pop(0)
        if isinstance(a, Exception):
            raise a
        return io.BytesIO(a)
    monkeypatch.setattr(iamd.urllib.request, "urlopen", urlopen)

    def http_error(code, **h):
        return urllib.error.HTTPError("u", code, "no", h, None)
    left[:] = [http_error(502), ConnectionResetError(), b'{"cut sh', http_error(429, **{"Retry-After": "77"}), b'{"a": 1}']
    assert iamd.get_json("https://archive.org/metadata/x", sleep=slept.append) == {"a": 1} and slept == [2, 4, 8, 77]
    left[:] = [http_error(403)]
    with pytest.raises(urllib.error.HTTPError):
        iamd.get_json("https://archive.org/metadata/x", sleep=slept.append)
    assert len(slept) == 4


def test_the_login_comes_from_ia_ini(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("IA_CONFIG_FILE", raising=False)
    assert iamd.ia_headers() == {}
    (tmp_path / ".ia").write_text("[s3]\naccess = A\nsecret = B\n")
    assert iamd.ia_headers() == {"Authorization": "LOW A:B"}
    env = tmp_path / "env.ini"
    env.write_text("[s3]\naccess = A\nsecret = B\n[cookies]\nlogged-in-user = a%40b; path=/\nlogged-in-sig = s\n")
    monkeypatch.setenv("IA_CONFIG_FILE", str(env))
    assert iamd.ia_headers() == {"Cookie": "logged-in-user=a%40b; logged-in-sig=s"}
    assert iamd.ia_headers(str(tmp_path / ".ia")) == {"Authorization": "LOW A:B"}
    with pytest.raises(FileNotFoundError):
        iamd.ia_headers(str(tmp_path / "nope.ini"))

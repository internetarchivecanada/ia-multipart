#!/usr/bin/env python3
"""iamd -- parallel, resumable, verified downloads from archive.org.

The download twin of iamp.py. Brewster 2026-09-23: "I wonder if we
want a ia download multipart, kind of like ia upload multipart -- and then
we could download in parallel as well, which could speed things up."

WHY. One HTTP stream from far away is slow whatever the pipe: measured
2026-09-22/23 from Detroit, 0.1-1 MB/s per connection, with the same 2MB
range taking 20s from either node of a pair. tel-archives-ouvertes-fr
(6.9GB) took hours on one stream; the 11GB abstract corpus at 2.3MB/s is
75 minutes. Four ranges in flight are four streams.

HOW. The item's manifest gives size, md5 and the datanode pair (d1/d2/dir).
The file is split into fixed parts (--part-mb, default 64, less for a
file under 1 GiB); N workers fetch
Range requests and pwrite() each part at its offset into <dest>.part; every
finished part is journaled in <dest>.parts.json, so a death costs at most
one part and a rerun resumes. When every part is in, the md5 of the whole
file is checked against the manifest and the file is renamed into place.
Nothing else writes <dest>.

ROUTES ARE ADAPTIVE. Brewster 2026-09-23: "not all items are on multiple
servers, and not all servers serve at the same rate, so this has to be
adaptable." Measured the same minute: ia600600 1.47 MB/s, its pair node
ia800600 0.43 MB/s, and archive.org/download redirected to the SLOW one.
So the Router keeps a per-route moving average of per-stream throughput,
probes every route once, then sends each new part to the fastest one (with
1-in-8 exploration so a recovered node is rediscovered). A stream that is
crawling at under SLOW_FRAC of the best route's rate SWITCHES route
mid-part and continues from the byte it reached (Range from start+got), so
a slow node costs seconds, not a whole part. A solo-node item simply has
one route (the pair collapses when d1 == d2), and then the only adaptation
is the retry/backoff; four streams to one node is still within the cap.

    iamd.py ITEM NAME DEST [--jobs 4] [--part-mb N] [--config ia.ini]
    iamd.py 'https://archive.org/download/ITEM/NAME' [DEST]     # a link as copied from a browser; quote it
DEST may be a folder; with a link it may be left out (the file's own name, in
the current folder).
    (library: iamd.download(item, name, dest, jobs=4) -> md5)

Streams are capped PER FILE (default 4, ceiling 8 -- MAX_JOBS): one file
lives on one datanode pair, and that pair is what we must not badger.
Different items live on different machines, so fetching several items at
once is not multiplied against this cap.

Neither `ia download` (python) nor `ia-cli` (-j = concurrent FILES) does this.
"""
import argparse
import configparser
import hashlib
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

UA = "iamd/0.1 (+github internetarchivecanada/ia-multipart)"
# Brewster 2026-09-23: "I hope we only do 4 parallel downloader max so we
# dont badger the internet archive" -- then: "I would only restrict the 4 (or
# maybe it should be 8) on each item or file, since items generally live on
# different machines."  So the cap is PER FILE (one datanode pair), a hard
# ceiling of 8 with a default of 4, and it says nothing about how many
# different items a machine may be fetching at once. Downloads only --
# "uploads is a different matter" (iamp.py is not bound by this).
MAX_JOBS = 8
DEFAULT_JOBS = 4
STALL = int(os.environ.get("IAMD_STALL", "120"))        # per-read socket timeout
TRIES = int(os.environ.get("IAMD_PART_TRIES", "8"))
CHECK_EVERY = float(os.environ.get("IAMD_CHECK_EVERY", "5"))   # s between rate checks
SLOW_FRAC = float(os.environ.get("IAMD_SLOW_FRAC", "0.3"))    # switch below this x best
TRY_OTHERS_BELOW = float(os.environ.get("IAMD_TRY_OTHERS_BELOW", "1e6"))   # B/s: a stream this slow tries an unmeasured route
MIN_PART_MB = 4                                                # auto parts: see part_size
MANIFEST_TRIES = 6
MAX_SWITCHES = 6                                               # per part, no ping-pong
# READ SIZE AND RATE-CHECK GRANULARITY ARE THE SAME NUMBER, AND THAT IS THE
# BUG. 64 KiB, not 256: HTTPResponse.read(n) blocks until it has n bytes, and
# the socket timeout is per-recv, so a dribbling route keeps resetting it
# while read() sits there. The rate check below runs BETWEEN reads, so it
# cannot get a turn until the whole chunk arrives -- at 1 KB/s that is 262
# seconds per check on a 256 KiB chunk. The route-switch guard was therefore
# unreachable code for the one input it was written for: a trickler.
#
# The same defect was found and fixed in an ETD extractor's own download loop on
# 2026-09-25 (READ_CHUNK 1 MiB -> 64 KiB) after three separate runs were lost
# to it: a datanode on 09-22 (01:42-06:24), kb.dk at 15 KB/s on 09-23, and a
# worker wedged on web.archive.org for 41 minutes at 0% CPU on 09-25. This
# file has its own copy of the pattern and needs its own fix.
#
# A correctness setting, not tuning: at 64 KiB even a 1 KB/s trickle returns
# inside the 120s socket timeout, so the rate test always gets a turn.
CHUNK = 64 << 10


class Router:
    """Per-route throughput bookkeeping; picks the route a new stream should use."""
    def __init__(self, routes):
        self.routes = list(dict.fromkeys(routes))          # dedupe, keep order
        self.rate = {r: None for r in self.routes}         # EWMA B/s per stream
        self.errors = {r: 0 for r in self.routes}
        self.probing = set()                               # handed out, no sample yet
        self.n = 0
        self.lock = threading.Lock()

    def observe(self, route, nbytes, secs):
        if secs <= 0:
            return
        with self.lock:
            v = nbytes / secs
            self.probing.discard(route)
            old = self.rate[route]
            self.rate[route] = v if old is None else 0.7 * old + 0.3 * v

    def failed(self, route):
        with self.lock:
            self.errors[route] += 1
            self.probing.discard(route)
            if self.rate[route]:
                self.rate[route] *= 0.5                    # a failure is slow, too
            elif self.rate[route] is None:
                self.rate[route] = 0.0                     # probed: it failed

    def best(self, exclude=(), reserve=False):
        with self.lock:
            cands = [r for r in self.routes if r not in exclude]
            if not cands:
                return None
            # probe every route once -- but hand each unprobed route to ONE
            # stream, or four streams all start on the first route and
            # nothing ever learns the second exists
            unprobed = [r for r in cands if self.rate[r] is None and r not in self.probing]
            if unprobed:
                if reserve:
                    self.probing.add(unprobed[0])
                return unprobed[0]
            return max(cands, key=lambda r: self.rate[r] or 0)

    def pick(self, exclude=()):
        """Fastest known route, with 1-in-8 exploration of another so a node
        that recovered (or one we only saw while it was overloaded) gets
        re-measured."""
        with self.lock:
            self.n += 1
            explore = self.n % 8 == 0
        b = self.best(exclude, reserve=True)
        if explore and len(self.routes) > 1:
            others = [r for r in self.routes if r != b and r not in exclude]
            if others:
                with self.lock:
                    return min(others, key=lambda r: self.n % 7 + self.routes.index(r))
        return b

    def best_rate(self, exclude=()):
        with self.lock:
            vs = [self.rate[r] for r in self.routes if r not in exclude and self.rate[r]]
            return max(vs) if vs else None

    def unmeasured(self, exclude=()):
        """Is there a route nobody has measured or is measuring?"""
        with self.lock:
            return any(self.rate[r] is None and r not in self.probing for r in self.routes if r not in exclude)

    def summary(self):
        with self.lock:
            return " ".join(f"{_short(r)}={(self.rate[r] or 0)/1e6:.2f}MB/s"
                            f"{'!' + str(self.errors[r]) if self.errors[r] else ''}"
                            for r in self.routes)


def _short(url):
    h = url.split("/")[2]
    return h.split(".")[0] if h.endswith("archive.org") and h != "archive.org" else "download"


class _Switch(Exception):
    pass


def get_json(url, hdr=None, tries=MANIFEST_TRIES, sleep=None):
    """A 5xx, a 429, a reset or a timeout is asked again; any other answer is final."""
    sleep = sleep or time.sleep
    for i in range(1, tries + 1):
        wait = min(60, 2 ** i)
        try:
            req = urllib.request.Request(url, headers=dict(hdr or {}, **{"User-Agent": UA}))
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if i == tries or not (e.code == 429 or e.code >= 500):
                raise
            after = (e.headers or {}).get("Retry-After") or ""
            if after.isdigit():
                wait = min(900, max(wait, int(after)))
        except (OSError, http.client.HTTPException, ValueError):     # ValueError: a body cut short
            if i == tries:
                raise
        sleep(wait)


def manifest(item, name, hdr=None):
    """-> (size, md5, routes) for `name` in `item`."""
    d = get_json(f"https://archive.org/metadata/{urllib.parse.quote(item)}", hdr)
    f = next((f for f in d.get("files", []) if f.get("name") == name), None)
    if not f:
        raise FileNotFoundError(f"{item}/{name} not in the item's manifest")
    # direct node routes first (they are what we can measure and choose
    # between); archive.org/download last -- its redirect picks a node for us,
    # and it stays useful when the manifest names no node at all.
    routes = []
    qn = urllib.parse.quote(name, safe="/")        # names may hold spaces
    for nd in (d.get("d1"), d.get("d2")):          # a solo item has d1 == d2
        if nd and d.get("dir"):
            routes.append(f"https://{nd}{d['dir']}/{qn}")
    # alternate_locations.workable: replicas outside the main pair, e.g. in
    # Canada. The Router measures every route, so a replica only takes parts
    # when it is the faster one from here.
    for alt in ((d.get("alternate_locations") or {}).get("workable") or []):
        if isinstance(alt, dict) and alt.get("server") and alt.get("dir"):
            routes.append(f"https://{alt['server']}{alt['dir']}/{qn}")
    routes.append(f"https://archive.org/download/{item}/{qn}")
    # LOCAL REPLICAS FIRST. The Router still measures and decides; the order
    # only makes the local node the first probe and the tie-break.
    pre = _prefer_suffix()
    if pre:
        routes.sort(key=lambda u: not u.split("/")[2].endswith(pre))   # stable
    return int(f["size"]), f.get("md5", ""), list(dict.fromkeys(routes))


_PREFER = None


def _prefer_suffix():
    """Host suffix whose replicas come first: $IAMD_PREFER (e.g.
    ".ca.archive.org"; "none" disables), else this machine's own archive.org
    site when its full name is <host>.<site>.archive.org. Anywhere else: no
    preference."""
    global _PREFER
    env = os.environ.get("IAMD_PREFER")
    if env is not None:
        return "" if env in ("", "none") else env
    if _PREFER is None:                # getfqdn can be a slow DNS call: once
        parts = socket.getfqdn().lower().split(".")
        _PREFER = ("." + ".".join(parts[-3:])
                   if len(parts) >= 4 and parts[-2:] == ["archive", "org"] else "")
    return _PREFER


def part_size(size):
    """MiB a part when the caller names none: 64, less for a file under 1 GiB,
    so that it still has ~16 parts and its streams measure every route. A file
    of ~66 MB used to go as ONE part, all of it over whichever node came first
    -- 16 minutes on the slow node of a pair whose other node gave 5 MB/s."""
    return max(MIN_PART_MB, min(64, -(-size // (16 << 20))))


def plan_parts(size, part_mb):
    """-> [(index, start, end_inclusive)]"""
    ps = part_mb << 20
    return [(i, s, min(s + ps, size) - 1) for i, s in enumerate(range(0, size, ps))]


def _fetch_part(router, start, end, fd, hdr):
    """Fetch bytes start..end into fd at offset start, continuing from where
    it got to whenever the route changes (error, or crawling below SLOW_FRAC
    of the best route). -> bytes written (== end-start+1)."""
    want = end - start + 1
    got, switches, fails, last = 0, 0, 0, None
    exclude = ()
    while got < want:
        url = router.pick(exclude)
        if url is None:
            exclude = (); url = router.pick()
        try:
            req = urllib.request.Request(
                url, headers=dict(hdr, Range=f"bytes={start + got}-{end}"))
            with urllib.request.urlopen(req, timeout=STALL) as r:
                if getattr(r, "status", 206) != 206:
                    raise IOError(f"expected 206, got {getattr(r, 'status', '?')}")
                tw, gw = time.time(), 0                     # rate window
                while got < want:
                    chunk = r.read(min(CHUNK, want - got))
                    if not chunk:
                        break
                    os.pwrite(fd, chunk, start + got)
                    got += len(chunk); gw += len(chunk)
                    el = time.time() - tw
                    if el >= CHECK_EVERY:
                        router.observe(url, gw, el)
                        best = router.best_rate(exclude=(url,))
                        # nothing to compare with yet: do not sit on a slow
                        # route while another has never been looked at
                        if (gw / el < TRY_OTHERS_BELOW and switches < MAX_SWITCHES and got < want
                                and router.unmeasured(exclude=(url,))):
                            raise _Switch(url)
                        if (best and gw / el < SLOW_FRAC * best
                                and switches < MAX_SWITCHES and got < want):
                            raise _Switch(url)
                        tw, gw = time.time(), 0
                if gw:
                    router.observe(url, gw, time.time() - tw)
            if got < want:
                raise IOError(f"short read at {got} of {want}")
            return got
        except _Switch:
            switches += 1
            exclude = (url,)                               # not this one, next time
        except Exception as e:
            last = e
            router.failed(url)
            fails += 1
            if fails >= TRIES:
                raise last
            exclude = (url,) if len(router.routes) > 1 else ()
            time.sleep(min(5 * fails, 30))
    return got


def download(item, name, dest, jobs=DEFAULT_JOBS, part_mb=None, hdr=None, progress=print,
             seed=None):
    """Parallel resumable download; returns the verified md5. Raises on a
    size or md5 mismatch (the partial and journal are kept for a retry).

    `seed`: a file holding a CONTIGUOUS PREFIX of the target (a curl -C -
    partial, say). It is moved into place and every part that lies wholly
    inside it is credited, so switching tools mid-download loses nothing."""
    jobs = max(1, min(int(jobs), MAX_JOBS))       # per-file ceiling
    hdr = dict(hdr or {}, **{"User-Agent": UA})
    size, md5, routes = manifest(item, name, hdr)
    tmp, journal = dest + ".part", dest + ".parts.json"
    try:
        with open(journal) as f:
            j = json.load(f)
        if (j.get("size"), j.get("md5")) != (size, md5) or part_mb and j["part_mb"] != part_mb:
            j = {}
        part_mb = part_mb or j.get("part_mb")      # no size named: go on with the one the partial has
    except (OSError, ValueError, KeyError, AttributeError):
        j = {}
    part_mb = part_mb or part_size(size)
    if os.path.exists(dest) and os.path.getsize(dest) == size and md5:
        h = hashlib.md5()                     # idempotent: a finished file is not refetched
        with open(dest, "rb") as f:
            for b in iter(lambda: f.read(1 << 22), b""):
                h.update(b)
        if h.hexdigest() == md5:
            progress(f"{name}: already complete at {dest} (md5 {md5})")
            return md5
    parts = plan_parts(size, part_mb)
    done = set(j.get("done", []))
    if not (os.path.exists(tmp) and os.path.getsize(tmp) == size and done):
        done = set()
        if seed and os.path.exists(seed) and os.path.getsize(seed) <= size:
            have = os.path.getsize(seed)
            os.replace(seed, tmp)
            done = {i for i, s, e in parts if e < have}
            progress(f"{name}: seeded {len(done)} parts from the {have:,}-byte prefix at {seed}")
        with open(tmp, "ab") as f:               # preallocate (keeps a seed's bytes)
            f.truncate(size)
        # journal the credited parts NOW: a death before the first fetched
        # part lands must not forget the seed
        with open(journal, "w") as jf:
            json.dump({"size": size, "md5": md5, "part_mb": part_mb,
                       "done": sorted(done)}, jf)
    todo = [p for p in parts if p[0] not in done]
    progress(f"{name}: {size:,} B in {len(parts)} parts of {part_mb}MB, "
             f"{len(done)} done, {len(todo)} to fetch over {jobs} streams via "
             f"{len(routes)} route(s)")
    router = Router(routes)
    lock = threading.Lock()
    fd = os.open(tmp, os.O_WRONLY)
    t0, got = time.time(), [0]
    try:
        def one(p):
            i, s, e = p
            _fetch_part(router, s, e, fd, hdr)
            with lock:
                done.add(i); got[0] += e - s + 1
                with open(journal, "w") as jf:
                    json.dump({"size": size, "md5": md5, "part_mb": part_mb,
                               "done": sorted(done)}, jf)
                n = len(done)
                if n % max(1, len(parts) // 20) == 0 or n == len(parts):
                    el = time.time() - t0
                    progress(f"  {n}/{len(parts)} parts, {got[0]/1e6:,.0f} MB "
                             f"({got[0]/1e6/max(el,1e-9):.1f} MB/s, {el:.0f}s) "
                             f"routes: {router.summary()}")
        with ThreadPoolExecutor(max_workers=jobs) as ex:
            futs = [ex.submit(one, p) for p in todo]
            for f in as_completed(futs):
                f.result()                      # re-raise the first failure
    finally:
        os.close(fd)
    if os.path.getsize(tmp) != size:
        raise IOError(f"size mismatch: {os.path.getsize(tmp)} != {size}")
    h = hashlib.md5()
    with open(tmp, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    if md5 and h.hexdigest() != md5:
        # archive.org gives no md5 per part, so which part is bad is unknown:
        # forget them all. With the journal kept, every rerun would skip
        # straight to this check and fail the same way.
        with open(journal, "w") as jf:
            json.dump({"size": size, "md5": md5, "part_mb": part_mb, "done": []}, jf)
        raise IOError(f"md5 mismatch: {h.hexdigest()} != {md5} (journal reset: a rerun fetches every part again)")
    os.replace(tmp, dest)
    try:
        os.remove(journal)
    except OSError:
        pass
    progress(f"{name}: VERIFIED md5 {h.hexdigest()} in {time.time()-t0:.0f}s; "
             f"routes: {router.summary()}")
    return h.hexdigest()


def ia_headers(config=None):
    """The headers `ia download` would send, so that an access-restricted item
    your account may read downloads too: the login cookies of your ia.ini, else
    its S3 keys, else nothing. The file: `config`, else $IA_CONFIG_FILE, else
    ia's default places."""
    if config and not os.path.exists(os.path.expanduser(config)):
        raise FileNotFoundError(f"no config file {config}")
    for p in ([config] if config else
              [os.environ.get("IA_CONFIG_FILE"), "~/.config/internetarchive/ia.ini", "~/.config/ia.ini", "~/.ia"]):
        if p and os.path.exists(os.path.expanduser(p)):
            c = configparser.ConfigParser(interpolation=None)      # cookies hold % signs
            c.read(os.path.expanduser(p))
            if c.has_section("cookies") and c.items("cookies"):
                return {"Cookie": "; ".join(f"{k}={v.split(';')[0]}" for k, v in c.items("cookies"))}
            if c.has_option("s3", "access") and c.has_option("s3", "secret"):
                return {"Authorization": f"LOW {c['s3']['access']}:{c['s3']['secret']}"}
            return {}
    return {}


def is_url(s):
    return s.lower().startswith(("http://", "https://", "archive.org/", "www.archive.org/"))


def parse_url(url):
    """An archive.org file link -> (item, name). Takes /download/ITEM/NAME, /details/ITEM/NAME and a datanode's
    /N/items/ITEM/NAME; %20 and the like are decoded, ?query and #fragment dropped. Raises ValueError on anything else:
    only the item and name are used, so the account's cookie never goes to a host named in a link."""
    u = urllib.parse.urlsplit(url if "://" in url else "https://" + url)
    host = (u.hostname or "").lower()
    if host != "archive.org" and not host.endswith(".archive.org"):
        raise ValueError(f"not an archive.org link: {url}")
    seg = [x for x in u.path.split("/") if x]
    if seg[:1] in (["download"], ["details"]):
        seg = seg[1:]
    elif len(seg) > 1 and seg[0].isdigit() and seg[1] == "items":
        seg = seg[2:]
    else:
        raise ValueError(f"not a link to a file in an item (https://archive.org/download/ITEM/NAME): {url}")
    if len(seg) < 2:
        raise ValueError(f"this link names an item, not one of its files (add /NAME): {url}")
    return urllib.parse.unquote(seg[0]), urllib.parse.unquote("/".join(seg[1:]))


def target(what):
    """The command line's words -> (item, name, dest): ITEM NAME DEST, or URL [DEST]."""
    if is_url(what[0]):
        if len(what) > 2:
            raise ValueError("with a link, give at most one more word: where to save it")
        item, name = parse_url(what[0])
        dest = what[1] if len(what) > 1 else "."
    elif len(what) == 3:
        item, name, dest = what
    else:
        raise ValueError("give ITEM NAME DEST, or an archive.org link and optionally where to save it")
    if dest.endswith("/") or os.path.isdir(dest):
        dest = os.path.join(dest, os.path.basename(name))
    return item, name, dest


def main():
    ap = argparse.ArgumentParser(usage="iamd.py [options] ITEM NAME DEST | 'https://archive.org/download/ITEM/NAME' [DEST]")
    ap.add_argument("what", nargs="+", help="ITEM NAME DEST, or an archive.org link [DEST]; DEST may be a folder")
    ap.add_argument("--jobs", type=int, default=int(os.environ.get("IAMD_JOBS", str(DEFAULT_JOBS))),
                    help=f"parallel streams for this file (default {DEFAULT_JOBS}, ceiling {MAX_JOBS})")
    ap.add_argument("--part-mb", type=int, default=int(os.environ.get("IAMD_PART_MB") or 0),
                    help="part size in MiB (default 64, less for a file under 1 GiB)")
    ap.add_argument("--config", help="ia.ini of the account to read as (default: $IA_CONFIG_FILE, else ia's own)")
    a = ap.parse_args()
    try:
        item, name, dest = target(a.what)
    except ValueError as e:
        ap.error(str(e))
    try:
        download(item, name, dest, jobs=a.jobs, part_mb=a.part_mb, hdr=ia_headers(a.config),
                 progress=lambda s: print(s, flush=True))
    except Exception as e:
        print(f"FAILED: {type(e).__name__}: {e}", flush=True)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

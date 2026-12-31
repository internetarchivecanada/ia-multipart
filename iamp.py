#!/usr/bin/env python3
"""Resumable large-file uploads to archive.org via S3 multipart.

Why this exists: `ia upload` sends each file as one HTTP PUT. When a 4.5 GB
upload dies at 18% -- a dropped connection, a laptop sleep, an S3 hiccup --
everything restarts from byte zero, because archive.org keeps no partials for
plain PUTs. But IA's S3 endpoint DOES honor AWS-style multipart uploads
(verified 2026-08-26 against s3.us.archive.org), which turns every part into a
checkpoint: a death costs at most one part.

Protocol notes learned by probing, since none of this is in IA's docs:
  * part PUTs return NO ETag header;
  * the ETag the completion step expects is simply the part's md5;
  * the completion XML must quote it: <ETag>"d41d8..."</ETag> -- IA compares
    the XML string to its stored quoted etag literally.
The md5-as-etag rule is a feature: integrity is verified per part, by the
server, at completion time.

Resume: state (uploadId + finished parts) is journaled next to the source
file as <file>.iamp.json. Rerunning the same command skips finished parts.
The journal is per (file, item, remote name); a changed file (size or mtime)
invalidates it and starts a fresh upload.

One part or less: a file no bigger than one part goes up as a single plain
PUT (with Content-MD5, so IA still verifies it). A one-part multipart upload
costs IA two catalog tasks (the part, then the assembly) and resumes no
better than a PUT, since a death costs one part either way. --multipart
forces the multipart path anyway; --whole-max-gb N sends bigger files as one
PUT too (fewest tasks, but a death resends the whole file).

--header k:v goes on the initiate, the single PUT, and the completion
request: IA queues the follow-up task (e.g. derive) when the upload
completes, so a header like x-archive-queue-derive:0 (or --no-derive, the
same thing) must be on that request.

Usage:
  iamp.py ITEM FILE [--remote-name NAME] [--part-mb N] [--parallel 2]
          [--retries 6] [--no-derive] [--config ia.ini] [--multipart]
          [--metadata collection:opensource ...] [--header k:v ...]
  iamp.py ITEM FILE --chase --final-marker PATH     # a file still being written
Metadata headers only apply when the upload CREATES the item (same as ia).
"""
import argparse
import base64
import configparser
import hashlib
import io
import json
import mimetypes
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    import fcntl
except ImportError:            # Windows: no lock between two iamp runs of one file
    fcntl = None

S3 = "https://s3.us.archive.org"
TASKS_API = "https://archive.org/services/tasks.php"
MIB = 1024 * 1024
CHUNK = 8 * MIB                # files are read and sent in pieces of this size, never a whole part in memory
MIN_AUTO_MB = 100              # automatic part size: at least this ...
MAX_AUTO_PARTS = 16            # ... and at most this many parts (IA runs one catalog task per part)
MAX_PART_MB = 5120             # S3's own limit, 5 GiB
CHASE_PART_MB = 512            # --chase: the final size is not known yet
SLOW_MAX = 12 * 3600           # seconds one request keeps waiting while archive.org answers SlowDown
WHOLE_TRIES = 2                # a PUT bigger than one part that fails this often goes in parts instead

CONFIG = None                  # --config


def config_path():
    """--config, else $IA_CONFIG_FILE (as the ia CLI reads it), else ia's default places."""
    if CONFIG:
        return os.path.expanduser(str(CONFIG))
    if os.environ.get("IA_CONFIG_FILE"):
        return os.path.expanduser(os.environ["IA_CONFIG_FILE"])
    places = [os.path.expanduser(p) for p in
              ("~/.config/internetarchive/ia.ini", "~/.config/ia.ini", "~/.ia")]
    return next((p for p in places if os.path.exists(p)), places[0])


def auth_header():
    p = config_path()
    c = configparser.ConfigParser(interpolation=None)      # cookies in ia.ini hold % signs
    c.read(p)
    try:
        return f"LOW {c['s3']['access']}:{c['s3']['secret']}"
    except KeyError:
        sys.exit(f"no [s3] access/secret in {p}: run `ia configure`, or name the file with --config")


def file_md5(path, off=0, length=None):
    """md5 of a file, or of its bytes [off, off+length)."""
    h = hashlib.md5()
    with open(path, "rb") as f:
        f.seek(off)
        left = length
        while left is None or left > 0:
            b = f.read(CHUNK if left is None else min(CHUNK, left))
            if not b:
                break
            h.update(b)
            if left is not None:
                left -= len(b)
    return h.hexdigest()


class PartReader(io.RawIOBase):
    """A file-like view of bytes [off, off+length) that urllib streams as a
    request body. Make a fresh one per try: a sent stream cannot be rewound."""

    def __init__(self, path, off, length):
        self.f = open(path, "rb")
        self.f.seek(off)
        self.left = length

    def readable(self):
        return True

    def read(self, n=-1):
        n = self.left if n is None or n < 0 else min(n, self.left)
        b = self.f.read(min(n, CHUNK)) if n > 0 else b""
        self.left = self.left - len(b) if b else 0
        return b

    def close(self):
        self.f.close()
        super().close()


def request(method, url, data=None, headers=None, timeout=1800):
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Authorization": auth_header(),
                                          **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()


def slow_down(e, body=""):
    """archive.org's 503 "Slow Down": it is overloaded and nothing is wrong
    with the upload, so wait -- it is not a failed try."""
    return getattr(e, "code", None) == 503 and (
        "SlowDown" in body or "slow down" in str(getattr(e, "reason", "")).lower())


def error_body(e):
    try:
        return e.read()[:200].decode("utf-8", "replace") if hasattr(e, "read") else ""
    except Exception:
        return ""


def retrying(fn, tries, what, slow_max=0, sleep=None):
    """fn(), tried up to `tries` times. With slow_max > 0, SlowDown answers do
    not use up the tries until this call has waited that many seconds for them."""
    sleep = sleep or time.sleep
    i = slow = 0
    waited = 0.0
    while True:
        try:
            return fn()
        except OSError as e:                   # URLError and HTTPError are OSErrors
            body = error_body(e)
            if slow_down(e, body) and waited < slow_max:
                slow += 1
                # jitter, so parts refused together do not come back together
                wait = min(300, 15 * slow) * random.uniform(0.8, 1.2)
                waited += wait
                print(f"  {what}: archive.org says slow down ({slow}x) "
                      f"-- again in {wait:.0f}s", flush=True)
                sleep(wait)
                continue
            if i >= tries - 1:
                raise
            i += 1
            wait = min(300, 15 * i)
            print(f"  {what}: {getattr(e, 'code', None) or type(e).__name__} {body[:120]} "
                  f"-- retry in {wait}s ({i}/{tries})", flush=True)
            sleep(wait)


def meta_headers(pairs):
    """--metadata K:V pairs as x-archive-meta headers (applied only when the
    upload creates the item).

    A key given more than once is a LIST, and IA wants one numbered header per
    value -- x-archive-meta01-collection, x-archive-meta02-collection -- as the
    ia CLI sends it. One header per key kept only the LAST value: items created
    with `--metadata collection:web --metadata collection:<other>` silently
    left `web` out.

    Non-ASCII values are percent-encoded and wrapped as uri(...), IA's
    convention (the ia CLI's too). That goes for ANY non-ASCII, not only what
    latin-1 cannot hold: one raw 'e' with an accent in a description made S3
    answer the initiate with HTTP 500.

    "_" in a key is written "--", IA's spelling: a header name with an
    underscore is dropped on the way and the field never reaches the item."""
    reps = Counter(kv.split(":", 1)[0] for kv in pairs)
    nth, hdrs = Counter(), {}
    for kv in pairs:
        k, v = kv.split(":", 1)
        name = k.replace("_", "--")
        if not v.isascii():
            v = "uri(" + urllib.parse.quote(v) + ")"
        if reps[k] > 1:
            nth[k] += 1
            hdrs[f"x-archive-meta{nth[k]:02d}-{name}"] = v
        else:
            hdrs[f"x-archive-meta-{name}"] = v
    return hdrs


def content_type(remote):
    """Content-Type from the name, as `ia upload` sets it. It must be given at
    upload time, or IA serves the file as text/plain (an .html shows as source)."""
    t, encoding = mimetypes.guess_type(remote)
    if not t or encoding:        # x.json.gz is not JSON
        return {}
    text = t.startswith("text/") or t.endswith(("json", "javascript"))
    return {"Content-Type": t + ("; charset=UTF-8" if text else "")}


def complete_task_queued(item, uid, tries=4, wait=15):
    """True when archive.org already holds a task completing upload `uid` on
    `item` (queued, running or done). Raises when the tasks API cannot say
    after `tries`: resending blind is what queues a duplicate."""
    url = TASKS_API + "?" + urllib.parse.urlencode(
        {"identifier": item, "catalog": 1, "history": 1, "summary": 0, "limit": 200})
    for i in range(tries):
        try:
            _, body = request("GET", url, timeout=120)
            v = json.loads(body).get("value") or {}
            for t in (v.get("catalog") or []) + (v.get("history") or []):
                args = t.get("args")
                if isinstance(args, dict) and args.get("complete_multipart_upload_id") == uid:
                    return True
            return False
        except (OSError, ValueError) as e:
            print(f"  tasks API: {type(e).__name__} {e} -- retry in {wait * (i + 1)}s "
                  f"({i + 1}/{tries})", flush=True)
            time.sleep(wait * (i + 1))
    raise RuntimeError(f"cannot tell whether {item} already has the complete task for {uid[:36]} "
                       "(tasks API unreachable); journal kept -- rerun to check again")


def finish_upload(item, uid, state, journal, tries, post, queued=None, sleep=None):
    """post() the completion -- at most once per accepted upload.

    archive.org queues the assembly task when it ACCEPTS a completion. If the
    reply is then lost (a timeout, a reset), a blind retry queues a second task
    for the same uploadId; that one fails, because the parts are already
    joined, and a failed task blocks the item. So the journal records
    `complete_sent` before the first POST, and any later attempt -- a retry
    here, or a rerun after a crash -- first asks the tasks API whether the item
    already has a task for this uploadId, and sends again only if it has none."""
    sleep = sleep or time.sleep
    queued = queued or (lambda: complete_task_queued(item, uid))
    i = waited = 0
    while True:
        if state.get("complete_sent") and queued():
            print(f"archive.org already has the complete task for {uid[:36]}...: "
                  "not sending it again", flush=True)
            return "already"
        state["complete_sent"] = int(time.time())
        journal.write_text(json.dumps(state))
        try:
            post()
            return "sent"
        except OSError as e:
            body = error_body(e)
            if slow_down(e, body) and waited < SLOW_MAX:
                waited += 300
                print("  complete: archive.org says slow down -- again in 300s", flush=True)
                sleep(300)
                continue
            if i >= tries - 1:
                raise
            i += 1
            wait = min(300, 15 * i)      # also lets an accepted task reach the queue before we look
            print(f"  complete: {getattr(e, 'code', None) or type(e).__name__} {body[:120]} "
                  f"-- checking the task queue in {wait}s ({i}/{tries})", flush=True)
            sleep(wait)


def journal_path(src):
    return src.with_name(src.name + ".iamp.json")


def hold_file_lock(src, seen=None, poll=2):
    """An exclusive lock on <file>.iamp.lock, held until the upload ends: a
    second iamp of the SAME file waits here.

    Two at once would read the same journal, share its uploadId and both
    complete it; the second completion fails and blocks the item. `seen` gets
    the other run's last journal, for sent_by_the_other()."""
    if fcntl is None:
        return None
    f = open(src.with_name(src.name + ".iamp.lock"), "a")
    said = False
    while True:                  # polled, not blocked on: the other run removes its journal when it finishes
        if said and seen is not None:
            try:
                j = journal_path(src)
                seen.update(sig=json.loads(j.read_text()).get("sig") or {}, at=j.stat().st_mtime)
            except (OSError, ValueError):
                pass             # none yet, or caught half written: keep the last one read
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return f
        except BlockingIOError:
            if said:
                time.sleep(poll)
            else:
                print(f"another iamp is uploading {src.name}; waiting for it", flush=True)
                said = True


def sent_by_the_other(src, item, remote, seen):
    """True when the iamp we waited for has just sent this same file under this
    same name, so sending it again would be waste.

    Only a finished run removes its journal, so: a journal seen while waiting,
    for this item + name, gone now, and the file unchanged since. Anything else
    (no journal seen, another target, a newer file, a run that died) uploads."""
    sig = seen.get("sig") or {}
    if (sig.get("item"), sig.get("remote")) != (item, remote) or journal_path(src).exists():
        return False
    st = src.stat()
    if sig.get("chase"):         # its journal names no size: the file must be older than the last part's record
        return st.st_mtime <= seen["at"]
    return (sig.get("size"), sig.get("mtime")) == (st.st_size, int(st.st_mtime))


def auto_part_mb(size, parallel=1):
    """Part size (MiB) when --part-mb is not given: 100, more for a file that
    would need over 16 parts (or over 2 per worker), so a big file does not
    queue a task per 100 MiB on its item."""
    most = max(MAX_AUTO_PARTS, 2 * parallel)
    return min(MAX_PART_MB, max(MIN_AUTO_MB, -(-size // (most * MIB))))


def read_journal(journal, sigs, part_given):
    """The state of an unfinished upload matching one of `sigs`, or None. When
    the caller names no part size the journal's own is kept: the parts already
    up were cut with it."""
    try:
        state = json.loads(journal.read_text())
        old = dict(state["sig"])
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError):
        print("unreadable journal; starting fresh")
        return None
    for sig in sigs:
        if old == (sig if part_given else {**sig, "part_bytes": old.get("part_bytes")}):
            return state
    print("source or target changed since the journal; starting fresh")
    return None


def put_whole(url, src, hdrs, tries, slow_max=0):
    """One PUT of the whole file, with Content-MD5 so archive.org checks the bytes."""
    size = src.stat().st_size
    md5 = file_md5(src)
    h = {**hdrs, "Content-Length": str(size), "x-archive-size-hint": str(size),
         "Content-MD5": base64.b64encode(bytes.fromhex(md5)).decode()}
    retrying(lambda: request("PUT", url, data=PartReader(src, 0, size), headers=h),
             tries, "put", slow_max=slow_max)
    print(f"put {size} bytes (md5 {md5})")


def main():
    ap = argparse.ArgumentParser(description="Resumable large-file uploads to archive.org")
    ap.add_argument("item")
    ap.add_argument("file", type=Path)
    ap.add_argument("--remote-name")
    ap.add_argument("--part-mb", type=int, default=int(os.environ.get("IAMP_PART_MB") or 0),
                    help="part size MiB (min 5, AWS convention; max 5120). "
                         "Default: 100, more for a file over ~1.6 GB, so it has "
                         "at most 16 parts. A death costs at most one part per "
                         "worker. $IAMP_PART_MB sets the default")
    ap.add_argument("--retries", type=int, default=6)
    ap.add_argument("--parallel", type=int, default=int(os.environ.get("IAMP_PARALLEL") or 2),
                    help="concurrent part uploads (default 2; $IAMP_PARALLEL "
                         "sets the default). Parts stream from disk, so a "
                         "worker costs no memory. Far from archive.org, where "
                         "one stream gets a fraction of the uplink, try "
                         "--parallel 12 --part-mb 25")
    ap.add_argument("--metadata", action="append", default=[],
                    metavar="K:V", help="x-archive-meta-* if item is created")
    ap.add_argument("--header", action="append", default=[], metavar="K:V")
    ap.add_argument("--no-derive", action="store_true",
                    help="queue no derive: --header x-archive-queue-derive:0")
    ap.add_argument("--config", type=Path,
                    help="ia.ini whose keys upload (default: $IA_CONFIG_FILE, "
                         "else ia's own default)")
    ap.add_argument("--multipart", action="store_true",
                    help="use multipart even for a file that fits in one part")
    ap.add_argument("--whole-max-gb", type=float,
                    default=float(os.environ.get("IAMP_WHOLE_MAX_GB") or 0),
                    help="send a file up to this size as ONE PUT, one IA task, "
                         "even if it is bigger than a part (default 0: off). "
                         "Nothing to resume: a death resends the file; after "
                         "2 failures it goes in parts")
    ap.add_argument("--chase", action="store_true",
                    help="the source is APPEND-ONLY and still growing: upload "
                         "full parts as they fall behind the writer, complete "
                         "only after --final-marker appears")
    ap.add_argument("--final-marker", type=Path,
                    help="chase: path whose EXISTENCE means the writer has "
                         "closed the file")
    ap.add_argument("--poll", type=float, default=10.0,
                    help="chase: seconds between growth checks")
    ap.add_argument("--chase-timeout", type=float, default=8 * 3600,
                    help="chase: give up (exit 3, journal kept) after this many "
                         "seconds without the marker")
    a = ap.parse_args()
    global CONFIG
    CONFIG = a.config

    src = a.file
    if a.chase:
        if not a.final_marker:
            ap.error("--chase needs --final-marker")
        t_wait = time.time()
        while not src.exists():
            if time.time() - t_wait > a.chase_timeout:
                print(f"chase: {src} never appeared")
                return 3
            time.sleep(a.poll)

    seen = {}
    lock = hold_file_lock(src, seen)
    try:
        return upload(a, src, seen)
    finally:
        if lock:
            lock.close()


def upload(a, src, seen):
    """main()'s work, with the file's lock held. Returns the exit code."""
    remote = a.remote_name or src.name
    base = f"{S3}/{a.item}/{urllib.parse.quote(remote)}"
    link = f"https://archive.org/download/{a.item}/{remote}"
    journal = journal_path(src)

    if sent_by_the_other(src, a.item, remote, seen):
        print(f"complete: {link} (the iamp we waited for sent it; not sent again)")
        return 0

    st = src.stat()
    size = st.st_size
    part_mb = min(MAX_PART_MB, max(5, a.part_mb)) if a.part_mb else \
        CHASE_PART_MB if a.chase else auto_part_mb(size, a.parallel)

    # A chase's identity leaves out size and mtime (the file is growing). Its
    # journal gets the plain identity before the completion, so either command
    # can finish an upload that died there.
    target = {"item": a.item, "remote": remote, "part_bytes": part_mb * MIB}
    plain = {"size": size, "mtime": int(st.st_mtime), **target}
    sigs = [{"chase": True, **target}, plain] if a.chase else [plain]
    state = read_journal(journal, sigs, bool(a.part_mb))
    if state:
        part_mb = state["sig"]["part_bytes"] // MIB
        state["sig"] = {**sigs[0], "part_bytes": part_mb * MIB}
    part_bytes = part_mb * MIB
    n_parts = max(1, -(-size // part_bytes))

    user_hdrs = dict(kv.split(":", 1) for kv in a.header)
    if a.no_derive:
        user_hdrs["x-archive-queue-derive"] = "0"
    create_hdrs = {"x-archive-auto-make-bucket": "1", **content_type(remote),
                   **meta_headers(a.metadata), **user_hdrs}

    fits = n_parts == 1
    if not state and not a.multipart and not a.chase and (fits or size <= a.whole_max_gb * 1e9):
        # one PUT, one IA task; for one part's worth, resuming would cost the same
        try:
            put_whole(base, src, create_hdrs, a.retries if fits else min(WHOLE_TRIES, a.retries),
                      slow_max=SLOW_MAX if fits else 0)
            journal.unlink(missing_ok=True)   # a stale journal from an older version of the file
            print(f"complete: {link}")
            return 0
        except OSError as e:
            code = getattr(e, "code", None)
            if fits or 400 <= (code or 0) < 500:
                raise
            print(f"whole PUT failed ({code or type(e).__name__}): sending it in "
                  "parts, so a failure costs one part", flush=True)

    if not state:
        _, body = retrying(
            lambda: request("POST", base + "?uploads", headers=create_hdrs),
            a.retries, "initiate", slow_max=SLOW_MAX)
        upload_id = ET.fromstring(body).findtext("{*}UploadId") or \
            ET.fromstring(body).findtext("UploadId")
        state = {"sig": sigs[0], "upload_id": upload_id, "parts": {}}
        journal.write_text(json.dumps(state))
        print(f"initiated {upload_id[:36]}... "
              + (f"(parts of {part_mb} MiB as the file grows)" if a.chase else
                 f"({n_parts} parts x {part_mb} MiB)"))
    else:
        print(f"resuming {state['upload_id'][:36]}... "
              f"({len(state['parts'])}{'' if a.chase else f'/{n_parts}'} parts already up)")

    uid = state["upload_id"]
    t0 = time.time()
    lock = threading.Lock()   # the journal
    sent = 0

    def send(pn):
        # read from disk twice: once for the md5 (the ETag IA checks at
        # completion), once as the request body
        nonlocal sent
        off = (pn - 1) * part_bytes
        length = max(0, min(part_bytes, src.stat().st_size - off))
        md5 = file_md5(src, off, length)
        url = f"{base}?partNumber={pn}&uploadId={uid}"
        retrying(lambda: request("PUT", url, data=PartReader(src, off, length),
                                 headers={"Content-Length": str(length)}),
                 a.retries, f"part {pn}", slow_max=SLOW_MAX)
        with lock:
            state["parts"][str(pn)] = md5
            journal.write_text(json.dumps(state))     # checkpoint
            sent += length
            done = len(state["parts"])
            of = f"{pn}" if a.chase else f"{pn}/{n_parts}"
            pct = "" if a.chase else f"{100 * done // n_parts}%, "
            print(f"part {of} up ({pct}~{sent / MIB / max(time.time() - t0, 1):.1f} MiB/s)",
                  flush=True)

    def send_missing(upto):
        pns = [pn for pn in range(1, upto + 1) if str(pn) not in state["parts"]]
        if a.parallel > 1 and len(pns) > 1:
            with ThreadPoolExecutor(a.parallel) as ex:
                # list() so a failed part raises here rather than being dropped
                list(ex.map(send, pns))
        else:
            for pn in pns:
                send(pn)

    if a.chase:
        # Only parts completely behind the writer are cut, and append-only
        # means those bytes can never change under the upload.
        t_chase = time.time()
        while True:
            final = a.final_marker.exists()      # looked at BEFORE the size
            send_missing(src.stat().st_size // part_bytes)
            if final:
                break
            if time.time() - t_chase > a.chase_timeout:
                print("chase: the final marker never appeared; journal kept -- "
                      "rerun to go on")
                return 3
            time.sleep(a.poll)
        st = src.stat()
        n_parts = max(1, -(-st.st_size // part_bytes))
        send_missing(n_parts)
        state["sig"] = {**target, "size": st.st_size, "mtime": int(st.st_mtime),
                        "part_bytes": part_bytes}
        journal.write_text(json.dumps(state))
    else:
        send_missing(n_parts)

    xml = "<CompleteMultipartUpload>" + "".join(
        f'<Part><PartNumber>{i}</PartNumber><ETag>"{state["parts"][str(i)]}"'
        f"</ETag></Part>" for i in range(1, n_parts + 1)
    ) + "</CompleteMultipartUpload>"
    finish_upload(a.item, uid, state, journal, a.retries,
                  lambda: request("POST", f"{base}?uploadId={uid}",
                                  data=xml.encode(), headers=user_hdrs))
    journal.unlink(missing_ok=True)
    print(f"complete: {link}\n"
          f"(assembly takes ~a minute or more; the file appears after it)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

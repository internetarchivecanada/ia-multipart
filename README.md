# ia-multipart

**Resumable large-file uploads to archive.org — and, since 2026-09-23,
parallel resumable downloads.** Two small tools, no dependencies beyond
Python 3 (and your existing `ia` configuration for uploads).

| | tool | what it does |
|---|---|---|
| up | `iamp.py` | S3 multipart upload, journaled parts, kill-and-resume |
| down | `iamd.py` | Range-part download over 4 (up to 8) streams per file, adaptive across the item's datanodes, journaled parts, md5-proved |

```
./iamp.py my-item /path/to/big-file.gz --metadata collection:opensource
# ... dies at 43% (laptop sleep, dropped wifi, S3 hiccup) ...
./iamp.py my-item /path/to/big-file.gz          # resumes at 43%
```

## Why

`ia upload` sends each file as a single HTTP PUT. archive.org keeps no
partials for plain PUTs, so a 4.5 GB upload that dies at 18% restarts from
byte zero — which on a residential uplink can mean losing an hour per
failure, repeatedly. (This tool exists because exactly that happened, twice
in one day, to the Internet Archive Europe ETD project.)

IA's S3 endpoint (`s3.us.archive.org`) honors AWS-style **multipart
uploads**, which turn every part into a server-acknowledged checkpoint: a
death costs at most one part per worker (100 MiB each, more for files over
~1.6 GB). `iamp.py` journals progress
next to the source file (`<file>.iamp.json`) and rerunning the identical
command skips finished parts. When the source file changes (size or mtime),
the journal invalidates itself and the upload starts fresh.

It also looks after archive.org's side:

- **Fewer catalog tasks.** archive.org runs one task per part, so a big file
  gets bigger parts (at most 16) instead of a task per 100 MiB, and a file that
  fits in one part goes up as one plain PUT.
- **"Slow Down" means wait.** When archive.org answers 503 SlowDown it is
  overloaded and nothing is wrong with the upload: `iamp.py` waits and asks
  again (for up to 12 hours per request) without using up `--retries`.
- **Never two completions for one upload.** If the reply to the completion is
  lost, archive.org may already have queued the assembly; a blind retry queues a
  second one, which fails and blocks the item. `iamp.py` looks in the item's
  task list first and resends only if the task is not there.
- **One `iamp.py` per file.** A second run on the same file waits for the first,
  and does not send the file again if the first just did (not on Windows, which
  has no `fcntl`).

## Protocol notes (learned by probing, 2026-08-26 — none of this is documented)

Verified against `s3.us.archive.org` with round-trip md5 checks, including a
kill-and-resume mid-upload:

1. `POST /{bucket}/{key}?uploads` initiates and returns an `UploadId`;
   `x-archive-auto-make-bucket` and `x-archive-meta-*` headers work here
   exactly as on plain PUTs.
2. `PUT /{bucket}/{key}?partNumber=N&uploadId=…` uploads a part — but IA
   returns **no ETag header**, unlike AWS.
3. The ETag the completion step expects is simply the **part's md5**,
   lowercase hex.
4. The completion XML must **quote** it — `<ETag>"d41d8…"</ETag>` — because
   IA compares the XML string to its stored quoted etag literally.
5. Completion **verifies every part's md5 server-side** and fails loudly on
   mismatch (`InvalidPart`, naming the expected value), so integrity checking
   is built into the protocol rather than bolted on.
6. Assembly is asynchronous: the object 404s (or serves an interim
   placeholder page, ~137 KB) for a minute or so after completion. Verify by
   size *and* checksum, never by "the URL returned 200".
7. Minimum part size follows the AWS convention (5 MiB for non-final parts).
8. Each multipart upload becomes **two catalog tasks** on the item: an
   `s3-put` for the part data and an `s3-put-complete-multipart` for the
   assembly. The follow-up task is queued when the upload *completes*:
   completion tasks carried `"next_cmd": "derive"` although the initiate
   request had sent `x-archive-queue-derive:0` (seen 2026-10-07 in
   `ia tasks`). So `iamp.py` now sends `--header` values on the completion
   request too, and a file that fits in one part goes up as one plain PUT
   (one task; `x-archive-queue-derive` is honored on plain PUTs, as with
   `ia upload`).

## Usage

```
iamp.py ITEM FILE
  --remote-name NAME     name in the item (default: basename)
  --part-mb N            part size in MiB, 5 to 5120. Default: 100, more for a
                         file over ~1.6 GB so that it has at most 16 parts. A
                         death costs at most one part per worker
  --parallel 2           concurrent part uploads. Parts stream from disk, so a
                         worker costs no memory
  --retries 6            per-request tries, with a growing wait between them
  --no-derive            queue no derive (same as --header x-archive-queue-derive:0)
  --config FILE          the ia.ini whose keys upload
  --metadata K:V         x-archive-meta-* (applies if the item is created);
                         repeat a key for a list: --metadata collection:a --metadata collection:b
  --header K:V           any extra header (sent on the initiate, the single PUT
                         and the completion request), e.g.
                         x-archive-keep-old-version:0
  --multipart            use multipart even when the file fits in one part
                         (by default such a file is one PUT with Content-MD5:
                         one IA task instead of two, and a death costs the same)
  --whole-max-gb N       send files up to N GB as ONE PUT even if bigger than a
                         part: one IA task, but a death resends the whole file.
                         After 2 failures it goes in parts. Default: off
```

`$IAMP_PART_MB`, `$IAMP_PARALLEL` and `$IAMP_WHOLE_MAX_GB` set the defaults of
those three options. Far from archive.org, where one TCP stream gets only a
fraction of the uplink, more and smaller parts help: from Europe we measured
about 200 KB/s with one stream and 7 MB/s with `--parallel 12`.

**A file that is still being written** can go up while it grows, if it is
append-only:

```
iamp.py ITEM FILE --chase --final-marker PATH [--poll 10] [--chase-timeout 28800]
```

Full parts are sent as soon as the writer is past them; the upload completes
once PATH exists, which the writer creates after closing the file. If PATH does
not appear in time, `iamp.py` exits with 3 and keeps the journal, so the same
command goes on from there.

Credentials come from `--config`, else `$IA_CONFIG_FILE`, else
`~/.config/internetarchive/ia.ini` (run `ia configure` once).

## Caveats

- The journal trusts its own record of uploaded parts; it does not re-list
  parts server-side on resume. A journal deleted mid-upload means starting
  over (the orphaned upload id is eventually garbage-collected by IA).
- `<file>.iamp.lock` (empty) stays next to the source file afterwards. It can be
  deleted when no `iamp.py` is running on that file.
- One file per invocation, by design. Loop for many files; the interesting
  problem was never the loop.

## Downloads: `iamd.py`

```
./iamd.py etd-work-files abstract-texts.jsonl.gz ./abstract-texts.jsonl.gz
./iamd.py 'https://archive.org/download/ITEM/NAME' [DEST]     # or a link copied from a browser; quote it
  --jobs 4        parallel streams for THIS file (default 4, ceiling 8)
  --part-mb N     part size; a death costs at most this much per stream.
                  Default: 64, less for a file under 1 GiB, so that it has
                  parts enough to try every server
  --config FILE   the ia.ini of the account to read as
```

DEST may be a folder; with a link it may be left out. Links to
`/download/ITEM/NAME`, `/details/ITEM/NAME` and a file on a datanode all work.

It reads as your `ia` account (`--config`, else `$IA_CONFIG_FILE`, else `ia`'s
default file), so files your account may read in access-restricted items
download too. Without an account it downloads public files.

**Why.** One HTTP stream from far away is slow whatever the pipe: from the
US Midwest we measured 0.4–1.5 MB/s per connection to archive.org datanodes,
so an 11 GB file was a 75-minute single stream on a good day and never
finished on a laptop that goes offline. Neither `ia download` nor `ia-cli`
splits a file into ranges (`ia-cli -j` parallelises across *files*).

**How.** The item's `/metadata` gives the file's size, md5 and datanodes
(`d1`, `d2`, `dir`), and any further copies (`alternate_locations`). The file is split into fixed parts; workers fetch
`Range:` requests and `pwrite()` each part at its offset into `<dest>.part`;
every finished part is journaled in `<dest>.parts.json`, so a death costs at
most one part and rerunning the same command resumes. When all parts are in,
the whole file's md5 is checked against the manifest and it is renamed into
place. If the md5 is wrong, the journal is emptied and the next run fetches
every part again. A `seed=` (library) lets a `curl -C -` partial be credited instead of
refetched.

**Routes are adaptive** because not every item is on two servers and the two
do not serve at the same rate (measured the same minute: one node of a pair
at 1.47 MB/s, the other at 0.43, and `archive.org/download` redirecting to
the slow one). Each route is probed once, then new parts go to the fastest by
a per-stream throughput average, with 1-in-8 exploration so a recovered node
is rediscovered; a stream crawling under 0.3x the best route switches route
mid-part and continues from the byte it reached. A solo-node item (`d1 ==
d2`) simply has one direct route plus the redirect. On a machine inside
archive.org, the copy at its own site is tried first; `$IAMD_PREFER` (e.g.
`.ca.archive.org`, or `none`) sets that by hand.

**The cap is per file.** One file lives on one datanode pair, and that pair
is what we must not badger: default 4 streams, hard ceiling 8 (`MAX_JOBS`,
in code). Different items live on different machines, so fetching several
items at once is not counted against it. Measured on the 11 GB file above:
single curl 4.4 MB/s at best, four static streams 3.3 MB/s (two thirds of
them stuck on the slow node), four adaptive streams 4.4–4.8 MB/s sustained.

Library use: `iamd.download(item, name, dest, jobs=4, part_mb=None, seed=None,
hdr=iamd.ia_headers()) -> md5` (leave `hdr` out to read without an account). Raises on size/md5 mismatch and keeps the partial for a retry.

Tests: `python3 -m pytest tests/` (needs `pytest`; a local Range-honouring
HTTP server stands in for the datanodes, including a throttled one; the upload
tests make no request to archive.org).

Built by the Internet Archive Europe ETD project
(github.com/internetarchivecanada/etd). Tests ran against items in
`test_collection`, which archive.org expires automatically.

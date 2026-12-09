# Sparse disk repair forks

A repair engineer can checkpoint an input disk and create writable forks for independent repairs. The local SQLite WAL store uses fixed 4 KiB blocks, with absent mappings read as zero. A checkpoint or fork copies populated mappings and shares content-addressed block bytes. Writing a block replaces the mapping in one fork. Discard and all-zero writes remove mappings. Checkpoints are read only. An edit context commits all block changes together on normal exit and rolls back on an exception. A view context observes one SQLite snapshot, including across a concurrent commit.

Use Python 3.11 on POSIX with the standard-library SQLite module. The tests use local SQLite files and synthetic blocks. The database retains unreferenced payloads. The process-interruption test uses SIGKILL and a reopened database on the same host. Power loss and storage faults are outside that test.

## Integrity protection and recovery

Payload bytes in the content table can be overwritten in place after an
image is sealed. Every reader now verifies a block against its content
identity (the SHA-256 digest) before handing bytes out: `read()`,
`view().read()`, `merge_conflicts()` and `copy_raw()` raise an
`ImageError` containing `block checksum` instead of delivering corrupt
bytes. A genuinely missing mapping is still an implicit zero block, so a
hole and a zero-filled corruption are distinguishable.

`ImageStore.protect(name)` generates durable recovery data for a sealed
image in sidecar files under `<repository>.guard/` (never inside the
content table, whose payload bytes are the only thing assumed to fail)
and returns the number of distinct non-zero content blocks. At most four
images per repository, 65,536 logical blocks and 4,096 distinct contents
per image. All source bytes must still match their digests, otherwise the
call raises `block checksum` and leaves no reserved directory behind;
re-protecting the same name returns the stored count unchanged. Recovery
uses two GF(256) Reed-Solomon parity blocks, so any one or two damaged
distinct contents can be rebuilt regardless of how many branches or
positions reference them. The sidecar for 4,096 contents is about
136 KiB.

`ImageStore.scrub(name, on_event=None)` restores payloads inside one
protection scope. It emits `('scanned', n)` after the initial read-only
inspection (with no connection held, so another process can commit
ordinary edits meanwhile), re-evaluates under a write transaction, then
emits `('staged', n)` once the repair is staged but not yet committed.
One or two damaged contents are repaired in a single atomic in-place
`blob` update (mappings and references never change, and views opened
before the commit keep their old snapshot); three or more raise
`unrecoverable` and leave every byte untouched. A SIGKILL between
`staged` and the commit leaves the original failure observable on
reopen, and rerunning the scrub completes the repair. Collection jobs
never write or confirm a batch whose frozen bytes fail verification, and
the same job resumes after the repair.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo interrupts a real process after uncommitted pages reach the WAL. Reopening shows `AAAA`. A new commit changes only the repair fork to `RRRR`, the checkpoint retains `AAAA` and a discarded block reads `00000000` in hex.

## Online read stream (`serve_reads`)

`disk_forks.serve_reads(store_path, socket_path)` (or the embedded
`ReadServer(store_path, socket_path)` context manager) serves an existing
repository over a Linux Unix-domain stream socket, so one local connection
can inspect many image ranges without holding a SQLite snapshot open.
Each accepted `OPEN` fixes one committed read version for that request:
the block-to-content-digest mapping is captured in a transaction that
finishes immediately, and content-addressed blob bytes are never deleted
by ordinary edits. A long read can therefore pause for credits while
other processes commit and run `wal_checkpoint(TRUNCATE)` — the truncate
never reports busy — and still resume on its original bytes, including
implicit zero blocks for holes.

Frames are `IF`, version `1`, a one-byte type, a four-byte nonzero
request number and a four-byte body length (all integers unsigned big
endian). Requests are `OPEN(1)` (start block, block count, then the UTF-8
image name; 1–16,384 blocks), `CREDIT(2)` (a positive four-byte grant of
DATA frames; unused credit never exceeds the blocks owed) and
`CANCEL(3)` (empty body). Responses reuse the header and request number:
`OPENED(129)`, `END(131)` and `CANCEL_ACK(132)` have empty bodies,
`DATA(130)` carries a four-byte logical block number plus a full 4 KiB
block, and `ERROR(255)` carries an ASCII error word
(`bad_request`, `busy`, `read_error`). DATA is only sent against credit,
strictly in logical block order, and a block corrupt either when the
version was fixed or at delivery ends the request with `read_error`.

Each connection allows two active requests and the whole service four; a
full `OPEN` answers `busy` without taking a slot. A successful `CANCEL`
ends with `CANCEL_ACK` and frees the slot (frames already fully sent may
arrive first); disconnecting releases every slot the connection held.
Framing faults (bad magic/version or a declared body over 520 bytes)
close only the offending connection, while other validity failures answer
`bad_request` and leave healthy requests untouched. A blocked reader
bounds its own buffering, so other connections' short reads never stall;
four concurrent maximum-range reads keep the service process's added RSS
under 32 MiB and add no service temp files. Ordinary edits, sealing and
the `view()` snapshot behaviour are unchanged.


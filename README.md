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
python3 -B acceptance_replica.py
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

## Cross-site exchange packs (`pack_exchange` / `read_exchange` /
`install_exchange`)

Two repair stations can exchange several sealed images as one
content-deduplicated package. `ImageStore.pack_exchange(names, put)`
takes 1–4 distinct sealed image names (repository naming and 4 KiB block
semantics; geometry at most 8,192 blocks) and calls the one-shot external
medium `put(part, data)` for every distinct non-zero 4 KiB content: the
same content shared by any number of volumes is delivered once. `part`
values are unique contiguous non-negative integers; each `data` is
1–32,768 bytes (whole blocks concatenated, at most eight per piece); at
most 8,192 pieces are sent. Every source payload is SHA-256 verified
before the medium is touched, so a corrupt source sends no pieces; invalid
arguments, an unreadable source or an `OSError` rejection from `put`
raise `ImageError` and no catalog is returned (pieces already accepted
are orphaned and stay with the caller). The successful return is a
catalog `bytes` object of at most 4 MiB describing the volumes, their
holes and each content's digest plus its `(part, offset)` placement. For
the acceptance fixture of four 8,192-block volumes sharing 4,096
contents and adding 1,024 unique contents each (8,192 distinct
incompressible blocks), all pieces plus the catalog total about
32.5 MiB (limit 36 MiB).

`disk_forks.read_exchange(catalog, get, name, start, count)` opens no
repository. `get(part)` returns the bytes actually received for a piece
or `None` when it is missing; pieces may also be truncated or
equal-length miswritten while the catalog channel stays intact. It reads
1–8 consecutive logical blocks and returns a tuple in block order: a
verified non-zero block is its full 4 KiB, a hole is all zeroes, and a
non-zero block is `None` only when every available placement fails
hash verification. A fault in one piece never affects positions backed
by other pieces; restoring the healthy medium and calling again returns
the correct bytes. One call issues at most 16 `get` calls and receives at
most 512 KiB (re-fetches counted; pieces are cached per call, and the
packing layout needs at most eight 32 KiB fetches for eight blocks).
Unknown volumes, out-of-range ranges and illegal parameters raise
`ImageError`.

`ImageStore.install_exchange(catalog, get, name, target)` installs one
catalog volume as a new **sealed** image in the receiving repository and
returns its logical block count; the receiver geometry must equal the
catalog geometry. Every block of the selected volume is fetched and
verified first; if any referenced non-zero block cannot be verified it
raises `ImageError` containing `incomplete volume` and creates no target,
while pieces needed only by other catalog volumes are never fetched. The
target image, content blobs and mappings are committed in one transaction
only after all verification succeeds, so the target name is unreadable
until then and the long `get()` wait holds no SQLite connection or lock
— other processes can commit ordinary edits meanwhile. If another actor
creates the same target name first, the install raises `ImageError` and
leaves that image intact. A failed install can be retried after the
medium is replenished; ordinary reads, edits and sealed read-only access
keep working throughout. `test_exchange.py` and the standalone
`acceptance_exchange.py` exercise the full scenario including the
36 MiB budget, miswrite/truncate pinpointing, the paused-install
subprocess edit, the same-name race and replenish-and-retry.

## Incremental replica handoff

`start_replica` / `replica_batch` / `finish_replica` / `receive_replica` /
`replica_read` / `promote_replica`.

Two repair stations that already share a sealed base can hand a writable
repair branch over one commit batch at a time. Each repository registers
at most one path with `ImageStore.start_replica(stream, base, image,
*, primary)`; `base` is the shared sealed image, `image` is the new name
of the branch (`primary=True`) or the new name reserved for the receiving
image (`primary=False`). Names follow the usual rule and the geometry is
at most 65,536 blocks. The primary branch is an ordinary writable image
until `finish_replica` seals it; the receiver's target name is not
readable and cannot be claimed by another writer until promotion.

Every primary edit commit that changes final block bytes is one numbered
batch (sequence 1, contiguous, at most 128 batches, at most eight
positions each; `discard` and zero writes count, rolled-back and
net-unchanged commits do not). A commit touching more than eight
positions, or one past batch 128, is rejected whole. `replica_batch(
stream, seq)` returns the repeatable `bytes` payload (at most 40 KiB).
`finish_replica(stream)` stops the branch and returns a repeatable
receipt `bytes` (at most 8 KiB) binding the complete batch sequence;
afterwards the branch is read-only and `apply_merge` targeting it raises
`ImageError`.

`receive_replica(stream, batch)` accepts batches out of order or
repeatedly and returns the contiguous prefix's last sequence (0 when
empty); accepted batches survive a reopen and exact duplicates change
nothing. A same-sequence batch with different bytes, a batch of another
path or one built on a different base raises `ImageError`, leaving the
held batches and visible content unchanged. `replica_read(stream, start,
count)` follows ordinary block ranges and returns `(prefix_seq,
block_bytes)`: batches beyond a gap may be held but the bytes delivered
are always those of the contiguous prefix. Other images in the repository
keep reading and writing while the receiver waits for a missing batch.

`promote_replica(stream, receipt)` makes the target image usable by
ordinary `read()`, `view()` and `edit()` in one transaction, but only
when the receipt belongs to this path, matches the received batches and
every batch from the base through the final one is present. A gap raises
`ImageError` containing `missing batch`, the target stays unavailable and
the received batches are kept. A wrong receipt raises `ImageError`.
Promotion is durable; replaying the same receipt or re-receiving the
original batches returns the same final batch number and preserves local
edits. Promotion keeps the base plus a small delta rather than copying
every base block: with a 65,536-block fully mapped base and up to four
final changed blocks, the receiver repository and its temp files grow by
well under 2 MiB (measured while an old base `view()` stays open).



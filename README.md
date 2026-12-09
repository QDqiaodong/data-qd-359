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

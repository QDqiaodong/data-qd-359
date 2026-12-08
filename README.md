# Sparse disk repair forks

A repair engineer can checkpoint an input disk and create writable forks for independent repairs. The local SQLite WAL store uses fixed 4 KiB blocks, with absent mappings read as zero. A checkpoint or fork copies populated mappings and shares content-addressed block bytes. Writing a block replaces the mapping in one fork. Discard and all-zero writes remove mappings. Checkpoints are read only. An edit context commits all block changes together on normal exit and rolls back on an exception. A view context observes one SQLite snapshot, including across a concurrent commit.

Use Python 3.11 on POSIX with the standard-library SQLite module. The tests use local SQLite files and synthetic blocks. The database retains unreferenced payloads. The process-interruption test uses SIGKILL and a reopened database on the same host. Power loss and storage faults are outside that test.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo interrupts a real process after uncommitted pages reach the WAL. Reopening shows `AAAA`. A new commit changes only the repair fork to `RRRR`, the checkpoint retains `AAAA` and a discarded block reads `00000000` in hex.

from pathlib import Path
from tempfile import TemporaryDirectory

from disk_forks import ImageStore, ZERO
from scenario import ORIGINAL, PATCHED, seeded, kill_uncommitted

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'blocks.sqlite'
    store = seeded(path)
    visible, status, wal_bytes = kill_uncommitted(path, store)
    recovered = ImageStore(path)
    assert visible == recovered.read('repair', 0) == ORIGINAL and status == -9 and wal_bytes > 32
    print(f'Killed writer ({status}) with {wal_bytes} WAL bytes; reopened repair block starts {visible[:4]!r}')
    with recovered.edit('repair') as edit:
        edit.write(0, PATCHED)
        edit.discard(2, 1)
    fork, source, discarded = (recovered.read('repair', 0), recovered.read('intake', 0), recovered.read('repair', 2))
    assert (fork, source, discarded) == (PATCHED, ORIGINAL, ZERO)
    print(f'Committed repair={fork[:4]!r}, checkpoint={source[:4]!r}, discarded={discarded[:4].hex()}')

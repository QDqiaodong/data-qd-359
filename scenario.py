"""Synthetic repair blocks and deterministic process-exit fixture."""
from pathlib import Path
import select
import subprocess
import sys

from disk_forks import BLOCK_SIZE, ImageStore

ORIGINAL = b'A' * BLOCK_SIZE
PATCHED = b'R' * BLOCK_SIZE


def seeded(path):
    store = ImageStore.initialize(path, 256)
    store.create('source')
    with store.edit('source') as editor:
        editor.write(0, ORIGINAL)
        editor.write(2, ORIGINAL)
    store.checkpoint('source', 'intake')
    store.fork('intake', 'repair')
    return store


def kill_uncommitted(path, store):
    command = [sys.executable, '-B', str(Path(__file__)), str(path)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stdin=subprocess.PIPE) as child:
        try:
            ready, _, _ = select.select([child.stdout], [], [], 5)
            if not ready or child.stdout.readline() != b'staged\n':
                raise RuntimeError('writer failed to stage its private transaction')
            wal_bytes = path.with_name(path.name + '-wal').stat().st_size
            visible = store.read('repair', 0)
        finally:
            child.kill()
            exit_code = child.wait(timeout=5)
    return visible, exit_code, wal_bytes


if __name__ == '__main__':
    with ImageStore(Path(sys.argv[1])).edit('repair') as transaction:
        transaction.conn.execute('PRAGMA cache_size=-16')
        transaction.write(0, PATCHED)
        for block in range(3, 130):
            transaction.write(block, bytes([block]) * BLOCK_SIZE)
        transaction.discard(2, 1)
        print('staged', flush=True)
        sys.stdin.buffer.read(1)
        raise SystemExit('fixture exited before kill')

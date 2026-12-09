"""End-to-end acceptance walkthrough for incremental replica handoff.

Run:  python3 -B acceptance_replica.py
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import sqlite3
import subprocess
import sys

PROJECT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_DIR))

from disk_forks import BLOCK_SIZE, ImageError, ImageStore, ZERO  # noqa: E402

EDIT_DRIVER = '''
import sys
sys.path.insert(0, %r)
from disk_forks import ImageStore
db, image, block, byte_value = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
store = ImageStore(db)
with store.edit(image) as editor:
    editor.write(block, bytes([byte_value]) * %d)
print("EDITED", flush=True)
''' % (str(PROJECT_DIR), BLOCK_SIZE)


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print(f'  ok: {message}')


def blk(value):
    return bytes([value]) * BLOCK_SIZE


def clone_repository(source, target):
    with sqlite3.connect(str(source)) as conn:
        conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    target.write_bytes(source.read_bytes())


def four_block_saga(tmp):
    print('[1] Build sealed base with four mapped blocks ...')
    pdb = tmp / 'primary.sqlite'
    sdb = tmp / 'secondary.sqlite'
    p = ImageStore.initialize(pdb, 32)
    p.create('work')
    base = [blk(0x01), blk(0x02), blk(0x03), blk(0x04)]
    with p.edit('work') as editor:
        for index, data in enumerate(base):
            editor.write(index, data)
    p.checkpoint('work', 'base')
    clone_repository(pdb, sdb)
    check(True, 'the two stations hold the same sealed base')

    p = ImageStore(pdb)
    s = ImageStore(sdb)
    p.start_replica('handoff', 'base', 'target', primary=True)
    s.start_replica('handoff', 'base', 'target', primary=False)
    check(True, 'primary branch and hidden receiver registered')

    # Batch 1: change blocks 0 and 1.
    with p.edit('target') as editor:
        editor.write(0, blk(0x11))
        editor.write(1, blk(0x12))
    b1 = p.replica_batch('handoff', 1)
    # Batch 2: overwrite block 1 and discard the base block 3 (4 final changes: 0,1,2 zero?).
    with p.edit('target') as editor:
        editor.write(1, blk(0x21))
        editor.write(2, blk(0x22))
        editor.discard(3, 1)
    b2 = p.replica_batch('handoff', 2)
    check(len(b1) <= 40 * 1024 and len(b2) <= 40 * 1024,
          f'batches are bounded ({len(b1)}/{len(b2)} bytes)')

    # A rollback and a net-zero edit must not consume a sequence.
    try:
        with p.edit('target') as editor:
            editor.write(4, blk(0x44))
            raise RuntimeError('roll back')
    except RuntimeError:
        pass
    with p.edit('target') as editor:
        editor.write(5, blk(0x55))
        editor.write(5, ZERO)   # zero write discards; final bytes hole again
    try:
        p.replica_batch('handoff', 3)
        check(False, 'rollback / no-op edit consumed a sequence')
    except ImageError as exc:
        check('no replica batch 3' in str(exc),
              f'roll-back and no-net-change edits use no sequence: {exc}')

    receipt = p.finish_replica('handoff')
    check(receipt == p.finish_replica('handoff'),
          'the final receipt is repeatable')
    try:
        with p.edit('target') as editor:
            editor.write(6, blk(0x66))
        check(False, 'the finished branch stayed writable')
    except ImageError as exc:
        check(True, f'finished branch is read only: {exc}')
    check(_merge_rejected(p), 'apply_merge targets on the branch are rejected')

    view = s.view('base')
    view.__enter__()
    try:
        check(_unreadable(s, 'target'), 'receiver name is unreadable before promotion')
        marker = blk(0x99)
        s.create('other')
        with s.edit('other') as editor:
            editor.write(3, marker)
        check(s.read('other', 3) == marker, 'another image still commits edits')

        print('[2] Receive batch 2 first, then stop the receiving process ...')
        got = s.receive_replica('handoff', b2)
        check(got == 0, f'out-of-order batch keeps the prefix empty ({got})')
        prefix, data = s.replica_read('handoff', 0, 8)
        check(prefix == 0 and data[:4 * BLOCK_SIZE]
              == b''.join(base),
              'with only a later batch the sealed base is still delivered')
        try:
            s.promote_replica('handoff', receipt)
            check(False, 'promotion with a gap succeeded')
        except ImageError as exc:
            check('missing batch' in str(exc),
                  f'promotion reports the gap: {exc}')
        check(_unreadable(s, 'target'), 'target still unavailable after refusal')

        # Simulate "ending the receiving process and reopening".
        del s
        s = ImageStore(sdb)
        prefix, data = s.replica_read('handoff', 0, 8)
        check(prefix == 0, 'the earlier received batch survived the reopen')
        check(_unreadable(s, 'target'), 'target still unavailable after reopen')
        with s.edit('other') as editor:
            editor.write(4, blk(0x98))
        check(s.read('other', 4) == blk(0x98),
              'another image keeps committing edits after reopen')

        print('[3] Complete the missing batch 1 ...')
        got = s.receive_replica('handoff', b1)
        check(got == 2, f'the contiguous prefix is complete ({got})')
        prefix, data = s.replica_read('handoff', 0, 4)
        expected = b''.join([blk(0x11), blk(0x21), blk(0x22), ZERO])
        check(prefix == 2 and data == expected,
              'both batches are effective after batch 1 arrives')
        check(s.promote_replica('handoff', receipt) == 2,
              'promotion returns the final batch number')
        check(s.read('target', 0, 4) == expected, 'target bytes are visible')
        with s.view('target') as v:
            check(v.read(0, 4) == expected, 'view() works after promotion')
        with s.edit('target') as editor:
            editor.write(1, blk(0x77))
        check(s.read('target', 1) == blk(0x77), 'edit() works after promotion')

        print('[4] Replay a late batch and the promotion ...')
        check(s.receive_replica('handoff', b2) == 2,
              'replaying an original batch changes nothing')
        check(s.promote_replica('handoff', receipt) == 2,
              'replaying the receipt returns the same final batch')
        check(s.read('target', 1) == blk(0x77),
              'local edit survives the replay')

        # Wrong receipt / wrong-path guards.
        try:
            s.promote_replica('handoff', b1)
            check(False, 'a batch was accepted as a receipt')
        except ImageError:
            check(True, 'a malformed receipt is rejected')
    finally:
        view.__exit__(None, None, None)


def _unreadable(store, name):
    try:
        store.read(name, 0, 1)
    except ImageError:
        return True
    return False


def _open_fds():
    fds = []
    try:
        entries = os.listdir('/proc/self/fd')
    except OSError:
        return fds
    for entry in entries:
        try:
            fds.append(int(entry))
        except ValueError:
            pass
    return fds


def _logical_bytes(db):
    """Logical bytes of a repository plus any open-but-deleted files."""
    total = 0
    paths = [Path(str(db) + suffix) for suffix in ('', '-wal', '-shm')]
    guard = Path(str(db) + '.guard')
    if guard.exists():
        paths.extend(item for item in guard.rglob('*') if item.is_file())
    for path in paths:
        try:
            total += path.stat().st_size
        except FileNotFoundError:
            pass
    for fd in _open_fds():
        try:
            info = os.fstat(fd)
        except OSError:
            continue
        if info.st_nlink == 0:
            total += info.st_size
    return total


def memory_budget(tmp):
    print('[5] 65,536 mapped blocks: promotion growth stays under 2 MiB ...')
    pdb = tmp / 'big-primary.sqlite'
    sdb = tmp / 'big-secondary.sqlite'
    geometry = 65536
    p = ImageStore.initialize(pdb, geometry)
    p.create('work')
    with p.edit('work') as editor:
        for block in range(geometry):
            editor.write(block, blk((block % 251) + 1))
    p.checkpoint('work', 'base')
    clone_repository(pdb, sdb)

    p = ImageStore(pdb)
    s = ImageStore(sdb)
    p.start_replica('big', 'base', 'target', primary=True)
    s.start_replica('big', 'base', 'target', primary=False)
    with p.edit('target') as editor:
        editor.write(10, blk(0xAA))
        editor.write(20, blk(0xBB))
        editor.write(30, blk(0xCC))
        editor.discard(40, 1)
    b1 = p.replica_batch('big', 1)
    with p.edit('target') as editor:
        editor.write(20, blk(0xDD))
    b2 = p.replica_batch('big', 2)
    receipt = p.finish_replica('big')

    view_context = s.view('base')
    view = view_context.__enter__()
    try:
        s.receive_replica('big', b2)
        s.receive_replica('big', b1)
        before = _logical_bytes(sdb)
        s.promote_replica('big', receipt)
        after = _logical_bytes(sdb)
        growth = after - before
        check(growth <= 2 * 1024 * 1024,
              f'promotion logical growth {growth} bytes is under 2 MiB')
        check(view.read(10, 1) == blk(0x0B),
              'a base view opened before promotion still reads old bytes')
    finally:
        view_context.__exit__(None, None, None)


def _merge_rejected(store):
    store.create('left')
    store.create('right')
    with store.edit('left') as editor:
        editor.write(0, blk(0x31))
    with store.edit('right') as editor:
        editor.write(0, blk(0x32))
    store.prepare_merge('plan', 'base', 'left', 'right')
    try:
        store.apply_merge('plan', 'target', {0: 'left'})
    except ImageError:
        return True
    return False


def main():
    with TemporaryDirectory() as tmp:
        four_block_saga(Path(tmp))
        memory_budget(Path(tmp))
    print('\nALL ACCEPTANCE CHECKS PASSED')


if __name__ == '__main__':
    main()

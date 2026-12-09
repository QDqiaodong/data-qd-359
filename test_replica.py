"""Tests for incremental replica handoff.

Covers ``ImageStore.start_replica`` / ``replica_batch`` / ``finish_replica``
/ ``receive_replica`` / ``replica_read`` / ``promote_replica`` together
with the two-repository acceptance flow: consecutive batches driven by
real edits, out-of-order and duplicate receiving, the contiguous prefix
rule, hidden targets, the ``missing batch`` refusal, repeatable receipts,
promotion once and persisted, local edits surviving replays, merge
rejection on a branch, and the 2 MiB promotion growth budget on a
65,536-block base.
"""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import sqlite3
import unittest

import disk_forks
from disk_forks import (BLOCK_SIZE, ImageError, ImageStore, ZERO,
                        REPLICA_MAX_BATCHES, REPLICA_MAX_BATCH_BLOCKS,
                        REPLICA_MAX_BLOCKS, REPLICA_BATCH_MAX_BYTES,
                        REPLICA_RECEIPT_MAX_BYTES)


def blk(value):
    return bytes([value]) * BLOCK_SIZE


def clone_repository(source, target):
    with sqlite3.connect(str(source)) as conn:
        conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    target.write_bytes(source.read_bytes())


def open_fds():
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


def logical_bytes(db):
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
    for fd in open_fds():
        try:
            info = os.fstat(fd)
        except OSError:
            continue
        if info.st_nlink == 0:
            total += info.st_size
    return total


class ReplicaFixture(unittest.TestCase):
    """A primary and a secondary station sharing one sealed base."""

    def setUp(self):
        tmp = Path(self.enterContext(TemporaryDirectory()))
        self.primary_db = tmp / 'primary.sqlite'
        self.secondary_db = tmp / 'secondary.sqlite'
        self.geometry = 32
        self.base_blocks = [blk(0x01), blk(0x02), blk(0x03), blk(0x04)]
        primary = ImageStore.initialize(self.primary_db, self.geometry)
        primary.create('work')
        with primary.edit('work') as editor:
            for index, data in enumerate(self.base_blocks):
                editor.write(index, data)
        primary.checkpoint('work', 'base')
        clone_repository(self.primary_db, self.secondary_db)
        self.primary = ImageStore(self.primary_db)
        self.secondary = ImageStore(self.secondary_db)

    def register(self):
        self.primary.start_replica('handoff', 'base', 'target', primary=True)
        self.secondary.start_replica('handoff', 'base', 'target',
                                     primary=False)

    def two_batches(self):
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0x11))
            editor.write(1, blk(0x12))
        first = self.primary.replica_batch('handoff', 1)
        # Overwrite batch 1's block 1 and discard the base block 3.
        with self.primary.edit('target') as editor:
            editor.write(1, blk(0x21))
            editor.write(2, blk(0x22))
            editor.discard(3, 1)
        second = self.primary.replica_batch('handoff', 2)
        receipt = self.primary.finish_replica('handoff')
        return first, second, receipt

    def assert_unreadable(self, store, name):
        with self.assertRaises(ImageError):
            store.read(name, 0, 1)


class RegistrationTests(ReplicaFixture):
    def test_primary_branch_is_writable_and_layered(self):
        self.primary.start_replica('handoff', 'base', 'target', primary=True)
        self.assertEqual(self.primary.read('target', 0, 4),
                         b''.join(self.base_blocks))
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0xAA))
        self.assertEqual(self.primary.read('target', 0, 4),
                         blk(0xAA) + b''.join(self.base_blocks[1:]))
        # The sealed base is untouched.
        self.assertEqual(self.primary.read('base', 0, 4),
                         b''.join(self.base_blocks))

    def test_second_registration_is_rejected(self):
        self.primary.start_replica('handoff', 'base', 'target', primary=True)
        with self.assertRaises(ImageError):
            self.primary.start_replica('other', 'base', 'other-target',
                                       primary=True)
        with self.assertRaises(ImageError):
            self.primary.start_replica('handoff', 'base', 'different',
                                       primary=True)

    def test_identical_repeat_replays(self):
        self.primary.start_replica('handoff', 'base', 'target', primary=True)
        self.primary.start_replica('handoff', 'base', 'target', primary=True)
        self.assertEqual(self.primary.replica_batch.__self__, self.primary)

    def test_validation(self):
        for args in [
            ('', 'base', 'target'), ('handoff', 'ghost', 'target'),
            ('handoff', 'base', ''), (None, 'base', 'target'),
            ('handoff', 'base', None),
        ]:
            with self.subTest(args=args):
                with self.assertRaises(ImageError):
                    self.primary.start_replica(*args, primary=True)
        with self.assertRaises(ImageError):
            self.primary.start_replica('handoff', 'work', 'target',
                                       primary=True)   # base must be sealed
        with self.assertRaises(ImageError):
            self.primary.start_replica('handoff', 'base', 'target',
                                       primary='yes')

    def test_hidden_target_and_other_images(self):
        self.register()
        self.assert_unreadable(self.secondary, 'target')
        # A different writer cannot claim the reserved name.
        with self.assertRaises(ImageError):
            self.secondary.create('target')
        with self.assertRaises(ImageError):
            self.secondary.fork('base', 'target')
        # Another image (ordinary writes) still works at the receiver.
        self.secondary.create('other')
        with self.secondary.edit('other') as editor:
            editor.write(5, blk(0x55))
        self.assertEqual(self.secondary.read('other', 5), blk(0x55))
        # The primary branch name is visible at the primary.
        self.assertEqual(self.primary.read('target', 0), self.base_blocks[0])

    def test_empty_handoff_receipt_promotes(self):
        self.register()
        receipt = self.primary.finish_replica('handoff')
        self.assertEqual(self.secondary.promote_replica('handoff', receipt), 0)
        self.assertEqual(self.secondary.read('target', 0, 4),
                         b''.join(self.base_blocks))
        with self.secondary.edit('target') as editor:
            editor.write(0, blk(0x44))
        self.assertEqual(self.secondary.read('target', 0), blk(0x44))


class BatchTests(ReplicaFixture):
    def test_batch_numbering_skips_rollback_and_noop(self):
        self.register()
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0xAA))
        first = self.primary.replica_batch('handoff', 1)
        self.assertLessEqual(len(first), REPLICA_BATCH_MAX_BYTES)
        # Rollback.
        with self.assertRaises(RuntimeError):
            with self.primary.edit('target') as editor:
                editor.write(1, blk(0xBB))
                raise RuntimeError('rollback')
        # Net-zero edit on a base hole: write then zero it back.
        with self.primary.edit('target') as editor:
            editor.write(5, blk(0xBB))
            editor.write(5, ZERO)
        with self.assertRaises(ImageError):
            self.primary.replica_batch('handoff', 2)
        with self.assertRaises(ImageError):
            self.primary.replica_batch('handoff', 0)
        with self.assertRaises(ImageError):
            self.primary.replica_batch('ghost', 1)

    def test_batch_block_limit_rejects_whole_batch(self):
        self.register()
        with self.assertRaises(ImageError):
            with self.primary.edit('target') as editor:
                for block in range(REPLICA_MAX_BATCH_BLOCKS + 1):
                    editor.write(block, blk(0xA0 + block))
        # Nothing from the rejected batch survived.
        self.assertEqual(self.primary.read('target', 0, 4),
                         b''.join(self.base_blocks))
        with self.assertRaises(ImageError):
            self.primary.replica_batch('handoff', 1)

    def test_batch_sequence_ceiling(self):
        self.register()
        # Supplying all 128 batches would be expensive; assert the
        # boundary logic through a tiny synthetic stream instead.
        # A fresh branch that already emitted 128 batches must reject.
        conn = self.primary.connect()
        try:
            conn.execute('UPDATE replica_primary SET next_seq=? '
                         "WHERE stream='handoff'", (REPLICA_MAX_BATCHES + 1,))
        finally:
            conn.close()
        with self.assertRaises(ImageError):
            with self.primary.edit('target') as editor:
                editor.write(0, blk(0xFF))

    def test_finish_seals_and_blocks_merge(self):
        self.register()
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0xAA))
        receipt = self.primary.finish_replica('handoff')
        self.assertLessEqual(len(receipt), REPLICA_RECEIPT_MAX_BYTES)
        self.assertEqual(receipt, self.primary.finish_replica('handoff'))
        with self.assertRaisesRegex(ImageError, 'read only'):
            with self.primary.edit('target') as editor:
                editor.write(1, blk(0xBB))
        # Merge targeting the branch is rejected.
        self.primary.create('left')
        self.primary.create('right')
        with self.primary.edit('left') as editor:
            editor.write(0, blk(0x31))
        with self.primary.edit('right') as editor:
            editor.write(0, blk(0x32))
        self.primary.prepare_merge('plan', 'base', 'left', 'right')
        with self.assertRaises(ImageError):
            self.primary.apply_merge('plan', 'target', {0: 'left'})

    def test_batch_bytes_repeatable(self):
        self.register()
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0xAA))
        first = self.primary.replica_batch('handoff', 1)
        self.assertIsInstance(first, bytes)
        self.assertEqual(first, self.primary.replica_batch('handoff', 1))

    def test_full_batch_is_bounded(self):
        self.register()
        with self.primary.edit('target') as editor:
            for block in range(REPLICA_MAX_BATCH_BLOCKS):
                editor.write(block, blk(0xA0 + block))
        batch = self.primary.replica_batch('handoff', 1)
        self.assertLessEqual(len(batch), REPLICA_BATCH_MAX_BYTES)

    def test_reads_inside_edit_see_pending_changes(self):
        self.register()
        with self.primary.edit('target') as editor:
            editor.write(0, blk(0xAA))
            self.assertEqual(editor.read(0, 1), blk(0xAA))
            editor.discard(1, 1)
            self.assertEqual(editor.read(1, 1), ZERO)
            self.assertEqual(editor.read(2, 1), self.base_blocks[2])


class ReceivingTests(ReplicaFixture):
    def test_out_of_order_and_duplicates(self):
        self.register()
        first, second, receipt = self.two_batches()
        self.assertEqual(self.secondary.receive_replica('handoff', second), 0)
        self.assertEqual(self.secondary.receive_replica('handoff', second), 0)
        prefix, data = self.secondary.replica_read('handoff', 0, 4)
        self.assertEqual(prefix, 0)
        self.assertEqual(data, b''.join(self.base_blocks))
        self.assertEqual(self.secondary.receive_replica('handoff', first), 2)
        prefix, data = self.secondary.replica_read('handoff', 0, 4)
        self.assertEqual(prefix, 2)
        self.assertEqual(data, b''.join([blk(0x11), blk(0x21), blk(0x22),
                                         ZERO]))

    def test_same_sequence_different_content_rejected(self):
        self.register()
        first, second, receipt = self.two_batches()
        self.secondary.receive_replica('handoff', first)
        # Flip one byte inside the data region of the same sequence.
        corrupt = bytearray(first)
        corrupt[-1] ^= 0xFF
        with self.assertRaises(ImageError):
            self.secondary.receive_replica('handoff', bytes(corrupt))
        # The originally received batch is unchanged and still readable.
        prefix, data = self.secondary.replica_read('handoff', 0, 4)
        self.assertEqual(prefix, 1)

    def test_foreign_stream_and_base(self):
        self.register()
        first, second, receipt = self.two_batches()

        # A batch from a different stream is refused even though the
        # receiver's geometry and image name match.
        p2_db = Path(self.primary_db.parent) / 'p2.sqlite'
        p2 = ImageStore.initialize(p2_db, self.geometry)
        p2.create('work')
        with p2.edit('work') as editor:
            for index, data in enumerate(self.base_blocks):
                editor.write(index, data)
        p2.checkpoint('work', 'base')
        p2.start_replica('h2', 'base', 'target', primary=True)
        with p2.edit('target') as editor:
            editor.write(0, blk(0xAA))
        p2_batch = p2.replica_batch('h2', 1)
        with self.assertRaises(ImageError):
            self.secondary.receive_replica('handoff', p2_batch)

        # A batch built on a different base fingerprint is refused.
        alt_db = Path(self.secondary_db.parent) / 'alt.sqlite'
        alt = ImageStore.initialize(alt_db, self.geometry)
        alt.create('work')
        with alt.edit('work') as editor:
            editor.write(0, blk(0x99))          # differs from the real base
            for index, data in enumerate(self.base_blocks[1:], start=1):
                editor.write(index, data)
        alt.checkpoint('work', 'base')
        alt.start_replica('handoff', 'base', 'target', primary=False)
        with self.assertRaises(ImageError):
            alt.receive_replica('handoff', first)

    def test_validation(self):
        self.register()
        with self.assertRaises(ImageError):
            self.secondary.receive_replica('ghost', b'x')
        with self.assertRaises(ImageError):
            self.secondary.receive_replica('handoff', 'not bytes')
        with self.assertRaises(ImageError):
            self.secondary.receive_replica('handoff', b'')
        with self.assertRaises(ImageError):
            self.secondary.replica_read('handoff', 0, 0)
        with self.assertRaises(ImageError):
            self.secondary.replica_read('handoff', 0, 33)
        with self.assertRaises(ImageError):
            self.secondary.replica_read('ghost', 0, 1)


class PromotionTests(ReplicaFixture):
    def test_missing_batch_then_promote_once(self):
        self.register()
        first, second, receipt = self.two_batches()
        self.secondary.receive_replica('handoff', second)
        with self.assertRaisesRegex(ImageError, 'missing batch'):
            self.secondary.promote_replica('handoff', receipt)
        self.assert_unreadable(self.secondary, 'target')
        self.secondary.receive_replica('handoff', first)
        self.assertEqual(self.secondary.promote_replica('handoff', receipt), 2)
        expected = b''.join([blk(0x11), blk(0x21), blk(0x22), ZERO])
        self.assertEqual(self.secondary.read('target', 0, 4), expected)
        with self.secondary.view('target') as view:
            self.assertEqual(view.read(0, 4), expected)
        with self.secondary.edit('target') as editor:
            editor.write(1, blk(0x77))
        # Replays and receipt retries keep the local edit.
        self.assertEqual(self.secondary.receive_replica('handoff', second), 2)
        self.assertEqual(self.secondary.promote_replica('handoff', receipt), 2)
        self.assertEqual(self.secondary.read('target', 1), blk(0x77))

    def test_persists_across_reopen(self):
        self.register()
        first, second, receipt = self.two_batches()
        self.secondary.receive_replica('handoff', second)
        self.secondary.receive_replica('handoff', first)
        self.secondary.promote_replica('handoff', receipt)
        reopened = ImageStore(self.secondary_db)
        with reopened.edit('target') as editor:
            editor.write(1, blk(0x88))
        self.assertEqual(reopened.read('target', 1), blk(0x88))
        self.assertEqual(reopened.promote_replica('handoff', receipt), 2)
        self.assertEqual(reopened.read('target', 1), blk(0x88))

    def test_wrong_receipt(self):
        self.register()
        first, second, receipt = self.two_batches()
        self.secondary.receive_replica('handoff', first)
        self.secondary.receive_replica('handoff', second)
        with self.assertRaises(ImageError):
            self.secondary.promote_replica('handoff', first)
        with self.assertRaises(ImageError):
            self.secondary.promote_replica('handoff', b'not a receipt')
        with self.assertRaises(ImageError):
            self.secondary.promote_replica('ghost', receipt)


class BudgetTests(unittest.TestCase):
    def test_promotion_growth_under_two_mib(self):
        tmp = Path(self.enterContext(TemporaryDirectory()))
        pdb = tmp / 'p.sqlite'
        sdb = tmp / 's.sqlite'
        geometry = REPLICA_MAX_BLOCKS
        primary = ImageStore.initialize(pdb, geometry)
        primary.create('work')
        with primary.edit('work') as editor:
            for block in range(geometry):
                editor.write(block, blk((block % 251) + 1))
        primary.checkpoint('work', 'base')
        clone_repository(pdb, sdb)
        primary = ImageStore(pdb)
        secondary = ImageStore(sdb)
        primary.start_replica('big', 'base', 'target', primary=True)
        secondary.start_replica('big', 'base', 'target', primary=False)
        with primary.edit('target') as editor:
            editor.write(10, blk(0xAA))
            editor.write(20, blk(0xBB))
            editor.write(30, blk(0xCC))
            editor.discard(40, 1)
        first = primary.replica_batch('big', 1)
        with primary.edit('target') as editor:
            editor.write(20, blk(0xDD))
        second = primary.replica_batch('big', 2)
        receipt = primary.finish_replica('big')

        context = secondary.view('base')
        view = context.__enter__()
        try:
            secondary.receive_replica('big', second)
            secondary.receive_replica('big', first)
            before = logical_bytes(sdb)
            self.assertEqual(secondary.promote_replica('big', receipt), 2)
            after = logical_bytes(sdb)
            self.assertLessEqual(after - before, 2 * 1024 * 1024)
            self.assertEqual(view.read(10, 1), blk(0x0B))
        finally:
            context.__exit__(None, None, None)


if __name__ == '__main__':
    unittest.main()

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from disk_forks import ImageError, ImageStore, ZERO
from scenario import ORIGINAL, PATCHED, seeded, kill_uncommitted


class ForkTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(TemporaryDirectory())
        self.path = Path(tmp) / 'blocks.sqlite'
        self.store = seeded(self.path)

    def test_sparse_shared_payload_and_fork_isolation(self):
        self.store.fork('intake', 'comparison')
        with self.store.edit('repair') as editor:
            editor.write(0, PATCHED)
            editor.discard(2, 1)
        self.assertEqual(self.store.read('repair', 0, 3), PATCHED + ZERO + ZERO)
        for name in ('source', 'intake', 'comparison'):
            self.assertEqual(self.store.read(name, 0, 3), ORIGINAL + ZERO + ORIGINAL)
        with closing(self.store.connect()) as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM blob').fetchone(), (2,))

    def test_reader_keeps_one_snapshot_while_writer_commits(self):
        with self.store.view('repair') as original:
            with self.store.edit('repair') as editor:
                editor.write(0, PATCHED)
            self.assertEqual(original.read(0, 1), ORIGINAL)
            self.assertEqual(self.store.read('repair', 0), PATCHED)

    def test_kill_writer_then_reopen_and_commit(self):
        visible, exit_code, wal_bytes = kill_uncommitted(self.path, self.store)
        self.assertEqual((visible, exit_code), (ORIGINAL, -9))
        self.assertGreater(wal_bytes, 32)
        reopened = ImageStore(self.path)
        self.assertEqual(reopened.read('repair', 0, 3), ORIGINAL + ZERO + ORIGINAL)
        self.assertEqual(reopened.read('repair', 129), ZERO)
        with reopened.edit('repair') as editor:
            editor.write(0, PATCHED)
        self.assertEqual(ImageStore(self.path).read('repair', 0), PATCHED)

    def test_rejected_block_rolls_back_transaction(self):
        with self.assertRaisesRegex(ImageError, 'outside image'), self.store.edit('repair') as editor:
            editor.write(0, PATCHED)
            editor.discard(255, 2)
        self.assertEqual(self.store.read('repair', 0), ORIGINAL)
        with self.assertRaisesRegex(ImageError, 'read only'), self.store.edit('intake'):
            self.fail('sealed edit was admitted')
        with self.assertRaisesRegex(ImageError, 'sealed source'):
            self.store.fork('repair', 'unexpected')

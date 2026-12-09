"""Acceptance tests for block-integrity protection and recovery."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import os
import sqlite3
import struct
import subprocess
import sys
import threading
import unittest

import disk_forks
from disk_forks import (BLOCK_SIZE, GUARD_DIR_SUFFIX, ImageError, ImageStore,
                        ZERO, guard_dir_for, guard_file_for)

PROJECT_DIR = Path(disk_forks.__file__).parent


def incompressible(seed):
    """One high-entropy 4 KiB block: 128 distinct SHA-256 digests."""
    return b''.join(hashlib.sha256(struct.pack('>II', seed, i)).digest()
                    for i in range(128))


def garbage(seed):
    return hashlib.sha256(b'garbage' + struct.pack('>I', seed)).digest() * 128


def truncate_wal(db_path):
    conn = sqlite3.connect(db_path)
    try:
        conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    finally:
        conn.close()


def mapping_snapshot(store, name):
    with closing(store.connect()) as conn:
        identifier = conn.execute(
            'SELECT id FROM image WHERE name=?', (name,)).fetchone()[0]
        return dict(conn.execute(
            'SELECT block, digest FROM mapping WHERE image=?',
            (identifier,)).fetchall())


def overwrite_blob(db_path, digest, replacement):
    """Equal-length external corruption of one content-table payload."""
    assert len(replacement) == BLOCK_SIZE
    conn = sqlite3.connect(db_path, timeout=5)
    try:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('UPDATE blob SET data=? WHERE digest=?',
                     (replacement, digest))
        conn.commit()
    finally:
        conn.close()


def digest_at(store, image, block):
    with closing(store.connect()) as conn:
        return conn.execute(
            'SELECT digest FROM mapping WHERE image='
            '(SELECT id FROM image WHERE name=?) AND block=?',
            (image, block)).fetchone()[0]


STAGED_DRIVER = '''
import sys
sys.path.insert(0, %r)
from disk_forks import ImageStore

db, name = sys.argv[1], sys.argv[2]
store = ImageStore(db)

def on_event(event, count):
    print(f"EVENT {event} {count}", flush=True)
    if event == "staged":
        sys.stdin.readline()

result = store.scrub(name, on_event=on_event)
print(f"DONE {result}", flush=True)
''' % str(PROJECT_DIR)

EDIT_DRIVER = '''
import sys
sys.path.insert(0, %r)
from disk_forks import ImageStore

db, image, block_byte = sys.argv[1], sys.argv[2], int(sys.argv[3])
store = ImageStore(db)
with store.edit(image) as editor:
    editor.write(30, bytes([block_byte]) * %d)
print("EDITED", flush=True)
''' % (str(PROJECT_DIR), BLOCK_SIZE)


class ProtectTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        # Dedicated repository directory: only repository files live here.
        self.repo_dir = self.tmp / 'repo'
        self.repo_dir.mkdir()
        self.db = self.repo_dir / 'blocks.sqlite'

    def test_sealed_only_counting_idempotent_and_caps(self):
        store = ImageStore.initialize(self.db, 256)
        store.create('src')
        contents = [incompressible(i) for i in range(6)]
        with store.edit('src') as editor:
            for index, data in enumerate(contents):
                editor.write(index, data)
            editor.write(20, contents[0])  # shared position, same content
        store.checkpoint('src', 'snap')

        with self.assertRaisesRegex(ImageError, 'sealed'):
            store.protect('src')
        count = store.protect('snap')
        self.assertEqual(count, 6)
        # Re-protecting returns the stored count without touching anything.
        self.assertEqual(store.protect('snap'), 6)
        guard_files = list(guard_dir_for(self.db).glob('*.rs2'))
        self.assertEqual(len(guard_files), 1)

        # Four protected images at most.
        for index in range(3):
            store.checkpoint('src', f'snap{index}')
            self.assertEqual(store.protect(f'snap{index}'), 6)
        store.checkpoint('src', 'snap3')
        with self.assertRaisesRegex(ImageError, 'at most 4'):
            store.protect('snap3')

        with self.assertRaisesRegex(ImageError, 'not protected'):
            store.scrub('src')

    def test_protect_rejects_checksum_failure_and_leaves_no_file(self):
        store = ImageStore.initialize(self.db, 64)
        store.create('src')
        data = incompressible(9)
        with store.edit('src') as editor:
            editor.write(0, data)
        store.checkpoint('src', 'snap')
        digest = digest_at(store, 'snap', 0)
        overwrite_blob(self.db, digest, garbage(1))
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            store.protect('snap')
        self.assertFalse(guard_dir_for(self.db).exists())
        # Restore, then protection succeeds.
        overwrite_blob(self.db, digest, data)
        self.assertEqual(store.protect('snap'), 1)
        # Once established, protect stays idempotent even if bytes later rot.
        overwrite_blob(self.db, digest, garbage(2))
        self.assertEqual(store.protect('snap'), 1)

    def test_block_and_content_limits(self):
        # 65,537 logical blocks (one shared content) exceeds the block cap.
        big = ImageStore.initialize(self.tmp / 'big.sqlite', 70000)
        big.create('src')
        one = incompressible(100)
        with big.edit('src') as editor:
            for block in range(65537):
                editor.write(block, one)
        big.checkpoint('src', 'snap')
        with self.assertRaisesRegex(ImageError, '65536'):
            big.protect('snap')

        # 4,097 distinct non-zero contents exceed the content cap.
        many = ImageStore.initialize(self.tmp / 'many.sqlite', 5000)
        many.create('m')
        with many.edit('m') as editor:
            for index in range(4097):
                editor.write(index, incompressible(5000 + index))
        many.checkpoint('m', 'msnap')
        with self.assertRaisesRegex(ImageError, '4096'):
            many.protect('msnap')

    def test_size_budget_4096_incompressible_contents(self):
        store = ImageStore.initialize(self.db, 65536)
        store.create('src')
        contents = [incompressible(i) for i in range(4096)]
        with store.edit('src') as editor:
            for index, data in enumerate(contents):
                editor.write(index, data)
        store.checkpoint('src', 'snap')

        truncate_wal(self.db)
        before = {p: p.stat().st_size for p in self.repo_dir.rglob('*')
                  if p.is_file()}
        count = store.protect('snap')
        self.assertEqual(count, 4096)
        del store
        truncate_wal(self.db)

        added = 0
        for path in self.repo_dir.rglob('*'):
            if not path.is_file():
                continue
            size = path.stat().st_size
            added += max(0, size - before.get(path, 0))
        # All newly added persistent files (the guard sidecar) stay <= 6 MiB.
        self.assertLessEqual(added, 6 * 1024 * 1024)
        guard = guard_file_for(self.db, 'snap')
        self.assertTrue(guard.is_file())
        self.assertLess(guard.stat().st_size, 200 * 1024)

    def test_all_hole_image_is_protectable(self):
        store = ImageStore.initialize(self.db, 16)
        store.create('src')
        store.checkpoint('src', 'snap')
        self.assertEqual(store.protect('snap'), 0)
        self.assertEqual(store.scrub('snap'), 0)


class ReadGateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.store = ImageStore.initialize(self.db, 256)
        self.store.create('base')
        self.x = incompressible(11)
        self.y = incompressible(22)
        with self.store.edit('base') as editor:
            editor.write(0, self.x)
            editor.write(1, self.y)
            editor.write(20, self.x)   # same content, second position
            editor.write(100, self.y)  # shared content in a later copy batch
        self.store.checkpoint('base', 'sealed')
        self.store.fork('sealed', 'work')
        self.assertEqual(self.store.protect('sealed'), 2)
        self.digest_x = digest_at(self.store, 'sealed', 0)

    def test_corruption_refused_everywhere_but_holes_read_zero(self):
        overwrite_blob(self.db, self.digest_x, garbage(7))

        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.read('sealed', 0)
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.read('work', 20)
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            with self.store.view('sealed') as view:
                view.read(0, 2)
        # A genuine missing mapping is still an implicit zero block.
        self.assertEqual(self.store.read('sealed', 30), ZERO)
        self.assertEqual(self.store.read('work', 31, 2), ZERO * 2)
        # Healthy content next to the rotten one still reads.
        self.assertEqual(self.store.read('sealed', 1), self.y)

        # merge_conflicts must not hand out checksum-broken bytes.
        self.store.fork('sealed', 'left')
        self.store.fork('sealed', 'right')
        with self.store.edit('right') as editor:
            editor.write(0, self.y)
        self.store.prepare_merge('plan', 'sealed', 'left', 'right')
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.merge_conflicts('plan')

    def test_zero_overwrite_is_corruption_not_a_hole(self):
        overwrite_blob(self.db, self.digest_x, ZERO)
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.read('sealed', 0)
        self.assertEqual(self.store.read('sealed', 30), ZERO)

    def test_copy_raw_faulty_batch_not_written_or_confirmed(self):
        media_dir = self.tmp / 'media'
        media_dir.mkdir()
        media = media_dir / 'disk.bin'
        fill_byte = b'\xBB'
        media.write_bytes(fill_byte * 256 * BLOCK_SIZE)
        good_prefix = bytearray(64 * BLOCK_SIZE)
        good_prefix[0:BLOCK_SIZE] = self.x
        good_prefix[BLOCK_SIZE:2 * BLOCK_SIZE] = self.y
        good_prefix[20 * BLOCK_SIZE:21 * BLOCK_SIZE] = self.x
        hold = threading.Event()
        reached = threading.Event()

        def callback(event, count):
            if event == 'confirmed' and count == 64:
                reached.set()
                hold.wait(10)

        box = {}

        def run():
            try:
                self.store.copy_raw('job', 'sealed', media, on_event=callback)
            except Exception as exc:  # noqa: BLE001 - surfaced in assertions
                box['error'] = exc

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(reached.wait(10))
        # Y is also referenced at block 100 inside the not-yet-written second
        # batch; corrupting it during the pause makes the resumed collector
        # fail while materialising that batch, before any of its media bytes
        # are touched.
        digest_y = digest_at(self.store, 'sealed', 1)
        overwrite_blob(self.db, digest_y, garbage(3))
        hold.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(box['error'], ImageError)
        self.assertIn('block checksum', str(box['error']))
        # Progress and the uncollected media region are untouched.
        self.assertEqual(self.store.raw_progress('job'), 64)
        self.assertEqual(media.read_bytes()[:64 * BLOCK_SIZE],
                         bytes(good_prefix))
        self.assertEqual(media.read_bytes()[64 * BLOCK_SIZE:],
                         fill_byte * (256 - 64) * BLOCK_SIZE)
        # Re-running collection refuses again at the same boundary.
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.copy_raw('job', 'sealed', media)
        self.assertEqual(self.store.raw_progress('job'), 64)

        # After repair the same job continues to completion.
        self.assertEqual(self.store.scrub('sealed'), 1)
        result = self.store.copy_raw('job', 'sealed', media)
        self.assertEqual(result, 256)
        expected = bytearray(256 * BLOCK_SIZE)
        expected[0:BLOCK_SIZE] = self.x
        expected[BLOCK_SIZE:2 * BLOCK_SIZE] = self.y
        expected[20 * BLOCK_SIZE:21 * BLOCK_SIZE] = self.x
        expected[100 * BLOCK_SIZE:101 * BLOCK_SIZE] = self.y
        self.assertEqual(media.read_bytes(), bytes(expected))


class ScrubSagaTests(unittest.TestCase):
    """Full maintenance sequence from the acceptance description."""

    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.repo_dir = self.tmp / 'repo'
        self.repo_dir.mkdir()
        self.db = self.repo_dir / 'blocks.sqlite'
        self.media_dir = self.tmp / 'media'
        self.media_dir.mkdir()
        self.media = self.media_dir / 'disk.bin'

        self.store = ImageStore.initialize(self.db, 300)
        self.store.create('base')
        self.contents = [incompressible(100 + i) for i in range(12)]
        with self.store.edit('base') as editor:
            for index, data in enumerate(self.contents):
                editor.write(index, data)
            # Shared references: same contents at additional positions.
            editor.write(21, self.contents[5])
            editor.write(22, self.contents[1])
            editor.write(100, self.contents[5])
            editor.write(101, self.contents[5])
        self.store.checkpoint('base', 'sealed')
        self.store.fork('sealed', 'work')
        self.assertEqual(self.store.protect('sealed'), 12)
        self.map_sealed_before = mapping_snapshot(self.store, 'sealed')
        self.map_work_before = mapping_snapshot(self.store, 'work')

        self.media.write_bytes(b'\xBB' * 300 * BLOCK_SIZE)

    def test_full_saga(self):
        # --- Collection starts, pauses after the first confirmed batch. ---
        hold = threading.Event()
        reached = threading.Event()

        def callback(event, count):
            if event == 'confirmed' and count == 64:
                reached.set()
                hold.wait(10)

        box = {}

        def collect():
            try:
                box['result'] = self.store.copy_raw(
                    'job', 'sealed', self.media, on_event=callback)
            except Exception as exc:  # noqa: BLE001 - surfaced in assertions
                box['error'] = exc

        thread = threading.Thread(target=collect)
        thread.start()
        self.assertTrue(reached.wait(10))

        # --- Two distinct contents are overwritten on the media.  C5 has
        # four references and C1 two; they count as two damaged contents. ---
        digest_c1 = digest_at(self.store, 'sealed', 1)
        digest_c5 = digest_at(self.store, 'sealed', 5)
        overwrite_blob(self.db, digest_c1, garbage(11))
        overwrite_blob(self.db, digest_c5, garbage(55))
        for name in ('sealed', 'work'):
            with self.assertRaisesRegex(ImageError, 'block checksum'):
                self.store.read(name, 1)
        # Holes remain readable while contents are faulty.
        self.assertEqual(self.store.read('sealed', 200), ZERO)

        hold.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(box['error'], ImageError)
        self.assertIn('block checksum', str(box['error']))
        # Faulty batch: media bytes and confirmed progress are unchanged.
        self.assertEqual(self.store.raw_progress('job'), 64)
        self.assertEqual(self.media.read_bytes()[64 * BLOCK_SIZE:],
                         b'\xBB' * (300 - 64) * BLOCK_SIZE)
        # A confirmed hole-only range still reads back from the media.
        self.assertEqual(self.store.read_raw('job', 32, 32), ZERO * 32)

        # --- First scrub: a third damage appears while scanned is paused;
        # an ordinary edit from another process must still commit. ---
        release_scan = threading.Event()
        scan_reached = threading.Event()
        events = []

        def scan_callback(event, count):
            events.append((event, count))
            if event == 'scanned':
                scan_reached.set()
                release_scan.wait(10)

        def run_scrub():
            try:
                self.store.scrub('sealed', on_event=scan_callback)
            except Exception as exc:  # noqa: BLE001
                box['scrub_error'] = exc

        scrub_thread = threading.Thread(target=run_scrub)
        scrub_thread.start()
        self.assertTrue(scan_reached.wait(10))
        self.assertEqual(events, [('scanned', 2)])

        # Another process commits an ordinary edit during the pause.
        editor_proc = subprocess.run(
            [sys.executable, '-I', '-c', EDIT_DRIVER, str(self.db),
             'work', '77'], capture_output=True, text=True, timeout=20)
        self.assertEqual(editor_proc.returncode, 0, editor_proc.stderr)
        self.assertIn('EDITED', editor_proc.stdout)

        # The third distinct corruption lands before the repair decision.
        digest_c7 = digest_at(self.store, 'sealed', 7)
        overwrite_blob(self.db, digest_c7, garbage(77))

        release_scan.set()
        scrub_thread.join(10)
        self.assertFalse(scrub_thread.is_alive())
        self.assertIsInstance(box['scrub_error'], ImageError)
        self.assertIn('unrecoverable', str(box['scrub_error']))

        # All payloads are preserved exactly when recovery is refused.
        with closing(self.store.connect()) as conn:
            for digest, expected in ((digest_c1, garbage(11)),
                                     (digest_c5, garbage(55)),
                                     (digest_c7, garbage(77))):
                (data,) = conn.execute(
                    'SELECT data FROM blob WHERE digest=?',
                    (digest,)).fetchone()
                self.assertEqual(data, expected)
            self.assertEqual(
                conn.execute('SELECT data FROM blob WHERE digest=?',
                             (digest_of_content(self.contents[3]),)).fetchone()[0],
                self.contents[3])
        # The concurrent ordinary edit survived.
        self.assertEqual(self.store.read('work', 30), bytes([77]) * BLOCK_SIZE)

        # --- Restore the third content's original bytes, then SIGKILL the
        # repair process exactly at the staged notification. ---
        overwrite_blob(self.db, digest_c7, self.contents[7])

        driver = self.tmp / 'staged_driver.py'
        driver.write_text(STAGED_DRIVER)
        proc = subprocess.Popen(
            [sys.executable, '-I', str(driver), str(self.db), 'sealed'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE, text=True)
        try:
            while True:
                line = proc.stdout.readline()
                if line == '':
                    self.fail(f'driver exited early: {proc.stderr.read()}')
                if line.strip() == 'EVENT staged 2':
                    break
            proc.kill()
            self.assertEqual(proc.wait(timeout=10), -9)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()

        # Reopen: the staged-but-uncommitted repair left no trace; the same
        # bad blocks are still refused.
        reopened = ImageStore(self.db)
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            reopened.read('sealed', 1)
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            reopened.read('work', 100)

        # --- Redo the repair; a view opened beforehand keeps its old
        # snapshot while new readers observe the complete recovery. ---
        with reopened.view('sealed') as old_view:
            old_view.read(3, 1)  # start the read transaction / snapshot
            repaired = reopened.scrub('sealed')
            self.assertEqual(repaired, 2)
            with self.assertRaisesRegex(ImageError, 'block checksum'):
                old_view.read(1, 1)
            with self.assertRaisesRegex(ImageError, 'block checksum'):
                old_view.read(101, 1)

        # New readers see all original bytes, including shared references.
        for name in ('sealed', 'work'):
            self.assertEqual(reopened.read(name, 1), self.contents[1])
            self.assertEqual(reopened.read(name, 22), self.contents[1])
            for block in (5, 21, 100, 101):
                self.assertEqual(reopened.read(name, block),
                                 self.contents[5])
        self.assertEqual(reopened.read('sealed', 7), self.contents[7])

        # No mapping of any source image or branch changed.
        self.assertEqual(mapping_snapshot(reopened, 'sealed'),
                         self.map_sealed_before)
        work_after = mapping_snapshot(reopened, 'work')
        self.assertEqual({k: v for k, v in work_after.items() if k != 30},
                         {k: v for k, v in self.map_work_before.items()
                          if k != 30})
        self.assertIn(30, work_after)

        # A no-damage scrub reports zero.
        self.assertEqual(reopened.scrub('sealed'), 0)

        # The same collection job resumes and finishes on the same media.
        self.assertEqual(reopened.raw_progress('job'), 64)
        self.assertEqual(
            reopened.copy_raw('job', 'sealed', self.media), 300)
        expected = bytearray(300 * BLOCK_SIZE)
        for index, data in enumerate(self.contents):
            expected[index * BLOCK_SIZE:(index + 1) * BLOCK_SIZE] = data
        for block in (21, 100, 101):
            expected[block * BLOCK_SIZE:(block + 1) * BLOCK_SIZE] = \
                self.contents[5]
        expected[22 * BLOCK_SIZE:23 * BLOCK_SIZE] = self.contents[1]
        self.assertEqual(self.media.read_bytes(), bytes(expected))


def digest_of_content(data):
    return hashlib.sha256(data).digest()


class EdgeCaseTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.store = ImageStore.initialize(self.db, 128)
        self.store.create('base')
        self.blocks = [incompressible(300 + i) for i in range(8)]
        with self.store.edit('base') as editor:
            for index, data in enumerate(self.blocks):
                editor.write(index, data)
        self.store.checkpoint('base', 'snap')
        self.store.fork('snap', 'work')

    def _delete_blob(self, digest):
        conn = sqlite3.connect(self.db, timeout=5)
        try:
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('BEGIN IMMEDIATE')
            # Foreign keys in this connection stay off so the mapping rows
            # (the intact references) survive while the payload vanishes.
            conn.execute('PRAGMA foreign_keys=OFF')
            conn.execute('DELETE FROM blob WHERE digest=?', (digest,))
            conn.commit()
        finally:
            conn.close()

    def test_missing_blob_row_is_corruption_and_rebuilds_in_place(self):
        self.assertEqual(self.store.protect('snap'), 8)
        target_digest = digest_at(self.store, 'snap', 2)
        self._delete_blob(target_digest)

        # A surviving mapping with no payload row is corruption, not a hole.
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.read('snap', 2)
        self.assertEqual(self.store.read('snap', 40), ZERO)

        events = []
        recovered = self.store.scrub(
            'snap', on_event=lambda e, c: events.append((e, c)))
        self.assertEqual(recovered, 1)
        self.assertEqual(events, [('scanned', 1), ('staged', 1)])
        # The row was recreated under the same digest identity.
        self.assertEqual(self.store.read('snap', 2), self.blocks[2])
        self.assertEqual(self.store.read('work', 2), self.blocks[2])
        self.assertEqual(digest_at(self.store, 'snap', 2), target_digest)

    def test_shared_content_across_two_protected_images_heals_both(self):
        self.store.checkpoint('base', 'snap2')
        self.assertEqual(self.store.protect('snap'), 8)
        self.assertEqual(self.store.protect('snap2'), 8)
        digest = digest_at(self.store, 'snap', 3)
        overwrite_blob(self.db, digest, garbage(31))

        # One damaged distinct content, visible from both images.
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.read('snap2', 3)
        self.assertEqual(self.store.scrub('snap'), 1)
        for image in ('snap', 'snap2', 'work'):
            self.assertEqual(self.store.read(image, 3), self.blocks[3])
        # The second image's own guard needs no further repair.
        self.assertEqual(self.store.scrub('snap2'), 0)

    def test_guard_lock_serialises_maintenance_across_processes(self):
        self.assertEqual(self.store.protect('snap'), 8)
        driver = self.tmp / 'hold_scrub.py'
        driver.write_text(
            'import sys\n'
            'sys.path.insert(0, %r)\n'
            'from disk_forks import ImageStore\n'
            'db = sys.argv[1]\n'
            'store = ImageStore(db)\n'
            'def on_event(event, count):\n'
            '    print("EVENT", event, count, flush=True)\n'
            '    sys.stdin.readline()\n'
            'store.scrub("snap", on_event=on_event)\n'
            % str(PROJECT_DIR))
        proc = subprocess.Popen(
            [sys.executable, '-I', str(driver), str(self.db)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE, text=True)
        try:
            self.assertEqual(proc.stdout.readline().strip(), 'EVENT scanned 0')
            # A second maintenance call blocks on the flock rather than
            # observing a half-finished repair; release it after a short wait
            # by ending the first process's callback.
            def second_call():
                return self.store.protect('snap')
            waiter = threading.Thread(target=second_call)
            waiter.start()
            self.assertTrue(waiter.is_alive())
            proc.stdin.write('\n')
            proc.stdin.flush()
            waiter.join(10)
            self.assertFalse(waiter.is_alive())
            self.assertEqual(proc.wait(timeout=10), 0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()


class CodingTests(unittest.TestCase):
    def test_reed_solomon_rebuilds_any_one_or_two_losses(self):
        import random
        from disk_forks import (digest_of, gf_pow2, gf_inverse,
                                gf_scale_block)
        # Sanity of the field helpers.
        self.assertEqual(gf_pow2(0), 1)
        self.assertEqual(gf_inverse(gf_pow2(37)), gf_pow2(255 - 37))
        self.assertEqual(gf_scale_block(1, b'abc'), b'abc')

        rng = random.Random(2026)
        members_data = [incompressible(900 + i) for i in range(12)]
        members = [digest_of(data) for data in members_data]
        parities = ImageStore._build_parities(
            list(zip(members, members_data)))
        originals = dict(zip(members, members_data))

        for trial in range(40):
            damaged = rng.sample(members, 1 if trial % 2 == 0 else 2)
            rows = [(digest, None if digest in damaged else originals[digest])
                    for digest in members]
            rebuilt = ImageStore._reconstruct(
                members, rows, damaged, parities)
            self.assertEqual(set(rebuilt), set(damaged))
            for digest in damaged:
                self.assertEqual(rebuilt[digest], originals[digest])
                self.assertEqual(digest_of(rebuilt[digest]), digest)


class CompatTests(unittest.TestCase):
    def test_old_repository_opens_and_edits_as_before(self):
        with TemporaryDirectory() as tmp:
            db = Path(tmp) / 'old.sqlite'
            store = ImageStore.initialize(db, 32)
            store.create('src')
            with store.edit('src') as editor:
                editor.write(0, incompressible(1))
            store.checkpoint('src', 'snap')
            del store
            # No guard directory exists for an old repository.
            self.assertFalse(guard_dir_for(db).exists())
            reopened = ImageStore(db)
            self.assertEqual(reopened.read('snap', 0), incompressible(1))
            reopened.fork('snap', 'work2')
            with reopened.edit('work2') as editor:
                editor.write(1, incompressible(2))
            self.assertEqual(reopened.read('work2', 1), incompressible(2))
            # Protection can be added in place.
            self.assertEqual(reopened.protect('snap'), 1)
            self.assertEqual(reopened.scrub('snap'), 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)

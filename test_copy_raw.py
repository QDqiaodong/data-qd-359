"""Tests for raw media collection: ImageStore.copy_raw / read_raw / raw_progress."""
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys
import threading
import unittest

import disk_forks
from disk_forks import BLOCK_SIZE, ImageError, ImageStore, ZERO

PROJECT_DIR = Path(disk_forks.__file__).parent

A_BLOCK = b'A' * BLOCK_SIZE
P100 = bytes([9]) * BLOCK_SIZE
FILL = b'\xBB' * BLOCK_SIZE

DRIVER_SOURCE = '''
import sys
sys.path.insert(0, %r)
from disk_forks import ImageStore

db, job, source, target, stop_event, stop_count = sys.argv[1:7]
stop_count = int(stop_count)
store = ImageStore(db)

def on_event(event, count):
    print(f"EVENT {event} {count}", flush=True)
    if event == stop_event and count == stop_count:
        print("WAITING", flush=True)
        sys.stdin.readline()

result = store.copy_raw(job, source, target, on_event=on_event)
print(f"DONE {result}", flush=True)
''' % str(PROJECT_DIR)


def seed_source(store, blocks=200):
    store.create('src')
    with store.edit('src') as editor:
        editor.write(0, A_BLOCK)
        editor.write(2, A_BLOCK)
        if 100 < blocks:
            editor.write(100, P100)


def make_media(path, blocks, fill=FILL):
    with open(path, 'wb') as handle:
        handle.write(fill * blocks)


def frozen_block(block):
    if block in (0, 2):
        return A_BLOCK
    if block == 100:
        return P100
    return ZERO


def frozen_image(blocks):
    return b''.join(frozen_block(block) for block in range(blocks))


class CopyRawTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.media = self.tmp / 'media.bin'
        self.blocks = 200
        self.store = ImageStore.initialize(self.db, self.blocks)
        seed_source(self.store, self.blocks)
        make_media(self.media, self.blocks)

    def test_happy_path_events_position_and_zero_overwrite(self):
        events = []
        result = self.store.copy_raw('job', 'src', self.media,
                                     on_event=lambda event, count:
                                     events.append((event, count)))
        self.assertEqual(result, self.blocks)
        self.assertEqual(events, [
            ('captured', 0),
            ('flushed', 64), ('confirmed', 64),
            ('flushed', 128), ('confirmed', 128),
            ('flushed', 192), ('confirmed', 192),
            ('flushed', 200), ('confirmed', 200),
        ])
        self.assertEqual(self.store.raw_progress('job'), 200)
        self.assertEqual(self.media.read_bytes(), frozen_image(self.blocks))
        # read_raw follows read's format and verifies against the freeze.
        self.assertEqual(self.store.read_raw('job', 0, 3),
                         A_BLOCK + ZERO + A_BLOCK)
        self.assertEqual(self.store.read_raw('job', 0, self.blocks),
                         frozen_image(self.blocks))

    def test_unconfirmed_range_rejected_but_confirmed_readable(self):
        proceed = threading.Event()
        reached = threading.Event()
        box = {}

        def callback(event, count):
            if event == 'flushed' and count == 64:
                reached.set()
                proceed.wait(10)

        def run():
            box['result'] = self.store.copy_raw('job', 'src', self.media,
                                                on_event=callback)

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(reached.wait(10))
        # At flushed,64 the repository still confirms zero blocks.
        self.assertEqual(self.store.raw_progress('job'), 0)
        with self.assertRaisesRegex(ImageError, 'unconfirmed'):
            self.store.read_raw('job', 0, 1)
        proceed.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['result'], self.blocks)
        self.assertEqual(self.store.raw_progress('job'), self.blocks)

    def test_target_mismatch_blocks_read_and_resume_then_correction(self):
        self.store.copy_raw('job', 'src', self.media)
        # Corrupt a confirmed implicit-zero block.
        with open(self.media, 'r+b') as handle:
            handle.seek(5 * BLOCK_SIZE)
            handle.write(b'\xCC' * BLOCK_SIZE)
        with self.assertRaisesRegex(ImageError, 'target mismatch'):
            self.store.read_raw('job', 5, 1)
        with self.assertRaisesRegex(ImageError, 'target mismatch'):
            self.store.copy_raw('job', 'src', self.media)
        self.assertEqual(self.store.raw_progress('job'), self.blocks)
        # Correct the media and retry: verification passes, idempotent no-op.
        with open(self.media, 'r+b') as handle:
            handle.seek(5 * BLOCK_SIZE)
            handle.write(ZERO)
        events = []
        result = self.store.copy_raw('job', 'src', self.media,
                                     on_event=lambda e, c: events.append((e, c)))
        self.assertEqual(result, self.blocks)
        self.assertEqual(events, [])
        self.assertEqual(self.media.read_bytes(), frozen_image(self.blocks))

    def test_length_change_is_target_mismatch(self):
        self.store.copy_raw('job', 'src', self.media)
        with open(self.media, 'r+b') as handle:
            handle.truncate(self.blocks * BLOCK_SIZE - 1)
        with self.assertRaisesRegex(ImageError, 'target mismatch'):
            self.store.read_raw('job', 0, 1)
        with self.assertRaisesRegex(ImageError, 'target mismatch'):
            self.store.copy_raw('job', 'src', self.media)

    def test_binding_busy_unknown_and_job_cap(self):
        self.store.copy_raw('job', 'src', self.media)
        other = self.tmp / 'other.bin'
        make_media(other, self.blocks)
        with self.assertRaises(ImageError):
            self.store.copy_raw('job', 'src', other)
        self.store.create('src2')
        with self.store.edit('src2') as editor:
            editor.write(0, b'Z' * BLOCK_SIZE)
        with self.assertRaises(ImageError):
            self.store.copy_raw('job', 'src2', self.media)
        with self.assertRaises(ImageError):
            self.store.raw_progress('ghost')
        with self.assertRaises(ImageError):
            self.store.read_raw('ghost', 0, 1)

        cap_db = self.tmp / 'cap.sqlite'
        cap_store = ImageStore.initialize(cap_db, 64)
        cap_store.create('s')
        targets = []
        for i in range(9):
            target = self.tmp / f'cap{i}.bin'
            target.write_bytes(ZERO * 64)
            targets.append(target)
        for i in range(8):
            cap_store.copy_raw(f'j{i}', 's', targets[i])
        with self.assertRaises(ImageError):
            cap_store.copy_raw('j8', 's', targets[8])

    def test_same_job_concurrent_call_is_busy(self):
        entered = threading.Event()
        proceed = threading.Event()

        def callback(event, count):
            if event == 'captured':
                entered.set()
                proceed.wait(10)

        thread = threading.Thread(
            target=lambda: self.store.copy_raw('busy', 'src', self.media,
                                               on_event=callback))
        thread.start()
        self.assertTrue(entered.wait(10))
        with self.assertRaisesRegex(ImageError, 'busy'):
            self.store.copy_raw('busy', 'src', self.media)
        proceed.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())

    @unittest.skipUnless(sys.platform.startswith('linux'), 'SIGKILL fixture is Linux-only')
    def test_sigkill_at_flushed_then_reopen_and_resume(self):
        driver = self.tmp / 'driver.py'
        driver.write_text(DRIVER_SOURCE)
        proc = subprocess.Popen(
            [sys.executable, '-B', str(driver), str(self.db), 'killjob',
             'src', str(self.media), 'flushed', '128'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE, text=True)
        try:
            while True:
                line = proc.stdout.readline()
                if line == '':
                    self.fail(f'driver exited early: {proc.stderr.read()}')
                if line.strip() == 'EVENT flushed 128':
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

        reopened = ImageStore(self.db)
        self.assertEqual(reopened.raw_progress('killjob'), 64)
        self.assertEqual(reopened.read_raw('killjob', 0, 64),
                         frozen_image(64))
        with self.assertRaisesRegex(ImageError, 'unconfirmed'):
            reopened.read_raw('killjob', 64, 1)
        result = reopened.copy_raw('killjob', 'src', self.media)
        self.assertEqual(result, self.blocks)
        self.assertEqual(self.media.read_bytes(), frozen_image(self.blocks))


if __name__ == '__main__':
    unittest.main(verbosity=2)

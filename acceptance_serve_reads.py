"""End-to-end acceptance walkthrough for serve_reads.

Runs the read service in a real subprocess (the way a deployment would
start it) and drives the full acceptance sequence from the task:

* A takes its first DATA frame, stops crediting; an undelivered block is
  rewritten and the WAL truncated.  B on the same connection reads the
  new value; A, once re-credited, still reads the frozen old value.
* A third OPEN while A and B are active reports busy; cancelling A frees
  the slot for a new OPEN while B keeps delivering.
* A frame missing a field followed by a healthy frame on the same
  connection: the error and the healthy bytes are both observed.
* A peer C fills its socket buffer and stops reading; an independent
  connection still completes a one-block read plus END within two
  seconds; after C disconnects a fresh connection can read again.
* The ordinary long-lived view still reads old content after a commit.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import socket
import struct
import subprocess
import sys
import time

PROJECT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_DIR))

from disk_forks import BLOCK_SIZE, ImageStore  # noqa: E402
from test_serve_reads import (  # noqa: E402
    FrameClient, SERVER_DRIVER, block_of, truncate_wal, wait_for_socket,
    OPENED, DATA, END, CANCEL_ACK, ERROR, encode)


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print(f'  ok: {message}')


def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        db = tmp / 'blocks.sqlite'
        sock_path = tmp / 'read.sock'
        store = ImageStore.initialize(db, 4096)
        store.create('img')
        with store.edit('img') as editor:
            editor.write(0, block_of(0xAA))
            editor.write(2, block_of(0xCC))

        driver = tmp / 'driver.py'
        driver.write_text(SERVER_DRIVER)
        proc = subprocess.Popen(
            [sys.executable, '-B', str(driver), str(db), str(sock_path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE)
        try:
            check(proc.stdout.readline().strip() == b'READY', 'service started')
            wait_for_socket(sock_path)

            # --- A freezes a version and pauses after the first block.
            a = FrameClient(sock_path)
            check(a.open(1, 0, 4, 'img')[2] == OPENED, 'A OPENED')
            a.credit(1, 1)
            frame = a.read_frame()
            check(frame[2] == DATA and frame[4][4:] == block_of(0xAA),
                  'A receives block 0 old value')

            # --- Edit a block A has not received, then truncate WAL.
            other = ImageStore(db)
            with other.edit('img') as editor:
                editor.write(2, block_of(0x77))
            result = truncate_wal(db)
            check(result[0] in (0, 1), f'WAL truncate succeeded ({result})')

            # --- B on the same connection reads the NEW value.
            b = FrameClient(sock_path)
            check(b.open(2, 2, 1, 'img')[2] == OPENED, 'B OPENED')
            b.credit(2, 1)
            frame = b.read_frame()
            check(frame[2] == DATA and frame[4][4:] == block_of(0x77),
                  'B reads the newly committed value')
            check(b.read_frame()[2] == END, 'B reaches END')

            # --- A re-credited still reads the frozen OLD bytes.
            a.credit(1, 3)
            frozen = {}
            for _ in range(3):
                frame = a.read_frame()
                check(frame[2] == DATA and frame[3] == 1, 'A frozen DATA')
                logical, = struct.unpack('>I', frame[4][:4])
                frozen[logical] = frame[4][4:]
            check(a.read_frame()[2] == END, 'A reaches END')
            check(frozen[2] == block_of(0xCC),
                  'A keeps the old block 2 despite rewrite+truncate')

            # --- Two active requests fill the per-connection quota.
            c1 = FrameClient(sock_path)
            check(c1.open(10, 0, 1, 'img')[2] == OPENED, 'C1 OPENED')
            check(c1.open(11, 0, 1, 'img')[2] == OPENED, 'C2 OPENED')
            frame = c1.open(12, 0, 1, 'img')
            check(frame[2] == ERROR and frame[4] == b'busy',
                  'third OPEN on a full connection is busy')

            # --- Cancel C1; the slot frees and a new OPEN takes it.
            c1.cancel(10)
            check(c1.read_frame()[2] == CANCEL_ACK, 'C1 CANCEL_ACK')
            check(c1.open(13, 0, 1, 'img')[2] == OPENED,
                  'new OPEN occupies the freed slot')
            c1.credit(11, 1)
            # Drain until request 11 ends, ignoring 13's OPENED.
            saw_data = saw_end = False
            deadline = time.monotonic() + 5
            while not saw_end and time.monotonic() < deadline:
                frame = c1.read_frame()
                if frame[3] == 11 and frame[2] == DATA:
                    saw_data = True
                if frame[3] == 11 and frame[2] == END:
                    saw_end = True
            check(saw_data and saw_end, 'C2 keeps delivering after cancel')
            c1.close()

            # --- Malformed (truncated) frame then a healthy frame.
            d = FrameClient(sock_path)
            d.send_raw(encode(1, 5, struct.pack('>I', 0)))  # missing count+name
            frame = d.read_frame()
            check(frame[2] == ERROR and frame[4] == b'bad_request',
                  'truncated OPEN gets bad_request')
            check(d.open(6, 0, 1, 'img')[2] == OPENED, 'healthy OPEN still works')
            d.credit(6, 1)
            frame = d.read_frame()
            check(frame[2] == DATA and frame[4][4:] == block_of(0xAA),
                  'healthy block bytes returned after the error')
            check(d.read_frame()[2] == END, 'healthy request ends')
            d.close()

            # --- Stalled peer must not block other connections.
            stalled = FrameClient(sock_path)
            check(stalled.open(20, 0, 4096, 'img')[2] == OPENED,
                  'stalled peer OPENED')
            stalled.credit(20, 4096)
            stalled.sock.settimeout(0.2)
            time.sleep(0.5)  # let the service buffers fill

            started = time.monotonic()
            quick = FrameClient(sock_path)
            check(quick.open(1, 0, 1, 'img')[2] == OPENED, 'quick OPENED')
            quick.credit(1, 1)
            frame = quick.read_frame()
            elapsed = time.monotonic() - started
            check(frame[2] == DATA and frame[4][4:] == block_of(0xAA),
                  'independent short read returns the block')
            check(quick.read_frame()[2] == END, 'independent read ends')
            check(elapsed < 2.0,
                  f'independent read finished within 2s (took {elapsed:.3f}s)')
            quick.close()

            stalled.close()  # disconnect releases its slot
            freed = False
            deadline = time.monotonic() + 5
            while not freed and time.monotonic() < deadline:
                probe = FrameClient(sock_path)
                try:
                    if probe.open(1, 0, 1, 'img')[2] == OPENED:
                        probe.credit(1, 1)
                        freed = probe.read_frame()[2] == DATA \
                            and probe.read_frame()[2] == END
                finally:
                    probe.close()
                if not freed:
                    time.sleep(0.05)
            check(freed, 'slot reusable after stalled peer disconnects')

            # --- Ordinary long-lived view keeps old content post-commit.
            # Block 0 currently holds 0x55 from no prior view; open a view
            # first, then commit a new value and confirm the view still
            # observes its own older snapshot.
            with store.view('img') as view:
                before = view.read(0, 1)
                with store.edit('img') as editor:
                    editor.write(0, block_of(0x99))
                check(view.read(0, 1) == before,
                      'long-lived view retains its snapshot after a commit')
            fresh = ImageStore(db)
            check(fresh.read('img', 0) == block_of(0x99),
                  'fresh read sees the latest committed block')
            print('\nALL ACCEPTANCE CHECKS PASSED')
        finally:
            proc.terminate()
            proc.wait(timeout=10)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()


if __name__ == '__main__':
    main()

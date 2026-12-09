"""Acceptance tests for disk_forks.serve_reads / ReadServer.

The service speaks a 12-byte big-endian frame protocol over a Unix
stream socket.  These tests drive a real bound socket with a small
synchronous client, covering frozen-version reads across edits and WAL
truncation, credit flow control, cancellation, the per-connection and
service-wide active-request limits, framing faults, head-of-line
independence between connections, resource budgets and the unchanged
ordinary view/edit behaviour.
"""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import os
import resource
import socket
import struct
import subprocess
import sys
import time
import unittest

import disk_forks
from disk_forks import (BLOCK_SIZE, FRAME_HEADER, ReadServer, ImageError,
                        ImageStore, ZERO, serve_reads)

PROJECT_DIR = Path(disk_forks.__file__).parent

# Frame types (requests and responses).
OPEN, CREDIT, CANCEL = 1, 2, 3
OPENED, DATA, END, CANCEL_ACK, ERROR = 129, 130, 131, 132, 255
MAX_BLOCKS = 16384


def encode(frame_type, number, body=b''):
    return FRAME_HEADER.pack(b'IF', 1, frame_type, number, len(body)) + body


def open_frame(number, start, count, name):
    body = struct.pack('>II', start, count) + name.encode('utf-8')
    return encode(OPEN, number, body)


def credit_frame(number, amount):
    return encode(CREDIT, number, struct.pack('>I', amount))


def cancel_frame(number):
    return encode(CANCEL, number)


class FrameClient:
    """Minimal blocking frame client for one Unix socket connection."""

    def __init__(self, socket_path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(5)
        self.sock.connect(str(socket_path))
        self.buffer = bytearray()

    def send_raw(self, data):
        self.sock.sendall(data)

    def send_frame(self, frame_type, number, body=b''):
        self.send_raw(encode(frame_type, number, body))

    def _fill(self, size):
        while len(self.buffer) < size:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError('server closed the connection')
            self.buffer.extend(chunk)

    def read_frame(self):
        self._fill(FRAME_HEADER.size)
        magic, version, ftype, number, body_len = FRAME_HEADER.unpack(
            self.buffer[:FRAME_HEADER.size])
        self._fill(FRAME_HEADER.size + body_len)
        body = bytes(self.buffer[FRAME_HEADER.size:
                                 FRAME_HEADER.size + body_len])
        del self.buffer[:FRAME_HEADER.size + body_len]
        return magic, version, ftype, number, body

    # High level helpers ------------------------------------------------
    def open(self, number, start, count, name):
        self.send_raw(open_frame(number, start, count, name))
        return self.read_frame()

    def credit(self, number, amount):
        self.send_raw(credit_frame(number, amount))

    def cancel(self, number):
        self.send_raw(cancel_frame(number))

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def wait_for_socket(path, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if Path(path).exists():
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.settimeout(1)
                probe.connect(str(path))
                probe.close()
                return
            except OSError:
                pass
            finally:
                try:
                    probe.close()
                except OSError:
                    pass
        time.sleep(0.02)
    raise RuntimeError(f'socket {path} never came up')


def block_of(byte):
    return bytes([byte]) * BLOCK_SIZE


def distinct_block(seed):
    """A high-entropy 4 KiB block so blob bytes are incompressible."""
    return hashlib.sha256(struct.pack('>I', seed)).digest() * 128


def truncate_wal(db_path):
    import sqlite3
    conn = sqlite3.connect(str(db_path))
    try:
        mode = conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
    finally:
        conn.close()
    return mode


def repo_bytes(path):
    """Logical size of every repository-related file, including deleted."""
    total = 0
    directory = Path(path).parent
    for entry in directory.rglob('*'):
        if entry.is_file():
            try:
                total += entry.stat().st_size
            except FileNotFoundError:
                pass
    return total


class ServeReadsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.sock_path = self.tmp / 'read.sock'
        # Wider than the protocol maximum so maximum-range OPENs are
        # valid against this repository too.
        self.store = ImageStore.initialize(self.db, MAX_BLOCKS + 4096)
        self.store.create('img')
        with self.store.edit('img') as editor:
            editor.write(0, block_of(0xAA))
            editor.write(2, block_of(0xCC))
        self.server = ReadServer(self.db, self.sock_path).start()
        wait_for_socket(self.sock_path)
        self.addCleanup(self.server.close)

    # ------------------------------------------------------------------
    def test_basic_ordered_stream_holes_and_end(self):
        client = FrameClient(self.sock_path)
        magic, version, ftype, number, body = client.open(1, 0, 4, 'img')
        self.assertEqual((magic, version, ftype, number, body),
                         (b'IF', 1, OPENED, 1, b''))
        client.credit(1, 4)
        seen = []
        for _ in range(4):
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual((ftype, number), (DATA, 1))
            logical, = struct.unpack('>I', body[:4])
            seen.append((logical, body[4:]))
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number, body), (END, 1, b''))
        self.assertEqual([logical for logical, _ in seen], [0, 1, 2, 3])
        self.assertEqual(seen[0][1], block_of(0xAA))
        self.assertEqual(seen[1][1], ZERO)          # implicit hole
        self.assertEqual(seen[2][1], block_of(0xCC))
        self.assertEqual(seen[3][1], ZERO)
        client.close()

    def test_no_data_without_credit_then_credit_gates_flow(self):
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(7, 0, 3, 'img')[2], OPENED)
        # No credit: nothing may arrive on its own.
        self.sock_path  # socket stays silent
        client.sock.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            client.read_frame()
        client.sock.settimeout(5)
        client.credit(7, 1)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number), (DATA, 7))
        self.assertEqual(struct.unpack('>I', body[:4])[0], 0)
        # Only one frame was granted; the next must wait again.
        client.sock.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            client.read_frame()
        client.sock.settimeout(5)
        client.credit(7, 2)
        for expected in (1, 2):
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual((ftype, number), (DATA, 7))
            self.assertEqual(struct.unpack('>I', body[:4])[0], expected)
        _m, _v, ftype, number, _ = client.read_frame()
        self.assertEqual((ftype, number), (END, 7))
        client.close()

    def test_frozen_version_survives_edit_and_wal_truncation(self):
        # A opens, takes the first DATA frame, then stops crediting.
        a = FrameClient(self.sock_path)
        self.assertEqual(a.open(1, 0, 4, 'img')[2], OPENED)
        a.credit(1, 1)
        _m, _v, ftype, number, body = a.read_frame()
        self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(body[4:], block_of(0xAA))

        # Another process edits a block A has not received yet and
        # truncates the WAL while A holds no credited flow.
        editor_store = ImageStore(self.db)
        with editor_store.edit('img') as editor:
            editor.write(2, block_of(0x77))
        truncate_wal(self.db)

        # A fresh reader on the same connection sees the NEW value.
        b = FrameClient(self.sock_path)
        self.assertEqual(b.open(2, 2, 1, 'img')[2], OPENED)
        b.credit(2, 1)
        _m, _v, ftype, number, body = b.read_frame()
        self.assertEqual((ftype, number), (DATA, 2))
        self.assertEqual(body[4:], block_of(0x77))
        self.assertEqual(b.read_frame()[2], END)

        # When A gets more credit it still reads the OLD frozen bytes.
        a.credit(1, 3)
        blocks = {}
        for _ in range(3):
            _m, _v, ftype, number, body = a.read_frame()
            self.assertEqual((ftype, number), (DATA, 1))
            logical, = struct.unpack('>I', body[:4])
            blocks[logical] = body[4:]
        self.assertEqual(a.read_frame()[2], END)
        self.assertEqual(blocks[1], ZERO)
        self.assertEqual(blocks[2], block_of(0xCC))   # old value retained
        self.assertEqual(blocks[3], ZERO)
        a.close()
        b.close()

    def test_busy_limits_and_cancel_releases_slots(self):
        client = FrameClient(self.sock_path)
        # Two active requests fill this connection's quota.
        self.assertEqual(client.open(1, 0, 1, 'img')[2], OPENED)
        self.assertEqual(client.open(2, 0, 1, 'img')[2], OPENED)
        # Third OPEN on this connection is busy and occupies no slot.
        _m, _v, ftype, number, body = client.open(3, 0, 1, 'img')
        self.assertEqual((ftype, number, body), (ERROR, 3, b'busy'))

        # Fill the service-wide quota (4 total) from other connections.
        others = [FrameClient(self.sock_path) for _ in range(2)]
        for index, other in enumerate(others):
            self.assertEqual(other.open(10 + index, 0, 1, 'img')[2], OPENED)
        extra = FrameClient(self.sock_path)
        _m, _v, ftype, number, body = extra.open(99, 0, 1, 'img')
        self.assertEqual((ftype, number, body), (ERROR, 99, b'busy'))

        # Cancel A: its slot frees and a new OPEN takes it; B keeps
        # streaming all the while.
        client.cancel(1)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number, body), (CANCEL_ACK, 1, b''))
        self.assertEqual(client.open(4, 1, 1, 'img')[2], OPENED)

        # B (request 2) reads block 0 and ends normally; request 4's
        # OPENED may already be queued ahead of it, so collect frames
        # until B reaches its END.
        client.credit(2, 1)
        b_data = None
        b_end = False
        deadline = time.monotonic() + 5
        while not b_end and time.monotonic() < deadline:
            _m, _v, ftype, number, body = client.read_frame()
            if number == 2 and ftype == OPENED:
                continue
            if number == 2 and ftype == DATA:
                b_data = body[4:]
            elif number == 2 and ftype == END:
                b_end = True
        self.assertTrue(b_end)
        self.assertEqual(b_data, block_of(0xAA))
        for other in others:
            other.close()
        extra.close()
        client.close()

    def test_cancel_during_uncredited_pause_then_number_reuse(self):
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(5, 0, 4, 'img')[2], OPENED)
        client.cancel(5)
        self.assertEqual(client.read_frame()[:4],
                         (b'IF', 1, CANCEL_ACK, 5))
        # The number is reusable once the ACK is fully received.
        self.assertEqual(client.open(5, 0, 1, 'img')[2], OPENED)
        client.credit(5, 1)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number), (DATA, 5))
        self.assertEqual(client.read_frame()[2], END)
        client.close()

    def test_cancel_after_partial_delivery_keeps_sent_frame(self):
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(8, 0, 4, 'img')[2], OPENED)
        client.credit(8, 2)
        first = client.read_frame()
        self.assertEqual((first[2], first[3]), (DATA, 8))
        second = client.read_frame()
        self.assertEqual((second[2], second[3]), (DATA, 8))
        client.cancel(8)
        # No further DATA for request 8; the ACK terminates it.
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number, body), (CANCEL_ACK, 8, b''))
        client.close()

    def test_bad_requests_leave_healthy_request_running(self):
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(1, 0, 2, 'img')[2], OPENED)

        def expect_bad(frame):
            client.send_raw(frame)
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual((ftype, body), (ERROR, b'bad_request'))
            return number

        # OPEN with a truncated body (missing the count field/name).
        expect_bad(encode(OPEN, 2, struct.pack('>I', 0)))
        # Zero blocks.
        expect_bad(open_frame(2, 0, 0, 'img'))
        # Range past the image geometry.
        expect_bad(open_frame(2, MAX_BLOCKS + 4090, 100, 'img'))
        # Block count above the protocol maximum.
        expect_bad(open_frame(2, 0, MAX_BLOCKS + 1, 'img'))
        # Empty image name.
        expect_bad(encode(OPEN, 2, struct.pack('>II', 0, 1)))
        # Credit for an unknown request.
        expect_bad(credit_frame(4242, 1))
        # Cancel for an unknown request.
        expect_bad(cancel_frame(4243))
        # Credit amount zero.
        expect_bad(encode(CREDIT, 1, struct.pack('>I', 0)))
        # Credit beyond the blocks still owed.
        expect_bad(credit_frame(1, 3))
        # Duplicate active OPEN with the same number.
        expect_bad(open_frame(1, 0, 1, 'img'))
        # Unknown frame type.
        expect_bad(encode(77, 1, b''))
        # Request number zero.
        expect_bad(open_frame(0, 0, 1, 'img'))

        # The healthy request still streams its exact two blocks.
        client.credit(1, 2)
        for expected in (0, 1):
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual((ftype, number), (DATA, 1))
            self.assertEqual(struct.unpack('>I', body[:4])[0], expected)
        self.assertEqual(client.read_frame()[2], END)
        client.close()

    def test_framing_fault_closes_only_this_connection(self):
        bad = FrameClient(self.sock_path)
        good = FrameClient(self.sock_path)
        # Bad magic.
        bad.send_raw(FRAME_HEADER.pack(b'XX', 1, OPEN, 1, 0))
        bad.sock.settimeout(2)
        with self.assertRaises(ConnectionError):
            bad.read_frame()
        # Declared body length beyond the 520-byte cap.
        bad2 = FrameClient(self.sock_path)
        bad2.send_raw(FRAME_HEADER.pack(b'IF', 1, OPEN, 1, 521) + b'\x00')
        bad2.sock.settimeout(2)
        with self.assertRaises(ConnectionError):
            bad2.read_frame()
        # Wrong protocol version.
        bad3 = FrameClient(self.sock_path)
        bad3.send_raw(FRAME_HEADER.pack(b'IF', 9, OPEN, 1, 0))
        bad3.sock.settimeout(2)
        with self.assertRaises(ConnectionError):
            bad3.read_frame()
        # Another connection is completely unaffected.
        self.assertEqual(good.open(1, 0, 1, 'img')[2], OPENED)
        good.credit(1, 1)
        _m, _v, ftype, number, body = good.read_frame()
        self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(body[4:], block_of(0xAA))
        self.assertEqual(good.read_frame()[2], END)
        bad.close()
        bad2.close()
        bad3.close()
        good.close()

    def test_split_and_merged_writes_are_framed_correctly(self):
        client = FrameClient(self.sock_path)
        first = open_frame(1, 0, 2, 'img')
        # Split one frame byte-by-byte.
        for byte in bytearray(first):
            client.send_raw(bytes([byte]))
        self.assertEqual(client.read_frame()[2], OPENED)
        # Merge a credit and a cancel into one write.
        merged = credit_frame(1, 2) + cancel_frame(1)
        client.send_raw(merged)
        # Two DATA frames may arrive, then the ACK ends the request.
        kinds = []
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            frame = client.read_frame()
            kinds.append(frame[2])
            if frame[2] == CANCEL_ACK:
                break
        self.assertIn(CANCEL_ACK, kinds)
        self.assertEqual(kinds.count(CANCEL_ACK), 1)
        # Every frame before the ACK (if any) is a DATA for request 1.
        for kind in kinds[:-1]:
            self.assertEqual(kind, DATA)
        client.close()

    def test_credit_sent_before_opened_is_retained(self):
        client = FrameClient(self.sock_path)
        # Fire OPEN and all CREDITs without waiting for OPENED; the
        # credits must accumulate against the not-yet-active request.
        client.send_raw(open_frame(1, 0, 3, 'img'))
        client.send_raw(credit_frame(1, 3))
        kinds = []
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            frame = client.read_frame()
            kinds.append(frame[2])
            if frame[2] == END:
                break
        self.assertEqual(kinds, [OPENED, DATA, DATA, DATA, END])
        client.close()

    def test_data_arrives_in_logical_order_even_with_workers(self):
        # A wide read exercises multiple workers that may finish out of
        # order; DATA logical block numbers must still be ascending.
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(1, 0, 64, 'img')[2], OPENED)
        client.credit(1, 64)
        logicals = []
        while True:
            frame = client.read_frame()
            if frame[2] == END:
                break
            self.assertEqual(frame[2], DATA)
            logicals.append(struct.unpack('>I', frame[4][:4])[0])
        self.assertEqual(logicals, list(range(64)))
        client.close()

    def test_uncredited_request_never_blocks_same_connection(self):
        client = FrameClient(self.sock_path)
        # Request 1 opens but is never credited.
        self.assertEqual(client.open(1, 0, 4, 'img')[2], OPENED)
        # A second request on the SAME connection completes fully.
        self.assertEqual(client.open(2, 0, 2, 'img')[2], OPENED)
        client.credit(2, 2)
        got = []
        for _ in range(2):
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual(number, 2)
            got.append(ftype)
        self.assertEqual(got, [DATA, DATA])
        self.assertEqual(client.read_frame()[2], END)
        # Now feed request 1 and confirm it still works.
        client.credit(1, 4)
        for _ in range(4):
            _m, _v, ftype, number, _ = client.read_frame()
            self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(client.read_frame()[2], END)
        client.close()

    def test_blocked_peer_does_not_stall_other_connections(self):
        # C fills its socket send buffer and keeps not reading.  4096
        # blocks (~17 MiB of DATA) vastly exceeds any Unix socket buffer.
        blocked = FrameClient(self.sock_path)
        blocked.sock.settimeout(5)
        self.assertEqual(blocked.open(3, 0, 4096, 'img')[2], OPENED)
        blocked.credit(3, 4096)
        # Drain nothing from now on; the server outbox and window fill.
        blocked.sock.settimeout(0.2)
        time.sleep(0.5)

        # An independent short read must finish promptly with full data.
        start = time.monotonic()
        quick = FrameClient(self.sock_path)
        self.assertEqual(quick.open(1, 0, 1, 'img')[2], OPENED)
        quick.credit(1, 1)
        _m, _v, ftype, number, body = quick.read_frame()
        elapsed = time.monotonic() - start
        self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(body[4:], block_of(0xAA))
        self.assertEqual(quick.read_frame()[2], END)
        self.assertLess(elapsed, 2.0)
        quick.close()

        # After the blocked peer disconnects, its slots return and a new
        # connection can read again.
        blocked.close()
        deadline = time.monotonic() + 5
        freed = False
        while time.monotonic() < deadline:
            probe = FrameClient(self.sock_path)
            try:
                response = probe.open(1, 0, 1, 'img')
                if response[2] == OPENED:
                    probe.credit(1, 1)
                    self.assertEqual(probe.read_frame()[2], DATA)
                    self.assertEqual(probe.read_frame()[2], END)
                    freed = True
                    probe.close()
                    break
            finally:
                probe.close()
            time.sleep(0.05)
        self.assertTrue(freed)

    def test_disconnect_releases_all_slots(self):
        client = FrameClient(self.sock_path)
        for number in (1, 2):
            self.assertEqual(client.open(number, 0, 1, 'img')[2], OPENED)
        self.assertEqual(self.server.active_total, 2)
        client.close()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and self.server.active_total:
            time.sleep(0.02)
        self.assertEqual(self.server.active_total, 0)
        # Both per-connection slots are available again.
        replacement = FrameClient(self.sock_path)
        for number in (1, 2):
            self.assertEqual(
                replacement.open(number, 0, 1, 'img')[2], OPENED)
        replacement.close()

    def test_corrupt_block_at_snapshot_time_ends_with_read_error(self):
        # Corrupt the payload behind block 0 before opening.  The block
        # was already bad when the read version was fixed, so reaching
        # it ends the request with read_error instead of corrupt bytes.
        digest = self._digest_of_block(0)
        self._overwrite_blob(digest, block_of(0x01))
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(1, 0, 2, 'img')[2], OPENED)
        client.credit(1, 2)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number, body),
                         (ERROR, 1, b'read_error'))
        # The terminal error released the slot; another OPEN still works.
        self.assertEqual(client.open(2, 1, 1, 'img')[2], OPENED)
        client.credit(2, 1)
        self.assertEqual(client.read_frame()[2], DATA)
        self.assertEqual(client.read_frame()[2], END)
        client.close()

    def test_corruption_appearing_during_delivery_ends_with_read_error(self):
        # Fix a healthy version, take block 0, then corrupt block 2
        # before it is delivered; the still-frozen mapping points at the
        # damaged payload and delivery must fail with read_error.
        client = FrameClient(self.sock_path)
        self.assertEqual(client.open(1, 0, 4, 'img')[2], OPENED)
        client.credit(1, 1)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(body[4:], block_of(0xAA))
        digest = self._digest_of_block(2)
        self._overwrite_blob(digest, block_of(0x02))
        client.credit(1, 3)
        # Block 1 is a healthy hole (zero); block 2 then fails.
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number), (DATA, 1))
        self.assertEqual(struct.unpack('>I', body[:4])[0], 1)
        _m, _v, ftype, number, body = client.read_frame()
        self.assertEqual((ftype, number, body),
                         (ERROR, 1, b'read_error'))
        client.close()

    def _digest_of_block(self, block):
        import sqlite3
        conn = sqlite3.connect(str(self.db))
        try:
            row = conn.execute(
                'SELECT digest FROM mapping WHERE block=?', (block,)).fetchone()
        finally:
            conn.close()
        return row[0]

    def _overwrite_blob(self, digest, replacement):
        import sqlite3
        conn = sqlite3.connect(str(self.db), timeout=5)
        try:
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('UPDATE blob SET data=? WHERE digest=?',
                         (replacement, digest))
            conn.commit()
        finally:
            conn.close()

    def test_ordinary_view_still_reads_old_version_after_commit(self):
        with self.store.view('img') as view:
            with self.store.edit('img') as editor:
                editor.write(0, block_of(0x55))
            # The long-lived view keeps its original snapshot.
            self.assertEqual(view.read(0, 1), block_of(0xAA))
        # A fresh read observes the committed new value.
        self.assertEqual(self.store.read('img', 0), block_of(0x55))


SERVER_DRIVER = '''
import sys
sys.path.insert(0, %r)
from disk_forks import ReadServer

db, socket_path = sys.argv[1], sys.argv[2]
ReadServer(db, socket_path).start()
print("READY", flush=True)
# Park until stdin closes (the harness terminates us after the run).
sys.stdin.read()
''' % str(PROJECT_DIR)


def vm_hwm_kib(pid):
    """Peak resident set size (VmHWM, KiB) of a live process on Linux."""
    with open(f'/proc/{pid}/status') as handle:
        for line in handle:
            if line.startswith('VmHWM:'):
                return int(line.split()[1])
    raise RuntimeError('VmHWM unavailable')


class ResourceBudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.sock_path = self.tmp / 'read.sock'
        self.geometry = MAX_BLOCKS
        self.store = ImageStore.initialize(self.db, self.geometry)
        self.store.create('big')
        # Populate every block with distinct incompressible content so
        # the budget is measured against real payload volume.
        with self.store.edit('big') as editor:
            for block in range(self.geometry):
                editor.write(block, distinct_block(block))
        truncate_wal(self.db)
        self.driver = self.tmp / 'server_driver.py'
        self.driver.write_text(SERVER_DRIVER)

    def test_four_maximum_reads_stay_within_rss_and_file_budgets(self):
        files_before = repo_bytes(self.db)
        clients = []
        proc = subprocess.Popen(
            [sys.executable, '-B', str(self.driver), str(self.db),
             str(self.sock_path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE)
        try:
            self.assertEqual(proc.stdout.readline().strip(), b'READY')
            wait_for_socket(self.sock_path)
            # Baseline service RSS once it is fully started but idle.
            baseline_rss = vm_hwm_kib(proc.pid)

            clients = [FrameClient(self.sock_path) for _ in range(4)]
            for index, client in enumerate(clients):
                response = client.open(index + 1, 0, MAX_BLOCKS, 'big')
                self.assertEqual(response[2], OPENED)
            # Each client credits its own request; all four maximum-range
            # reads run concurrently against the bounded buffers.
            for index, client in enumerate(clients):
                client.credit(index + 1, MAX_BLOCKS)

            received = [0] * 4
            deadline = time.monotonic() + 120
            active = set(range(4))
            while active and time.monotonic() < deadline:
                for index in list(active):
                    clients[index].sock.settimeout(2)
                    frame = clients[index].read_frame()
                    if frame[2] == DATA:
                        received[index] += 1
                    elif frame[2] == END:
                        active.discard(index)
            self.assertEqual(received, [MAX_BLOCKS] * 4)

            peak_rss = vm_hwm_kib(proc.pid)
            files_after = repo_bytes(self.db)
            # The service process may add at most 32 MiB of resident set.
            rss_growth_kib = peak_rss - baseline_rss
            self.assertLessEqual(rss_growth_kib, 32 * 1024,
                                 f'service RSS grew {rss_growth_kib} KiB '
                                 f'(baseline {baseline_rss}, peak {peak_rss})')
            # Repository + service temp files may grow at most 272 MiB of
            # logical size (the stream service writes no temp files at all).
            self.assertLessEqual(files_after - files_before, 272 * 2 ** 20)
        finally:
            for client in clients:
                client.close()
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()


class ServeReadsEntryPointTests(unittest.TestCase):
    def test_serve_reads_runs_until_sigterm_in_subprocess(self):
        tmp = Path(self.enterContext(TemporaryDirectory()))
        db = tmp / 'blocks.sqlite'
        sock_path = tmp / 'read.sock'
        store = ImageStore.initialize(db, 8)
        store.create('img')
        with store.edit('img') as editor:
            editor.write(0, block_of(0xAB))
        driver = tmp / 'driver.py'
        driver.write_text(
            'import sys\n'
            f'sys.path.insert(0, {str(PROJECT_DIR)!r})\n'
            'from disk_forks import serve_reads\n'
            f'serve_reads({str(db)!r}, {str(sock_path)!r})\n')
        proc = subprocess.Popen([sys.executable, '-B', str(driver)])
        try:
            wait_for_socket(sock_path)
            client = FrameClient(sock_path)
            self.assertEqual(client.open(1, 0, 1, 'img')[2], OPENED)
            client.credit(1, 1)
            _m, _v, ftype, number, body = client.read_frame()
            self.assertEqual((ftype, number), (DATA, 1))
            self.assertEqual(body[4:], block_of(0xAB))
            self.assertEqual(client.read_frame()[2], END)
            client.close()
        finally:
            proc.terminate()
            self.assertEqual(proc.wait(timeout=10), 0)
        # A clean shutdown removes the socket path.
        self.assertFalse(sock_path.exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)

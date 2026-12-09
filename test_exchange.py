"""Tests for cross-site exchange packs.

Covers ``ImageStore.pack_exchange`` / ``ImageStore.install_exchange`` and
the module-level ``disk_forks.read_exchange``: content dedup and piece
limits, the 16-get / 512 KiB per-call budget, missing / equal-length
miswritten / truncated pieces, per-block verification and copy fallback,
fault isolation between pieces and volumes, the paused-install concurrency
window (including a real subprocess edit), same-name race protection,
``incomplete volume`` failure and replenish-and-retry, plus all specified
``ImageError`` validation paths.
"""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import sqlite3
import struct
import subprocess
import sys
import threading
import unittest

import disk_forks
from disk_forks import (BLOCK_SIZE, EXCHANGE_CATALOG_MAX_BYTES,
                        EXCHANGE_HOLE, EXCHANGE_MAX_GEOMETRY,
                        EXCHANGE_MAX_PIECES, EXCHANGE_MAX_PIECE_BYTES,
                        ImageError, ImageStore, ZERO,
                        decode_exchange_catalog, encode_exchange_catalog,
                        read_exchange)

PROJECT_DIR = Path(disk_forks.__file__).parent


def incompressible(seed):
    """One high-entropy 4 KiB block: 128 distinct SHA-256 digests."""
    return b''.join(hashlib.sha256(struct.pack('>II', seed, i)).digest()
                    for i in range(128))


def block_bytes(seed):
    return incompressible(seed)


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


class Medium:
    """In-memory one-shot piece medium with a counting get."""

    def __init__(self, pieces=None):
        self.pieces = dict(pieces or {})
        self.put_calls = []
        self.get_calls = 0
        self.bytes_received = 0

    def put(self, part, data):
        if type(part) is not int or part < 0 or part in self.pieces:
            raise AssertionError(f'invalid put part {part!r}')
        if not isinstance(data, bytes) or not 1 <= len(data) <= \
                EXCHANGE_MAX_PIECE_BYTES:
            raise AssertionError(f'invalid put data length {len(data)!r}')
        self.pieces[part] = data
        self.put_calls.append(part)

    def get(self, part):
        self.get_calls += 1
        data = self.pieces.get(part)
        if data is not None:
            self.bytes_received += len(data)
        return data

    def restricted(self, allowed_parts):
        """Return a get backed by only a subset of this medium."""
        allowed = set(allowed_parts)
        counter = {'calls': 0, 'bytes': 0}

        def get(part):
            counter['calls'] += 1
            data = self.pieces.get(part) if part in allowed else None
            if data is not None:
                counter['bytes'] += len(data)
            return data

        get.counter = counter
        return get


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


class PackReadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.geometry = 64
        self.store = ImageStore.initialize(self.db, self.geometry)
        # Shared contents S0..S3 and two volume-unique contents.
        self.s = [block_bytes(10 + i) for i in range(4)]
        self.u0 = block_bytes(90)
        self.u1 = block_bytes(91)
        self.store.create('wA')
        with self.store.edit('wA') as editor:
            editor.write(0, self.s[0])
            editor.write(1, self.s[1])
            editor.write(2, self.s[0])      # same content, second position
            editor.write(10, self.u0)
        self.store.checkpoint('wA', 'volA')
        self.store.create('wB')
        with self.store.edit('wB') as editor:
            editor.write(0, self.s[0])      # identical shared content
            editor.write(3, self.s[2])
            editor.write(4, self.s[3])
            editor.write(11, self.u1)
        self.store.checkpoint('wB', 'volB')
        self.medium = Medium()
        self.catalog = self.store.pack_exchange(
            ['volA', 'volB'], self.medium.put)

    def test_catalog_and_piece_constraints(self):
        self.assertIsInstance(self.catalog, bytes)
        self.assertLessEqual(len(self.catalog), EXCHANGE_CATALOG_MAX_BYTES)
        cat = decode_exchange_catalog(self.catalog)
        self.assertEqual(cat.geometry, self.geometry)
        self.assertEqual(set(cat.volumes), {'volA', 'volB'})
        # Six distinct contents, all packed into one 24 KiB piece.
        self.assertEqual(len(self.medium.pieces), 1)
        part, data = next(iter(self.medium.pieces.items()))
        self.assertEqual(part, 0)
        self.assertEqual(len(data), 6 * BLOCK_SIZE)
        self.assertEqual(data, b''.join(
            [self.s[0], self.s[1], self.u0, self.s[2], self.s[3], self.u1]))
        self.assertEqual(self.medium.put_calls, [0])
        # Every catalog placement points at the packed blocks and digests.
        self.assertEqual(len(cat.contents), 6)
        for digest, placements in cat.contents:
            self.assertEqual(len(digest), 32)
            self.assertEqual(len(placements), 1)
            p, off = placements[0]
            self.assertEqual(cat.parts[p], len(self.medium.pieces[p]))

    def test_read_matches_source_and_respects_budget(self):
        cases = [
            ('volA', 0, 8,
             self.s[0] + self.s[1] + self.s[0] + ZERO * 5),
            ('volA', 8, 8, ZERO * 2 + self.u0 + ZERO * 5),
            ('volB', 0, 8,
             self.s[0] + ZERO * 2 + self.s[2] + self.s[3] + ZERO * 3),
            ('volB', 8, 8, ZERO * 3 + self.u1 + ZERO * 4),
        ]
        for name, start, count, expected in cases:
            counting = Medium(self.medium.pieces)
            result = read_exchange(
                self.catalog, counting.get, name, start, count)
            self.assertIsInstance(result, tuple)
            self.assertEqual(len(result), count)
            self.assertEqual(b''.join(
                ZERO if block is None else block for block in result),
                expected)
            # Cross-check against the source repository reader.
            source = self.store.read(name, start, count)
            self.assertEqual(b''.join(result), source)
            # The per-call fetch budget is honoured.
            self.assertLessEqual(counting.get_calls, 16)
            self.assertLessEqual(counting.bytes_received, 512 * 1024)

    def test_hole_only_range_issues_no_get(self):
        counting = Medium(self.medium.pieces)
        result = read_exchange(self.catalog, counting.get, 'volA', 20, 8)
        self.assertEqual(result, (ZERO,) * 8)
        self.assertEqual(counting.get_calls, 0)
        self.assertEqual(counting.bytes_received, 0)

    def test_validation_errors(self):
        good_get = Medium(self.medium.pieces).get
        bad_calls = [
            (self.catalog, good_get, 'ghost', 0, 1),
            (self.catalog, good_get, 'volA', -1, 1),
            (self.catalog, good_get, 'volA', 64, 1),
            (self.catalog, good_get, 'volA', 60, 5),
            (self.catalog, good_get, 'volA', 0, 0),
            (self.catalog, good_get, 'volA', 0, 9),
            (self.catalog, good_get, 'volA', 100, 1),
            (self.catalog, good_get, 123, 0, 1),
            (b'not a catalog', good_get, 'volA', 0, 1),
            (b'', good_get, 'volA', 0, 1),
            (None, good_get, 'volA', 0, 1),
            (self.catalog, None, 'volA', 0, 1),
        ]
        for args in bad_calls:
            with self.subTest(args=args[2:]):
                with self.assertRaises(ImageError):
                    read_exchange(*args)
        # The maximum legal count and the end boundary are accepted.
        result = read_exchange(self.catalog, good_get, 'volA', 56, 8)
        self.assertEqual(len(result), 8)

    def test_missing_and_corrupt_pieces_and_restore(self):
        # Ten distinct contents at blocks 0..9 of a 32-block volume give
        # two pieces: part 0 holds cids 0..7 (blocks 0..7), part 1 holds
        # cids 8..9 (blocks 8..9).
        db = self.tmp / 'two.sqlite'
        store = ImageStore.initialize(db, 32)
        contents = [block_bytes(200 + i) for i in range(10)]
        store.create('v')
        with store.edit('v') as editor:
            for i, data in enumerate(contents):
                editor.write(i, data)
        store.checkpoint('v', 'vol')
        medium = Medium()
        catalog = store.pack_exchange(['vol'], medium.put)
        self.assertEqual(len(medium.pieces), 2)
        p0, p1 = medium.pieces[0], medium.pieces[1]
        self.assertEqual(len(p0), 8 * BLOCK_SIZE)
        self.assertEqual(len(p1), 2 * BLOCK_SIZE)

        # Missing part 1: blocks 8..9 unverifiable, adjacent holes zero.
        restricted = medium.restricted([0])
        result = read_exchange(catalog, restricted, 'vol', 8, 8)
        self.assertEqual(result[:2], (None, None))
        self.assertEqual(result[2:], (ZERO,) * 6)
        self.assertEqual(restricted.counter['calls'], 1)

        # Missing part 0: the first eight positions all fail.
        restricted0 = medium.restricted([1])
        result = read_exchange(catalog, restricted0, 'vol', 0, 8)
        self.assertEqual(result, (None,) * 8)

        # Equal-length miswrite of part 0 isolates the boundary block 7
        # (inside part 0) from blocks 8..9 (part 1) and holes.
        faulty = Medium({0: b'\x5A' * len(p0), 1: p1})
        result = read_exchange(catalog, faulty.get, 'vol', 7, 8)
        self.assertIsNone(result[0])       # block 7 -> corrupt part 0
        self.assertEqual(result[1], contents[8])
        self.assertEqual(result[2], contents[9])
        self.assertEqual(result[3:], (ZERO,) * 5)
        # The whole corrupted piece fails its own region; a healthy
        # piece in the same call is still delivered.
        result = read_exchange(catalog, faulty.get, 'vol', 0, 8)
        self.assertEqual(result, (None,) * 8)
        result = read_exchange(catalog, faulty.get, 'vol', 8, 2)
        self.assertEqual(result, (contents[8], contents[9]))

        # Restore the original medium: exact original bytes return.
        healthy = Medium({0: p0, 1: p1})
        for start, count in ((0, 8), (7, 8), (8, 2)):
            result = read_exchange(catalog, healthy.get, 'vol', start, count)
            expected = store.read('vol', start, count)
            self.assertEqual(b''.join(result), expected)

        # Truncated part 1 to its first block: block 8 verifies, block 9
        # (whose slice is short) is None.
        truncated = Medium({0: p0, 1: p1[:BLOCK_SIZE]})
        result = read_exchange(catalog, truncated.get, 'vol', 8, 2)
        self.assertEqual(result[0], contents[8])
        self.assertIsNone(result[1])
        # Severe truncation loses every block in that part.
        truncated = Medium({0: p0, 1: p1[:100]})
        result = read_exchange(catalog, truncated.get, 'vol', 8, 2)
        self.assertEqual(result, (None, None))
        # Restore again.
        result = read_exchange(catalog, healthy.get, 'vol', 8, 2)
        self.assertEqual(result, (contents[8], contents[9]))

    def test_equal_length_miswrite_with_high_entropy_garbage(self):
        # The acceptance-style fault: same-length random-looking piece.
        db = self.tmp / 'garbage.sqlite'
        store = ImageStore.initialize(db, 16)
        data = block_bytes(4242)
        store.create('v')
        with store.edit('v') as editor:
            editor.write(0, data)
            editor.write(1, block_bytes(4243))
        store.checkpoint('v', 'vol')
        medium = Medium()
        catalog = store.pack_exchange(['vol'], medium.put)
        original = medium.pieces[0]
        bad = b''.join(
            hashlib.sha256(struct.pack('>II', 7, i)).digest()
            for i in range(len(original) // 32))
        bad = bad[:len(original)]
        self.assertEqual(len(bad), len(original))
        self.assertNotEqual(bad, original)
        faulty = Medium({0: bad})
        result = read_exchange(catalog, faulty.get, 'vol', 0, 2)
        self.assertEqual(result, (None, None))
        restored = Medium({0: original})
        result = read_exchange(catalog, restored.get, 'vol', 0, 2)
        self.assertEqual(result[0], data)

    def test_multiple_placements_all_tried(self):
        good = block_bytes(777)
        digest = hashlib.sha256(good).digest()
        catalog = encode_exchange_catalog(
            4, [('vol', [0, EXCHANGE_HOLE, EXCHANGE_HOLE, EXCHANGE_HOLE])],
            [(digest, ((0, 0), (1, 0)))],
            {0: BLOCK_SIZE, 1: BLOCK_SIZE})
        # First copy miswritten, second healthy.
        medium = Medium({0: b'\x00' * BLOCK_SIZE, 1: good})
        result = read_exchange(catalog, medium.get, 'vol', 0, 4)
        self.assertEqual(result, (good, ZERO, ZERO, ZERO))
        # Every available copy bad -> None.
        medium = Medium({0: b'\x01' * BLOCK_SIZE, 1: b'\x02' * BLOCK_SIZE})
        result = read_exchange(catalog, medium.get, 'vol', 0, 1)
        self.assertIsNone(result[0])
        # First part missing (get -> None), second copy still works.
        medium = Medium({1: good})
        result = read_exchange(catalog, medium.get, 'vol', 0, 1)
        self.assertEqual(result[0], good)

    def test_malformed_catalogs_raise_image_error(self):
        for raw in (b'', b'IMGXCHG0' + b'\x00' * 100,
                    self.catalog[:-1], self.catalog + b'x',
                    b'\x00' * 64):
            with self.assertRaises(ImageError):
                decode_exchange_catalog(raw)
            with self.assertRaises(ImageError):
                read_exchange(raw, Medium().get, 'volA', 0, 1)


class PackFailureTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.tmp / 'blocks.sqlite'
        self.store = ImageStore.initialize(self.db, 64)
        self.data = block_bytes(31)
        self.store.create('src')
        with self.store.edit('src') as editor:
            editor.write(0, self.data)
        self.store.checkpoint('src', 'sealed')

    def test_source_checksum_failure_sends_no_pieces(self):
        digest = digest_at(self.store, 'sealed', 0)
        overwrite_blob(self.db, digest, block_bytes(999))
        calls = []

        def put(part, data):
            calls.append(part)

        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.pack_exchange(['sealed'], put)
        self.assertEqual(calls, [])

    def test_missing_blob_row_aborts_before_medium(self):
        import sqlite3 as sq
        digest = digest_at(self.store, 'sealed', 0)
        conn = sq.connect(self.db, timeout=5)
        try:
            conn.execute('PRAGMA foreign_keys=OFF')
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('DELETE FROM blob WHERE digest=?', (digest,))
            conn.commit()
        finally:
            conn.close()
        calls = []
        with self.assertRaisesRegex(ImageError, 'block checksum'):
            self.store.pack_exchange(['sealed'],
                                     lambda p, d: calls.append(p))
        self.assertEqual(calls, [])

    def test_put_oserror_is_image_error_with_orphans(self):
        # Ten contents -> two pieces; reject the second delivery.
        db = self.tmp / 'many.sqlite'
        store = ImageStore.initialize(db, 32)
        contents = [block_bytes(300 + i) for i in range(10)]
        store.create('v')
        with store.edit('v') as editor:
            for i, data in enumerate(contents):
                editor.write(i, data)
        store.checkpoint('v', 'vol')
        accepted = {}

        def put(part, data):
            if part == 1:
                raise OSError('medium rejected')
            accepted[part] = data

        with self.assertRaisesRegex(ImageError, 'medium rejected'):
            store.pack_exchange(['vol'], put)
        # Part 0 was already accepted and is the caller's orphan.
        self.assertEqual(set(accepted), {0})
        self.assertEqual(len(accepted[0]), 8 * BLOCK_SIZE)

    def test_parameter_validation(self):
        medium = Medium()
        with self.assertRaises(ImageError):
            self.store.pack_exchange([], medium.put)
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['sealed'] * 5, medium.put)
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['sealed', 'sealed'], medium.put)
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['unknown'], medium.put)
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['src'], medium.put)  # writable
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['sealed'], None)
        with self.assertRaises(ImageError):
            self.store.pack_exchange('sealed', medium.put)  # a str is not names
        with self.assertRaises(ImageError):
            self.store.pack_exchange(['bad\x00name'], medium.put)
        # A tuple and a generator are accepted as name sequences.
        catalog = self.store.pack_exchange(('sealed',), medium.put)
        self.assertTrue(catalog)
        gen_catalog = self.store.pack_exchange(
            (name for name in ['sealed']), Medium().put)
        self.assertTrue(gen_catalog)
        # Geometry above the pack cap is rejected.
        big_db = self.tmp / 'big.sqlite'
        big = ImageStore.initialize(big_db, EXCHANGE_MAX_GEOMETRY + 1)
        with self.assertRaisesRegex(ImageError, 'geometry'):
            big.pack_exchange(['whatever'], Medium().put)
        # Piece and catalog caps are documented constants.
        self.assertLessEqual(EXCHANGE_MAX_PIECE_BYTES, 32768)
        self.assertLessEqual(EXCHANGE_MAX_PIECES, 8192)


class InstallTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory()))
        self.src_db = self.tmp / 'src.sqlite'
        self.dst_db = self.tmp / 'dst.sqlite'
        self.geometry = 64
        self.src = ImageStore.initialize(self.src_db, self.geometry)
        self.s = [block_bytes(50 + i) for i in range(3)]
        self.ua = block_bytes(200)
        self.ub = block_bytes(201)
        self.src.create('wA')
        with self.src.edit('wA') as editor:
            editor.write(0, self.s[0])
            editor.write(1, self.s[1])
            editor.write(8, self.ua)
        self.src.checkpoint('wA', 'volA')
        self.src.create('wB')
        with self.src.edit('wB') as editor:
            editor.write(0, self.s[0])
            editor.write(2, self.s[2])
            editor.write(9, self.ub)
        self.src.checkpoint('wB', 'volB')
        self.medium = Medium()
        self.catalog = self.src.pack_exchange(
            ['volA', 'volB'], self.medium.put)
        self.dst = ImageStore.initialize(self.dst_db, self.geometry)
        # An ordinary writable image used by the concurrency checks.
        self.dst.create('work')

    def _source_image_bytes(self, name):
        return b''.join(
            self.src.read(name, start, min(1024, self.geometry - start))
            for start in range(0, self.geometry, 1024))

    def test_install_happy_path_sealed_and_idempotent_name_conflict(self):
        result = self.dst.install_exchange(
            self.catalog, self.medium.get, 'volA', 'alpha')
        self.assertEqual(result, self.geometry)
        with closing(self.dst.connect()) as conn:
            row = conn.execute(
                'SELECT sealed FROM image WHERE name=?', ('alpha',)).fetchone()
        self.assertEqual(row[0], 1)
        self.assertEqual(self.dst.read('alpha', 0, self.geometry),
                         self._source_image_bytes('volA'))
        # Reading through a freshly opened store sees the committed image.
        fresh = ImageStore(self.dst_db)
        self.assertEqual(fresh.read('alpha', 8), self.ua)
        # Installing the same target name again is refused and keeps bytes.
        with self.assertRaisesRegex(ImageError, 'already exists'):
            self.dst.install_exchange(
                self.catalog, self.medium.get, 'volA', 'alpha')
        self.assertEqual(self.dst.read('alpha', 8), self.ua)
        # The other volume installs independently and shares blob rows.
        self.assertEqual(
            self.dst.install_exchange(
                self.catalog, self.medium.get, 'volB', 'beta'),
            self.geometry)
        self.assertEqual(self.dst.read('beta', 0, 3),
                         self.s[0] + ZERO + self.s[2])
        self.assertEqual(self.dst.read('beta', 9), self.ub)

    def test_geometry_mismatch_unknown_volume_bad_target(self):
        other = ImageStore.initialize(self.tmp / 'other.sqlite', 32)
        with self.assertRaisesRegex(ImageError, 'geometry'):
            other.install_exchange(
                self.catalog, self.medium.get, 'volA', 'alpha')
        with self.assertRaisesRegex(ImageError, 'unknown exchange volume'):
            self.dst.install_exchange(
                self.catalog, self.medium.get, 'ghost', 'alpha')
        with self.assertRaises(ImageError):
            self.dst.install_exchange(
                self.catalog, self.medium.get, 'volA', 'bad\x00name')
        with self.assertRaises(ImageError):
            self.dst.install_exchange(
                self.catalog, None, 'volA', 'alpha')
        with self.assertRaises(ImageError):
            self.dst.install_exchange(
                b'corrupt', self.medium.get, 'volA', 'alpha')

    def test_incomplete_volume_fails_and_retry_after_replenish(self):
        # One packed piece holds every content; hide it entirely.
        empty = Medium({})
        with self.assertRaisesRegex(ImageError, 'incomplete volume'):
            self.dst.install_exchange(
                self.catalog, empty.get, 'volA', 'missing')
        with self.assertRaises(ImageError):
            self.dst.read('missing', 0, 1)
        # A truncated piece also makes the volume incomplete.
        part = next(iter(self.medium.pieces))
        truncated = Medium({part: self.medium.pieces[part][:100]})
        with self.assertRaisesRegex(ImageError, 'incomplete volume'):
            self.dst.install_exchange(
                self.catalog, truncated.get, 'volA', 'missing')
        with self.assertRaises(ImageError):
            self.dst.read('missing', 0, 1)
        # Replenish the medium and retry the same target name.
        result = self.dst.install_exchange(
            self.catalog, self.medium.get, 'volA', 'missing')
        self.assertEqual(result, self.geometry)
        self.assertEqual(self.dst.read('missing', 0, self.geometry),
                         self._source_image_bytes('volA'))

    def test_other_volume_missing_pieces_do_not_block_install(self):
        # Layout: volA's eight unique blocks occupy part 0; volB-only
        # contents occupy part 1 (see the fixture below).
        db = self.tmp / 'split.sqlite'
        src = ImageStore.initialize(db, 32)
        a_contents = [block_bytes(600 + i) for i in range(8)]
        b_contents = [block_bytes(700), block_bytes(701)]
        src.create('wA')
        with src.edit('wA') as editor:
            for i, data in enumerate(a_contents):
                editor.write(i, data)
        src.checkpoint('wA', 'volA')
        src.create('wB')
        with src.edit('wB') as editor:
            editor.write(0, a_contents[0])     # shared with volA
            editor.write(10, b_contents[0])
            editor.write(11, b_contents[1])
        src.checkpoint('wB', 'volB')
        medium = Medium()
        catalog = src.pack_exchange(['volA', 'volB'], medium.put)
        self.assertEqual(set(medium.pieces), {0, 1})
        # Only volA's part is reachable.
        vol_a_only = medium.restricted([0])
        dst = ImageStore.initialize(self.tmp / 'split-dst.sqlite', 32)
        self.assertEqual(
            dst.install_exchange(catalog, vol_a_only, 'volA', 'a'), 32)
        self.assertEqual(dst.read('a', 0, 8), b''.join(a_contents))
        # volB needs part 1 as well -> incomplete.
        with self.assertRaisesRegex(ImageError, 'incomplete volume'):
            dst.install_exchange(catalog, vol_a_only, 'volB', 'b')
        # Complete medium installs volB.
        self.assertEqual(
            dst.install_exchange(catalog, medium.get, 'volB', 'b'), 32)
        self.assertEqual(dst.read('b', 10, 2),
                         b_contents[0] + b_contents[1])

    def _pausing_get(self, entered, release, medium):
        state = {'calls': 0}

        def get(part):
            state['calls'] += 1
            if state['calls'] == 1:
                entered.set()
                release.wait(15)
            return medium.get(part)

        return get, state

    def test_pause_allows_thread_edit_and_target_is_hidden(self):
        entered = threading.Event()
        release = threading.Event()
        box = {}
        get, _state = self._pausing_get(entered, release, self.medium)

        def install():
            try:
                box['result'] = self.dst.install_exchange(
                    self.catalog, get, 'volA', 'fresh')
            except Exception as exc:  # noqa: BLE001
                box['error'] = exc

        thread = threading.Thread(target=install)
        thread.start()
        try:
            self.assertTrue(entered.wait(15), 'install never reached get')
            # The target must not be readable before full verification and
            # commit, including from a freshly opened repository handle.
            fresh = ImageStore(self.dst_db)
            with self.assertRaises(ImageError):
                fresh.read('fresh', 0, 1)
            # Another ordinary edit commits while the install waits.
            marker = bytes([0x3C]) * BLOCK_SIZE
            with self.dst.edit('work') as editor:
                editor.write(7, marker)
            self.assertEqual(self.dst.read('work', 7), marker)
        finally:
            release.set()
            thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertNotIn('error', box, box.get('error'))
        self.assertEqual(box['result'], self.geometry)
        self.assertEqual(self.dst.read('fresh', 0, self.geometry),
                         self._source_image_bytes('volA'))
        # The concurrent edit survived the install.
        self.assertEqual(self.dst.read('work', 7),
                         bytes([0x3C]) * BLOCK_SIZE)

    def test_pause_allows_subprocess_edit(self):
        driver = self.tmp / 'edit_driver.py'
        driver.write_text(EDIT_DRIVER)
        entered = threading.Event()
        release = threading.Event()
        box = {}
        get, _state = self._pausing_get(entered, release, self.medium)

        def install():
            try:
                box['result'] = self.dst.install_exchange(
                    self.catalog, get, 'volA', 'subfresh')
            except Exception as exc:  # noqa: BLE001
                box['error'] = exc

        thread = threading.Thread(target=install)
        thread.start()
        try:
            self.assertTrue(entered.wait(15))
            proc = subprocess.run(
                [sys.executable, '-B', '-I', str(driver),
                 str(self.dst_db), 'work', '5', '90'],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn('EDITED', proc.stdout)
            self.assertEqual(self.dst.read('work', 5),
                             bytes([90]) * BLOCK_SIZE)
        finally:
            release.set()
            thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertNotIn('error', box, box.get('error'))
        self.assertEqual(box['result'], self.geometry)
        self.assertEqual(self.dst.read('subfresh', 8), self.ua)

    def test_same_name_race_preserves_the_other_image(self):
        entered = threading.Event()
        release = threading.Event()
        box = {}
        get, _state = self._pausing_get(entered, release, self.medium)

        def install():
            try:
                box['result'] = self.dst.install_exchange(
                    self.catalog, get, 'volA', 'race')
            except Exception as exc:  # noqa: BLE001
                box['error'] = exc

        thread = threading.Thread(target=install)
        thread.start()
        try:
            self.assertTrue(entered.wait(15))
            # Another process/actor claims the same target name first and
            # writes its own marker block.
            race_marker = bytes([0x7E]) * BLOCK_SIZE
            self.dst.create('race')
            with self.dst.edit('race') as editor:
                editor.write(2, race_marker)
        finally:
            release.set()
            thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(box.get('error'), ImageError)
        self.assertIn('already exists', str(box['error']))
        # The preempting image and its bytes are untouched.
        self.assertEqual(self.dst.read('race', 2),
                         bytes([0x7E]) * BLOCK_SIZE)
        self.assertEqual(self.dst.read('race', 0), ZERO)
        with closing(self.dst.connect()) as conn:
            sealed = conn.execute(
                'SELECT sealed FROM image WHERE name=?', ('race',)).fetchone()[0]
        self.assertEqual(sealed, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)

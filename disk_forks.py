"""Sparse repair images with immutable checkpoints and writable forks."""
from contextlib import closing, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import threading

BLOCK_SIZE = 4096
ZERO = bytes(BLOCK_SIZE)
MAX_READ = 1024
PLAN_NAME_MAX = 128
MAX_PLANS = 64
MAX_MERGE_BLOCKS = 128
MAX_COPY_BLOCKS = 65536
COPY_BATCH_BLOCKS = 64
MAX_COPY_JOBS = 8
COPY_SNAPSHOT_PREFIX = '\x00rawcopy:'
SCHEMA = '''
CREATE TABLE IF NOT EXISTS geometry (id INTEGER PRIMARY KEY CHECK(id=1), blocks INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS image (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, sealed INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS blob (digest BLOB PRIMARY KEY, data BLOB NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS mapping (
    image INTEGER NOT NULL REFERENCES image(id),
    block INTEGER NOT NULL,
    digest BLOB NOT NULL REFERENCES blob(digest),
    PRIMARY KEY (image, block)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS merge_plan (
    name TEXT PRIMARY KEY,
    base_name TEXT NOT NULL,
    left_name TEXT NOT NULL,
    right_name TEXT NOT NULL,
    base_id INTEGER NOT NULL,
    left_id INTEGER NOT NULL,
    right_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending', 'ready', 'applied')),
    change_count INTEGER NOT NULL,
    conflict_count INTEGER NOT NULL,
    target_name TEXT,
    choices_json TEXT,
    result_json TEXT
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS merge_block (
    plan TEXT NOT NULL REFERENCES merge_plan(name),
    block INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('auto', 'conflict')),
    base_digest BLOB REFERENCES blob(digest),
    left_digest BLOB REFERENCES blob(digest),
    right_digest BLOB REFERENCES blob(digest),
    resolve_digest BLOB REFERENCES blob(digest),
    PRIMARY KEY (plan, block)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS copy_job (
    job TEXT PRIMARY KEY,
    source_name TEXT NOT NULL,
    target_path TEXT NOT NULL,
    blocks INTEGER NOT NULL,
    snapshot_id INTEGER NOT NULL REFERENCES image(id),
    confirmed INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'active' CHECK(state IN ('active', 'done'))
) WITHOUT ROWID;
'''


class ImageError(ValueError):
    pass


def check_range(size, start, count):
    if (type(start) is not int or type(count) is not int or start < 0 or count < 1
            or start + count > size):
        raise ImageError('range outside image')


def validate_name(name):
    if type(name) is not str or not 1 <= len(name) <= 128 or '\x00' in name:
        raise ImageError('invalid image name')


def validate_plan_name(name):
    if type(name) is not str or not 1 <= len(name) <= PLAN_NAME_MAX or '\x00' in name:
        raise ImageError('invalid merge plan name')


# In-process exclusion for copy jobs.  Cross-process exclusion is provided by
# an advisory flock on the bound media file, which the kernel releases when a
# collector is killed with SIGKILL.
_COPY_LOCK_GUARD = threading.Lock()
_COPY_LOCKS = {}


def acquire_copy_thread_lock(key, job):
    with _COPY_LOCK_GUARD:
        lock = _COPY_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _COPY_LOCKS[key] = lock
    if not lock.acquire(blocking=False):
        raise ImageError(f'copy job {job!r} is busy: a collection call is already running')
    return lock


def pread_all(fd, offset, length):
    """Read exactly ``length`` bytes from ``fd`` at ``offset``."""
    parts = []
    remaining = length
    position = offset
    while remaining:
        chunk = os.pread(fd, remaining, position)
        if not chunk:
            break
        parts.append(chunk)
        position += len(chunk)
        remaining -= len(chunk)
    data = b''.join(parts)
    if len(data) != length:
        raise ImageError('target mismatch: short read from media')
    return data


def pwrite_all(fd, data, offset):
    """Write all of ``data`` to ``fd`` at ``offset``."""
    view = memoryview(data)
    position = offset
    while view:
        written = os.pwrite(fd, view, position)
        if written <= 0:
            raise OSError('short write to media')
        position += written
        view = view[written:]


def target_absolute_path(target):
    if not isinstance(target, (str, os.PathLike)):
        raise ImageError('target must be an existing file path')
    return os.path.abspath(os.fspath(target))


def canonical_choices(choices):
    return json.dumps({str(block): choices[block] for block in sorted(choices)},
                       sort_keys=True, separators=(',', ':'))


def validate_choices(choices, conflict_blocks):
    if type(choices) is not dict:
        raise ImageError('choices must be a dictionary keyed by block number')
    normalized = {}
    for block, value in choices.items():
        if type(block) is not int:
            raise ImageError('choice keys must be block numbers')
        if type(value) is not str or value not in ('left', 'right'):
            raise ImageError('choice values must be "left" or "right"')
        normalized[block] = value
    if set(normalized) != set(conflict_blocks):
        raise ImageError('choices must cover exactly all merge conflicts')
    return normalized


def image_id(conn, name):
    found = conn.execute('SELECT id, sealed FROM image WHERE name=?', (name,)).fetchone()
    if found is None:
        raise ImageError(f'unknown image: {name}')
    return found


def new_image(conn, name, sealed):
    if type(name) is not str or not 1 <= len(name) <= 128 or '\x00' in name:
        raise ImageError('invalid image name')
    try:
        return conn.execute('INSERT INTO image(name,sealed) VALUES (?,?)', (name, sealed)).lastrowid
    except sqlite3.IntegrityError as exc:
        raise ImageError(f'image already exists: {name}') from exc


class Reader:
    def __init__(self, conn, identifier, size):
        self.conn, self.identifier, self.size = conn, identifier, size

    def read(self, start, count):
        check_range(self.size, start, count)
        if count > MAX_READ:
            raise ImageError('read exceeds block limit')
        data = bytearray(count * BLOCK_SIZE)
        for block, contents in self.conn.execute('''
            SELECT block, data FROM mapping JOIN blob USING(digest)
            WHERE image=? AND block>=? AND block<?
            ''', (self.identifier, start, start + count)):
            offset = (block - start) * BLOCK_SIZE
            data[offset:offset + BLOCK_SIZE] = contents
        return bytes(data)


class Editor(Reader):
    def write(self, block, data):
        check_range(self.size, block, 1)
        if not isinstance(data, bytes) or len(data) != BLOCK_SIZE:
            raise ImageError('write requires exactly one block of bytes')
        if data == ZERO:
            self.discard(block, 1)
            return
        digest = hashlib.sha256(data).digest()
        inserted = self.conn.execute('INSERT OR IGNORE INTO blob VALUES (?,?)', (digest, data))
        if not inserted.rowcount:
            previous, = self.conn.execute('SELECT data FROM blob WHERE digest=?', (digest,)).fetchone()
            if previous != data:
                raise ImageError('block digest collision')
        self.conn.execute('''
            INSERT INTO mapping VALUES (?,?,?)
            ON CONFLICT(image,block) DO UPDATE SET digest=excluded.digest
            ''', (self.identifier, block, digest))

    def discard(self, start, count):
        check_range(self.size, start, count)
        self.conn.execute('DELETE FROM mapping WHERE image=? AND block>=? AND block<?',
                          (self.identifier, start, start + count))


class ImageStore:
    def __init__(self, path):
        self.path = Path(path).absolute()

    def connect(self, creating=False):
        mode = 'rwc' if creating else 'rw'
        conn = sqlite3.connect(f'{self.path.as_uri()}?mode={mode}', uri=True, timeout=5,
                               isolation_level=None)
        try:
            conn.execute('PRAGMA foreign_keys=ON')
            conn.execute('PRAGMA synchronous=FULL')
        except sqlite3.Error:
            conn.close()
            raise
        return conn

    @classmethod
    def initialize(cls, path, blocks):
        if type(blocks) is not int or not 1 <= blocks <= 2**31:
            raise ImageError('invalid image geometry')
        store = cls(path)
        with closing(store.connect(creating=True)) as conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise ImageError('SQLite WAL mode is unavailable')
            conn.executescript(SCHEMA)
            conn.execute('INSERT OR IGNORE INTO geometry VALUES (1,?)', (blocks,))
            if store.geometry(conn) != blocks:
                raise ImageError('geometry differs from initialized store')
        return store

    @staticmethod
    def geometry(conn):
        return conn.execute('SELECT blocks FROM geometry WHERE id=1').fetchone()[0]

    @contextmanager
    def transaction(self, write=False):
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield conn

    def create(self, name):
        with self.transaction(write=True) as conn:
            new_image(conn, name, False)

    def derive(self, source, name, *, sealed):
        with self.transaction(write=True) as conn:
            parent, is_sealed = image_id(conn, source)
            if not sealed and not is_sealed:
                raise ImageError('a writable fork requires a sealed source')
            child = new_image(conn, name, sealed)
            conn.execute('INSERT INTO mapping SELECT ?, block, digest FROM mapping WHERE image=?',
                         (child, parent))

    def checkpoint(self, source, name):
        self.derive(source, name, sealed=True)

    def fork(self, source, name):
        self.derive(source, name, sealed=False)

    @contextmanager
    def view(self, name):
        with self.transaction() as conn:
            identifier, _ = image_id(conn, name)
            yield Reader(conn, identifier, self.geometry(conn))

    @contextmanager
    def edit(self, name):
        with self.transaction(write=True) as conn:
            identifier, sealed = image_id(conn, name)
            if sealed:
                raise ImageError('checkpoint is read only')
            yield Editor(conn, identifier, self.geometry(conn))

    def read(self, name, start, count=1):
        with self.view(name) as view:
            return view.read(start, count)

    # ------------------------------------------------------------------
    # Raw media collection (copy_raw / read_raw / raw_progress)
    # ------------------------------------------------------------------

    @staticmethod
    def _frozen_batch(conn, snapshot_id, start, count):
        """Return ``count`` frozen blocks at ``start`` as one bytes object.

        Positions without a captured mapping are implicit zero blocks and are
        delivered as ``BLOCK_SIZE`` zero bytes.  Only one 64-block batch is
        materialised at a time so the RSS footprint stays bounded.
        """
        buffer = bytearray(count * BLOCK_SIZE)
        rows = conn.execute('''
            SELECT block, COALESCE(data, :zero)
            FROM mapping
            LEFT JOIN blob ON blob.digest = mapping.digest
            WHERE mapping.image = :snapshot
              AND mapping.block >= :start AND mapping.block < :end
            ORDER BY mapping.block
        ''', {'zero': ZERO, 'snapshot': snapshot_id,
              'start': start, 'end': start + count})
        for block, contents in rows:
            offset = (block - start) * BLOCK_SIZE
            buffer[offset:offset + BLOCK_SIZE] = contents
        return bytes(buffer)

    @staticmethod
    def _check_media_length(fd, expected_length):
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size != expected_length:
            raise ImageError(
                f'target mismatch: media length/type changed; '
                f'expected {expected_length} bytes')

    def _verify_confirmed(self, conn, fd, snapshot_id, size, confirmed):
        """Verify every confirmed block on the media against the freeze.

        Reads only: on any mismatch or length change an ImageError carrying
        ``target mismatch`` is raised and neither progress nor media is
        modified.
        """
        self._check_media_length(fd, size * BLOCK_SIZE)
        checked = 0
        while checked < confirmed:
            count = min(COPY_BATCH_BLOCKS, confirmed - checked)
            expected = self._frozen_batch(conn, snapshot_id, checked, count)
            actual = pread_all(fd, checked * BLOCK_SIZE, count * BLOCK_SIZE)
            if actual != expected:
                first = next(
                    (checked + index // BLOCK_SIZE
                     for index in range(0, len(expected), BLOCK_SIZE)
                     if actual[index:index + BLOCK_SIZE]
                     != expected[index:index + BLOCK_SIZE]),
                    checked)
                raise ImageError(
                    f'target mismatch: media block {first} does not match '
                    f'the frozen capture')
            checked += count

    def copy_raw(self, job, source, target, *, on_event=None):
        """Collect the frozen bytes of ``source`` onto the exclusive media file.

        The first call for ``job`` freezes the source's complete committed
        content in the repository (as a private snapshot image) before any
        byte of the target is touched, then emits ``('captured', 0)``.  The
        freeze and the job binding (job name, source name, absolute target
        path) are durable, so a later call after SIGKILL resumes from the same
        frozen version.

        Blocks are delivered in place in batches of 64 (the last batch may be
        short); implicit zero blocks overwrite the target's original bytes.
        For each batch the media is fsynced and ``('flushed', count)`` is
        emitted before the repository confirmation is committed, followed by
        ``('confirmed', count)``.  Retries verify every already confirmed
        region and the media length before writing and only rewrite blocks
        past the confirmed progress (a flushed-but-unconfirmed batch may be
        redelivered).  Returns the image block count on success.
        """
        validate_name(job)
        validate_name(source)
        if on_event is not None and not callable(on_event):
            raise ImageError('on_event must be callable')
        target_path = target_absolute_path(target)

        thread_lock = acquire_copy_thread_lock((str(self.path), job), job)
        target_fd = -1
        conn = None
        try:
            # Cross-process claim on the media itself; an flock is released by
            # the kernel when the collector process is killed.
            try:
                target_fd = os.open(target_path, os.O_RDWR)
            except FileNotFoundError as exc:
                raise ImageError(
                    f'target is not an existing file: {target_path}') from exc
            except OSError as exc:
                raise ImageError(
                    f'cannot open target {target_path!r}: {exc}') from exc
            try:
                fcntl.flock(target_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ImageError(
                    f'copy job {job!r} is busy: target {target_path!r} is '
                    f'held by another collection call') from exc

            # Phase 1: resolve or create the durable job and its freeze.  The
            # connection is closed before the captured callback so that this
            # process holds no SQLite snapshot that could block a WAL
            # checkpoint/truncate performed by another process meanwhile.
            conn = self.connect()
            try:
                self.ensure_schema(conn)
                size = self.geometry(conn)
                if type(size) is not int or not 1 <= size <= MAX_COPY_BLOCKS:
                    raise ImageError(
                        f'copy_raw supports between 1 and {MAX_COPY_BLOCKS} '
                        f'4 KiB blocks; repository geometry is {size}')
                source_id, _ = image_id(conn, source)

                conn.execute('BEGIN IMMEDIATE')
                try:
                    row = conn.execute('''
                        SELECT source_name, target_path, blocks,
                               snapshot_id, confirmed, state
                        FROM copy_job WHERE job=?
                    ''', (job,)).fetchone()
                    if row is None:
                        job_count = conn.execute(
                            'SELECT count(*) FROM copy_job').fetchone()[0]
                        if job_count >= MAX_COPY_JOBS:
                            raise ImageError(
                                f'at most {MAX_COPY_JOBS} copy jobs per '
                                f'repository')
                        if not stat.S_ISREG(os.fstat(target_fd).st_mode):
                            raise ImageError(
                                'target mismatch: target must be an existing '
                                'regular file')
                        expected_length = size * BLOCK_SIZE
                        if os.fstat(target_fd).st_size != expected_length:
                            raise ImageError(
                                f'target mismatch: target length '
                                f'{os.fstat(target_fd).st_size} != image '
                                f'length {expected_length}')

                        # Persist one point-in-time copy of the source mapping.
                        # Payload bytes are content-addressed blobs that are
                        # retained forever, so later source edits cannot change
                        # the freeze.
                        snapshot_name = COPY_SNAPSHOT_PREFIX + job
                        snapshot_id = conn.execute(
                            'INSERT INTO image(name, sealed) VALUES (?, 1)',
                            (snapshot_name,)).lastrowid
                        conn.execute('''
                            INSERT INTO mapping(image, block, digest)
                            SELECT ?, block, digest FROM mapping
                            WHERE image=?
                        ''', (snapshot_id, source_id))
                        conn.execute('''
                            INSERT INTO copy_job
                                (job, source_name, target_path, blocks,
                                 snapshot_id, confirmed, state)
                            VALUES (?, ?, ?, ?, ?, 0, 'active')
                        ''', (job, source, target_path, size, snapshot_id))
                        conn.execute('COMMIT')
                        is_new_job = True
                        confirmed = 0
                    else:
                        (bound_source, bound_target, job_blocks,
                         snapshot_id, confirmed, _state) = row
                        if bound_source != source or bound_target != target_path:
                            raise ImageError(
                                f'copy job {job!r} is bound to source '
                                f'{bound_source!r} and target '
                                f'{bound_target!r}; rebinding to '
                                f'{source!r}/{target_path!r} is not allowed')
                        if job_blocks != size:
                            raise ImageError(
                                f'copy job {job!r} geometry {job_blocks} '
                                f'differs from repository geometry {size}')
                        conn.execute('ROLLBACK')
                        is_new_job = False
                except Exception:
                    if conn.in_transaction:
                        conn.execute('ROLLBACK')
                    raise
            finally:
                conn.close()
                conn = None

            if is_new_job and on_event is not None:
                # Freeze is durable and no database transaction/connection is
                # held here: other processes may commit source edits and
                # truncate the WAL while this callback is paused.
                on_event('captured', 0)

            # Phase 2: verify the confirmed prefix, then stream batches to
            # the media.  A fresh autocommit connection keeps each progress
            # confirmation immediately visible to raw_progress() in another
            # process.
            conn = self.connect()
            try:
                conn.execute('PRAGMA cache_size=-512')
                self._verify_confirmed(
                    conn, target_fd, snapshot_id, size, confirmed)

                position = confirmed
                while position < size:
                    count = min(COPY_BATCH_BLOCKS, size - position)
                    frozen = self._frozen_batch(
                        conn, snapshot_id, position, count)
                    pwrite_all(target_fd, frozen, position * BLOCK_SIZE)
                    os.fsync(target_fd)
                    total = position + count

                    # Media is durable through ``total`` while the repository
                    # still confirms only the previous batch boundary.
                    if on_event is not None:
                        on_event('flushed', total)

                    conn.execute('''
                        UPDATE copy_job
                        SET confirmed=?, state=?
                        WHERE job=?
                    ''', (total, 'done' if total == size else 'active', job))

                    # The confirmation is committed (autocommit + FULL
                    # synchronous) before the confirmed event is emitted.
                    if on_event is not None:
                        on_event('confirmed', total)
                    position = total
                return size
            finally:
                conn.close()
                conn = None
        finally:
            if conn is not None:
                conn.close()
            if target_fd != -1:
                try:
                    fcntl.flock(target_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                os.close(target_fd)
            thread_lock.release()

    def raw_progress(self, job):
        """Return the number of blocks durably confirmed for ``job``.

        Safe to call from another process while a collection is paused in an
        event callback.  An unknown job raises ImageError.
        """
        validate_name(job)
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            row = conn.execute(
                'SELECT confirmed FROM copy_job WHERE job=?', (job,)).fetchone()
            if row is None:
                raise ImageError(f'unknown copy job: {job}')
            return row[0]
        finally:
            conn.close()

    def read_raw(self, job, start, count=1):
        """Read ``count`` blocks of a copy job from the actual media.

        Range and return format match :meth:`read`.  A range reaching past
        the confirmed progress raises ImageError containing ``unconfirmed``.
        Otherwise the media bytes are read back and compared with the frozen
        capture; a mismatch or changed media length raises ImageError
        containing ``target mismatch`` and only matching bytes are returned.
        """
        validate_name(job)
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            row = conn.execute('''
                SELECT target_path, blocks, snapshot_id, confirmed
                FROM copy_job WHERE job=?
            ''', (job,)).fetchone()
            if row is None:
                raise ImageError(f'unknown copy job: {job}')
            target_path, size, snapshot_id, confirmed = row

            check_range(size, start, count)
            if count > MAX_READ:
                raise ImageError('read exceeds block limit')
            if start + count > confirmed:
                raise ImageError(
                    f'read range blocks [{start}, {start + count}) crosses '
                    f'unconfirmed progress (confirmed={confirmed})')

            try:
                media_fd = os.open(target_path, os.O_RDONLY)
            except OSError as exc:
                raise ImageError(
                    f'target mismatch: cannot read media {target_path!r}: '
                    f'{exc}') from exc
            try:
                self._check_media_length(media_fd, size * BLOCK_SIZE)
                media = pread_all(
                    media_fd, start * BLOCK_SIZE, count * BLOCK_SIZE)
            finally:
                os.close(media_fd)

            expected = self._frozen_batch(conn, snapshot_id, start, count)
            if media != expected:
                raise ImageError(
                    f'target mismatch: media bytes at blocks '
                    f'[{start}, {start + count}) differ from the frozen '
                    f'capture')
            return media
        finally:
            conn.close()

    def ensure_schema(self, conn):
        """Create merge tables in a repository created by an older release."""
        conn.executescript(SCHEMA)

    @staticmethod
    def block_digests(conn, identifier):
        return dict(conn.execute(
            'SELECT block, digest FROM mapping WHERE image=?', (identifier,)))

    def prepare_merge(self, plan, base, left, right, *, on_event=None):
        """Capture one consistent snapshot of base/left/right as a review plan.

        The sampled block state is persisted before ``on_event('captured')`` is
        invoked, but the plan stays non-reviewable until the callback returns.
        Repeating the call with the same plan and input names reuses the plan;
        binding the name to different images raises ImageError.
        """
        validate_plan_name(plan)
        validate_name(base)
        validate_name(left)
        validate_name(right)
        if on_event is not None and not callable(on_event):
            raise ImageError('on_event must be callable')

        conn = self.connect()
        try:
            self.ensure_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            try:
                existing = conn.execute('''
                    SELECT state, base_name, left_name, right_name
                    FROM merge_plan WHERE name=?
                ''', (plan,)).fetchone()
                if existing is not None:
                    state, old_base, old_left, old_right = existing
                    if (old_base, old_left, old_right) != (base, left, right):
                        raise ImageError(f'plan {plan!r} is bound to different inputs')
                    # Same binding: the captured plan is reused verbatim.  A
                    # 'pending' row belongs to the in-flight preparation that
                    # owns its captured callback; do not alter its state here.
                    conn.execute('ROLLBACK')
                    return plan

                if conn.execute('SELECT count(*) FROM merge_plan').fetchone()[0] >= MAX_PLANS:
                    raise ImageError(f'at most {MAX_PLANS} merge plans per repository')

                base_id, base_sealed = image_id(conn, base)
                left_id, left_sealed = image_id(conn, left)
                right_id, right_sealed = image_id(conn, right)
                if not base_sealed:
                    raise ImageError('merge base must be a sealed image')
                if left_sealed or right_sealed:
                    raise ImageError('merge sources must be writable images')
                if left_id == right_id:
                    raise ImageError('left and right must be distinct images')

                base_map = self.block_digests(conn, base_id)
                left_map = self.block_digests(conn, left_id)
                right_map = self.block_digests(conn, right_id)

                changes = []
                for block in sorted(set(base_map) | set(left_map) | set(right_map)):
                    base_digest = base_map.get(block)
                    left_digest = left_map.get(block)
                    right_digest = right_map.get(block)
                    left_changed = left_digest != base_digest
                    right_changed = right_digest != base_digest
                    if not left_changed and not right_changed:
                        continue
                    if left_changed and right_changed:
                        if left_digest == right_digest:
                            # Both sides made the same change: one adopted block.
                            kind, resolve_digest = 'auto', left_digest
                        else:
                            kind, resolve_digest = 'conflict', None
                    elif left_changed:
                        kind, resolve_digest = 'auto', left_digest
                    else:
                        kind, resolve_digest = 'auto', right_digest
                    changes.append((block, kind, base_digest, left_digest,
                                    right_digest, resolve_digest))

                if len(changes) > MAX_MERGE_BLOCKS:
                    # Reject before inserting anything: no plan is left behind.
                    raise ImageError(
                        f'merge touches {len(changes)} block positions, '
                        f'limit is {MAX_MERGE_BLOCKS}')

                conflict_count = sum(1 for item in changes if item[1] == 'conflict')
                conn.execute('''
                    INSERT INTO merge_plan (
                        name, base_name, left_name, right_name,
                        base_id, left_id, right_id, state,
                        change_count, conflict_count)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                ''', (plan, base, left, right, base_id, left_id, right_id,
                      len(changes), conflict_count))
                conn.executemany('''
                    INSERT INTO merge_block (
                        plan, block, kind, base_digest, left_digest,
                        right_digest, resolve_digest)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                ''', [(plan, block, kind, bd, ld, rd, resolved)
                      for block, kind, bd, ld, rd, resolved in changes])
                conn.execute('COMMIT')
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

        # The capture is durable and no transaction/lock is held while the
        # callback runs, so other processes may commit source edits meanwhile.
        if on_event is not None:
            on_event('captured')

        with self.transaction(write=True) as ready_conn:
            ready_conn.execute(
                "UPDATE merge_plan SET state='ready' "
                "WHERE name=? AND state='pending'", (plan,))
        return plan

    def _load_plan_for_review(self, conn, plan):
        row = conn.execute('''
            SELECT name, state FROM merge_plan WHERE name=?
        ''', (plan,)).fetchone()
        if row is None:
            raise ImageError(f'unknown merge plan: {plan}')
        return row

    def merge_conflicts(self, plan):
        """Return sorted ``(block, original, left, right)`` conflict tuples.

        The three byte strings are always full 4 KiB blocks; an absent mapping
        is reported as the implicit zero block.
        """
        validate_plan_name(plan)
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            _, state = self._load_plan_for_review(conn, plan)
            if state == 'pending':
                raise ImageError('merge plan capture has not finished')
            rows = conn.execute('''
                SELECT mb.block,
                       COALESCE(b0.data, :zero),
                       COALESCE(bl.data, :zero),
                       COALESCE(br.data, :zero)
                FROM merge_block AS mb
                LEFT JOIN blob AS b0 ON b0.digest = mb.base_digest
                LEFT JOIN blob AS bl ON bl.digest = mb.left_digest
                LEFT JOIN blob AS br ON br.digest = mb.right_digest
                WHERE mb.plan = :plan AND mb.kind = 'conflict'
                ORDER BY mb.block
            ''', {'zero': ZERO, 'plan': plan}).fetchall()
        finally:
            conn.close()
        return tuple((block, original, left, right)
                     for block, original, left, right in rows)

    def apply_merge(self, plan, target, choices, *, on_event=None):
        """Install the resolved merge onto ``target``.

        Every planned change block must still hold the original base block or
        the chosen content; otherwise the call returns
        ``("stale", sorted drifted blocks)`` and writes nothing.  A successful
        application is bound to target/choices and its result is replayed on
        identical retries.
        """
        validate_plan_name(plan)
        validate_name(target)
        if on_event is not None and not callable(on_event):
            raise ImageError('on_event must be callable')

        conn = self.connect()
        try:
            self.ensure_schema(conn)
            plan_row = conn.execute('''
                SELECT base_id, left_id, right_id, state,
                       target_name, choices_json, result_json
                FROM merge_plan WHERE name=?
            ''', (plan,)).fetchone()
            if plan_row is None:
                raise ImageError(f'unknown merge plan: {plan}')
            (base_id, left_id, right_id, state, bound_target,
             bound_choices, result_json) = plan_row

            target_id, target_sealed = image_id(conn, target)
            if target_sealed:
                raise ImageError('apply target must be a writable image')
            if target_id == left_id or target_id == right_id:
                raise ImageError('apply target must differ from both sources')

            conflict_blocks = [row[0] for row in conn.execute(
                "SELECT block FROM merge_block WHERE plan=? AND kind='conflict' "
                'ORDER BY block', (plan,)).fetchall()]
            normalized = validate_choices(choices, conflict_blocks)
            choices_text = canonical_choices(normalized)

            if state == 'applied':
                if bound_target != target or bound_choices != choices_text:
                    raise ImageError(
                        'merge plan was already applied with different target or choices')
                return tuple(json.loads(result_json))
            if state == 'pending':
                raise ImageError('merge plan capture has not finished')

            conn.execute('BEGIN IMMEDIATE')
            try:
                current = conn.execute('''
                    SELECT state, target_name, choices_json, result_json
                    FROM merge_plan WHERE name=?
                ''', (plan,)).fetchone()
                if current[0] == 'applied':
                    # A concurrent retry committed first: replay its binding.
                    if current[1] != target or current[2] != choices_text:
                        raise ImageError(
                            'merge plan was already applied with different target or choices')
                    conn.execute('ROLLBACK')
                    return tuple(json.loads(current[3]))
                if current[0] != 'ready':
                    raise ImageError('merge plan capture has not finished')

                plan_blocks = conn.execute('''
                    SELECT block, kind, base_digest, left_digest,
                           right_digest, resolve_digest
                    FROM merge_block WHERE plan=? ORDER BY block
                ''', (plan,)).fetchall()
                target_map = self.block_digests(conn, target_id)

                drifted = []
                staged = []
                for block, kind, base_digest, left_digest, right_digest, resolved in plan_blocks:
                    if kind == 'conflict':
                        chosen_digest = left_digest if normalized[block] == 'left' else right_digest
                    else:
                        chosen_digest = resolved
                    target_digest = target_map.get(block)
                    if target_digest != base_digest and target_digest != chosen_digest:
                        drifted.append(block)
                    staged.append((block, chosen_digest, target_digest))

                if drifted:
                    # Validation failure: nothing is written and the plan stays
                    # ready so the caller can adjust choices or target state.
                    conn.execute('ROLLBACK')
                    return ('stale', tuple(sorted(drifted)))

                changed_blocks = 0
                for block, chosen_digest, target_digest in staged:
                    if target_digest != chosen_digest:
                        changed_blocks += 1
                    if chosen_digest is None:
                        conn.execute(
                            'DELETE FROM mapping WHERE image=? AND block=?',
                            (target_id, block))
                    else:
                        conn.execute('''
                            INSERT INTO mapping (image, block, digest)
                            VALUES (?, ?, ?)
                            ON CONFLICT(image, block) DO UPDATE SET
                                digest = excluded.digest
                        ''', (target_id, block, chosen_digest))

                result = ['applied', changed_blocks]
                conn.execute('''
                    UPDATE merge_plan
                    SET state='applied', target_name=?, choices_json=?, result_json=?
                    WHERE name=?
                ''', (target, choices_text, json.dumps(result), plan))

                # Writes are staged but the transaction is not committed yet:
                # new readers still observe the complete old target.
                if on_event is not None:
                    on_event('before_commit')
                conn.execute('COMMIT')
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

        # The commit (and the apply binding) is durable; new readers see the
        # complete result before this callback returns.
        if on_event is not None:
            on_event('committed')
        return ('applied', changed_blocks)

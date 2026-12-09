"""Sparse repair images with immutable checkpoints and writable forks."""
from contextlib import closing, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import queue
import selectors
import signal
import socket
import sqlite3
import stat
import struct
import tempfile
import threading
import traceback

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
# Integrity protection (protect / scrub).
MAX_PROTECTED_IMAGES = 4
MAX_PROTECT_BLOCKS = 65536
MAX_PROTECT_CONTENTS = 4096
GUARD_DIR_SUFFIX = '.guard'
GUARD_LOCK_NAME = 'lock'
GUARD_MAGIC = b'IMGSTORE-GUARD-1'
GUARD_HEADER = struct.Struct('>16sQHIII')
assert len(GUARD_MAGIC) == 16
DIGEST_SIZE = 32

# ----------------------------------------------------------------------
# Unix stream read service (serve_reads): frame protocol constants.
#
# Frame header (12 bytes, integers unsigned big endian):
#   b'IF', version 1, frame type, request number, body length.
# Requests: OPEN=1, CREDIT=2, CANCEL=3.  Responses: OPENED=129, DATA=130,
# END=131, CANCEL_ACK=132, ERROR=255.
# ----------------------------------------------------------------------
STREAM_MAGIC = b'IF'
STREAM_VERSION = 1
FRAME_OPEN = 1
FRAME_CREDIT = 2
FRAME_CANCEL = 3
RESP_OPENED = 129
RESP_DATA = 130
RESP_END = 131
RESP_CANCEL_ACK = 132
RESP_ERROR = 255
FRAME_HEADER = struct.Struct('>2sBBII')
DATA_HEADER = struct.Struct('>I')
OPEN_BODY_HEADER = struct.Struct('>II')
CREDIT_BODY = struct.Struct('>I')
STREAM_MAX_BODY = 520
STREAM_MAX_BLOCKS = 16384
STREAM_MAX_ACTIVE_PER_CONN = 2
STREAM_MAX_ACTIVE_TOTAL = 4
# ASCII error words carried in ERROR frames.
ERR_BAD_REQUEST = b'bad_request'
ERR_BUSY = b'busy'
ERR_READ = b'read_error'
# Bounding buffers: a blocked reader can never pin more than this much
# pending output on its own connection, and pump batches stay small so a
# slow peer cannot stall the event loop or the other connections.
CONN_OUTBOX_SOFT_LIMIT = 256 * 1024
PUMP_FRAME_BUDGET_PER_PASS = 256
# Worker SQLite connections keep a tiny 128 KiB page cache each.  Larger
# caches let four concurrent full-range walks pin tens of MiB of pages;
# block lookups are primary-key point queries so a small cache performs
# identically for this workload and keeps the service inside its RSS
# budget.
STREAM_DB_CACHE_KIB = -128

# ----------------------------------------------------------------------
# Incremental replica handoff (start_replica / replica_batch /
# replica_read / finish_replica / receive_replica / promote_replica).
#
# The primary station opens a writable branch off an already sealed base
# image.  Its successful edits are numbered batches starting at 1; a batch
# is emitted only by a commit that actually changed final block bytes.
# The secondary station stores each received batch (possibly out of order)
# and can serve/read the contiguous prefix it holds; promotion makes the
# target image an ordinary writable image in one transaction.
# ----------------------------------------------------------------------
REPLICA_MAX_BLOCKS = 65536
REPLICA_MAX_BATCHES = 128
REPLICA_MAX_BATCH_BLOCKS = 8
REPLICA_BATCH_MAX_BYTES = 40 * 1024
REPLICA_RECEIPT_MAX_BYTES = 8 * 1024
REPLICA_MAGIC = b'IMGREPL'
REPLICA_BATCH_FORMAT_VERSION = 1
REPLICA_RECEIPT_FORMAT_VERSION = 1
assert len(REPLICA_MAGIC) == 7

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
CREATE TABLE IF NOT EXISTS replica_primary (
    stream TEXT PRIMARY KEY,
    base_name TEXT NOT NULL,
    base_id INTEGER NOT NULL,
    base_fingerprint BLOB NOT NULL,
    image_name TEXT NOT NULL,
    image_id INTEGER NOT NULL,
    geometry INTEGER NOT NULL,
    next_seq INTEGER NOT NULL DEFAULT 1,
    closed INTEGER NOT NULL DEFAULT 0,
    receipt BLOB
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS replica_batch (
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    payload BLOB NOT NULL,
    digest BLOB NOT NULL,
    PRIMARY KEY (stream, seq)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS replica_secondary (
    stream TEXT PRIMARY KEY,
    base_name TEXT NOT NULL,
    base_fingerprint BLOB NOT NULL,
    base_id INTEGER NOT NULL,
    image_name TEXT NOT NULL,
    image_id INTEGER NOT NULL,
    geometry INTEGER NOT NULL,
    promoted_seq INTEGER,
    promoted_digest BLOB
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS replica_received (
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    payload BLOB NOT NULL,
    digest BLOB NOT NULL,
    PRIMARY KEY (stream, seq)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS image_layer (
    image INTEGER PRIMARY KEY REFERENCES image(id),
    base INTEGER NOT NULL REFERENCES image(id),
    stream TEXT
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS image_layer_delta (
    image INTEGER NOT NULL REFERENCES image(id),
    block INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (image, block)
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
    found = conn.execute('''
        SELECT id, sealed FROM image
        WHERE name=? AND id NOT IN
            (SELECT image_id FROM replica_secondary
             WHERE promoted_seq IS NULL)
    ''', (name,)).fetchone()
    if found is None:
        raise ImageError(f'unknown image: {name}')
    return found


# ----------------------------------------------------------------------
# GF(256) Reed-Solomon coding: two parity blocks rebuild any <=2 lost or
# overwritten content blocks.  Field polynomial 0x11d (x^8+x^4+x^3+x^2+1),
# primitive element 2.
# ----------------------------------------------------------------------
def _build_gf_tables():
    exp = [0] * 512
    log = [0] * 256
    value = 1
    for index in range(255):
        exp[index] = value
        log[value] = index
        value <<= 1
        if value & 0x100:
            value ^= 0x11d
    for index in range(255, 512):
        exp[index] = exp[index - 255]
    return exp, log


_GF_EXP, _GF_LOG = _build_gf_tables()
# _MUL_TABLE[a][b] = a*b; one 64 KiB table, pure-Python block coding then
# works through byte translation instead of per-byte Python arithmetic.
_MUL_TABLE = tuple(
    bytes(0 if a == 0 or b == 0 else _GF_EXP[_GF_LOG[a] + _GF_LOG[b]]
          for b in range(256))
    for a in range(256)
)


def gf_pow2(power):
    """Return the field element 2 ** ``power`` (power taken modulo 255)."""
    return _GF_EXP[power % 255]


def gf_inverse(value):
    if value == 0:
        raise ImageError('block checksum: protection coding failure')
    return _GF_EXP[255 - _GF_LOG[value]]


def gf_scale_block(coefficient, block):
    if coefficient == 1:
        return block
    return block.translate(_MUL_TABLE[coefficient])


def gf_xor(target, other):
    return bytes(a ^ b for a, b in zip(target, other))


def digest_of(data):
    return hashlib.sha256(data).digest()


def verify_payload(digest, data):
    """Raise ImageError when payload bytes no longer match their identity."""
    if data is None or digest_of(data) != digest:
        raise ImageError('block checksum mismatch: stored payload is corrupt')


def block_checksum_error():
    return ImageError('block checksum mismatch: stored payload is corrupt')


# ----------------------------------------------------------------------
# Replica handoff support: base fingerprint and batch/receipt codecs.
#
# A replica batch is a self-describing bytes object (at most 40 KiB):
#   magic 7s b'IMGREPL', version B, seq I (1..128), block_count B (1..8),
#   stream_len B, stream UTF-8, image_len B, image UTF-8, geometry I,
#   base_fingerprint 32s,
#   then per changed block: block I (ascending), kind B (0 zero / 1 data),
#   and for kind 1 a 32-byte content digest plus the 4096-byte block payload.
# A receipt binds a stream, its source image and its complete batch
# sequence (last sequence, last batch digest, base fingerprint, geometry):
#   magic 7s, version B, stream_len B, stream, image_len B, image,
#   geometry I, base_fingerprint 32s, final_seq I, final_digest 32s.
# ----------------------------------------------------------------------
_REPLICA_U8 = struct.Struct('>B')
_REPLICA_U32 = struct.Struct('>I')


def replica_base_fingerprint(conn, base_id, geometry):
    """Return a stable identity for the sealed base's current mappings."""
    rows = conn.execute(
        'SELECT block, digest FROM mapping WHERE image=? ORDER BY block',
        (base_id,)).fetchall()
    digest = hashlib.sha256()
    digest.update(REPLICA_MAGIC)
    digest.update(_REPLICA_U32.pack(geometry))
    for block, content in rows:
        digest.update(_REPLICA_U32.pack(block))
        digest.update(content)
    return digest.digest()


def _encode_replica_batch(stream, image_name, geometry, base_fingerprint,
                          seq, changes):
    if len(changes) > REPLICA_MAX_BATCH_BLOCKS:
        raise ImageError(
            f'replica batch changes {len(changes)} blocks, limit is '
            f'{REPLICA_MAX_BATCH_BLOCKS}')
    out = bytearray()
    out += REPLICA_MAGIC
    out += _REPLICA_U8.pack(REPLICA_BATCH_FORMAT_VERSION)
    out += _REPLICA_U32.pack(seq)
    out += _REPLICA_U8.pack(len(changes))
    name_bytes = stream.encode('utf-8')
    if len(name_bytes) > 255:
        raise ImageError('replica stream name is too long to encode')
    out += _REPLICA_U8.pack(len(name_bytes))
    out += name_bytes
    image_bytes = image_name.encode('utf-8')
    if len(image_bytes) > 255:
        raise ImageError('replica image name is too long to encode')
    out += _REPLICA_U8.pack(len(image_bytes))
    out += image_bytes
    out += _REPLICA_U32.pack(geometry)
    out += base_fingerprint
    for block, digest, data in changes:
        out += _REPLICA_U32.pack(block)
        if digest is None:
            out += _REPLICA_U8.pack(0)
        else:
            out += _REPLICA_U8.pack(1)
            out += digest
            out += data
    if len(out) > REPLICA_BATCH_MAX_BYTES:
        raise ImageError(
            f'replica batch exceeds {REPLICA_BATCH_MAX_BYTES} bytes')
    return bytes(out)


def _decode_replica_batch(payload):
    """Parse a batch into (stream, image, geometry, fingerprint, seq, changes).

    ``changes`` is a list of ``(block, digest | None, data | None)`` in
    ascending block order.  Any structural problem raises ImageError.
    """
    if not isinstance(payload, bytes) or len(payload) > REPLICA_BATCH_MAX_BYTES:
        raise ImageError('invalid replica batch')
    if len(payload) < len(REPLICA_MAGIC) + 6:
        raise ImageError('invalid replica batch')
    if payload[:len(REPLICA_MAGIC)] != REPLICA_MAGIC:
        raise ImageError('invalid replica batch')
    cursor = len(REPLICA_MAGIC)
    try:
        version = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
        cursor += 1
        if version != REPLICA_BATCH_FORMAT_VERSION:
            raise ImageError('invalid replica batch version')
        seq = _REPLICA_U32.unpack(payload[cursor:cursor + 4])[0]
        cursor += 4
        if not 1 <= seq <= REPLICA_MAX_BATCHES:
            raise ImageError('invalid replica batch sequence')
        count = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
        cursor += 1
        if not 1 <= count <= REPLICA_MAX_BATCH_BLOCKS:
            raise ImageError('invalid replica batch')
        stream_len = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
        cursor += 1
        if cursor + stream_len > len(payload):
            raise ImageError('invalid replica batch')
        stream = payload[cursor:cursor + stream_len].decode('utf-8')
        cursor += stream_len
        if not 1 <= len(stream) <= 128 or '\x00' in stream:
            raise ImageError('invalid replica batch')
        image_len = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
        cursor += 1
        if cursor + image_len > len(payload):
            raise ImageError('invalid replica batch')
        image = payload[cursor:cursor + image_len].decode('utf-8')
        cursor += image_len
        if not 1 <= len(image) <= 128 or '\x00' in image:
            raise ImageError('invalid replica batch')
        if cursor + 4 + DIGEST_SIZE > len(payload):
            raise ImageError('invalid replica batch')
        geometry = _REPLICA_U32.unpack(payload[cursor:cursor + 4])[0]
        cursor += 4
        if not 1 <= geometry <= REPLICA_MAX_BLOCKS:
            raise ImageError('invalid replica batch geometry')
        fingerprint = payload[cursor:cursor + DIGEST_SIZE]
        cursor += DIGEST_SIZE
        changes = []
        previous = -1
        for _ in range(count):
            if cursor + 5 > len(payload):
                raise ImageError('invalid replica batch')
            block = _REPLICA_U32.unpack(payload[cursor:cursor + 4])[0]
            cursor += 4
            kind = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
            cursor += 1
            if not 0 <= block < geometry or block <= previous:
                raise ImageError('invalid replica batch')
            previous = block
            if kind == 0:
                changes.append((block, None, None))
            elif kind == 1:
                chunk = payload[cursor:cursor + DIGEST_SIZE + BLOCK_SIZE]
                if len(chunk) != DIGEST_SIZE + BLOCK_SIZE:
                    raise ImageError('invalid replica batch')
                content = chunk[:DIGEST_SIZE]
                data = chunk[DIGEST_SIZE:]
                if digest_of(data) != content or data == ZERO:
                    raise ImageError('invalid replica batch content')
                cursor += DIGEST_SIZE + BLOCK_SIZE
                changes.append((block, content, data))
            else:
                raise ImageError('invalid replica batch')
        if cursor != len(payload):
            raise ImageError('invalid replica batch')
    except (struct.error, IndexError, UnicodeDecodeError) as exc:
        raise ImageError('invalid replica batch') from exc
    return stream, image, geometry, fingerprint, seq, changes


def _encode_replica_receipt(stream, image_name, geometry, base_fingerprint,
                            final_seq, final_digest):
    out = bytearray()
    out += REPLICA_MAGIC
    out += _REPLICA_U8.pack(REPLICA_RECEIPT_FORMAT_VERSION)
    name_bytes = stream.encode('utf-8')
    out += _REPLICA_U8.pack(len(name_bytes))
    out += name_bytes
    image_bytes = image_name.encode('utf-8')
    out += _REPLICA_U8.pack(len(image_bytes))
    out += image_bytes
    out += _REPLICA_U32.pack(geometry)
    out += base_fingerprint
    out += _REPLICA_U32.pack(final_seq)
    out += final_digest
    return bytes(out)


def _decode_replica_receipt(payload):
    if not isinstance(payload, bytes) or len(payload) > REPLICA_RECEIPT_MAX_BYTES:
        raise ImageError('invalid replica receipt')
    if len(payload) < len(REPLICA_MAGIC) + 2:
        raise ImageError('invalid replica receipt')
    if payload[:len(REPLICA_MAGIC)] != REPLICA_MAGIC:
        raise ImageError('invalid replica receipt')
    cursor = len(REPLICA_MAGIC)
    version = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
    cursor += 1
    if version != REPLICA_RECEIPT_FORMAT_VERSION:
        raise ImageError('invalid replica receipt')
    stream_len = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
    cursor += 1
    if cursor + stream_len > len(payload):
        raise ImageError('invalid replica receipt')
    stream_bytes = payload[cursor:cursor + stream_len]
    cursor += stream_len
    try:
        stream = stream_bytes.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ImageError('invalid replica receipt') from exc
    if not 1 <= len(stream) <= 128:
        raise ImageError('invalid replica receipt')
    if cursor + 1 > len(payload):
        raise ImageError('invalid replica receipt')
    image_len = _REPLICA_U8.unpack(payload[cursor:cursor + 1])[0]
    cursor += 1
    if cursor + image_len > len(payload):
        raise ImageError('invalid replica receipt')
    image_bytes = payload[cursor:cursor + image_len]
    cursor += image_len
    try:
        image = image_bytes.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise ImageError('invalid replica receipt') from exc
    if not 1 <= len(image) <= 128:
        raise ImageError('invalid replica receipt')
    if cursor + 4 + DIGEST_SIZE + 4 + DIGEST_SIZE > len(payload):
        raise ImageError('invalid replica receipt')
    geometry = _REPLICA_U32.unpack(payload[cursor:cursor + 4])[0]
    cursor += 4
    fingerprint = payload[cursor:cursor + DIGEST_SIZE]
    cursor += DIGEST_SIZE
    final_seq = _REPLICA_U32.unpack(payload[cursor:cursor + 4])[0]
    cursor += 4
    final_digest = payload[cursor:cursor + DIGEST_SIZE]
    cursor += DIGEST_SIZE
    if (cursor != len(payload) or not 1 <= geometry <= REPLICA_MAX_BLOCKS
            or not 0 <= final_seq <= REPLICA_MAX_BATCHES
            or len(fingerprint) != DIGEST_SIZE
            or len(final_digest) != DIGEST_SIZE):
        raise ImageError('invalid replica receipt')
    return (stream, image, geometry, fingerprint, final_seq, final_digest)


def _replica_layer_base(conn, image):
    row = conn.execute(
        'SELECT base FROM image_layer WHERE image=?', (image,)).fetchone()
    if row is None:
        raise ImageError('image is not a layered replica image')
    return row[0]


def _replica_apply_to_layer(conn, image, changes):
    """Apply one decoded batch to a layered image's delta."""
    for block, digest, data in changes:
        if digest is None:
            conn.execute(
                'INSERT INTO image_layer_delta(image, block, digest) '
                'VALUES (?,?,NULL) ON CONFLICT(image, block) DO UPDATE SET '
                'digest=NULL', (image, block))
        else:
            conn.execute(
                'INSERT OR IGNORE INTO blob(digest, data) VALUES (?,?)',
                (digest, data))
            conn.execute(
                'INSERT INTO image_layer_delta(image, block, digest) '
                'VALUES (?,?,?) ON CONFLICT(image, block) DO UPDATE SET '
                'digest=excluded.digest', (image, block, digest))


def new_image(conn, name, sealed):
    if type(name) is not str or not 1 <= len(name) <= 128 or '\x00' in name:
        raise ImageError('invalid image name')
    occupied = conn.execute(
        'SELECT 1 FROM image WHERE name=? AND id NOT IN '
        '(SELECT image_id FROM replica_secondary WHERE promoted_seq IS NULL)',
        (name,)).fetchone()
    if occupied is not None:
        raise ImageError(f'image already exists: {name}')
    try:
        return conn.execute('INSERT INTO image(name,sealed) VALUES (?,?)', (name, sealed)).lastrowid
    except sqlite3.IntegrityError as exc:
        # A hidden replica name lives in `image` (its visible name is
        # reserved); never let a regular creator take it over.
        raise ImageError(f'image already exists: {name}') from exc


# ----------------------------------------------------------------------
# Persistent recovery data lives in sidecar files next to the SQLite
# repository (the <repo>.guard directory), never inside the content table:
# only original blob payload bytes are assumed to lose their bytes, while
# digests, mappings and these reserved files stay intact.
# ----------------------------------------------------------------------
def guard_dir_for(repo_path):
    return Path(repo_path).parent / (Path(repo_path).name + GUARD_DIR_SUFFIX)


def guard_file_for(repo_path, image_name):
    digest = hashlib.sha256(image_name.encode('utf-8')).hexdigest()
    return guard_dir_for(repo_path) / f'{digest}.rs2'


def encode_guard(image_id, image_name, members, parities):
    """Serialise one image's protection set.

    Layout: fixed header, UTF-8 image name, packed 32-byte content digests,
    then two 4 KiB parity blocks.
    """
    encoded_name = image_name.encode('utf-8')
    header = GUARD_HEADER.pack(GUARD_MAGIC, image_id, len(encoded_name),
                               len(members), len(parities), BLOCK_SIZE)
    parts = [header, encoded_name, b''.join(members)]
    parts.extend(parities)
    return b''.join(parts)


def decode_guard(blob):
    if len(blob) < GUARD_HEADER.size:
        raise ImageError('protection file is corrupt')
    magic, image_id, name_len, member_count, parity_count, block_size = \
        GUARD_HEADER.unpack(blob[:GUARD_HEADER.size])
    if magic != GUARD_MAGIC or block_size != BLOCK_SIZE or parity_count != 2:
        raise ImageError('protection file is corrupt')
    cursor = GUARD_HEADER.size
    end = cursor + name_len
    if end > len(blob):
        raise ImageError('protection file is corrupt')
    image_name = blob[cursor:end].decode('utf-8')
    cursor = end
    members = []
    for _ in range(member_count):
        members.append(blob[cursor:cursor + DIGEST_SIZE])
        cursor += DIGEST_SIZE
    parities = []
    for _ in range(parity_count):
        parities.append(blob[cursor:cursor + BLOCK_SIZE])
        cursor += BLOCK_SIZE
    if cursor != len(blob) or any(len(item) != DIGEST_SIZE for item in members):
        raise ImageError('protection file is corrupt')
    if members and len(set(members)) != member_count:
        raise ImageError('protection file is corrupt')
    return image_id, image_name, members, parities


@contextmanager
def guard_dir_lock(guard_dir):
    """Blocking flock serialising protect/scrub across processes.

    The lock file lives inside the reserved guard directory.  An flock is
    released automatically by the kernel when a process is SIGKILLed, so a
    killed maintenance call never leaves a stale lock behind.
    """
    guard_dir.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(guard_dir / GUARD_LOCK_NAME,
                      os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def atomic_write_guard(target, payload):
    """Durably replace a guard file via a same-directory temp file."""
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=target.name + '.', suffix='.tmp',
                                    dir=target.parent)
    tmp_path = Path(tmp_name)
    try:
        try:
            view = memoryview(payload)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_path, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


class Reader:
    def __init__(self, conn, identifier, size, *, layered=False):
        self.conn, self.identifier, self.size = conn, identifier, size
        self.layered = layered
        self._delta = {}

    def _effective(self, start, count):
        """Effective ``{block: digest}`` of ``[start, start + count)``."""
        result = {}
        if self.layered:
            base = _replica_layer_base(self.conn, self.identifier)
            for block, digest in self.conn.execute(
                    'SELECT block, digest FROM mapping WHERE image=? '
                    'AND block>=? AND block<?',
                    (base, start, start + count)):
                result[block] = digest
            for block, digest in self.conn.execute(
                    'SELECT block, digest FROM image_layer_delta WHERE image=? '
                    'AND block>=? AND block<?',
                    (self.identifier, start, start + count)):
                if digest is None:
                    result.pop(block, None)
                else:
                    result[block] = digest
        else:
            for block, digest in self.conn.execute(
                    'SELECT block, digest FROM mapping WHERE image=? '
                    'AND block>=? AND block<?',
                    (self.identifier, start, start + count)):
                result[block] = digest
        # Pending writes of an open editor overlay the persisted state.
        for block, digest in self._delta.items():
            if not start <= block < start + count:
                continue
            if digest is None:
                result.pop(block, None)
            else:
                result[block] = digest
        return result

    def read(self, start, count):
        check_range(self.size, start, count)
        if count > MAX_READ:
            raise ImageError('read exceeds block limit')
        data = bytearray(count * BLOCK_SIZE)
        if not self.layered and not self._delta:
            # Fast plain path: one join over the mapping range.  LEFT JOIN
            # keeps a mapping whose content row vanished visible: that is
            # corruption (the identity exists but its payload does not),
            # while an absent mapping row is still an implicit zero block.
            for block, digest, contents in self.conn.execute('''
                SELECT block, mapping.digest, blob.data
                FROM mapping LEFT JOIN blob USING(digest)
                WHERE image=? AND block>=? AND block<?
                ''', (self.identifier, start, start + count)):
                verify_payload(digest, contents)
                offset = (block - start) * BLOCK_SIZE
                data[offset:offset + BLOCK_SIZE] = contents
            return bytes(data)
        effective = self._effective(start, count)
        for block, digest in effective.items():
            row = self.conn.execute(
                'SELECT data FROM blob WHERE digest=?', (digest,)).fetchone()
            contents = row[0] if row is not None else None
            verify_payload(digest, contents)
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
        if self.layered:
            self._delta[block] = digest
            return
        self.conn.execute('''
            INSERT INTO mapping VALUES (?,?,?)
            ON CONFLICT(image,block) DO UPDATE SET digest=excluded.digest
            ''', (self.identifier, block, digest))

    def discard(self, start, count):
        check_range(self.size, start, count)
        if self.layered:
            for block in range(start, start + count):
                self._delta[block] = None
            return
        self.conn.execute('DELETE FROM mapping WHERE image=? AND block>=? AND block<?',
                          (self.identifier, start, start + count))

class ReplicaEditor(Editor):
    """Editor for a primary replica branch layered over a sealed base.

    Writes and discards only touch the branch's delta rows, so the base
    stays byte-for-byte frozen (its fingerprint is the shared starting
    point the secondary verifies).  The editor remembers the effective
    pre-edit digest of every block it touches so a commit can tell which
    final block bytes actually changed.
    """

    def __init__(self, conn, identifier, base, geometry):
        super().__init__(conn, identifier, geometry, layered=True)
        self.base = base
        self._before = {}
        self._current = {}

    def _effective_digest(self, block):
        row = self.conn.execute(
            'SELECT digest FROM image_layer_delta WHERE image=? AND block=?',
            (self.identifier, block)).fetchone()
        if row is not None:
            return row[0]
        row = self.conn.execute(
            'SELECT digest FROM mapping WHERE image=? AND block=?',
            (self.base, block)).fetchone()
        return row[0] if row is not None else None

    def _set_delta(self, block, digest):
        if block not in self._before:
            self._before[block] = self._effective_digest(block)
        self._current[block] = digest
        self.conn.execute(
            'INSERT INTO image_layer_delta(image, block, digest) '
            'VALUES (?,?,?) ON CONFLICT(image, block) DO UPDATE SET '
            'digest=excluded.digest', (self.identifier, block, digest))

    def write(self, block, data):
        check_range(self.size, block, 1)
        if not isinstance(data, bytes) or len(data) != BLOCK_SIZE:
            raise ImageError('write requires exactly one block of bytes')
        if data == ZERO:
            self.discard(block, 1)
            return
        digest = hashlib.sha256(data).digest()
        inserted = self.conn.execute(
            'INSERT OR IGNORE INTO blob VALUES (?,?)', (digest, data))
        if not inserted.rowcount:
            previous, = self.conn.execute(
                'SELECT data FROM blob WHERE digest=?',
                (digest,)).fetchone()
            if previous != data:
                raise ImageError('block digest collision')
        self._set_delta(block, digest)

    def discard(self, start, count):
        check_range(self.size, start, count)
        for block in range(start, start + count):
            self._set_delta(block, None)

    def changes(self):
        """Return ``(block, digest | None, data | None)`` that differed."""
        result = []
        for block in sorted(self._current):
            after = self._current[block]
            if after == self._before.get(block):
                continue
            data = None
            if after is not None:
                row = self.conn.execute(
                    'SELECT data FROM blob WHERE digest=?',
                    (after,)).fetchone()
                data = row[0]
            result.append((block, after, data))
        return result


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
            layer = conn.execute(
                'SELECT base FROM image_layer WHERE image=?',
                (parent,)).fetchone()
            if layer is not None:
                # Copy the effective (base + delta) mapping without
                # touching the parent's own rows: start from the base,
                # drop every overridden/removed delta position, then add
                # the surviving overrides.
                conn.execute(
                    'INSERT INTO mapping SELECT ?, block, digest FROM mapping '
                    'WHERE image=?', (child, layer[0]))
                conn.execute(
                    'DELETE FROM mapping WHERE image=? AND block IN '
                    '(SELECT block FROM image_layer_delta WHERE image=?)',
                    (child, parent))
                conn.execute(
                    'INSERT INTO mapping SELECT ?, block, digest '
                    'FROM image_layer_delta WHERE image=? '
                    'AND digest IS NOT NULL', (child, parent))
            else:
                conn.execute(
                    'INSERT INTO mapping SELECT ?, block, digest FROM mapping '
                    'WHERE image=?', (child, parent))

    def checkpoint(self, source, name):
        self.derive(source, name, sealed=True)

    def fork(self, source, name):
        self.derive(source, name, sealed=False)

    @contextmanager
    def view(self, name):
        with self.transaction() as conn:
            identifier, _ = image_id(conn, name)
            layered = conn.execute(
                'SELECT 1 FROM image_layer WHERE image=?',
                (identifier,)).fetchone() is not None
            yield Reader(conn, identifier, self.geometry(conn),
                         layered=layered)

    @contextmanager
    def edit(self, name):
        with self.transaction(write=True) as conn:
            identifier, sealed = image_id(conn, name)
            if sealed:
                raise ImageError('checkpoint is read only')
            primary = conn.execute(
                'SELECT stream, base_id, geometry, image_name, next_seq, '
                'closed FROM replica_primary WHERE image_id=?',
                (identifier,)).fetchone()
            if primary is not None:
                stream, base_id, geometry, image_name, next_seq, closed = primary
                if closed:
                    raise ImageError('replica branch is finished and read only')
                editor = ReplicaEditor(conn, identifier, base_id, geometry)
                try:
                    yield editor
                except BaseException:
                    raise
                else:
                    self._commit_primary(conn, stream, identifier, geometry,
                                         image_name, next_seq, editor)
                return
            layered = conn.execute(
                'SELECT base FROM image_layer WHERE image=?',
                (identifier,)).fetchone()
            editor = Editor(conn, identifier, self.geometry(conn),
                            layered=layered is not None)
            try:
                yield editor
            except BaseException:
                raise
            else:
                if layered is not None:
                    changes = []
                    for block, digest in editor._delta.items():
                        if digest is None:
                            changes.append((block, None, None))
                        else:
                            row = conn.execute(
                                'SELECT data FROM blob WHERE digest=?',
                                (digest,)).fetchone()
                            changes.append((block, digest, row[0]))
                    _replica_apply_to_layer(conn, identifier, changes)

    def read(self, name, start, count=1):
        with self.view(name) as view:
            return view.read(start, count)

    # ------------------------------------------------------------------
    # Incremental replica handoff
    # ------------------------------------------------------------------

    def _primary_row(self, conn, stream):
        return conn.execute(
            'SELECT stream, base_name, base_id, base_fingerprint, image_name,'
            ' image_id, geometry, next_seq, closed, receipt '
            'FROM replica_primary WHERE stream=?', (stream,)).fetchone()

    def _commit_primary(self, conn, stream, identifier, geometry,
                        image_name, next_seq, editor):
        changes = editor.changes()
        if not changes:
            return
        if len(changes) > REPLICA_MAX_BATCH_BLOCKS:
            raise ImageError(
                f'replica batch changes {len(changes)} block positions, '
                f'limit is {REPLICA_MAX_BATCH_BLOCKS}')
        if next_seq > REPLICA_MAX_BATCHES:
            raise ImageError(
                f'replica handoff already used {REPLICA_MAX_BATCHES} batches')
        row = self._primary_row(conn, stream)
        fingerprint = row[3]
        payload = _encode_replica_batch(
            stream, image_name, geometry, fingerprint, next_seq, changes)
        conn.execute(
            'INSERT INTO replica_batch(stream, seq, payload, digest) '
            'VALUES (?,?,?,?)',
            (stream, next_seq, payload, digest_of(payload)))
        conn.execute(
            'UPDATE replica_primary SET next_seq=next_seq+1 WHERE stream=?',
            (stream,))

    def start_replica(self, stream, base, image, *, primary):
        """Register one replica handoff path in this repository.

        ``stream`` names the handoff (a writable branch is opened at the
        primary; a hidden receiving image is reserved at the secondary).
        ``base`` is an already sealed image; ``image`` is the new name of
        the handoff.  ``primary=True`` opens a writable branch that can be
        edited while ``primary=False`` reserves the receiving image.  At
        most one path per stream per repository.  Repeating an identical
        call replays the original registration.
        """
        validate_name(stream)
        validate_name(base)
        validate_name(image)
        if type(primary) is not bool:
            raise ImageError('primary must be a boolean')
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            try:
                existing = self._primary_row(conn, stream)
                if existing is not None:
                    (old_base_name, old_base_id, _fingerprint, old_image,
                     old_image_id, old_geometry, _next, _closed,
                     _receipt) = (existing[1], existing[2], existing[3],
                                  existing[4], existing[5], existing[6],
                                  existing[7], existing[8], existing[9])
                    if (old_base_name, old_image) != (base, image):
                        raise ImageError(
                            f'replica stream {stream!r} is bound to '
                            f'{old_base_name!r}/{old_image!r}')
                    conn.execute('ROLLBACK')
                    return
                secondary = conn.execute(
                    'SELECT base_name, image_name FROM replica_secondary '
                    'WHERE stream=?', (stream,)).fetchone()
                if secondary is not None:
                    if tuple(secondary) != (base, image):
                        raise ImageError(
                            f'replica stream {stream!r} is bound to '
                            f'{secondary[0]!r}/{secondary[1]!r} on the '
                            f'receiving station')
                    conn.execute('ROLLBACK')
                    return
                registered = conn.execute(
                    'SELECT count(*) FROM replica_primary').fetchone()[0] + \
                    conn.execute(
                        'SELECT count(*) FROM replica_secondary').fetchone()[0]
                if registered:
                    raise ImageError(
                        'each repository registers at most one replica path')

                geometry = self.geometry(conn)
                if not 1 <= geometry <= REPLICA_MAX_BLOCKS:
                    raise ImageError(
                        f'replica handoff supports 1..{REPLICA_MAX_BLOCKS} '
                        f'4 KiB blocks; repository geometry is {geometry}')
                base_id, base_sealed = self._visible_image(conn, base)
                if not base_sealed:
                    raise ImageError('replica base must be a sealed image')
                fingerprint = replica_base_fingerprint(conn, base_id, geometry)

                image_id_new = self._hidden_image(conn, image)
                if primary:
                    conn.execute(
                        'INSERT INTO image_layer(image, base) VALUES (?,?)',
                        (image_id_new, base_id))
                    # The primary branch is an ordinary writable image at
                    # this station until finish_replica seals it.
                    conn.execute('UPDATE image SET sealed=0 WHERE id=?',
                                 (image_id_new,))
                    conn.execute('''
                        INSERT INTO replica_primary
                            (stream, base_name, base_id, base_fingerprint,
                             image_name, image_id, geometry, next_seq, closed)
                        VALUES (?,?,?,?,?,?,?,1,0)
                    ''', (stream, base, base_id, fingerprint, image,
                          image_id_new, geometry))
                else:
                    conn.execute(
                        'INSERT INTO image_layer(image, base, stream) '
                        'VALUES (?,?,?)', (image_id_new, base_id, stream))
                    conn.execute('''
                        INSERT INTO replica_secondary
                            (stream, base_name, base_fingerprint, base_id,
                             image_name, image_id, geometry)
                        VALUES (?,?,?,?,?,?,?)
                    ''', (stream, base, fingerprint, base_id, image,
                          image_id_new, geometry))
                conn.execute('COMMIT')
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

    @staticmethod
    def _visible_image(conn, name):
        """Resolve an ordinary visible image, refusing hidden replica names."""
        row = conn.execute('SELECT id, sealed FROM image WHERE name=?',
                           (name,)).fetchone()
        if row is None:
            raise ImageError(f'unknown image: {name}')
        if conn.execute(
                'SELECT 1 FROM replica_secondary WHERE image_id=? '
                'AND promoted_seq IS NULL', (row[0],)).fetchone() is not None:
            raise ImageError(f'unknown image: {name}')
        return row[0], row[1]

    @staticmethod
    def _hidden_image(conn, name):
        """Reserve ``name`` with a hidden (not yet visible) image row."""
        occupied = conn.execute(
            'SELECT 1 FROM image WHERE name=? AND id NOT IN '
            '(SELECT image_id FROM replica_secondary '
            'WHERE promoted_seq IS NULL)', (name,)).fetchone()
        if occupied is not None:
            raise ImageError(f'image already exists: {name}')
        try:
            return conn.execute(
                'INSERT INTO image(name, sealed) VALUES (?,0)',
                (name,)).lastrowid
        except sqlite3.IntegrityError:
            row = conn.execute(
                'SELECT id FROM image WHERE name=?', (name,)).fetchone()
            if row is None:
                raise
            return row[0]

    def replica_batch(self, stream, seq):
        """Return the durable batch ``seq`` payload of a registered path."""
        validate_name(stream)
        if type(seq) is not int or seq < 1:
            raise ImageError('replica batch sequence must be a positive integer')
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            if self._primary_row(conn, stream) is None and conn.execute(
                    'SELECT 1 FROM replica_secondary WHERE stream=?',
                    (stream,)).fetchone() is None:
                raise ImageError(f'unknown replica stream: {stream}')
            row = conn.execute(
                'SELECT payload FROM replica_batch WHERE stream=? AND seq=?',
                (stream, seq)).fetchone()
            if row is None:
                raise ImageError(
                    f'no replica batch {seq} for stream {stream!r}')
            return bytes(row[0])
        finally:
            conn.close()

    def finish_replica(self, stream):
        """Stop the primary branch's writes and return its final receipt.

        The receipt binds this handoff's complete batch sequence.  It is
        durable: repeats return the identical bytes and the branch can
        never be written again.
        """
        validate_name(stream)
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            try:
                row = self._primary_row(conn, stream)
                if row is None:
                    raise ImageError(f'unknown replica stream: {stream}')
                (stream_v, base_name, base_id, fingerprint, image_name,
                 image_id_v, geometry, next_seq, closed, receipt) = row
                if closed:
                    if receipt is None:
                        conn.execute('ROLLBACK')
                        return _encode_replica_receipt(
                            stream, image_name, geometry, fingerprint,
                            next_seq - 1, b'\x00' * DIGEST_SIZE)
                    conn.execute('ROLLBACK')
                    return bytes(receipt)
                if next_seq <= REPLICA_MAX_BATCHES:
                    last_row = conn.execute(
                        'SELECT seq, digest FROM replica_batch '
                        'WHERE stream=? ORDER BY seq DESC LIMIT 1',
                        (stream,)).fetchone()
                else:
                    last_row = conn.execute(
                        'SELECT seq, digest FROM replica_batch '
                        'WHERE stream=? AND seq=?',
                        (stream, REPLICA_MAX_BATCHES)).fetchone()
                if last_row is None:
                    last_seq, last_digest = 0, b'\x00' * DIGEST_SIZE
                else:
                    last_seq, last_digest = last_row
                receipt = _encode_replica_receipt(
                    stream, image_name, geometry, fingerprint, last_seq,
                    last_digest)
                conn.execute(
                    'UPDATE replica_primary SET closed=1, receipt=? '
                    'WHERE stream=?', (receipt, stream))
                conn.execute('UPDATE image SET sealed=1 WHERE id=?',
                             (image_id_v,))
                conn.execute('COMMIT')
                return receipt
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

    def _received_prefix(self, conn, stream):
        seq = 0
        while seq < REPLICA_MAX_BATCHES:
            if conn.execute(
                    'SELECT 1 FROM replica_received WHERE stream=? AND seq=?',
                    (stream, seq + 1)).fetchone() is None:
                break
            seq += 1
        return seq

    def receive_replica(self, stream, batch):
        """Accept one batch at the receiving station.

        Batches may arrive out of order or repeatedly.  Returns the last
        sequence of the contiguous prefix now held (0 when empty).  A
        same-sequence batch with different bytes, a batch of another path
        or one built on a different base raises ImageError and changes
        neither the held batches nor their visible content.
        """
        validate_name(stream)
        if not isinstance(batch, bytes):
            raise ImageError('replica batch must be bytes')
        batch_stream, image_name, geometry, fingerprint, seq, changes = \
            _decode_replica_batch(batch)
        if batch_stream != stream:
            raise ImageError('replica batch belongs to another stream')
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            try:
                row = conn.execute(
                    'SELECT base_fingerprint, image_name, geometry '
                    'FROM replica_secondary WHERE stream=?',
                    (stream,)).fetchone()
                if row is None:
                    raise ImageError(f'unknown replica stream: {stream}')
                base_fingerprint, bound_image, bound_geometry = row
                if bound_image != image_name:
                    raise ImageError('replica batch names a different image')
                if bound_geometry != geometry:
                    raise ImageError('replica batch geometry differs')
                if fingerprint != base_fingerprint:
                    raise ImageError(
                        'replica batch was built on a different base')
                existing = conn.execute(
                    'SELECT digest FROM replica_received '
                    'WHERE stream=? AND seq=?', (stream, seq)).fetchone()
                if existing is not None:
                    if existing[0] != digest_of(batch):
                        raise ImageError(
                            f'replica batch {seq} conflicts with the '
                            f'already received batch')
                    conn.execute('ROLLBACK')
                    return self._received_prefix(conn, stream)
                conn.execute(
                    'INSERT INTO replica_received(stream, seq, payload, '
                    'digest) VALUES (?,?,?,?)',
                    (stream, seq, batch, digest_of(batch)))
                # Keep received content in the shared content table so
                # replica_read can deliver the prefix without re-parsing
                # every payload (and so a promoted target never re-reads
                # the medium).
                for block, digest, data in changes:
                    if digest is not None:
                        conn.execute(
                            'INSERT OR IGNORE INTO blob(digest, data) '
                            'VALUES (?,?)', (digest, data))
                conn.execute('COMMIT')
                return self._received_prefix(conn, stream)
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

    def replica_read(self, stream, start, count):
        """Read blocks of the receiving station's contiguous prefix.

        The range follows ordinary reads over the target image.  Returns
        ``(prefix_seq, block_bytes)``: ``block_bytes`` reflects every
        batch of the contiguous prefix actually received, while held
        batches beyond a gap are never delivered.
        """
        validate_name(stream)
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            row = conn.execute(
                'SELECT base_id, geometry FROM replica_secondary '
                'WHERE stream=?', (stream,)).fetchone()
            if row is None:
                raise ImageError(f'unknown replica stream: {stream}')
            base_id, geometry = row
            check_range(geometry, start, count)
            if count > MAX_READ:
                raise ImageError('read exceeds block limit')
            prefix = self._received_prefix(conn, stream)
            effective = {}
            for block, digest in conn.execute(
                    'SELECT block, digest FROM mapping WHERE image=? '
                    'AND block>=? AND block<?',
                    (base_id, start, start + count)):
                effective[block] = digest
            for seq in range(1, prefix + 1):
                payload_row = conn.execute(
                    'SELECT payload FROM replica_received '
                    'WHERE stream=? AND seq=?', (stream, seq)).fetchone()
                for block, digest, _data in \
                        _decode_replica_batch(payload_row[0])[5]:
                    if start <= block < start + count:
                        if digest is None:
                            effective.pop(block, None)
                        else:
                            effective[block] = digest
            data = bytearray(count * BLOCK_SIZE)
            for block, digest in effective.items():
                payload_row = conn.execute(
                    'SELECT data FROM blob WHERE digest=?',
                    (digest,)).fetchone()
                contents = payload_row[0] if payload_row is not None else None
                verify_payload(digest, contents)
                offset = (block - start) * BLOCK_SIZE
                data[offset:offset + BLOCK_SIZE] = contents
            return prefix, bytes(data)
        finally:
            conn.close()

    def promote_replica(self, stream, receipt):
        """Make the received target an ordinary writable image.

        Accepted only when the receipt belongs to this path, the batches
        match it and every batch from the base through the final one is
        present.  A missing batch raises ImageError containing ``missing
        batch`` and leaves the target unavailable with all received
        batches intact.  Repeated promotion with the same receipt replays
        the final sequence.  Local edits made after promotion survive
        replays and re-receipts of the original batches.
        """
        validate_name(stream)
        if not isinstance(receipt, bytes):
            raise ImageError('replica receipt must be bytes')
        (rec_stream, rec_image, rec_geometry, rec_fingerprint, rec_final_seq,
         rec_final_digest) = _decode_replica_receipt(receipt)
        if rec_stream != stream:
            raise ImageError('replica receipt belongs to another stream')
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            try:
                row = conn.execute(
                    'SELECT base_name, base_fingerprint, base_id, image_name,'
                    ' image_id, geometry, promoted_seq, promoted_digest '
                    'FROM replica_secondary WHERE stream=?',
                    (stream,)).fetchone()
                if row is None:
                    raise ImageError(f'unknown replica stream: {stream}')
                (base_name, fingerprint, base_id, image_name, image_id_v,
                 geometry, promoted_seq, promoted_digest) = row
                if rec_image != image_name or rec_geometry != geometry:
                    raise ImageError('replica receipt does not match the '
                                     'registered target')
                if rec_fingerprint != fingerprint:
                    raise ImageError('replica receipt does not match the base')
                if promoted_seq is not None:
                    if (promoted_seq != rec_final_seq
                            or bytes(promoted_digest) != rec_final_digest):
                        raise ImageError(
                            'replica receipt does not match the promotion')
                    conn.execute('ROLLBACK')
                    return promoted_seq
                if rec_final_seq > REPLICA_MAX_BATCHES:
                    raise ImageError('replica receipt sequence out of range')
                last = None
                for seq in range(1, rec_final_seq + 1):
                    got = conn.execute(
                        'SELECT digest FROM replica_received '
                        'WHERE stream=? AND seq=?', (stream, seq)).fetchone()
                    if got is None:
                        raise ImageError(
                            f'missing batch {seq} of {rec_final_seq}: '
                            f'the replica handoff is incomplete')
                    last = got[0]
                if rec_final_seq == 0:
                    if rec_final_digest != b'\x00' * DIGEST_SIZE:
                        raise ImageError('replica receipt does not match '
                                         'the batches')
                elif bytes(last) != rec_final_digest:
                    raise ImageError('replica receipt does not match '
                                     'the batches')

                # Every batch is present and accounted for.  Lazily fill any
                # missing delta rows from the received batch payloads, then
                # make the hidden name an ordinary writable image.  The base
                # mapping is never copied wholesale: the image stays layered
                # (base + delta) and reads/writes use the layer conventions.
                batches = []
                for seq in range(1, rec_final_seq + 1):
                    payload_row = conn.execute(
                        'SELECT payload FROM replica_received '
                        'WHERE stream=? AND seq=?', (stream, seq)).fetchone()
                    batches.append(_decode_replica_batch(payload_row[0])[5])
                image_id_row = conn.execute(
                    'SELECT image_id FROM replica_secondary WHERE stream=?',
                    (stream,)).fetchone()
                for changes in batches:
                    for block, digest, data in changes:
                        if digest is not None:
                            conn.execute(
                                'INSERT OR IGNORE INTO blob(digest, data) '
                                'VALUES (?,?)', (digest, data))
                        conn.execute(
                            'INSERT INTO image_layer_delta(image, block, '
                            'digest) VALUES (?,?,?) '
                            'ON CONFLICT(image, block) DO UPDATE SET '
                            'digest=excluded.digest',
                            (image_id_row[0], block, digest))
                conn.execute('UPDATE image SET sealed=0 WHERE id=?',
                             (image_id_v,))
                conn.execute(
                    'UPDATE image_layer SET stream=NULL WHERE image=?',
                    (image_id_v,))
                conn.execute(
                    'UPDATE replica_secondary SET promoted_seq=?, '
                    'promoted_digest=? WHERE stream=?',
                    (rec_final_seq, rec_final_digest, stream))
                conn.execute('COMMIT')
                return rec_final_seq
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Integrity protection and recovery (protect / scrub)
    # ------------------------------------------------------------------

    def _load_guard(self, name):
        """Load and validate the guard file of ``name``; None if absent."""
        target = guard_file_for(self.path, name)
        try:
            raw = target.read_bytes()
        except FileNotFoundError:
            return None
        return decode_guard(raw)

    def _protection_damaged(self, conn, members):
        """Return the digests of protection members whose payload is bad.

        A missing blob row and a checksum mismatch both count as one damaged
        distinct content.  Each lookup is a primary-key point query, so the
        scan cost stays bounded by the (at most 4096) member contents.
        """
        damaged = []
        for digest in members:
            row = conn.execute(
                'SELECT data FROM blob WHERE digest=?', (digest,)).fetchone()
            if row is None or digest_of(row[0]) != digest:
                damaged.append(digest)
        return damaged

    @staticmethod
    def _build_parities(rows):
        """Build two Reed-Solomon parity blocks over (digest, data) rows.

        Member ``i`` contributes with coefficient ``2 ** i`` over GF(256):
        P0 = sum d_i and P1 = sum 2**i * d_i, both 4 KiB XOR accumulators.
        Scaling runs through a byte translation table and the XOR folds use
        fixed-width big integers so a 4096-member set stays fast.
        """
        parity_zero = 0
        parity_scaled = 0
        for index, (_digest, data) in enumerate(rows):
            if len(data) != BLOCK_SIZE:
                raise ImageError('block checksum mismatch: stored payload is corrupt')
            parity_zero ^= int.from_bytes(data, 'little')
            coefficient = gf_pow2(index)
            scaled = data if coefficient == 1 else \
                gf_scale_block(coefficient, data)
            parity_scaled ^= int.from_bytes(scaled, 'little')
        return (parity_zero.to_bytes(BLOCK_SIZE, 'little'),
                parity_scaled.to_bytes(BLOCK_SIZE, 'little'))

    @staticmethod
    def _reconstruct(members, rows, damaged, parities):
        """Rebuild every damaged member from the parity blocks.

        Returns ``{digest: original_bytes}``.  With two parity blocks any one
        or two damaged contents are recoverable; every rebuilt payload is
        re-checked against its digest identity before being returned.
        """
        index_by_digest = {digest: index for index, digest in enumerate(members)}
        positions = sorted(index_by_digest[digest] for digest in damaged)
        p_zero, p_scaled = parities
        for index, (digest, data) in enumerate(rows):
            if index in positions:
                continue
            p_zero = gf_xor(p_zero, data)
            coefficient = gf_pow2(index)
            if coefficient == 1:
                p_scaled = gf_xor(p_scaled, data)
            else:
                p_scaled = gf_xor(p_scaled, gf_scale_block(coefficient, data))

        rebuilt = {}
        if len(positions) == 1:
            index = positions[0]
            recovered = p_zero
            rebuilt[members[index]] = recovered
        else:
            x_index, y_index = positions
            coefficient_y = gf_pow2(y_index)
            # Eliminate d_y: coefficient_y * P0' - P1' leaves
            # (2^y - 2^x) * d_x, then P0' gives d_y as d_x + P0'.
            numerator = bytes(a ^ b for a, b in
                              zip(gf_scale_block(coefficient_y, p_zero),
                                  p_scaled))
            factor = gf_pow2(x_index) ^ coefficient_y
            recovered_x = gf_scale_block(gf_inverse(factor), numerator)
            recovered_y = gf_xor(p_zero, recovered_x)
            rebuilt[members[x_index]] = recovered_x
            rebuilt[members[y_index]] = recovered_y

        for digest, payload in rebuilt.items():
            if len(payload) != BLOCK_SIZE or digest_of(payload) != digest:
                raise ImageError('block checksum mismatch: protection data '
                                 'cannot reconstruct the original payload')
        return rebuilt

    def protect(self, name):
        """Generate durable recovery data for a sealed image.

        Returns the number of distinct non-zero content blocks the image
        references.  At most :data:`MAX_PROTECTED_IMAGES` images per
        repository, each limited to :data:`MAX_PROTECT_BLOCKS` logical blocks
        and :data:`MAX_PROTECT_CONTENTS` distinct non-zero contents.  Every
        source byte must still match its content identity, otherwise an
        ImageError containing ``block checksum`` is raised and no protection
        is established.  Re-protecting an already protected name is
        idempotent and returns the original count without re-verification.
        """
        validate_name(name)
        guard_dir = guard_dir_for(self.path)
        try:
            with guard_dir_lock(guard_dir):
                conn = self.connect()
                try:
                    self.ensure_schema(conn)
                    target = guard_file_for(self.path, name)
                    if target.exists():
                        # Established protection: answer from the reserved file.
                        _image_id, stored_name, members, _parities = \
                            decode_guard(target.read_bytes())
                        if stored_name != name:
                            raise ImageError('protection file is corrupt')
                        return len(members)

                    identifier, sealed = image_id(conn, name)
                    if not sealed:
                        raise ImageError('only sealed images can be protected')

                    guard_files = [item for item in guard_dir.glob('*.rs2')
                                   if item.is_file()]
                    if len(guard_files) >= MAX_PROTECTED_IMAGES:
                        raise ImageError(
                            f'at most {MAX_PROTECTED_IMAGES} protected images '
                            f'per repository')

                    block_count = conn.execute(
                        'SELECT count(*) FROM mapping WHERE image=?',
                        (identifier,)).fetchone()[0]
                    if block_count > MAX_PROTECT_BLOCKS:
                        raise ImageError(
                            f'protection supports at most '
                            f'{MAX_PROTECT_BLOCKS} logical blocks; image '
                            f'references {block_count}')

                    members = [row[0] for row in conn.execute(
                        'SELECT DISTINCT digest FROM mapping WHERE image=? '
                        'ORDER BY digest', (identifier,)).fetchall()]
                    if len(members) > MAX_PROTECT_CONTENTS:
                        raise ImageError(
                            f'protection supports at most '
                            f'{MAX_PROTECT_CONTENTS} distinct non-zero '
                            f'contents; image has {len(members)}')

                    # Every source byte must still match its content
                    # identity; a missing blob row or a checksum mismatch
                    # both abort before any protection file is created.
                    rows = []
                    for digest in members:
                        row = conn.execute(
                            'SELECT data FROM blob WHERE digest=?',
                            (digest,)).fetchone()
                        if row is None:
                            raise block_checksum_error()
                        data = row[0]
                        if len(data) != BLOCK_SIZE or digest_of(data) != digest:
                            raise block_checksum_error()
                        rows.append((digest, data))

                    parities = self._build_parities(rows)
                    payload = encode_guard(identifier, name, members, parities)
                finally:
                    conn.close()
                # The repository is untouched; the reserved file is the only
                # new durable state and it appears atomically.
                atomic_write_guard(target, payload)
                return len(members)
        except BaseException:
            # A rejected protection leaves no reserved directory behind when
            # no protection set has ever been established here.
            if guard_dir.exists() and not list(guard_dir.glob('*.rs2')):
                (guard_dir / GUARD_LOCK_NAME).unlink(missing_ok=True)
                try:
                    guard_dir.rmdir()
                except OSError:
                    pass
            raise

    def scrub(self, name, *, on_event=None):
        """Inspect and, when possible, restore a protected image's payloads.

        Only payload bytes inside the image's protection scope are touched;
        mappings of every source image and branch are never modified, and
        blob rows are updated in place so existing readers keep their old
        snapshot.  One or two damaged distinct contents are rebuilt in a
        single atomic commit; three or more raise ImageError containing
        ``unrecoverable`` and leave every payload byte untouched.
        """
        validate_name(name)
        if on_event is not None and not callable(on_event):
            raise ImageError('on_event must be callable')
        # Checked before taking the lock so scrubbing an unprotected image
        # never materialises the reserved directory.
        if not guard_file_for(self.path, name).exists():
            raise ImageError(f'image is not protected: {name}')
        with guard_dir_lock(guard_dir_for(self.path)):
            loaded = self._load_guard(name)
            if loaded is None:
                raise ImageError(f'image is not protected: {name}')
            image_id_guard, stored_name, members, parities = loaded
            if stored_name != name:
                raise ImageError('protection file is corrupt')

            # Phase 1: read-only initial scan.  The connection is closed
            # before the callback so another process can commit ordinary
            # edits and truncate the WAL while the callback is paused.
            conn = self.connect()
            try:
                self.ensure_schema(conn)
                found = conn.execute(
                    'SELECT id, sealed FROM image WHERE name=?',
                    (name,)).fetchone()
                if found is None or found[0] != image_id_guard:
                    raise ImageError(
                        f'protection for {name!r} no longer matches the '
                        f'repository')
                damaged = self._protection_damaged(conn, members)
            finally:
                conn.close()

            if on_event is not None:
                on_event('scanned', len(damaged))

            # Phase 2: re-evaluate under a write transaction.  Damage created
            # during the paused callback is included; the final decision uses
            # the actual state at repair time.
            conn = self.connect()
            try:
                conn.execute('BEGIN IMMEDIATE')
                try:
                    damaged = self._protection_damaged(conn, members)
                    if not damaged:
                        result = 0
                    elif len(damaged) > 2:
                        raise ImageError(
                            f'unrecoverable: {len(damaged)} distinct content '
                            f'blocks are corrupt, protection tolerates at '
                            f'most two')
                    else:
                        rows = []
                        for digest in members:
                            row = conn.execute(
                                'SELECT data FROM blob WHERE digest=?',
                                (digest,)).fetchone()
                            rows.append(
                                (digest, row[0] if row is not None else None))
                        rebuilt = self._reconstruct(
                            members, rows, damaged, parities)

                        for digest, payload in rebuilt.items():
                            existing = conn.execute(
                                'SELECT 1 FROM blob WHERE digest=?',
                                (digest,)).fetchone()
                            if existing is None:
                                conn.execute(
                                    'INSERT INTO blob(digest, data) '
                                    'VALUES (?,?)', (digest, payload))
                            else:
                                # In-place repair: digest, mappings and all
                                # references stay identical, so every branch
                                # sharing the content is healed at once.
                                conn.execute(
                                    'UPDATE blob SET data=? WHERE digest=?',
                                    (payload, digest))

                        # Staged but not yet durable: if the process dies
                        # here, the rollback on reopen keeps the original
                        # failure observable and scrub simply runs again.
                        if on_event is not None:
                            on_event('staged', len(rebuilt))
                        result = len(rebuilt)
                    conn.execute('COMMIT')
                    return result
                except Exception:
                    if conn.in_transaction:
                        conn.execute('ROLLBACK')
                    raise
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Raw media collection (copy_raw / read_raw / raw_progress)
    # ------------------------------------------------------------------

    @staticmethod
    def _frozen_batch(conn, snapshot_id, start, count):
        """Return ``count`` frozen blocks at ``start`` as one bytes object.

        Positions without a captured mapping are implicit zero blocks and are
        delivered as ``BLOCK_SIZE`` zero bytes.  Only one 64-block batch is
        materialised at a time so the RSS footprint stays bounded.  Payloads
        whose bytes no longer match their content identity are refused with
        an ImageError carrying ``block checksum`` before any media byte is
        touched, so a faulty batch never reaches the media and collection
        progress stays unchanged.
        """
        buffer = bytearray(count * BLOCK_SIZE)
        rows = conn.execute('''
            SELECT block, mapping.digest, blob.data
            FROM mapping
            LEFT JOIN blob ON blob.digest = mapping.digest
            WHERE mapping.image = :snapshot
              AND mapping.block >= :start AND mapping.block < :end
            ORDER BY mapping.block
        ''', {'snapshot': snapshot_id,
              'start': start, 'end': start + count})
        for block, digest, contents in rows:
            # A mapping always names a content identity; a missing or
            # checksum-broken payload is corruption, never an implicit hole.
            verify_payload(digest, contents)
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
            # Every payload behind a planned block must still match its
            # content identity before any block bytes are handed out.
            distinct = conn.execute('''
                SELECT DISTINCT d.digest FROM (
                    SELECT base_digest AS digest FROM merge_block WHERE plan=?
                    UNION ALL
                    SELECT left_digest FROM merge_block WHERE plan=?
                    UNION ALL
                    SELECT right_digest FROM merge_block WHERE plan=?
                ) AS d WHERE d.digest IS NOT NULL
            ''', (plan, plan, plan)).fetchall()
            for (digest,) in distinct:
                payload = conn.execute(
                    'SELECT data FROM blob WHERE digest=?', (digest,)).fetchone()
                if payload is None:
                    raise block_checksum_error()
                verify_payload(digest, payload[0])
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
            if conn.execute(
                    'SELECT 1 FROM replica_primary WHERE image_id=?',
                    (target_id,)).fetchone() is not None:
                raise ImageError(
                    'apply target is a replica branch reserved for handoff')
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

    # ------------------------------------------------------------------
    # Cross-site exchange packs (pack_exchange / install_exchange).
    #
    # The wire catalog and the module-level read_exchange() helper live in
    # the exchange section at the bottom of this module; the globals they
    # define are resolved when these methods run.
    # ------------------------------------------------------------------

    def pack_exchange(self, names, put):
        """Pack 1..4 distinct sealed images into one shared exchange package.

        Every distinct non-zero 4 KiB content referenced by the named
        volumes is stored exactly once: identical contents shared by any
        number of volumes occupy a single data piece.  Pieces are handed
        to the one-shot external medium through ``put(part, data)`` where
        ``part`` is a unique non-negative integer and ``data`` is 1..32768
        bytes (whole 4 KiB blocks concatenated, at most eight blocks per
        piece); at most ``EXCHANGE_MAX_PIECES`` pieces are ever sent.

        All source payloads are verified against their SHA-256 identities
        before the medium is touched, so a read failure sends no pieces.
        A rejected ``put`` (it raises :class:`OSError`) is converted to
        :class:`ImageError`; pieces already accepted by the medium are
        orphaned and remain the caller's to dispose of, because the
        medium is write-once and cannot be read back or replaced here.

        On success returns the catalog bytes (at most 4 MiB) describing
        the volumes, their holes and every verifiable content placement.
        """
        if isinstance(names, (str, bytes, bytearray)) or not hasattr(
                names, '__iter__'):
            raise ImageError(
                'pack_exchange names must be 1..4 distinct image names')
        try:
            name_list = list(names)
        except TypeError as exc:
            raise ImageError(
                'pack_exchange names must be an iterable of image names'
            ) from exc
        if not 1 <= len(name_list) <= EXCHANGE_MAX_VOLUMES:
            raise ImageError(
                f'pack_exchange requires 1..{EXCHANGE_MAX_VOLUMES} '
                f'distinct image names, got {len(name_list)}')
        for name in name_list:
            validate_name(name)
        if len(set(name_list)) != len(name_list):
            raise ImageError('pack_exchange names must be distinct')
        if not callable(put):
            raise ImageError('pack_exchange put must be callable')

        conn = self.connect()
        try:
            self.ensure_schema(conn)
            geometry = self.geometry(conn)
            if (type(geometry) is not int
                    or not 1 <= geometry <= EXCHANGE_MAX_GEOMETRY):
                raise ImageError(
                    f'exchange pack supports geometry 1..'
                    f'{EXCHANGE_MAX_GEOMETRY} 4 KiB blocks; repository '
                    f'geometry is {geometry}')

            # Capture each volume's block -> digest map.  None marks an
            # implicit hole; the exchange content id is assigned later in
            # first-seen order (scanning volumes in request order and
            # blocks ascending), which also keeps a queried range's
            # contents clustered in few pieces.
            volume_maps = []
            digest_order = []
            seen_digests = {}
            for name in name_list:
                identifier, sealed = image_id(conn, name)
                if not sealed:
                    raise ImageError(
                        f'image {name!r} is not sealed; only sealed images '
                        f'can be packed for exchange')
                block_map = [None] * geometry
                rows = conn.execute(
                    'SELECT block, digest FROM mapping WHERE image=? '
                    'ORDER BY block', (identifier,)).fetchall()
                for block, digest in rows:
                    if type(block) is not int or not 0 <= block < geometry:
                        raise ImageError(
                            'exchange catalog: mapping block lies outside '
                            'the repository geometry')
                    if block_map[block] is not None:
                        # The PRIMARY KEY (image, block) makes this
                        # unreachable; keep the check defensive.
                        raise ImageError(
                            'exchange catalog: duplicate mapping block')
                    block_map[block] = digest
                    if digest not in seen_digests:
                        seen_digests[digest] = len(digest_order)
                        digest_order.append(digest)
                volume_maps.append((name, block_map))

            # Verify every distinct source payload before delivering a
            # single byte to the external medium.  A missing blob row or
            # a checksum mismatch aborts here with "block checksum".
            contents = {}
            for digest in digest_order:
                row = conn.execute(
                    'SELECT data FROM blob WHERE digest=?',
                    (digest,)).fetchone()
                if row is None:
                    raise block_checksum_error()
                data = row[0]
                verify_payload(digest, data)
                if len(data) != BLOCK_SIZE:
                    raise block_checksum_error()
                contents[digest] = data
        finally:
            conn.close()

        content_ids = {digest: index
                       for index, digest in enumerate(digest_order)}

        # Pack at most EXCHANGE_BLOCKS_PER_PIECE whole 4 KiB blocks into
        # each part (=> <= 32768 bytes per put).  Part ids are contiguous
        # non-negative integers and unique by construction.
        piece_payloads = []
        placements_by_cid = [[] for _ in digest_order]
        part_lengths = {}
        for first in range(0, len(digest_order),
                           EXCHANGE_BLOCKS_PER_PIECE):
            group = digest_order[
                first:first + EXCHANGE_BLOCKS_PER_PIECE]
            part_id = len(piece_payloads)
            payload = b''.join(contents[digest] for digest in group)
            if not 1 <= len(payload) <= EXCHANGE_MAX_PIECE_BYTES:
                raise ImageError('exchange piece violates size limits')
            piece_payloads.append((part_id, payload))
            part_lengths[part_id] = len(payload)
            for within, digest in enumerate(group):
                cid = content_ids[digest]
                placements_by_cid[cid].append(
                    (part_id, within * BLOCK_SIZE))

        # Piece payloads now own the delivered bytes; release the source
        # payload dictionary before the (possibly slow) one-shot puts.
        del contents

        if len(piece_payloads) > EXCHANGE_MAX_PIECES:
            raise ImageError(
                f'exchange pack requires more than {EXCHANGE_MAX_PIECES} '
                f'data pieces')

        content_table = [
            (digest, tuple(placements_by_cid[cid]))
            for cid, digest in enumerate(digest_order)
        ]
        catalog_maps = [
            (name, [EXCHANGE_HOLE if digest is None
                    else content_ids[digest] for digest in block_map])
            for name, block_map in volume_maps
        ]
        catalog = encode_exchange_catalog(
            geometry, catalog_maps, content_table, part_lengths)
        if len(catalog) > EXCHANGE_CATALOG_MAX_BYTES:
            raise ImageError(
                f'exchange catalog exceeds '
                f'{EXCHANGE_CATALOG_MAX_BYTES} bytes: {len(catalog)}')

        # Deliver to the write-once medium only after the complete catalog
        # is assembled.  An OSError is the medium's rejection signal; the
        # catalog is never returned on failure.
        for part_id, payload in piece_payloads:
            try:
                put(part_id, payload)
            except OSError as exc:
                raise ImageError(
                    f'exchange medium rejected data part {part_id}: '
                    f'{exc}') from exc
        return catalog

    def install_exchange(self, catalog, get, name, target):
        """Install one catalog volume as a new sealed image in this repo.

        All blocks of the selected volume are fetched through ``get`` and
        verified against their catalog SHA-256 identities before anything
        is written.  If any referenced non-zero block cannot be verified
        (a missing, truncated or miswritten part), :class:`ImageError`
        containing ``incomplete volume`` is raised and no target image is
        created; pieces belonging only to other catalog volumes are never
        fetched, so their faults do not block installation.  The receiver
        geometry must equal the catalog geometry.

        The target image, its blobs and mappings are committed in one
        transaction after every verification succeeds, so readers can never
        observe a half-installed target and a concurrent creator of the
        same target name wins (the install raises :class:`ImageError` and
        leaves the existing image untouched).  A failed install can be
        retried after the medium is replenished.  Returns the logical
        block count.
        """
        cat = decode_exchange_catalog(catalog)
        if not callable(get):
            raise ImageError('install_exchange get must be callable')
        if type(name) is not str:
            raise ImageError('invalid exchange volume name')
        validate_name(target)
        block_map = cat.volumes.get(name)
        if block_map is None:
            raise ImageError(f'unknown exchange volume: {name}')

        # Geometry is fixed for a repository's lifetime; check it with a
        # short connection that is closed before any medium fetch so the
        # potentially long get() wait holds no SQLite lock or snapshot.
        conn = self.connect()
        try:
            self.ensure_schema(conn)
            geometry = self.geometry(conn)
        finally:
            conn.close()
        if type(geometry) is not int or geometry != cat.geometry:
            raise ImageError(
                f'exchange volume geometry {cat.geometry} blocks does not '
                f'match this repository geometry {geometry}')

        # Fetch and verify every content the selected volume references.
        # No database connection or transaction is held during the
        # external waits, so other processes can commit ordinary edits.
        verified = _collect_exchange_volume(cat, get, block_map)

        conn = self.connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            try:
                # The unique name insert is the claim on the target: a
                # concurrent creator that committed first makes this raise
                # ImageError('image already exists') and the rollback keeps
                # their image and every one of its bytes intact.
                target_id = new_image(conn, target, True)
                for cid, data in verified.items():
                    digest = cat.contents[cid][0]
                    conn.execute(
                        'INSERT OR IGNORE INTO blob(digest, data) '
                        'VALUES (?,?)', (digest, data))
                mappings = [
                    (target_id, block, cat.contents[cid][0])
                    for block, cid in enumerate(block_map)
                    if cid != EXCHANGE_HOLE
                ]
                conn.executemany(
                    'INSERT INTO mapping(image, block, digest) '
                    'VALUES (?,?,?)', mappings)
                conn.execute('COMMIT')
            except Exception:
                if conn.in_transaction:
                    conn.execute('ROLLBACK')
                raise
        finally:
            conn.close()
        return cat.geometry


# ----------------------------------------------------------------------
# Online read service over a Unix-domain stream socket.
#
# A successful OPEN pins one committed read version for that request by
# capturing the image's block -> content-digest mapping inside a short
# read transaction.  Blob payloads are content-addressed and never
# deleted by ordinary edits, so the frozen mapping keeps delivering the
# original bytes even after later commits and WAL truncation.  No SQLite
# transaction (or read mark) stays open while a request waits for
# credits, so the service never blocks a WAL checkpoint/truncate and an
# uncredited request can never stall another request on the same
# connection.  Holes (absent mappings) stay implicit zero blocks.
#
# Threading: one selector/event-loop thread owns every socket and all
# protocol state; STREAM_MAX_ACTIVE_TOTAL worker threads own one SQLite
# connection each and only run short, bounded jobs.  Workers can finish
# out of order, so every request re-orders its DATA results by job
# sequence before anything is enqueued onto the socket.
# ----------------------------------------------------------------------
class _ReadRequest:
    __slots__ = ('number', 'start', 'count', 'digests', 'state', 'credit',
                 'cursor', 'delivered', 'inflight', 'next_seq',
                 'await_seq', 'pending', 'terminal')

    def __init__(self, number, start, count):
        self.number = number
        self.start = start
        self.count = count
        # Frozen block -> digest map for [start, start + count); None
        # until the snapshot job completes.
        self.digests = None
        # 'opening' -> 'active' -> 'finishing' ; 'cancelled' after a
        # CANCEL; 'dead' once a terminal ERROR/END is queued.
        self.state = 'opening'
        self.credit = 0
        self.cursor = 0          # blocks dispatched to workers
        self.delivered = 0       # blocks enqueued as DATA, in order
        self.inflight = 0        # worker jobs not yet collected
        self.next_seq = 0        # next job sequence number
        self.await_seq = 0       # next sequence that may be delivered
        self.pending = {}        # seq -> (error_word, payload)
        self.terminal = None     # terminal frame type once queued

    def remaining(self):
        return self.count - self.delivered


class _ReadConnection:
    __slots__ = ('cid', 'sock', 'requests', 'outbox', 'offset',
                 'in_buffer', 'closed', 'rr_cursor')

    def __init__(self, cid, sock):
        self.cid = cid
        self.sock = sock
        self.requests = {}
        # Pending bytes: (frame, tag request number | None, terminal).
        # Entries of one request always appear in order.
        self.outbox = []
        self.offset = 0
        self.in_buffer = bytearray()
        self.closed = False
        self.rr_cursor = 0

    def outbox_bytes(self):
        return sum(len(frame) for frame, _t, _term in self.outbox) \
            - self.offset


def _encode_frame(frame_type, number, body=b''):
    return FRAME_HEADER.pack(STREAM_MAGIC, STREAM_VERSION, frame_type,
                             number, len(body)) + body


class _FetchWorker(threading.Thread):
    """Worker thread: one lazily opened SQLite connection per thread."""

    def __init__(self, store, jobs, wake):
        super().__init__(name='disk-forks-read-worker', daemon=True)
        self.store = store
        self.jobs = jobs
        self.wake = wake
        self.conn = None

    def _connect(self):
        conn = self.store.connect()
        # A deliberately small page cache keeps four concurrent
        # maximum-range reads inside the RSS budget; every block lookup
        # is a primary-key point query anyway.
        conn.execute(f'PRAGMA cache_size={STREAM_DB_CACHE_KIB}')
        return conn

    def run(self):
        while True:
            job = self.jobs.get()
            if job is None:
                self.jobs.task_done()
                return
            try:
                if job[0] == 'open':
                    result = self._run_open(job[1])
                else:
                    result = self._run_fetch(job[1])
            except ImageError:
                result = self._error_result(job)
            except Exception:
                result = self._error_result(job)
            self.jobs.task_done()
            self.wake(result)

    @staticmethod
    def _error_result(job):
        if job[0] == 'open':
            spec = job[1]
            cid, number = spec[0], spec[1]
            return ('opened', cid, number, 0, ERR_READ, None)
        spec = job[1]
        cid, number, seq = spec[0], spec[1], spec[2]
        return ('data', cid, number, seq, ERR_READ, None)

    def _run_open(self, spec):
        cid, number, _seq, image_name, start, count = spec
        conn = self.conn
        if conn is None:
            conn = self.conn = self._connect()
        # One short read transaction freezes a consistent committed
        # mapping.  It only captures block -> digest identities (never
        # the payload bytes), so a full-range scan touches the compact
        # mapping/index pages rather than streaming every 4 KiB blob
        # through process memory.  Payload integrity is checked per
        # block at delivery time in _run_fetch, where a snapshot-time or
        # later corruption both surface as read_error.  The transaction
        # ends (and its read mark disappears) before the request can wait
        # for any credit, so no WAL truncate is blocked.
        conn.execute('BEGIN')
        try:
            found = conn.execute(
                'SELECT id, sealed FROM image WHERE name=?',
                (image_name,)).fetchone()
            if found is None or conn.execute(
                    'SELECT 1 FROM replica_secondary WHERE image_id=? '
                    'AND promoted_seq IS NULL',
                    (found[0],)).fetchone() is not None:
                raise ImageError(f'unknown image: {image_name}')
            identifier = found[0]
            geometry = ImageStore.geometry(conn)
            if type(geometry) is not int or start + count > geometry:
                raise ImageError('range outside image')
            digests = {}
            layer = conn.execute(
                'SELECT base FROM image_layer WHERE image=?',
                (identifier,)).fetchone()
            if layer is None:
                rows = conn.execute('''
                    SELECT block, digest FROM mapping
                    WHERE image=? AND block>=? AND block<?
                ''', (identifier, start, start + count)).fetchall()
            else:
                rows = conn.execute('''
                    SELECT block, digest FROM mapping
                    WHERE image=? AND block>=? AND block<?
                ''', (layer[0], start, start + count)).fetchall()
                delta = conn.execute('''
                    SELECT block, digest FROM image_layer_delta
                    WHERE image=? AND block>=? AND block<?
                ''', (identifier, start, start + count)).fetchall()
                overrides = {block: digest for block, digest in delta}
                rows = [(block, digest) for block, digest in rows
                        if block not in overrides or overrides[block] is not None]
                rows += [(block, digest) for block, digest in delta
                         if digest is not None]
            digests = dict(rows)
        finally:
            conn.rollback()
        return ('opened', cid, number, 0, None, digests)

    def _run_fetch(self, spec):
        cid, number, seq, request, logical = spec
        conn = self.conn
        if conn is None:
            conn = self.conn = self._connect()
        digest = request.digests.get(logical)
        if digest is None:
            # Genuine implicit hole: zero block without a DB round trip.
            return ('data', cid, number, seq, None, (logical, ZERO))
        row = conn.execute('SELECT data FROM blob WHERE digest=?',
                           (digest,)).fetchone()
        if row is None:
            raise block_checksum_error()
        data = row[0]
        # A fault appearing after the snapshot also ends the request.
        verify_payload(digest, data)
        return ('data', cid, number, seq, None, (logical, data))


class ReadServer:
    """Listening Unix stream socket serving frozen-version image reads.

    Build with ``ReadServer(store_path, socket_path)`` then :meth:`start`;
    :meth:`close` stops accepting, closes every client connection and
    releases all slots.  Usable as a context manager.  The blocking
    convenience wrapper is :func:`serve_reads`.
    """

    # Maximum worker jobs outstanding for one request; bounds how much
    # block data a stalled peer can pin (in addition to its outbox cap).
    WINDOW = 4

    def __init__(self, store_path, socket_path):
        self.store = ImageStore(store_path)
        self.socket_path = Path(socket_path).absolute()
        # Geometry is fixed for a repository's lifetime, so read it once
        # up front; range validation then never needs a worker round trip.
        with closing(self.store.connect()) as meta:
            self.geometry = ImageStore.geometry(meta)
        self.selector = selectors.DefaultSelector()
        self.jobs = queue.Queue()
        self.results = queue.Queue()
        self._stop = threading.Event()
        self._closed = threading.Event()
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        self._listening = None
        self._thread = None
        self._workers = []
        self.conns = {}          # stable connection id -> _ReadConnection
        self._next_cid = 0
        self.active_total = 0

    # -- lifecycle -----------------------------------------------------
    def start(self):
        if self._thread is not None:
            return self
        self._bind()
        for _ in range(STREAM_MAX_ACTIVE_TOTAL):
            worker = _FetchWorker(self.store, self.jobs, self._post_result)
            worker.start()
            self._workers.append(worker)
        self.selector.register(self._wake_r, selectors.EVENT_READ, 'wake')
        self.selector.register(self._listening, selectors.EVENT_READ, 'listen')
        self._thread = threading.Thread(
            target=self._run, name='disk-forks-read-server', daemon=True)
        self._thread.start()
        return self

    def close(self):
        if self._closed.is_set():
            return
        self._closed.set()
        self._stop.set()
        self._poke()
        if self._thread is not None:
            self._thread.join(timeout=10)
        for _worker in self._workers:
            self.jobs.put(None)
        for worker in self._workers:
            worker.join(timeout=5)
        for fd in list(self.selector.get_map()):
            try:
                self.selector.unregister(fd)
            except (KeyError, ValueError):
                pass
        if self._listening is not None:
            try:
                self._listening.close()
            except OSError:
                pass
        for conn in list(self.conns.values()):
            try:
                conn.sock.close()
            except OSError:
                pass
        self.selector.close()
        for fd in (self._wake_r, self._wake_w):
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            self.socket_path.unlink()
        except FileNotFoundError:
            pass

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def _bind(self):
        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.socket_path.unlink()
        except FileNotFoundError:
            pass
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.setblocking(False)
        sock.bind(str(self.socket_path))
        sock.listen(STREAM_MAX_ACTIVE_TOTAL * 2)
        self._listening = sock

    # -- cross-thread plumbing ----------------------------------------
    def _poke(self):
        try:
            os.write(self._wake_w, b'\x00')
        except OSError:
            pass

    def _post_result(self, result):
        self.results.put(result)
        self._poke()

    # -- event loop ----------------------------------------------------
    def _run(self):
        while not self._stop.is_set():
            for key, events in self.selector.select(timeout=0.25):
                if key.data == 'wake':
                    self._drain_wake()
                elif key.data == 'listen':
                    self._accept()
                elif isinstance(key.data, _ReadConnection):
                    conn = key.data
                    try:
                        if events & selectors.EVENT_READ:
                            self._read(conn)
                            if conn.closed:
                                continue
                        if events & selectors.EVENT_WRITE:
                            self._flush(conn)
                    except Exception:
                        # A failure on one connection must never take
                        # down the event loop serving the others.
                        self._drop_connection(conn)
            try:
                self._collect_results()
                self._pump_all()
            except Exception:
                # Keep the service alive even if one pumping pass trips;
                # surface the fault rather than hiding it silently.
                traceback.print_exc()

    def _drain_wake(self):
        try:
            while os.read(self._wake_r, 4096):
                pass
        except OSError:
            pass

    def _accept(self):
        while True:
            try:
                sock, _addr = self._listening.accept()
            except BlockingIOError:
                return
            except OSError:
                return
            sock.setblocking(False)
            self._next_cid += 1
            conn = _ReadConnection(self._next_cid, sock)
            self.conns[conn.cid] = conn
            self.selector.register(sock, selectors.EVENT_READ, conn)

    def _drop_connection(self, conn):
        if conn.closed:
            return
        conn.closed = True
        try:
            self.selector.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        try:
            conn.sock.close()
        except OSError:
            pass
        self.conns.pop(conn.cid, None)
        # Disconnecting releases every slot the connection held.
        self.active_total -= sum(
            1 for request in conn.requests.values()
            if request.terminal is None)
        conn.requests.clear()
        conn.outbox.clear()

    def _read(self, conn):
        try:
            chunk = conn.sock.recv(65536)
        except BlockingIOError:
            return
        except OSError:
            self._drop_connection(conn)
            return
        if not chunk:
            self._drop_connection(conn)
            return
        conn.in_buffer.extend(chunk)
        self._parse_frames(conn)

    def _parse_frames(self, conn):
        buffer = conn.in_buffer
        while len(buffer) >= FRAME_HEADER.size:
            magic, version, frame_type, number, body_len = \
                FRAME_HEADER.unpack_from(buffer)
            # Fatal framing faults tear down only this connection.
            if (magic != STREAM_MAGIC or version != STREAM_VERSION
                    or body_len > STREAM_MAX_BODY):
                self._drop_connection(conn)
                return
            if len(buffer) < FRAME_HEADER.size + body_len:
                return  # rest of the frame has not arrived yet
            body = bytes(buffer[FRAME_HEADER.size:
                                FRAME_HEADER.size + body_len])
            del buffer[:FRAME_HEADER.size + body_len]
            self._dispatch(conn, frame_type, number, body_len, body)
            if conn.closed:
                return

    def _enqueue(self, conn, frame, *, tag, terminal):
        conn.outbox.append((frame, tag, terminal))
        try:
            # modify() defaults data=None and would detach the
            # connection object from its selector key; re-pass conn.
            self.selector.modify(
                conn.sock,
                selectors.EVENT_READ | selectors.EVENT_WRITE, conn)
        except (KeyError, ValueError):
            pass

    def _send_error(self, conn, number, word):
        self._enqueue(conn, _encode_frame(RESP_ERROR, number, word),
                      tag=None, terminal=False)

    def _dispatch(self, conn, frame_type, number, body_len, body):
        if number == 0:
            self._send_error(conn, 0, ERR_BAD_REQUEST)
            return
        if frame_type == FRAME_OPEN:
            self._handle_open(conn, number, body_len, body)
        elif frame_type == FRAME_CREDIT:
            self._handle_credit(conn, number, body_len, body)
        elif frame_type == FRAME_CANCEL:
            self._handle_cancel(conn, number, body_len)
        else:
            self._send_error(conn, number, ERR_BAD_REQUEST)

    # -- OPEN ----------------------------------------------------------
    def _handle_open(self, conn, number, body_len, body):
        if number in conn.requests:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        if body_len < OPEN_BODY_HEADER.size:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        start, count = OPEN_BODY_HEADER.unpack_from(body)
        name_bytes = body[OPEN_BODY_HEADER.size:]
        if not 1 <= count <= STREAM_MAX_BLOCKS or not name_bytes:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        # Geometry/range is a framing-level validity check, answered with
        # bad_request without occupying a slot or touching a worker.
        if start + count > self.geometry:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        try:
            image_name = name_bytes.decode('utf-8')
        except UnicodeDecodeError:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        # Names follow the store's own naming rule.
        if not 1 <= len(image_name) <= 128 or '\x00' in image_name:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        active_here = sum(1 for request in conn.requests.values()
                          if request.terminal is None)
        if (active_here >= STREAM_MAX_ACTIVE_PER_CONN
                or self.active_total >= STREAM_MAX_ACTIVE_TOTAL):
            # A rejected OPEN never occupies a slot.
            self._send_error(conn, number, ERR_BUSY)
            return
        request = _ReadRequest(number, start, count)
        conn.requests[number] = request
        self.active_total += 1
        self.jobs.put(('open', (conn.cid, number, request.next_seq,
                                image_name, start, count)))

    # -- CREDIT --------------------------------------------------------
    def _handle_credit(self, conn, number, body_len, body):
        if body_len != CREDIT_BODY.size:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        (amount,) = CREDIT_BODY.unpack(body)
        if amount == 0:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        request = conn.requests.get(number)
        if request is None or request.terminal is not None \
                or request.state == 'cancelled':
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        # Unused credit may never exceed the blocks still owed.
        if request.credit + amount > request.remaining():
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        request.credit += amount

    # -- CANCEL --------------------------------------------------------
    def _handle_cancel(self, conn, number, body_len):
        if body_len != 0:
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        request = conn.requests.get(number)
        if (request is None or request.terminal is not None
                or request.state not in ('opening', 'active', 'finishing')):
            self._send_error(conn, number, ERR_BAD_REQUEST)
            return
        if request.state == 'opening':
            # The snapshot job may already be running; remember the
            # cancellation and answer it when the job result lands.
            request.state = 'cancelled'
            return
        # Frames already fully or partly written cannot be recalled;
        # drop only frames that never started sending, then end with
        # CANCEL_ACK as the request's last frame.
        head_tagged = bool(conn.outbox
                           and conn.outbox[0][1] == number and conn.offset > 0)
        kept = []
        for index, entry in enumerate(conn.outbox):
            if entry[1] == number and not (index == 0 and head_tagged):
                continue
            kept.append(entry)
        conn.outbox = kept
        if not head_tagged:
            # The previous head was removed entirely, so any byte
            # offset recorded for it no longer applies.
            conn.offset = 0
        request.state = 'cancelled'
        request.pending.clear()
        self._enqueue(conn, _encode_frame(RESP_CANCEL_ACK, number),
                      tag=number, terminal=True)
        request.terminal = RESP_CANCEL_ACK

    # -- worker results ------------------------------------------------
    def _collect_results(self):
        while True:
            try:
                result = self.results.get_nowait()
            except queue.Empty:
                return
            kind = result[0]
            if kind == 'opened':
                _kind, cid, number, _seq, error_word, digests = result
                conn = self.conns.get(cid)
                if conn is None:
                    continue
                request = conn.requests.get(number)
                if request is None:
                    continue
                if request.state == 'cancelled':
                    self._enqueue(
                        conn, _encode_frame(RESP_CANCEL_ACK, number),
                        tag=number, terminal=True)
                    request.terminal = RESP_CANCEL_ACK
                    continue
                if error_word is not None:
                    self._terminate_with_error(conn, request, error_word)
                    continue
                request.digests = digests
                request.state = 'active'
                self._enqueue(conn, _encode_frame(RESP_OPENED, number),
                              tag=number, terminal=False)
            else:
                _kind, cid, number, seq, error_word, payload = result
                conn = self.conns.get(cid)
                if conn is None:
                    continue
                request = conn.requests.get(number)
                if request is None:
                    continue
                request.inflight -= 1
                if request.state == 'cancelled':
                    # Cancelled while the fetch was running: nothing of
                    # this result is ever sent; the ACK is already queued.
                    continue
                request.pending[seq] = (error_word, payload)
                self._drain_pending(conn, request)

    def _drain_pending(self, conn, request):
        # Emit DATA frames strictly in logical block order, regardless of
        # which worker finished first.
        while request.await_seq in request.pending:
            seq = request.await_seq
            error_word, payload = request.pending.pop(seq)
            request.await_seq += 1
            if error_word is not None:
                self._terminate_with_error(conn, request, error_word)
                return
            logical, data = payload
            frame = _encode_frame(
                RESP_DATA, request.number,
                DATA_HEADER.pack(logical) + data)
            self._enqueue(conn, frame, tag=request.number, terminal=False)
            request.delivered += 1
            if request.delivered == request.count:
                # Appended directly after the final DATA, so ordering is
                # guaranteed even with other requests' frames queued.
                request.state = 'dead'
                self._enqueue(conn,
                              _encode_frame(RESP_END, request.number),
                              tag=request.number, terminal=True)
                request.terminal = RESP_END

    def _terminate_with_error(self, conn, request, word):
        request.state = 'dead'
        request.pending.clear()
        self._enqueue(conn,
                      _encode_frame(RESP_ERROR, request.number, word),
                      tag=request.number, terminal=True)
        request.terminal = RESP_ERROR

    # -- credit-driven pumping ----------------------------------------
    def _pump_all(self):
        conns = [conn for conn in self.conns.values() if not conn.closed]
        if not conns:
            return
        budget = PUMP_FRAME_BUDGET_PER_PASS
        rotated = 0
        while budget > 0 and rotated < len(conns):
            progressed = False
            for conn in conns:
                if conn.closed:
                    continue
                if conn.outbox_bytes() >= CONN_OUTBOX_SOFT_LIMIT:
                    continue
                if self._pump_conn(conn):
                    progressed = True
                    budget -= 1
                    if budget <= 0:
                        break
            if not progressed:
                rotated += 1
            else:
                rotated = 0

    def _pump_conn(self, conn):
        # Round-robin so one greedy request cannot starve its neighbour.
        numbers = list(conn.requests)
        if not numbers:
            return False
        for offset in range(len(numbers)):
            index = (conn.rr_cursor + offset) % len(numbers)
            request = conn.requests[numbers[index]]
            if request.state != 'active':
                continue
            if (request.credit <= 0 or request.cursor >= request.count
                    or request.inflight >= self.WINDOW):
                continue
            if conn.outbox_bytes() >= CONN_OUTBOX_SOFT_LIMIT:
                return False
            conn.rr_cursor = (index + 1) % len(numbers)
            logical = request.start + request.cursor
            seq = request.next_seq
            request.next_seq += 1
            request.cursor += 1
            request.credit -= 1
            request.inflight += 1
            if request.cursor == request.count:
                request.state = 'finishing'
            self.jobs.put(('data', (conn.cid, request.number, seq,
                                    request, logical)))
            return True
        return False

    # -- writes --------------------------------------------------------
    def _flush(self, conn):
        while conn.outbox:
            frame, tag, terminal = conn.outbox[0]
            view = memoryview(frame)[conn.offset:]
            try:
                written = conn.sock.send(view)
            except BlockingIOError:
                return
            except OSError:
                self._drop_connection(conn)
                return
            conn.offset += written
            if conn.offset < len(frame):
                return
            conn.outbox.pop(0)
            conn.offset = 0
            if terminal:
                self._release_after_terminal(conn, tag)
        try:
            self.selector.modify(conn.sock, selectors.EVENT_READ, conn)
        except (KeyError, ValueError):
            pass

    def _release_after_terminal(self, conn, number):
        # The slot stays occupied until the terminal frame has been
        # fully written; only now may the request number be reused.
        request = conn.requests.pop(number, None)
        if request is not None and request.terminal is not None:
            self.active_total -= 1


def serve_reads(store_path, socket_path):
    """Serve frozen-version image reads on a Unix stream socket.

    ``store_path`` names an existing repository and ``socket_path`` the
    filesystem location of the Unix-domain stream socket to bind.  The
    call runs the service (installing SIGINT/SIGTERM handlers when called
    from the main thread) until stopped; for an embedded, programmatically
    stoppable service use :class:`ReadServer` as a context manager.

    Each accepted ``OPEN`` is pinned to one committed read version taken
    in a transaction that finishes immediately, so concurrent editors in
    other processes keep committing and truncating the WAL while long
    reads pause for credits.
    """
    server = ReadServer(store_path, socket_path)
    server.start()
    if threading.current_thread() is threading.main_thread():
        def _handle(_signum, _frame):
            server._stop.set()
            server._poke()
        for signum in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(signum, _handle)
            except (ValueError, OSError):
                pass
    try:
        while not server._stop.wait(0.25):
            pass
    finally:
        server.close()
    return server


# ----------------------------------------------------------------------
# Cross-site exchange package protocol.
#
# Catalog binary layout (all integers unsigned big endian):
#   magic        8s  b'IMGXCHG1'
#   version      H   = 1
#   block_size   I   = 4096
#   geometry     I   logical blocks per volume (<= 8192)
#   volume_count H   (1..4)
#   per volume:
#     name_len   H, name UTF-8
#     geometry x I  content id, or EXCHANGE_HOLE (0xffffffff) for a hole
#   content_count I
#   per content:
#     digest     32s SHA-256 identity of the full 4 KiB block
#     placement_count H
#     per placement: part I, offset I (byte start inside that part)
#   part_count I
#   per part: part I, length I (actual packed byte length, 1..32768)
#
# The catalog travels over an independent intact channel and is at most
# 4 MiB; data pieces are the only medium assumed to lose, truncate or
# miswrite bytes.  A content may list several placements (copies); the
# reader tries every available placement and accepts the first whose
# extracted 4 KiB re-hashes to the catalog identity.
# ----------------------------------------------------------------------
EXCHANGE_MAGIC = b'IMGXCHG1'
EXCHANGE_VERSION = 1
EXCHANGE_MAX_VOLUMES = 4
EXCHANGE_MAX_GEOMETRY = 8192
EXCHANGE_READ_MAX_BLOCKS = 8
EXCHANGE_MAX_PIECE_BYTES = 32768
EXCHANGE_MAX_PIECES = 8192
EXCHANGE_CATALOG_MAX_BYTES = 4 * 1024 * 1024
EXCHANGE_READ_MAX_GETS = 16
EXCHANGE_READ_MAX_BYTES = 512 * 1024
EXCHANGE_HOLE = 0xFFFFFFFF
EXCHANGE_BLOCKS_PER_PIECE = EXCHANGE_MAX_PIECE_BYTES // BLOCK_SIZE
assert len(EXCHANGE_MAGIC) == 8 and EXCHANGE_BLOCKS_PER_PIECE == 8
_EXCHANGE_HEADER = struct.Struct('>HII')
_EXCHANGE_U16 = struct.Struct('>H')
_EXCHANGE_U32 = struct.Struct('>I')


class ExchangeCatalog:
    """Parsed exchange catalog.

    ``volumes`` maps a UTF-8 volume name to a list of ``geometry`` content
    ids (or :data:`EXCHANGE_HOLE`).  ``contents[cid]`` is
    ``(digest, ((part, offset), ...))`` and ``parts`` maps part id to its
    expected packed length.
    """

    __slots__ = ('geometry', 'volumes', 'contents', 'parts')

    def __init__(self, geometry, volumes, contents, parts):
        self.geometry = geometry
        self.volumes = volumes
        self.contents = contents
        self.parts = parts


class _CatalogCursor:
    def __init__(self, raw):
        self.raw = raw
        self.pos = 0

    def take(self, size):
        if size < 0 or self.pos + size > len(self.raw):
            raise ImageError('exchange catalog is corrupt: truncated')
        chunk = self.raw[self.pos:self.pos + size]
        self.pos += size
        return chunk

    def u16(self):
        return _EXCHANGE_U16.unpack(self.take(2))[0]

    def u32(self):
        return _EXCHANGE_U32.unpack(self.take(4))[0]


def encode_exchange_catalog(geometry, volume_maps, contents, part_lengths):
    """Serialise an exchange catalog (see the layout above)."""
    out = bytearray()
    out += EXCHANGE_MAGIC
    out += _EXCHANGE_HEADER.pack(EXCHANGE_VERSION, BLOCK_SIZE, geometry)
    out += _EXCHANGE_U16.pack(len(volume_maps))
    for name, block_map in volume_maps:
        name_bytes = name.encode('utf-8')
        if not 1 <= len(name_bytes) <= 128 or b'\x00' in name_bytes:
            raise ImageError('invalid exchange volume name')
        out += _EXCHANGE_U16.pack(len(name_bytes))
        out += name_bytes
        for cid in block_map:
            out += _EXCHANGE_U32.pack(cid)
    out += _EXCHANGE_U32.pack(len(contents))
    for digest, placements in contents:
        if len(digest) != DIGEST_SIZE or not placements:
            raise ImageError('exchange catalog: bad content entry')
        out += digest
        out += _EXCHANGE_U16.pack(len(placements))
        for part, offset in placements:
            out += _EXCHANGE_U32.pack(part)
            out += _EXCHANGE_U32.pack(offset)
    out += _EXCHANGE_U32.pack(len(part_lengths))
    for part, length in part_lengths.items():
        out += _EXCHANGE_U32.pack(part)
        out += _EXCHANGE_U32.pack(length)
    return bytes(out)


def decode_exchange_catalog(catalog):
    """Parse and fully cross-validate a catalog bytes object.

    Every structural problem raises :class:`ImageError`; callers never see
    :class:`struct.error` or :class:`IndexError` from a malformed catalog.
    """
    if isinstance(catalog, bytes):
        raw = catalog
    elif isinstance(catalog, (bytearray, memoryview)):
        raw = bytes(catalog)
    else:
        raise ImageError('invalid exchange catalog')

    minimum = len(EXCHANGE_MAGIC) + _EXCHANGE_HEADER.size + 2
    if len(raw) < minimum:
        raise ImageError('exchange catalog is corrupt: too short')
    cursor = _CatalogCursor(raw)
    if cursor.take(len(EXCHANGE_MAGIC)) != EXCHANGE_MAGIC:
        raise ImageError('exchange catalog is corrupt: bad magic')
    version, block_size, geometry = _EXCHANGE_HEADER.unpack(cursor.take(
        _EXCHANGE_HEADER.size))
    if version != EXCHANGE_VERSION or block_size != BLOCK_SIZE:
        raise ImageError('exchange catalog is corrupt: unsupported version')
    if (type(geometry) is not int
            or not 1 <= geometry <= EXCHANGE_MAX_GEOMETRY):
        raise ImageError('exchange catalog is corrupt: bad geometry')

    volume_count = cursor.u16()
    if not 1 <= volume_count <= EXCHANGE_MAX_VOLUMES:
        raise ImageError('exchange catalog is corrupt: bad volume count')
    volumes = {}
    for _ in range(volume_count):
        name_len = cursor.u16()
        if not 1 <= name_len <= 128:
            raise ImageError('exchange catalog is corrupt: bad volume name '
                             'length')
        try:
            name = cursor.take(name_len).decode('utf-8')
        except UnicodeDecodeError as exc:
            raise ImageError(
                'exchange catalog is corrupt: bad volume name') from exc
        if '\x00' in name or name in volumes:
            raise ImageError('exchange catalog is corrupt: duplicate or '
                             'invalid volume name')
        block_map = [cursor.u32() for _ in range(geometry)]
        volumes[name] = block_map

    content_count = cursor.u32()
    max_contents = EXCHANGE_MAX_VOLUMES * EXCHANGE_MAX_GEOMETRY
    if content_count > max_contents:
        raise ImageError('exchange catalog is corrupt: too many contents')
    contents = []
    for _ in range(content_count):
        digest = cursor.take(DIGEST_SIZE)
        placement_count = cursor.u16()
        if not 1 <= placement_count <= 16:
            raise ImageError('exchange catalog is corrupt: bad placement '
                             'count')
        placements = tuple((cursor.u32(), cursor.u32())
                           for _ in range(placement_count))
        contents.append((digest, placements))

    part_count = cursor.u32()
    if part_count > EXCHANGE_MAX_PIECES:
        raise ImageError('exchange catalog is corrupt: too many parts')
    parts = {}
    for _ in range(part_count):
        part = cursor.u32()
        length = cursor.u32()
        if not 1 <= length <= EXCHANGE_MAX_PIECE_BYTES:
            raise ImageError('exchange catalog is corrupt: bad part length')
        if part in parts:
            raise ImageError('exchange catalog is corrupt: duplicate part')
        parts[part] = length

    if cursor.pos != len(raw):
        raise ImageError('exchange catalog is corrupt: trailing bytes')

    # Cross-reference every logical block and every placement.
    for block_map in volumes.values():
        for cid in block_map:
            if cid != EXCHANGE_HOLE and cid >= content_count:
                raise ImageError(
                    'exchange catalog is corrupt: block references an '
                    'unknown content')
    for cid, (_digest, placements) in enumerate(contents):
        seen_parts = set()
        for part, offset in placements:
            if part not in parts:
                raise ImageError(
                    'exchange catalog is corrupt: placement references an '
                    'unknown part')
            if offset % BLOCK_SIZE != 0:
                raise ImageError(
                    'exchange catalog is corrupt: unaligned placement')
            if offset + BLOCK_SIZE > parts[part]:
                raise ImageError(
                    'exchange catalog is corrupt: placement runs past the '
                    'end of its part')
            if part in seen_parts:
                raise ImageError(
                    'exchange catalog is corrupt: duplicate placement')
            seen_parts.add(part)
    return ExchangeCatalog(geometry, volumes, contents, parts)


class _ExchangePieceFetcher:
    """Cache one ``get`` result per part and count the receive budget.

    A part is fetched at most once per logical read/install call, so a
    query of at most eight blocks (each backed by one placement in a
    pack produced here) never issues more than eight gets or receives
    more than eight full 32 KiB pieces.
    """

    _MISSING = object()

    def __init__(self, get, max_calls=None, max_bytes=None):
        self.get = get
        self.max_calls = max_calls
        self.max_bytes = max_bytes
        self.cache = {}
        self.calls = 0
        self.bytes_received = 0

    def fetch(self, part):
        cached = self.cache.get(part, self._MISSING)
        if cached is not self._MISSING:
            return cached
        if self.max_calls is not None and self.calls >= self.max_calls:
            raise ImageError(
                f'exchange read exceeded the {EXCHANGE_READ_MAX_GETS} '
                f'get-call budget')
        self.calls += 1
        data = self.get(part)
        if data is None:
            normalized = None
        elif isinstance(data, bytes):
            normalized = data
        elif isinstance(data, (bytearray, memoryview)):
            normalized = bytes(data)
        else:
            raise ImageError(
                'exchange get(part) must return bytes or None')
        if normalized is not None:
            self.bytes_received += len(normalized)
            if (self.max_bytes is not None
                    and self.bytes_received > self.max_bytes):
                raise ImageError(
                    f'exchange read exceeded the '
                    f'{EXCHANGE_READ_MAX_BYTES} received-byte budget')
        self.cache[part] = normalized
        return normalized


def _verify_exchange_content(cat, cid, fetcher):
    """Return the verified 4 KiB block for ``cid`` or ``None``.

    Every listed placement (available copy) is tried in order; a missing
    part, a short slice or a digest mismatch simply moves to the next
    copy.  Returns ``None`` only when no available copy verifies.
    """
    digest, placements = cat.contents[cid]
    for part, offset in placements:
        piece = fetcher.fetch(part)
        if piece is None:
            continue
        block = piece[offset:offset + BLOCK_SIZE]
        if (len(block) == BLOCK_SIZE
                and digest_of(block) == digest):
            return bytes(block)
    return None


def _collect_exchange_volume(cat, get, block_map):
    """Fetch and verify every distinct content of one catalog volume.

    Returns ``{content_id: verified_block_bytes}``.  Raises
    :class:`ImageError` containing ``incomplete volume`` when any
    referenced non-zero content has no verifiable copy.
    """
    needed = []
    seen = set()
    for cid in block_map:
        if cid != EXCHANGE_HOLE and cid not in seen:
            seen.add(cid)
            needed.append(cid)
    fetcher = _ExchangePieceFetcher(get)
    verified = {}
    failed = []
    for cid in needed:
        block = _verify_exchange_content(cat, cid, fetcher)
        if block is None:
            failed.append(cid)
        else:
            verified[cid] = block
    if failed:
        raise ImageError(
            f'incomplete volume: {len(failed)} of {len(needed)} non-zero '
            f'content block(s) could not be verified from the exchange '
            f'medium (failed content ids: {failed[:8]}'
            f'{"..." if len(failed) > 8 else ""})')
    return verified


def read_exchange(catalog, get, name, start, count):
    """Read 1..8 consecutive logical blocks of a catalog volume.

    No source repository is opened.  ``get(part)`` returns the bytes
    actually received for a data piece (or ``None`` when the part is
    missing).  Returns a tuple of ``count`` entries in ascending block
    order: a verified non-zero block is its full 4 KiB of bytes, a hole
    is :data:`disk_forks.ZERO`, and a non-zero block for which every
    available placement fails verification is ``None``.  Failures in
    unrelated pieces never affect verifiable positions.

    At most :data:`EXCHANGE_READ_MAX_GETS` ``get`` calls and
    :data:`EXCHANGE_READ_MAX_BYTES` received bytes (re-fetches counted)
    are used per call.  Unknown volumes, out-of-range ranges and illegal
    parameters raise :class:`ImageError`.  Restoring a healthy medium and
    calling again returns the correct blocks.
    """
    cat = decode_exchange_catalog(catalog)
    if not callable(get):
        raise ImageError('read_exchange get must be callable')
    if type(name) is not str:
        raise ImageError('invalid exchange volume name')
    block_map = cat.volumes.get(name)
    if block_map is None:
        raise ImageError(f'unknown exchange volume: {name}')
    check_range(cat.geometry, start, count)
    if count > EXCHANGE_READ_MAX_BLOCKS:
        raise ImageError(
            f'read_exchange supports at most '
            f'{EXCHANGE_READ_MAX_BLOCKS} consecutive blocks per call')

    fetcher = _ExchangePieceFetcher(
        get, max_calls=EXCHANGE_READ_MAX_GETS,
        max_bytes=EXCHANGE_READ_MAX_BYTES)
    result = []
    for index in range(count):
        cid = block_map[start + index]
        if cid == EXCHANGE_HOLE:
            result.append(ZERO)
        else:
            result.append(_verify_exchange_content(cat, cid, fetcher))
    return tuple(result)

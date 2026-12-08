"""Sparse repair images with immutable checkpoints and writable forks."""
from contextlib import closing, contextmanager
import hashlib
from pathlib import Path
import sqlite3

BLOCK_SIZE = 4096
ZERO = bytes(BLOCK_SIZE)
MAX_READ = 1024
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
'''


class ImageError(ValueError):
    pass


def check_range(size, start, count):
    if (type(start) is not int or type(count) is not int or start < 0 or count < 1
            or start + count > size):
        raise ImageError('range outside image')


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

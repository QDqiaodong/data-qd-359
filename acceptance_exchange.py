"""End-to-end acceptance walkthrough for the cross-site exchange pack.

Reproduces the acceptance scenario from the task specification:

* Four 8,192-block sealed volumes sharing the same 4,096 incompressible
  contents, each with 1,024 volume-unique contents and holes elsewhere.
  All data pieces plus the catalog stay within 36 MiB.
* With only one healthy region's piece reachable, that region and its
  adjacent holes read correctly while another volume's unique region
  reports unverifiable positions.
* Equal-length miswrite and truncation pinpoint the failed positions;
  swapping the healthy medium back restores the original bytes.
* On a small pack, an ordinary edit commits to the receiver while an
  install is paused inside get(); the target is unreadable until the
  pause is released and the sealed bytes then match.
* Same-name preemptive creation, selected-volume missing-piece failure,
  and replenish-and-retry all behave as specified.

Run:  python3 -B acceptance_exchange.py
"""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import struct
import subprocess
import sys
import threading
import time

PROJECT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_DIR))

from disk_forks import (BLOCK_SIZE, ImageError, ImageStore, ZERO,  # noqa: E402
                        read_exchange)


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print(f'  ok: {message}')


def incompressible(seed):
    """One high-entropy 4 KiB block: 128 distinct SHA-256 digests."""
    return b''.join(hashlib.sha256(struct.pack('>II', seed, i)).digest()
                    for i in range(128))


def counting_get(medium):
    box = {'calls': 0, 'bytes': 0}

    def get(part):
        box['calls'] += 1
        data = medium.get(part)
        if data is not None:
            box['bytes'] += len(data)
        return data

    get.box = box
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


def build_big_sender(tmp):
    db = tmp / 'sender-big.sqlite'
    geometry = 8192
    store = ImageStore.initialize(db, geometry)
    shared = [incompressible(1000 + i) for i in range(4096)]
    unique = {v: [incompressible(7000 + v * 2000 + j)
                  for j in range(1024)] for v in range(4)}
    for v in range(4):
        work = f'w{v}'
        store.create(work)
        with store.edit(work) as editor:
            for i, data in enumerate(shared):
                editor.write(i, data)          # blocks 0..4095 shared
            for j, data in enumerate(unique[v]):
                editor.write(6000 + j, data)   # blocks 6000..7023 unique
        store.checkpoint(work, f'vol{v}')
    return store, db, geometry, shared, unique


def big_pack_and_reads(tmp):
    print('[1] Building four 8192-block sealed volumes ...')
    src, src_db, geometry, shared, unique = build_big_sender(tmp)
    names = [f'vol{v}' for v in range(4)]

    pieces = {}
    put_parts = []

    def put(part, data):
        assert type(part) is int and part >= 0 and part not in pieces
        assert isinstance(data, bytes) and 1 <= len(data) <= 32768
        pieces[part] = data
        put_parts.append(part)

    started = time.monotonic()
    catalog = src.pack_exchange(names, put)
    print(f'  pack took {time.monotonic() - started:.1f}s')

    catalog_size = len(catalog)
    data_bytes = sum(len(data) for data in pieces.values())
    total = data_bytes + catalog_size
    check(catalog_size <= 4 * 1024 * 1024,
          f'catalog is {catalog_size} bytes (<= 4 MiB)')
    check(total <= 36 * 1024 * 1024,
          f'all pieces + catalog = {total} bytes '
          f'({total / 1048576:.2f} MiB <= 36 MiB)')
    check(data_bytes == 8192 * BLOCK_SIZE,
          f'unique payload is exactly 8192 x 4 KiB = {data_bytes}')
    check(len(pieces) == 1024, f'1024 pieces (got {len(pieces)})')
    check(put_parts == list(range(1024)), 'part ids are unique contiguous non-negative ints')
    check(all(1 <= len(d) <= 32768 for d in pieces.values()),
          'every piece is 1..32768 bytes')

    print('[2] Reachable healthy region plus adjacent holes ...')
    # Blocks 4092..4095 are shared S_4092..S_4095 (all in piece 511);
    # blocks 4096..4099 are the gap hole region.
    restricted = {511: pieces[511]}
    get = counting_get(restricted)
    result = read_exchange(catalog, get, 'vol0', 4092, 8)
    check(result[:4] == tuple(shared[4092:4096]),
          'four healthy shared blocks return exact bytes from piece 511')
    check(result[4:] == (ZERO,) * 4, 'adjacent holes return all-zero blocks')
    check(get.box['calls'] == 1 and get.box['bytes'] == 32768,
          f'one 32 KiB fetch (calls={get.box["calls"]}, '
          f'bytes={get.box["bytes"]})')
    check(get.box['calls'] <= 16 and get.box['bytes'] <= 512 * 1024,
          'read call stays inside the 16-get / 512 KiB budget')

    get0 = counting_get({})
    result = read_exchange(catalog, get0, 'vol2', 4100, 8)
    check(result == (ZERO,) * 8 and get0.box['calls'] == 0,
          'hole-only range reads zeros with no get calls')

    print('[3] Unreachable unique region reports unverifiable positions ...')
    get = counting_get(restricted)
    result = read_exchange(catalog, get, 'vol2', 6000, 8)
    check(all(block is None for block in result),
          'vol2 unique blocks 6000..6007 (piece 768 absent) -> None')
    result = read_exchange(catalog, counting_get(restricted), 'vol3', 6500, 8)
    check(all(block is None for block in result),
          'vol3 unique region (piece 828) absent -> None')

    print('[4] Equal-length miswrite pinpoints failure positions ...')
    corrupted = dict(pieces)
    bad = b''.join(
        hashlib.sha256(struct.pack('>II', 768, i)).digest()
        for i in range(1024))
    check(len(bad) == 32768 and bad != pieces[768],
          'equal-length replacement prepared for piece 768')
    corrupted[768] = bad

    # Range 6007..6014 straddles pieces 768 (block 6007, last slot) and
    # 769 (blocks 6008..6014).
    result = read_exchange(catalog, counting_get(corrupted),
                           'vol2', 6007, 8)
    check(result[0] is None, 'block 6007 in miswritten piece -> None')
    expected_neighbours = src.read('vol2', 6008, 7)
    check(b''.join(result[1:]) == expected_neighbours,
          'blocks in the healthy neighbouring piece still verify exactly')
    check(result[1] == unique[2][8] and result[7] == unique[2][14],
          'neighbour positions carry the volume-unique originals')

    result = read_exchange(catalog, counting_get(corrupted),
                           'vol2', 6000, 8)
    check(all(block is None for block in result),
          'all blocks of the miswritten piece -> None')
    result = read_exchange(catalog, counting_get(corrupted),
                           'vol0', 0, 8)
    check(result == tuple(shared[:8]),
          'fault in one piece cannot turn a healthy position into None')

    print('[5] Swap back to the healthy medium ...')
    result = read_exchange(catalog, counting_get(pieces), 'vol2', 6000, 8)
    check(result == tuple(unique[2][:8]),
          'miswrite failure positions return original bytes after restore')
    result = read_exchange(catalog, counting_get(pieces), 'vol2', 6007, 8)
    check(b''.join(result) == src.read('vol2', 6007, 8),
          'mixed-boundary range fully correct after restore')

    print('[6] Truncated piece pinpoints positions, then restore ...')
    truncated = dict(pieces)
    truncated[769] = pieces[769][:BLOCK_SIZE]  # only the first slot survives
    result = read_exchange(catalog, counting_get(truncated), 'vol2', 6008, 8)
    check(result[0] == unique[2][8],
          'truncated piece: intact first block still verifies')
    check(all(block is None for block in result[1:]),
          'blocks whose slices are truncated -> None')

    severe = dict(pieces)
    severe[768] = pieces[768][:123]
    result = read_exchange(catalog, counting_get(severe), 'vol2', 6000, 8)
    check(all(block is None for block in result),
          'severely truncated piece makes every its block unverifiable')

    result = read_exchange(catalog, counting_get(pieces), 'vol2', 6008, 8)
    check(result == tuple(unique[2][8:16]),
          'truncation failure positions return original bytes after restore')

    print('[7] Install the complete big volume into a fresh receiver ...')
    dst_db = tmp / 'receiver-big.sqlite'
    dst = ImageStore.initialize(dst_db, geometry)
    installed = dst.install_exchange(
        catalog, counting_get(pieces), 'vol2', 'restored-vol2')
    check(installed == geometry, f'install returns {geometry} blocks')
    identical = True
    for start in range(0, geometry, 1024):
        count = min(1024, geometry - start)
        if dst.read('restored-vol2', start, count) != \
                src.read('vol2', start, count):
            identical = False
            break
    check(identical, 'all 8,192 installed blocks equal the source volume')
    with closing(dst.connect()) as conn:
        sealed = conn.execute(
            "SELECT sealed FROM image WHERE name='restored-vol2'").fetchone()[0]
    check(sealed == 1, 'installed image is sealed (read-only checkpoint)')
    result = read_exchange(catalog, counting_get(pieces), 'vol2', 7000, 8)
    check(result == tuple(unique[2][1000:1008]),
          'catalog reads at the unique tail match the installed bytes')
    return catalog, pieces


def small_pack_saga(tmp):
    print('[8] Small pack: paused install, concurrent edit, race, retry ...')
    src_db = tmp / 'small-src.sqlite'
    dst_db = tmp / 'small-dst.sqlite'
    geometry = 32
    src = ImageStore.initialize(src_db, geometry)
    contents = [incompressible(9000 + i) for i in range(4)]
    unique = incompressible(9500)
    src.create('work-src')
    with src.edit('work-src') as editor:
        for i, data in enumerate(contents):
            editor.write(i, data)
        editor.write(10, unique)
    src.checkpoint('work-src', 'svol')

    pieces = {}
    catalog = src.pack_exchange(
        ['svol'], lambda part, data: pieces.__setitem__(part, data))
    check(len(pieces) == 1 and len(pieces[0]) == 5 * BLOCK_SIZE,
          'small pack is one 20 KiB piece with five contents')

    dst = ImageStore.initialize(dst_db, geometry)
    dst.create('work')
    driver = tmp / 'edit_driver.py'
    driver.write_text(EDIT_DRIVER)

    # --- Pause inside the first get; a real subprocess edits the repo. ---
    entered = threading.Event()
    release = threading.Event()
    box = {}

    def pausing_get(part):
        if not getattr(pausing_get, 'fired', False):
            pausing_get.fired = True
            entered.set()
            release.wait(20)
        return pieces.get(part)

    def install_thread(target, get, result_box):
        try:
            result_box['value'] = dst.install_exchange(
                catalog, get, 'svol', target)
        except Exception as exc:  # noqa: BLE001
            result_box['error'] = exc

    box = {}
    thread = threading.Thread(
        target=install_thread, args=('small-restored', pausing_get, box))
    thread.start()
    check(entered.wait(20), 'install reached the paused get')

    fresh = ImageStore(dst_db)
    try:
        fresh.read('small-restored', 0, 1)
        check(False, 'target readable before install commit')
    except ImageError:
        check(True, 'target name cannot be read while install is fetching')

    proc = subprocess.run(
        [sys.executable, '-B', '-I', str(driver), str(dst_db),
         'work', '4', '85'],
        capture_output=True, text=True, timeout=30)
    check(proc.returncode == 0 and 'EDITED' in proc.stdout,
          f'concurrent subprocess edit commits during the pause '
          f'(rc={proc.returncode} {proc.stderr.strip()[:120]})')
    check(dst.read('work', 4) == bytes([85]) * BLOCK_SIZE,
          'concurrent edit bytes visible')

    release.set()
    thread.join(20)
    check(not thread.is_alive(), 'paused install completes after release')
    check(box.get('value') == geometry and 'error' not in box,
          f'paused install succeeds: {box}')
    check(dst.read('small-restored', 0, geometry)
          == src.read('svol', 0, geometry),
          "released install's sealed bytes match the source volume")
    check(dst.read('work', 4) == bytes([85]) * BLOCK_SIZE,
          'the concurrent ordinary edit survived the install')

    # --- Same-name preemptive creation wins; the loser preserves it. ---
    race_entered = threading.Event()
    race_release = threading.Event()
    race_box = {}

    def race_get(part):
        if not getattr(race_get, 'fired', False):
            race_get.fired = True
            race_entered.set()
            race_release.wait(20)
        return pieces.get(part)

    race_thread = threading.Thread(
        target=install_thread, args=('race', race_get, race_box))
    race_thread.start()
    check(race_entered.wait(20), 'race install reached the paused get')
    race_marker = bytes([0x66]) * BLOCK_SIZE
    dst.create('race')
    with dst.edit('race') as editor:
        editor.write(2, race_marker)
    race_release.set()
    race_thread.join(20)
    check(not race_thread.is_alive(), 'race install finishes')
    check(isinstance(race_box.get('error'), ImageError)
          and 'already exists' in str(race_box['error']),
          f'preempted same target name raises ImageError: '
          f'{race_box.get("error")}')
    check(dst.read('race', 2) == race_marker,
          'the preempting image and its marker are preserved')
    check(dst.read('race', 0) == ZERO,
          'preempting image other blocks stay as the creator left them')

    # --- Selected volume missing pieces -> incomplete volume. ---
    try:
        dst.install_exchange(catalog, lambda part: None, 'svol', 'missing')
        check(False, 'install with all pieces missing must fail')
    except ImageError as exc:
        check('incomplete volume' in str(exc),
              f'missing pieces raise "incomplete volume": '
              f'{str(exc)[:80]}')
    try:
        ImageStore(dst_db).read('missing', 0, 1)
        check(False, 'failed install left a visible target')
    except ImageError:
        check(True, 'failed install creates no target image')

    # --- Replenish the medium and reinstall the same target name. ---
    result = dst.install_exchange(
        catalog, lambda part: pieces.get(part), 'svol', 'missing')
    check(result == geometry, 'replenished reinstall returns block count')
    check(dst.read('missing', 0, geometry)
          == src.read('svol', 0, geometry),
          'reinstalled volume bytes are correct after replenishment')
    # Ordinary reads and edits on the receiver keep working.
    with dst.edit('work') as editor:
        editor.write(6, bytes([0x11]) * BLOCK_SIZE)
    check(dst.read('work', 6) == bytes([0x11]) * BLOCK_SIZE,
          'ordinary edit still works after all install attempts')


def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        big_pack_and_reads(tmp)
        small_pack_saga(tmp)
    print('\nALL ACCEPTANCE CHECKS PASSED')


if __name__ == '__main__':
    main()

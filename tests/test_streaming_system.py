"""
System regression tests for streaming reads on a mounted filesystem.

These tests exercise the FUSE mount path (open/read/seek/reopen) to ensure
streaming stays healthy under sustained reads and does not regress to the
"first chunk then failure" behavior.
"""

import errno
import hashlib
from contextlib import ExitStack
import json
import logging
import queue
import os
import shutil
import subprocess
import tempfile
import threading
import time
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from fuse import FuseOSError

from storage.backends.local import LocalBackend
from storage.cache_metadata import PREFIX_XATTR
from storage.control import canonical_mountpoint
from storage.fs import StorageFS
from tests.fuse_mount import run_fuse, stop_fuse

CONTROL_REQUEST_TIMEOUT = 30


# Only a backstop for a test that never releases a held read: the test and
# tearDown release it explicitly, so a slow host never sees the hold expire.
HELD_READ_SAFETY_TIMEOUT = 600.0
# Upper bounds on one step of the mounted control test (a CLI run, the
# reader subprocess answering, the background read being entered): a slow
# host waits longer, a broken one still fails well inside the backstop.
MOUNTED_STEP_TIMEOUT = 120.0

# Opens argv[1], reads argv[2] bytes and prints "ready <sha256>"; then, for
# each "OFFSET COUNT" line on stdin, prints the sha256 of those bytes. Holds
# the handle until stdin closes, then closes it and prints "closed". FUSE
# data is read in this subprocess, never in the process serving the mount.
_HELD_READER = r"""
import hashlib, os, sys

def read_exact(fd, offset, count):
    data = bytearray()
    while len(data) < count:
        chunk = os.pread(fd, count - len(data), offset + len(data))
        if not chunk:
            break
        data += chunk
    return bytes(data)

fd = os.open(sys.argv[1], os.O_RDONLY)
print("ready", hashlib.sha256(read_exact(fd, 0, int(sys.argv[2]))).hexdigest(), flush=True)
for line in iter(sys.stdin.readline, ""):
    offset, count = map(int, line.split())
    print(hashlib.sha256(read_exact(fd, offset, count)).hexdigest(), flush=True)
os.close(fd)
print("closed", flush=True)
"""


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class HeldReader:
    """A reader of a mounted file in a subprocess, holding it open until close().

    `release` (the backend's release_held_reads) is called before the child
    is killed, so a member read the test holds cannot keep it in the kernel.
    Every wait is bounded by MOUNTED_STEP_TIMEOUT.
    """

    def __init__(self, path: Path, count: int, release=None):
        self._release = release
        self._process = subprocess.Popen(
            [sys.executable, "-I", "-c", _HELD_READER, os.fsencode(path), str(count)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )
        # From here on, any failure (readiness included) reaps the child.
        try:
            self._lines = queue.Queue()
            threading.Thread(target=self._pump, daemon=True).start()
            word, self.first_digest = self._line().split()
            if word != "ready":
                raise AssertionError(f"reader said {word!r}")
        except BaseException:
            self.kill()
            raise

    def _pump(self):
        for line in self._process.stdout:
            self._lines.put(line.strip())
        self._lines.put(None)

    def _line(self) -> str:
        try:
            line = self._lines.get(timeout=MOUNTED_STEP_TIMEOUT)
        except queue.Empty:
            raise AssertionError("mounted file reader did not answer") from None
        if line is None:
            raise AssertionError(f"mounted file reader exited with {self._reap()}")
        return line

    def _reap(self):
        try:
            return self._process.wait(timeout=MOUNTED_STEP_TIMEOUT)
        except subprocess.TimeoutExpired:
            raise AssertionError("mounted file reader did not exit") from None

    def read_digest(self, offset: int, count: int) -> str:
        self._process.stdin.write(f"{offset} {count}\n")
        self._process.stdin.flush()
        return self._line()

    def close(self):
        """Close the handle (by closing stdin) and wait for the reader to exit."""
        try:
            if self._process.poll() is None and not self._process.stdin.closed:
                self._process.stdin.close()
                if self._line() != "closed":
                    raise AssertionError("mounted file reader did not close its handle")
            if self._reap() != 0:
                raise AssertionError(f"mounted file reader exited with {self._process.returncode}")
        except BaseException:
            self.kill()
            raise

    def kill(self):
        """Cleanup on a failure path: never raises, so the failure that got
        here is the one reported. close() keeps the strict reap."""
        try:
            if self._release is not None:
                self._release()
            if self._process.poll() is None:
                self._process.kill()
            self._reap()
        except Exception as exc:
            logging.getLogger(__name__).warning("could not reap the mounted file reader: %s", exc)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.close()
        else:
            self.kill()


class SlowRemoteLoopbackBackend(LocalBackend):
    """Local backend test double flagged as remote with controllable read delay."""

    def __init__(self, name: str, root_path: str, range_delay: float = 0.003):
        super().__init__(name, root_path, speed_priority=50)
        self.is_remote = True
        self.range_delay = range_delay
        self.hold_past = None

    def release_held_reads(self):
        if self.hold_past is not None:
            self.hold_past[3].set()

    def read_file(self, virtual_path: str, offset: int, size: int) -> bytes:
        if self.hold_past is not None:
            name, boundary, entered, resume = self.hold_past
            if virtual_path.lstrip("/") == name and offset >= boundary:
                entered.set()
                if not resume.wait(HELD_READ_SAFETY_TIMEOUT):
                    raise TimeoutError("test did not release the held range read")
        if self.range_delay:
            time.sleep(self.range_delay)
        return super().read_file(virtual_path, offset, size)


# A client process for reads through the mount: this process runs the FUSE
# loop, so it never reads mounted data itself (a blocked fault or read here
# could wait on a callback that needs this interpreter). One JSON line per
# command on stdin, one JSON line back.
_STREAM_CLIENT = """
import hashlib, json, os, sys
path = sys.argv[1]
fd = None
for line in sys.stdin:
    cmd = line.strip()
    if cmd == "open_read":
        fd = os.open(path, os.O_RDONLY)
        data = b""
        while True:
            chunk = os.read(fd, 1 << 16)
            if not chunk:
                break
            data += chunk
        out = {"sha": hashlib.sha256(data).hexdigest(), "size": len(data)}
    elif cmd == "stats":
        out = {"fstat": os.fstat(fd).st_mtime, "stat": os.stat(path).st_mtime}
    elif cmd == "reopen":
        os.close(fd)
        fd = os.open(path, os.O_RDONLY)
        data = b""
        while True:
            chunk = os.read(fd, 1 << 16)
            if not chunk:
                break
            data += chunk
        out = {"sha": hashlib.sha256(data).hexdigest()}
    else:
        break
    print(json.dumps(out), flush=True)
"""


# The same rule, for reads of byte ranges: one JSON command per line.
# {"op": "read", "path", "offset", "size"} opens, reads and closes;
# "open" holds a descriptor on path, "pread" reads through it, "close"
# closes it. "map"/"mapped_read"/"unmap" use a separate, mapping-only
# handle. Reads answer with the bytes' sha256 and length.
_RANGE_CLIENT = """
import hashlib, json, os, sys
held = None
def answer(data):
    return {"sha": hashlib.sha256(data).hexdigest(), "size": len(data)}
for line in sys.stdin:
    cmd = json.loads(line)
    op = cmd["op"]
    if op == "read":
        fd = os.open(cmd["path"], os.O_RDONLY)
        try:
            out = answer(os.pread(fd, cmd["size"], cmd["offset"]))
        finally:
            os.close(fd)
    elif op == "open":
        held = os.open(cmd["path"], os.O_RDONLY)
        out = {}
    elif op == "pread":
        out = answer(os.pread(held, cmd["size"], cmd["offset"]))
    elif op == "close":
        os.close(held)
        held = None
        out = {}
    elif op == "map":
        import ctypes, mmap
        # Python 3.11's mmap keeps a dup, so use the syscall wrapper directly.
        libc = ctypes.CDLL(None, use_errno=True)
        libc.mmap.argtypes = (ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int,
                             ctypes.c_int, ctypes.c_int, ctypes.c_long)
        libc.mmap.restype = ctypes.c_void_p
        libc.munmap.argtypes = (ctypes.c_void_p, ctypes.c_size_t)
        mapping_size = cmd["size"]
        fd = os.open(cmd["path"], os.O_RDONLY)
        try:
            mapping = libc.mmap(None, mapping_size, mmap.PROT_READ, mmap.MAP_PRIVATE, fd, 0)
            if mapping == ctypes.c_void_p(-1).value:
                err = ctypes.get_errno()
                raise OSError(err, os.strerror(err))
        finally:
            os.close(fd)
        out = {}
    elif op == "mapped_read":
        out = answer(ctypes.string_at(mapping + cmd["offset"], cmd["size"]))
    elif op == "unmap":
        if libc.munmap(mapping, mapping_size):
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))
        out = {}
    else:
        break
    print(json.dumps(out), flush=True)
"""


class TestStreamingSystemRegression(unittest.TestCase):
    """Mounted-FUSE streaming regression checks."""

    # Also run with the multithreaded loop (subclass below).
    fuse_threads = False

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.mount_dir = Path(self.temp_dir) / "mount"
        self.cache_dir = Path(self.temp_dir) / "cache 演奏"
        self.backend_dir = Path(self.temp_dir) / "backend"
        self.db_path = Path(self.temp_dir) / "state.db"

        for path in (self.mount_dir, self.cache_dir, self.backend_dir):
            path.mkdir(parents=True, exist_ok=True)

        block = os.statvfs(self.cache_dir).f_frsize
        (self.backend_dir / "warm.bin").write_bytes(b"w" * block)
        (self.backend_dir / "recipe.bin").write_bytes(b"r" * block)
        self.prefix_payload = b"p" * 4096 + b"tail" * 8192
        # The setup readdir records fresh absence for other member names.
        (self.backend_dir / "prefix.bin").write_bytes(self.prefix_payload)

        payload_size = 12 * 1024 * 1024
        unit = b"abcdefghijklmnopqrstuvwxyz012345"
        repeats = (payload_size // len(unit)) + 1
        self.payload = (unit * repeats)[:payload_size]
        (self.backend_dir / "movie.bin").write_bytes(self.payload)
        self.contended_payloads = {
            name: os.urandom(3 * 1024 * 1024)
            for name in ("older.bin", "reopened.bin", "fresh.bin")
        }
        for name, payload in self.contended_payloads.items():
            (self.backend_dir / name).write_bytes(payload)
        (self.backend_dir / "recording 演奏.bin").write_bytes(self.payload)
        (self.backend_dir / "second file.bin").write_bytes(self.payload)

        self.reader_payload = os.urandom(768 * 1024)
        for index in range(10):
            (self.backend_dir / f"reader-{index}.bin").write_bytes(self.reader_payload)

        self.backend = SlowRemoteLoopbackBackend("remote0", str(self.backend_dir), range_delay=0.003)
        self.fs = StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends={"remote0": self.backend},
            cache_size=128 * 1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
            streaming_reads=True,
            streaming_chunk_size=64 * 1024,
            mountpoint=canonical_mountpoint(str(self.mount_dir)),
            # Automatic, as a profile that sets no max_download_workers mounts
            # (tests/test_cli_mount.py checks the obsolete slot settings).
            max_download_workers=None,
        )

        self.mount_thread = threading.Thread(
            target=run_fuse, args=(self.fs, self.mount_dir),
            kwargs={"fuse_threads": self.fuse_threads}, daemon=True,
        )
        self.mount_thread.start()
        time.sleep(1.0)

        try:
            os.listdir(self.mount_dir)
        except Exception as exc:
            self.skipTest(f"Mount unavailable in this environment: {exc}")

    def tearDown(self):
        # A held member read would otherwise keep its download, and so the
        # unmount, waiting for the safety timeout.
        self.backend.release_held_reads()
        # After the FUSE thread has finished, so this destroy never runs
        # beside libfuse's own (or a request still in flight).
        problems = stop_fuse(self.mount_dir, self.mount_thread, fs=self.fs)
        if os.path.ismount(self.mount_dir) or self.mount_thread.is_alive():
            # Still serving (a lazy unmount leaves it running): removing the
            # cache or destroying under it would race its requests.
            self.fail(f"mount teardown, {self.temp_dir} left in place: {problems}")
        try:
            self.fs.destroy("/")
        except Exception:
            pass

        shutil.rmtree(self.temp_dir, ignore_errors=True)
        if problems:
            self.fail(f"mount teardown: {problems}")

    def _wait_for(self, predicate, timeout: float = 8.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return predicate()

    def _read_stream_state(self, cache_path: Path, partial_path: Path):
        probe = partial_path if partial_path.exists() else cache_path
        if not probe.exists():
            return None

        try:
            raw = os.getxattr(str(probe), self.fs._STREAM_STATE_XATTR)
        except OSError as exc:
            if exc.errno in (
                getattr(errno, "EOPNOTSUPP", -1),
                getattr(errno, "ENOTSUP", -1),
                getattr(errno, "ENODATA", -1),
            ):
                return None
            raise

        return json.loads(raw.decode("utf-8"))

    def test_cached_prefix_reopen_reads_to_member_eof(self):
        name = "prefix.bin"
        path = "/" + name
        payload = self.prefix_payload
        cache_path = self.cache_dir / name
        partial = self.cache_dir / (name + self.fs._PARTIAL_SUFFIX)
        read_file = self.backend.read_file

        def disconnect_after_prefix(virtual_path, offset, size):
            if offset >= 4096:
                raise OSError(errno.EHOSTUNREACH, "synthetic member read failure")
            return read_file(virtual_path, offset, size)

        with patch.object(self.backend, "read_file", side_effect=disconnect_after_prefix):
            fd = self.fs.open(path, os.O_RDONLY)
            try:
                self.assertEqual(self.fs.read(path, 4096, 0, fd), payload[:4096])
                with self.assertRaises(FuseOSError):
                    self.fs.read(path, 4096, 4096, fd)
            finally:
                self.fs.release(path, fd)
            self.assertTrue(self._wait_for(lambda: cache_path.exists() and not partial.exists()))
            self.assertEqual(cache_path.read_bytes(), payload[:4096])
            self.assertIn(PREFIX_XATTR, os.listxattr(cache_path))

        # The member temporarily omitted this file after its prefix was
        # promoted. The saved miss can survive after the source returns and
        # the buffered open puts the prefix aside.
        member_path = self.backend_dir / name
        parked_path = Path(self.temp_dir) / name
        member_path.rename(parked_path)
        try:
            self.fs.namespace.invalidate_dir_cache_entry("/")
            self.fs.readdir("/", None)
            self.assertEqual(
                self.fs.namespace.read_source_hints(self.fs._resolve_path(path)),
                ({}, {self.backend.name}),
            )
        finally:
            parked_path.rename(member_path)

        self.assertTrue(self.backend.is_available())
        # A preceding stat can put the short size in the kernel. Use the
        # mount's normal buffered open and sequential reads across that EOF.
        reader = """
import os
import sys

path = sys.argv[1]
os.stat(path)
with open(path, "rb") as source:
    sys.stdout.buffer.write(source.read())
"""
        result = subprocess.run(
            [sys.executable, "-I", "-c", reader, str(self.mount_dir / name)],
            capture_output=True, timeout=MOUNTED_STEP_TIMEOUT,
        )
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        self.assertEqual(len(result.stdout), len(payload))
        self.assertEqual(result.stdout, payload)

    def test_cache_pressure_waits_for_data_and_evicts_the_least_recent_copy(self):
        manager = self.fs.cache_manager
        block = os.statvfs(self.cache_dir).f_frsize
        manager.max_size_bytes = 3 * block
        warm = self.cache_dir / "warm.bin"
        recipe = self.cache_dir / "recipe.bin"
        ordinary_bytes, recipe_bytes = b"w" * block, b"r" * block
        for name, content in ((warm.name, ordinary_bytes), (recipe.name, recipe_bytes)):
            with open(self.mount_dir / name, "rb", buffering=0) as source:
                self.assertEqual(source.read(), content)
            self.assertTrue(self._wait_for(lambda: self.fs.state_manager.get_file_metadata("/" + name)))
        row = self.fs.state_manager.get_file_metadata("/recipe.bin")
        row.recomputable = True
        row.recompute_cmd = "true"
        manager.store_file_metadata(row)
        # The second file was older after this actual open/read, despite
        # having been cached later and being a different eviction type.
        with open(self.mount_dir / warm.name, "rb", buffering=0) as source:
            self.assertEqual(source.read(), ordinary_bytes)

        reader = os.open(self.mount_dir / "movie.bin", os.O_RDONLY)
        try:
            os.posix_fadvise(reader, 0, 0, os.POSIX_FADV_RANDOM)
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            self.assertTrue(warm.exists() and recipe.exists())
            far = 256 * block
            self.assertEqual(os.pread(reader, block, far), self.payload[far:far + block])
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            self.assertTrue(warm.exists() and recipe.exists())
            self.assertEqual(os.pread(reader, block, 0), self.payload[:block])
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            self.assertTrue(warm.exists())
            self.assertFalse(recipe.exists())
        finally:
            os.close(reader)

        with open(self.mount_dir / recipe.name, "rb", buffering=0) as source:
            self.assertEqual(source.read(), recipe_bytes)
        self.assertEqual(self.fs.state_manager.get_file_metadata("/recipe.bin").recompute_cmd, "true")

    def test_full_cache_with_only_open_dirty_bytes_still_serves_cold_reads(self):
        manager = self.fs.cache_manager
        block = os.statvfs(self.cache_dir).f_frsize
        manager.max_size_bytes = block
        dirty = os.open(self.mount_dir / "local-only.bin", os.O_CREAT | os.O_WRONLY, 0o644)
        try:
            self.assertEqual(os.write(dirty, b"d" * block), block)
            reader = os.open(self.mount_dir / "movie.bin", os.O_RDONLY)
            try:
                os.posix_fadvise(reader, 0, 0, os.POSIX_FADV_RANDOM)
                offset = 256 * block
                self.assertEqual(os.pread(reader, block, offset), self.payload[offset:offset + block])
                self.assertEqual(os.pread(reader, block, 0), self.payload[:block])
                self.assertEqual(manager.get_total_cache_size(), block)
                self.assertFalse((self.cache_dir / "movie.bin").exists())
                self.assertEqual((self.cache_dir / "local-only.bin").read_bytes(), b"d" * block)
            finally:
                os.close(reader)
        finally:
            os.close(dirty)

    def _assert_published_inode_charged_until_unmap(self, *, mounted_unlink):
        cache = self.fs.cache_manager
        size = 16 * cache.block_size
        old_bytes, next_bytes = b"o" * size, b"n" * size
        old_name, next_name = "published.bin", "competing.bin"
        old_path = self.mount_dir / old_name
        next_path = self.mount_dir / next_name
        old_cache = self.cache_dir / old_name
        next_cache = self.cache_dir / next_name
        next_partial = self.cache_dir / (next_name + self.fs._PARTIAL_SUFFIX)
        (self.backend_dir / old_name).write_bytes(old_bytes)
        (self.backend_dir / next_name).write_bytes(next_bytes)
        self.fs._on_remote_change("/" + old_name)
        self.fs._on_remote_change("/" + next_name)
        client = self._range_client()
        manager = self.fs._streaming_manager

        def call(op, **args):
            return self._client_call(client, json.dumps({"op": op, **args}))

        with HeldReader(old_path, size) as stream_reader:
            self.assertEqual(stream_reader.first_digest, sha256(old_bytes))
            with self.fs._fd_lock:
                stream_entry, = self.fs._fd_map.values()
                session = stream_entry.prefetch_session
            self.assertIsNotNone(session)
            self.assertTrue(self._wait_for(lambda: session.finalized))
            published = old_cache.stat()
            self.assertEqual(cache.get_total_cache_size(), size)
            cache.max_size_bytes = size  # Exactly enough room for either file.

            call("map", path=str(old_path), size=size)
            try:
                with self.fs._fd_lock:
                    (mapped_handle, mapped_entry), = (
                        (fh, entry) for fh, entry in self.fs._fd_map.items()
                        if entry.prefetch_session is None
                    )
                    mapped_stat = os.fstat(mapped_entry.real_fd)
                self.assertEqual((mapped_stat.st_dev, mapped_stat.st_ino),
                                 (published.st_dev, published.st_ino))

                if mounted_unlink:
                    old_path.unlink()
                    hidden, = self.cache_dir.glob(".fuse_hidden*")
                    hidden_stat = hidden.stat()
                    self.assertEqual((hidden_stat.st_dev, hidden_stat.st_ino),
                                     (published.st_dev, published.st_ino))
                else:
                    # Dispatch unlink without libfuse's rename. This removes
                    # the backing name while keeping the kernel's live handle
                    # and normal mapping faults and RELEASE callbacks.
                    self.fs.unlink("/" + old_name)
                    self.assertEqual(list(self.cache_dir.glob(".fuse_hidden*")), [])
                self.assertFalse(old_cache.exists())
                self.assertEqual(os.fstat(session.io_fd).st_nlink, int(mounted_unlink))
                stream_reader.close()
                self.assertTrue(self._wait_for(lambda: manager.session_descriptor_count() == 0))
                with self.fs._fd_lock:
                    mapped_stat = os.fstat(self.fs._fd_map[mapped_handle].real_fd)
                self.assertEqual(mapped_stat.st_nlink, int(mounted_unlink))
                cache.mark_cache_size_dirty()
                self.assertEqual(cache.get_total_cache_size(), size)
                self.assertEqual(call("mapped_read", offset=0, size=size),
                                 {"sha": sha256(old_bytes), "size": size})

                call("open", path=str(next_path))
                try:
                    self.assertEqual(call("pread", offset=0, size=size),
                                     {"sha": sha256(next_bytes), "size": size})
                    with self.fs._fd_lock:
                        candidate, = (entry.prefetch_session for entry in self.fs._fd_map.values()
                                      if entry.canonical_path == "/" + next_name)
                    with candidate.lock:
                        self.assertTrue(candidate.cache_full)
                finally:
                    if client.poll() is None:
                        call("close")
                self.assertTrue(self._wait_for(lambda: not next_partial.exists()))
                self.assertFalse(next_cache.exists())
                self.assertEqual(cache.get_total_cache_size(), size)
            finally:
                if client.poll() is None:
                    call("unmap")

        def mapping_released():
            with self.fs._fd_lock:
                return mapped_handle not in self.fs._fd_map

        self.assertTrue(self._wait_for(mapping_released))
        self.assertTrue(self._wait_for(lambda: cache.get_total_cache_size() == 0))
        self.assertEqual(list(self.cache_dir.glob(".fuse_hidden*")), [])
        self.assertEqual(call("read", path=str(next_path), offset=0, size=size),
                         {"sha": sha256(next_bytes), "size": size})
        self.assertTrue(self._wait_for(next_cache.exists))
        self.assertEqual(next_cache.read_bytes(), next_bytes)
        self.assertEqual(cache.get_total_cache_size(), size)

    def test_published_inode_with_hidden_name_stays_charged_until_unmap(self):
        self._assert_published_inode_charged_until_unmap(mounted_unlink=True)

    def test_published_inode_without_links_stays_charged_until_unmap(self):
        self._assert_published_inode_charged_until_unmap(mounted_unlink=False)

    def test_streaming_seek_and_reopen_during_prefetch(self):
        """
        Reproduce mpv-like access:
        - initial header read
        - forward seek read
        - sustained sequential reads
        - reopen while prefetch is active
        """
        mount_file = self.mount_dir / "movie.bin"
        self.fs._streaming_manager.update_download_limits(streaming_keep_after_close="256K,50%")

        fd = os.open(str(mount_file), os.O_RDONLY)
        try:
            head = os.pread(fd, 256 * 1024, 0)
            self.assertEqual(head, self.payload[: len(head)])

            seek_offset = 4 * 1024 * 1024
            jumped = os.pread(fd, 256 * 1024, seek_offset)
            self.assertEqual(jumped, self.payload[seek_offset : seek_offset + len(jumped)])

            # Allow background prefetch to run while reader is open.
            time.sleep(0.4)

            cursor = seek_offset + len(jumped)
            for _ in range(64):
                chunk = os.pread(fd, 128 * 1024, cursor)
                if not chunk:
                    break
                self.assertEqual(chunk, self.payload[cursor : cursor + len(chunk)])
                cursor += len(chunk)
        finally:
            os.close(fd)

        stats = self.fs._streaming_stats_snapshot()
        self.assertGreater(stats["foreground_fetches"], 0)
        self.assertGreater(stats["background_fetches"], 0)
        self.assertEqual(stats["streaming_fallback_opens"], 0)

        pre_reopen_stats = self.fs._streaming_stats_snapshot()
        fd2 = os.open(str(mount_file), os.O_RDONLY)
        try:
            reopen_head = os.pread(fd2, 128 * 1024, 0)
        finally:
            os.close(fd2)
        post_reopen_stats = self.fs._streaming_stats_snapshot()

        self.assertEqual(reopen_head, self.payload[: len(reopen_head)])
        self.assertEqual(post_reopen_stats["foreground_fetches"], pre_reopen_stats["foreground_fetches"])
        self.assertEqual(post_reopen_stats["foreground_remote_bytes"], pre_reopen_stats["foreground_remote_bytes"])

        cache_path = self.cache_dir / "movie.bin"
        partial_path = self.cache_dir / "movie.bin.storage.partial"
        self.assertTrue(self._wait_for(lambda: cache_path.exists() or partial_path.exists(), timeout=8.0))

        stream_state = self._read_stream_state(cache_path, partial_path)
        if stream_state is not None:
            self.assertNotIn(stream_state.get("status"), {"error", "failed"})

    def test_legacy_eight_slots_do_not_limit_open_readers_or_preempt_a_transfer(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        blocked = threading.Event()
        resume = threading.Event()
        self.backend.hold_past = ("reader-0.bin", 256 * 1024, blocked, resume)
        with patch.object(self.backend, "background_range_capacity", return_value=1), \
                patch.object(self.backend, "copy_to_local") as copies, ExitStack() as handles:
            try:
                first = handles.enter_context(open(self.mount_dir / "reader-0.bin", "rb", buffering=0))
                self.assertEqual(first.read(128 * 1024), self.reader_payload[:128 * 1024])
                self.assertTrue(blocked.wait(timeout=5), "first speculative transfer never reached barrier")
                for index in range(1, 10):
                    other = handles.enter_context(open(self.mount_dir / f"reader-{index}.bin", "rb", buffering=0))
                    self.assertEqual(os.pread(other.fileno(), 4096, 512 * 1024),
                                     self.reader_payload[512 * 1024:516 * 1024])
                stats = self.fs._streaming_stats_snapshot()
                self.assertEqual(stats["active_reader_sessions"], 10)
                self.assertEqual(stats["download_workers_running"], 1)
                self.assertEqual(stats["streaming_fallback_opens"], 0)
                copies.assert_not_called()
            finally:
                resume.set()

    def test_staging_enospc_fails_open_and_leaves_the_next_attempt_clean(self):
        path = self.mount_dir / "reader-0.bin"
        real_truncate = os.ftruncate

        def refuse_staging(fd, size):
            if Path(os.readlink(f"/proc/self/fd/{fd}")).name.startswith(".storage-staging-"):
                raise OSError(errno.ENOSPC, "synthetic disk allocation failure")
            return real_truncate(fd, size)

        with patch("storage.streaming.os.ftruncate", side_effect=refuse_staging), \
                patch.object(self.backend, "copy_to_local") as copies:
            with self.assertRaises(OSError) as error:
                path.open("rb")
            self.assertEqual(error.exception.errno, errno.ENOSPC)
            copies.assert_not_called()
        self.assertEqual(list(self.cache_dir.glob("*.storage.partial")), [])
        # pathlib's "*" matches dot files, so the glob above sees staging
        # files too; named here so a change to either pattern is noticed.
        self.assertEqual(list(self.cache_dir.glob(".storage-staging-*")), [])
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_open_error_cache_space"], 1)
        with path.open("rb", buffering=0) as handle:
            self.assertEqual(handle.read(4096), self.reader_payload[:4096])

    def test_reader_opens_and_reopened_fill_overtakes_closed_downloads(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(
            max_download_workers=1, streaming_keep_after_close="256K,50%",
        )
        payloads = self.contended_payloads

        older_blocked = threading.Event()
        let_older_continue = threading.Event()
        turns_after_older = threading.Event()
        next_files = []
        real_read = self.backend.read_file
        real_copy = self.backend.copy_to_local

        def read(path, offset, size):
            if threading.current_thread().name == "storage-prefetch-worker":
                if path == "/older.bin" and offset >= 512 * 1024 and not older_blocked.is_set():
                    older_blocked.set()
                    if not let_older_continue.wait(timeout=15):
                        raise TimeoutError("test never released the older fill")
                elif older_blocked.is_set() and not turns_after_older.is_set():
                    next_files.append(path)
                    if len(next_files) == 5:
                        turns_after_older.set()
            return real_read(path, offset, size)

        def copy(path, target):
            if path == "/fresh.bin":
                raise AssertionError("fresh reader took the synchronous full-copy fallback")
            return real_copy(path, target)

        client = self._range_client()

        def call(op, **args):
            return self._client_call(client, json.dumps({"op": op, **args}), timeout=30.0)

        def digest(data):
            return {"sha": hashlib.sha256(data).hexdigest(), "size": len(data)}

        def mounted(name):
            return str(self.mount_dir / name)

        with patch.object(self.backend, "read_file", side_effect=read), \
                patch.object(self.backend, "copy_to_local", side_effect=copy):
            try:
                for name in ("older.bin", "reopened.bin"):
                    self.assertEqual(call("read", path=mounted(name), offset=0, size=256 * 1024),
                                     digest(payloads[name][:256 * 1024]))
                    self.assertTrue(self._wait_for(lambda: any(
                        session["path"] == "/" + name and session["readers"] == 0
                        for session in manager.list_download_sessions()
                    )))
                self.assertTrue(older_blocked.wait(timeout=5))
                retained = {session["path"]: session["id"] for session in manager.list_download_sessions()}
                self.assertEqual(set(retained), {"/older.bin", "/reopened.bin"})
                before = self.fs._streaming_stats_snapshot()
                self.assertEqual(before["download_workers_running"], 1)
                self.assertEqual(before["retained_streaming_sessions"], 2)

                self.assertEqual(call("read", path=mounted("fresh.bin"), offset=0, size=4096),
                                 digest(payloads["fresh.bin"][:4096]))
                self.assertFalse(let_older_continue.is_set())
                self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_fallback_opens"], 0)

                call("open", path=mounted("reopened.bin"))
                try:
                    reopened = next(session for session in manager.list_download_sessions()
                                    if session["path"] == "/reopened.bin")
                    self.assertEqual(reopened["id"], retained["/reopened.bin"])
                    self.assertEqual(reopened["readers"], 1)
                    let_older_continue.set()
                    self.assertTrue(turns_after_older.wait(timeout=5))
                    self.assertEqual(next_files, ["/reopened.bin"] * 4 + ["/older.bin"])
                    self.assertEqual(call("pread", offset=512 * 1024, size=4096),
                                     digest(payloads["reopened.bin"][512 * 1024:516 * 1024]))
                finally:
                    # Not after a failed call (_client_call killed the
                    # client): a BrokenPipeError would hide that failure.
                    if client.poll() is None:
                        call("close")
            finally:
                let_older_continue.set()

        for name in ("older.bin", "reopened.bin"):
            cached = self.cache_dir / name
            self.assertTrue(self._wait_for(cached.exists))
            self.assertEqual(cached.read_bytes(), payloads[name])

    def _run_control_cli(self, *args, expected=0):
        cli = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"] / "storage_cli"
        result = subprocess.run([str(cli), *args], check=False, capture_output=True,
                                text=True, timeout=MOUNTED_STEP_TIMEOUT)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return result

    def _one_retained_session(self):
        return self.fs._streaming_stats_snapshot()["retained_streaming_sessions"] == 1

    def test_live_mount_control(self):
        self.assertTrue(os.path.ismount(self.mount_dir), "requires a live scratch FUSE mount")
        control_socket = os.fsencode(self.cache_dir / ".storage.control.sock")
        self.assertLessEqual(
            len(control_socket), 107,
            f"the cache path is too long for a Unix socket ({len(control_socket)} bytes); "
            "run with a shorter TMPDIR",
        )
        name = "recording 演奏.bin"
        second = "second file.bin"
        partial = self.cache_dir / f"{name}.storage.partial"
        entered = threading.Event()
        resume = threading.Event()
        self.backend.hold_past = (name, 1024 * 1024, entered, resume)
        release = self.backend.release_held_reads

        def command(*args, expected=0, json_output=True):
            options = ["control", "--cache", str(self.cache_dir),
                       "--timeout", str(CONTROL_REQUEST_TIMEOUT)]
            if json_output:
                options += ["--json-output"]
            result = self._run_control_cli(*options, *args, expected=expected)
            return json.loads(result.stdout) if json_output else result

        command("set", "--streaming-keep-after-close", "256K,50%")
        try:
            with HeldReader(self.mount_dir / name, 512 * 1024, release) as handle:
                self.assertEqual(handle.first_digest, sha256(self.payload[:512 * 1024]))
                self.assertTrue(entered.wait(MOUNTED_STEP_TIMEOUT),
                                "the background range reader must be held")

                status = command()
                self.assertEqual(status["stats"]["active_reader_sessions"], 1)
                self.assertNotIn(name, json.dumps(status, ensure_ascii=False))
                self.assertTrue(status["restart_only"]["streaming_reads"])
                self.assertEqual(status["mount"]["mountpoint"], canonical_mountpoint(str(self.mount_dir)))
                cache_entry = os.stat(self.cache_dir)
                self.assertEqual(status["mount"]["cache"], [cache_entry.st_dev, cache_entry.st_ino])
                row, = command("downloads")["downloads"]
                self.assertEqual(row["path"].lstrip("/"), name)
                self.assertEqual(row["readers"], 1)
                original = row["id"]

                outcome = command("cancel", original, expected=3)
                self.assertEqual(outcome, {"id": original, "result": "busy", "reason": "readers"})
                human = command("cancel", original, expected=3, json_output=False)
                self.assertIn("it has open readers. Close its readers and retry.", human.stderr)
                self.assertEqual(handle.read_digest(512 * 1024, 64),
                                 sha256(self.payload[512 * 1024:512 * 1024 + 64]))

                limits = command("set", "--max-download-workers", "1")["limits"]
                self.assertEqual(limits, {
                    "max_download_workers": 1,
                    "streaming_keep_after_close": {"mode": "any", "bytes": [256 * 1024], "percent": ["50"]},
                    "streaming_read_ahead_window": 4 * 1024 ** 2,
                })
                rejected = command("set", "--max-download-workers", "0", expected=2, json_output=False)
                self.assertIn("--max-download-workers", rejected.stderr)
                self.assertEqual(command("get")["limits"], limits)

                # A profile reaches this cache's socket only for its own mountpoint.
                config = Path(self.temp_dir) / "storage.toml"
                config.write_text("".join(f"""
[mounts.{profile}]
mountpoint = {json.dumps(str(mountpoint))}
cache = {json.dumps(str(self.cache_dir))}
backends = [{json.dumps(str(self.backend_dir))}]
""" for profile, mountpoint in (("this", self.mount_dir),
                                ("other", Path(self.temp_dir) / "elsewhere"))))
                by_profile = ["control", "--config", str(config), "--profile"]
                refused = self._run_control_cli(*by_profile, "other", "set",
                                                "--max-download-workers", "2", expected=1)
                self.assertIn("belongs to the mount at", refused.stderr)
                self.assertEqual(command("get")["limits"], limits)
                mine = json.loads(self._run_control_cli(
                    *by_profile, "this", "--json-output", "set", "--max-download-workers", "1",
                ).stdout)
                self.assertEqual(mine["limits"], limits)


                with HeldReader(self.mount_dir / second, 16) as reader:
                    self.assertEqual(reader.first_digest, sha256(self.payload[:16]))
                self.assertEqual(command("status")["stats"]["streaming_fallback_opens"], 0)
                self.assertIsNone(command("set", "--max-download-workers", "auto")["limits"]["max_download_workers"])

                legacy = json.loads(self._run_control_cli(
                    "debug", "streaming-stats", "--cache", str(self.cache_dir), "--json-output",
                    "--timeout", str(CONTROL_REQUEST_TIMEOUT),
                ).stdout)
                self.assertEqual(legacy["pid"], status["stats"]["pid"])
                self.assertEqual(legacy["active_streaming_sessions"], 1)
            # Polled in-process: the CLI is not what this wait tests.
            self.assertTrue(self._wait_for(self._one_retained_session, timeout=MOUNTED_STEP_TIMEOUT))
            self.assertTrue(partial.exists())
            self.assertEqual(command("cancel", original), {"id": original, "result": "cancelled"})
            self.assertEqual(command("downloads")["downloads"], [])
            self.assertFalse(partial.exists())

            with HeldReader(self.mount_dir / name, 512 * 1024, release) as replacement:
                self.assertEqual(replacement.first_digest, sha256(self.payload[:512 * 1024]))
                row, = command("downloads")["downloads"]
                self.assertNotEqual(row["id"], original)
                self.assertEqual(command("cancel", original, expected=4)["result"], "not-found")
                self.assertEqual(command("downloads")["downloads"][0]["id"], row["id"])
            self.assertTrue(self._wait_for(self._one_retained_session, timeout=MOUNTED_STEP_TIMEOUT))
            self.assertEqual(command("cancel", row["id"])["result"], "cancelled")
            self.assertEqual(command("downloads")["downloads"], [])
            self.assertFalse(partial.exists())
        finally:
            resume.set()

    def test_live_qualification_and_window_on_an_open_file(self):
        self.assertTrue(os.path.ismount(self.mount_dir), "requires a live scratch FUSE mount")
        mib = 1024 ** 2
        name = "movie.bin"
        entered, resume = threading.Event(), threading.Event()
        self.backend.hold_past = (name, 6 * mib, entered, resume)

        def command(*args):
            return json.loads(self._run_control_cli(
                "control", "--cache", str(self.cache_dir), "--json-output",
                "--timeout", str(CONTROL_REQUEST_TIMEOUT), *args,
            ).stdout)

        defaults = command("get")["limits"]
        self.assertEqual(defaults["streaming_keep_after_close"],
                         {"mode": "all", "bytes": [32 * mib], "percent": ["30"]})
        self.assertEqual(defaults["streaming_read_ahead_window"], 4 * mib)

        try:
            with (self.mount_dir / name).open("rb", buffering=0) as handle:
                self.assertEqual(handle.read(mib), self.payload[:mib])

                def initial_window_filled():
                    row, = command("downloads")["downloads"]
                    return row["downloaded_bytes"] >= 5 * mib

                self.assertTrue(self._wait_for(initial_window_filled))
                self.assertTrue(self._wait_for(
                    lambda: command("status")["stats"]["download_workers_running"] == 0,
                ))
                self.assertFalse(entered.is_set(), "default read-ahead reached 6 MiB after a 1 MiB read")

                rejected = self._run_control_cli(
                    "control", "--cache", str(self.cache_dir), "set",
                    "--streaming-keep-after-close", "all:1M,5%",
                    "--streaming-read-ahead-window", "-1M", expected=1,
                )
                self.assertIn("streaming_read_ahead_window", rejected.stderr)
                self.assertEqual(command("get")["limits"], defaults)

                updated = command("set", "--streaming-keep-after-close", "all:1M,5%",
                                  "--streaming-read-ahead-window", "0")["limits"]
                self.assertEqual(updated["streaming_keep_after_close"],
                                 {"mode": "all", "bytes": [mib], "percent": ["5"]})
                self.assertEqual(updated["streaming_read_ahead_window"], 0)
                self.assertTrue(entered.wait(5), "existing read span should now qualify")
                command("set", "--streaming-keep-after-close", "100%")

            # Polled in-process: the CLI is not what this wait tests.
            self.assertTrue(self._wait_for(self._one_retained_session, timeout=30.0))
        finally:
            resume.set()
        cache_path = self.cache_dir / name
        self.assertTrue(self._wait_for(cache_path.exists))
        self.assertEqual(cache_path.read_bytes(), self.payload)

    def test_live_window_change_wakes_an_unqualified_file(self):
        # A window-only update on a file that has not qualified: the parked
        # worker wakes and fetches exactly up to the new byte boundary.
        self.assertTrue(os.path.ismount(self.mount_dir), "requires a live scratch FUSE mount")
        kib, mib = 1024, 1024 ** 2
        name = "movie.bin"
        window = 3 * mib + 17 * kib + 5  # Not a multiple of the 64 KiB chunk.
        # Past any boundary this test can reach; entering it means overrun.
        entered, resume = threading.Event(), threading.Event()
        self.backend.hold_past = (name, 6 * mib, entered, resume)
        manager = self.fs._streaming_manager

        def command(*args):
            return json.loads(self._run_control_cli(
                "control", "--cache", str(self.cache_dir), "--json-output", *args,
            ).stdout)

        def session():
            with manager.prefetch_sessions_lock:
                found, = manager.prefetch_sessions.values()
            return found

        def settled():
            """(fetched ranges, foreground spans) once nothing is running or changing."""
            current = session()
            with current.lock:
                snapshot = (list(current.available_ranges), list(current.foreground_read_spans),
                            list(current.in_flight_ranges))
            time.sleep(0.3)
            with current.lock:
                again = (list(current.available_ranges), list(current.foreground_read_spans),
                         list(current.in_flight_ranges))
            if snapshot != again or again[2]:
                return None
            if command("status")["stats"]["download_workers_running"]:
                return None
            return again[:2]

        def wait_settled():
            deadline = time.time() + 8
            while time.time() < deadline:
                state = settled()
                if state is not None:
                    return state
            self.fail("streaming session did not settle")

        self.assertEqual(command("set", "--streaming-read-ahead-window", "0")
                         ["limits"]["streaming_read_ahead_window"], 0)
        try:
            with (self.mount_dir / name).open("rb", buffering=0) as handle:
                self.assertEqual(handle.read(mib), self.payload[:mib])

                fetched, spans = wait_settled()
                # The default all:32M,30% caps at the 12 MiB file: unqualified.
                self.assertFalse(session().readers_consumed)
                self.assertTrue(session().read_ahead_started)
                # With a zero window only the readers' own requests were fetched.
                self.assertEqual(fetched, spans)
                (span_start, span_end), = spans
                self.assertEqual(span_start, 0)
                self.assertGreaterEqual(span_end, mib)
                row, = command("downloads")["downloads"]
                self.assertEqual(row["downloaded_bytes"], span_end)

                # Window-only change; keep-after-close is untouched.
                updated = command("set", "--streaming-read-ahead-window", str(window))["limits"]
                self.assertEqual(updated["streaming_read_ahead_window"], window)
                self.assertEqual(updated["streaming_keep_after_close"],
                                 {"mode": "all", "bytes": [32 * mib], "percent": ["30"]})

                boundary = span_end + window
                self.assertTrue(self._wait_for(
                    lambda: command("downloads")["downloads"][0]["downloaded_bytes"] >= boundary,
                ), "the parked worker did not wake for the wider window")
                fetched, spans = wait_settled()
                self.assertEqual(spans, [(0, span_end)], "no reader request arrived meanwhile")
                self.assertEqual(fetched, [(0, boundary)])
                row, = command("downloads")["downloads"]
                self.assertEqual(row["downloaded_bytes"], boundary)
                self.assertLess(row["downloaded_bytes"], len(self.payload))
                self.assertFalse(session().readers_consumed)
                self.assertFalse(entered.is_set(), "read-ahead passed the new window")
        finally:
            resume.set()


    def _range_client(self):
        """A _RANGE_CLIENT process, stopped at cleanup."""
        import subprocess
        import sys

        client = subprocess.Popen(
            [sys.executable, "-c", _RANGE_CLIENT],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        def stop():
            try:
                if client.poll() is None:
                    try:
                        client.stdin.close()
                    except OSError:
                        pass  # BrokenPipeError: it already exited
                    client.wait(timeout=30)
            except subprocess.TimeoutExpired:
                client.kill()
                client.wait(timeout=30)
            finally:
                for stream in (client.stdin, client.stdout, client.stderr):
                    try:
                        stream.close()
                    except OSError:
                        pass

        self.addCleanup(stop)
        return client

    def _client_call(self, client, command, timeout=60.0):
        client.stdin.write(command + "\n")
        client.stdin.flush()
        ready = threading.Event()
        result = {}

        def read_line():
            result["line"] = client.stdout.readline()
            ready.set()

        threading.Thread(target=read_line, daemon=True).start()
        if not ready.wait(timeout):
            client.kill()
            self.fail(f"mount client did not answer {command!r} in {timeout} s")
        if not result["line"]:
            client.wait(timeout=30)
            self.fail(f"mount client exited on {command!r}: {client.stderr.read()}")
        return json.loads(result["line"])

    def test_member_replaced_before_finalize_reports_only_member_mtimes(self):
        """A stream whose member is replaced before it finishes is not kept:
        a client holding the descriptor sees only genuine member mtimes, and
        a reopen reads the replacement with its own."""
        import hashlib
        import subprocess
        import sys
        from unittest.mock import patch

        old, new = b"o" * (256 * 1024), b"n" * (256 * 1024)
        old_mtime, new_mtime = 1_600_000_000, 1_650_000_000
        member = self.backend_dir / "swap.bin"
        member.write_bytes(old)
        os.utime(member, (old_mtime, old_mtime))
        # Written behind the mount after setUp listed the root: drop that
        # listing as the member's watcher would.
        self.fs._on_remote_change("/swap.bin")
        backend = self.fs.backends["remote0"]
        real_stat, calls = backend.stat, []

        def stat(path):
            if path == "/swap.bin":
                calls.append(path)
                if len(calls) == 2:  # the stream's confirmation: replaced first
                    member.write_bytes(new)
                    os.utime(member, (new_mtime, new_mtime))
            return real_stat(path)

        client = subprocess.Popen(
            [sys.executable, "-c", _STREAM_CLIENT, str(self.mount_dir / "swap.bin")],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            with patch.object(backend, "stat", side_effect=stat):
                first = self._client_call(client, "open_read")
                self.assertEqual(first["sha"], hashlib.sha256(old).hexdigest())
                self.assertTrue(self._wait_for(
                    lambda: self.fs._streaming_stats_snapshot().get(
                        "streaming_member_changed_discards") == 1, timeout=30.0))
            self.assertFalse((self.cache_dir / "swap.bin").exists())
            held = self._client_call(client, "stats")
            for name, mtime in held.items():
                self.assertIn(mtime, (old_mtime, new_mtime), name)
            again = self._client_call(client, "reopen")
            self.assertEqual(again["sha"], hashlib.sha256(new).hexdigest())
            # Once the replacement's stream is installed, the cached file
            # answers with the replacement's own mtime.
            self.assertTrue(self._wait_for(
                lambda: (self.cache_dir / "swap.bin").exists(), timeout=30.0))
            installed = self._client_call(client, "stats")
            self.assertEqual((installed["fstat"], installed["stat"]), (new_mtime, new_mtime))
        finally:
            try:
                client.stdin.close()
                client.wait(timeout=30)
            except Exception:
                client.kill()
                client.wait(timeout=30)
            finally:
                client.stdout.close()
                client.stderr.close()


class TestStreamingSystemRegressionThreaded(TestStreamingSystemRegression):
    fuse_threads = True


if __name__ == "__main__":
    unittest.main()

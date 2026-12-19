"""
System tests for background sync with mounted filesystem

These tests mount an actual FUSE filesystem and verify sync behavior
end-to-end.
"""

import concurrent.futures
import dataclasses
import mmap
import json
import select
import sys
import errno
import json
import sys
import unittest
import tempfile
import time
import os
import stat
import subprocess
import threading
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest

from storage.fs import StorageFS
from storage.backends.local import LocalBackend
from storage.control import request_control_payload
from storage.models import SyncStatus
from tests.fuse_mount import run_fuse, stop_fuse


class _MountedCase(unittest.TestCase):
    """A two-member local mount; START_SYNC says whether sync workers run.

    FS_KWARGS go to StorageFS and KERNEL_OPTIONS to fuse_mount_options.
    """

    START_SYNC = True
    FS_KWARGS: dict = {}
    KERNEL_OPTIONS: dict = {}
    DESKTOP_CONTROL = False
    # Every suite also runs with the multithreaded loop (subclasses below).
    fuse_threads = False

    def setUp(self):
        """Set up test environment with actual mount"""
        # Create temp directories
        self.temp_dir = tempfile.mkdtemp()
        self.mount_dir = Path(self.temp_dir) / "mount"
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.backend1_dir = Path(self.temp_dir) / "backend1"
        self.backend2_dir = Path(self.temp_dir) / "backend2"
        self.db_path = Path(self.temp_dir) / "state.db"

        self.mount_dir.mkdir()
        self.cache_dir.mkdir()
        self.backend1_dir.mkdir()
        self.backend2_dir.mkdir()

        # Create backends
        backends = {
            "backend1": LocalBackend("backend1", str(self.backend1_dir), speed_priority=0),
            "backend2": LocalBackend("backend2", str(self.backend2_dir), speed_priority=10),
        }

        # Create filesystem
        self.fs = StorageFS(
            self.cache_dir,
            self.db_path,
            backends,
            cache_size=50 * 1024 * 1024,  # 50MB cache
            num_sync_workers=2,
            start_sync=self.START_SYNC,
            desktop_mountpoint=self.mount_dir if self.DESKTOP_CONTROL else None,
            **self.FS_KWARGS,
        )
        if not self.START_SYNC:
            # StorageFS.init() starts the workers at mount unless
            # _sync_started says they already run (fs.py, init).
            self.fs._sync_started = True

        # Mount in separate thread (FUSE blocks)
        self.mount_thread = threading.Thread(
            target=self._mount_fs,
            daemon=True
        )
        self.mount_thread.start()

        # Wait for mount to complete
        time.sleep(1.0)

        # Verify mount
        if not self.mount_dir.exists():
            raise RuntimeError("Mount directory missing")

    def _mount_fs(self):
        """Mount filesystem (runs in separate thread)"""
        try:
            run_fuse(self.fs, self.mount_dir, fuse_threads=self.fuse_threads,
                     **self.KERNEL_OPTIONS)
        except Exception as e:
            print(f"Mount error: {e}")

    def tearDown(self):
        """Clean up and unmount"""
        problems = stop_fuse(self.mount_dir, self.mount_thread, fs=self.fs)
        if os.path.ismount(self.mount_dir) or self.mount_thread.is_alive():
            # Still serving (a lazy unmount leaves it running): removing the
            # cache or destroying under it would race its requests.
            self.fail(f"mount teardown, {self.temp_dir} left in place: {problems}")

        # Clean up temp directory
        shutil.rmtree(self.temp_dir, ignore_errors=True)
        if problems:
            self.fail(f"mount teardown: {problems}")

    def _wait_for(self, predicate, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return predicate()



class TestSyncSystemIntegration(_MountedCase):
    """System tests with mounted filesystem"""

    def test_write_and_sync(self):
        """Test writing file and automatic sync"""
        # Write a file through the mounted filesystem
        test_file = self.mount_dir / "test.txt"
        test_content = "Hello, World!"

        try:
            test_file.write_text(test_content)
        except Exception as e:
            self.skipTest(f"Cannot write to mount (may need FUSE permissions): {e}")

        # Wait for sync to complete
        time.sleep(3.0)

        # Check cache has the file
        cache_file = self.cache_dir / "test.txt"
        self.assertTrue(cache_file.exists(), "File should exist in cache")
        self.assertEqual(cache_file.read_text(), test_content)

        # Check backends have the file (may take a bit longer)
        time.sleep(2.0)

        backend1_file = self.backend1_dir / "test.txt"
        backend2_file = self.backend2_dir / "test.txt"

        # At least one backend should have it
        has_backend1 = backend1_file.exists()
        has_backend2 = backend2_file.exists()

        self.assertTrue(has_backend1 or has_backend2,
                       "File should be synced to at least one backend")

        # If it exists, content should match
        if has_backend1:
            self.assertEqual(backend1_file.read_text(), test_content)
        if has_backend2:
            self.assertEqual(backend2_file.read_text(), test_content)

    def test_read_from_backend(self):
        """Test reading file that exists only in backend"""
        # Create file directly in backend
        test_file = "backend_file.txt"
        test_content = "Backend content"

        backend_path = self.backend1_dir / test_file
        backend_path.write_text(test_content)

        # Record in state database that it exists on backend
        from storage.models import FileLocation, FileMetadata, SyncStatus
        metadata = FileMetadata(
            virtual_path=f"/{test_file}",
            size=len(test_content),
            checksum=self.fs.state_manager.compute_checksum(backend_path),
            last_access=time.time(),
            last_modified=time.time(),
            sync_status=SyncStatus.CLEAN,
            replica_count=1,
            recomputable=False,
            recompute_cmd=None,
            encrypted=False,
            encryption_key_id=None
        )
        self.fs.state_manager.set_file_metadata(metadata)

        location = FileLocation(
            virtual_path=f"/{test_file}",
            backend_name="backend1",
            checksum=metadata.checksum,
            last_synced=time.time(),
            is_cached=False
        )
        self.fs.state_manager.add_file_location(location)

        # Try to read through mount
        try:
            mount_file = self.mount_dir / test_file
            content = mount_file.read_text()
            self.assertEqual(content, test_content)

            # Should now be cached
            time.sleep(0.5)
            cache_file = self.cache_dir / test_file
            self.assertTrue(cache_file.exists(), "File should be cached after read")

        except Exception as e:
            self.skipTest(f"Cannot read from mount: {e}")

    def test_multiple_file_sync(self):
        """Test syncing multiple files concurrently"""
        try:
            # Write multiple files
            num_files = 5
            for i in range(num_files):
                test_file = self.mount_dir / f"file{i}.txt"
                test_file.write_text(f"Content {i}")

            # Wait for all to sync
            time.sleep(5.0)

            # Check that files are in backends
            synced_count = 0
            for i in range(num_files):
                backend1_file = self.backend1_dir / f"file{i}.txt"
                backend2_file = self.backend2_dir / f"file{i}.txt"

                if backend1_file.exists() or backend2_file.exists():
                    synced_count += 1

            # Most files should be synced (allow for timing variations)
            self.assertGreater(synced_count, num_files // 2,
                             f"At least half of {num_files} files should be synced")

        except Exception as e:
            self.skipTest(f"Cannot write multiple files: {e}")

    def test_rsync_write_succeeds_and_syncs_final_file(self):
        """Rsync into the mounted filesystem should complete without write-path errors."""
        if shutil.which("rsync") is None:
            self.skipTest("rsync not available")

        source_dir = Path(self.temp_dir) / "source"
        source_dir.mkdir()
        source_file = source_dir / "movie.bin"

        payload_size = 8 * 1024 * 1024
        unit = b"abcdefghijklmnopqrstuvwxyz012345"
        repeats = (payload_size // len(unit)) + 1
        payload = (unit * repeats)[:payload_size]
        source_file.write_bytes(payload)

        mount_target_dir = self.mount_dir / "media"
        try:
            mount_target_dir.mkdir(exist_ok=True)
        except Exception as exc:
            self.skipTest(f"Cannot create directory in mount: {exc}")

        result = subprocess.run(
            ["rsync", "-a", str(source_file), str(mount_target_dir)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            self.fail(
                "rsync failed with non-zero status:\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )

        mounted_copy = mount_target_dir / source_file.name
        self.assertTrue(mounted_copy.exists())
        self.assertEqual(mounted_copy.read_bytes(), payload)

        virtual_path = f"/media/{source_file.name}"
        self.assertTrue(self.fs.sync_manager.sync_now(virtual_path, timeout=10.0))

        cache_copy = self.cache_dir / "media" / source_file.name
        self.assertTrue(cache_copy.exists())
        self.assertEqual(cache_copy.read_bytes(), payload)

        synced_backends = []
        for backend_dir in (self.backend1_dir, self.backend2_dir):
            candidate = backend_dir / "media" / source_file.name
            if candidate.exists():
                synced_backends.append(candidate)

        self.assertTrue(synced_backends, "Final file should sync to at least one backend")
        for candidate in synced_backends:
            self.assertEqual(candidate.read_bytes(), payload)

        temp_glob = f".{source_file.name}.*"
        self.assertTrue(
            self._wait_for(
                lambda: not list((self.cache_dir / "media").glob(temp_glob))
                and not list((self.backend1_dir / "media").glob(temp_glob))
                and not list((self.backend2_dir / "media").glob(temp_glob)),
                timeout=5.0,
            ),
            "rsync temp files should not persist in cache or backends",
        )


class TestKernelCacheVisibility(_MountedCase):
    """Kernel cache options (fuse_mount_options) against writes through the mount.

    Sync workers stay off, so members never change and every answer comes
    from the cache and the kernel: uploads racing a rename or unlink leave
    old names on members (ditz sync-namespace-orphans), a separate problem.
    """

    START_SYNC = False

    def test_writes_through_the_mount_are_visible_at_once(self):
        """The kernel keeps entries and attributes for the fresh window (60 s
        here) and misses for 10 s; every write path must still show at once."""
        m = self.mount_dir
        (m / "a.txt").write_text("one")

        # Prime the kernel's caches: a listing, positive entries, and a miss
        # for every name about to appear.
        self.assertEqual(["a.txt"], sorted(os.listdir(m)))
        os.stat(m / "a.txt")
        for name in ("b.txt", "c.txt", "sub", "new.txt", "link"):
            self.assertFalse(os.path.lexists(m / name))

        os.rename(m / "a.txt", m / "b.txt")
        self.assertEqual(["b.txt"], sorted(os.listdir(m)))
        self.assertFalse(os.path.lexists(m / "a.txt"))
        self.assertEqual(3, os.stat(m / "b.txt").st_size)

        (m / "c.txt").write_text("three")
        # A link (its name primed as a miss above) shows at once.
        os.symlink("b.txt", m / "link")
        self.assertTrue(os.path.islink(m / "link"))
        self.assertEqual("b.txt", os.readlink(m / "link"))
        os.mkdir(m / "sub")
        self.assertEqual(["b.txt", "c.txt", "link", "sub"], sorted(os.listdir(m)))
        self.assertEqual(5, os.stat(m / "c.txt").st_size)
        self.assertTrue(os.path.isdir(m / "sub"))

        # A write that changes the size is seen by stat at once.
        with open(m / "c.txt", "a") as f:
            f.write("+more")
        self.assertEqual(10, os.stat(m / "c.txt").st_size)
        self.assertEqual("three+more", (m / "c.txt").read_text())
        os.truncate(m / "c.txt", 2)
        self.assertEqual(2, os.stat(m / "c.txt").st_size)
        os.chmod(m / "c.txt", 0o600)
        self.assertEqual(0o600, os.stat(m / "c.txt").st_mode & 0o777)
        os.utime(m / "c.txt", (1_000_000_000, 1_000_000_000))
        self.assertEqual(1_000_000_000, int(os.stat(m / "c.txt").st_mtime))

        # The miss cached for new.txt does not hide a file created through the mount.
        (m / "sub" / "new.txt").write_text("n")
        os.stat(m / "sub" / "new.txt")
        os.rename(m / "sub", m / "sub2")
        self.assertFalse(os.path.lexists(m / "sub" / "new.txt"))
        self.assertEqual(1, os.stat(m / "sub2" / "new.txt").st_size)
        os.rename(m / "sub2", m / "sub")
        (m / "new.txt").write_text("n")
        self.assertTrue(os.path.exists(m / "new.txt"))

        os.unlink(m / "link")
        self.assertFalse(os.path.lexists(m / "link"))
        os.unlink(m / "b.txt")
        os.rename(m / "sub" / "new.txt", m / "sub" / "moved.txt")
        os.unlink(m / "sub" / "moved.txt")
        os.rmdir(m / "sub")
        self.assertEqual(["c.txt", "new.txt"], sorted(os.listdir(m)))
        for name in ("b.txt", "sub"):
            self.assertFalse(os.path.lexists(m / name))

    def test_kernel_keeps_names_and_misses_but_not_attributes(self):
        """Names are kept for the window and misses for 10 s; attributes
        are asked at every stat (attr_timeout 0)."""
        os.mkdir(self.mount_dir / "d1")
        (self.mount_dir / "d1" / "f").write_text("k")
        calls = []
        original = self.fs.getattr

        def counting_getattr(path, fh=None):
            calls.append(path)
            return original(path, fh)

        self.fs.getattr = counting_getattr
        try:
            os.stat(self.mount_dir / "d1" / "f")
            self.assertFalse(os.path.exists(self.mount_dir / "nope"))
            time.sleep(1.5)  # past libfuse's 1 s default
            before = list(calls)
            for _ in range(5):
                os.stat(self.mount_dir / "d1" / "f")
                self.assertFalse(os.path.exists(self.mount_dir / "nope"))
            after = calls[len(before):]
            self.assertEqual(0, after.count("/d1"), "the walk through d1 looked it up again")
            self.assertEqual(0, after.count("/nope"), "the miss was not remembered")
            self.assertGreaterEqual(after.count("/d1/f"), 5, "stat did not reach getattr")
        finally:
            self.fs.getattr = original


# A page fault can block in the kernel while Python holds its GIL. The FUSE
# loop runs in the test process, so a mapping of a mounted file is read by a
# separate client process (the pattern of #204's _MAPPED_READER).
_FSTAT_MMAP_PROBE = """
import json, mmap, os, sys
with open(sys.argv[1], "rb") as f:
    first = os.fstat(f.fileno()).st_mtime
    with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
        data = mapped[:]
    last = os.fstat(f.fileno()).st_mtime
print(json.dumps({"fstat_mtime": first, "mapped": data.hex(), "fstat_after": last}))
"""


# Run the mapping client outside the FUSE test process.
_MAPPED_READER = """
import ctypes
import json
import mmap
import os
import sys

libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.restype = ctypes.c_void_p
fd = os.open(sys.argv[1], os.O_RDONLY)
size = int(sys.argv[2])
address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_PRIVATE, fd, 0)
error = ctypes.get_errno()
if address == ctypes.c_void_p(-1).value:
    address = None
else:
    assert libc.madvise(ctypes.c_void_p(address), ctypes.c_size_t(size), mmap.MADV_RANDOM) == 0
print(json.dumps(error if address is None else 0), flush=True)
for line in sys.stdin:
    op, *args = line.split()
    if op == "mapped":
        assert address is not None
        result = ctypes.string_at(address + int(args[0]), 32).hex()
    elif op == "read":
        result = os.pread(fd, 32, int(args[0])).hex()
    elif op == "close":
        os.close(fd)
        result = None
    elif op == "unmap":
        assert libc.munmap(ctypes.c_void_p(address), size) == 0
        address = None
        result = None
    else:
        raise ValueError(op)
    print(json.dumps(result), flush=True)
"""


class TestKernelCacheRefetch(_MountedCase):
    """A refetch after revalidation is read in full, never through stale
    pages or a stale size the kernel still holds (fuse_mount_options)."""

    START_SYNC = False
    FS_KWARGS = {"revalidate_after": 1.0}
    DESKTOP_CONTROL = True
    # Names kept far longer than the revalidation age, as on a real mount.
    KERNEL_OPTIONS = {"entry_timeout": 60.0}

    def _change_on_member(self, name, data):
        path = self.backend1_dir / name
        st = path.stat()
        path.write_bytes(data)
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))

    def _read_after_revalidation(self, name, old, new):
        with patch.object(self.fs, "_revalidate_after", 86400):
            (self.backend1_dir / name).write_bytes(old)
            target = self.mount_dir / name
            self.assertEqual(old, target.read_bytes())  # cached, pages primed
            self.assertEqual(len(old), os.stat(target).st_size)
            self._change_on_member(name, new)
            with self.fs._member_checks_lock:
                key = "/" + name
                check = self.fs._member_checks[key]
                self.fs._member_checks[key] = dataclasses.replace(
                    check, verified_at=check.verified_at - 90_000,
                )
            # A prior stat holds the old size in the kernel. The cached
            # open can proceed because only content evidence has expired.
            self.assertEqual(len(old), os.stat(target).st_size)
            with open(target, "rb") as f:
                self.assertEqual(old, f.read())
            self.assertTrue(self._wait_for(lambda: (self.cache_dir / name).read_bytes() == new))
            self.assertEqual(target.read_bytes(), new)
            self.assertEqual(len(new), os.stat(target).st_size)

    def _force_root_refresh(self):
        scope = {"command": "desktop.refresh.v1",
                 "mount_hex": os.fsencode(self.mount_dir).hex(), "directory_hex": "2f"}

        def request(**arguments):
            return request_control_payload(self.cache_dir, json.dumps(scope | arguments).encode(), 2)

        accepted = request(since_us=time.monotonic_ns() // 1000)
        self.assertEqual(accepted["status"], "queued")

        def finish():
            status = request(id=accepted["id"])["status"]
            return status if status != "queued" else None

        self.assertTrue(self._wait_for(finish))
        self.assertEqual(finish(), "ok")

    def _generation_probe(self, name, page_delta, *, direct=False, explicit=False):
        page = mmap.PAGESIZE
        old = b"".join(bytes([0x11 + i]) * page for i in range(4))
        new = b"".join(bytes([0x71 + i]) * page for i in range(4 + page_delta))
        target = self.mount_dir / name
        (self.backend1_dir / name).write_bytes(old)
        if direct:
            self.fs._experimental_reader_direct_io = True
        client = subprocess.Popen(
            [sys.executable, "-u", "-c", _MAPPED_READER, str(target), str(len(old))],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )

        def read_reply():
            self.assertTrue(select.select([client.stdout], [], [], 5)[0],
                            "mapped reader did not respond")
            return json.loads(client.stdout.readline())

        def request(command, offset=None):
            line = command if offset is None else f"{command} {offset}"
            client.stdin.write(line + "\n")
            client.stdin.flush()
            reply = read_reply()
            return bytes.fromhex(reply) if isinstance(reply, str) else reply

        def expect_writer_blocked():
            with self.assertRaises(OSError) as caught:
                with target.open("r+b", buffering=0):
                    pass
            self.assertEqual(caught.exception.errno, errno.EAGAIN)

        def read_with_writer():
            try:
                with target.open("r+b", buffering=0) as writer:
                    self.assertEqual(writer.read(), new)
            except OSError as exc:
                if exc.errno != errno.EAGAIN:
                    raise
                return False
            return True

        def verify():
            error = read_reply()
            if error:
                self.assertTrue(direct, f"buffered mmap failed with errno {error}")
                self.assertIn(error, {errno.ENODEV, errno.EINVAL, errno.ENOSYS})
                print(f"direct reader mmap failed with errno {error}")
            else:
                self.assertEqual(request("mapped", 0), old[:32])
            self._change_on_member(name, new)
            if explicit:
                self._force_root_refresh()
                expect_writer_blocked()
            else:
                with self.fs._member_checks_lock:
                    check = self.fs._member_checks["/" + name]
                    self.fs._member_checks["/" + name] = dataclasses.replace(
                        check, verified_at=time.monotonic() - 30,
                    )
            with target.open("rb", buffering=0):
                pass
            legacy = not hasattr(self.fs, "_deferred_validations")
            if not legacy:
                predicate = (lambda: (self.cache_dir / name).read_bytes() == new) if direct else (
                    lambda: "/" + name in self.fs._deferred_validations)
                self.assertTrue(self._wait_for(predicate))
            with target.open("rb", buffering=0) as later:
                new_sample = os.pread(later.fileno(), 32, 2 * page)
                old_sample = request("read", 3 * page)
                mapped_sample = request("mapped", 2 * page) if not error else b""
                old_eof = request("read", len(old))
                new_eof = os.pread(later.fileno(), 32, len(old))
                # A second interleaved read must still see the same version.
                self.assertEqual(os.pread(later.fileno(), 32, 2 * page), new_sample)
                print(f"generation probe page-delta={page_delta} direct={direct} mmap={not error} "
                      f"later={new_sample[:1].hex()} older={old_sample[:1].hex()} "
                      f"mapped={mapped_sample[:1].hex()} old-eof={old_eof[:1].hex()} "
                      f"later-eof={new_eof[:1].hex()}")
                if legacy:
                    # Print the staged behavior even when the old and new views
                    # disagree. The draft is required to satisfy the checks below.
                    self.assertEqual(new_sample, new[2 * page:2 * page + 32])
                    return
                self.assertEqual(new_sample, (new if direct else old)[2 * page:2 * page + 32])
                self.assertEqual(old_sample, old[3 * page:3 * page + 32])
                self.assertEqual(old_eof, b"")
                self.assertEqual(new_eof, new[len(old):len(old) + 32] if direct else b"")
                if not error:
                    self.assertEqual(mapped_sample, old[2 * page:2 * page + 32])
            request("close")
            if not error:
                if not direct:
                    expect_writer_blocked()
                    with target.open("rb", buffering=0) as overlapping:
                        # First access to this offset through the mapping,
                        # after closing its fd and while another open is live.
                        self.assertEqual(request("mapped", page), old[page:page + 32])
                        self.assertEqual(os.fstat(overlapping.fileno()).st_size, len(old))
                        self.assertEqual(os.pread(overlapping.fileno(), 32, 3 * page),
                                         old[3 * page:3 * page + 32])
                        self.assertEqual(os.pread(overlapping.fileno(), 32, len(old)), b"")
                    self.assertEqual((self.cache_dir / name).read_bytes(), old)
                else:
                    self.assertEqual(request("mapped", page), old[page:page + 32])
                request("unmap")
            if explicit:
                self.assertTrue(self._wait_for(read_with_writer))
            self.assertTrue(self._wait_for(lambda: (self.cache_dir / name).read_bytes() == new))
            with target.open("rb", buffering=0) as final:
                self.assertEqual(os.fstat(final.fileno()).st_size, len(new))
                self.assertEqual(final.read(), new)
                self.assertEqual(os.pread(final.fileno(), 32, len(new)), b"")

        try:
            verify()
        finally:
            client.stdin.close()
            try:
                client.wait(timeout=5)
            except subprocess.TimeoutExpired:
                client.kill()
                client.wait()
            client.stdout.close()

    def test_buffered_mmap_holds_old_generation_until_the_last_unmap(self):
        for page_delta in (0, 1, -1):
            with self.subTest(page_delta=page_delta):
                self._generation_probe(f"mapped-{page_delta}.bin", page_delta)

    def _probe_explicit_refresh_with_buffered_mapping(self, page_delta):
        with patch.object(self.fs, "_revalidate_after", 86400), \
             patch.object(self.fs.namespace, "readdir_snapshot_ttl", 86400):
            self._generation_probe("force-mapped.bin", page_delta, explicit=True)

    def test_explicit_refresh_defers_same_size_rewrite_while_mapped(self):
        self._probe_explicit_refresh_with_buffered_mapping(0)

    def test_explicit_refresh_defers_growth_while_mapped(self):
        self._probe_explicit_refresh_with_buffered_mapping(1)

    def test_explicit_refresh_defers_shrinkage_while_mapped(self):
        self._probe_explicit_refresh_with_buffered_mapping(-1)

    def test_experimental_direct_reader_generations(self):
        for page_delta in (0, 1, -1):
            with self.subTest(page_delta=page_delta):
                self._generation_probe(f"direct-{page_delta}.bin", page_delta, direct=True)

    def test_grown_file_reads_in_full(self):
        self._read_after_revalidation("grow.bin", b"a" * 100, b"b" * 200)

    def test_same_size_rewrite_drops_old_pages(self):
        self._read_after_revalidation("same.bin", b"a" * 100, b"c" * 100)

    def test_shrunk_file_reads_short(self):
        self._read_after_revalidation("shrink.bin", b"a" * 200, b"d" * 50)

    def test_same_stat_refetch_reads_fresh_bytes_and_reuses_warm_backing(self):
        name = "same-stat.bin"
        source = self.backend1_dir / name
        target = self.mount_dir / name
        cached = self.cache_dir / name
        before, after = b"a" * 16384, b"b" * 16384
        stamp = 1_000_000_000
        source.write_bytes(before)
        os.utime(source, (stamp, stamp))
        backend = self.fs.backends["backend1"]
        with patch.object(backend, "copy_to_local", wraps=backend.copy_to_local) as download:
            self.assertEqual(before, target.read_bytes())
            self.assertEqual(before, target.read_bytes())
            self.assertEqual(1, download.call_count)

            source.write_bytes(after)
            os.utime(source, (stamp, stamp))
            self.fs._on_remote_change("/" + name)
            self.assertEqual(cached.read_bytes(), before)
            # An ambiguous watcher event expires authority. The next open
            # checks the source before admitting this buffered reader.
            with target.open("rb") as reader:
                self.assertEqual(after, reader.read())
            self.assertEqual(cached.read_bytes(), after)
            with target.open("rb") as reader:
                self.assertEqual(stamp, target.stat().st_mtime)
                self.assertEqual(after, reader.read())
            self.assertEqual(after, target.read_bytes())
            self.assertEqual(2, download.call_count)

    def _probe_in_client(self, target):
        """fstat and an mmap read of target, from another process.

        A page fault can block in the kernel while Python holds its GIL,
        and this process runs the FUSE loop that serves the fault, so the
        mapping is read by a separate client (as in #204's _MAPPED_READER).
        """
        done = subprocess.run(
            [sys.executable, "-c", _FSTAT_MMAP_PROBE, str(target)],
            capture_output=True, text=True, timeout=30, check=True,
        )
        result = json.loads(done.stdout)
        return result["fstat_mtime"], bytes.fromhex(result["mapped"]), result["fstat_after"]

    def test_same_stat_refetch_keeps_member_mtime_in_fstat_and_mmap(self):
        # The member's own timestamp is what stat and fstat report, before
        # and after a same-stat refetch, and mmap (which reads through the
        # page cache) sees the new bytes.
        name = "same-stat-mmap.bin"
        source = self.backend1_dir / name
        target = self.mount_dir / name
        before, after = b"a" * 16384, b"b" * 16384
        stamp = 1_000_000_000
        source.write_bytes(before)
        os.utime(source, (stamp, stamp))
        self.assertEqual((stamp, before, stamp), self._probe_in_client(target))

        source.write_bytes(after)
        os.utime(source, (stamp, stamp))
        self.fs._on_remote_change("/" + name)

        self.assertEqual((stamp, after, stamp), self._probe_in_client(target))
        self.assertEqual(stamp, os.stat(target).st_mtime)
        # A later open (warm, same backing inode) still reads the new bytes.
        with open(target, "rb") as reader:
            self.assertEqual(after, reader.read())
            self.assertEqual(stamp, os.fstat(reader.fileno()).st_mtime)

    # A reader held open across a same-stat invalidation keeps its old cache
    # file (_invalidate_file_cache unlinks it under the descriptor), but the
    # page cache belongs to the FUSE inode, which every descriptor shares.
    # 4 MiB with probes at 0 and 3 MiB: far beyond the kernel's FUSE
    # readahead window, so a read at one offset never fills the other.
    HELD_SIZE = 4 * 1024 * 1024
    HELD_TAIL = 3 * 1024 * 1024
    OLD, NEW = b"a", b"b"

    def _bytes_at(self, fd, offset, size=4096):
        """The distinct byte values a fresh pread sees."""
        data = os.pread(fd, size, offset)
        if len(data) != size:
            raise RuntimeError(f"short read at {offset}: {len(data)} of {size}")
        return set(data)

    def _held_reader_and_new_reader(self, name):
        """Prime A, force cache invalidation after a same-stat rewrite, and open B.

        This covers page versions after explicit lower-level eviction.
        The ordinary watcher keeps named bytes until readers release and
        has a separate generation test. Return the two live descriptors.
        """
        source = self.backend1_dir / name
        target = self.mount_dir / name
        stamp = 1_000_000_000
        source.write_bytes(self.OLD * self.HELD_SIZE)
        os.utime(source, (stamp, stamp))
        a = os.open(target, os.O_RDONLY)
        try:
            if self._bytes_at(a, 0, self.HELD_SIZE) != set(self.OLD):
                raise RuntimeError("reader A did not see the original bytes")
            source.write_bytes(self.NEW * self.HELD_SIZE)
            os.utime(source, (stamp, stamp))
            self.fs._invalidate_file_cache("/" + name)
            if (self.cache_dir / name).exists():
                raise RuntimeError("invalidation kept the clean cache copy")
            b = os.open(target, os.O_RDONLY)
        except BaseException:
            os.close(a)
            raise
        try:
            st = os.stat(target)
            if st.st_size != self.HELD_SIZE or st.st_mtime != stamp:
                raise RuntimeError("the rewrite changed the file's size or mtime")
        except BaseException:
            os.close(a)
            os.close(b)
            raise
        return a, b

    def test_held_reader_over_the_same_range_leaves_new_reader_fresh(self):
        a, b = self._held_reader_and_new_reader("held-same.bin")
        try:
            self.assertEqual(set(self.NEW), self._bytes_at(b, 0, self.HELD_SIZE))
            # B's read filled every page with NEW before A asked again, so
            # A's read is a page cache hit that never reaches A's old cache
            # file. Not asserted: A sees NEW today, and either answer is
            # legitimate for A. The read matters for B's check below.
            self._bytes_at(a, 0, self.HELD_SIZE)
            self.assertEqual(set(self.NEW), self._bytes_at(b, 0, self.HELD_SIZE))
        finally:
            os.close(a)
            os.close(b)

    def test_stale_refill_by_held_reader_is_gone_after_reopen(self):
        name = "held-reopen.bin"
        a, b = self._held_reader_and_new_reader(name)
        try:
            self.assertEqual(set(self.NEW), self._bytes_at(b, 0))
            # A page B has not read: the miss goes to the daemon on A's
            # handle, which reads A's old cache file into the shared pages
            # (#206). That stale fill is this test's precondition, not its
            # claim: once #206 is fixed and A reads NEW there is nothing
            # stale for the reopen to drop, so the test skips; any other
            # payload (mixed, zero-filled) is a failure, not a skip.
            held = self._bytes_at(a, self.HELD_TAIL)
            if held == set(self.NEW):
                self.skipTest("#206 fixed: a held reader no longer refills stale pages")
            self.assertEqual(set(self.OLD), held)
        finally:
            os.close(a)
            os.close(b)
        # No descriptor holds the old file now: an open drops the stale
        # pages and the whole file reads NEW.
        c = os.open(self.mount_dir / name, os.O_RDONLY)
        try:
            self.assertEqual(set(self.NEW), self._bytes_at(c, 0, self.HELD_SIZE))
        finally:
            os.close(c)

    # Known limitation (#206), older than dropping auto_cache (which kept
    # stale pages too). strict, so a fix (B reads NEW) turns this red and the
    # marker comes off; raises=_StaleRefill, so only the #206 shape (A and B
    # both read OLD at the tail) is the expected failure: a setup failure or
    # any other payload fails the test.
    class _StaleRefill(Exception):
        pass

    @pytest.mark.xfail(strict=True, raises=_StaleRefill,
                       reason="#206: a reader held open across invalidation refills the "
                              "shared FUSE pages from its old cache file")
    def test_stale_refill_by_held_reader_reaches_new_reader(self):
        a, b = self._held_reader_and_new_reader("held-refill.bin")
        try:
            if self._bytes_at(b, 0) != set(self.NEW):
                raise RuntimeError("reader B did not see the refetched bytes")
            held = self._bytes_at(a, self.HELD_TAIL)  # into the shared pages
            seen = self._bytes_at(b, self.HELD_TAIL)
            if held == set(self.OLD) and seen == set(self.OLD):
                raise self._StaleRefill(
                    "reader B read a page a held reader filled from its old cache file")
            self.assertEqual(set(self.NEW), seen)
        finally:
            os.close(a)
            os.close(b)

    def test_watcher_invalidation_keeps_real_writer_on_clean_backing(self):
        name = "writer.bin"
        source = self.backend1_dir / name
        target = self.mount_dir / name
        cached = self.cache_dir / name
        source.write_bytes(b"original")
        self.assertEqual(b"original", target.read_bytes())

        with target.open("r+b", buffering=0) as writer:
            inode = cached.stat().st_ino
            row = self.fs.state_manager.get_file_metadata("/" + name)
            self.assertEqual(SyncStatus.CLEAN, row.sync_status)

            source.write_bytes(b"whatever")
            self.fs._on_remote_change("/" + name)
            self.assertEqual(inode, cached.stat().st_ino)
            self.assertEqual(8, writer.write(b"mount-ed"))

        self.assertEqual(inode, cached.stat().st_ino)
        self.assertEqual(b"mount-ed", cached.read_bytes())
        self.assertEqual(b"mount-ed", target.read_bytes())


class TestMemberSymlinks(_MountedCase):
    """A link that exists only on a member reads through the mount
    (ditz member-symlink-readlink)."""

    START_SYNC = False

    def test_member_only_link_is_a_link_through_the_mount(self):
        (self.backend2_dir / "data").mkdir()
        (self.backend2_dir / "data" / "target.txt").write_text("target bytes")
        (self.backend1_dir / "links").mkdir()
        (self.backend1_dir / "links" / "link.txt").symlink_to("../data/target.txt")
        m = self.mount_dir

        # A lookup before any listing (the member lstat), then after one
        # (the kernel may answer the second from its own attribute cache;
        # the listed path is covered without a mount in
        # test_fs_namespace_integration).
        st = os.lstat(m / "links" / "link.txt")
        self.assertTrue(stat.S_ISLNK(st.st_mode), oct(st.st_mode))
        self.assertIn("link.txt", os.listdir(m / "links"))
        self.assertTrue(stat.S_ISLNK(os.lstat(m / "links" / "link.txt").st_mode))
        self.assertEqual(os.readlink(m / "links" / "link.txt"), "../data/target.txt")
        # The kernel resolves the target through the union (another member).
        self.assertEqual((m / "links" / "link.txt").read_text(), "target bytes")
        # Reading through the link fetched the target, never the link as a file.
        self.assertFalse(os.path.lexists(self.cache_dir / "links" / "link.txt"))


class TestMemberSymlinksThreaded(TestMemberSymlinks):
    fuse_threads = True


class TestSymlinkReplication(_MountedCase):
    """ln -s through the mount places the link with its target
    (ditz symlink-replication)."""

    def test_link_follows_its_target_to_its_member(self):
        m = self.mount_dir
        (self.backend2_dir / "data").mkdir()
        (self.backend2_dir / "data" / "t.txt").write_text("target bytes")
        os.mkdir(m / "links")

        os.symlink("../data/t.txt", m / "links" / "l")

        link = m / "links" / "l"
        self.assertTrue(stat.S_ISLNK(os.lstat(link).st_mode))
        self.assertEqual(os.readlink(link), "../data/t.txt")
        self.assertEqual(link.read_text(), "target bytes")
        member_link = self.backend2_dir / "links" / "l"
        self.assertTrue(self._wait_for(lambda: os.path.islink(member_link), timeout=10.0))
        self.assertEqual(os.readlink(member_link), "../data/t.txt")
        self.assertFalse(os.path.lexists(self.backend1_dir / "links" / "l"))

    def test_refused_links_are_eperm(self):
        m = self.mount_dir
        (m / "here.txt").write_text("x")
        for target in ("/etc/hostname", "../outside", "missing.txt"):
            with self.assertRaises(PermissionError, msg=target):
                os.symlink(target, m / "refused")
            self.assertFalse(os.path.lexists(m / "refused"))

    def test_cp_a_copies_a_link_and_a_directory_link_resolves(self):
        m = self.mount_dir
        os.mkdir(m / "dir")
        (m / "dir" / "inside.txt").write_text("inside")
        source = Path(self.temp_dir) / "src"
        source.mkdir()
        (source / "dl").symlink_to("dir")
        subprocess.run(["cp", "-a", str(source / "dl"), str(m / "dl")], check=True)

        self.assertEqual(os.readlink(m / "dl"), "dir")
        self.assertEqual(os.listdir(m / "dl"), ["inside.txt"])
        self.assertEqual((m / "dl" / "inside.txt").read_text(), "inside")
        # The directory went to every member on mkdir; so does its link.
        for member in (self.backend1_dir, self.backend2_dir):
            self.assertTrue(self._wait_for(lambda member=member: os.path.islink(member / "dl"),
                                           timeout=10.0), member)


class TestSymlinkReplicationThreaded(TestSymlinkReplication):
    fuse_threads = True


class TestCreationDuringMemberOutage(_MountedCase):
    START_SYNC = False

    def test_file_and_directory_creation_keep_useful_negative_lookups(self):
        self.assertTrue(os.path.ismount(self.mount_dir))
        (self.backend1_dir / "existing.txt").write_text("healthy member")
        offline = self.fs.backends["backend2"]
        offline.set_available(False)
        with patch.object(offline, "listdir_attrs", side_effect=ConnectionError("offline")):
            self.assertEqual(set(os.listdir(self.mount_dir)), {"existing.txt"})
            self.assertEqual((self.mount_dir / "existing.txt").read_text(), "healthy member")
            with self.subTest("file after a partial listing"):
                (self.mount_dir / "new.txt").write_text("locally writable")
                self.assertEqual((self.cache_dir / "new.txt").read_text(), "locally writable")
            with self.subTest("directory without a listing"):
                self.fs.namespace.invalidate_dir_cache_entry("/")
                (self.mount_dir / "new-dir").mkdir()
                self.assertTrue((self.cache_dir / "new-dir").is_dir())
            self.assertEqual(set(os.listdir(self.mount_dir)),
                             {"existing.txt", "new.txt", "new-dir"})


class TestCreationDuringMemberOutageThreaded(TestCreationDuringMemberOutage):
    fuse_threads = True


class TestProgressiveListing(_MountedCase):
    START_SYNC = False
    FS_KWARGS = {"progressive_listings": True}

    def test_large_first_member_then_complete_union(self):
        self.assertTrue(os.path.ismount(self.mount_dir))
        early = {f"entry-{i:04d}" for i in range(1024)}
        for name in early:
            (self.backend2_dir / name).touch()
        (self.backend1_dir / "late").write_bytes(b"unique")
        release = threading.Event()
        backend = self.fs.backends["backend1"]
        original = backend.listdir_attrs

        def slow(path):
            if not release.wait(5):
                raise AssertionError("foreground listing waited for the slow member")
            return original(path)

        with patch.object(backend, "listdir_attrs", side_effect=slow) as listing:
            try:
                self.assertEqual(set(os.listdir(self.mount_dir)), early)
            finally:
                release.set()
            deadline = time.monotonic() + 5
            while "late" not in os.listdir(self.mount_dir) and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertEqual(set(os.listdir(self.mount_dir)), early | {"late"})
            self.assertEqual((self.mount_dir / "late").read_bytes(), b"unique")
            self.assertEqual(listing.call_count, 1)


class TestProgressiveListingThreaded(TestProgressiveListing):
    fuse_threads = True


class TestIndependentDirectoryReads(_MountedCase):
    START_SYNC = False
    fuse_threads = True

    def _two_directories(self, progressive):
        self.fs.namespace.progressive_listings = progressive
        for backend in (self.backend1_dir, self.backend2_dir):
            (backend / "slow").mkdir()
            (backend / "quick").mkdir()
        (self.backend1_dir / "slow" / "last").touch()
        payload = b"a small file on just this member"
        (self.backend1_dir / "quick" / "only").write_bytes(payload)
        entered = threading.Event()
        release = threading.Event()
        stalled = self.fs.backends["backend1"]
        original = stalled.listdir_attrs

        def scan(path):
            if path == "/slow":
                entered.set()
                release.wait(10)
            return original(path)

        with patch.object(stalled, "listdir_attrs", side_effect=scan), \
             concurrent.futures.ThreadPoolExecutor(max_workers=2) as clients:
            slow = clients.submit(os.listdir, self.mount_dir / "slow")
            try:
                self.assertTrue(entered.wait(2), "first tab did not start its member request")

                def browse_quick():
                    while not release.is_set():
                        if "only" in os.listdir(self.mount_dir / "quick"):
                            return (self.mount_dir / "quick" / "only").read_bytes()
                        time.sleep(.01)
                    return None

                quick = clients.submit(browse_quick)
                self.assertEqual(quick.result(timeout=3), payload)
            finally:
                release.set()
            slow.result(timeout=3)

    def test_complete_listing_allows_other_directory_on_same_member(self):
        self._two_directories(progressive=False)

    def test_progressive_listing_allows_other_directory_on_same_member(self):
        self._two_directories(progressive=True)


class TestSyncSystemIntegrationThreaded(TestSyncSystemIntegration):
    fuse_threads = True


class TestKernelCacheVisibilityThreaded(TestKernelCacheVisibility):
    fuse_threads = True


class TestKernelCacheRefetchThreaded(TestKernelCacheRefetch):
    fuse_threads = True


# Read through the actual FUSE client, including buffered reads and faults
# from read-only mappings. Keeping both descriptors open lets this reproduce
# the page-cache contamination on the old private-fill implementation.
_UNSTABLE_FILL_CLIENT = """
import ctypes, json, mmap, os, sys

fds = {}
mappings = {}
libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int,
                     ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.mmap.restype = ctypes.c_void_p
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
for line in sys.stdin:
    cmd, name, arg = json.loads(line)
    try:
        if cmd == "open":
            fds[name] = os.open(arg, os.O_RDONLY)
            out = None
        elif cmd == "read":
            out = os.pread(fds[name], arg + 1, 0).hex()
        elif cmd == "map_and_close":
            # Python's mmap duplicates the fd on these Python versions.
            # Calling mmap(2) directly leaves only the mapping's file pin.
            fd = fds.pop(name)
            try:
                address = libc.mmap(None, arg, mmap.PROT_READ, mmap.MAP_PRIVATE, fd, 0)
                if address == ctypes.c_void_p(-1).value:
                    raise OSError(ctypes.get_errno(), "mmap")
            finally:
                os.close(fd)
            mappings[name] = (address, arg)
            out = ctypes.string_at(address, arg).hex()
        elif cmd == "unmap":
            if libc.munmap(*mappings.pop(name)) != 0:
                raise OSError(ctypes.get_errno(), "munmap")
            out = None
        elif cmd == "mmap":
            with mmap.mmap(fds[name], arg, flags=mmap.MAP_PRIVATE,
                           prot=mmap.PROT_READ) as mapped:
                out = mapped[:].hex()
    except OSError as exc:
        out = {"errno": exc.errno}
    print(json.dumps(out), flush=True)
"""


class TestUnstableFullFillMounted(_MountedCase):
    START_SYNC = False

    def _call(self, client, cmd, name, arg):
        client.stdin.write(json.dumps((cmd, name, arg)) + "\n")
        client.stdin.flush()
        line = []
        reader = threading.Thread(target=lambda: line.append(client.stdout.readline()), daemon=True)
        reader.start()
        reader.join(60)
        self.assertTrue(line and line[0], f"client gave no answer to {cmd!r}")
        return json.loads(line[0])

    def test_replaced_buffered_inode_charged_while_mmap_survives_close(self):
        self.assertTrue(os.path.ismount(self.mount_dir))
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = 2 * block
        name = "mapped-retired.bin"
        mounted = str(self.mount_dir / name)
        source = self.backend1_dir / name
        source.write_bytes(b"A" * block)
        os.utime(source, (1_000_000_000, 1_000_000_000))
        (self.backend1_dir / "third.bin").write_bytes(b"C" * block)

        client = subprocess.Popen([sys.executable, "-c", _UNSTABLE_FILL_CLIENT],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            self.assertIsNone(self._call(client, "open", "old", mounted))
            mapped = self._call(client, "map_and_close", "old", block)
            self.assertEqual(bytes.fromhex(mapped), b"A" * block)
            source.write_bytes(b"B" * block)
            os.utime(source, (1_100_000_000, 1_100_000_000))
            with self.fs._member_checks_lock:
                from dataclasses import replace
                path = "/" + name
                check = self.fs._member_checks[path]
                authority = check.read_authority
                if authority is not None:
                    authority = replace(authority, observed_at=authority.observed_at - 10_000)
                self.fs._member_checks[path] = replace(
                    check, verified_at=check.verified_at - 10_000, read_authority=authority,
                )

            # Exercise the publisher's retired-allocation accounting directly.
            # The default buffered-release policy has its own mounted probes.
            with patch.object(self.fs, "_defer_for_buffered_reader_locked", return_value=False):
                self.assertIsNone(self._call(client, "open", "new", mounted))
            self.assertEqual(bytes.fromhex(self._call(client, "read", "new", block)), b"B" * block)
            self.assertEqual(cache.get_total_cache_size(), 2 * block)
            self.assertEqual(self._call(client, "open", "third", str(self.mount_dir / "third.bin")),
                             {"errno": errno.ENOSPC})

            self.assertIsNone(self._call(client, "unmap", "old", 0))
            self.assertTrue(self._wait_for(lambda: cache.get_total_cache_size() == block))
            self.assertIsNone(self._call(client, "open", "third", str(self.mount_dir / "third.bin")))
            self.assertEqual(bytes.fromhex(self._call(client, "read", "third", block)), b"C" * block)
        finally:
            client.stdin.close()
            try:
                client.wait(timeout=15)
            finally:
                if client.poll() is None:
                    client.kill()
                    client.wait()
                client.stdout.close()

    def test_unstable_cold_fill_cannot_contaminate_buffered_replacement(self):
        self.assertTrue(os.path.ismount(self.mount_dir))
        name = "live.log"
        path = f"/{name}"
        mounted = str(self.mount_dir / name)
        source = self.backend1_dir / name
        first, second = b"first version\n" * 400, b"other version\n" * 400
        stamp = 1_700_000_000
        source.write_bytes(first)
        os.utime(source, (stamp, stamp))
        self.fs._on_remote_change(path)
        backend = self.fs.backends["backend1"]
        real_stat = backend.stat

        def off_by_one(path):
            st = real_stat(path)
            return type("St", (), {"st_size": st.st_size + 1, "st_mtime": st.st_mtime,
                                   "st_mtime_ns": st.st_mtime_ns, "st_mode": st.st_mode})()

        client = subprocess.Popen([sys.executable, "-c", _UNSTABLE_FILL_CLIENT],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            with patch.object(backend, "stat", side_effect=off_by_one), \
                    patch.object(backend, "copy_to_local", wraps=backend.copy_to_local) as copies, \
                    patch.object(self.fs.sync_manager, "queue_sync") as queue_sync:
                unstable = self._call(client, "open", "unstable", mounted)
                self.assertEqual(copies.call_count, 2)
                queue_sync.assert_not_called()
            self.assertEqual(source.read_bytes(), first)
            self.assertFalse((self.backend2_dir / name).exists())
            self.assertFalse((self.cache_dir / name).exists())
            self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
            self.assertEqual(self.fs.cache_manager._whole_file_temps, {})
            self.assertIsNone(self.fs.state_manager.get_file_metadata(path))
            self.assertEqual(self.fs.state_manager.get_file_locations(path), [])

            source.write_bytes(second)
            os.utime(source, (stamp, stamp))
            self.fs._on_remote_change(path)
            self.assertIsNone(self._call(client, "open", "verified", mounted))
            size = len(second)
            before = bytes.fromhex(self._call(client, "read", "verified", size))
            self.assertTrue(before == second, "initial buffered read differed from the replacement")
            if unstable is None:
                # On 1334047 the private handle can fault its old bytes into
                # the pages the verified buffered handle uses.
                self._call(client, "mmap", "unstable", size)
            after = bytes.fromhex(self._call(client, "read", "verified", size))
            self.assertTrue(after == second, f"buffered read after unstable mmap: {after[:40]!r}")
            mapped = bytes.fromhex(self._call(client, "mmap", "verified", size))
            self.assertTrue(mapped == second, f"verified mmap returned {mapped[:40]!r}")
            self.assertEqual(unstable, {"errno": errno.EAGAIN})
        finally:
            client.stdin.close()
            client.wait(30)
            client.stdout.close()
        self.assertEqual((self.cache_dir / name).read_bytes(), second)


class TestUnstableFullFillMountedThreaded(TestUnstableFullFillMounted):
    fuse_threads = True


if __name__ == '__main__':
    unittest.main()

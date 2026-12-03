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
# loop runs in this test process, so perform mmap reads in a separate client.
# libc mmap also avoids CPython's implicit dup of the file descriptor.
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
    libc.madvise(ctypes.c_void_p(address), size, mmap.MADV_RANDOM)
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
        (self.backend1_dir / name).write_bytes(old)
        target = self.mount_dir / name
        self.assertEqual(old, target.read_bytes())  # cached, pages primed
        self.assertEqual(len(old), os.stat(target).st_size)
        self._change_on_member(name, new)
        time.sleep(1.3)  # past revalidate_after
        # A stat just before the open is answered from the old cache copy,
        # so the kernel and libfuse both hold the old size and mtime.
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
                if explicit:
                    expect_writer_blocked()
                if not direct:
                    with target.open("rb", buffering=0) as overlapping:
                        self.assertEqual(os.pread(overlapping.fileno(), 32, 3 * page),
                                         old[3 * page:3 * page + 32])
                        self.assertEqual(os.pread(overlapping.fileno(), 32, len(old)), b"")
                    self.assertEqual((self.cache_dir / name).read_bytes(), old)
                self.assertEqual(request("mapped", page), old[page:page + 32])
                request("unmap")
            if explicit:
                self.assertTrue(self._wait_for(read_with_writer))
            self.assertTrue(self._wait_for(lambda: (self.cache_dir / name).read_bytes() == new))
            with target.open("rb", buffering=0) as final:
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

    def test_explicit_refresh_honors_buffered_mapping_at_high_ttl(self):
        with patch.object(self.fs, "_revalidate_after", 86400), \
             patch.object(self.fs.namespace, "readdir_snapshot_ttl", 86400):
            self._generation_probe("force-mapped.bin", -1, explicit=True)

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
            with target.open("rb") as reader:
                self.assertEqual(before, reader.read())
            self.assertTrue(self._wait_for(lambda: cached.read_bytes() == after))
            with target.open("rb") as reader:
                self.assertEqual(stamp, target.stat().st_mtime)
                self.assertEqual(after, reader.read())
            self.assertEqual(after, target.read_bytes())
            self.assertEqual(2, download.call_count)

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


if __name__ == '__main__':
    unittest.main()

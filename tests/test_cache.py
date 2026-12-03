import errno
import json
import os
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from unittest.mock import patch
from pathlib import Path

from storage.backends.local import LocalBackend
from storage.cache import PARTIAL_SUFFIX, CacheManager
from storage.cache_metadata import (
    MEMBER_ATTRS_XATTR, XATTR_CACHE_METADATA_NAME, CacheMetadataRecord, read_cache_metadata, regular_file_stat,
)
from storage.models import FileLocation, FileMetadata, SyncStatus
from storage.state import StateManager


class _ReportedBlocks:
    """Report chosen st_blocks for chosen inodes, as a compressing
    filesystem or an external xattr block would, while the extents
    (SEEK_DATA/SEEK_HOLE) stay the real ones. Patches os.fstat and
    os.lstat for the duration of the with block."""

    def __init__(self):
        self.sectors = {}
        self._real_fstat = os.fstat
        self._real_lstat = os.lstat

    def set(self, path, allocated_bytes):
        st = self._real_lstat(path)
        self.sectors[(st.st_dev, st.st_ino)] = allocated_bytes // 512

    def _wrap(self, st):
        sectors = self.sectors.get((st.st_dev, st.st_ino))
        return st if sectors is None else _StatWithBlocks(st, sectors)

    def __enter__(self):
        self._patches = [
            patch("os.fstat", lambda fd: self._wrap(self._real_fstat(fd))),
            patch("os.lstat", lambda path, *a, **k: self._wrap(self._real_lstat(path, *a, **k))),
        ]
        for p in self._patches:
            p.start()
        return self

    def __exit__(self, *exc):
        for p in reversed(self._patches):
            p.stop()


class _StatWithBlocks:
    def __init__(self, st, sectors):
        self._st = st
        self.st_blocks = sectors

    def __getattr__(self, name):
        return getattr(self._st, name)


class TestCacheLinks(unittest.TestCase):
    """Symlinks in the cache tree are not cached copies
    (ditz cache-scans-follow-symlinks)."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.cache_dir.mkdir()
        self.outside = Path(self.temp_dir) / "outside.bin"
        self.outside.write_bytes(b"x" * 100_000)
        (self.cache_dir / "small.txt").write_bytes(b"12345")
        (self.cache_dir / "big-link").symlink_to(self.outside)
        (self.cache_dir / "dangling").symlink_to(Path(self.temp_dir) / "nowhere")
        self.state_manager = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)

    def tearDown(self):
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_size_scan_does_not_charge_a_link_target(self):
        self.assertEqual(self.cache_manager._scan_total_cache_size(), self.cache_manager.block_size)
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)

    def test_a_link_is_not_cached(self):
        self.assertTrue(self.cache_manager.is_cached("/small.txt"))
        self.assertFalse(self.cache_manager.is_cached("/big-link"))
        self.assertEqual(self.cache_manager.get_cached_size("/big-link"), 0)

    def test_sync_cache_metadata_skips_a_link(self):
        metadata = FileMetadata(
            virtual_path="/big-link", size=1, checksum=None, last_access=1.0,
            last_modified=1.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        )
        self.assertFalse(self.cache_manager.sync_cache_metadata("/big-link", metadata))
        self.assertEqual(os.listxattr(str(self.outside)), [])

    def _row(self, virtual_path, **changes):
        fields = dict(
            virtual_path=virtual_path, size=100_000, checksum=None, last_access=1.0,
            last_modified=1.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        )
        fields.update(changes)
        self.state_manager.set_file_metadata(FileMetadata(**fields))

    def test_recomputable_eviction_never_truncates_through_a_link(self):
        self._row("/big-link", recomputable=True, recompute_cmd="true")
        self.cache_manager.evict_recomputable_files(1)
        self.assertEqual(self.outside.stat().st_size, 100_000)
        self.assertTrue((self.cache_dir / "big-link").is_symlink())

    def test_recomputable_eviction_refuses_a_link_swapped_in_after_the_check(self):
        # The link replaces the file between the lstat and the open.
        swapped = self.cache_dir / "swapped"
        swapped.write_bytes(b"y" * 10)
        self._row("/swapped", recomputable=True, recompute_cmd="true",
                  size=10, last_modified=swapped.stat().st_mtime)
        real_open = os.open

        def swap_then_open(path, flags, *args, **kwargs):
            if Path(path) == swapped and flags & os.O_WRONLY:
                swapped.unlink()
                swapped.symlink_to(self.outside)
            return real_open(path, flags, *args, **kwargs)

        with patch("storage.cache.os.open", side_effect=swap_then_open):
            self.cache_manager.evict_recomputable_files(1)
        self.assertTrue(swapped.is_symlink())
        self.assertEqual(self.outside.stat().st_size, 100_000)

    def test_recomputable_eviction_refuses_a_file_swapped_in_after_the_check(self):
        swapped = self.cache_dir / "swapped"
        swapped.write_bytes(b"y" * 10)
        self._row("/swapped", recomputable=True, recompute_cmd="true",
                  size=10, last_modified=swapped.stat().st_mtime)
        real_open = os.open

        def swap_then_open(path, flags, *args, **kwargs):
            if Path(path) == swapped and flags & os.O_WRONLY:
                replacement = self.cache_dir / "replacement"
                replacement.write_bytes(b"z" * 20)
                os.replace(replacement, swapped)
            return real_open(path, flags, *args, **kwargs)

        with patch("storage.cache.os.open", side_effect=swap_then_open):
            self.cache_manager.evict_recomputable_files(1)
        self.assertEqual(swapped.read_bytes(), b"z" * 20)

    def test_lru_eviction_skips_a_link(self):
        self._row("/big-link")
        self.cache_manager.evict_lru_files(1)
        self.assertTrue((self.cache_dir / "big-link").is_symlink())
        self.assertEqual(self.outside.stat().st_size, 100_000)

    def test_delete_removes_a_dangling_link_without_touching_the_size(self):
        self.cache_manager.delete_cached_file("/dangling")
        self.assertFalse(os.path.lexists(self.cache_dir / "dangling"))
        self.cache_manager.delete_cached_file("/big-link")
        self.assertFalse(os.path.lexists(self.cache_dir / "big-link"))
        self.assertTrue(self.outside.exists())
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)


class TestCacheAccounting(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.backend_dir = Path(self.temp_dir) / "backend"
        self.db_path = Path(self.temp_dir) / "state.db"
        self.cache_dir.mkdir()
        self.backend_dir.mkdir()

        self.state_manager = StateManager(str(self.db_path))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)
        self.backend = LocalBackend("backend", str(self.backend_dir))

    def tearDown(self):
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_cache_file_and_delete_update_tracked_size(self):
        source_path = self.backend_dir / "f.txt"
        source_path.write_bytes(b"abcdefghij")

        self.assertEqual(self.cache_manager.get_total_cache_size(), 0)
        self.assertTrue(self.cache_manager.cache_file("/f.txt", self.backend))
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)

        self.cache_manager.delete_cached_file("/f.txt")
        self.assertEqual(self.cache_manager.get_total_cache_size(), 0)

    def test_mark_cache_size_dirty_reconciles_external_changes(self):
        source_path = self.backend_dir / "x.bin"
        source_path.write_bytes(b"1234567890")
        self.assertTrue(self.cache_manager.cache_file("/x.bin", self.backend))
        block = self.cache_manager.block_size
        self.assertEqual(self.cache_manager.get_total_cache_size(), block)

        cache_path = self.cache_manager.get_cache_path("/x.bin")
        with open(cache_path, "ab") as f:
            f.write(b"1" * block)

        self.cache_manager.mark_cache_size_dirty()
        self.assertEqual(self.cache_manager.get_total_cache_size(), 2 * block)

    def test_clean_reads_do_not_rescan(self):
        source_path = self.backend_dir / "n.txt"
        source_path.write_bytes(b"1234")
        self.assertTrue(self.cache_manager.cache_file("/n.txt", self.backend))
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)

        def _raise_if_scanned():
            raise AssertionError("unexpected full cache scan")

        self.cache_manager._scan_total_cache_size = _raise_if_scanned

        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)
        self.assertTrue(self.cache_manager.ensure_space(1))

    @contextmanager
    def _partial(self, name):
        path = self.cache_dir / (name + PARTIAL_SUFFIX)
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.ftruncate(fd, 1 << 30)
            yield path, fd
        finally:
            self.cache_manager.close_streaming_fd(fd)

    def test_sparse_budget_counts_new_blocks_once_and_survives_a_scan(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        with self._partial("sparse") as (path, fd):
            os.setxattr(path, "user.storage.stream", b"x" * 450)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
            far = (1 << 29) + block
            with patch.object(manager, "_scan_total_cache_size", side_effect=AssertionError("repeated scan")):
                self.assertTrue(manager.write_streaming_chunk(fd, far, b"ABC"))
                self.assertEqual(manager.get_total_cache_size(), block)
                self.assertTrue(manager.write_streaming_chunk(fd, far + 1, b"xyz"))
                self.assertEqual(manager.get_total_cache_size(), block)
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"near"))
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
                self.assertFalse(manager.write_streaming_chunk(fd, block, b"overflow"))
                self.assertEqual(os.pread(fd, 4, far), b"Axyz")
                self.assertEqual(os.pread(fd, 8, block), b"\0" * 8)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            path.unlink()
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
        self.assertEqual(manager.get_total_cache_size(), 0)

    def test_concurrent_chunks_compete_for_one_allocation(self):
        manager = self.cache_manager
        manager.max_size_bytes = manager.block_size
        ready = threading.Barrier(3)
        results = []

        def write(fd):
            ready.wait(timeout=3)
            results.append(manager.write_streaming_chunk(fd, 0, b"x"))

        with self._partial("left") as (_, left), self._partial("right") as (_, right):
            workers = [threading.Thread(target=write, args=(fd,)) for fd in (left, right)]
            for worker in workers:
                worker.start()
            ready.wait(timeout=3)
            for worker in workers:
                worker.join(timeout=3)
                self.assertFalse(worker.is_alive())
            self.assertEqual(sorted(results), [False, True])
            self.assertEqual(manager.get_total_cache_size(), manager.block_size)

    def test_published_inode_and_restart_count_sparse_data_once(self):
        manager = self.cache_manager
        block = manager.block_size
        final = self.cache_dir / "published"
        with self._partial("sparse") as (temporary, fd):
            self.assertTrue(manager.write_streaming_chunk(fd, 1 << 29, b"far"))
            os.link(temporary, final)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), block)
            temporary.unlink()
            self.assertEqual(manager.get_total_cache_size(), block)

        restarted = CacheManager(self.cache_dir, self.state_manager, block)
        self.assertEqual(restarted.get_total_cache_size(), block)
        self.assertEqual(restarted.get_free_space_needed(block), block)

    def test_failed_partial_write_charges_only_the_blocks_it_wrote(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        real_pwrite = os.pwrite

        def short_then_fail(fd, data, offset):
            if offset == 0:
                return real_pwrite(fd, data[:block], offset)
            raise OSError(errno.ENOSPC, "short backing write")

        with self._partial("failed") as (path, fd):
            with patch("storage.cache.os.pwrite", side_effect=short_then_fail):
                with self.assertRaises(OSError):
                    manager.write_streaming_chunk(fd, 0, b"x" * (2 * block))
            self.assertEqual(manager.get_total_cache_size(), block)
            path.unlink()
        self.assertEqual(manager.get_total_cache_size(), 0)

    def _no_rescan(self):
        return patch.object(self.cache_manager, "_scan_total_cache_size",
                            side_effect=AssertionError("unexpected full cache scan"))

    def test_direct_writes_and_truncates_are_charged_without_a_rescan(self):
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "local.bin"
        with self._no_rescan():
            with manager.cache_size_change(path):
                path.touch()
            fd = os.open(path, os.O_RDWR)
            try:
                with manager.cache_size_change(fd=fd, span=(0, 3 * block)):
                    os.pwrite(fd, b"x" * (3 * block), 0)
                self.assertEqual(manager.get_total_cache_size(), 3 * block)
                # An overwrite allocates nothing; a write into a hole one block.
                with manager.cache_size_change(fd=fd, span=(10, 20)):
                    os.pwrite(fd, b"y" * 10, 10)
                with manager.cache_size_change(fd=fd, span=(9 * block + 1, 9 * block + 2)):
                    os.pwrite(fd, b"z", 9 * block + 1)
                self.assertEqual(manager.get_total_cache_size(), 4 * block)
                with manager.cache_size_change(path):
                    os.truncate(path, block)
                self.assertEqual(manager.get_total_cache_size(), block)
            finally:
                os.close(fd)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), block)

    def test_a_hard_linked_or_unknown_target_falls_back_to_a_rescan(self):
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "linked.bin"
        path.write_bytes(b"a")
        os.link(path, self.cache_dir / "alias.bin")
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), block)
        with manager.cache_size_change(path):
            with open(path, "ab") as f:
                f.write(b"b" * block)
        self.assertTrue(manager._size_dirty)
        self.assertEqual(manager.get_total_cache_size(), 2 * block)
        with manager.cache_size_change():
            (self.cache_dir / "other.bin").write_bytes(b"c")
        self.assertTrue(manager._size_dirty)
        self.assertEqual(manager.get_total_cache_size(), 3 * block)

    def _fill_with_dirty_bytes(self):
        manager = self.cache_manager
        dirty = self.cache_dir / "dirty.bin"
        dirty.write_bytes(b"d")
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/dirty.bin", size=1, checksum=None, last_access=1.0,
            last_modified=dirty.stat().st_mtime, sync_status=SyncStatus.DIRTY, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        manager.mark_cache_size_dirty()
        manager.max_size_bytes = manager.get_total_cache_size()

    def test_a_victim_shortfall_is_remembered_until_something_changes(self):
        manager = self.cache_manager
        block = manager.block_size
        self._fill_with_dirty_bytes()
        walks = []
        real = manager._evict_by_access

        def counting(*args, **kwargs):
            walks.append(kwargs.get("dry_run", False))
            return real(*args, **kwargs)

        with patch.object(manager, "_evict_by_access", side_effect=counting):
            self.assertFalse(manager.ensure_space(block))
            self.assertFalse(manager.ensure_space(block))
            self.assertEqual(walks, [True])
            # A descriptor closed: walk again.
            manager.note_evictable_change()
            self.assertFalse(manager.ensure_space(block))
            self.assertEqual(walks, [True, True])
            # An access-time flush alone changes nothing a walk counted.
            self.state_manager.update_access_time("/dirty.bin", accessed_at=5.0)
            self.state_manager._flush_access_updates(force=True)
            self.assertFalse(manager.ensure_space(block))
            self.assertEqual(walks, [True, True])
            # An index row changed (a member location recorded): walk again.
            self.state_manager.add_file_location(FileLocation("/dirty.bin", "member", "c", 1.0, False))
            self.assertFalse(manager.ensure_space(block))
            self.assertEqual(walks, [True, True, True])
            # And once the shortfall is old.
            with patch.object(manager, "SHORTFALL_TTL_SECONDS", 0):
                self.assertFalse(manager.ensure_space(block))
            self.assertEqual(walks, [True, True, True, True])

    def test_a_remembered_shortfall_still_lets_a_copy_turn_clean(self):
        manager = self.cache_manager
        block = manager.block_size
        self._fill_with_dirty_bytes()
        self.assertFalse(manager.ensure_space(block))
        row = self.state_manager.get_file_metadata("/dirty.bin")
        # A sync publishes CLEAN with the member it reached.
        self.state_manager.add_file_location(FileLocation("/dirty.bin", "member", "c", 1.0, False))
        self.assertTrue(self.state_manager.publish_sync_status(
            "/dirty.bin", row.dirty_generation, SyncStatus.CLEAN))
        self.assertTrue(manager.ensure_space(block))
        self.assertFalse((self.cache_dir / "dirty.bin").exists())

    def test_first_grant_refused_when_extents_exceed_allocation(self):
        """A filesystem that reports holes as data (the generic llseek)
        cannot be charged: the first grant refuses, logging once."""
        manager = self.cache_manager

        def holes_as_data(fd, start, end):
            return [(start, end)] if start < end else []

        with self._partial("llseek") as (_, fd), \
                patch.object(manager, "_extent_ranges", side_effect=holes_as_data), \
                self.assertLogs("storage.cache", "WARNING") as logged:
            self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
            self.assertFalse(manager.write_streaming_chunk(fd, 1 << 29, b"y"))
            self.assertNotIn(fd, manager._streaming_fds)
        self.assertEqual(manager.get_total_cache_size(), 0)
        self.assertEqual(len(logged.output), 1)
        self.assertIn("holes as data", logged.output[0])
        self.assertIn("Some streaming reads are not being cached", logged.output[0])

    def test_later_extent_misreports_cannot_hide_unpaid_blocks(self):
        """After the first grant the charge is what this descriptor wrote,
        so a filesystem that starts reporting holes as data (OpenZFS with
        dirty data) neither stops the budget nor is consulted."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        with self._partial("zfs") as (_, fd):
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
            with patch.object(manager, "_extent_ranges",
                              side_effect=AssertionError("extent walk on a later grant")):
                self.assertTrue(manager.write_streaming_chunk(fd, 1 << 29, b"y"))
                self.assertTrue(manager.write_streaming_chunk(fd, 1, b"z"))  # same block
                self.assertFalse(manager.write_streaming_chunk(fd, 1 << 28, b"over"))
                self.assertEqual(manager.get_total_cache_size(), 2 * block)

    def test_a_fragmented_partial_grants_without_walking_its_extents(self):
        manager = self.cache_manager
        block = manager.block_size
        with self._partial("fragmented") as (_, fd):
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"0"))
            with patch.object(manager, "_extent_ranges",
                              side_effect=AssertionError("extent walk on a later grant")):
                for index in range(1, 200):
                    self.assertTrue(manager.write_streaming_chunk(fd, 2 * index * block, b"x"))
                # Bridging two written blocks adds one block, not three.
                self.assertTrue(manager.write_streaming_chunk(fd, block, b"b" * block))
            self.assertEqual(manager.get_total_cache_size(), 201 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 201 * block)

    def test_streaming_grant_refused_without_extent_seeks(self):
        manager = self.cache_manager
        with self._partial("noseek") as (_, fd), \
                patch.object(manager, "_extent_ranges", side_effect=OSError(errno.EINVAL, "no seek")), \
                self.assertLogs("storage.cache", "WARNING"):
            self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
        self.assertEqual(manager.get_total_cache_size(), 0)

    def test_a_failed_write_charges_nothing_and_keeps_its_error(self):
        manager = self.cache_manager
        with self._partial("failed-write") as (_, fd):
            with patch("storage.cache.os.pwrite", side_effect=OSError(errno.ENOSPC, "disk full")):
                with self.assertRaises(OSError) as raised:
                    manager.write_streaming_chunk(fd, 0, b"x")
            self.assertEqual(raised.exception.errno, errno.ENOSPC)
            self.assertEqual(manager._streaming_fds[fd].bytes, 0)
            self.assertEqual(manager.get_total_cache_size(), 0)

    def test_close_streaming_fd_closes_even_when_fstat_fails(self):
        manager = self.cache_manager
        path = self.cache_dir / ("closing" + PARTIAL_SUFFIX)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
        with patch("storage.cache.os.fstat", side_effect=OSError(errno.EIO, "fstat failed")):
            manager.close_streaming_fd(fd)
        with self.assertRaises(OSError) as closed:
            os.fstat(fd)
        self.assertEqual(closed.exception.errno, errno.EBADF)
        self.assertNotIn(fd, manager._streaming_fds)
        self.assertEqual(manager.get_total_cache_size(), manager.block_size)

    def test_truncated_prefix_keeps_only_its_blocks_charged(self):
        manager = self.cache_manager
        block = manager.block_size
        with self._partial("prefix") as (path, fd):
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"p" * (2 * block)))
            self.assertTrue(manager.write_streaming_chunk(fd, 1 << 29, b"far"))
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            with self._no_rescan():
                manager.truncate_streaming_fd(fd, block + 1)
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
                self.assertEqual(manager._streaming_fds[fd].bytes, 2 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            # Promoted: the prefix is a named file the tree scan counts.
            final = self.cache_dir / "prefix"
            os.link(path, final)
            path.unlink()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
        self.assertEqual(manager.get_total_cache_size(), 2 * block)

    def test_stalled_prefix_truncate_keeps_its_charge_and_allows_other_grants(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 4 * block
        truncated, resume = threading.Event(), threading.Event()
        real_truncate = os.ftruncate

        def pause_after_truncating(fd, size):
            real_truncate(fd, size)
            truncated.set()
            self.assertTrue(resume.wait(timeout=10))

        def scan_and_grant(fd):
            return (
                manager.get_total_cache_size(),
                manager.write_streaming_chunk(fd, 0, b"x"),
                manager.write_streaming_chunk(fd, block, b"y"),
            )

        with self._partial("shrinking") as (path, fd), self._partial("other") as (_, other), \
                ThreadPoolExecutor(max_workers=2) as threads:
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"p" * (3 * block)))
            with patch("storage.cache.os.ftruncate", side_effect=pause_after_truncating):
                truncate = threads.submit(manager.truncate_streaming_fd, fd, block)
                try:
                    self.assertTrue(truncated.wait(timeout=5))
                    self.assertEqual(os.fstat(fd).st_size, block)
                    manager.mark_cache_size_dirty()
                    grants = threads.submit(scan_and_grant, other)
                    self.assertEqual(grants.result(timeout=5), (3 * block, True, False))
                    path.unlink()
                    manager.mark_cache_size_dirty()
                    self.assertEqual(manager.get_total_cache_size(), 4 * block)
                finally:
                    resume.set()
                truncate.result(timeout=5)
            with self._no_rescan():
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
                self.assertTrue(manager.write_streaming_chunk(other, block, b"y"))
        self._assert_total(2 * block)

    def test_prefix_truncate_cannot_fail_after_the_truncate(self):
        """Nothing is measured after the truncate, so an extent query that
        would fail cannot stop the caller's prefix marker."""
        manager = self.cache_manager
        block = manager.block_size
        with self._partial("prefix-measure") as (_, fd):
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"p" * (3 * block)))
            failure = OSError(errno.EIO, "truncate failed")
            with patch("storage.cache.os.ftruncate", side_effect=failure), \
                    self.assertRaises(OSError) as raised:
                manager.truncate_streaming_fd(fd, block)
            self.assertIs(raised.exception, failure)
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            with patch.object(manager, "_extent_ranges",
                              side_effect=OSError(errno.EIO, "extent query failed")):
                manager.truncate_streaming_fd(fd, block)
            self.assertEqual(os.fstat(fd).st_size, block)
            self.assertEqual(manager.get_total_cache_size(), block)

    def test_superseded_partial_charge_is_released_at_its_session_close(self):
        """A reader still holding an unlinked partial keeps its bytes, but
        the charge belongs to the session descriptor (close_streaming_fd)."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / ("superseded" + PARTIAL_SUFFIX)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        self.assertTrue(manager.write_streaming_chunk(fd, 0, b"s" * block))
        reader = os.open(path, os.O_RDONLY)
        try:
            path.unlink()
            self.assertEqual(manager.get_total_cache_size(), block)
            manager.close_streaming_fd(fd)
            self.assertEqual(manager.get_total_cache_size(), 0)
            self.assertEqual(os.pread(reader, block, 0), b"s" * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
        finally:
            os.close(reader)

    def test_publication_counts_a_sparse_inode_with_an_xattr_block_once(self):
        """One data block, one hole, and possibly an external xattr block:
        the tree scan counts what streaming charged, not st_blocks."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / ("xattr" + PARTIAL_SUFFIX)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            os.ftruncate(fd, 2 * block)
            try:
                os.setxattr(path, "user.test-large", b"x" * (block // 2))
            except OSError:
                pass  # no large xattrs here: the data-only case still holds
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"d"))
            self.assertEqual(manager.get_total_cache_size(), block)
            final = self.cache_dir / "xattr"
            os.link(path, final)
            path.unlink()
            self.assertEqual(manager.get_total_cache_size(), block)
        finally:
            manager.close_streaming_fd(fd)
        self.assertEqual(manager.get_total_cache_size(), block)

    def test_positional_write_keeps_the_total_a_scan_counts_when_allocation_changes(self):
        """A named file is charged min(data extents, allocated blocks). A
        pwrite that leaves the extents alone but changes the allocation
        (a rewrite that compresses differently) moves the charge, and the
        incremental total must stay what a fresh scan counts."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "capped"
        path.write_bytes(b"a" * (2 * block))
        fd = os.open(path, os.O_RDWR)
        try:
            with _ReportedBlocks() as reported:
                reported.set(path, block)  # two data blocks compressed into one
                manager.mark_cache_size_dirty()
                self.assertEqual(manager.get_total_cache_size(), block)
                with manager.cache_size_change(fd=fd, span=(0, block)):
                    os.pwrite(fd, b"b" * block, 0)
                    reported.set(path, 2 * block)
                grown = manager.get_total_cache_size()
                manager.mark_cache_size_dirty()
                self.assertEqual(grown, manager.get_total_cache_size())
                self.assertEqual(grown, 2 * block)
                with manager.cache_size_change(fd=fd, span=(block, 2 * block)):
                    os.pwrite(fd, b"c" * block, block)
                    reported.set(path, block)
                shrunk = manager.get_total_cache_size()
                manager.mark_cache_size_dirty()
                self.assertEqual(shrunk, manager.get_total_cache_size())
                self.assertEqual(shrunk, block)
                # Deleting refunds what was charged: nothing phantom stays.
                manager.delete_cached_file("/capped")
                self.assertEqual(manager.get_total_cache_size(), 0)
        finally:
            os.close(fd)

    def test_positional_write_past_the_cap_is_charged_from_one_measure(self):
        """The cap binds before the write but not after (the write fills a
        compressed file's tail with incompressible bytes and extends it)."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "extended"
        path.write_bytes(b"a" * (2 * block))
        fd = os.open(path, os.O_RDWR)
        try:
            with _ReportedBlocks() as reported:
                reported.set(path, block)
                manager.mark_cache_size_dirty()
                self.assertEqual(manager.get_total_cache_size(), block)
                with manager.cache_size_change(fd=fd, span=(2 * block, 3 * block)):
                    os.pwrite(fd, b"z" * block, 2 * block)
                    reported.set(path, 3 * block)
                incremental = manager.get_total_cache_size()
                manager.mark_cache_size_dirty()
                self.assertEqual(incremental, manager.get_total_cache_size())
                self.assertEqual(incremental, 3 * block)
        finally:
            os.close(fd)

    def _clean_row(self, name, *, last_access):
        cache_path = self.cache_dir / name
        st = cache_path.lstat()
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path=f"/{name}", size=st.st_size, checksum="c", last_access=last_access,
            last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        self.state_manager.add_file_location(FileLocation(f"/{name}", "member", "c", 1.0, False))

    def test_an_installed_inode_is_not_evicted_while_its_session_descriptor_holds_it(self):
        """A readerless fill installs its inode, CLEAN with a member
        location, before its session descriptor closes. No FUSE descriptor
        pins it, but unlinking the name then would free nothing: eviction
        skips it, keeps reclaiming unrelated copies, and reclaims it once
        the descriptor has closed."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        partial = self.cache_dir / ("installed" + PARTIAL_SUFFIX)
        fd = os.open(partial, os.O_RDWR | os.O_CREAT, 0o600)
        closed = False
        try:
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"i" * (2 * block)))
            final = self.cache_dir / "installed"
            os.link(partial, final)
            partial.unlink()
            self._clean_row("installed", last_access=1.0)  # least recently used
            other = self.cache_dir / "other"
            with manager.cache_size_change(other):
                other.write_bytes(b"o" * block)
            self._clean_row("other", last_access=2.0)
            self.assertEqual(manager.get_total_cache_size(), 3 * block)

            # Only the installed inode could cover two blocks: refused, and
            # nothing is unlinked or credited.
            self.assertFalse(manager.ensure_space(2 * block))
            self.assertTrue(final.exists())
            self.assertTrue(other.exists())
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 3 * block)

            # An unrelated copy still makes progress.
            self.assertTrue(manager.ensure_space(block))
            self.assertFalse(other.exists())
            self.assertTrue(final.exists())
            self.assertEqual(manager.get_total_cache_size(), 2 * block)

            # A direct write to the held inode leaves the total to a rescan.
            writer = os.open(final, os.O_RDWR)
            try:
                with manager.cache_size_change(fd=writer, span=(0, 1)):
                    os.pwrite(writer, b"I", 0)
            finally:
                os.close(writer)
            self._clean_row("installed", last_access=1.0)  # the write was synced
            self.assertEqual(manager.get_total_cache_size(), 2 * block)

            manager.close_streaming_fd(fd)
            closed = True
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            # Released: the next allocation reclaims it at once (no
            # remembered shortfall stands in the way).
            self.assertTrue(manager.ensure_space(3 * block))
            self.assertFalse(final.exists())
            self.assertEqual(manager.get_total_cache_size(), 0)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
        finally:
            if not closed:
                manager.close_streaming_fd(fd)

    def test_a_write_to_an_unlinked_held_inode_moves_its_descriptor_charge(self):
        """R4: another descriptor on a held inode (here with no name left)
        grows it; the change is charged to the session descriptor, so a
        rescan agrees, a grant cannot spend the new blocks again, and the
        close releases all of them."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        partial = self.cache_dir / ("held" + PARTIAL_SUFFIX)
        fd = os.open(partial, os.O_RDWR | os.O_CREAT, 0o600)
        writer = os.open(partial, os.O_RDWR)
        try:
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"h" * block))
            partial.unlink()
            with manager.cache_size_change(fd=writer, span=(block, 3 * block)):
                os.pwrite(writer, b"w" * (2 * block), block)
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            self.assertFalse(manager.ensure_space(block))
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            # No more grants from ranges that no longer describe the inode.
            self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
        finally:
            os.close(writer)
        manager.close_streaming_fd(fd)
        self.assertEqual(manager.get_total_cache_size(), 0)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), 0)

    def _held_installed(self, name, blocks):
        """A session descriptor that wrote `blocks` blocks, its inode then
        installed at `name` (the partial name gone): held and named."""
        manager = self.cache_manager
        partial = self.cache_dir / (name + PARTIAL_SUFFIX)
        fd = os.open(partial, os.O_RDWR | os.O_CREAT, 0o600)
        self.assertTrue(manager.write_streaming_chunk(fd, 0, b"s" * (blocks * manager.block_size)))
        final = self.cache_dir / name
        os.link(partial, final)
        partial.unlink()
        return fd, final

    def _assert_total(self, expected):
        manager = self.cache_manager
        self.assertEqual(manager.get_total_cache_size(), expected)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), expected)

    def test_a_held_inode_grown_after_a_failed_pre_measurement_is_charged(self):
        """R5: the holder is found by a stat alone, so an extent query that
        fails before the write cannot hide a real grow from the charge."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        fd, final = self._held_installed("grown", 1)
        writer = os.open(final, os.O_RDWR)
        real_extents = manager._extent_ranges
        failing = [True]

        def extents(*args, **kwargs):
            if failing[0]:
                raise OSError(errno.EIO, "extent query failed")
            return real_extents(*args, **kwargs)

        try:
            with patch.object(manager, "_extent_ranges", side_effect=extents):
                with manager.cache_size_change(fd=writer, span=(block, 3 * block)):
                    failing[0] = False
                    self.assertEqual(os.pwrite(writer, b"g" * (2 * block), block), 2 * block)
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            self.assertFalse(manager.ensure_space(block))
            self._assert_total(3 * block)
        finally:
            os.close(writer)
        manager.close_streaming_fd(fd)
        self._assert_total(3 * block)
        self.assertFalse(manager.ensure_space(block))

    def test_o_trunc_of_a_held_inode_under_its_stream_charge_leaves_no_phantom(self):
        """R5: the stream charged the blocks it wrote; the installed inode
        is allocated fewer (compression). O_TRUNC through the name while a
        reader is attached frees the whole charge, not the capped part."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        fd, final = self._held_installed("compressed", 2)
        reader = os.open(final, os.O_RDONLY)
        try:
            with _ReportedBlocks() as reported:
                reported.set(final, block)  # two written blocks, one allocated
                self._assert_total(2 * block)
                with manager.cache_size_change(final):
                    os.close(os.open(final, os.O_WRONLY | os.O_TRUNC))
                self._assert_total(0)
                self.assertEqual(manager._streaming_fds[fd].bytes, 0)
                self.assertTrue(manager.ensure_space(2 * block))
        finally:
            os.close(reader)
        manager.close_streaming_fd(fd)
        self._assert_total(0)

    def test_a_held_inode_changed_through_a_hard_link_alias_is_charged_once(self):
        manager = self.cache_manager
        block = manager.block_size
        fd, final = self._held_installed("aliased", 2)
        alias = self.cache_dir / "alias"
        os.link(final, alias)
        self._assert_total(2 * block)
        with manager.cache_size_change(alias):
            os.truncate(alias, block)
        self._assert_total(block)
        manager.close_streaming_fd(fd)
        self._assert_total(block)

    def test_allocations_are_withheld_while_a_held_charge_cannot_be_measured(self):
        manager = self.cache_manager
        block = manager.block_size
        fd, final = self._held_installed("unmeasured", 1)
        writer = os.open(final, os.O_RDWR)
        real_fstat = os.fstat

        def fstat(target):
            if target == fd:
                raise OSError(errno.EIO, "fstat failed")
            return real_fstat(target)

        try:
            with patch("os.fstat", side_effect=fstat):
                with self.assertLogs("storage.cache", "WARNING") as warned:
                    with manager.cache_size_change(fd=writer, span=(block, 2 * block)):
                        os.pwrite(writer, b"g" * block, block)
                self.assertEqual(len(warned.records), 1)
                self.assertTrue(manager._streaming_fds[fd].unmeasured)
                with self.assertNoLogs("storage.cache", "WARNING"):  # not per grant
                    self.assertFalse(manager.ensure_space(block))
                    self.assertFalse(manager.ensure_space(block))
                # R6: with a rescan pending, a competing stream's grant is
                # refused (its bytes go uncached), not failed with the held
                # descriptor's error: the scan never stats it.
                manager.mark_cache_size_dirty()
                with self._partial("competing") as (_, other):
                    self.assertFalse(manager.write_streaming_chunk(other, 0, b"c"))
                    self.assertEqual(os.pread(other, 1, 0), b"\0")
                # The held descriptor's own failure is still its own.
                with self.assertRaises(OSError) as raised:
                    manager.write_streaming_chunk(fd, 0, b"x")
                self.assertEqual(raised.exception.errno, errno.EIO)
            # Measurable again: the next allocation recharges and proceeds.
            with self.assertLogs("storage.cache", "INFO"):
                self.assertTrue(manager.ensure_space(block))
            self.assertFalse(manager._streaming_fds[fd].unmeasured)
            self._assert_total(2 * block)
            with self._partial("competing-after") as (competing, other):
                self.assertTrue(manager.write_streaming_chunk(other, 0, b"c"))
                self._assert_total(3 * block)
            competing.unlink()  # the helper leaves the partial's name
            manager.mark_cache_size_dirty()
        finally:
            os.close(writer)
        manager.close_streaming_fd(fd)
        self._assert_total(2 * block)

    def test_a_failed_write_to_a_held_inode_keeps_its_error(self):
        manager = self.cache_manager
        block = manager.block_size
        fd, final = self._held_installed("failing", 1)
        reader = os.open(final, os.O_RDONLY)
        try:
            with self.assertRaises(OSError) as raised:
                with manager.cache_size_change(fd=reader, span=(0, block)):
                    os.pwrite(reader, b"x", 0)
            self.assertEqual(raised.exception.errno, errno.EBADF)
            self._assert_total(block)
        finally:
            os.close(reader)
        manager.close_streaming_fd(fd)
        self._assert_total(block)

    def test_deleting_a_held_installed_inode_refunds_its_charge_once(self):
        """Nit 4: a promoted prefix is named while its session descriptor
        stays open; deleting the name, then closing, refunds the blocks
        once."""
        manager = self.cache_manager
        block = manager.block_size
        partial = self.cache_dir / ("promoted" + PARTIAL_SUFFIX)
        fd = os.open(partial, os.O_RDWR | os.O_CREAT, 0o600)
        self.assertTrue(manager.write_streaming_chunk(fd, 0, b"p" * (2 * block)))
        other = self.cache_dir / "other"
        with manager.cache_size_change(other):
            other.write_bytes(b"o" * block)
        os.link(partial, self.cache_dir / "promoted")
        partial.unlink()
        self.assertEqual(manager.get_total_cache_size(), 3 * block)
        manager.delete_cached_file("/promoted")
        self.assertEqual(manager.get_total_cache_size(), 3 * block)  # still held
        manager.close_streaming_fd(fd)
        self.assertEqual(manager.get_total_cache_size(), block)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), block)

    def _blocked_change(self, *, blocking_pwrite_after=False, **target):
        """Run a cache_size_change in a thread whose body waits on a gate.

        Returns (thread, inside, gate, run): `run(body)` is set before
        start; the body runs, then the thread waits for the gate while
        still inside the change."""
        manager = self.cache_manager
        inside, gate = threading.Event(), threading.Event()
        self.addCleanup(gate.set)
        errors = []

        def run(body):
            def target_fn():
                try:
                    with manager.cache_size_change(**target):
                        body()
                        inside.set()
                        gate.wait(timeout=10.0)
                except BaseException as exc:  # reported by the test
                    errors.append(exc)
            thread = threading.Thread(target=target_fn)
            thread.start()
            self.assertTrue(inside.wait(timeout=5.0))
            return thread

        return run, gate, errors

    def test_writes_to_one_inode_are_serialized_and_charged_once(self):
        """Two descriptors, and a hard-link alias, change one inode: each
        waits for the change in flight, so no change measures the inode
        between another's before and after."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "shared"
        path.write_bytes(b"")
        alias = self.cache_dir / "shared-alias"
        first, second = os.open(path, os.O_RDWR), os.open(path, os.O_RDWR)
        try:
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
            run, gate, errors = self._blocked_change(fd=first, span=(0, 2 * block))
            writer = run(lambda: os.pwrite(first, b"1" * (2 * block), 0))
            other = threading.Thread(target=lambda: self._change_fd(second, 2 * block, b"2"))
            other.start()
            other.join(timeout=0.5)
            self.assertTrue(other.is_alive(), "a second change to the inode did not wait")
            # A grant does not wait for either.
            self.assertTrue(manager.ensure_space(block))
            gate.set()
            writer.join(timeout=5.0)
            other.join(timeout=5.0)
            self.assertEqual(errors, [])
            self.assertEqual(manager.get_total_cache_size(), 4 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 4 * block)
            # Through an alias (two names: a rescan, but the same lock).
            os.link(path, alias)
            run, gate, errors = self._blocked_change(fd=first, span=(4 * block, 5 * block))
            writer = run(lambda: os.pwrite(first, b"3" * block, 4 * block))
            truncate = threading.Thread(target=lambda: self._truncate_path(alias, block))
            truncate.start()
            truncate.join(timeout=0.5)
            self.assertTrue(truncate.is_alive(), "a truncate through an alias did not wait")
            gate.set()
            writer.join(timeout=5.0)
            truncate.join(timeout=5.0)
            self.assertEqual(errors, [])
            self.assertEqual(os.fstat(first).st_size, block)
            self.assertEqual(manager.get_total_cache_size(), block)
        finally:
            os.close(first)
            os.close(second)

    def _change_fd(self, fd, offset, byte):
        block = self.cache_manager.block_size
        with self.cache_manager.cache_size_change(fd=fd, span=(offset, offset + 2 * block)):
            os.pwrite(fd, byte * (2 * block), offset)

    def _truncate_path(self, path, size):
        with self.cache_manager.cache_size_change(path):
            os.truncate(path, size)

    def test_a_rescan_during_a_change_is_not_added_to(self):
        """A rescan that runs while a change is in flight counts part of
        it; the change then leaves the total to another rescan instead of
        adding its delta again."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "rescanned"
        path.write_bytes(b"")
        fd = os.open(path, os.O_RDWR)
        try:
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 0)
            run, gate, errors = self._blocked_change(fd=fd, span=(0, 2 * block))
            writer = run(lambda: os.pwrite(fd, b"r" * (2 * block), 0))
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)  # the scan saw it
            gate.set()
            writer.join(timeout=5.0)
            self.assertEqual(errors, [])
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
        finally:
            os.close(fd)

    def test_eviction_skips_an_inode_with_a_change_in_flight(self):
        """A change measured the inode before and charges its delta after:
        a recompute eviction that truncated the inode in between would be
        subtracted twice (and would truncate under the change)."""
        manager = self.cache_manager
        block = manager.block_size
        victim = self.cache_dir / "victim"
        victim.write_bytes(b"v" * (2 * block))
        st = victim.lstat()
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/victim", size=st.st_size, checksum="c", last_access=1.0,
            last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=True, recompute_cmd="true", encrypted=False, encryption_key_id=None,
        ))
        other = self.cache_dir / "other"
        other.write_bytes(b"o" * (3 * block))
        manager.mark_cache_size_dirty()
        self._assert_total(5 * block)
        run, gate, errors = self._blocked_change(path=victim)
        changing = run(lambda: None)  # measured; about to change it
        self.assertFalse(manager.evict_recomputable_files(block))
        self.assertEqual(victim.stat().st_size, 2 * block)
        gate.set()
        changing.join(timeout=5.0)
        self.assertEqual(errors, [])
        self._assert_total(5 * block)

    def _in_flight_write(self, name, blocks, *, append=False):
        """A direct write of `blocks` new blocks whose bytes are on disk,
        held inside cache_size_change before it settles."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / name
        path.write_bytes(b"")
        flags = os.O_RDWR | (os.O_APPEND if append else 0)
        fd = os.open(path, flags)
        self.addCleanup(os.close, fd)
        target = ({"fd": fd, "growth": blocks * block} if append
                  else {"fd": fd, "span": (0, blocks * block)})
        run, gate, errors = self._blocked_change(**target)
        if append:
            writer = run(lambda: os.write(fd, b"w" * (blocks * block)))
        else:
            writer = run(lambda: os.pwrite(fd, b"w" * (blocks * block), 0))
        self.assertEqual(os.fstat(fd).st_size, blocks * block)
        return writer, gate, errors

    def test_a_grant_counts_the_bytes_an_in_flight_write_put_on_disk(self):
        """The written blocks of a write not yet settled are spent: a
        stream whose chunk fits only without them is refused, and nothing
        is evicted for blocks not on disk yet."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        self._assert_total(0)
        writer, gate, errors = self._in_flight_write("a", 2)
        with self._partial("b") as (_, b):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))  # third block fits
            self.assertFalse(manager.write_streaming_chunk(b, block, b"y"))  # a fourth does not
            gate.set()
            writer.join(timeout=5.0)
            self.assertEqual(errors, [])
            self._assert_total(3 * block)
            self.assertFalse(manager.write_streaming_chunk(b, block, b"y"))

    def test_an_in_flight_append_counts_its_written_bytes(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        self._assert_total(0)
        writer, gate, errors = self._in_flight_write("appended", 2, append=True)
        with self._partial("b") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            gate.set()
            writer.join(timeout=5.0)
            self.assertEqual(errors, [])
            self._assert_total(2 * block)

    def test_a_rescan_during_an_in_flight_write_counts_it_once(self):
        """A rescan in the interval counts the written blocks. The pending
        allowance still holds admits back until settlement (conservative:
        it may overlap what the scan saw); the settlement then rescans
        instead of adding its delta, so the total counts them once."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        self._assert_total(0)
        writer, gate, errors = self._in_flight_write("a", 2)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), 2 * block)
        with self._partial("b") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            gate.set()
            writer.join(timeout=5.0)
            self.assertEqual(errors, [])
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertFalse(manager.write_streaming_chunk(b, block, b"y"))
            self._assert_total(3 * block)

    def test_unrelated_grants_with_ample_room_ignore_in_flight_writes(self):
        manager = self.cache_manager
        block = manager.block_size
        self._assert_total(0)
        writer, gate, errors = self._in_flight_write("a", 2)
        with self._partial("b") as (_, b), \
                patch.object(manager, "_evict_if_still_clean",
                             side_effect=AssertionError("evicted with ample room")):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x" * (4 * block)))
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_r7_growth_landing_between_a_scan_and_its_rebase_is_counted(self):
        """R7 (1): a write lands after the rescan measured its inode and
        before the in-flight record is re-based; neither may miss it."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "between"
        path.write_bytes(b"")
        fd = os.open(path, os.O_RDWR)
        self.addCleanup(os.close, fd)
        self._assert_total(0)
        go, landed = threading.Event(), threading.Event()
        run, gate, errors = self._blocked_change(fd=fd, span=(0, 2 * block))

        def body():
            # Inside the change, outside the cache lock.
            threading.Thread(target=lambda: (go.wait(5.0), os.pwrite(fd, b"l" * (2 * block), 0),
                                             landed.set())).start()

        writer = run(body)
        real_scan = manager._scan_total_cache_size

        def scan_then_land():
            total = real_scan()
            go.set()
            self.assertTrue(landed.wait(5.0))
            return total

        manager.mark_cache_size_dirty()
        with patch.object(manager, "_scan_total_cache_size", side_effect=scan_then_land):
            manager.get_total_cache_size()
        gate.set()
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(manager.get_total_cache_size(), 2 * block)

    def test_r7_last_close_during_a_direct_write_keeps_its_growth(self):
        """R7 (2): the download's last close moves a held inode to the tree
        while a direct write to it is in flight; what the write adds after
        the close must still be charged."""
        manager = self.cache_manager
        block = manager.block_size
        fd, final = self._held_installed("closing", 1)
        writer_fd = os.open(final, os.O_RDWR)
        self.addCleanup(os.close, writer_fd)
        self._assert_total(block)
        run, gate, errors = self._blocked_change(fd=writer_fd, span=(block, 3 * block))
        after_close, landed = threading.Event(), threading.Event()

        def body():
            threading.Thread(target=lambda: (after_close.wait(5.0),
                                             os.pwrite(writer_fd, b"g" * (2 * block), block),
                                             landed.set())).start()

        writer = run(body)
        manager.close_streaming_fd(fd)
        after_close.set()
        self.assertTrue(landed.wait(5.0))  # the pwrite lands before settlement
        gate.set()
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(os.fstat(writer_fd).st_size, 3 * block)
        self.assertEqual(manager.get_total_cache_size(), 3 * block)

    def test_r7_an_unmeasured_in_flight_write_is_not_counted_as_zero(self):
        """R7 (3): the write's measurement before failed, so its record is
        unknown; the blocks it then puts on disk must still stop a grant
        that only fits without them."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        self._assert_total(0)
        path = self.cache_dir / "unknown"
        path.write_bytes(b"")
        fd = os.open(path, os.O_RDWR)
        self.addCleanup(os.close, fd)
        real_extents = manager._extent_ranges
        failing = [True]

        def extents(*args, **kwargs):
            if failing[0]:
                raise OSError(errno.EIO, "extent query failed")
            return real_extents(*args, **kwargs)

        with patch.object(manager, "_extent_ranges", side_effect=extents):
            run, gate, errors = self._blocked_change(fd=fd, span=(0, 2 * block))

            def body():
                failing[0] = False
                os.pwrite(fd, b"u" * (2 * block), 0)

            writer = run(body)
        with self._partial("b") as (_, b):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertFalse(manager.write_streaming_chunk(b, block, b"y"))
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_an_overwrite_that_lifts_the_allocation_cap_is_bounded(self):
        """R7 qualification: a compressed file (three data blocks in one
        allocated) charged one block; a one-block overwrite stops it
        compressing, and its charge rises by two blocks, more than the
        span. The allowance covers the hidden data, so a stream is not
        admitted into those blocks."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        path = self.cache_dir / "compressed"
        path.write_bytes(b"c" * (3 * block))
        fd = os.open(path, os.O_RDWR)
        self.addCleanup(os.close, fd)
        with _ReportedBlocks() as reported:
            reported.set(path, block)
            manager.mark_cache_size_dirty()
            self._assert_total(block)
            run, gate, errors = self._blocked_change(fd=fd, span=(0, block))

            def overwrite():
                os.pwrite(fd, b"x" * block, 0)
                reported.set(path, 3 * block)

            writer = run(overwrite)
            with self._partial("b") as (_, b):
                self.assertFalse(manager.write_streaming_chunk(b, 0, b"y"))
                gate.set()
                writer.join(timeout=5.0)
                self.assertEqual(errors, [])
                self._assert_total(3 * block)
                self.assertFalse(manager.write_streaming_chunk(b, 0, b"y"))

    def test_a_sparse_file_written_in_flight_holds_back_only_its_span(self):
        """No whole logical file: a sparse file with one data block in a
        large size holds back one block while a one-block write is in
        flight, and a grant that fits beside that is admitted."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 4 * block
        path = self.cache_dir / "sparse-large"
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        self.addCleanup(os.close, fd)
        os.ftruncate(fd, 1 << 30)
        os.pwrite(fd, b"d", 0)
        manager.mark_cache_size_dirty()
        self._assert_total(block)
        run, gate, errors = self._blocked_change(fd=fd, span=(1 << 29, (1 << 29) + block))
        writer = run(lambda: os.pwrite(fd, b"w" * block, 1 << 29))
        with self._partial("b") as (_, b), \
                patch.object(manager, "_evict_if_still_clean",
                             side_effect=AssertionError("evicted for an allowance")):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"y" * (2 * block)))
            self.assertFalse(manager.write_streaming_chunk(b, 2 * block, b"z"))
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_a_stuck_stream_write_keeps_its_grant_reserved(self):
        """The partial's pwrite runs without the cache lock: its grant is
        reserved first, so another stream cannot be granted the same
        blocks meanwhile, and the reservation settles to the blocks the
        bytes reached."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        with self._partial("stuck") as (_, a), self._partial("other") as (_, b):
            entered, release = threading.Event(), threading.Event()
            self.addCleanup(release.set)
            real_pwrite = os.pwrite

            def pwrite(fd, data, offset):
                if fd == a:
                    entered.set()
                    release.wait(timeout=10.0)
                return real_pwrite(fd, data, offset)

            results = []
            with patch("os.pwrite", side_effect=pwrite):
                writer = threading.Thread(
                    target=lambda: results.append(manager.write_streaming_chunk(a, 0, b"a" * (2 * block))))
                writer.start()
                self.assertTrue(entered.wait(timeout=5.0))
                self.assertFalse(manager.write_streaming_chunk(b, 0, b"b"))  # not blocked, refused
                self.assertEqual(manager.get_total_cache_size(), 0)
                release.set()
                writer.join(timeout=5.0)
            self.assertEqual(results, [True])
            self.assertEqual(manager._stream_reserved, 0)
            self._assert_total(2 * block)
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"b"))

    def _full_with_victim(self, victim_blocks, dirty_blocks=2, *, before_write=None,
                          second_victim=False, second_blocks=1, second_access=2.0):
        """A cache filled exactly by an unevictable dirty file and one
        recoverable CLEAN victim, with a direct write holding back one
        block of allowance (in flight, nothing written yet). before_write
        runs once the cache is full, before the write goes in flight."""
        manager = self.cache_manager
        block = manager.block_size
        (self.cache_dir / "dirty").write_bytes(b"d" * (dirty_blocks * block))
        victim = self.cache_dir / "victim"
        victim.write_bytes(b"v" * (victim_blocks * block))
        self._clean_row("victim", last_access=1.0)
        if second_victim:
            (self.cache_dir / "second").write_bytes(b"s" * (second_blocks * block))
            self._clean_row("second", last_access=second_access)
        total_blocks = dirty_blocks + victim_blocks + (second_blocks if second_victim else 0)
        manager.max_size_bytes = total_blocks * block
        manager.mark_cache_size_dirty()
        self._assert_total(manager.max_size_bytes)
        if before_write is not None:
            before_write()
        target = self.cache_dir / "written"
        target.write_bytes(b"")
        fd = os.open(target, os.O_RDWR)
        self.addCleanup(os.close, fd)
        run, gate, errors = self._blocked_change(fd=fd, span=(0, block))
        writer = run(lambda: None)
        return victim, writer, gate, errors

    def test_a_grant_the_allowance_defeats_evicts_nothing(self):
        """R8: budget 3B, dirty 2B, only victim 1B, an allowance of B, a
        stream asking B. Its own need takes the victim, but with the
        allowance it still cannot run, so the victim is kept and the
        refusal is not remembered as a victim shortfall."""
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(1)
        with self._partial("b") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertTrue(victim.exists())
            self.assertIsNone(manager._shortfall)
            gate.set()
            writer.join(timeout=5.0)
            self.assertEqual(errors, [])
            # Settled: the same grant now takes the victim and runs.
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertFalse(victim.exists())

    def test_a_victim_that_covers_the_allowance_too_is_taken(self):
        """R8 positive: the one victim the grant's own need selects (2B)
        also covers the allowance (B), so it is evicted and the grant runs;
        nothing beyond it is selected."""
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2)
        with self._partial("b") as (_, b):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertFalse(victim.exists())
            self.assertTrue((self.cache_dir / "dirty").exists())
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def _gated_growth(self, virtual_path):
        """An empty member file that grows by one block on the first copy."""
        source = self.backend_dir / virtual_path.lstrip("/")
        source.touch()
        os.utime(source, (1_000_000_000, 1_000_000_000))
        copying, grow = threading.Event(), threading.Event()
        self.addCleanup(grow.set)
        payload = b"g" * self.cache_manager.block_size

        class GrowingBackend(LocalBackend):
            def copy_to_local(self, virtual_path, local_path):
                if not copying.is_set():
                    copying.set()
                    assert grow.wait(10.0)
                    source.write_bytes(payload)
                    os.utime(source, (1_100_000_000, 1_100_000_000))
                return super().copy_to_local(virtual_path, local_path)

        backend = GrowingBackend("member", str(self.backend_dir))
        return backend, backend.stat(virtual_path), copying, grow

    def test_the_victim_prefix_that_covers_the_allowance_too_is_taken(self):
        manager = self.cache_manager
        block = manager.block_size

        def make_second_oldest():
            self.state_manager.update_access_time("/victim", accessed_at=3.0)

        victim, writer, gate, errors = self._full_with_victim(
            2, second_victim=True, before_write=make_second_oldest,
        )
        second = self.cache_dir / "second"
        try:
            with self._partial("stream") as (_, fd):
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x" * (2 * block)))
                self.assertFalse(victim.exists())
                self.assertFalse(second.exists())
                self.assertTrue((self.cache_dir / "dirty").exists())
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    @contextmanager
    def _whole_copy_awaiting_confirmation(self, first_blocks):
        manager = self.cache_manager
        source = self.backend_dir / "retry"
        source.touch()
        confirming, confirm = threading.Event(), threading.Event()
        retrying, finish = threading.Event(), threading.Event()
        temps, outcomes = [], []

        class RetryingBackend(LocalBackend):
            def copy_to_local(self, virtual_path, local_path):
                path = Path(local_path)
                if not temps:
                    temps.append(path)
                    path.write_bytes(b"t" * (first_blocks * manager.block_size))
                else:
                    retrying.set()
                    assert finish.wait(10.0)
                    path.write_bytes(b"")

            def stat(self, virtual_path):
                confirming.set()
                assert confirm.wait(10.0)
                return super().stat(virtual_path)

        backend = RetryingBackend("member", str(self.backend_dir))

        def fetch():
            try:
                outcomes.append(manager.fetch_into_cache(
                    backend, "/retry", self.cache_dir / "retry", member_stat=source.stat(),
                ))
            except Exception as exc:
                outcomes.append(exc)

        thread = threading.Thread(target=fetch)
        thread.start()
        try:
            self.assertTrue(confirming.wait(5.0))
            yield thread, temps[0], confirm, retrying
        finally:
            confirm.set()
            finish.set()
            thread.join(timeout=5.0)
        self.assertEqual(outcomes, [True])

    def test_confirmation_retry_cannot_unlink_while_eviction_is_applying(self):
        self._check_confirmation_retry_waits_for_eviction(finishing=False)

    def test_confirmation_retry_cannot_unlink_while_copy_growth_is_evicting(self):
        self._check_confirmation_retry_waits_for_eviction(finishing=True)

    def _check_confirmation_retry_waits_for_eviction(self, *, finishing):
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2)
        manager.max_size_bytes += block
        retry_lock_attempt = threading.Event()
        original_lock = manager._lock
        original_unlink = manager._unlink_eviction_victim

        try:
            with self._whole_copy_awaiting_confirmation(1) as (copy, temp, confirm, retrying):
                class ObservedLock:
                    def __enter__(self):
                        if threading.current_thread() is copy:
                            retry_lock_attempt.set()
                        return original_lock.__enter__()

                    def __exit__(self, *exc):
                        return original_lock.__exit__(*exc)

                def unlink(path, cache_path):
                    confirm.set()
                    self.assertTrue(retry_lock_attempt.wait(5.0))
                    self.assertTrue(temp.exists())
                    self.assertFalse(retrying.is_set())
                    original_unlink(path, cache_path)

                with patch.object(manager, "_lock", ObservedLock()), \
                        patch.object(manager, "_unlink_eviction_victim", side_effect=unlink):
                    if finishing:
                        source = self.backend_dir / "grown"
                        source.write_bytes(b"g" * block)
                        self.assertTrue(manager.fetch_into_cache(
                            self.backend, "/grown", self.cache_dir / "grown", member_stat=source.stat(),
                        ))
                    else:
                        with self._partial("stream") as (_, fd):
                            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertFalse(victim.exists())
                self.assertTrue(retrying.wait(5.0))
                self.assertFalse(temp.exists())
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_confirmation_retry_can_leave_only_the_allowance_shortfall(self):
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2)
        manager.max_size_bytes += block
        try:
            with self._whole_copy_awaiting_confirmation(1) as (_, temp, confirm, retrying), \
                    self._partial("stream") as (_, fd):
                confirm.set()
                self.assertTrue(retrying.wait(5.0))
                self.assertFalse(temp.exists())
                self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertTrue(victim.exists())
                self.assertIsNone(manager._shortfall)
                gate.set()
                writer.join(timeout=5.0)
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertTrue(victim.exists())
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_confirmation_retry_can_leave_room_for_the_allowance_too(self):
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2)
        manager.max_size_bytes += 2 * block
        try:
            with self._whole_copy_awaiting_confirmation(2) as (_, temp, confirm, retrying), \
                    self._partial("stream") as (_, fd):
                confirm.set()
                self.assertTrue(retrying.wait(5.0))
                self.assertFalse(temp.exists())
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertTrue(victim.exists())
                self.assertIsNone(manager._shortfall)
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_confirmation_retry_makes_whole_copy_wait_for_just_the_allowance(self):
        self._check_confirmation_retry_with_zero_base_for_whole_copy(combined_fits=False)

    def test_confirmation_retry_leaves_room_for_whole_copy_and_allowance(self):
        self._check_confirmation_retry_with_zero_base_for_whole_copy(combined_fits=True)

    def _check_confirmation_retry_with_zero_base_for_whole_copy(self, *, combined_fits):
        manager = self.cache_manager
        manager.ALLOWANCE_WAIT_SECONDS = 5.0
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2)
        free_after_retry = 2 if combined_fits else 1
        manager.max_size_bytes += free_after_retry * block
        destination = self.cache_dir / "grown"
        payload = b"g" * block
        source = self.backend_dir / "grown"
        source.write_bytes(payload)
        waiting = threading.Event()
        outcomes = []
        real_wait = manager._settled.wait

        def fetch():
            try:
                outcomes.append(manager.fetch_into_cache(
                    self.backend, "/grown", destination, member_stat=source.stat(),
                ))
            except OSError as exc:
                outcomes.append(exc)

        def wait(seconds):
            waiting.set()
            return real_wait(seconds)

        copy = threading.Thread(target=fetch)
        try:
            with self._whole_copy_awaiting_confirmation(free_after_retry) as (_, temp, confirm, retrying), \
                    patch.object(manager._settled, "wait", side_effect=wait):
                confirm.set()
                self.assertTrue(retrying.wait(5.0))
                self.assertFalse(temp.exists())
                copy.start()
                if not combined_fits:
                    self.assertTrue(waiting.wait(5.0))
                    self.assertFalse(destination.exists())
                    self.assertTrue(victim.exists())
                    self.assertIsNone(manager._shortfall)
                    gate.set()
                    writer.join(timeout=5.0)
                copy.join(timeout=5.0)
                self.assertFalse(copy.is_alive())
                self.assertEqual(outcomes, [True])
                self.assertEqual(destination.read_bytes(), payload)
                self.assertTrue(victim.exists())
                self.assertIsNone(manager._shortfall)
                self.assertEqual(waiting.is_set(), not combined_fits)
        finally:
            gate.set()
            writer.join(timeout=5.0)
            if copy.ident is not None:
                copy.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_confirmation_retry_shortens_the_victim_prefix_for_whole_copy_growth(self):
        manager = self.cache_manager
        block = manager.block_size
        victim, writer, gate, errors = self._full_with_victim(2, second_victim=True)
        second = self.cache_dir / "second"
        source = self.backend_dir / "grown"
        source.write_bytes(b"g" * block)
        try:
            with self._whole_copy_awaiting_confirmation(2) as (_, temp, confirm, retrying):
                self.assertEqual(manager.get_free_space_needed(block), 3 * block)
                confirm.set()
                self.assertTrue(retrying.wait(5.0))
                self.assertFalse(temp.exists())
                self.assertEqual(manager.get_free_space_needed(block), block)
                self.assertTrue(manager.fetch_into_cache(
                    self.backend, "/grown", self.cache_dir / "grown", member_stat=source.stat(),
                ))
                self.assertFalse(victim.exists())
                self.assertTrue(second.exists())
                self.assertIsNone(manager._shortfall)
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def _touch_victim_on_visit(self, visit, *, accessed_at=None):
        visits = 0

        @contextmanager
        def guard(path):
            nonlocal visits
            if path == "/victim":
                visits += 1
                if visits == visit:
                    self.cache_manager.mark_accessed(path, accessed_at=accessed_at)
            yield True

        return patch.object(self.cache_manager, "path_guard", guard)

    def test_a_stream_keeps_the_substitute_when_the_allowance_defeats_it(self):
        self._check_stream_allowance_recency(self._touch_victim_on_visit(2))

    def test_a_stream_reselects_when_a_late_demand_stamp_leaves_the_victim_oldest(self):
        self._check_stream_allowance_recency(
            self._touch_victim_on_visit(1, accessed_at=2.0), oldest_stays_oldest=True,
        )

    def test_a_stream_defers_when_both_allowance_walks_change_order(self):
        stamps = iter((1.5, 2.0))
        visits = 0

        @contextmanager
        def guard(path):
            nonlocal visits
            if path == "/victim":
                visits += 1
                stamp = next(stamps, None)
                if stamp is not None:
                    self.cache_manager.mark_accessed(path, accessed_at=stamp)
            yield True

        self._check_stream_allowance_recency(
            patch.object(self.cache_manager, "path_guard", guard), oldest_stays_oldest=True,
            before_settlement=lambda: self.assertEqual(visits, 2),
        )

    def test_a_stream_takes_the_new_oldest_when_it_covers_the_allowance(self):
        manager = self.cache_manager
        victim, writer, gate, errors = self._full_with_victim(
            1, second_victim=True, second_blocks=2, second_access=3.0,
        )
        second = self.cache_dir / "second"
        try:
            with self._partial("stream") as (_, fd), self._touch_victim_on_visit(1, accessed_at=4.0):
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertTrue(victim.exists())
                self.assertFalse(second.exists())
                self.assertIsNone(manager._shortfall)
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_a_stream_reselects_when_the_oldest_path_stops_being_busy(self):
        busy = True

        @contextmanager
        def guard(path):
            nonlocal busy
            if path == "/victim" and busy:
                busy = False
                yield False
            else:
                yield True

        self._check_stream_allowance_recency(
            patch.object(self.cache_manager, "path_guard", guard), oldest_stays_oldest=True,
        )

    def _check_stream_allowance_recency(self, access_change, *, oldest_stays_oldest=False,
                                       before_settlement=None):
        manager = self.cache_manager
        victim_blocks, second_blocks = (1, 2) if oldest_stays_oldest else (2, 1)
        victim, writer, gate, errors = self._full_with_victim(
            victim_blocks, second_victim=True, second_blocks=second_blocks, second_access=3.0,
        )
        second = self.cache_dir / "second"
        try:
            with self._partial("stream") as (_, fd), access_change:
                self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertTrue(victim.exists())
                self.assertTrue(second.exists())
                self.assertIsNone(manager._shortfall)
                if before_settlement is not None:
                    before_settlement()
                gate.set()
                writer.join(timeout=5.0)
                self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
                self.assertEqual(victim.exists(), not oldest_stays_oldest)
                self.assertEqual(second.exists(), oldest_stays_oldest)
        finally:
            gate.set()
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_a_grown_copy_keeps_the_substitute_until_the_allowance_settles(self):
        self._check_grown_copy_allowance_recency(self._touch_victim_on_visit(2))

    def test_a_grown_copy_reselects_when_a_late_demand_stamp_leaves_the_victim_oldest(self):
        self._check_grown_copy_allowance_recency(
            self._touch_victim_on_visit(1, accessed_at=2.0), oldest_stays_oldest=True,
        )

    def test_a_grown_copy_takes_the_new_oldest_when_it_covers_the_allowance(self):
        self._check_grown_copy_allowance_recency(
            self._touch_victim_on_visit(1, accessed_at=4.0), reordered_covers=True,
        )

    def _check_grown_copy_allowance_recency(self, access_change, *, oldest_stays_oldest=False,
                                           reordered_covers=False):
        manager = self.cache_manager
        manager.ALLOWANCE_WAIT_SECONDS = 5.0
        block = manager.block_size
        copying, grow, waiting = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(grow.set)
        source = self.backend_dir / "grown"
        source.write_bytes(b"g" * block)

        class GrowingBackend(LocalBackend):
            def copy_to_local(self, virtual_path, local_path):
                copying.set()
                assert grow.wait(10.0)
                super().copy_to_local(virtual_path, local_path)

        backend = GrowingBackend("member", str(self.backend_dir))
        destination = self.cache_dir / "grown"
        outcome = []
        real_wait = manager._settled.wait

        def fetch():
            try:
                # Exercise post-copy excess admission with real version evidence.
                outcome.append(manager.fetch_into_cache(
                    backend, "/grown", destination, member_stat=source.stat(), expected_size=0,
                ))
            except OSError as exc:
                outcome.append(exc.errno)

        def wait(seconds):
            waiting.set()
            return real_wait(seconds)

        fetching = threading.Thread(target=fetch)
        victim_blocks, second_blocks = (1, 2) if oldest_stays_oldest or reordered_covers else (2, 1)
        victim, writer, gate, errors = self._full_with_victim(
            victim_blocks, second_victim=True, second_blocks=second_blocks, second_access=3.0,
            before_write=lambda: (fetching.start(), self.assertTrue(copying.wait(5.0))),
        )
        second = self.cache_dir / "second"
        with access_change, patch.object(manager._settled, "wait", side_effect=wait):
            grow.set()
            try:
                if reordered_covers:
                    fetching.join(timeout=3.0)
                    self.assertFalse(fetching.is_alive())
                    self.assertFalse(waiting.is_set())
                    self.assertFalse(gate.is_set())
                    self.assertTrue(victim.exists())
                    self.assertFalse(second.exists())
                    self.assertEqual(destination.read_bytes(), b"g" * block)
                else:
                    self.assertTrue(waiting.wait(5.0))
                    self.assertTrue(victim.exists())
                    self.assertTrue(second.exists())
                self.assertIsNone(manager._shortfall)
            finally:
                gate.set()
                writer.join(timeout=5.0)
                fetching.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(outcome, [True])
        self.assertEqual(destination.read_bytes(), b"g" * block)
        self.assertEqual(victim.exists(), not oldest_stays_oldest)
        self.assertEqual(second.exists(), oldest_stays_oldest)

    def test_a_grown_copy_the_allowance_defeats_evicts_nothing(self):
        """R8, whole-copy growth: a copy reserved 0 before the write went in
        flight grows by B; freeing B would take the victim but the
        allowance still leaves no room, so the copy waits its bound for
        the write to settle, then fails with ENOSPC, and the victim is
        kept."""
        manager = self.cache_manager
        manager.ALLOWANCE_WAIT_SECONDS = 0.2
        backend, probe, copying, grow = self._gated_growth("/grown")
        outcome = []

        def fetch():
            try:
                manager.fetch_into_cache(backend, "/grown", self.cache_dir / "grown", probe,
                                         expected_size=0, bound_size=0)
                outcome.append(None)
            except OSError as exc:
                outcome.append(exc.errno)

        fetching = threading.Thread(target=fetch)
        victim, writer, gate, errors = self._full_with_victim(
            1, before_write=lambda: (fetching.start(), self.assertTrue(copying.wait(5.0))))
        with patch.object(manager._settled, "wait", wraps=manager._settled.wait) as wait:
            grow.set()
            fetching.join(timeout=5.0)
        wait.assert_called()
        self.assertEqual(outcome, [errno.ENOSPC])
        self.assertTrue(victim.exists())
        self.assertFalse((self.cache_dir / "grown").exists())
        self.assertIsNone(manager._shortfall)
        gate.set()
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_writes_overlapping_grants_after_one_invalidation_scan_once(self):
        """R8 (rescan chain): after one invalidation, a grant's rescan
        overlaps a direct write in flight. That write's settlement must not
        mark the total dirty again, or every later grant rescans the whole
        tree while writes keep overlapping."""
        manager = self.cache_manager
        block = manager.block_size
        path = self.cache_dir / "chained"
        path.write_bytes(b"")
        fd = os.open(path, os.O_RDWR)
        self.addCleanup(os.close, fd)
        self._assert_total(0)
        manager.mark_cache_size_dirty()  # the one invalidation
        real_scan = manager._scan_total_cache_size
        scans = []

        def counting_scan():
            scans.append(1)
            return real_scan()

        with patch.object(manager, "_scan_total_cache_size", side_effect=counting_scan):
            for k in range(5):
                run, gate, errors = self._blocked_change(fd=fd, span=(k * block, (k + 1) * block))
                writer = run(lambda k=k: os.pwrite(fd, b"w" * block, k * block))
                self.assertTrue(manager.ensure_space(block))
                gate.set()
                writer.join(timeout=5.0)
                self.assertEqual(errors, [])
            self.assertEqual(manager.get_total_cache_size(), 5 * block)
        self.assertEqual(len(scans), 1)
        self._assert_total(5 * block)

    def test_a_grown_copy_admitted_once_the_write_settles(self):
        """R8: a whole copy refused only for a pending allowance waits
        (bounded) for direct writes to settle and is then admitted, taking
        the victim its own growth needs."""
        manager = self.cache_manager
        block = manager.block_size
        backend, probe, copying, grow = self._gated_growth("/grown")
        outcome = []

        def fetch():
            try:
                outcome.append(manager.fetch_into_cache(
                    backend, "/grown", self.cache_dir / "grown", probe,
                    expected_size=0, bound_size=0))
            except OSError as exc:
                outcome.append(exc.errno)

        fetching = threading.Thread(target=fetch)
        victim, writer, gate, errors = self._full_with_victim(
            1, before_write=lambda: (fetching.start(), self.assertTrue(copying.wait(5.0))))
        waiting = threading.Event()
        real_wait = manager._settled.wait

        def noting_wait(timeout=None):
            waiting.set()
            return real_wait(timeout)

        with patch.object(manager._settled, "wait", side_effect=noting_wait):
            grow.set()
            self.assertTrue(waiting.wait(5.0))
            gate.set()  # the write settles: its allowance goes
            fetching.join(timeout=5.0)
            writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(outcome, [True])
        self.assertFalse(victim.exists())
        self.assertEqual((self.cache_dir / "grown").read_bytes(), b"g" * block)

    def _copy_waiting_for_allowance(self, expected_size, grows):
        """A whole copy refused only for a pending allowance, waiting in
        _admit_whole_copy (at the reservation, or at its growth check when
        `grows`). Returns (fetching thread, outcome list, copy spy,
        victim, writer, gate, errors)."""
        manager = self.cache_manager
        if grows:
            backend, probe, copying, grow = self._gated_growth("/won")
        else:
            (self.backend_dir / "won").write_bytes(b"g" * expected_size)
            backend = self.backend
            probe = backend.stat("/won")
        outcome, waiting = [], threading.Event()
        real_wait = manager._settled.wait

        def noting_wait(timeout=None):
            waiting.set()
            return real_wait(timeout)

        def fetch():
            try:
                outcome.append(manager.fetch_into_cache(
                    backend, "/won", self.cache_dir / "won", probe,
                    expected_size=expected_size, bound_size=expected_size))
            except OSError as exc:
                outcome.append(exc.errno)

        patcher = patch.object(manager._settled, "wait", side_effect=noting_wait)
        patcher.start()
        self.addCleanup(patcher.stop)
        copy = patch.object(backend, "copy_to_local", wraps=backend.copy_to_local)
        copied = copy.start()
        self.addCleanup(copy.stop)
        fetching = threading.Thread(target=fetch)
        if grows:
            before = lambda: (fetching.start(), self.assertTrue(copying.wait(5.0)))
            victim, writer, gate, errors = self._full_with_victim(1, before_write=before)
            grow.set()
        else:
            victim, writer, gate, errors = self._full_with_victim(1)
            fetching.start()
        self.assertTrue(waiting.wait(5.0))
        return fetching, outcome, copied, victim, writer, gate, errors

    def test_a_winner_installed_while_a_grown_copy_waits_keeps_the_victim(self):
        """Another fill installs the file while the grown copy waits for an
        allowance; admission sees the winner and returns without another
        transfer or an eviction."""
        fetching, outcome, copied, victim, writer, gate, errors = \
            self._copy_waiting_for_allowance(0, grows=True)
        (self.cache_dir / "won").write_bytes(b"winner")
        gate.set()
        fetching.join(timeout=5.0)
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(outcome, [False])
        copied.assert_called_once()
        self.assertTrue(victim.exists())
        self.assertEqual((self.cache_dir / "won").read_bytes(), b"winner")

    def test_a_winner_installed_while_a_reservation_waits_downloads_nothing(self):
        manager = self.cache_manager
        fetching, outcome, copied, victim, writer, gate, errors = \
            self._copy_waiting_for_allowance(manager.block_size, grows=False)
        (self.cache_dir / "won").write_bytes(b"winner")
        gate.set()
        fetching.join(timeout=5.0)
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self.assertEqual(outcome, [False])
        copied.assert_not_called()
        self.assertTrue(victim.exists())

    def _shortfall_cache(self):
        """A full cache whose only copy has no member location (not
        eligible), so a grant is a remembered victim shortfall."""
        manager = self.cache_manager
        block = manager.block_size
        kept = self.cache_dir / "kept"
        kept.write_bytes(b"k" * block)
        st = kept.lstat()
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/kept", size=st.st_size, checksum="c", last_access=1.0,
            last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        manager.max_size_bytes = block
        manager.mark_cache_size_dirty()
        self._assert_total(block)
        walks = []
        real = manager._freeable_bytes

        def counting(needed):
            walks.append(needed)
            return real(needed)

        patcher = patch.object(manager, "_freeable_bytes", side_effect=counting)
        patcher.start()
        self.addCleanup(patcher.stop)
        return kept, walks

    def test_access_only_churn_keeps_a_victim_shortfall(self):
        manager = self.cache_manager
        kept, walks = self._shortfall_cache()
        with self._partial("b") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            for _ in range(3):
                self.state_manager.update_access_time("/kept")
                self.state_manager._flush_access_updates(force=True)
                self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
        self.assertEqual(len(walks), 1)

    def test_an_eligibility_change_forgets_a_victim_shortfall(self):
        manager = self.cache_manager
        kept, walks = self._shortfall_cache()
        with self._partial("b") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            self.state_manager.add_file_location(FileLocation("/kept", "member", "c", 1.0, False))
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
        self.assertEqual(len(walks), 2)
        self.assertFalse(kept.exists())

    def test_an_eligibility_change_during_the_walk_is_not_remembered_against(self):
        """The location lands while the dry run walks (after it passed the
        row): the walk's shortfall is not remembered, so the next grant
        walks again and takes the copy."""
        manager = self.cache_manager
        kept, walks = self._shortfall_cache()
        counting = manager._freeable_bytes

        def walk_then_change(needed):
            found = counting(needed)
            if len(walks) == 1:
                self.state_manager.add_file_location(
                    FileLocation("/kept", "member", "c", 1.0, False))
            return found

        with self._partial("b") as (_, b), \
                patch.object(manager, "_freeable_bytes", side_effect=walk_then_change):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"x"))
            self.assertIsNone(manager._shortfall)
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"x"))
        self.assertEqual(len(walks), 2)

    def test_a_pure_overwrite_in_flight_holds_back_nothing(self):
        """R9 lead: an overwrite of a named file's allocated blocks can add
        no data, so an exactly fitting stream and whole copy are admitted
        while it is in flight; the same write over a hole still holds back
        its span (countercontrol)."""
        manager = self.cache_manager
        block = manager.block_size
        manager.ALLOWANCE_WAIT_SECONDS = 0.2
        path = self.cache_dir / "overwritten"
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        self.addCleanup(os.close, fd)
        os.pwrite(fd, b"a" * (2 * block), 0)
        os.ftruncate(fd, 4 * block)  # blocks 2-3 are a hole
        manager.max_size_bytes = 4 * block
        manager.mark_cache_size_dirty()
        self._assert_total(2 * block)
        run, gate, errors = self._blocked_change(fd=fd, span=(0, 2 * block))
        writer = run(lambda: os.pwrite(fd, b"o" * (2 * block), 0))
        with self._partial("stream") as (_, b):
            self.assertTrue(manager.write_streaming_chunk(b, 0, b"s"))
        backend_file = self.backend_dir / "copy.bin"
        backend_file.write_bytes(b"c" * block)
        self.assertTrue(manager.fetch_into_cache(
            self.backend, "/copy.bin", self.cache_dir / "copy.bin", self.backend.stat("/copy.bin"),
            expected_size=block, bound_size=block))
        gate.set()
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])
        self._assert_total(4 * block)
        # Countercontrol: room for one block, a write into the hole in flight.
        (self.cache_dir / "copy.bin").unlink()
        manager.mark_cache_size_dirty()
        self._assert_total(3 * block)
        run, gate, errors = self._blocked_change(fd=fd, span=(2 * block, 3 * block))
        writer = run(lambda: os.pwrite(fd, b"h" * block, 2 * block))
        with self._partial("stream2") as (_, b):
            self.assertFalse(manager.write_streaming_chunk(b, 0, b"s"))
        gate.set()
        writer.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_direct_writer_uses_space_before_the_next_stream_grant(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = block
        with self._partial("new") as (_, fd):
            with manager.cache_size_change():
                (self.cache_dir / "dirty").write_bytes(b"local content")
            self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
            self.assertEqual(manager.get_total_cache_size(), block)
            self.assertEqual((self.cache_dir / "dirty").read_bytes(), b"local content")


if __name__ == "__main__":
    unittest.main()


class _GatedBackend(LocalBackend):
    """A member whose copy_to_local writes half the file, then waits on a gate."""

    def __init__(self, name, root):
        super().__init__(name, root)
        self.started = threading.Event()
        self.gate = threading.Event()
        self.destinations = []
        self.fail = False

    def copy_to_local(self, virtual_path, local_path):
        self.destinations.append(Path(local_path))
        data = self._resolve_path(virtual_path).read_bytes()
        with open(local_path, "wb") as f:
            f.write(data[: len(data) // 2])
            f.flush()
            self.started.set()
            assert self.gate.wait(10), "gate never opened"
            if self.fail:
                raise OSError("member went away mid-transfer")
            f.write(data[len(data) // 2:])


class TestBoundedCopy(unittest.TestCase):
    """CTO-208-BOUNDED: a capped copy_to_local reads one open of the source
    and stops at the cap, however fast a writer appends (here after every
    chunk read, with the producer capped at a guard)."""

    CAP, GUARD = 40, 10_000

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.temp_dir, True)

    def appending_reader(self, read, append):
        """read() that appends to the source after every chunk it returns."""
        appended = []

        def read_and_grow(n):
            data = read(n)
            if sum(appended) < self.GUARD:
                appended.append(append())
            return data
        return read_and_grow

    def check(self, bound, dst):
        self.assertTrue(bound.grew)
        self.assertLessEqual(bound.written, self.CAP)
        self.assertLessEqual(bound.read, self.CAP + 1)
        self.assertEqual(dst.stat().st_size, self.CAP)

    def test_local_member_copy_stops_at_the_cap(self):
        from storage.backends import base, local
        root = self.temp_dir / "member"
        root.mkdir()
        src = root / "f.log"
        src.write_bytes(b"x" * self.CAP)
        backend = LocalBackend("m", str(root))
        real_stream = local.copy_bounded_stream

        def stream(read, write, bound):
            def append():
                with open(src, "ab") as f:
                    f.write(b"+" * 7)
                return 7
            return real_stream(self.appending_reader(read, append), write, bound)

        dst = self.temp_dir / "copy"
        with patch.object(base, "COPY_CHUNK", 8), patch.object(local, "copy_bounded_stream", stream), \
                base.bounded_copy(self.CAP) as bound:
            backend.copy_to_local("/f.log", dst)
        self.check(bound, dst)
        self.assertEqual(dst.read_bytes(), b"x" * self.CAP)

    def test_ssh_member_copy_stops_at_the_cap(self):
        from types import SimpleNamespace
        from storage.backends import base
        from storage.backends.ssh import SSHBackend
        data = bytearray(b"y" * self.CAP)
        offset = {"at": 0}

        class GrowingRemote:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self, n):
                chunk = bytes(data[offset["at"]:offset["at"] + n])
                offset["at"] += len(chunk)
                return chunk

            def prefetch(self, file_size=None, max_concurrent_requests=None):
                prefetches.append(file_size)

            def stat(self):
                return SimpleNamespace(st_size=len(data), st_mtime=2.0)

        prefetches = []
        remote = GrowingRemote()
        requested = []
        read = remote.read

        def recorded(n):
            requested.append(n)
            return read(n)
        remote.read = self.appending_reader(recorded, lambda: data.extend(b"+" * 7) or 7)
        sftp = SimpleNamespace(open=lambda path, mode: remote,
                               get=lambda *a: self.fail("an unbounded get"))
        backend = SSHBackend.__new__(SSHBackend)
        backend._resolve_path = lambda path: "/remote" + path
        backend.sftp_operation_timeout = 1.0
        backend._with_sftp = lambda what, path, fn, **kw: fn(sftp)
        dst = self.temp_dir / "copy"
        with patch.object(base, "COPY_CHUNK", 8), base.bounded_copy(self.CAP) as bound:
            backend.copy_to_local("/f.log", dst)
        self.check(bound, dst)
        # Read-ahead queued for the cap only, never for an open-ended size,
        # and no more than the cap requested before the one-byte probe.
        self.assertEqual(prefetches, [self.CAP])
        self.assertEqual(sum(requested[:-1]), self.CAP)
        self.assertEqual(requested[-1], 1)
        # The open handle's own attributes are the copy's evidence (S4).
        self.assertEqual([st.st_mtime for st in bound.source_stats], [2.0])

    def test_ssh_copy_is_not_replayed_after_the_source_opened(self):
        from types import SimpleNamespace
        from storage.backends import base
        from storage.backends.ssh import SSHBackend
        opens = []

        class Dropping:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def prefetch(self, file_size=None, max_concurrent_requests=None):
                pass

            def read(self, n):
                raise ConnectionResetError("connection dropped mid-copy")

        sftp = SimpleNamespace(open=lambda path, mode: opens.append(path) or Dropping())
        backend = SSHBackend.__new__(SSHBackend)
        backend._resolve_path = lambda path: "/remote" + path
        backend.sftp_operation_timeout = 1.0

        def with_sftp(what, path, fn, retry=False, **kw):
            # As _with_sftp: with retry, a connection error runs fn again.
            for attempt in range(2 if retry else 1):
                try:
                    return fn(sftp)
                except ConnectionResetError:
                    if not retry or attempt:
                        raise
        backend._with_sftp = with_sftp
        with base.bounded_copy(self.CAP), self.assertRaises(ConnectionResetError):
            backend.copy_to_local("/f.log", self.temp_dir / "copy")
        self.assertEqual(len(opens), 1)

    def test_local_copy_refuses_a_fifo_without_blocking(self):
        from storage.backends import base
        root = self.temp_dir / "member"
        root.mkdir()
        os.mkfifo(root / "f.log")  # the name became a FIFO after the probe
        result = {}

        def copy():
            try:
                with base.bounded_copy(self.CAP):
                    LocalBackend("m", str(root)).copy_to_local("/f.log", self.temp_dir / "copy")
            except OSError as exc:
                result["errno"] = exc.errno

        worker = threading.Thread(target=copy, daemon=True)
        worker.start()
        worker.join(5)
        self.assertFalse(worker.is_alive(), "the copy blocked on a FIFO")
        self.assertEqual(result.get("errno"), errno.EINVAL)

    def test_a_source_of_exactly_the_cap_copies_whole(self):
        from storage.backends import base
        root = self.temp_dir / "member"
        root.mkdir()
        (root / "f.log").write_bytes(b"z" * self.CAP)
        dst = self.temp_dir / "copy"
        with base.bounded_copy(self.CAP) as bound:
            LocalBackend("m", str(root)).copy_to_local("/f.log", dst)
        self.assertFalse(bound.grew)
        self.assertEqual(dst.read_bytes(), b"z" * self.CAP)

    def test_a_member_that_cannot_bound_its_copy_gives_eagain(self):
        state = StateManager(str(self.temp_dir / "state.db"))
        self.addCleanup(state.close)
        cache = CacheManager(self.temp_dir / "cache", state, 10_000)
        backend = LocalBackend("m", str(self.temp_dir))
        (self.temp_dir / "f.log").write_bytes(b"abc")
        with patch.object(LocalBackend, "supports_bounded_copy", False), \
                patch.object(backend, "copy_to_local",
                             side_effect=AssertionError("an unbounded copy")):
            self.assertFalse(cache.cache_file("/f.log", backend))
        self.assertEqual(cache.take_fill_errno(), errno.EAGAIN)

    def test_local_fill_rejects_a_ctime_only_change(self):
        from storage.backends import local

        state = StateManager(str(self.temp_dir / "state.db"))
        self.addCleanup(state.close)
        cache = CacheManager(self.temp_dir / "cache", state, 10_000)
        backend = LocalBackend("m", str(self.temp_dir))
        real_fstat, real_stat = os.fstat, backend.stat
        real_stream, real_copy = local.copy_bounded_stream, backend.copy_to_local

        for before_close in (True, False):
            with self.subTest(before_closing_fstat=before_close):
                path = f"/source-{before_close}.bin"
                source = self.temp_dir / path.lstrip("/")
                source.write_bytes(b"original")
                initial = source.stat()
                ctime_ns = 1_700_000_000_000_000_000

                def versioned(st):
                    # Keep the observations one nanosecond apart even on a
                    # filesystem whose clock has not ticked during the test.
                    return os.stat_result(st, {
                        "st_atime_ns": st.st_atime_ns, "st_mtime_ns": st.st_mtime_ns,
                        "st_ctime": 1_700_000_000.0, "st_ctime_ns": ctime_ns,
                    })

                def source_fstat(fd):
                    st = real_fstat(fd)
                    if (st.st_dev, st.st_ino) == (initial.st_dev, initial.st_ino):
                        return versioned(st)
                    return st

                def rewrite():
                    nonlocal ctime_ns
                    source.write_bytes(b"newbytes")
                    os.utime(source, ns=(initial.st_atime_ns, initial.st_mtime_ns))
                    ctime_ns += 1

                def stream(read, write, bound):
                    real_stream(read, write, bound)
                    if before_close:
                        rewrite()

                def copy(source_path, dest):
                    real_copy(source_path, dest)
                    if not before_close:
                        rewrite()

                with patch.object(os, "fstat", side_effect=source_fstat), \
                        patch.object(backend, "stat", side_effect=lambda p: versioned(real_stat(p))), \
                        patch.object(local, "copy_bounded_stream", side_effect=stream), \
                        patch.object(backend, "copy_to_local", side_effect=copy) as copies:
                    self.assertFalse(cache.cache_file(path, backend))
                self.assertEqual(cache.take_fill_errno(), errno.EAGAIN)
                self.assertEqual(copies.call_count, 1)
                self.assertEqual(source.read_bytes(), b"newbytes")
                self.assertFalse(cache.get_cache_path(path).exists())


class TestConfirmedLargerRetryBudget(unittest.TestCase):
    """A full fill whose member is confirmed to have grown is fetched again
    only after raising the physical reservation and logical transfer cap."""

    def make(self, blocks):
        self.temp_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.temp_dir, True)
        cache_dir = Path(self.temp_dir) / "cache"
        backend_dir = Path(self.temp_dir) / "backend"
        cache_dir.mkdir()
        backend_dir.mkdir()
        state = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.addCleanup(state.close)
        self.cache = CacheManager(cache_dir, state, 0)
        block = self.cache.block_size
        self.cache.max_size_bytes = blocks * block
        self.backend = LocalBackend("backend", str(backend_dir))
        self.source = backend_dir / "f.bin"
        self.source.write_bytes(b"x" * 100)
        self.cache_dir = cache_dir
        copy = self.backend.copy_to_local
        self.reserved_during = []

        def grows_once(path, temp):
            self.reserved_during.append(self.reservation())
            if len(self.reserved_during) == 1:
                self.source.write_bytes(b"y" * (self.cache.block_size + 100))  # after the probe: larger
            copy(path, temp)

        return patch.object(self.backend, "copy_to_local", side_effect=grows_once)

    def reservation(self):
        from storage.backends.base import current_copy_bound

        bound = current_copy_bound()
        return sum(self.cache._whole_file_temps.values()), bound.cap if bound else None

    def test_confirmed_larger_retry_reserves_the_difference(self):
        with self.make(blocks=3):
            self.assertTrue(self.cache.cache_file("/f.bin", self.backend))
        self.assertEqual(self.reserved_during, [(self.cache.block_size, 100),
                                               (2 * self.cache.block_size, self.cache.block_size + 100)])
        self.assertEqual(self.cache._whole_file_temps, {})
        self.assertEqual(self.cache.get_cache_path("/f.bin").read_bytes(), b"y" * (self.cache.block_size + 100))

    def probe_then(self, after):
        """Member stat: a probe of the original 100 bytes, then after(path)."""
        from types import SimpleNamespace
        real, seen = self.backend.stat, []

        def stats(path):
            seen.append(path)
            if len(seen) == 1:
                st = real(path)
                return SimpleNamespace(st_size=100, st_mtime=st.st_mtime, st_mode=st.st_mode)
            return after(path)
        return patch.object(self.backend, "stat", side_effect=stats)

    def test_confirmed_larger_retry_reserves_the_newer_stats_size(self):
        # The member grows after the first copy: the retry is reserved for
        # the newer stat's size, not for what the first transfer was.
        with self.make(blocks=3):
            real_copy = LocalBackend.copy_to_local.__get__(self.backend)
            calls = []

            def grows_after(path, temp):
                calls.append(self.reservation())
                real_copy(path, temp)
                if len(calls) == 1:
                    self.source.write_bytes(b"y" * (self.cache.block_size + 100))

            with patch.object(self.backend, "copy_to_local", side_effect=grows_after):
                self.assertTrue(self.cache.cache_file("/f.bin", self.backend))
        self.assertEqual(calls, [(self.cache.block_size, 100),
                                 (2 * self.cache.block_size, self.cache.block_size + 100)])
        self.assertEqual(self.cache._whole_file_temps, {})

    def test_confirmed_larger_retry_needs_a_newer_token(self):
        # CHANGED (the transfer is another size) and the stat after it has no
        # token (it failed, or reports a size but no mtime): nothing to retry
        # against, so no retry and nothing installed.
        from types import SimpleNamespace

        def fails(path):
            raise OSError(5, "stat failed")
        for after in (fails, lambda path: SimpleNamespace(st_size=400)):
            with self.subTest(after=after):
                with self.make(blocks=3), self.probe_then(after):
                    self.assertFalse(self.cache.cache_file("/f.bin", self.backend))
                self.assertEqual(self.reserved_during, [(self.cache.block_size, 100)])
                self.assertEqual(self.cache._whole_file_temps, {})
                self.assertFalse(self.cache.get_cache_path("/f.bin").exists())

    def test_confirmed_larger_retry_that_changes_again_fails(self):
        # The retry's probe is the newer stat (400 bytes, reserved); its
        # transfer then finds another size again: never installed.
        with self.make(blocks=3):
            copy = self.backend.copy_to_local.side_effect

            def grows_twice(path, temp):
                if len(self.reserved_during) == 1:
                    self.source.write_bytes(b"z" * (self.cache.block_size + 200))
                copy(path, temp)

            with patch.object(self.backend, "copy_to_local", side_effect=grows_twice):
                self.assertFalse(self.cache.cache_file("/f.bin", self.backend))
        self.assertEqual(self.reserved_during, [(self.cache.block_size, 100),
                                               (2 * self.cache.block_size, self.cache.block_size + 100)])
        self.assertEqual(self.cache._whole_file_temps, {})
        self.assertFalse(self.cache.get_cache_path("/f.bin").exists())

    def test_confirmed_larger_retry_without_a_probe_never_installs_another_size(self):
        # No probe, and the stat after the copy reports another size.
        from types import SimpleNamespace
        with self.make(blocks=3):
            with patch.object(self.backend, "stat", side_effect=lambda path: SimpleNamespace(
                    st_size=999, st_mtime=1.0)):
                with self.assertRaises(OSError):
                    self.cache.fetch_into_cache(self.backend, "/f.bin",
                                                self.cache.get_cache_path("/f.bin"), None)
        self.assertEqual(len(self.reserved_during), 1)  # one transfer, no retry
        self.assertFalse(self.cache.get_cache_path("/f.bin").exists())

    def test_confirmed_larger_retry_fails_when_it_cannot_reserve(self):
        with self.make(blocks=1), self.assertRaises(OSError) as refused:
            self.cache.cache_file("/f.bin", self.backend)
        self.assertEqual(refused.exception.errno, errno.ENOSPC)
        self.assertEqual(self.reserved_during, [(self.cache.block_size, 100)])  # no second transfer
        self.assertEqual(self.cache._whole_file_temps, {})
        self.assertFalse(self.cache.get_cache_path("/f.bin").exists())
        self.assertEqual(sorted(p.name for p in self.cache_dir.rglob(f"*{PARTIAL_SUFFIX}")), [])


class TestFetchThroughTempFile(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.backend_dir = Path(self.temp_dir) / "backend"
        self.cache_dir.mkdir()
        self.backend_dir.mkdir()
        self.state_manager = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)
        self.backend = _GatedBackend("backend", str(self.backend_dir))
        self.payload = bytes(range(256)) * 64
        (self.backend_dir / "f.bin").write_bytes(self.payload)
        self.cache_path = self.cache_manager.get_cache_path("/f.bin")
        self.results = []

    def tearDown(self):
        self.backend.gate.set()
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _start_fetch(self):
        worker = threading.Thread(
            target=lambda: self.results.append(self.cache_manager.cache_file("/f.bin", self.backend)),
        )
        worker.start()
        self.assertTrue(self.backend.started.wait(10))
        return worker

    def _partials(self):
        return sorted(p.name for p in self.cache_dir.rglob(f"*{PARTIAL_SUFFIX}"))

    def test_half_fetched_file_is_never_seen_as_cached(self):
        worker = self._start_fetch()
        try:
            # Mid-transfer: the cache path does not exist, the bytes so far
            # are in a hidden sibling, and the cache lock is free.
            self.assertFalse(self.cache_manager.is_cached("/f.bin"))
            self.assertFalse(self.cache_path.exists())
            temp = self.backend.destinations[0]
            self.assertNotEqual(temp, self.cache_path)
            self.assertEqual(temp.parent, self.cache_path.parent)
            self.assertTrue(temp.name.endswith(PARTIAL_SUFFIX))
            self.assertTrue(self.cache_manager._lock.acquire(timeout=1))
            self.cache_manager._lock.release()
            # The transfer's size is promised to it.
            self.assertEqual(
                self.cache_manager.get_free_space_needed(1024 * 1024),
                len(self.payload),
            )
        finally:
            self.backend.gate.set()
            worker.join(10)
        self.assertEqual(self.results, [True])
        self.assertEqual(self.cache_path.read_bytes(), self.payload)
        self.assertEqual(self._partials(), [])
        self.assertEqual(self.cache_manager.get_total_cache_size(), len(self.payload))
        self.assertEqual(self.cache_manager.get_free_space_needed(1024 * 1024), len(self.payload))

    def test_failed_transfer_leaves_nothing_behind(self):
        self.backend.fail = True
        worker = self._start_fetch()
        self.backend.gate.set()
        worker.join(10)
        self.assertEqual(self.results, [False])
        self.assertFalse(self.cache_path.exists())
        self.assertEqual(self._partials(), [])
        self.assertEqual(self.cache_manager.get_total_cache_size(), 0)
        self.assertEqual(self.cache_manager.get_free_space_needed(1024 * 1024), 0)

    def test_late_fetch_keeps_a_file_installed_and_written_meanwhile(self):
        worker = self._start_fetch()
        try:
            # While this fetch is gated, another installs the path and a
            # writer changes it (and its xattrs) through an open descriptor.
            written = b"written through the mount"
            self.cache_path.write_bytes(written)
            os.setxattr(self.cache_path, MEMBER_ATTRS_XATTR, b"winning inode")
            os.utime(self.cache_path, (1_650_000_000, 1_650_000_000))
            original_mtime = self.cache_path.stat().st_mtime_ns
            self.cache_manager.mark_cache_size_dirty()
            writer = os.open(self.cache_path, os.O_RDWR)
        finally:
            self.backend.gate.set()
            worker.join(10)
        try:
            # The late fetch still reports the path cached, but did not
            # replace the inode the writer holds.
            self.assertEqual(self.results, [True])
            self.assertEqual(self.cache_path.stat().st_mtime_ns, original_mtime)
            os.pwrite(writer, b"W", 0)
        finally:
            os.close(writer)
        self.assertEqual(self.cache_path.read_bytes(), b"W" + written[1:])
        self.assertEqual(os.getxattr(self.cache_path, MEMBER_ATTRS_XATTR), b"winning inode")
        self.assertEqual(self._partials(), [])
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)

    def test_fetch_onto_a_directory_fails(self):
        self.cache_path.mkdir()
        worker = self._start_fetch()
        self.backend.gate.set()
        worker.join(10)
        self.assertEqual(self.results, [False])
        self.assertEqual(self._partials(), [])

    def test_failed_transfer_after_rescan_is_not_counted(self):
        self.backend.fail = True
        worker = self._start_fetch()
        try:
            self.cache_manager.mark_cache_size_dirty()
            self.assertEqual(self.cache_manager.get_total_cache_size(), len(self.payload) // 2)
        finally:
            self.backend.gate.set()
            worker.join(10)
        self.assertEqual(self.results, [False])
        self.assertEqual(self.cache_manager.get_total_cache_size(), 0)

    def test_rescan_during_transfer_is_not_double_counted(self):
        worker = self._start_fetch()
        try:
            # A rescan mid-transfer counts the temp file's bytes so far.
            self.cache_manager.mark_cache_size_dirty()
            self.assertEqual(self.cache_manager.get_total_cache_size(), len(self.payload) // 2)
        finally:
            self.backend.gate.set()
            worker.join(10)
        self.assertEqual(self.results, [True])
        self.assertEqual(self.cache_manager.get_total_cache_size(), len(self.payload))

    def test_local_write_during_a_reserved_copy_does_not_undo_it(self):
        """The reservation owns its space: a dirty write that takes the
        cache over budget mid-copy does not discard the finished copy."""
        manager = self.cache_manager
        manager.max_size_bytes = len(self.payload)
        dirty = self.cache_dir / "dirty.bin"
        worker = self._start_fetch()
        try:
            with manager.cache_size_change(dirty):
                dirty.write_bytes(b"local write")
            self.assertGreater(manager.get_free_space_needed(0), 0)
        finally:
            self.backend.gate.set()
            worker.join(10)
        self.assertEqual(self.results, [True])
        self.assertEqual(self.cache_path.read_bytes(), self.payload)
        self.assertEqual(dirty.read_bytes(), b"local write")
        self.assertEqual(self._partials(), [])
        self.assertEqual(manager.get_total_cache_size(), len(self.payload) + manager.block_size)

    def test_growth_beyond_the_reservation_must_fit(self):
        manager = self.cache_manager
        manager.max_size_bytes = len(self.payload)
        (self.backend_dir / "f.bin").write_bytes(self.payload)
        grown = self.payload + b"g" * manager.block_size
        real_copy = LocalBackend.copy_to_local

        def grow_then_copy(backend, virtual_path, local_path):
            (self.backend_dir / "f.bin").write_bytes(grown)
            return real_copy(backend, virtual_path, local_path)

        with patch.object(_GatedBackend, "copy_to_local", grow_then_copy):
            with self.assertRaises(OSError) as raised:
                manager.cache_file_result("/f.bin", self.backend)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        self.assertFalse(self.cache_path.exists())
        self.assertEqual(self._partials(), [])
        self.assertEqual(manager.get_total_cache_size(), 0)
        self.assertEqual(manager.get_free_space_needed(0), 0)

    def test_grown_copy_losing_to_an_installed_file_spends_nothing(self):
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = len(self.payload) + block
        grown = self.payload + b"g" * (2 * block)
        real_copy = LocalBackend.copy_to_local

        def winner_then_grow(backend, virtual_path, local_path):
            self.cache_path.write_bytes(b"winner")
            manager.mark_cache_size_dirty()
            (self.backend_dir / "f.bin").write_bytes(grown)
            return real_copy(backend, virtual_path, local_path)

        with patch.object(_GatedBackend, "copy_to_local", winner_then_grow), \
                patch.object(manager, "_fits_beyond_reservation",
                             side_effect=AssertionError("spent space for a losing copy")):
            self.assertEqual(manager.cache_file_result("/f.bin", self.backend).name, "ALREADY_CACHED")
        self.assertEqual(self.cache_path.read_bytes(), b"winner")
        self.assertEqual(self._partials(), [])
        self.assertEqual(manager.get_total_cache_size(), block)

    def test_a_grown_copy_that_exactly_fits_is_installed(self):
        """A bounded retry for the larger version fits exactly by logical
        size. The installed copy is charged for its measured data blocks,
        even when its allocation includes an external xattr block."""
        manager = self.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        reported = _ReportedBlocks()

        source = self.backend_dir / "f.bin"
        source.write_bytes(b"d" * block)
        os.utime(source, (1_000_000_000, 1_000_000_000))
        backend = LocalBackend("backend", str(self.backend_dir))
        copy = backend.copy_to_local

        def grow_then_copy(virtual_path, local_path):
            if source.stat().st_size == block:
                with source.open("ab") as stream:
                    stream.write(b"e" * block)
                os.utime(source, (1_100_000_000, 1_100_000_000))
            copy(virtual_path, local_path)
            if local_path.stat().st_size == 2 * block:
                # Two data blocks, three allocated (one for an xattr).
                reported.set(local_path, 3 * block)

        with reported, patch.object(backend, "copy_to_local", side_effect=grow_then_copy) as copies:
            self.assertEqual(manager.cache_file_result("/f.bin", backend).name, "INSTALLED")
            self.assertEqual(copies.call_count, 2)
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
            manager.mark_cache_size_dirty()
            self.assertEqual(manager.get_total_cache_size(), 2 * block)
        self.assertEqual(self._partials(), [])
        self.assertEqual(self.cache_path.read_bytes(), b"d" * block + b"e" * block)

    def test_no_room_for_a_copy_raises_enospc_before_downloading(self):
        manager = self.cache_manager
        manager.max_size_bytes = len(self.payload) - 1
        with patch.object(self.backend, "copy_to_local") as copy:
            with self.assertRaises(OSError) as raised:
                manager.cache_file("/f.bin", self.backend)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        copy.assert_not_called()
        self.assertEqual(self._partials(), [])

    def test_partial_cannot_spend_a_whole_copy_reservation(self):
        manager = self.cache_manager
        manager.max_size_bytes = len(self.payload)
        self.backend.fail = True
        worker = self._start_fetch()
        fd = os.open(self.cache_dir / ("range" + PARTIAL_SUFFIX), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            os.ftruncate(fd, 1 << 30)
            self.assertFalse(manager.write_streaming_chunk(fd, 0, b"x"))
        finally:
            self.backend.gate.set()
            worker.join(10)
        try:
            self.assertEqual(self.results, [False])
            self.assertTrue(manager.write_streaming_chunk(fd, 0, b"x"))
            self.assertEqual(manager.get_total_cache_size(), manager.block_size)
        finally:
            manager.close_streaming_fd(fd)


class TestStoreFileMetadata(unittest.TestCase):
    """The xattr mirror follows the row as stored, not the caller's snapshot."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.cache_dir.mkdir()
        self.state_manager = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)

    def tearDown(self):
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_stale_clean_snapshot_mirrors_the_stored_dirty_row(self):
        cache_path = self.cache_dir / "f.txt"
        cache_path.write_bytes(b"v1")
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/f.txt", size=2, checksum=None, last_access=1.0,
            last_modified=1.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False,
            encryption_key_id=None,
        ))
        snapshot = self.state_manager.get_file_metadata("/f.txt")
        # A write lands after the snapshot was taken.
        cache_path.write_bytes(b"v2 longer")
        self.state_manager.mark_dirty_from_cache_file("/f.txt", cache_path)

        stored = self.cache_manager.store_file_metadata(snapshot, cache_path=cache_path)

        self.assertEqual(stored.sync_status, SyncStatus.DIRTY)
        self.assertEqual(stored.size, 9)
        record = read_cache_metadata(cache_path)
        self.assertIsNotNone(record)
        self.assertEqual(record.sync_status, SyncStatus.DIRTY)
        self.assertEqual(record.size, 9)


class TestEvictionSkipsStaleClean(unittest.TestCase):
    """LRU eviction must not unlink a file written after its CLEAN row."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.cache_dir.mkdir()
        self.state_manager = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)

    def tearDown(self):
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _clean_cached(self, name, content, *, last_access=1.0, recomputable=False):
        cache_path = self.cache_dir / name
        cache_path.write_bytes(content)
        st = cache_path.lstat()
        self.state_manager.set_file_metadata(FileMetadata(
            virtual_path=f"/{name}", size=st.st_size, checksum="c", last_access=last_access,
            last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=recomputable, recompute_cmd="true" if recomputable else None,
            encrypted=False, encryption_key_id=None,
        ))
        return cache_path

    def test_stale_clean_file_is_marked_dirty_and_kept(self):
        stale = self._clean_cached("stale.txt", b"v1")
        fresh = self._clean_cached("fresh.txt", b"v1", last_access=2.0)
        stale.write_bytes(b"v2, the only copy")  # row update lost

        self.cache_manager.evict_lru_files(bytes_needed=1)

        self.assertTrue(stale.exists())
        self.assertEqual(self.state_manager.get_file_metadata("/stale.txt").sync_status, SyncStatus.DIRTY)
        self.assertFalse(fresh.exists())

    def _mirror(self, cache_path, **stat):
        """Write the metadata xattr from the row, at the given stat."""
        row = self.state_manager.get_file_metadata("/" + cache_path.name)
        record = CacheMetadataRecord.from_file_metadata(row, **stat)
        os.setxattr(cache_path, XATTR_CACHE_METADATA_NAME,
                    json.dumps(record.to_dict(), sort_keys=True).encode())

    def test_xattr_recording_another_stat_marks_dirty_and_keeps_the_copy(self):
        """The row matches the file but the xattr does not: either record
        disagreeing with the live stat makes the file dirty (AGENTS.md)."""
        written = self._clean_cached("written.txt", b"v1")
        fresh = self._clean_cached("fresh.txt", b"v1", last_access=2.0)
        st = written.stat()
        self._mirror(written, stat_size=st.st_size + 1, stat_mtime=st.st_mtime)
        self._mirror(fresh, stat_size=fresh.stat().st_size, stat_mtime=fresh.stat().st_mtime)

        self.assertTrue(self.cache_manager.evict_lru_files(bytes_needed=1))

        self.assertEqual(written.read_bytes(), b"v1")
        self.assertEqual(self.state_manager.get_file_metadata("/written.txt").sync_status,
                         SyncStatus.DIRTY)
        self.assertFalse(fresh.exists())

    def test_dry_run_marks_an_xattr_stale_copy_dirty_without_reclaiming_it(self):
        written = self._clean_cached("written.txt", b"v1")
        self.state_manager.add_file_location(FileLocation("/written.txt", "member", "c", 1.0, False))
        st = written.stat()
        self._mirror(written, stat_size=st.st_size, stat_mtime=st.st_mtime + 1)
        manager = self.cache_manager
        manager.mark_cache_size_dirty()
        manager.max_size_bytes = manager.get_total_cache_size()

        self.assertFalse(manager.ensure_space(manager.block_size))
        self.assertEqual(written.read_bytes(), b"v1")
        self.assertEqual(self.state_manager.get_file_metadata("/written.txt").sync_status,
                         SyncStatus.DIRTY)

    def test_unreadable_metadata_xattr_keeps_the_copy_unmarked(self):
        garbled = self._clean_cached("garbled.txt", b"v1")
        os.setxattr(garbled, XATTR_CACHE_METADATA_NAME, b"{not json")
        other = self._clean_cached("other.txt", b"v1", last_access=2.0)

        self.assertTrue(self.cache_manager.evict_lru_files(bytes_needed=1))

        self.assertEqual(garbled.read_bytes(), b"v1")
        self.assertEqual(self.state_manager.get_file_metadata("/garbled.txt").sync_status,
                         SyncStatus.CLEAN)
        self.assertFalse(other.exists())

    def test_copy_whose_xattr_matches_is_evicted(self):
        mirrored = self._clean_cached("mirrored.txt", b"v1")
        row = self.state_manager.get_file_metadata("/mirrored.txt")
        self.cache_manager.sync_cache_metadata("/mirrored.txt", row, cache_path=mirrored)
        self.assertIsNotNone(read_cache_metadata(mirrored))

        self.assertTrue(self.cache_manager.evict_lru_files(bytes_needed=1))
        self.assertFalse(mirrored.exists())

    def test_path_with_an_open_descriptor_is_kept(self):
        held = self._clean_cached("held.txt", b"v1")
        other = self._clean_cached("other.txt", b"v1")
        guard_calls = []

        @contextmanager
        def guard(path):
            guard_calls.append(path)
            yield path == "/held.txt"

        self.cache_manager.descriptor_guard = guard

        self.cache_manager.evict_lru_files(bytes_needed=1)

        self.assertTrue(held.exists())
        self.assertFalse(other.exists())
        self.assertEqual(sorted(guard_calls), ["/held.txt", "/other.txt"])

    def test_file_made_dirty_after_selection_is_kept(self):
        """The LRU list is a snapshot; the row is re-checked before the unlink."""
        turned = self._clean_cached("turned.txt", b"v1")
        snapshot = list(self.state_manager.iter_lru_candidates())
        # A write lands after the snapshot was taken, through the real path.
        turned.write_bytes(b"v2")
        self.cache_manager.mark_file_dirty("/turned.txt", turned)

        with patch.object(self.state_manager, "iter_lru_candidates", return_value=snapshot):
            self.cache_manager.evict_lru_files(bytes_needed=1)

        self.assertTrue(turned.exists())
        self.assertEqual(self.state_manager.get_file_metadata("/turned.txt").sync_status, SyncStatus.DIRTY)

    @contextmanager
    def _touch_during_eviction(self, path, *, continually=False):
        visits = []

        @contextmanager
        def guard(candidate):
            if candidate == path:
                visits.append(candidate)
                self.assertLessEqual(len(visits), 2, "eviction retried more than once")
                if continually or len(visits) == 1:
                    clock.return_value += 1
                    self.cache_manager.mark_accessed(path)
            yield True

        with patch("storage.state.time.time", return_value=10.0) as clock, \
                patch.object(self.cache_manager, "path_guard", guard):
            yield visits

    def _assert_eviction_after_backward_step(self, *, after_selection, flush):
        hot = self._clean_cached("a-hot.txt", b"hot", last_access=100.0)
        cold = self._clean_cached("b-cold.txt", b"cold", last_access=120.0)
        state = self.state_manager
        touched = []

        def read_after_rewind():
            with patch("storage.state.time.time", return_value=50.0):
                self.cache_manager.mark_accessed("/a-hot.txt")
            if flush:
                state._flush_access_updates(force=True)
            touched.append(True)
            if not flush:
                self.assertEqual(state.get_file_metadata("/a-hot.txt").last_access, 100.0)

        @contextmanager
        def guard(path):
            if after_selection and path == "/a-hot.txt" and not touched:
                read_after_rewind()
            yield True

        with patch.object(state, "WRITE_BATCH_SIZE", 1), \
                patch.object(state, "ACCESS_FLUSH_INTERVAL_SECONDS", float("inf")), \
                patch.object(self.cache_manager, "path_guard", guard), \
                patch("storage.state.time.time", return_value=150.0 if after_selection else 50.0):
            if not after_selection:
                read_after_rewind()
            self.assertTrue(self.cache_manager.evict_lru_files(1))

        self.assertEqual(touched, [True])
        self.assertTrue(hot.exists())
        self.assertFalse(cold.exists())

    def test_eviction_rechecks_pending_access_after_a_backward_step(self):
        self._assert_eviction_after_backward_step(after_selection=True, flush=False)

    def test_eviction_rechecks_flushed_access_after_a_backward_step(self):
        self._assert_eviction_after_backward_step(after_selection=True, flush=True)

    def test_eviction_flushes_pending_access_before_ordering_after_a_backward_step(self):
        self._assert_eviction_after_backward_step(after_selection=False, flush=False)

    def test_eviction_orders_an_already_flushed_access_after_a_backward_step(self):
        self._assert_eviction_after_backward_step(after_selection=False, flush=True)

    def test_eviction_retry_reclaims_the_only_eligible_copy(self):
        hot = self._clean_cached("hot.txt", b"hot")
        with self._touch_during_eviction("/hot.txt"):
            self.assertTrue(self.cache_manager.evict_lru_files(3))
        self.assertFalse(hot.exists())

    def _record_member_copy(self, path):
        self.state_manager.add_file_location(FileLocation(path, "member", "c", 1.0, False))

    def _fill_cache(self):
        manager = self.cache_manager
        manager.mark_cache_size_dirty()
        manager.max_size_bytes = manager.get_total_cache_size()

    def test_pressure_counts_a_recomputable_member_copy_in_access_order(self):
        ordinary = self._clean_cached("ordinary.txt", b"ordinary", last_access=2.0)
        derived = self._clean_cached("derived.txt", b"derived", recomputable=True)
        self._record_member_copy("/ordinary.txt")
        self._record_member_copy("/derived.txt")
        self._fill_cache()

        self.assertTrue(self.cache_manager.ensure_space(self.cache_manager.block_size))
        self.assertFalse(derived.exists())
        self.assertEqual(ordinary.read_bytes(), b"ordinary")

    def test_eviction_retry_counts_bytes_already_reclaimed(self):
        hot = self._clean_cached("hot.txt", b"hot")
        cold = self._clean_cached("cold.txt", b"xx", last_access=2.0)
        with self._touch_during_eviction("/hot.txt"):
            self.assertTrue(self.cache_manager.evict_lru_files(2 * self.cache_manager.block_size))
        self.assertFalse(cold.exists())
        self.assertFalse(hot.exists())

    def test_pressure_dry_run_does_not_count_a_late_access_twice(self):
        cold = self._clean_cached("cold.txt", b"cold", last_access=100.0)
        kept = self._clean_cached("kept.txt", b"kept", last_access=110.0)
        self._record_member_copy("/cold.txt")
        self._fill_cache()
        manager = self.cache_manager
        with patch("storage.state.time.time", return_value=120.0):
            stamp = self.state_manager.access_stamp()
        published = False

        @contextmanager
        def guard(path):
            nonlocal published
            yield True
            if path == "/cold.txt" and not published:
                # The read was stamped before the walk's cutoff, but it
                # reaches the index after the dry run measured this file.
                self.state_manager.update_access_time(path, accessed_at=stamp)
                self.state_manager._flush_access_updates(force=True)
                published = True

        with patch.object(self.state_manager, "WRITE_BATCH_SIZE", 1), \
                patch.object(manager, "path_guard", guard):
            self.assertFalse(manager.ensure_space(2 * manager.block_size))
        self.assertTrue(published)
        self.assertTrue(cold.exists())
        self.assertTrue(kept.exists())

    def test_pressure_does_not_memoize_a_recency_deferral(self):
        hot = self._clean_cached("hot.txt", b"hot")
        self._record_member_copy("/hot.txt")
        self._fill_cache()
        manager = self.cache_manager

        with self._touch_during_eviction("/hot.txt", continually=True) as visits:
            self.assertFalse(manager.ensure_space(manager.block_size))
            self.assertIsNone(manager._shortfall)
        self.assertEqual(visits, ["/hot.txt", "/hot.txt"])
        self.assertTrue(manager.ensure_space(manager.block_size))
        self.assertFalse(hot.exists())

    def test_pressure_shortfall_is_invalidated_when_access_readmits_an_absent_row(self):
        present = self._clean_cached("present.txt", b"present")
        self._record_member_copy("/present.txt")
        self.state_manager.mark_cache_absent(["/present.txt"])
        self._fill_cache()
        manager = self.cache_manager

        self.assertFalse(manager.ensure_space(manager.block_size))
        self.assertIsNotNone(manager._shortfall)
        self.state_manager.update_access_time("/present.txt")
        self.state_manager._flush_access_updates(force=True)
        self.assertTrue(manager.ensure_space(manager.block_size))
        self.assertFalse(present.exists())

    def test_eviction_retry_stops_under_continual_touches(self):
        hot = self._clean_cached("hot.txt", b"hot")
        with self._touch_during_eviction("/hot.txt", continually=True) as visits:
            self.assertFalse(self.cache_manager.evict_lru_files(3))
        self.assertEqual(visits, ["/hot.txt", "/hot.txt"])
        self.assertEqual(hot.read_bytes(), b"hot")

    def test_missing_rows_cannot_hide_the_oldest_cached_copy_under_pressure(self):
        oldest = self._clean_cached("oldest.txt", b"old", last_access=2.0)
        newer = self._clean_cached("newer.txt", b"new", last_access=3.0)
        for name in ("/oldest.txt", "/newer.txt"):
            self.state_manager.add_file_location(FileLocation(name, "member", "c", 1.0, False))
        template = self.state_manager.get_file_metadata("/oldest.txt")
        for i in range(1001):
            # Previously evicted rows share one timestamp, spanning a page.
            self.state_manager.set_file_metadata(replace(
                template, virtual_path=f"/missing-{i:04d}", last_access=1.0,
            ))

        self.cache_manager.mark_cache_size_dirty()
        self.cache_manager.max_size_bytes = self.cache_manager.get_total_cache_size()
        self.assertTrue(self.cache_manager.ensure_space(1))
        self.assertFalse(oldest.exists())
        self.assertEqual(newer.read_bytes(), b"new")

    def _counting_path_guard(self):
        attempts = []

        @contextmanager
        def guard(path):
            attempts.append(path)
            yield True

        self.cache_manager.path_guard = guard
        return attempts

    def test_previously_evicted_rows_are_not_rescanned(self):
        template = FileMetadata(
            virtual_path="/x", size=3, checksum="c", last_access=1.0, last_modified=1.0,
            sync_status=SyncStatus.CLEAN, replica_count=1, recomputable=False,
            recompute_cmd=None, encrypted=False, encryption_key_id=None,
        )
        for i in range(1001):
            self.state_manager.set_file_metadata(replace(template, virtual_path=f"/missing-{i:04d}"))
        first = self._clean_cached("first.txt", b"one", last_access=2.0)
        second = self._clean_cached("second.txt", b"two", last_access=3.0)
        attempts = self._counting_path_guard()

        self.assertTrue(self.cache_manager.evict_lru_files(1))
        self.assertFalse(first.exists())
        self.assertEqual(len(attempts), 1002)  # every missing row once, then first

        attempts.clear()
        with patch("storage.cache.regular_file_stat", wraps=regular_file_stat) as stats:
            self.assertTrue(self.cache_manager.evict_lru_files(1))
        self.assertFalse(second.exists())
        # Neither the missing rows nor the file evicted above come back.
        self.assertEqual(attempts, ["/second.txt"])
        self.assertEqual(
            [Path(call.args[0]).name for call in stats.call_args_list],
            ["second.txt"] * 3,  # selection, the recheck, the absence check
        )

    def test_a_row_write_after_the_bytes_return_readmits_the_path(self):
        cached = self._clean_cached("back.txt", b"v1")
        self.assertTrue(self.cache_manager.evict_lru_files(1))
        self.assertFalse(cached.exists())
        self.assertEqual(list(self.state_manager.iter_lru_paths()), [])

        # A refetch places the bytes, then records their stat.
        cached.write_bytes(b"v1")
        row = self.state_manager.get_file_metadata("/back.txt")
        self.assertTrue(self.state_manager.record_cached_stat(
            "/back.txt", row.dirty_generation, size=2, last_modified=cached.stat().st_mtime,
        ))
        self.assertEqual(list(self.state_manager.iter_lru_paths()), ["/back.txt"])
        self.assertTrue(self.cache_manager.evict_lru_files(1))
        self.assertFalse(cached.exists())

    def test_bytes_placed_between_the_stat_and_the_mark_stay_a_candidate(self):
        cached = self._clean_cached("raced.txt", b"v1")
        cached.unlink()
        real_mark = self.state_manager.mark_cache_absent

        def place_then_mark(paths):
            paths = list(paths)
            # A fetch lands its bytes and its row write before the mark.
            cached.write_bytes(b"v1")
            self.state_manager.set_file_metadata(self.state_manager.get_file_metadata("/raced.txt"))
            real_mark(paths)

        with patch.object(self.state_manager, "mark_cache_absent", side_effect=place_then_mark):
            self.assertFalse(self.cache_manager.evict_lru_files(1))
        self.assertEqual(list(self.state_manager.iter_lru_paths()), ["/raced.txt"])

    def test_recomputable_placeholders_are_not_rescanned(self):
        placeholder = self._clean_cached("placeholder.txt", b"data", recomputable=True)
        self.assertTrue(self.cache_manager.evict_recomputable_files(1))
        self.assertEqual(placeholder.read_bytes(), b"")
        attempts = self._counting_path_guard()
        self.assertFalse(self.cache_manager.evict_recomputable_files(1))
        self.assertEqual(attempts, [])

    def test_heal_racing_a_recomputable_eviction_does_not_mark_the_placeholder_dirty(self):
        # The heal reads the row, then the eviction truncates the file and
        # stores size 0, then the heal stats the file: old row, new file.
        cached = self._clean_cached("recompute.txt", b"derived", recomputable=True)
        real_get = self.state_manager.get_file_metadata
        evicted = []

        def read_then_evict(path):
            row = real_get(path)
            if not evicted:
                evicted.append(True)
                self.assertTrue(self.cache_manager.evict_recomputable_files(1))
            return row

        with patch.object(self.state_manager, "get_file_metadata", side_effect=read_then_evict):
            self.assertFalse(self.cache_manager.heal_stale_clean("/recompute.txt", cached))
        self.assertEqual(evicted, [True])
        self.assertEqual(cached.read_bytes(), b"")
        row = self.state_manager.get_file_metadata("/recompute.txt")
        self.assertEqual((row.sync_status, row.size), (SyncStatus.CLEAN, 0))

    def test_sweep_stat_taken_before_a_recomputable_eviction_does_not_mark_it(self):
        cached = self._clean_cached("swept.txt", b"derived", recomputable=True)
        old = cached.lstat()  # the sweep's scan, before the eviction
        self.assertTrue(self.cache_manager.evict_recomputable_files(1))
        # Its stat no longer matches the row, which now says size 0.
        self.assertFalse(self.cache_manager.heal_stale_clean(
            "/swept.txt", cached, stat_size=old.st_size, stat_mtime=old.st_mtime,
        ))
        self.assertEqual(self.state_manager.get_file_metadata("/swept.txt").sync_status, SyncStatus.CLEAN)

    def test_heal_still_marks_a_real_lost_write(self):
        cached = self._clean_cached("lost.txt", b"v1")
        cached.write_bytes(b"v2, row update lost")
        self.assertTrue(self.cache_manager.heal_stale_clean("/lost.txt", cached))
        row = self.state_manager.get_file_metadata("/lost.txt")
        self.assertEqual((row.sync_status, row.size), (SyncStatus.DIRTY, cached.stat().st_size))

    def test_a_file_stamped_ahead_of_the_clock_is_still_evicted_under_pressure(self):
        import time
        ahead = self._clean_cached("ahead.txt", b"ahead", last_access=time.time() + 86400.0)
        self._record_member_copy("/ahead.txt")
        self._fill_cache()
        self.assertTrue(self.cache_manager.ensure_space(self.cache_manager.block_size))
        self.assertFalse(ahead.exists())

    def test_recomputable_pressure_preserves_pinned_and_dirty_bytes(self):
        ordinary = self._clean_cached("ordinary.txt", b"one", last_access=20.0)
        oldest = self._clean_cached("older.txt", b"older", last_access=4.0, recomputable=True)
        newer = self._clean_cached("newer.txt", b"n", last_access=5.0, recomputable=True)
        dirty = self._clean_cached("dirty.txt", b"d", last_access=1.0, recomputable=True)
        held = self._clean_cached("held.txt", b"h", last_access=2.0, recomputable=True)
        pinned = self._clean_cached("pinned.txt", b"p", last_access=3.0, recomputable=True)
        self.cache_manager.mark_file_dirty("/dirty.txt", dirty)
        self.cache_manager.member_repairs.record("/original.txt", "/pinned.txt", ["member"], "offline")
        os.setxattr(oldest, "user.test-recompute", b"preserve")

        @contextmanager
        def guard(path):
            yield path == "/held.txt"

        self.cache_manager.descriptor_guard = guard
        self.cache_manager.mark_cache_size_dirty()
        self.cache_manager.max_size_bytes = self.cache_manager.get_total_cache_size()
        self.assertTrue(self.cache_manager.evict_lru_files(1))
        self.assertTrue(self.cache_manager.evict_recomputable_files(1))
        self.assertFalse(ordinary.exists())
        self.assertEqual(oldest.read_bytes(), b"")
        self.assertEqual(os.getxattr(oldest, "user.test-recompute"), b"preserve")
        row = self.state_manager.get_file_metadata("/older.txt")
        self.assertEqual((row.size, row.last_modified), (0, oldest.stat().st_mtime))
        self.assertEqual(row.sync_status, SyncStatus.CLEAN)
        self.assertEqual(newer.read_bytes(), b"n")
        self.assertEqual(dirty.read_bytes(), b"d")
        self.assertEqual(held.read_bytes(), b"h")
        self.assertEqual(pinned.read_bytes(), b"p")

    def test_cache_pressure_uses_global_recency_among_recoverable_copies(self):
        only_recipe = self._clean_cached("recipe.txt", b"unique", last_access=1.0, recomputable=True)
        recoverable = self._clean_cached("recoverable.txt", b"member", last_access=2.0, recomputable=True)
        ordinary = self._clean_cached("ordinary.txt", b"ordinary", last_access=3.0)
        self.state_manager.add_file_location(FileLocation("/recoverable.txt", "member", "c", 1.0, False))
        manager = self.cache_manager
        manager.mark_cache_size_dirty()
        manager.max_size_bytes = manager.get_total_cache_size()

        self.assertTrue(manager.ensure_space(manager.block_size))
        self.assertFalse(recoverable.exists())
        self.assertEqual(ordinary.read_bytes(), b"ordinary")
        self.assertEqual(only_recipe.read_bytes(), b"unique")
        row = self.state_manager.get_file_metadata("/recoverable.txt")
        self.assertEqual(row.recompute_cmd, "true")
        self.assertEqual([location.backend_name for location in self.state_manager.get_file_locations(
            "/recoverable.txt",
        )], ["member"])

    def test_pressure_keeps_a_clean_copy_no_member_is_recorded_to_hold(self):
        """A CLEAN row is not evidence of a member copy: without a recorded
        member location the cached file may be the only copy."""
        unrecorded = self._clean_cached("unrecorded.txt", b"sole", last_access=1.0)
        recorded = self._clean_cached("recorded.txt", b"held", last_access=2.0)
        self.state_manager.add_file_location(FileLocation("/recorded.txt", "member", "c", 1.0, False))
        self.state_manager.add_file_location(FileLocation("/unrecorded.txt", "cache", "c", 1.0, True))
        manager = self.cache_manager
        manager.mark_cache_size_dirty()
        manager.max_size_bytes = manager.get_total_cache_size()

        self.assertTrue(manager.ensure_space(manager.block_size))
        self.assertEqual(unrecorded.read_bytes(), b"sole")
        self.assertFalse(recorded.exists())
        self.assertFalse(manager.ensure_space(2 * manager.block_size))
        self.assertEqual(unrecorded.read_bytes(), b"sole")

    def test_insufficient_victims_keep_existing_clean_bytes(self):
        ordinary = self._clean_cached("ordinary.txt", b"keep", last_access=1.0)
        dirty = self._clean_cached("dirty.txt", b"unsynced", last_access=2.0)
        self.cache_manager.mark_file_dirty("/dirty.txt", dirty)
        self.cache_manager.mark_cache_size_dirty()
        self.cache_manager.max_size_bytes = self.cache_manager.get_total_cache_size()

        self.assertFalse(self.cache_manager.ensure_space(2 * self.cache_manager.block_size))
        self.assertEqual(ordinary.read_bytes(), b"keep")
        self.assertEqual(dirty.read_bytes(), b"unsynced")

class TestCacheSizeMark(unittest.TestCase):
    """mark_cache_size_dirty takes no lock and is never lost to a rescan."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.cache_dir = Path(self.temp_dir) / "cache"
        self.cache_dir.mkdir()
        self.state_manager = StateManager(str(Path(self.temp_dir) / "state.db"))
        self.cache_manager = CacheManager(self.cache_dir, self.state_manager, 1024 * 1024)

    def tearDown(self):
        self.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_mark_does_not_wait_for_the_cache_lock(self):
        held = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def hold():
            with self.cache_manager._lock:
                held.set()
                release.wait(timeout=5)

        holder = threading.Thread(target=hold, daemon=True)
        holder.start()
        self.assertTrue(held.wait(timeout=3))
        (self.cache_dir / "new.bin").write_bytes(b"x" * 10)
        marker = threading.Thread(target=self.cache_manager.mark_cache_size_dirty, daemon=True)
        marker.start()
        marker.join(timeout=1)
        alive = marker.is_alive()
        release.set()
        holder.join(timeout=3)
        self.assertFalse(alive)
        self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)

    def test_mark_during_a_rescan_is_not_lost(self):
        (self.cache_dir / "first.bin").write_bytes(b"x" * 10)
        self.cache_manager.mark_cache_size_dirty()
        real_scan = self.cache_manager._scan_total_cache_size

        def scan():
            total = real_scan()
            # A file lands after the scan counted, and is marked meanwhile.
            (self.cache_dir / "second.bin").write_bytes(b"y" * 20)
            self.cache_manager.mark_cache_size_dirty()
            return total

        with patch.object(self.cache_manager, "_scan_total_cache_size", side_effect=scan):
            self.assertEqual(self.cache_manager.get_total_cache_size(), self.cache_manager.block_size)
        self.assertEqual(self.cache_manager.get_total_cache_size(), 2 * self.cache_manager.block_size)

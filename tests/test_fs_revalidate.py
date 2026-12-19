"""Revalidation of cached files against their member on open.

Ruling on oq-watcher-outage-cache-policy: opening a CLEAN cached file whose
last check is older than revalidate_after stats the member holding it and
refetches the file when the member's copy changed. These tests drive
StorageFS directly (no mount) with local members, and age the in-memory
checks instead of sleeping.
"""

import dataclasses
import errno
import concurrent.futures
import json
import logging
import stat
import os
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fuse import FuseOSError

from storage.backends.local import LocalBackend
from storage.backends.rsync import RsyncBackend, RsyncError
from storage.cache_metadata import MEMBER_ATTRS_XATTR, read_cache_metadata, regular_file_stat
from storage.checksums import fast_checksum_file
from storage.fs import StorageFS
from storage.models import FileLocation, FileMetadata, SyncStatus
from storage.namespace import _Observation
from storage.sync_executor import SyncExecutor
from storage.sync_tasks import SyncConfig, SyncTask


def xattr_targets(target, path: Path) -> bool:
    if not isinstance(target, int):
        return Path(target) == path
    try:
        return os.path.samestat(os.fstat(target), path.stat())
    except FileNotFoundError:
        return False


class NoMtimeBackend(LocalBackend):
    """A local member whose transfers stamp the current time, as SFTP get/put do."""

    def copy_to_local(self, virtual_path, local_path):
        local_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._resolve_path(virtual_path), local_path)

    def copy_from_local(self, local_path, virtual_path):
        real_path = self._resolve_path(virtual_path)
        real_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, real_path)


class LocalRsyncTransport(RsyncBackend):
    """Use production rsync upload with local-only metadata transport."""

    def __init__(self, name, root_path):
        super().__init__(name, "localhost", root_path, "user", compress=False)

    def _with_sftp(self, operation, path, fn, retry=False):
        return None  # parent already exists in this local fixture

    def _remote_spec(self, virtual_path):
        return str(self._resolve_path(virtual_path))

    def is_available(self):
        return True

    def exists_or_raise(self, virtual_path):
        return Path(self._resolve_path(virtual_path)).exists()

    def stat(self, virtual_path):
        st = os.stat(self._resolve_path(virtual_path))
        # SFTP stat does not publish ctime, as on the deployed rsync member.
        return SimpleNamespace(st_mode=st.st_mode, st_size=st.st_size,
                               st_mtime=st.st_mtime)

    def get_fast_checksum(self, virtual_path, allow_download=False):
        return fast_checksum_file(self._resolve_path(virtual_path))


class LegacyLocalRsyncTransport(LocalRsyncTransport):
    """Control: old upload selection, still using the real rsync subprocess."""

    def copy_from_local(self, local_path, virtual_path):
        self._run_rsync(str(local_path), self._remote_spec(virtual_path))


class TestLocalRsyncSyncSettlement(unittest.TestCase):
    """Mount handlers, real sync settlement/callback, and local rsync upload."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.cache_dir = self.temp_dir / "cache"
        self.cache_dir.mkdir()
        self.member_dir = self.temp_dir / "member"
        self.member_dir.mkdir()
        self.member = LocalRsyncTransport("member", str(self.member_dir))
        self.fs = StorageFS(
            cache_root=self.cache_dir, state_db=self.temp_dir / "state.db",
            backends={"member": self.member}, cache_size=10 * 1024 * 1024,
            start_sync=False,
        )
        self.executor = SyncExecutor(
            worker_id=0, state_manager=self.fs.state_manager,
            cache_manager=self.fs.cache_manager,
            replication_manager=self.fs.replication_manager,
            config=SyncConfig(), member_written_cb=self.fs._record_member_written,
        )

    def tearDown(self):
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        self.member.close()
        shutil.rmtree(self.temp_dir)

    def _write_through_fs(self, content, previous):
        member_path = self.member_dir / "file.txt"
        member_path.write_bytes(previous)
        stamp = 1_700_000_000
        os.utime(member_path, (stamp, stamp))
        fd = self.fs.create("/file.txt", 0o644)
        self.fs.write("/file.txt", content, 0, fd)
        self.fs.release("/file.txt", fd)
        self.fs.utimens("/file.txt", (stamp, stamp))
        cache_path = self.cache_dir / "file.txt"
        self.assertEqual(SyncStatus.DIRTY,
                         self.fs.state_manager.get_file_metadata("/file.txt").sync_status)
        return cache_path, member_path

    def _sync(self, backend=None):
        backend = backend or self.member
        with patch.object(self.fs.replication_manager, "select_backends_for_file",
                          return_value=[backend]):
            self.executor.process_file_task(SyncTask("/file.txt"))
        return self.fs.state_manager.get_file_metadata("/file.txt")

    def _reverify(self, backend, persisted):
        result = self.fs._reverify_member_copy(backend, "/file.txt", persisted.basis)
        self.assertIsNotNone(result)
        with self.assertLogs("storage.fs", level="INFO") as logged:
            with self.fs._checksum_lock:
                self.fs._settle_reverify(("/file.txt", "member"), persisted, result)
        self.assertTrue(any("re-verification found a copy" in line for line in logged.output))
        return result[0]

    def test_changed_size_upload_settles_clean_with_measured_member_bytes(self):
        cache_path, member_path = self._write_through_fs(b"new longer bytes", b"old bytes")
        metadata = self._sync()
        self.assertEqual(SyncStatus.CLEAN, metadata.sync_status)
        self.assertEqual(cache_path.read_bytes(), member_path.read_bytes())
        record = self.fs.state_manager.get_member_checksum("/file.txt", "member")
        self.assertEqual(fast_checksum_file(member_path), record.checksum)

    def test_same_size_mtime_upload_does_not_falsely_settle_clean(self):
        cache_path, member_path = self._write_through_fs(b"new bytes", b"old bytes")
        self.assertEqual(cache_path.stat().st_size, member_path.stat().st_size)
        self.assertEqual(cache_path.stat().st_mtime_ns, member_path.stat().st_mtime_ns)
        self.assertNotEqual(cache_path.read_bytes(), member_path.read_bytes())
        metadata = self._sync()
        self.assertEqual(SyncStatus.CLEAN, metadata.sync_status)
        self.assertEqual(cache_path.read_bytes(), member_path.read_bytes())
        record = self.fs.state_manager.get_member_checksum("/file.txt", "member")
        self.assertEqual(fast_checksum_file(member_path), record.checksum)

    def test_legacy_skip_reports_clean_then_reverify_without_remote_rewrite(self):
        cache_path, member_path = self._write_through_fs(b"new bytes", b"old bytes")
        legacy = LegacyLocalRsyncTransport("member", str(self.member_dir))
        try:
            metadata = self._sync(legacy)
            self.assertEqual(SyncStatus.CLEAN, metadata.sync_status)
            self.assertEqual(b"old bytes", member_path.read_bytes())
            persisted = self.fs.state_manager.get_member_checksum("/file.txt", "member")
            self.assertEqual(fast_checksum_file(cache_path), persisted.checksum)
            self.assertNotEqual(fast_checksum_file(member_path), persisted.checksum)
            measured = self._reverify(legacy, persisted)
            self.assertEqual(fast_checksum_file(member_path), measured)
        finally:
            legacy.close()

    def test_genuine_same_basis_member_rewrite_is_detected(self):
        cache_path, member_path = self._write_through_fs(b"new bytes", b"old bytes")
        self.assertEqual(SyncStatus.CLEAN, self._sync().sync_status)
        persisted = self.fs.state_manager.get_member_checksum("/file.txt", "member")
        self.assertIsNotNone(persisted)
        self.assertEqual(cache_path.read_bytes(), member_path.read_bytes())
        self.assertEqual(fast_checksum_file(member_path), persisted.checksum)
        member_path.write_bytes(b"bad bytes")
        os.utime(member_path, (persisted.basis[1], persisted.basis[1]))
        measured = self._reverify(self.member, persisted)
        self.assertNotEqual(persisted.checksum, measured)
        self.assertEqual(measured,
                         self.fs.state_manager.get_member_checksum("/file.txt", "member").checksum)

    def test_failed_rsync_does_not_settle_clean(self):
        self._write_through_fs(b"new bytes", b"old bytes")
        with patch.object(self.member, "_run_rsync", side_effect=RsyncError("failed", 23)):
            metadata = self._sync()
        self.assertEqual(SyncStatus.ERROR, metadata.sync_status)
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/file.txt", "member"))


class RevalidateTestBase(unittest.TestCase):
    revalidate_after = 60.0
    backend_class = LocalBackend
    read_open_flags = os.O_RDONLY
    desktop_refresh = False

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.cache_dir = self.temp_dir / "cache"
        self.cache_dir.mkdir()
        self.member_dir = self.temp_dir / "member"
        self.member_dir.mkdir()
        self.db_path = self.temp_dir / "state.db"
        self.member = self.backend_class("member", str(self.member_dir))
        self.fs = self._make_fs()

    def _make_fs(self, start_sync=False):
        return StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends={"member": self.member},
            cache_size=10 * 1024 * 1024,
            num_sync_workers=1,
            start_sync=start_sync,
            revalidate_after=self.revalidate_after,
            desktop_mountpoint=self.temp_dir / "mount" if self.desktop_refresh else None,
        )

    def tearDown(self):
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    # helpers ----------------------------------------------------------
    def read_through(self, path, flags=None):
        fd = self.fs.open(path, self.read_open_flags if flags is None else flags)
        try:
            return self.fs.read(path, 1 << 20, 0, fd)
        finally:
            self.fs.release(path, fd)

    def age_checks(self, seconds=None, *, expire_authority=True):
        """Age content and, unless testing the warm path, read authority."""
        seconds = self.revalidate_after + 1 if seconds is None else seconds
        with self.fs._member_checks_lock:
            for path, check in list(self.fs._member_checks.items()):
                authority = check.read_authority
                if expire_authority and authority is not None:
                    authority = dataclasses.replace(authority, observed_at=authority.observed_at - seconds)
                self.fs._member_checks[path] = dataclasses.replace(
                    check, verified_at=check.verified_at - seconds, read_authority=authority,
                )

    def rewrite_member(self, name, content, mtime=None):
        member_file = self.member_dir / name
        member_file.write_bytes(content)
        if mtime is not None:
            os.utime(member_file, (mtime, mtime))
        return member_file

    def cache_inode(self, name):
        return os.lstat(self.cache_dir / name).st_ino

    def count_stats(self):
        return patch.object(self.member, "stat", wraps=self.member.stat)

    def count_fetches(self):
        return patch.object(self.member, "copy_to_local", wraps=self.member.copy_to_local)

    def without_descriptor_evidence(self):
        """Model an adapter that can copy bounded bytes but exposes no fstat."""
        from storage.backends.base import current_copy_bound
        copy = self.member.copy_to_local

        def transfer(path, staging):
            copy(path, staging)
            current_copy_bound().source_stats.clear()

        return patch.object(self.member, "copy_to_local", side_effect=transfer)

    def restart(self, start_sync=False):
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        self.fs = self._make_fs(start_sync=start_sync)
        self.assertEqual({}, self.fs._member_checks)


class TestCacheFirstReadOnly(RevalidateTestBase):
    desktop_refresh = True

    def tearDown(self):
        self.fs.destroy("/")
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def wait_validation(self, path):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with self.fs._member_checks_lock:
                if path not in self.fs._pending_validations:
                    return
            time.sleep(0.01)
        self.fail("validation never completed")

    def test_open_after_refresh_retries_an_older_in_flight_validation(self):
        path = "/f.txt"
        old, new = b"first generation", b"later generation is longer"
        self.rewrite_member("f.txt", old, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), old)
        self.age_checks(expire_authority=False)
        entered, release = threading.Event(), threading.Event()
        stat_member = self.member.stat
        copy_to_local = self.member.copy_to_local
        copied_at = []

        def hold_old_stat(requested):
            observation = stat_member(requested)
            if not entered.is_set():
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("test did not release the old stat")
            return observation

        def record_copy(source, staged):
            copied_at.append(time.monotonic())
            return copy_to_local(source, staged)

        namespace = self.fs.namespace
        scope = {"mount_hex": os.fsencode(self.temp_dir / "mount").hex(),
                 "directory_hex": os.fsencode("/").hex()}
        cached = self.cache_dir / "f.txt"
        with patch.object(self.member, "stat", side_effect=hold_old_stat), \
             patch.object(self.member, "copy_to_local", side_effect=record_copy):
            try:
                self.assertEqual(self.read_through(path), old)
                self.assertTrue(entered.wait(5), "ordinary validation did not reach the member")
                reader = self.fs.open(path, os.O_RDONLY)
                try:
                    self.rewrite_member("f.txt", new, mtime=1_700_000_100)
                    request = namespace.refresh_desktop_directory(
                        {**scope, "since_us": time.monotonic_ns() // 1000},
                    )
                    self.assertEqual("queued", request["status"])
                    deadline = time.monotonic() + 5
                    status = "queued"
                    while status == "queued" and time.monotonic() < deadline:
                        receipt = namespace.refresh_desktop_directory({**scope, "id": request["id"]})
                        status = receipt["status"]
                        if status == "queued":
                            time.sleep(0.01)
                    self.assertEqual("ok", status)

                    # The post-publication open serves local bytes even while
                    # the old stat is blocked. It also owes newer validation.
                    with concurrent.futures.ThreadPoolExecutor() as pool:
                        opener = pool.submit(self.read_through, path)
                        try:
                            self.assertEqual(opener.result(timeout=1), old)
                        finally:
                            release.set()
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        with self.fs._member_checks_lock:
                            if path in self.fs._deferred_validations:
                                break
                        time.sleep(0.01)
                    else:
                        self.fail("validation did not defer to the open generation")
                    self.assertEqual(self.fs.read(path, 1024, 0, reader), old)
                    self.assertEqual(cached.read_bytes(), old)
                finally:
                    self.fs.release(path, reader)

                deadline = time.monotonic() + 5
                while cached.read_bytes() != new and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.wait_validation(path)
                self.assertEqual(self.read_through(path), new)
                self.assertEqual(len(copied_at), 1)
                checked_at = self.fs._member_checks[path].verified_at
                self.assertGreaterEqual(checked_at, namespace.last_explicit_refresh("/").published_at)
                self.assertLessEqual(checked_at, copied_at[0])
            finally:
                release.set()

    def test_restart_and_overlapping_hits_preserve_reader_generations(self):
        path = "/f.txt"
        self.rewrite_member("f.txt", b"first version", mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), b"first version")
        self.restart()
        self.assertEqual(self.read_through(path), b"first version")
        self.fs._experimental_reader_direct_io = True
        self.rewrite_member("f.txt", b"second version is longer", mtime=1_700_000_100)
        self.rewrite_member("other.txt", b"unrelated")
        real_stat = self.member.stat
        started, unblock = threading.Event(), threading.Event()

        def stat_member(requested):
            if requested == path:
                started.set()
                if not unblock.wait(10):
                    raise TimeoutError("member stayed blocked")
            return real_stat(requested)

        self.assertEqual(self.read_through("/other.txt"), b"unrelated")
        self.age_checks(expire_authority=False)
        with patch.object(self.member, "stat", side_effect=stat_member):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                first = pool.submit(self.fs.open, path, os.O_RDONLY)
                try:
                    self.assertTrue(started.wait(5))
                    reader = first.result(timeout=1)
                    overlaps = [pool.submit(self.read_through, path) for _ in range(6)]
                    other = pool.submit(self.read_through, "/other.txt")
                    self.assertEqual(other.result(timeout=1), b"unrelated")
                    self.wait_validation("/other.txt")
                    for overlap in overlaps:
                        self.assertEqual(overlap.result(timeout=1), b"first version")
                    with self.fs._member_checks_lock:
                        self.assertEqual(set(self.fs._pending_validations), {path})
                finally:
                    unblock.set()
            try:
                self.wait_validation(path)
                self.assertEqual(self.read_through(path), b"second version is longer")
                self.assertEqual(self.fs.read(path, 100, 0, reader), b"first version")
            finally:
                self.fs.release(path, reader)

    def test_failed_copy_keeps_old_bytes_and_local_write_wins_a_later_copy(self):
        path = "/f.txt"
        self.rewrite_member("f.txt", b"cached", mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), b"cached")
        self.rewrite_member("f.txt", b"remote replacement")
        self.age_checks(expire_authority=False)
        with patch.object(self.member, "copy_to_local", side_effect=ConnectionError("test outage")):
            self.assertEqual(self.read_through(path), b"cached")
            self.wait_validation(path)
            self.assertEqual((self.cache_dir / "f.txt").read_bytes(), b"cached")

        copying, release = threading.Event(), threading.Event()
        original = self.member.copy_to_local

        def blocked_copy(source, staged):
            original(source, staged)
            copying.set()
            if not release.wait(10):
                raise TimeoutError("test did not release download")

        with patch.object(self.member, "copy_to_local", side_effect=blocked_copy):
            self.assertEqual(self.read_through(path), b"cached")
            try:
                self.assertTrue(copying.wait(5))
                writer = self.fs.open(path, os.O_WRONLY | os.O_TRUNC)
                try:
                    self.fs.write(path, b"local data", 0, writer)
                    release.set()
                    self.wait_validation(path)
                    self.assertEqual(self.read_through(path), b"local data")
                    self.assertEqual((self.cache_dir / "f.txt").read_bytes(), b"local data")
                finally:
                    self.fs.release(path, writer)
            finally:
                release.set()


    def test_trusted_removal_keeps_bytes_until_every_member_can_answer(self):
        path = "/gone.txt"
        remote = self.rewrite_member("gone.txt", b"keep during outage")
        self.assertEqual(self.read_through(path), b"keep during outage")
        other_dir = self.temp_dir / "other"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends["other"] = other
        other.set_available(False)
        remote.unlink()

        self.fs._on_remote_change(path)
        self.wait_validation(path)
        self.assertEqual((self.cache_dir / "gone.txt").read_bytes(), b"keep during outage")

        other.set_available(True)
        reader = self.fs.open(path, os.O_RDONLY)
        try:
            self.fs._on_remote_change(path)
            self.wait_validation(path)
            self.assertEqual(self.fs.read(path, 1024, 0, reader), b"keep during outage")
        finally:
            self.fs.release(path, reader)
        deadline = time.monotonic() + 5
        while (self.cache_dir / "gone.txt").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertFalse((self.cache_dir / "gone.txt").exists())

    def test_deferred_removal_does_not_fetch_a_recreated_file(self):
        self._check_deferred_removal(demand_at=None)

    def test_content_demand_upgrades_removal_only_work(self):
        for phase in ("pending", "deferred"):
            with self.subTest(phase=phase):
                self._check_deferred_removal(demand_at=phase)

    def _check_deferred_removal(self, *, demand_at):
        name = f"{demand_at or 'no-demand'}.txt"
        path = f"/{name}"
        old, new = b"held generation", b"recreated member file"
        remote = self.rewrite_member(name, old)
        reader = self.fs.open(path, os.O_RDONLY)
        checking_absence, release = threading.Event(), threading.Event()
        real_lstat = self.member.lstat

        def hold_absence_check(requested):
            checking_absence.set()
            if not release.wait(10):
                raise TimeoutError("test did not release the absence check")
            return real_lstat(requested)

        with self.count_fetches() as copies, \
             patch.object(self.member, "lstat", side_effect=hold_absence_check):
            try:
                remote.unlink()
                self.fs._on_remote_change(path)
                self.assertTrue(checking_absence.wait(5))
                if demand_at == "pending":
                    self.assertEqual(self.read_through(path), old)
                release.set()
                self.wait_validation(path)
                self.assertIn(path, self.fs._deferred_validations)
                if demand_at == "deferred":
                    self.assertEqual(self.read_through(path), old)
                remote.write_bytes(new)
                self.assertEqual(self.fs.read(path, 1024, 0, reader), old)
            finally:
                release.set()
                self.fs.release(path, reader)
            self.wait_validation(path)
            cached = (self.cache_dir / name).read_bytes()
            if demand_at is None:
                self.assertEqual(cached, old)
                copies.assert_not_called()
            else:
                self.assertEqual(cached, new)
                copies.assert_called_once()

    def test_open_racing_a_staged_copy_keeps_it_unpublished_until_release(self):
        path = "/f.txt"
        self.rewrite_member("f.txt", b"old bytes", mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), b"old bytes")
        self.rewrite_member("f.txt", b"replacement bytes")
        self.age_checks(expire_authority=False)
        staged, unblock = threading.Event(), threading.Event()
        original = self.member.copy_to_local

        def held_copy(source, destination):
            original(source, destination)
            staged.set()
            if not unblock.wait(10):
                raise TimeoutError("test did not release copy")

        with patch.object(self.member, "copy_to_local", side_effect=held_copy):
            self.assertEqual(self.read_through(path), b"old bytes")
            try:
                self.assertTrue(staged.wait(5))
                reader = self.fs.open(path, os.O_RDONLY)
                try:
                    unblock.set()
                    self.wait_validation(path)
                    self.assertIn(path, self.fs._deferred_validations)
                    self.assertEqual(self.fs.read(path, 100, 0, reader), b"old bytes")
                    self.assertEqual((self.cache_dir / "f.txt").read_bytes(), b"old bytes")
                finally:
                    self.fs.release(path, reader)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if (self.cache_dir / "f.txt").read_bytes() == b"replacement bytes":
                        break
                    time.sleep(0.01)
                self.assertEqual(self.read_through(path), b"replacement bytes")
            finally:
                unblock.set()

    def test_replacement_orders_checksum_and_index_without_clearing_on_deferral(self):
        from storage.cache_metadata import cache_identity
        from storage.checksums import ChecksumRecord

        self.fs.destroy("/")
        self.db_path = ":memory:"
        self.fs = self._make_fs()
        state, cache = self.fs.state_manager, self.fs.cache_manager
        cache_path = self.cache_dir / "f.txt"
        path = "/f.txt"
        self.rewrite_member("f.txt", b"old bytes", mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), b"old bytes")
        old = ChecksumRecord(checksum="old-digest", timestamp=time.time(),
                             basis=(9, 1_700_000_000, None))
        state.put_member_checksum(path, self.member.name, old)

        self.rewrite_member("f.txt", b"replacement bytes")
        member_stat = self.member.stat(path)
        identity = cache_identity(cache_path.stat())
        original_guard = cache.replace_checksum_guard

        def can_take_metadata_lock():
            if not state.metadata_lock.acquire(blocking=False):
                return False
            state.metadata_lock.release()
            return True

        with ThreadPoolExecutor(max_workers=1) as worker:
            def check_lock_order(guarded_path):
                self.assertTrue(worker.submit(can_take_metadata_lock).result(timeout=5))
                return original_guard(guarded_path)

            with patch.object(cache, "replace_checksum_guard", side_effect=check_lock_order):
                for publish in (False, True):
                    with cache.stage_cache_copy(
                            self.member, path, cache_path, member_stat,
                            expected_size=member_stat.st_size, replace_identity=identity,
                            evict=False) as copy:
                        self.assertEqual(cache.publish_staged_cache_copy(
                            copy, before_replace=lambda held: publish), publish)
                    if not publish:
                        self.assertEqual(cache_path.read_bytes(), b"old bytes")
                        self.assertEqual(state.get_member_checksum(path, self.member.name), old)
        self.assertEqual(cache_path.read_bytes(), b"replacement bytes")
        self.assertIsNone(state.get_member_checksum(path, self.member.name))

    def test_rename_supersedes_pending_copy_without_reviving_the_old_path(self):
        old, new = "/before.txt", "/after.txt"
        self.rewrite_member("before.txt", b"cached version", mtime=1_700_000_000)
        self.assertEqual(self.read_through(old), b"cached version")
        self.rewrite_member("before.txt", b"new remote generation")
        self.age_checks(expire_authority=False)
        staged, unblock = threading.Event(), threading.Event()
        original = self.member.copy_to_local

        def held_copy(source, destination):
            original(source, destination)
            staged.set()
            if not unblock.wait(10):
                raise TimeoutError("test did not release copy")

        with patch.object(self.member, "copy_to_local", side_effect=held_copy):
            self.assertEqual(self.read_through(old), b"cached version")
            try:
                self.assertTrue(staged.wait(5))
                self.fs.rename(old, new)
            finally:
                unblock.set()
            self.wait_validation(old)
        self.assertFalse((self.cache_dir / "before.txt").exists())
        self.assertEqual((self.cache_dir / "after.txt").read_bytes(), b"cached version")
        self.assertIsNone(self.fs.state_manager.get_file_metadata(old))

class TestMemberAttributes(RevalidateTestBase):
    backend_class = NoMtimeBackend

    def test_cached_stat_keeps_member_fields_and_reports_missing_fields(self):
        source = self.rewrite_member("f.txt", b"original")
        mtime_ns, atime_ns = 1_000_000_000_123_456_789, 1_000_000_001_234_567_890
        fake = SimpleNamespace(
            st_size=8, st_mode=stat.S_IFREG | 0o4640, st_uid=12345, st_gid=12346,
            st_mtime_ns=mtime_ns, st_atime_ns=atime_ns, st_ctime=1_100_000_000,
        )
        with patch.object(self.member, "stat", return_value=fake):
            self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path("/f.txt")))

        cached = self.cache_dir / "f.txt"
        local = cached.stat()
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual((local.st_mtime_ns, local.st_atime_ns), (mtime_ns, atime_ns))
        self.assertEqual((stat.S_IMODE(local.st_mode), local.st_uid, local.st_gid),
                         (0o640, os.geteuid(), os.getegid()))
        # Every member field but the setuid bit, which is never reported.
        self.assertEqual((attrs["st_mode"], attrs["st_uid"], attrs["st_gid"]),
                         (stat.S_IFREG | 0o640, fake.st_uid, fake.st_gid))
        self.assertEqual(attrs["st_ctime"], fake.st_ctime)
        self.assertEqual(attrs["st_nlink"], local.st_nlink)
        self.assertEqual(source.read_bytes(), cached.read_bytes())

        # Setting exactly the current physical mode or owner retires the
        # overlay too. chown -1 still preserves the other reported field.
        self.fs.chmod("/f.txt", 0o640)
        self.fs.chown("/f.txt", os.geteuid(), -1)
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual(attrs["st_mode"], stat.S_IFREG | 0o640)
        self.assertEqual((attrs["st_uid"], attrs["st_gid"]), (os.geteuid(), fake.st_gid))
        self.assertEqual(attrs["st_ctime"], cached.stat().st_ctime)
        self.fs.chown("/f.txt", -1, os.getegid())
        self.assertEqual(self.fs.getattr("/f.txt")["st_gid"], os.getegid())

    def test_incomplete_member_stat_reports_native_fallbacks(self):
        self.rewrite_member("f.txt", b"original")
        incomplete = SimpleNamespace(
            st_mode=None, st_uid=None, st_gid=None, st_atime=None,
            st_size=8, st_mtime=1_000_000_000,
        )
        with patch.object(self.member, "lstat", return_value=incomplete), \
                patch.object(self.member, "stat", return_value=incomplete):
            cold = self.fs.getattr("/f.txt")
            self.assertEqual(cold["st_uid"], os.getuid())
            self.assertEqual(cold["st_gid"], os.getgid())
            self.assertEqual(cold["st_atime"], cold["st_mtime"])
            self.assertEqual(cold["st_mode"], stat.S_IFREG | 0o644)
            self.assertEqual(self.read_through("/f.txt"), b"original")

        st = (self.cache_dir / "f.txt").stat()
        warm = self.fs.getattr("/f.txt")
        # No member mode: the native mode, read-only until a chmod.
        self.assertEqual(warm["st_mode"], st.st_mode & ~0o222)
        self.assertEqual((warm["st_uid"], warm["st_gid"]), (st.st_uid, st.st_gid))
        self.assertEqual(warm["st_mtime"], incomplete.st_mtime)

    def test_utimens_overrides_source_ctime_on_atime_only_change(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        fake = SimpleNamespace(st_size=8, st_mtime=1_000_000_000, st_atime=1_000_000_000)
        with patch.object(self.member, "stat", return_value=fake):
            self.read_through("/f.txt")

        self.assertEqual(self.fs.getattr("/f.txt")["st_ctime"], fake.st_mtime)
        self.fs.utimens("/f.txt", (1_200_000_000, fake.st_mtime))
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual(attrs["st_atime"], 1_200_000_000)
        self.assertEqual(attrs["st_mtime"], fake.st_mtime)
        self.assertEqual(attrs["st_ctime"], (self.cache_dir / "f.txt").stat().st_ctime)
        self.assertEqual(self.fs.state_manager.get_file_metadata("/f.txt").sync_status,
                         SyncStatus.CLEAN)

    def test_full_fetch_with_stat_unavailable_or_size_missing(self):
        for reason in (NotImplementedError(), OSError(95, "no stat"), None):
            with self.subTest(reason=reason):
                src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
                with patch.object(self.member, "stat", side_effect=reason,
                                  return_value=SimpleNamespace()), \
                        patch.object(self.member, "get_size", return_value=src.stat().st_size):
                    self.assertEqual(self.read_through("/f.txt"), b"original")
                cache = self.cache_dir / "f.txt"
                attrs = self.fs.getattr("/f.txt")
                self.assertEqual(attrs["st_mtime"], cache.stat().st_mtime)
                self.assertEqual(attrs["st_uid"], cache.stat().st_uid)
                self.assertEqual(self.fs.state_manager.get_file_metadata("/f.txt").sync_status,
                                 SyncStatus.CLEAN)
                self.assertGreater(self.fs.cache_manager._evict_if_still_clean("/f.txt", cache), 0)

    def test_full_fetch_that_loses_install_keeps_winners_baseline(self):
        self.rewrite_member("f.txt", b"started first", mtime=1_000_000_000)
        cached = self.cache_dir / "f.txt"
        copy_to_local = self.member.copy_to_local
        winning_time = 1_700_000_000

        def copy_with_concurrent_install(path, temp):
            copy_to_local(path, temp)
            cached.write_bytes(b"winning stream")
            os.utime(cached, (winning_time, winning_time))
            st = cached.stat()
            self.fs.cache_manager.store_file_metadata(FileMetadata(
                virtual_path=path, size=st.st_size, checksum=None, last_access=0,
                last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN,
                replica_count=1, recomputable=False, recompute_cmd=None,
                encrypted=False, encryption_key_id=None,
            ), cache_path=cached)
            self.fs._store_member_check(path, cached, self.fs._cache_identity(st),
                                        {"member": (st.st_size, winning_time)}, replace=True)

        with patch.object(self.member, "copy_to_local", side_effect=copy_with_concurrent_install):
            self.assertEqual(self.read_through("/f.txt"), b"winning stream")

        local = cached.stat()
        self.assertEqual(local.st_mtime, winning_time)
        identity = self.fs._cache_identity(local)
        self.assertEqual(self.fs._load_persisted_members(cached, identity),
                         {"member": (local.st_size, winning_time)})
        self.assertEqual(read_cache_metadata(cached).last_modified, winning_time)

    def make_legacy_file(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        self.read_through("/f.txt")
        cached = self.cache_dir / "f.txt"
        os.removexattr(cached, MEMBER_ATTRS_XATTR)
        os.utime(cached, (1_700_000_000, 1_700_000_000))
        local = cached.stat()
        row = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertTrue(self.fs.state_manager.record_cached_stat(
            "/f.txt", row.dirty_generation, size=local.st_size, last_modified=local.st_mtime,
        ))
        self.fs.cache_manager.sync_cache_metadata(
            "/f.txt", self.fs.state_manager.get_file_metadata("/f.txt"),
        )
        self.fs._store_member_check("/f.txt", cached, self.fs._cache_identity(local),
                                    {"member": (8, 1_000_000_000)}, replace=True)
        return cached

    def test_legacy_reporting_does_not_touch_clean_inode_or_index(self):
        cached = self.make_legacy_file()
        native = cached.stat()
        record = read_cache_metadata(cached)
        self.assertEqual(self.fs.getattr("/f.txt")["st_mtime"], 1_000_000_000)
        self.assertEqual(native, cached.stat())
        self.assertEqual(record, read_cache_metadata(cached))
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(self.fs.state_manager.get_file_metadata("/f.txt").sync_status,
                         SyncStatus.CLEAN)

        # Explicitly setting the existing native time takes precedence.
        self.fs.utimens("/f.txt", (native.st_atime, native.st_mtime))
        self.assertEqual(self.fs.getattr("/f.txt")["st_mtime"], native.st_mtime)

    def test_legacy_reporting_skips_unproven_timestamps(self):
        for reason in ("missing", "stale inode", "dirty", "ambiguous", "size", "upload"):
            with self.subTest(reason=reason):
                cached = self.make_legacy_file()
                native = cached.stat()
                identity = self.fs._cache_identity(native)
                if reason == "missing":
                    os.removexattr(cached, StorageFS.MEMBER_STAT_XATTR)
                elif reason == "stale inode":
                    self.fs._store_member_check("/f.txt", cached, (0, *identity[1:]),
                                                {"member": (8, 1_000_000_000)}, replace=True)
                elif reason == "dirty":
                    self.fs.cache_manager.mark_file_dirty("/f.txt", cached)
                elif reason == "ambiguous":
                    self.fs._store_member_check("/f.txt", cached, identity,
                                                {"other": (8, 900_000_000)})
                elif reason == "size":
                    self.fs._store_member_check("/f.txt", cached, identity,
                                                {"member": (9, 1_000_000_000)}, replace=True)
                elif reason == "upload":
                    row = self.fs.state_manager.get_file_metadata("/f.txt")
                    self.fs.state_manager.publish_sync_status(
                        "/f.txt", row.dirty_generation, SyncStatus.CLEAN, checksum="uploaded",
                    )
                self.assertEqual(self.fs.getattr("/f.txt")["st_mtime"], native.st_mtime)
                self.fs.cache_manager.delete_cached_file("/f.txt")
                self.fs.state_manager.delete_file("/f.txt")


class TestImportedPermissions(RevalidateTestBase):
    """What a fill imports never grants more through the mount than the
    member file had: no set-ID bits, no write to a read-only file."""

    def fill_read_only(self, member_stat):
        src = self.member_dir / "f.txt"
        if src.exists():
            src.unlink()
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        os.chmod(src, 0o444)
        with patch.object(self.member, "stat", **member_stat):
            self.assertEqual(self.read_through("/f.txt"), b"original")
        cached = self.cache_dir / "f.txt"
        # The daemon keeps owner write on its backing file.
        self.assertTrue(cached.stat().st_mode & stat.S_IWUSR)
        return cached

    def assert_write_refused(self, cached):
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)
        for attempt in (lambda: self.fs.open("/f.txt", os.O_WRONLY),
                        lambda: self.fs.truncate("/f.txt", 0),
                        lambda: self.fs.create("/f.txt", 0o644),
                        lambda: self.fs.setxattr("/f.txt", "user.note", b"x", 0),
                        lambda: self.fs.removexattr("/f.txt", "user.note")):
            with self.assertRaises(FuseOSError) as raised:
                attempt()
            self.assertEqual(raised.exception.errno, errno.EACCES)
        self.assertEqual(cached.read_bytes(), b"original")

    def fill_with_reported_mode(self, mode):
        """A full fill whose member reports mode (synthetic; the file stays
        readable to the transfer, as one readable through a group would)."""
        src = self.rewrite_member("g.txt", b"guarded", mtime=1_000_000_000)
        real = self.member.stat

        def reported(path):
            st = real(path)
            return SimpleNamespace(st_size=st.st_size, st_mtime=st.st_mtime,
                                   st_mtime_ns=st.st_mtime_ns, st_mode=stat.S_IFREG | mode,
                                   st_uid=54321, st_gid=54322)

        with patch.object(self.member, "stat", side_effect=reported):
            self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path("/g.txt")))
        cached = self.cache_dir / "g.txt"
        # Storage's own owner read and write on the backing file.
        self.assertEqual(cached.stat().st_mode & 0o600, 0o600)
        return src, cached

    def test_synthesized_owner_read_bit_grants_no_read(self):
        for mode in (0o200, 0o044, 0o000):
            with self.subTest(mode=oct(mode)):
                src, cached = self.fill_with_reported_mode(mode)
                self.assertEqual(stat.S_IMODE(self.fs.getattr("/g.txt")["st_mode"]), mode)
                for flags in (os.O_RDONLY, os.O_RDWR):
                    with self.assertRaises(FuseOSError) as raised:
                        self.fs.open("/g.txt", flags)
                    self.assertEqual(raised.exception.errno, errno.EACCES)
                if mode & stat.S_IWUSR:  # write-only stays writable
                    self.fs.release("/g.txt", self.fs.open("/g.txt", os.O_WRONLY))
                self.fs.cache_manager.delete_cached_file("/g.txt")
                self.fs.state_manager.delete_file("/g.txt")

    def test_readable_member_modes_still_read(self):
        for mode in (0o400, 0o644, 0o600):
            with self.subTest(mode=oct(mode)):
                self.fill_with_reported_mode(mode)
                self.assertEqual(self.read_through("/g.txt"), b"guarded")
                self.fs.cache_manager.delete_cached_file("/g.txt")
                self.fs.state_manager.delete_file("/g.txt")

    def _turning_read_only(self, probe_stat):
        """Patches: the copy finds the source turned read-only (same
        length); the first stat is probe_stat(real stat), the rest fail."""
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        os.chmod(src, 0o644)
        copy_to_local = self.member.copy_to_local
        real_stat, seen = self.member.stat, []

        def turned_read_only(path, temp):
            os.chmod(src, 0o444)
            copy_to_local(path, temp)

        def probe_then_fail(path):
            seen.append(path)
            if len(seen) == 1:
                return probe_stat(real_stat(path))
            raise OSError(errno.EIO, "stat failed")

        return (patch.object(self.member, "copy_to_local", side_effect=turned_read_only),
                patch.object(self.member, "stat", side_effect=probe_then_fail))

    def test_unconfirmed_version_is_not_installed(self):
        # A comparable probe, then no confirmation at all: not a verified
        # generation, so nothing is published. A writable open gets EAGAIN;
        # a later open with the member answering installs its current
        # (read-only) version.
        copying, stats = self._turning_read_only(lambda st: st)
        with copying, stats:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)

    def test_stale_writable_probe_does_not_survive_a_failed_confirmation(self):
        # The receiver can copy bytes without a token, but failed stat I/O
        # does not classify the member as NEVER_VERSIONED.
        _, stats = self._turning_read_only(
            lambda st: SimpleNamespace(st_size=st.st_size, st_mode=stat.S_IFREG | 0o644))
        sftp_like = patch.object(self.member, "copy_to_local", side_effect=lambda path, temp: (
            os.chmod(self.member_dir / "f.txt", 0o444),
            shutil.copyfile(self.member_dir / "f.txt", temp)))
        with sftp_like, stats:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(self.fs.getattr("/f.txt")["st_mode"] & 0o222, 0)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/f.txt", os.O_WRONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)

    def test_confirmation_without_mode_keeps_the_probes_read_denial(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real, seen = self.member.stat, []

        def probe_with_mode_then_without(path):
            st = real(path)
            seen.append(path)
            mode = stat.S_IFREG | 0o200 if len(seen) == 1 else None
            return SimpleNamespace(st_size=st.st_size, st_mtime=st.st_mtime,
                                   st_mtime_ns=st.st_mtime_ns, st_mode=mode)

        with patch.object(self.member, "stat", side_effect=probe_with_mode_then_without):
            self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path("/f.txt")))
        self.assertEqual(self.fs.getattr("/f.txt")["st_mode"] & 0o400, 0)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/f.txt", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)

    def test_never_versioned_fill_keeps_the_probes_atime(self):
        self.rewrite_member("f.txt", b"original")
        real, seen = self.member.stat, []

        def stats(path):
            st = real(path)
            seen.append(path)
            atime = 900_000_000 if len(seen) == 1 else 1_700_000_000
            return SimpleNamespace(st_size=st.st_size, st_atime=atime,
                                   st_atime_ns=atime * 1_000_000_000)

        with self.without_descriptor_evidence(), patch.object(self.member, "stat", side_effect=stats):
            self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path("/f.txt")))
        self.assertEqual((self.cache_dir / "f.txt").stat().st_atime, 900_000_000)

    def test_warm_open_past_the_age_with_a_stat_lacking_mtime_keeps_the_copy(self):
        self.rewrite_member("f.txt", b"original")
        size_only = lambda path: SimpleNamespace(st_size=8)  # noqa: E731
        self.assertEqual(self.read_through("/f.txt"), b"original")
        with patch.object(self.member, "stat", side_effect=size_only):
            for limited in (SimpleNamespace(st_size=8), SimpleNamespace(st_size=8, st_mtime=None)):
                self.age_checks()
                with patch.object(self.member, "stat", return_value=limited), \
                        self.count_fetches() as fetches:
                    self.assertEqual(self.read_through("/f.txt"), b"original")
                self.assertEqual(fetches.call_count, 0)

    def test_read_only_member_mode_is_enforced(self):
        self.assert_write_refused(self.fill_read_only({"wraps": self.member.stat}))

    def test_read_only_without_member_stat_fails_closed(self):
        # No member mode: the downloaded file's own (copied) mode is
        # recorded instead of the backing file's owner-writable one.
        for kwargs in ({"side_effect": NotImplementedError("no stat")},
                       {"return_value": SimpleNamespace(st_size=None)}):
            with self.subTest(kwargs=kwargs):
                with self.without_descriptor_evidence(), patch.object(self.member, "get_size", return_value=8):
                    cached = self.fill_read_only(kwargs)
                self.assert_write_refused(cached)
                self.fs.cache_manager.delete_cached_file("/f.txt")
                self.fs.state_manager.delete_file("/f.txt")

    def test_set_id_bits_are_never_reported(self):
        src = self.rewrite_member("f.txt", b"original")
        os.chmod(src, 0o6755)
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o755)  # uncached
        self.read_through("/f.txt")
        cached = self.cache_dir / "f.txt"
        self.assertEqual(stat.S_IMODE(cached.stat().st_mode), 0o755)
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o755)
        # chown keeps the member mode, still without them; a chmod through
        # the mount cannot add them to what is reported either.
        self.fs.chown("/f.txt", -1, os.getegid())
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o755)
        self.fs.chmod("/f.txt", 0o6750)
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o750)

    def test_record_matches_after_device_number_changes(self):
        self.fill_read_only({"wraps": self.member.stat})
        cached = self.cache_dir / "f.txt"
        real = os.lstat
        remounted = lambda path, *a, **kw: _with_dev(real(path, *a, **kw), 12345)
        with patch("storage.namespace.os.lstat", side_effect=remounted),                 patch("storage.cache_metadata.os.lstat", side_effect=remounted):
            self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)
        self.assertTrue(cached.exists())

    def make_copied_record(self):
        cached = self.fill_read_only({"wraps": self.member.stat})
        return self.copy_cached_inode(cached)

    @staticmethod
    def copy_cached_inode(cached):
        """Move the cache file to another inode with its xattrs."""
        copy = cached.with_name("copy")
        shutil.copy2(cached, copy)
        for name in os.listxattr(cached):
            os.setxattr(copy, name, os.getxattr(cached, name))
        os.replace(copy, cached)
        return cached

    def test_copied_record_still_refuses_write(self):
        self.make_copied_record()
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/f.txt", os.O_WRONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        # stat agrees with what is enforced.
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)

    def test_copied_write_only_record_still_refuses_read(self):
        from storage.cache_metadata import copy_member_attributes, restrict_cached_member_write

        path = "/f.txt"
        self.rewrite_member("f.txt", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "f.txt"
        fd = os.open(cached, os.O_RDWR)
        try:
            copy_member_attributes(fd, SimpleNamespace(st_mode=stat.S_IFREG | 0o200))
        finally:
            os.close(fd)
        self.member.set_available(False)
        with self.assertRaises(FuseOSError) as denied_before_copy:
            self.read_through(path)
        self.assertEqual(denied_before_copy.exception.errno, errno.EACCES)

        self.copy_cached_inode(cached)
        for rebind in (False, True):
            with self.subTest(rebind=rebind):
                if rebind:
                    self.fs.chown(path, -1, os.getegid())
                with self.assertRaises(FuseOSError) as denied:
                    self.read_through(path)
                self.assertEqual(denied.exception.errno, errno.EACCES)
                self.assertEqual(stat.S_IMODE(self.fs.getattr(path)["st_mode"]), 0o200)
        writer = self.fs.open(path, os.O_WRONLY)
        self.fs.release(path, writer)

        self.copy_cached_inode(cached)
        fd = os.open(cached, os.O_RDWR)
        try:
            restrict_cached_member_write(fd, os.fstat(fd))
        finally:
            os.close(fd)
        for flags in (os.O_RDONLY, os.O_WRONLY):
            with self.subTest(flags=flags):
                with self.assertRaises(FuseOSError) as denied:
                    self.fs.open(path, flags)
                self.assertEqual(denied.exception.errno, errno.EACCES)
        self.fs.chmod(path, 0o644)
        self.assertEqual(self.read_through(path), b"original")

    def test_chmod_clears_a_copied_records_refusal(self):
        for mode, chown_first in ((0o644, False), (0o666, False), (0o644, True)):
            with self.subTest(mode=oct(mode), chown_first=chown_first):
                cached = self.make_copied_record()
                if chown_first:
                    # Rebinding for another field keeps the refusal.
                    self.fs.chown("/f.txt", -1, os.getegid())
                    self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)
                self.fs.chmod("/f.txt", mode)
                self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]),
                                 stat.S_IMODE(cached.stat().st_mode))
                self.assertTrue(self.fs.getattr("/f.txt")["st_mode"] & stat.S_IWUSR)
                fh = self.fs.open("/f.txt", os.O_WRONLY)
                self.fs.write("/f.txt", b"O", 0, fh)
                self.fs.release("/f.txt", fh)
                self.assertEqual(cached.read_bytes(), b"Original")
                self.fs.cache_manager.delete_cached_file("/f.txt")
                self.fs.state_manager.delete_file("/f.txt")


def _with_field(st, index, value):
    fields = list(st)
    fields[index] = value
    return os.stat_result(fields, {name: getattr(st, name) for name in (
        "st_atime", "st_mtime", "st_ctime", "st_atime_ns", "st_mtime_ns", "st_ctime_ns",
        "st_blksize", "st_blocks")})


def _with_dev(st, dev):
    return _with_field(st, 2, dev)  # st_dev


def _with_ino(st, ino):
    return _with_field(st, 1, ino)  # st_ino


class TestCreatedAndChangedFiles(RevalidateTestBase):

    def test_created_file_stat_reads_no_index_row(self):
        fh = self.fs.create("/new.txt", 0o644)
        self.fs.write("/new.txt", b"made here", 0, fh)
        self.fs.release("/new.txt", fh)
        with patch.object(self.fs.state_manager, "get_file_metadata",
                          wraps=self.fs.state_manager.get_file_metadata) as rows:
            attrs = self.fs.getattr("/new.txt")
        self.assertEqual(rows.call_count, 0)
        self.assertEqual(attrs["st_size"], 9)
        self.assertEqual(attrs["st_mode"], (self.cache_dir / "new.txt").stat().st_mode)

    def test_record_update_failure_after_chmod_is_logged(self):
        self.rewrite_member("f.txt", b"original")
        self.read_through("/f.txt")
        with patch("storage.fs.forget_cached_member_fields",
                   side_effect=OSError(errno.ENOSPC, "full")), \
                self.assertLogs("storage.fs", level="WARNING"):
            self.fs.chmod("/f.txt", 0o600)
            self.fs.chown("/f.txt", -1, os.getegid())
            self.fs.utimens("/f.txt", (1_200_000_000, 1_200_000_000))
        self.assertEqual(stat.S_IMODE((self.cache_dir / "f.txt").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o600)

    def test_explicit_utime_beats_legacy_mtime_on_read_only_backing_file(self):
        # A legacy fill copied a read-only mode onto its backing file; an
        # explicit utime that keeps the native mtime still retires recovery.
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        self.read_through("/f.txt")
        cached = self.cache_dir / "f.txt"
        os.removexattr(cached, MEMBER_ATTRS_XATTR)
        os.utime(cached, (1_700_000_000, 1_700_000_000))
        local = cached.stat()
        row = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertTrue(self.fs.state_manager.record_cached_stat(
            "/f.txt", row.dirty_generation, size=local.st_size, last_modified=local.st_mtime,
        ))
        self.fs._store_member_check("/f.txt", cached, self.fs._cache_identity(local),
                                    {"member": (8, 1_000_000_000)}, replace=True)
        os.chmod(cached, 0o444)
        self.assertEqual(self.fs.getattr("/f.txt")["st_mtime"], 1_000_000_000)
        self.fs.utimens("/f.txt", (local.st_atime, local.st_mtime))
        self.assertEqual(self.fs.getattr("/f.txt")["st_mtime"], local.st_mtime)
        self.assertEqual(stat.S_IMODE(cached.stat().st_mode), 0o444)


class TestFillConfirmsMemberVersion(RevalidateTestBase):
    """A fill records the member's newest genuine attributes, and fetches
    again when they show the member changed after its probe."""

    def rewrite_during_first_copy(self, change):
        copy_to_local = self.member.copy_to_local
        calls = []

        def copy(path, temp):
            if not calls:
                change()  # after the probe, before the transfer reads it
            calls.append(path)
            copy_to_local(path, temp)

        return patch.object(self.member, "copy_to_local", side_effect=copy), calls

    def test_member_rewritten_at_the_same_size_after_its_probe(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        os.chmod(src, 0o644)

        def change():
            src.write_bytes(b"newbytes")
            os.utime(src, (1_100_000_000, 1_100_000_000))

        patcher, calls = self.rewrite_during_first_copy(change)
        with patcher:
            self.assertEqual(self.read_through("/f.txt"), b"newbytes")
        self.assertEqual(len(calls), 2)  # fetched again against the newer stat
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual(attrs["st_mtime"], 1_100_000_000)
        self.assertEqual(stat.S_IMODE(attrs["st_mode"]), 0o644)

    def test_mode_only_change_after_the_probe_is_a_disagreement(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        os.chmod(src, 0o644)
        patcher, calls = self.rewrite_during_first_copy(lambda: os.chmod(src, 0o444))
        with patcher:
            self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(len(calls), 2)
        self.assertEqual(stat.S_IMODE(self.fs.getattr("/f.txt")["st_mode"]), 0o444)

    def test_a_second_stat_can_confirm_the_probe_after_a_transient_failure(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000).chmod(0o644)
        probe = self.member.stat("/f.txt")
        with patch.object(self.member, "stat", side_effect=[
                probe, OSError(errno.EIO, "stat failed"), probe]) as stats:
            self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(stats.call_count, 3)
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual(stat.S_IMODE(attrs["st_mode"]), 0o644)
        self.assertEqual(attrs["st_mtime"], 1_000_000_000)
        self.fs.release("/f.txt", self.fs.open("/f.txt", os.O_WRONLY))

    def test_a_cold_open_requires_confirmation_of_the_token(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        probe = self.member.stat("/f.txt")
        for flags in (os.O_RDONLY, os.O_WRONLY):
            with self.subTest(flags=flags), patch.object(self.member, "stat", side_effect=[
                    probe, OSError(errno.EIO, "stat failed"), OSError(errno.EIO, "stat failed")
            ]) as stats:
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.open("/f.txt", flags)
                self.assertEqual(raised.exception.errno, errno.EAGAIN)
                self.assertEqual(stats.call_count, 3)
            self.assertFalse((self.cache_dir / "f.txt").exists())
            self.assertIsNone(self.fs.state_manager.get_file_metadata("/f.txt"))
        self.assertEqual(self.read_through("/f.txt"), b"original")

    def test_second_transfer_is_the_baseline(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)

        def change():
            src.write_bytes(b"newbytes")
            os.utime(src, (1_100_000_000, 1_100_000_000))

        patcher, calls = self.rewrite_during_first_copy(change)
        with patcher:
            self.read_through("/f.txt")
        self.assertEqual(self.fs._member_checks["/f.txt"].members, {"member": (8, 1_100_000_000)})
        self.age_checks()
        with self.count_fetches() as fetches:
            self.assertEqual(self.read_through("/f.txt"), b"newbytes")
        self.assertEqual(fetches.call_count, 0)  # the baseline matched: no needless refetch

    def test_failed_confirmations_with_another_size_keep_no_member_attributes(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        probe = SimpleNamespace(st_size=99, st_mode=stat.S_IFREG | 0o644, st_mtime=1_200_000_000)
        seen = []

        def stat_once(path):
            seen.append(path)
            if len(seen) == 1:
                return probe
            raise OSError(errno.EIO, "stat failed")

        with patch.object(self.member, "stat", side_effect=stat_once), \
                patch.object(self.member, "get_size", return_value=99):
            # Another size than probed, with no newer token to retry against.
            for flags in (os.O_RDONLY, os.O_WRONLY):
                seen.clear()
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.open("/f.txt", flags)
                self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/f.txt"))

    def test_transfer_of_another_size_than_the_stat_is_fetched_again(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        fake = SimpleNamespace(st_size=99, st_mode=stat.S_IFREG | 0o600, st_mtime=1_200_000_000)
        with patch.object(self.member, "stat", return_value=fake), \
                patch.object(self.member, "get_size", return_value=99), \
                self.count_fetches() as fetches:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertEqual(fetches.call_count, 2)
        # Still another size after the retry: never installed under a token
        # its bytes do not match.
        self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_unchanged_member_keeps_its_attributes(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        os.chmod(src, 0o640)
        with self.count_fetches() as fetches:
            self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(fetches.call_count, 1)
        attrs = self.fs.getattr("/f.txt")
        self.assertEqual((attrs["st_mtime"], stat.S_IMODE(attrs["st_mode"])), (1_000_000_000, 0o640))


class TestXattrChangesHoldThePathLock(RevalidateTestBase):

    def test_check_and_change_run_under_the_path_lock(self):
        self.rewrite_member("f.txt", b"original")
        self.read_through("/f.txt")
        held = []
        real_set, real_remove = os.setxattr, os.removexattr

        def observed(real):
            def call(path, *args, **kwargs):
                if str(path).endswith("f.txt"):
                    held.append("/f.txt" in self.fs._path_locks._entries)
                return real(path, *args, **kwargs)
            return call

        with patch("storage.fs.os.setxattr", side_effect=observed(real_set)), \
                patch("storage.fs.os.removexattr", side_effect=observed(real_remove)):
            self.fs.setxattr("/f.txt", "user.note", b"x", 0)
            self.fs.removexattr("/f.txt", "user.note")
        self.assertEqual(held, [True, True])


class TestConflictViewClose(RevalidateTestBase):
    """A conflict view's close sends its copy to the member when the copy
    changed while the descriptor was open, whatever its open flags."""

    def setUp(self):
        super().setUp()
        self.member_file = self.rewrite_member("f.txt", b"member bytes")
        self.view = self.fs.cache_manager.get_cache_path("/f.txt.member")
        self.view.write_bytes(b"member bytes")
        patcher = patch.object(self.member, "copy_from_local", wraps=self.member.copy_from_local)
        self.copies = patcher.start()
        self.addCleanup(patcher.stop)

    def test_path_truncate_under_a_read_only_handle_is_sent_at_close(self):
        fh = self.fs.open("/f.txt.member", os.O_RDONLY)
        self.fs.truncate("/f.txt.member", 6)
        self.assertEqual(self.member_file.read_bytes(), b"member bytes")  # not in the callback
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"member")
        self.assertEqual(self.copies.call_count, 1)

    def test_unchanged_read_only_close_keeps_a_newer_member_edit(self):
        fh = self.fs.open("/f.txt.member", os.O_RDONLY)
        self.fs.truncate("/f.txt.member", len(b"member bytes"))  # no-op length
        self.member_file.write_bytes(b"newer edit")
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"newer edit")
        self.assertEqual(self.copies.call_count, 0)

    def test_unwritten_writable_close_sends_nothing(self):
        fh = self.fs.open("/f.txt.member", os.O_RDWR)
        self.member_file.write_bytes(b"newer edit")
        self.fs.flush("/f.txt.member", fh)
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"newer edit")
        self.assertEqual(self.copies.call_count, 0)

    def test_write_in_the_same_timestamp_tick_is_sent(self):
        fh = self.fs.open("/f.txt.member", os.O_WRONLY)
        st = self.view.stat()
        self.fs.write("/f.txt.member", b"MEMBER", 0, fh)
        # Same size, and the mtime of the open: only the recorded write shows it.
        os.utime(self.view, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"MEMBER bytes")
        self.assertEqual(self.copies.call_count, 1)

    def test_timestamp_change_alone_is_not_sent(self):
        fh = self.fs.open("/f.txt.member", os.O_RDONLY)
        self.fs.utimens("/f.txt.member", (1_200_000_000, 1_200_000_000))
        self.fs.chmod("/f.txt.member", 0o600)
        self.member_file.write_bytes(b"newer edit")
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"newer edit")
        self.assertEqual(self.copies.call_count, 0)

    def test_a_change_is_sent_by_the_first_close_only(self):
        first = self.fs.open("/f.txt.member", os.O_RDONLY)
        second = self.fs.open("/f.txt.member", os.O_RDONLY)
        self.fs.truncate("/f.txt.member", 6)
        self.fs.release("/f.txt.member", first)
        self.assertEqual(self.member_file.read_bytes(), b"member")
        self.member_file.write_bytes(b"newer edit")
        self.fs.release("/f.txt.member", second)
        self.assertEqual(self.member_file.read_bytes(), b"newer edit")
        self.assertEqual(self.copies.call_count, 1)

    def test_a_standalone_truncate_is_sent_by_a_later_close(self):
        self.fs.truncate("/f.txt.member", 6)
        self.assertEqual(self.member_file.read_bytes(), b"member bytes")
        fh = self.fs.open("/f.txt.member", os.O_RDWR)
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"member")
        self.assertEqual(self.copies.call_count, 1)

    def test_a_failed_send_stays_pending(self):
        fh = self.fs.open("/f.txt.member", os.O_WRONLY)
        self.fs.write("/f.txt.member", b"MEMBER", 0, fh)
        self.copies.side_effect = OSError(errno.EIO, "member down")
        with self.assertLogs("storage.fs", level="ERROR"):
            self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"member bytes")
        self.copies.side_effect = None
        self.fs.release("/f.txt.member", self.fs.open("/f.txt.member", os.O_RDONLY))
        self.assertEqual(self.member_file.read_bytes(), b"MEMBER bytes")

    def test_a_change_recorded_during_a_send_stays_pending(self):
        fh = self.fs.open("/f.txt.member", os.O_WRONLY)
        self.fs.write("/f.txt.member", b"MEMBER", 0, fh)
        real = type(self.member).copy_from_local.__get__(self.member)
        ino = self.view.stat().st_ino

        def racing(local, virtual):
            real(local, virtual)
            self.view.write_bytes(b"later bytes!")  # lands after the copy
            self.fs._mark_view_changed(self.view, ino)

        self.copies.side_effect = racing
        self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"MEMBER bytes")
        self.copies.side_effect = None
        self.fs.release("/f.txt.member", self.fs.open("/f.txt.member", os.O_RDONLY))
        self.assertEqual(self.member_file.read_bytes(), b"later bytes!")
        self.fs.release("/f.txt.member", self.fs.open("/f.txt.member", os.O_RDONLY))
        self.assertEqual(self.copies.call_count, 2)

    def test_unlink_retires_a_pending_change(self):
        self.fs.truncate("/f.txt.member", 6)  # pending, with no descriptor
        self.assertTrue(self.fs._view_pending)
        with patch.object(self.member, "delete_file"):
            self.fs.unlink("/f.txt.member")
        self.assertEqual(self.fs._view_pending, {})
        # A later copy at the name (a refetch) owes nothing, and invalidates.
        self.view.write_bytes(b"member bytes")
        self.fs.release("/f.txt.member", self.fs.open("/f.txt.member", os.O_RDONLY))
        self.assertEqual(self.copies.call_count, 0)
        self.fs._on_remote_change("/f.txt")
        self.assertFalse(self.view.exists())

    def test_a_reused_inode_number_inherits_nothing(self):
        # A copy put at the name right after the unlink reports the removed
        # inode's number: the removed key goes all the same.
        self.fs.truncate("/f.txt.member", 6)
        ((path, ino),) = self.fs._view_pending
        real_unlink = self.fs.namespace.unlink
        real_stat = regular_file_stat

        def unlink_then_refill(name):
            real_unlink(name)
            self.view.write_bytes(b"member bytes")

        def reused(target):
            st = real_stat(target)
            if st is not None and str(target) == path:
                return _with_ino(st, ino)
            return st

        with patch.object(self.fs.namespace, "unlink", side_effect=unlink_then_refill), \
                patch("storage.fs.regular_file_stat", side_effect=reused), \
                patch.object(self.member, "delete_file"):
            self.fs.unlink("/f.txt.member")
        self.assertEqual(self.fs._view_pending, {})

    def test_a_rename_failing_after_the_local_move_retires_the_target(self):
        # The local move replaced the view's copy, then the rename failed
        # (a member step): the replaced inode's pending change still goes.
        self.fs.truncate("/f.txt.member", 6)
        self.assertTrue(self.fs._view_pending)

        def moved_then_failed(old, new, on_local_moved=None):
            replacement = self.view.with_name("moved-in")
            replacement.write_bytes(b"moved bytes!")
            os.replace(replacement, self.view)
            raise OSError(errno.EIO, "member rename failed")

        with patch.object(self.fs.namespace, "rename", side_effect=moved_then_failed), \
                self.assertRaises(OSError):
            self.fs._rename("/elsewhere.txt", "/f.txt.member")
        self.assertEqual(self.fs._view_pending, {})

    def test_a_rename_failing_before_the_local_move_keeps_the_target(self):
        self.fs.truncate("/f.txt.member", 6)
        pending = dict(self.fs._view_pending)
        with patch.object(self.fs.namespace, "rename",
                          side_effect=OSError(errno.EIO, "refused")), \
                self.assertRaises(OSError):
            self.fs._rename("/elsewhere.txt", "/f.txt.member")
        self.assertEqual(self.fs._view_pending, pending)

    def test_a_replaced_name_under_an_open_descriptor_sends_nothing(self):
        fh = self.fs.open("/f.txt.member", os.O_RDONLY)
        self.fs.truncate("/f.txt.member", 6)
        replacement = self.view.with_name("replacement")
        replacement.write_bytes(b"other bytes!")
        os.replace(replacement, self.view)
        with self.assertLogs("storage.fs", level="WARNING"):
            self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.copies.call_count, 0)
        self.assertEqual(self.member_file.read_bytes(), b"member bytes")
        self.assertEqual(self.fs._view_pending, {})

    def test_bookkeeping_failure_after_a_send_does_not_resend(self):
        fh = self.fs.open("/f.txt.member", os.O_WRONLY)
        self.fs.write("/f.txt.member", b"MEMBER", 0, fh)
        with patch.object(self.fs, "_schedule_checksum_task", side_effect=RuntimeError("queue")), \
                self.assertLogs("storage.fs", level="ERROR"):
            self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.member_file.read_bytes(), b"MEMBER bytes")
        self.member_file.write_bytes(b"newer edit")
        self.fs.release("/f.txt.member", self.fs.open("/f.txt.member", os.O_RDONLY))
        self.assertEqual(self.member_file.read_bytes(), b"newer edit")
        self.assertEqual(self.copies.call_count, 1)

    def test_a_view_of_a_member_no_longer_configured_clears_its_change(self):
        fh = self.fs.open("/f.txt.member", os.O_WRONLY)
        self.fs.write("/f.txt.member", b"MEMBER", 0, fh)
        member = self.fs.backends.pop("member")
        self.addCleanup(self.fs.backends.__setitem__, "member", member)
        with self.assertLogs("storage.fs", level="ERROR"):
            self.fs.release("/f.txt.member", fh)
        self.assertEqual(self.fs._view_pending, {})

    def test_path_truncate_without_a_handle_stays_in_the_cached_copy(self):
        # As on master: nothing closes, so nothing is sent (a known gap).
        self.fs.truncate("/f.txt.member", 0)
        self.assertEqual(self.view.read_bytes(), b"")
        self.assertEqual(self.member_file.read_bytes(), b"member bytes")
        self.assertEqual(self.copies.call_count, 0)


class TestStickyVersioning(RevalidateTestBase):
    """Once any stat seen for a fill carries a version token, the fill is
    published only on AGREED. An unstable cold fill fails with EAGAIN."""

    def partials(self):
        return sorted(p.name for p in self.cache_dir.rglob("*.storage.partial"))

    def test_token_seen_only_after_the_copy_publishes_nothing(self):
        # J1: the probe raises, the member is rewritten (same size) during the
        # copy, the confirmation succeeds with a token: unconfirmed.
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real_stat, seen = self.member.stat, []
        copy = self.member.copy_to_local

        def probe_fails(path):
            seen.append(path)
            if len(seen) == 1:
                raise OSError(errno.EIO, "probe failed")
            return real_stat(path)

        def rewritten(path, temp):
            copy(path, temp)
            src.write_bytes(b"NEWBYTES")
            os.utime(src, (1_100_000_000, 1_100_000_000))

        with patch.object(self.member, "stat", side_effect=probe_fails), \
                patch.object(self.member, "copy_to_local", side_effect=rewritten):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_probe_without_mtime_then_a_token_is_unconfirmed(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real_stat, seen = self.member.stat, []

        def stats(path):
            seen.append(path)
            st = real_stat(path)
            return SimpleNamespace(st_size=st.st_size) if len(seen) == 1 else st

        with patch.object(self.member, "stat", side_effect=stats):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_WRONLY)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_never_versioned_fill_records_no_member_mtime(self):
        # A stat with an mtime but no size carries no token: that mtime was
        # never compared, so it is not put on the copy.
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        with self.without_descriptor_evidence(), patch.object(
                self.member, "stat", return_value=SimpleNamespace(
                    st_mtime=1_234_567_890, st_uid=4242)):
            self.assertEqual(self.read_through("/f.txt"), b"original")
        record = json.loads(os.getxattr(self.cache_dir / "f.txt", MEMBER_ATTRS_XATTR))
        self.assertEqual(record["attrs"].get("st_uid"), 4242)
        self.assertEqual((self.cache_dir / "f.txt").stat().st_mtime, 1_000_000_000)  # the copy's own

    def test_genuine_no_stat_member_reuses_its_fill_warm_and_offline(self):
        # J2: no stat at all, through and past the revalidation age.
        self.rewrite_member("f.txt", b"no stat here")
        with self.without_descriptor_evidence(), patch.object(
                self.member, "stat", side_effect=NotImplementedError):
            self.assertEqual(self.read_through("/f.txt"), b"no stat here")
            self.age_checks()
            with self.count_fetches() as fetches:
                self.assertEqual(self.read_through("/f.txt"), b"no stat here")
            self.assertEqual(fetches.call_count, 0)
            self.member.set_available(False)
            try:
                with self.count_fetches() as fetches:
                    self.assertEqual(self.read_through("/f.txt"), b"no stat here")
                self.assertEqual(fetches.call_count, 0)
            finally:
                self.member.set_available(True)

    def test_revalidation_without_mtime_refetches_on_another_size(self):
        self.rewrite_member("f.txt", b"original")
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.rewrite_member("f.txt", b"longer content")
        self.age_checks()
        size_only = lambda path: SimpleNamespace(st_size=14)  # noqa: E731
        with patch.object(self.member, "stat", side_effect=size_only), \
                self.count_fetches() as fetches, self.without_descriptor_evidence():
            self.assertEqual(self.read_through("/f.txt"), b"longer content")
        self.assertEqual(fetches.call_count, 1)

    def test_revalidation_reads_st_mtime_ns(self):
        # A stat that reports its mtime only in nanoseconds: the same version
        # is kept, a newer one (same size) refetched.
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/f.txt"), b"original")
        for mtime, content, fetched in ((1_000_000_000, b"original", 0),
                                        (1_100_000_000, b"REWRITE!", 1)):
            self.rewrite_member("f.txt", content, mtime=mtime)
            self.age_checks()
            ns_only = lambda path, m=mtime: SimpleNamespace(  # noqa: E731
                st_size=8, st_mtime_ns=m * 10**9)
            with patch.object(self.member, "stat", side_effect=ns_only), \
                    self.count_fetches() as fetches:
                self.assertEqual(self.read_through("/f.txt"), content)
            self.assertEqual(fetches.call_count, fetched)

    def test_absent_member_file_is_enoent(self):
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/missing.txt", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.ENOENT)


class TestLiveRead(RevalidateTestBase):
    """CTO-208-LIVE-READ: a file that keeps changing."""

    def growing_copy(self, extra=b"+more"):
        """copy_to_local that lets the member grow after each copy, so the
        stat after the transfer always reports another size."""
        src = self.member_dir / "live.log"
        copy = self.member.copy_to_local

        def grows(path, temp):
            copy(path, temp)
            with open(src, "ab") as f:
                f.write(extra)

        return patch.object(self.member, "copy_to_local", side_effect=grows)

    def partials(self):
        return sorted(p.name for p in self.cache_dir.rglob("*.storage.partial"))

    def test_unstable_cold_reader_gets_eagain_and_nothing_is_published(self):
        self.rewrite_member("live.log", b"line 1\n")
        with self.growing_copy() as copies, patch.object(self.member, "copy_from_local") as uploads:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertEqual(copies.call_count, 2)
        uploads.assert_not_called()
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/live.log"))
        self.assertEqual(self.partials(), [])

    def test_retry_that_does_not_fit_reports_enospc_and_leaves_nothing(self):
        # The retry must reserve room for the larger version before copying.
        self.rewrite_member("live.log", b"line 1\n")
        cache = self.fs.cache_manager
        cache.max_size_bytes = cache.block_size
        with self.growing_copy(extra=b"+" * cache.block_size) as copies:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        copies.assert_called_once()
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/live.log"))
        self.assertEqual(self.partials(), [])
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def appending_during_copy(self, guard=4096):
        """The member appends after every chunk the bounded copy reads (8-byte
        chunks), up to guard bytes in all: a writer outrunning the transfer."""
        from storage.backends import base, local
        src = self.member_dir / "live.log"
        real_stream, appended = local.copy_bounded_stream, []

        def stream(read, write, bound):
            def read_and_grow(n):
                data = read(n)
                if sum(appended) < guard:
                    with open(src, "ab") as f:
                        f.write(b"+" * 5)
                    appended.append(5)
                return data
            real_stream(read_and_grow, write, bound)
            self.bounds.append(bound)

        self.bounds = []
        return [patch.object(base, "COPY_CHUNK", 8), patch.object(local, "copy_bounded_stream", stream)]

    def test_source_appending_during_the_copy_is_bounded_and_refused(self):
        import contextlib
        self.rewrite_member("live.log", b"0123456789" * 4)
        with contextlib.ExitStack() as stack:
            uploads = stack.enter_context(patch.object(self.member, "copy_from_local"))
            for patcher in self.appending_during_copy():
                stack.enter_context(patcher)
            for flags in (os.O_RDWR, os.O_RDONLY):
                self.bounds.clear()
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.open("/live.log", flags)
                self.assertEqual(raised.exception.errno, errno.EAGAIN)
                self.assertEqual(len(self.bounds), 2)
                for bound in self.bounds:
                    self.assertTrue(bound.grew)
                    self.assertEqual(bound.written, bound.cap)
                    self.assertEqual(bound.read, bound.cap + 1)
        uploads.assert_not_called()
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/live.log"))
        self.assertEqual(self.partials(), [])
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def test_growth_the_stats_do_not_show_still_blocks_publication(self):
        # The member's stat keeps reporting the probed version (a lagging
        # stat), but the bounded copy saw bytes past it: not published.
        import contextlib
        self.rewrite_member("live.log", b"0123456789" * 4)
        probe = self.member.stat("/live.log")
        with contextlib.ExitStack() as stack:
            for patcher in self.appending_during_copy() + [
                    patch.object(self.member, "stat", return_value=probe)]:
                stack.enter_context(patcher)
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertTrue(self.bounds[-1].grew)
        self.assertFalse((self.cache_dir / "live.log").exists())

    def test_source_appending_during_a_refresh_keeps_serving_last_good(self):
        import contextlib
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.rewrite_member("live.log", b"version 2 grows", mtime=1_100_000_000)
        self.age_checks()
        with contextlib.ExitStack() as stack:
            for patcher in self.appending_during_copy():
                stack.enter_context(patcher)
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertTrue(all(b.written <= b.cap for b in self.bounds))

    def test_unstable_fill_of_a_member_without_owner_read_is_refused(self):
        real = self.member.stat
        for mode in (0o200, 0o040):
            with self.subTest(mode=oct(mode)):
                self.rewrite_member("live.log", b"line 1\n")

                def reported(path, mode=mode):
                    st = real(path)
                    return SimpleNamespace(st_size=st.st_size, st_mtime_ns=st.st_mtime_ns,
                                           st_mtime=st.st_mtime, st_mode=stat.S_IFREG | mode)

                with self.growing_copy(), patch.object(self.member, "stat", side_effect=reported):
                    with self.assertRaises(FuseOSError) as raised:
                        self.fs.open("/live.log", os.O_RDONLY)
                self.assertEqual(raised.exception.errno, errno.EACCES)
                self.assertEqual(self.partials(), [])
                self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def test_any_read_denial_of_the_fill_wins(self):
        # R5: a size-only probe, a confirmation with 0o200, then a size-only
        # second confirmation: the read denial still applies.
        self.rewrite_member("live.log", b"line 1\n")
        real, seen = self.member.stat, []

        def stats(path):
            seen.append(path)
            st = real(path)
            if len(seen) == 2:  # same size, a token and 0o200: no retry, unconfirmed
                return SimpleNamespace(st_size=st.st_size, st_mtime=st.st_mtime,
                                       st_mtime_ns=st.st_mtime_ns, st_mode=stat.S_IFREG | 0o200)
            return SimpleNamespace(st_size=st.st_size)

        with patch.object(self.member, "stat", side_effect=stats):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        self.assertEqual(self.partials(), [])
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def test_enospc_when_the_reservation_does_not_fit(self):
        self.rewrite_member("live.log", b"line 1\n")
        with patch.object(self.fs.cache_manager, "ensure_space", return_value=False):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)

    def stale_copy(self):
        """A cached copy whose refresh failed: the last good one, marked stale."""
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.rewrite_member("live.log", b"version 2!", mtime=1_100_000_000)
        self.age_checks()
        with self.growing_copy():
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        return self.cache_dir / "live.log"

    def test_stale_mark_follows_the_inode(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        cached = self.stale_copy()
        os.getxattr(cached, STALE_LAST_GOOD_XATTR)
        # An editor's save: a new file renamed over the name is not stale.
        replacement = cached.with_name("save.tmp")
        replacement.write_bytes(b"saved")
        os.replace(replacement, cached)
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))

    def test_stale_mark_goes_with_a_rename_through_the_mount(self):
        cached = self.stale_copy()
        self.fs.rename("/live.log", "/moved.log")
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/moved.log", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertFalse(cached.exists())

    def test_a_failed_o_trunc_open_leaves_the_mark(self):
        import storage.fs as fs_module
        cached = self.stale_copy()
        real_open = os.open

        def failing(path, flags, *a, **kw):
            if flags & os.O_ACCMODE == os.O_RDWR and str(path) == str(cached):
                raise OSError(errno.EMFILE, "too many open files")
            return real_open(path, flags, *a, **kw)

        with patch.object(fs_module.os, "open", side_effect=failing):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDWR | os.O_TRUNC)
            self.assertEqual(raised.exception.errno, errno.EMFILE)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/live.log", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        # A successful O_TRUNC open clears it.
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR | os.O_TRUNC))
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))

    def test_stale_mark_survives_a_restart(self):
        self.stale_copy()
        self.restart()
        self.member.set_available(False)
        try:
            self.assertEqual(self.read_through("/live.log"), b"version 1")
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDWR)
            self.assertEqual(raised.exception.errno, errno.EAGAIN)
        finally:
            self.member.set_available(True)

    def test_a_token_seen_in_the_first_confirmation_sticks(self):
        # B4: a size-only probe, a tokened first confirmation, then a
        # size-only or failing second one: never installed.
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real = self.member.stat
        for second in ("size-only", "fails"):
            with self.subTest(second=second):
                seen = []

                def stats(path):
                    seen.append(path)
                    st = real(path)
                    if len(seen) == 2:
                        return st  # the first confirmation has a token
                    if len(seen) == 3 and second == "fails":
                        raise OSError(errno.EIO, "stat failed")
                    return SimpleNamespace(st_size=st.st_size)

                with patch.object(self.member, "stat", side_effect=stats):
                    with self.assertRaises(FuseOSError) as raised:
                        self.fs.open("/f.txt", os.O_WRONLY)
                self.assertEqual(raised.exception.errno, errno.EAGAIN)
                self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_a_daemon_restarting_offline_mid_refresh_serves_the_named_copy(self):
        # The crash point: the refresh is still copying beside the copy.
        # The copy stays named throughout, so a new daemon starting offline
        # then serves it read-only.
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.rewrite_member("live.log", b"version 2!", mtime=1_100_000_000)
        self.age_checks()
        copy, seen = self.member.copy_to_local, {}

        def crash_point(path, temp):
            copy(path, temp)
            restarted = self._make_fs()
            try:
                self.member.set_available(False)
                fh = restarted.open("/live.log", os.O_RDONLY)
                try:
                    seen["bytes"] = restarted.read("/live.log", 64, 0, fh)
                finally:
                    restarted.release("/live.log", fh)
            finally:
                self.member.set_available(True)
                restarted.sync_manager.stop()
                restarted.state_manager.close()

        with patch.object(self.member, "copy_to_local", side_effect=crash_point):
            self.read_through("/live.log")
        self.assertEqual(seen["bytes"], b"version 1")

    def test_writable_open_retries_then_eagain_and_a_stable_version_publishes(self):
        self.rewrite_member("live.log", b"line 1\n")
        with self.growing_copy(), self.count_fetches() as fetches:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertEqual(fetches.call_count, 2)  # one bounded retry
        self.assertEqual(self.partials(), [])
        # The member stops changing: the next open publishes normally.
        fh = self.fs.open("/live.log", os.O_RDWR)
        self.fs.release("/live.log", fh)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(),
                         (self.member_dir / "live.log").read_bytes())
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                         SyncStatus.CLEAN)

    def test_last_good_copy_is_kept_through_a_failed_refresh(self):
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        row = self.fs.state_manager.get_file_metadata("/live.log")
        self.rewrite_member("live.log", b"version 2!", mtime=1_100_000_000)
        self.age_checks()
        # The refresh never settles (the member keeps growing).
        with self.growing_copy():
            self.assertEqual(self.read_through("/live.log"), b"version 1")
            # Within the age, a writable open finds the copy known stale.
            with self.count_fetches() as fetches:
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.open("/live.log", os.O_RDWR)
            self.assertEqual(raised.exception.errno, errno.EAGAIN)
            self.assertEqual(fetches.call_count, 0)
            self.age_checks()
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/live.log", os.O_RDWR)
            self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 1")
        kept = self.fs.state_manager.get_file_metadata("/live.log")
        self.assertEqual((kept.size, kept.last_modified, kept.sync_status),
                         (row.size, row.last_modified, row.sync_status))
        self.assertEqual(self.partials(), [])
        # Within the age the failed refresh counts as the check: no transfer.
        with self.count_fetches() as fetches:
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertEqual(fetches.call_count, 0)
        # Settled: the next open past the age publishes the member's version,
        # and the stale mark goes with it (a writable open works again).
        self.age_checks()
        self.assertEqual(self.read_through("/live.log"),
                         (self.member_dir / "live.log").read_bytes())
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))


class TestWarmReadAuthority(RevalidateTestBase):
    desktop_refresh = True

    def _open_after_blocked_stat(self, denied):
        name = "authority.txt"
        path = "/" + name
        payload = b"verified cached bytes"
        self.rewrite_member(name, payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        monotonic = time.monotonic
        entered, release = threading.Event(), threading.Event()
        authorized, admitted = threading.Event(), threading.Event()
        real_stat = self.member.stat

        def member_stat(requested):
            if requested == path:
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("test did not release the member stat")
                if denied:
                    raise PermissionError(errno.EACCES, "synthetic current read denial")
                stat = real_stat(requested)
                authorized.set()
                return stat
            return real_stat(requested)

        def read_from_mount():
            handle = self.fs.open(path, os.O_RDONLY)
            admitted.set()
            try:
                self.assertTrue(authorized.is_set(), "open returned before current authority")
                return self.fs.read(path, len(payload), 0, handle)
            finally:
                self.fs.release(path, handle)

        with patch("storage.fs.time", wraps=time) as clock, \
                patch.object(self.member, "stat", side_effect=member_stat), \
                ThreadPoolExecutor(max_workers=1) as pool:
            clock.monotonic.side_effect = lambda: monotonic() + self.revalidate_after + 1
            result = pool.submit(read_from_mount)
            try:
                self.assertTrue(entered.wait(5), "expired read did not reach the member")
                self.assertFalse(admitted.wait(0.25), "open returned while authority was blocked")
                self.assertFalse(result.done(), "open completed while authority was blocked")
            finally:
                release.set()
            if denied:
                with self.assertRaises(OSError) as caught:
                    result.result(timeout=5)
                self.assertEqual(caught.exception.errno, errno.EACCES)
                self.assertFalse(admitted.is_set(), "denied open returned a handle")
            else:
                self.assertEqual(result.result(timeout=5), payload)
                self.assertTrue(admitted.is_set())

    def test_expired_warm_read_waits_for_positive_member_evidence(self):
        self._open_after_blocked_stat(denied=False)

    def test_expired_warm_read_surfaces_blocked_member_denial(self):
        self._open_after_blocked_stat(denied=True)


    def test_current_read_authority_allows_the_warm_content_fast_path(self):
        name = "fresh-authority.txt"
        path = "/" + name
        old, new = b"cached bytes", b"a newer member generation"
        self.rewrite_member(name, old, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), old)
        self.rewrite_member(name, new, mtime=1_700_000_100)
        # The prior successful fill is recent. Age only the content check.
        self.age_checks(expire_authority=False)
        entered, release = threading.Event(), threading.Event()
        real_stat = self.member.stat

        def held_content_stat(requested):
            if requested == path:
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("test did not release content validation")
            return real_stat(requested)

        with patch.object(self.member, "stat", side_effect=held_content_stat), \
                ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(self.read_through, path)
            try:
                self.assertTrue(entered.wait(5), "content validation never reached the member")
                self.assertEqual(result.result(timeout=3), old)
            finally:
                release.set()
            target = self.cache_dir / name
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if target.exists() and target.read_bytes() == new:
                    break
                time.sleep(0.01)
            self.assertEqual(target.read_bytes(), new)
        self.assertEqual(self.read_through(path), new)

    def _open_with_recent_listing_and_expired_authority(self, denied):
        from builtins import open as open_file

        name = "listed-authority.txt"
        path = "/" + name
        payload = b"unchanged member data"
        source = self.rewrite_member(name, payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        monotonic = time.monotonic
        open_fd = os.open
        read_attempts = []

        def authorize(file):
            if not isinstance(file, int) and os.fsdecode(file) == str(source):
                read_attempts.append(file)
                if denied:
                    raise PermissionError(errno.EACCES, "synthetic source ACL denial", str(source))

        def source_fd(file, flags, *args, **kwargs):
            if flags & os.O_ACCMODE != os.O_WRONLY and not flags & getattr(os, "O_PATH", 0):
                authorize(file)
            return open_fd(file, flags, *args, **kwargs)

        def source_file(file, mode="r", *args, **kwargs):
            if "r" in mode or "+" in mode:
                authorize(file)
            return open_file(file, mode, *args, **kwargs)

        with patch("storage.fs.time", wraps=time) as clock, \
                patch("storage.namespace.time", clock), \
                patch("os.open", side_effect=source_fd), \
                patch("builtins.open", side_effect=source_file):
            clock.monotonic.side_effect = lambda: monotonic() + self.revalidate_after + 1
            started = clock.monotonic()
            self.assertIn(name, list(self.fs.readdir("/", None)))
            listed = self.fs.namespace.listed_member_attrs(
                self.fs._resolve_path(path), "member", started - 1,
            )
            self.assertIsNotNone(listed)
            observed_at, attrs = listed
            self.assertGreaterEqual(observed_at, started)
            self.assertEqual(attrs["st_size"], len(payload))
            self.assertEqual(read_attempts, [], "listing opened the source for reading")

            if denied:
                try:
                    handle = self.fs.open(path, os.O_RDONLY)
                except OSError as exc:
                    self.assertEqual(exc.errno, errno.EACCES)
                else:
                    self.fs.release(path, handle)
                    self.fail("a fresh content listing admitted a denied open")
            else:
                self.assertEqual(self.read_through(path), payload)

    def test_recent_content_listing_does_not_override_expired_read_denial(self):
        self._open_with_recent_listing_and_expired_authority(denied=True)

    def test_recent_content_listing_can_reuse_bytes_after_allowed_read(self):
        self._open_with_recent_listing_and_expired_authority(denied=False)

    @unittest.skipIf(os.geteuid() == 0, "root bypasses imported member mode")
    def test_listed_sole_holder_denial_without_a_grant_precedes_offline_fallback(self):
        from storage.cache_metadata import STALE_READ_DENIED

        path = "/listed-without-grant.txt"
        content = b"previously verified bytes"
        source = self.rewrite_member(path[1:], content, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), content)
        self.restart()
        source.chmod(0o200)
        self.assertIn(path[1:], self.fs.readdir("/", None))
        stats = self.fs.namespace.listed_member_attrs(self.fs._resolve_path(path), "member", 0)
        self.assertIsNotNone(stats)
        self.assertFalse(stats[1]["st_mode"] & stat.S_IRUSR)

        with patch.object(self.member, "is_available", return_value=False):
            with self.assertRaises(OSError) as denied:
                self.read_through(path)
            self.assertEqual(denied.exception.errno, errno.EACCES)
        cached = self.cache_dir / path[1:]
        self.assertEqual(self.fs._last_good_mark(cached), STALE_READ_DENIED)
        self.assertEqual(cached.read_bytes(), content)

    @unittest.skipIf(os.geteuid() == 0, "root bypasses imported member mode")
    def test_expired_authority_rejects_denial_sample_from_the_read_handle(self):
        from storage.backends.base import read_member_range
        self.fs.namespace.readdir_snapshot_ttl = 0

        class ProbeHandle:
            def __init__(self, read_error):
                self.read_error = read_error

            def seek(self, offset):
                pass

            def read(self, size):
                if self.read_error:
                    raise OSError(errno.EIO, "synthetic read failure after handle observation")
                return b"x"

        for read_error in (False, True):
            with self.subTest(read_error=read_error):
                path = f"/descriptor-evidence-{read_error}.txt"
                content = b"previously verified bytes"
                source = self.rewrite_member(path[1:], content, mtime=1_700_000_000)
                self.assertEqual(self.read_through(path), content)
                self.age_checks()
                self.assertIn(path[1:], self.fs.readdir("/", None))
                mode = source.stat().st_mode
                allowed = SimpleNamespace(st_mode=mode)
                revoked = SimpleNamespace(st_mode=mode & ~stat.S_IRUSR)
                samples = iter([revoked] if read_error else [allowed, revoked])

                def read_file(requested, offset, size):
                    self.assertEqual(requested, path)
                    return read_member_range(ProbeHandle(read_error), offset, size, lambda: next(samples))

                with patch.object(self.member, "read_file", side_effect=read_file) as probe:
                    with self.assertRaises(OSError) as denied:
                        self.read_through(path)
                    self.assertEqual(denied.exception.errno, errno.EACCES)
                    probe.assert_called_once_with(path, 0, 1)


    def test_fresh_listing_cannot_renew_authority_from_a_replacement_inode(self):
        path = "/replaced-authority.txt"
        old, new = b"version one", b"version two"
        member_file = self.rewrite_member(path[1:], old, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), old)
        before = member_file.stat()
        self.age_checks()
        replacement = self.rewrite_member("another-inode.txt", new, mtime=1_700_000_000)
        replacement.replace(member_file)
        after = member_file.stat()
        self.assertNotEqual(before.st_ino, after.st_ino)
        self.assertEqual((before.st_size, before.st_mtime_ns), (after.st_size, after.st_mtime_ns))
        self.assertIn(path[1:], self.fs.readdir("/", None))

        try:
            result = self.read_through(path)
        except OSError as exc:
            self.assertEqual(exc.errno, errno.EAGAIN)
            result = self.read_through(path)
        self.assertEqual(result, new)

    def test_an_unrelated_replica_cannot_renew_a_denied_source_grant(self):
        path = "/replica-authority.txt"
        old, other = b"version one", b"version two"
        source = self.rewrite_member(path[1:], old, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), old)

        peer_dir = self.temp_dir / "peer"
        peer_dir.mkdir()
        peer = LocalBackend("faster", str(peer_dir), speed_priority=0)
        self.member.speed_priority = 10
        self.fs.backends[peer.name] = peer
        alternate = peer_dir / path[1:]
        alternate.write_bytes(other)
        os.utime(alternate, ns=(source.stat().st_atime_ns, source.stat().st_mtime_ns))
        self.fs.state_manager.add_file_location(FileLocation(
            virtual_path=path, backend_name=peer.name, checksum="", last_synced=time.time(),
            is_cached=False,
        ))
        self.assertIs(self.fs._member_for_revalidation(path)[0], peer)
        self.age_checks()
        with patch.object(self.member, "read_file",
                          side_effect=PermissionError(errno.EACCES, "source read denied")) as probe:
            with self.assertRaises(OSError) as denied:
                self.read_through(path)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            probe.assert_called_once()

    def _probe_observed_background_denial(self, flags):
        from storage.cache_metadata import STALE_READ_DENIED

        path = "/authority-race.txt"
        payload = b"a cached generation"
        self.rewrite_member(path[1:], payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        self.age_checks(expire_authority=False)
        checking, deny = threading.Event(), threading.Event()
        opening, admit = threading.Event(), threading.Event()
        persisted = threading.Event()
        mark = self.fs._persist_stale_witness
        real_stat, open_fd = self.member.stat, os.open
        cached = self.cache_dir / path[1:]
        st = cached.stat()
        key = (st.st_dev, st.st_ino)

        def member_stat(requested):
            if requested == path:
                checking.set()
                if not deny.wait(10):
                    raise TimeoutError("test did not release the member denial")
                raise PermissionError(errno.EACCES, "source access revoked")
            return real_stat(requested)

        def held_open(file, flags, *args, **kwargs):
            fd = open_fd(file, flags, *args, **kwargs)
            if os.fsdecode(file) == str(cached) and not flags & getattr(os, "O_PATH", 0):
                opening.set()
                if not admit.wait(10):
                    os.close(fd)
                    raise TimeoutError("test did not release cache admission")
            return fd

        def persist_denial(fd, cache_path, witness):
            self.assertEqual(cache_path, cached)
            result = mark(fd, cache_path, witness)
            persisted.set()
            return result

        with cached.open("rb") as original, patch.object(
                self.member, "stat", side_effect=member_stat), patch.object(
                self.fs, "_persist_stale_witness", side_effect=persist_denial):
            self.assertEqual(self.read_through(path), payload)
            try:
                self.assertTrue(checking.wait(5), "background check did not reach the member")
                with patch("os.open", side_effect=held_open), ThreadPoolExecutor(max_workers=1) as pool:
                    call = pool.submit(self.fs.open, path, flags)
                    try:
                        self.assertTrue(opening.wait(5), "second open did not reach cache admission")
                        deny.set()
                        deadline = time.monotonic() + 5
                        while time.monotonic() < deadline:
                            with self.fs._member_checks_lock:
                                witness = self.fs._stale_witnesses.get(key)
                                if witness is not None and witness.mark == STALE_READ_DENIED:
                                    break
                            time.sleep(0.01)
                        else:
                            self.fail("fresh denial was not visible while open held the path lock")
                    finally:
                        admit.set()
                    try:
                        handle = call.result(timeout=5)
                    except OSError as denied:
                        self.assertEqual(denied.errno, errno.EACCES)
                    else:
                        self.fs.release(path, handle)
                        self.fail("an open in progress escaped a newly observed read denial")
                    self.assertTrue(persisted.wait(5), "denial did not reach the inode")
                    self.assertEqual(cached.stat().st_ino, st.st_ino)
                    after = os.fstat(original.fileno())
                    self.assertEqual((after.st_dev, after.st_ino), key)
                    self.assertEqual(after.st_size, st.st_size)
                    self.assertEqual(after.st_mtime_ns, st.st_mtime_ns)
                    self.assertEqual(original.read(), payload, "a denied open changed the cached inode")
                    row = self.fs.state_manager.get_file_metadata(path)
                    self.assertEqual(row.sync_status, SyncStatus.CLEAN)
                    self.assertEqual((row.size, row.last_modified), (st.st_size, st.st_mtime))
            finally:
                deny.set()
                admit.set()

    def test_observed_background_denial_cannot_escape_through_an_open_in_progress(self):
        self._probe_observed_background_denial(os.O_RDONLY)

    def test_observed_background_denial_cannot_truncate_the_cached_generation(self):
        self._probe_observed_background_denial(os.O_RDWR | os.O_TRUNC)

    def test_background_denial_marks_the_witnessed_inode_after_path_replacement(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        name = "replacement-after-denial.txt"
        path = "/" + name
        original, newer = b"cached generation", b"replacement generation"
        self.rewrite_member(name, original)
        self.assertEqual(self.read_through(path), original)
        self.age_checks(expire_authority=False)
        cached = self.cache_dir / name
        alias = self.cache_dir / "denied-generation-alias"
        replacement = self.cache_dir / "replacement-generation"
        replacement.write_bytes(newer)
        release_denial, persisted = threading.Event(), threading.Event()
        real_stat, real_setxattr = self.member.stat, os.setxattr

        def denied_stat(requested):
            if requested == path:
                if not release_denial.wait(10):
                    raise TimeoutError("test did not release the member denial")
                raise PermissionError(errno.EACCES, "source access revoked")
            return real_stat(requested)

        def replace_then_mark(target, attr, value, *args, **kwargs):
            if attr == STALE_LAST_GOOD_XATTR and value == STALE_READ_DENIED:
                # A preexisting hard link skips asynchronous validation.
                os.link(cached, alias)
                os.replace(replacement, cached)
                real_setxattr(target, attr, value, *args, **kwargs)
                persisted.set()
                return
            real_setxattr(target, attr, value, *args, **kwargs)

        with patch.object(self.member, "stat", side_effect=denied_stat), \
                patch.object(os, "setxattr", side_effect=replace_then_mark):
            try:
                self.assertEqual(self.read_through(path), original)
            finally:
                release_denial.set()
            self.assertTrue(persisted.wait(5), "background denial did not reach the inode")
        self.assertEqual(cached.read_bytes(), newer)
        self.assertNotIn(STALE_LAST_GOOD_XATTR, os.listxattr(cached))
        self.assertEqual(alias.read_bytes(), original)
        self.assertEqual(os.getxattr(alias, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)


    @unittest.skipIf(os.geteuid() == 0, "root can ignore member mode")
    def test_observed_background_write_denial_fences_open_registration(self):
        for flags in (os.O_WRONLY, os.O_RDWR):
            with self.subTest(flags=flags):
                self._probe_observed_background_write_denial(flags)

    def _probe_observed_background_write_denial(self, flags):
        name = f"write-denial-{flags}.txt"
        path = "/" + name
        payload = b"previously writable"
        source = self.rewrite_member(name, payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        self.age_checks(expire_authority=False)
        probing, check, acquired, admit = (threading.Event() for _ in range(4))
        cached = self.cache_dir / name
        st = cached.stat()
        key = st.st_dev, st.st_ino
        member_stat, open_fd = self.member.stat, os.open

        def revoke_write(requested):
            if requested == path:
                probing.set()
                if not check.wait(10):
                    raise TimeoutError("test did not release member stat")
                source.chmod(0o444)
            return member_stat(requested)

        def hold_descriptor(file, descriptor_flags, *args, **kwargs):
            fd = open_fd(file, descriptor_flags, *args, **kwargs)
            if os.fsdecode(file) == str(cached) and descriptor_flags & os.O_ACCMODE == flags:
                acquired.set()
                if not admit.wait(10):
                    os.close(fd)
                    raise TimeoutError("test did not release descriptor admission")
            return fd

        with patch.object(self.member, "stat", side_effect=revoke_write):
            self.assertEqual(self.read_through(path), payload)
            try:
                self.assertTrue(probing.wait(5), "background stat did not start")
                self.fs.namespace.invalidate_dir_cache_entry("/")
                self.assertIn(name, self.fs.readdir("/", None))
                with patch("os.open", side_effect=hold_descriptor), ThreadPoolExecutor(max_workers=1) as pool:
                    result = pool.submit(self.fs.open, path, flags)
                    try:
                        self.assertTrue(acquired.wait(5), "open did not acquire the cache descriptor")
                        check.set()
                        deadline = time.monotonic() + 5
                        while time.monotonic() < deadline:
                            with self.fs._member_checks_lock:
                                witness = self.fs._stale_witnesses.get(key)
                                if witness is not None and witness.write_denied:
                                    break
                            time.sleep(0.01)
                        else:
                            self.fail("write denial was not visible before registration")
                    finally:
                        admit.set()
                    try:
                        handle = result.result(timeout=5)
                    except OSError as denied:
                        self.assertEqual(denied.errno, errno.EACCES)
                    else:
                        self.fs.release(path, handle)
                        self.fail("open returned a writable descriptor after observed denial")
            finally:
                check.set()
                admit.set()
        self.assertEqual(cached.read_bytes(), payload)
        self.assertEqual(self.fs.state_manager.get_file_metadata(path).sync_status, SyncStatus.CLEAN)

    @unittest.skipIf(os.geteuid() == 0, "root can ignore member mode")
    def test_a_background_mode_denial_preserves_the_write_restriction_after_read_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/neither-readable-nor-writable.txt"
        payload = b"cached bytes"
        source = self.rewrite_member(path[1:], payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        self.age_checks(expire_authority=False)
        source.chmod(0o000)
        cached = self.cache_dir / path[1:]
        persisted = threading.Event()
        mark = self.fs._persist_stale_witness

        def signal_read_denial(fd, cache_path, witness):
            result = mark(fd, cache_path, witness)
            persisted.set()
            return result

        with patch.object(self.fs, "_persist_stale_witness", side_effect=signal_read_denial):
            self.assertEqual(self.read_through(path), payload)
            self.assertTrue(persisted.wait(5), "read restriction was not recorded")
            self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        try:
            handle = self.fs.open(path, os.O_WRONLY | os.O_TRUNC)
        except OSError as denied:
            self.assertEqual(denied.errno, errno.EACCES)
        else:
            self.fs.release(path, handle)
            self.fail("write-only discard escaped the member write denial")
        self.assertEqual(cached.read_bytes(), payload)

    def test_admitted_truncate_succeeds_and_a_later_background_denial_stays_effective(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/authority-wins-truncate.txt"
        payload = b"the original cached generation"
        self.rewrite_member(path[1:], payload, mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), payload)
        self.age_checks(expire_authority=False)
        cached = self.cache_dir / path[1:]
        st = cached.stat()
        key = (st.st_dev, st.st_ino)
        checking, deny, source_denied, persisted = (threading.Event() for _ in range(4))
        real_stat, truncate = self.member.stat, os.ftruncate
        mutations = []

        def member_stat(requested):
            if requested != path:
                return real_stat(requested)
            checking.set()
            if not deny.wait(10):
                raise TimeoutError("test did not release the member denial")
            source_denied.set()
            raise PermissionError(errno.EACCES, "source access revoked after admission")

        def truncate_then_signal(fd, size):
            actual = os.fstat(fd)
            if (actual.st_dev, actual.st_ino) == key:
                mutations.append(size)
                truncate(fd, size)
                deny.set()
                self.assertTrue(source_denied.wait(5), "member denial did not follow truncation")
                return
            truncate(fd, size)

        mark = self.fs._persist_stale_witness

        def persist_denial(fd, cache_path, witness):
            self.assertEqual(cache_path, cached)
            result = mark(fd, cache_path, witness)
            persisted.set()
            return result

        with cached.open("rb") as original, patch.object(
                self.member, "stat", side_effect=member_stat), patch.object(
                self.fs, "_persist_stale_witness", side_effect=persist_denial):
            self.assertEqual(self.read_through(path), payload)
            try:
                self.assertTrue(checking.wait(5), "background check did not reach the member")
                # The truncate may retire this older content marker. The later
                # source denial must remain in force for this inode.
                os.setxattr(cached, STALE_LAST_GOOD_XATTR, b"1")
                with patch("os.ftruncate", side_effect=truncate_then_signal):
                    handle = self.fs.open(path, os.O_RDWR | os.O_TRUNC)
                try:
                    self.assertEqual(mutations, [0], "truncate did not use the bound descriptor")
                    with self.fs._fd_lock:
                        opened = os.fstat(self.fs._fd_map[handle].real_fd)
                    self.assertEqual((opened.st_dev, opened.st_ino, opened.st_size), (*key, 0))
                    self.assertEqual(self.fs.read(path, len(payload), 0, handle), b"")
                    self.assertTrue(persisted.wait(5), "later denial did not reach the inode")
                    self.assertEqual(os.getxattr(original.fileno(), STALE_LAST_GOOD_XATTR),
                                     STALE_READ_DENIED)
                    self.member.set_available(False)
                    try:
                        with self.assertRaises(OSError) as denied:
                            self.fs.open(path, os.O_RDONLY)
                        self.assertEqual(denied.exception.errno, errno.EACCES)
                    finally:
                        self.member.set_available(True)
                finally:
                    self.fs.release(path, handle)
            finally:
                deny.set()


    @unittest.skipIf(os.geteuid() == 0, "root can read despite the file mode")
    def test_current_grant_does_not_override_a_new_explicit_listing_denial(self):
        path = "/subsequent-denial.txt"
        source = self.rewrite_member(path[1:], b"previously readable", mtime=1_700_000_000)
        self.assertEqual(self.read_through(path), b"previously readable")
        source.chmod(0o200)
        namespace = self.fs.namespace
        scope = {"mount_hex": os.fsencode(self.temp_dir / "mount").hex(),
                 "directory_hex": os.fsencode("/").hex()}
        accepted = namespace.refresh_desktop_directory(
            {**scope, "since_us": time.monotonic_ns() // 1000},
        )
        self.assertEqual(accepted["status"], "queued")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status = namespace.refresh_desktop_directory({**scope, "id": accepted["id"]})["status"]
            if status != "queued":
                break
            time.sleep(0.01)
        self.assertEqual(status, "ok")
        listed = namespace.listed_member_attrs(self.fs._resolve_path(path), "member", 0)
        self.assertIsNotNone(listed)
        self.assertFalse(listed[1]["st_mode"] & stat.S_IRUSR)
        self.member.set_available(False)
        try:
            try:
                handle = self.fs.open(path, os.O_RDONLY)
            except OSError as denied:
                self.assertEqual(denied.errno, errno.EACCES)
            else:
                self.fs.release(path, handle)
                self.fail("a warm open used an older grant after a newer listed denial")
        finally:
            self.member.set_available(True)


class TestRevalidateOnOpen(RevalidateTestBase):
    read_open_flags = os.O_RDWR

    def setUp(self):
        super().setUp()
        self.member_file = self.rewrite_member("f.txt", b"original", mtime=1_700_000_000)
        self.assertEqual(b"original", self.read_through("/f.txt"))
        meta = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertEqual(SyncStatus.CLEAN, meta.sync_status)

    def test_within_age_makes_no_stat(self):
        self.rewrite_member("f.txt", b"changed-and-longer")
        with self.count_stats() as stat:
            self.assertEqual(b"original", self.read_through("/f.txt"))
        stat.assert_not_called()

    def test_unchanged_member_keeps_cached_copy_with_one_stat(self):
        inode = self.cache_inode("f.txt")
        self.age_checks()
        with self.count_stats() as stat:
            self.assertEqual(b"original", self.read_through("/f.txt"))
            # The check was refreshed: a second open within the age is free.
            self.assertEqual(b"original", self.read_through("/f.txt"))
        self.assertEqual(1, stat.call_count)
        self.assertEqual(inode, self.cache_inode("f.txt"))

    def test_size_change_refetches(self):
        self.rewrite_member("f.txt", b"changed-and-longer", mtime=1_700_000_000)
        self.age_checks()
        with self.count_stats() as stat:
            self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))
        # The check's stat is also the refetch's baseline; one more confirms
        # the transfer read that version.
        self.assertEqual(2, stat.call_count)
        self.assertEqual(b"changed-and-longer", (self.cache_dir / "f.txt").read_bytes())
        meta = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertEqual(SyncStatus.CLEAN, meta.sync_status)
        self.assertEqual(len(b"changed-and-longer"), meta.size)

    def test_fetch_records_member_baseline(self):
        check = self.fs._member_checks["/f.txt"]
        self.assertEqual({"member": (8, 1_700_000_000.0)}, check.members)

    def test_mtime_only_change_refetches(self):
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_700_000_100)
        self.age_checks()
        self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))

    def test_older_mtime_change_before_first_check_refetches(self):
        # Same size, mtime moved backwards (rsync -a, cp -p, a restore):
        # only the baseline taken at the fetch can see this.
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.age_checks()
        self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))

    def test_zero_age_checks_every_open(self):
        self.fs._revalidate_after = 0.0
        with self.count_stats() as stat:
            self.read_through("/f.txt")
            self.read_through("/f.txt")
        self.assertEqual(2, stat.call_count)

    def test_unavailable_member_serves_cached_copy_logs_once_no_stat(self):
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.member.set_available(False)
        self.age_checks()
        with self.count_stats() as stat, self.assertLogs("storage.fs", logging.WARNING) as logs:
            self.assertEqual(b"original", self.read_through("/f.txt"))
            self.assertEqual(b"original", self.read_through("/f.txt"))
        stat.assert_not_called()
        self.assertEqual(1, sum("Cannot revalidate" in line for line in logs.output))
        # Back: the next open revalidates and picks up the change.
        self.member.set_available(True)
        self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))

    def test_failed_stat_serves_cached_copy_logs_once(self):
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.age_checks()
        with patch.object(self.member, "stat", side_effect=OSError(5, "I/O error")) as stat, \
                self.assertLogs("storage.fs", logging.WARNING) as logs:
            self.assertEqual(b"original", self.read_through("/f.txt"))
            # The failed attempt counts as a check: no stat until the age passes.
            self.assertEqual(b"original", self.read_through("/f.txt"))
            self.assertEqual(1, stat.call_count)
            self.age_checks()
            self.assertEqual(b"original", self.read_through("/f.txt"))
            self.assertEqual(2, stat.call_count)
        self.assertEqual(1, sum("Cannot revalidate" in line for line in logs.output))

    def test_unreachable_holders_skip_the_index_until_one_returns(self):
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.member.set_available(False)
        self.age_checks()
        state = self.fs.state_manager
        with patch.object(state, "get_file_locations", wraps=state.get_file_locations) as locs:
            for _ in range(5):
                self.assertEqual(b"original", self.read_through("/f.txt"))
        # One look at the index, not five.
        self.assertEqual(1, locs.call_count)
        # The member answers again: the very next open revalidates.
        self.member.set_available(True)
        self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))
        self.assertNotIn("/f.txt", self.fs._revalidate_unreachable)

    def test_unreachable_entry_expires_with_the_age(self):
        self.member.set_available(False)
        self.age_checks()
        state = self.fs.state_manager
        with patch.object(state, "get_file_locations", wraps=state.get_file_locations) as locs:
            self.read_through("/f.txt")
            self.read_through("/f.txt")
            self.assertEqual(1, locs.call_count)
            since, names = self.fs._revalidate_unreachable["/f.txt"]
            self.fs._revalidate_unreachable["/f.txt"] = (
                since - self.revalidate_after - 1, names)
            self.read_through("/f.txt")
        self.assertEqual(2, locs.call_count)

    def test_unreachable_entry_goes_with_the_cached_copy(self):
        self.member.set_available(False)
        self.age_checks()
        self.read_through("/f.txt")
        self.assertIn("/f.txt", self.fs._revalidate_unreachable)
        self.fs.unlink("/f.txt")
        self.assertNotIn("/f.txt", self.fs._revalidate_unreachable)

    def test_revalidation_stat_runs_as_an_interactive_request(self):
        # The short per-call timeout (connect_timeout, not the bulk
        # operation timeout) applies to pooled members only for interactive
        # requests; every FUSE op is one, whatever the loop mode.
        from storage.backends.base import is_interactive_request
        seen = []
        real_stat = self.member.stat

        def stat(path):
            seen.append(is_interactive_request())
            return real_stat(path)

        self.age_checks()
        with patch.object(self.member, "stat", side_effect=stat):
            fd = self.fs("open", "/f.txt", os.O_RDWR)
            self.fs("release", "/f.txt", fd)
        self.assertEqual([True], seen)

    def test_stalled_stat_serves_the_cached_copy_once_per_age(self):
        import socket
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.age_checks()
        with patch.object(self.member, "stat", side_effect=socket.timeout("timed out")) as stat:
            self.assertEqual(b"original", self.read_through("/f.txt"))
            self.assertEqual(b"original", self.read_through("/f.txt"))
        self.assertEqual(1, stat.call_count)

    def test_refetch_stats_the_member_once(self):
        # The stat that found the change is the refetch's baseline too.
        self.rewrite_member("f.txt", b"changed-and-longer", mtime=1_700_000_500)
        self.age_checks()
        with self.count_stats() as stat:
            self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))
        # The check's stat, and one confirming the refetch's transfer.
        self.assertEqual(2, stat.call_count)
        self.assertEqual({"member": (len(b"changed-and-longer"), 1_700_000_500.0)},
                         self.fs._member_checks["/f.txt"].members)
        self.assertNotIn("/f.txt", self.fs._pinned_stats)

    def test_member_without_the_file_keeps_cached_copy(self):
        self.member_file.unlink()
        self.age_checks()
        self.assertEqual(b"original", self.read_through("/f.txt"))
        self.assertTrue((self.cache_dir / "f.txt").exists())

    def test_dirty_file_is_never_discarded(self):
        fd = self.fs.open("/f.txt", os.O_RDWR)
        self.fs.write("/f.txt", b"LOCAL", 0, fd)
        self.fs.release("/f.txt", fd)
        meta = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertEqual(SyncStatus.DIRTY, meta.sync_status)
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.age_checks()
        with self.count_stats() as stat:
            self.assertEqual(b"LOCALnal", self.read_through("/f.txt"))
        stat.assert_not_called()

    def test_open_writer_keeps_its_copy(self):
        writer = self.fs.open("/f.txt", os.O_RDWR)
        try:
            self.rewrite_member("f.txt", b"changed-and-longer")
            self.age_checks()
            # The writer's descriptor pins the copy: _invalidate_file_cache
            # leaves it, and the open is served from it rather than failing.
            self.assertEqual(b"original", self.read_through("/f.txt"))
            self.assertTrue((self.cache_dir / "f.txt").exists())
        finally:
            self.fs.release("/f.txt", writer)

    def test_direct_open_reader_keeps_reading_old_copy_after_refetch(self):
        self.fs._experimental_reader_direct_io = True
        reader = self.fs.open("/f.txt", os.O_RDONLY)
        try:
            self.rewrite_member("f.txt", b"changed-and-longer")
            self.age_checks()
            self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))
            self.assertEqual(b"original", self.fs.read("/f.txt", 100, 0, reader))
        finally:
            self.fs.release("/f.txt", reader)

    def test_restart_checks_at_first_open(self):
        self.restart()
        self.rewrite_member("f.txt", b"changed-and-longer")
        self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))

    def test_restart_keeps_baseline_in_xattr(self):
        # Changed while unmounted, same size, older mtime: seen only through
        # the baseline persisted on the cache file.
        self.restart()
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))

    def test_persisted_baseline_ignored_after_cache_file_changes(self):
        cache_file = self.cache_dir / "f.txt"
        os.utime(cache_file, (1_650_000_000, 1_650_000_000))
        recorded = self.fs._member_checks["/f.txt"].cache_identity
        self.assertEqual({"member": (8, 1_700_000_000.0)},
                         self.fs._load_persisted_members(cache_file, recorded))
        st = os.lstat(cache_file)
        identity = (st.st_ino, st.st_size, st.st_mtime_ns)
        self.assertNotEqual(recorded, identity)
        self.assertEqual({}, self.fs._load_persisted_members(cache_file, identity))

    def test_baselines_merge_across_members(self):
        cache_file = self.cache_dir / "f.txt"
        identity = self.fs._member_checks["/f.txt"].cache_identity
        self.fs._store_member_check("/f.txt", cache_file, identity, {"other": (8, 1.0)})
        expected = {"member": (8, 1_700_000_000.0), "other": (8, 1.0)}
        self.assertEqual(expected, self.fs._member_checks["/f.txt"].members)
        # And on disk, so a restart sees both.
        self.assertEqual(expected, self.fs._load_persisted_members(cache_file, identity))
        # Not in memory (restart): the merge starts from the xattr.
        self.fs._forget_member_check("/f.txt")
        self.fs._store_member_check("/f.txt", cache_file, identity, {"third": (8, 2.0)})
        self.assertEqual(dict(expected, third=(8, 2.0)), self.fs._member_checks["/f.txt"].members)

    def test_member_stat_xattr_is_read_only_through_the_mount(self):
        before = os.getxattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR)
        self.fs.setxattr("/f.txt", StorageFS.MEMBER_STAT_XATTR, b"{}", 0)
        self.fs.removexattr("/f.txt", StorageFS.MEMBER_STAT_XATTR)
        self.assertEqual(before, os.getxattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR))

    def test_failed_stat_keeps_baseline(self):
        baseline = self.fs._member_checks["/f.txt"].members
        self.age_checks()
        with patch.object(self.member, "stat", side_effect=OSError(5, "I/O error")), \
                self.assertLogs("storage.fs", logging.WARNING):
            self.read_through("/f.txt")
        self.assertEqual(baseline, self.fs._member_checks["/f.txt"].members)
        # Same size, older mtime: still caught against the kept baseline.
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.age_checks()
        self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))

    def test_truncating_open_makes_no_stat(self):
        self.age_checks()
        with self.count_stats() as stat:
            fd = self.fs.open("/f.txt", os.O_WRONLY | os.O_TRUNC)
            self.fs.release("/f.txt", fd)
        stat.assert_not_called()

    def test_rename_keeps_baseline_and_unlink_forgets(self):
        self.fs.rename("/f.txt", "/g.txt")
        self.assertNotIn("/f.txt", self.fs._member_checks)
        self.assertEqual({"member": (8, 1_700_000_000.0)}, self.fs._member_checks["/g.txt"].members)
        # Same size, older mtime at the new name: only the moved baseline sees it.
        self.rewrite_member("g.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.age_checks()
        self.assertEqual(b"ORIGINAL", self.read_through("/g.txt"))
        self.fs.unlink("/g.txt")
        self.assertNotIn("/g.txt", self.fs._member_checks)

    def test_rename_failing_before_any_move_keeps_baselines(self):
        with patch.object(self.fs.namespace, "rename", side_effect=OSError(5, "I/O error")):
            with self.assertRaises(OSError):
                self.fs.rename("/f.txt", "/g.txt")
        self.assertEqual({"member": (8, 1_700_000_000.0)}, self.fs._member_checks["/f.txt"].members)
        os.getxattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR)
        # The kept baseline still catches a same-size change with an older mtime.
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.age_checks()
        self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))

    def test_rename_failing_after_the_cache_moved_drops_baselines(self):
        def move_cache_then_fail(old, new, on_local_moved=None):
            os.rename(self.cache_dir / "f.txt", self.cache_dir / "g.txt")
            raise OSError(5, "I/O error")

        with patch.object(self.fs.namespace, "rename", side_effect=move_cache_then_fail):
            with self.assertRaises(OSError):
                self.fs.rename("/f.txt", "/g.txt")
        with self.assertRaises(OSError):
            os.getxattr(self.cache_dir / "g.txt", StorageFS.MEMBER_STAT_XATTR)
        self.assertNotIn("/f.txt", self.fs._member_checks)
        self.assertNotIn("/g.txt", self.fs._member_checks)

    def test_failed_rename_from_a_never_cached_source_keeps_the_targets_baselines(self):
        before = os.getxattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR)
        with patch.object(self.fs.namespace, "rename", side_effect=OSError(5, "I/O error")):
            with self.assertRaises(OSError):
                self.fs.rename("/never-cached.txt", "/f.txt")
        self.assertEqual({"member": (8, 1_700_000_000.0)}, self.fs._member_checks["/f.txt"].members)
        self.assertEqual(before, os.getxattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR))

    def test_rename_to_itself_keeps_check(self):
        self.fs._move_member_checks("/f.txt", "/f.txt")
        self.assertIn("/f.txt", self.fs._member_checks)

    def test_rename_keeps_persisted_baseline_after_restart(self):
        self.fs.rename("/f.txt", "/g.txt")
        self.restart()
        self.rewrite_member("g.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.assertEqual(b"ORIGINAL", self.read_through("/g.txt"))

    def test_eviction_forgets_the_check(self):
        self.assertIn("/f.txt", self.fs._member_checks)
        self.fs.cache_manager._evict_if_still_clean("/f.txt", self.cache_dir / "f.txt")
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertNotIn("/f.txt", self.fs._member_checks)


class TestRevalidateAfterSync(RevalidateTestBase):
    def test_sync_records_member_baseline(self):
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        self.fs = self._make_fs(start_sync=True)
        fd = self.fs.create("/new.txt", 0o644)
        self.fs.write("/new.txt", b"written here", 0, fd)
        self.fs.release("/new.txt", fd)
        self.assertTrue(self.fs.sync_manager.sync_now("/new.txt", timeout=10))
        check = self.fs._member_checks["/new.txt"]
        self.assertEqual(len(b"written here"), check.members["member"][0])
        inode = self.cache_inode("new.txt")
        self.age_checks()
        self.assertEqual(b"written here", self.read_through("/new.txt"))
        self.assertEqual(inode, self.cache_inode("new.txt"))


    def test_failed_post_sync_stat_drops_that_members_baseline(self):
        """After an upload the member's old stat no longer describes it; if
        the stat that would replace it fails, the baseline goes (the next
        check uses the rule for a member without one) and the others stay."""
        fd = self.fs.create("/new.txt", 0o644)
        self.fs.write("/new.txt", b"written here", 0, fd)
        self.fs.release("/new.txt", fd)
        cache_path = self.cache_dir / "new.txt"
        identity = self.fs._cache_identity(os.lstat(cache_path))
        self.fs._store_member_check("/new.txt", cache_path, identity,
                                    {"member": (12, 1.0), "other": (12, 2.0)})

        with patch.object(self.member, "stat", side_effect=OSError("connection reset")):
            self.fs._record_member_written("/new.txt", self.member, cache_path)

        self.assertEqual({"other": (12, 2.0)}, self.fs._member_checks["/new.txt"].members)
        self.assertEqual({"other": (12, 2.0)},
                         self.fs._load_persisted_members(cache_path, identity))


    def _written_file(self):
        fd = self.fs.create("/new.txt", 0o644)
        self.fs.write("/new.txt", b"written here", 0, fd)
        self.fs.release("/new.txt", fd)
        cache_path = self.cache_dir / "new.txt"
        return cache_path, self.fs._cache_identity(os.lstat(cache_path))

    def test_failed_post_sync_stat_drops_a_sole_baseline_everywhere(self):
        cache_path, identity = self._written_file()
        self.fs._store_member_check("/new.txt", cache_path, identity, {"member": (12, 1.0)})
        with patch.object(self.member, "stat", side_effect=OSError("connection reset")):
            self.fs._record_member_written("/new.txt", self.member, cache_path)
        self.assertEqual({}, self.fs._member_checks["/new.txt"].members)
        self.assertEqual({}, self.fs._load_persisted_members(cache_path, identity))
        # After a restart, the next check uses the rule without a baseline:
        # same size, member mtime not later than the cache file's.
        # (The sync itself is not run: the member gets the bytes by hand.)
        self.rewrite_member("new.txt", b"written here", mtime=1.0)
        self.fs.state_manager.publish_sync_status(
            "/new.txt", self.fs.state_manager.get_file_metadata("/new.txt").dirty_generation,
            SyncStatus.CLEAN)
        self.restart()
        inode = self.cache_inode("new.txt")
        with self.count_fetches() as fetch:
            self.assertEqual(b"written here", self.read_through("/new.txt"))
        fetch.assert_not_called()
        self.assertEqual(inode, self.cache_inode("new.txt"))

    def test_failed_post_sync_stat_keeps_a_baseline_a_check_recorded_meanwhile(self):
        cache_path, identity = self._written_file()

        # A FUSE thread's check lands while this stat is in flight. (The
        # sync publishes CLEAN only after this callback, so in use a check
        # rarely can; this tests _store_member_check's guard.) It records
        # the same values as the old baseline, as an unchanged member does.
        def observed(size, mtime):
            return (size, mtime)  # a new tuple, as a real stat gives

        for fresh in ((12, 5.0), (12, 1.0)):
            self.fs._store_member_check("/new.txt", cache_path, identity,
                                        {"member": observed(12, 1.0)})

            def check_then_fail(path, fresh=fresh):
                self.fs._store_member_check("/new.txt", cache_path, identity,
                                            {"member": observed(*fresh)})
                raise OSError("connection reset")

            with patch.object(self.member, "stat", side_effect=check_then_fail):
                self.fs._record_member_written("/new.txt", self.member, cache_path)
            self.assertEqual({"member": fresh}, self.fs._member_checks["/new.txt"].members)

    def test_failed_post_sync_stat_drops_despite_a_check_of_another_member(self):
        cache_path, identity = self._written_file()
        self.fs._store_member_check("/new.txt", cache_path, identity,
                                    {"member": (12, 1.0), "other": (12, 2.0)})

        def other_checked_then_fail(path):
            self.fs._store_member_check("/new.txt", cache_path, identity, {"other": (12, 3.0)})
            raise OSError("connection reset")

        with patch.object(self.member, "stat", side_effect=other_checked_then_fail):
            self.fs._record_member_written("/new.txt", self.member, cache_path)
        self.assertEqual({"other": (12, 3.0)}, self.fs._member_checks["/new.txt"].members)


class TestRevalidateSftpLikeMember(RevalidateTestBase):
    """Transfers stamp the current time, so member and cache mtimes differ."""

    backend_class = NoMtimeBackend

    read_open_flags = os.O_RDWR

    def test_future_member_mtime_refetches_at_most_once(self):
        # A member clock ahead of ours (or touch -d tomorrow): the baseline
        # taken at the fetch means no check ever refetches.
        future = time.time() + 3600
        self.rewrite_member("f.txt", b"original", mtime=future)
        with self.count_fetches() as fetch:
            for _ in range(4):
                self.assertEqual(b"original", self.read_through("/f.txt"))
                self.age_checks()
        self.assertEqual(1, fetch.call_count)

    def test_upload_then_restart_does_not_refetch(self):
        self.restart(start_sync=True)
        fd = self.fs.create("/new.txt", 0o644)
        self.fs.write("/new.txt", b"written here", 0, fd)
        self.fs.release("/new.txt", fd)
        # Put the write seconds before the upload, whose mtime is "now":
        # without a baseline the member would look changed.
        earlier = time.time() - 5
        os.utime(self.cache_dir / "new.txt", (earlier, earlier))
        self.fs._mark_cache_file_dirty("/new.txt", self.cache_dir / "new.txt")
        self.assertTrue(self.fs.sync_manager.sync_now("/new.txt", timeout=10))
        self.restart()
        with self.count_fetches() as fetch:
            self.assertEqual(b"written here", self.read_through("/new.txt"))
        fetch.assert_not_called()


class TestRevalidateTwoMembers(RevalidateTestBase):
    read_open_flags = os.O_RDWR

    def test_checks_the_member_a_refetch_reads(self):
        fast_dir = self.temp_dir / "fast"
        fast_dir.mkdir()
        fast = LocalBackend("fast", str(fast_dir))
        slow = self.member
        slow.speed_priority = 50
        fast.speed_priority = 0
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        self.fs = StorageFS(
            cache_root=self.cache_dir, state_db=self.db_path,
            backends={"member": slow, "fast": fast}, cache_size=10 * 1024 * 1024,
            num_sync_workers=1, start_sync=False, revalidate_after=self.revalidate_after,
        )
        for d in (fast_dir, self.member_dir):
            (d / "f.txt").write_bytes(b"original")
            os.utime(d / "f.txt", (1_700_000_000, 1_700_000_000))
        self.assertEqual(b"original", self.read_through("/f.txt"))
        # Both members are recorded as holders, and slow holds the baseline
        # (as the last upload would leave it).
        from storage.models import FileLocation
        self.fs.state_manager.add_file_location(FileLocation(
            virtual_path="/f.txt", backend_name="member", checksum="",
            last_synced=time.time(), is_cached=False))
        self.fs.state_manager.add_file_location(FileLocation(
            virtual_path="/f.txt", backend_name="fast", checksum="",
            last_synced=time.time(), is_cached=False))
        self.fast, self.slow, self.fast_dir = fast, slow, fast_dir
        (fast_dir / "f.txt").write_bytes(b"changed on fast")
        self.age_checks()
        with patch.object(slow, "stat", wraps=slow.stat) as slow_stat:
            self.assertEqual(b"changed on fast", self.read_through("/f.txt"))
        slow_stat.assert_not_called()

    def test_refetch_from_another_member_rechecks_the_changed_one(self):
        self.test_checks_the_member_a_refetch_reads()
        fast, fast_dir = self.fast, self.fast_dir
        (fast_dir / "f.txt").write_bytes(b"changed again on fast")
        self.age_checks()
        real_stat = fast.stat

        def stat_then_drop(path):
            # The checked member goes away between its stat and the refetch.
            result = real_stat(path)
            fast.set_available(False)
            return result

        with patch.object(fast, "stat", side_effect=stat_then_drop):
            # The slower member supplies its (older) bytes; the open works.
            self.assertEqual(b"original", self.read_through("/f.txt"))
        self.assertEqual({"fast"}, self.fs._recheck["/f.txt"])
        fast.set_available(True)
        self.age_checks()
        # Its baseline now matches nothing it supplied: the recheck refetches.
        self.assertEqual(b"changed again on fast", self.read_through("/f.txt"))
        self.assertNotIn("/f.txt", self.fs._recheck)

    def test_recheck_mark_survives_a_failed_pinned_transfer(self):
        self.test_checks_the_member_a_refetch_reads()
        fast, fast_dir = self.fast, self.fast_dir
        with self.fs._member_checks_lock:
            self.fs._recheck["/f.txt"] = {"fast"}
        self.age_checks()
        with patch.object(fast, "copy_to_local", side_effect=OSError(5, "I/O error")):
            # The refresh failed: a read-only open keeps the last good copy
            # (CTO-208-LIVE-READ); a writable one reports the I/O error.
            self.assertEqual(b"changed on fast", self.read_through("/f.txt", flags=os.O_RDONLY))
            self.age_checks()
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/f.txt", os.O_RDWR)
            self.assertEqual(raised.exception.errno, errno.EIO)
        # Selected but never delivered: the forced refetch is still owed.
        self.assertEqual({"fast"}, self.fs._recheck["/f.txt"])
        (fast_dir / "f.txt").write_bytes(b"CHANGED ON FAST")
        self.age_checks()  # the failed refresh was a check: next one after the age
        self.assertEqual(b"CHANGED ON FAST", self.read_through("/f.txt"))
        self.assertNotIn("/f.txt", self.fs._recheck)

    def test_recheck_mark_survives_a_refused_invalidation(self):
        self.test_checks_the_member_a_refetch_reads()
        fast, fast_dir = self.fast, self.fast_dir
        with self.fs._member_checks_lock:
            self.fs._recheck["/f.txt"] = {"fast"}
        writer = self.fs.open("/f.txt", os.O_RDWR)
        try:
            self.age_checks()
            # The forced refetch is refused (a writer is open): the copy and
            # the mark both stay.
            self.assertEqual(b"changed on fast", self.read_through("/f.txt"))
            self.assertEqual({"fast"}, self.fs._recheck["/f.txt"])
        finally:
            self.fs.release("/f.txt", writer)
        (fast_dir / "f.txt").write_bytes(b"CHANGED ON FAST")
        self.age_checks()
        self.assertEqual(b"CHANGED ON FAST", self.read_through("/f.txt"))
        self.assertNotIn("/f.txt", self.fs._recheck)



class TestRevalidateStreamedFetch(RevalidateTestBase):
    def _make_fs(self, start_sync=False):
        return StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends={"member": self.member},
            cache_size=10 * 1024 * 1024,
            num_sync_workers=1,
            start_sync=start_sync,
            streaming_reads=True,
            streaming_chunk_size=4096,
            revalidate_after=self.revalidate_after,
        )

    def tearDown(self):
        self.fs.destroy("/")
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_finished_stream_records_member_baseline(self):
        payload = os.urandom(3 * 4096 + 17)
        self.rewrite_member("s.bin", payload, mtime=1_700_000_000)
        self.assertEqual(payload, self.read_through("/s.bin"))
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            check = self.fs._member_checks.get("/s.bin")
            if check is not None and check.members:
                break
            time.sleep(0.05)
        self.assertEqual({"member": (len(payload), 1_700_000_000.0)},
                         self.fs._member_checks["/s.bin"].members)
        # Same size, older mtime: caught against the streamed baseline.
        changed = os.urandom(len(payload))
        self.rewrite_member("s.bin", changed, mtime=1_600_000_000)
        self.age_checks(expire_authority=False)
        self.assertEqual(payload, self.read_through("/s.bin"))
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and (self.cache_dir / "s.bin").read_bytes() != changed:
            time.sleep(0.01)
        self.assertEqual(changed, self.read_through("/s.bin"))

    def test_failed_cache_unlink_leaves_last_good_readable_but_not_writable(self):
        path = "/s.bin"
        cached = self.cache_dir / "s.bin"
        self.rewrite_member("s.bin", b"version 1", mtime=1_700_000_000)
        self.fs.release(path, self.fs.open(path, os.O_RDWR))
        self.rewrite_member("s.bin", b"version 2!", mtime=1_700_000_100)
        self.age_checks()
        unlink = Path.unlink

        def fail_cache_unlink(target, *args, **kwargs):
            if target == cached:
                raise OSError(errno.EIO, "cache unlink failed")
            return unlink(target, *args, **kwargs)

        with patch.object(Path, "unlink", fail_cache_unlink):
            self.assertEqual(self.read_through(path), b"version 1")

        self.member.set_available(False)
        self.assertEqual(self.read_through(path), b"version 1")
        with self.assertRaises(OSError) as raised:
            self.fs.open(path, os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.EAGAIN)
        self.assertEqual(cached.read_bytes(), b"version 1")

    def _wait_for_baseline(self, path):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            check = self.fs._member_checks.get(path)
            if check is not None and check.members:
                return check
            time.sleep(0.05)
        self.fail(f"no baseline recorded for {path}")

    def test_member_change_mid_stream_is_refetched(self):
        # The member's stat at the end no longer matches the one taken when
        # the stream started, so bytes that mix the old and new versions are
        # never installed: the next open fetches the file again.
        old = os.urandom(3 * 4096 + 17)
        new = os.urandom(len(old))
        self.rewrite_member("m.bin", old, mtime=1_700_000_000)
        real_read = self.member.read_file
        state = {"changed": False}

        def read_then_change(path, offset, size):
            data = real_read(path, offset, size)
            if not state["changed"]:
                state["changed"] = True
                self.rewrite_member("m.bin", new, mtime=1_600_000_000)
            return data

        with patch.object(self.member, "read_file", side_effect=read_then_change):
            # Read it all, so the stream finishes (keep-after-close).
            mixed = self.read_through("/m.bin")
            stats = self.fs._streaming_manager._streaming_stats
            # Counted only once the session finished and its partial is gone.
            deadline = time.monotonic() + 10
            while (time.monotonic() < deadline
                   and not stats.get("streaming_member_changed_discards")):
                time.sleep(0.05)
            self.assertFalse((self.cache_dir / "m.bin.storage.partial").exists())
        # The first range came from the old version, the rest from the new.
        self.assertNotEqual(new, mixed)
        self.assertEqual(stats.get("streaming_member_changed_discards"), 1)
        self.assertFalse((self.cache_dir / "m.bin").exists())
        self.assertEqual(new, self.read_through("/m.bin"))
        self.assertEqual(self.fs.getattr("/m.bin")["st_mtime"], 1_600_000_000)

    def test_changed_member_cannot_supply_missing_ranges_to_an_old_reader(self):
        from fuse import FuseOSError

        old = b"a" * (3 * 4096 + 17)
        new = b"b" * len(old)
        self.rewrite_member("m.bin", old, mtime=1_700_000_000)
        fd = self.fs.open("/m.bin", os.O_RDONLY)
        try:
            self.assertEqual(self.fs.read("/m.bin", 8, 0, fd), old[:8])
            self.rewrite_member("m.bin", new, mtime=1_600_000_000)
            with self.assertRaises(FuseOSError) as raised:
                self.fs.read("/m.bin", 8, 8192, fd)
            self.assertEqual(raised.exception.errno, errno.ESTALE)
            self.assertEqual(self.read_through("/m.bin"), new)
            self.assertEqual(self.fs.read("/m.bin", 8, 0, fd), old[:8])
        finally:
            self.fs.release("/m.bin", fd)

    def test_watcher_hint_retires_complete_bytes_waiting_for_publication(self):
        from storage.streaming import copy_member_attributes

        path = "/full.bin"
        old = b"a" * 1024
        new = b"b" * 1024
        self.rewrite_member("full.bin", old, mtime=1_700_000_000)
        ready, unblock = threading.Event(), threading.Event()

        def before_publication(fd, member_stat):
            copy_member_attributes(fd, member_stat)
            ready.set()
            if not unblock.wait(10):
                raise TimeoutError("test did not release publication")

        with patch("storage.streaming.copy_member_attributes", side_effect=before_publication):
            reader = self.fs.open(path, os.O_RDONLY)
            try:
                self.assertEqual(self.fs.read(path, len(old), 0, reader), old)
                self.assertTrue(ready.wait(5))
                self.rewrite_member("full.bin", new, mtime=1_700_000_000)
                self.fs._on_remote_change(path)
                self.assertFalse((self.cache_dir / "full.bin").exists())
                unblock.set()
                self.assertEqual(self.read_through(path), new)
                self.assertEqual(self.fs.read(path, len(old), 0, reader), old)
            finally:
                unblock.set()
                self.fs.release(path, reader)

    def test_range_rejects_another_inode_even_if_the_path_is_restored(self):
        from fuse import FuseOSError

        old = b"x" * (3 * 4096 + 17)
        new = b"y" * len(old)
        source = self.rewrite_member("current.bin", old, mtime=1_700_000_000)
        substitute = self.rewrite_member("substitute.bin", new, mtime=1_700_000_000)
        saved = self.member_dir / "saved.bin"
        reader = self.fs.open("/current.bin", os.O_RDONLY)
        original = self.member.read_file

        def swap_only_while_reading(path, offset, size):
            source.rename(saved)
            substitute.rename(source)
            try:
                return original(path, offset, size)
            finally:
                source.rename(substitute)
                saved.rename(source)

        try:
            self.assertEqual(self.fs.read("/current.bin", 8, 0, reader), old[:8])
            with patch.object(self.member, "read_file", side_effect=swap_only_while_reading):
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.read("/current.bin", 8, 8192, reader)
            self.assertEqual(raised.exception.errno, errno.ESTALE)
            self.assertEqual(self.fs.read("/current.bin", 8, 0, reader), old[:8])
        finally:
            self.fs.release("/current.bin", reader)


class TestRevalidateStreamBail(RevalidateTestBase):
    """A stream that selects the pinned member and then bails to a full fetch."""

    def _make_fs(self, start_sync=False):
        fast_dir = self.temp_dir / "fast"
        fast_dir.mkdir(exist_ok=True)
        self.fast_dir = fast_dir
        self.fast = LocalBackend("fast", str(fast_dir))
        self.member.speed_priority = 50
        self.fast.speed_priority = 0
        return StorageFS(
            cache_root=self.cache_dir, state_db=self.db_path,
            backends={"member": self.member, "fast": self.fast},
            cache_size=10 * 1024 * 1024, num_sync_workers=1, start_sync=start_sync,
            streaming_reads=True, streaming_chunk_size=4096,
            revalidate_after=self.revalidate_after,
        )

    def tearDown(self):
        self.fs.destroy("/")
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _cached_on_both(self):
        from storage.models import FileLocation
        for d in (self.fast_dir, self.member_dir):
            (d / "f.txt").write_bytes(b"original")
            os.utime(d / "f.txt", (1_700_000_000, 1_700_000_000))
        self.assertEqual(b"original", self.read_through("/f.txt"))
        # The first read streamed; wait for the finished stream to be cached.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            check = self.fs._member_checks.get("/f.txt")
            if check is not None and check.members:
                break
            time.sleep(0.05)
        else:
            self.fail("stream never recorded a baseline")
        for name in ("member", "fast"):
            self.fs.state_manager.add_file_location(FileLocation(
                virtual_path="/f.txt", backend_name=name, checksum="",
                last_synced=time.time(), is_cached=False))

    def test_selection_is_idempotent_within_one_open(self):
        self._cached_on_both()
        with self.fs._member_checks_lock:
            self.fs._refetch_pins["/f.txt"] = self.member
        # The stream's selection and the fallback's both see the pin, even
        # though the unpinned order would prefer "fast".
        self.assertIs(self.member, self.fs._select_backend_for_read("/f.txt"))
        self.assertIs(self.member, self.fs._select_backend_for_read("/f.txt"))
        self.fs.release("/f.txt", self.fs.open("/f.txt", os.O_RDONLY))
        self.assertNotIn("/f.txt", self.fs._refetch_pins)

    def test_a_pin_no_fetch_used_does_not_outlive_the_open(self):
        self._cached_on_both()
        # Fresh check, cached file: this open revalidates nothing and fetches
        # nothing, so only open()'s own cleanup can drop a pin left behind.
        with self.fs._member_checks_lock:
            self.fs._refetch_pins["/f.txt"] = self.fast
        self.fs.release("/f.txt", self.fs.open("/f.txt", os.O_RDONLY))
        self.assertNotIn("/f.txt", self.fs._refetch_pins)

    def wait_replacement(self, payload):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if (self.cache_dir / "f.txt").read_bytes() == payload:
                return
            time.sleep(0.01)
        self.fail("selected member's copy was not published")

    def test_read_validation_keeps_its_selected_member_for_replacement(self):
        self._cached_on_both()
        (self.fast_dir / "f.txt").write_bytes(b"changed on fast")
        self.age_checks(expire_authority=False)
        with patch.object(self.fs.replication_manager, "get_backend_for_read",
                          return_value=self.member):
            self.assertEqual(self.read_through("/f.txt"), b"original")
            self.wait_replacement(b"changed on fast")
            self.assertEqual(self.read_through("/f.txt"), b"changed on fast")

    def test_read_validation_does_not_switch_to_another_members_old_bytes(self):
        self._cached_on_both()
        (self.fast_dir / "f.txt").write_bytes(b"changed on fast")
        self.age_checks(expire_authority=False)
        inode = self.cache_inode("f.txt")
        with patch.object(self.fast, "copy_to_local", side_effect=ConnectionError("outage")):
            self.assertEqual(self.read_through("/f.txt"), b"original")
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and self.fs._pending_validations:
                time.sleep(0.01)
        self.assertEqual(self.cache_inode("f.txt"), inode)
        self.assertEqual((self.cache_dir / "f.txt").read_bytes(), b"original")
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.wait_replacement(b"changed on fast")


    def test_stream_bailing_to_the_fallback_still_fetches_from_the_pinned_member(self):
        self._cached_on_both()
        (self.fast_dir / "f.txt").write_bytes(b"changed on fast")
        self.age_checks()
        # The unpinned order would now choose "member" (old bytes): only the
        # pin, carried into the fallback, brings in the checked member's.
        with patch.object(self.fast, "supports_range_reads", return_value=False), \
                patch.object(self.fs.replication_manager, "get_backend_for_read",
                             return_value=self.member):
            self.assertEqual(b"changed on fast", self.read_through("/f.txt"))
        self.assertNotIn("/f.txt", self.fs._refetch_pins)

    def test_recheck_mark_survives_a_stream_that_bails_when_the_pinned_member_drops(self):
        self._cached_on_both()
        (self.fast_dir / "f.txt").write_bytes(b"changed on fast")
        self.age_checks()
        real_stat = self.fast.stat

        def stat_then_drop(path):
            result = real_stat(path)
            self.fast.set_available(False)
            return result

        with patch.object(self.fast, "stat", side_effect=stat_then_drop), \
                patch.object(self.member, "supports_range_reads", return_value=False):
            # The slower member supplies its older bytes through the fallback.
            self.assertEqual(b"original", self.read_through("/f.txt"))
        self.assertEqual({"fast"}, self.fs._recheck["/f.txt"])
        self.assertNotIn("/f.txt", self.fs._refetch_pins)
        self.fast.set_available(True)
        self.age_checks()
        self.assertEqual(b"changed on fast", self.read_through("/f.txt"))
        # Streamed this time: the mark clears when the stream finishes.
        deadline = time.monotonic() + 10
        while "/f.txt" in self.fs._recheck and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertNotIn("/f.txt", self.fs._recheck)


class TestRevalidateFromListing(RevalidateTestBase):
    """A recent listing of the parent stands in for the stat when it shows no change."""

    read_open_flags = os.O_RDWR

    def setUp(self):
        super().setUp()
        self.rewrite_member("f.txt", b"original", mtime=1_700_000_000)
        self.assertEqual(b"original", self.read_through("/f.txt"))

    def list_root(self):
        self.fs.namespace.invalidate_dir_cache_entry("/")
        self.assertIn("f.txt", list(self.fs.readdir("/", None)))
        self.assertIn("/", self.fs.namespace.entry_attrs)

    def test_unchanged_listing_replaces_the_stat(self):
        self.age_checks()
        self.list_root()
        with self.count_stats() as stat:
            self.assertEqual(b"original", self.read_through("/f.txt"))
        stat.assert_not_called()
        # It counts as a check, dated from the member read behind the listing
        # (not from now), so the next one is due a full age after that read.
        check = self.fs._member_checks["/f.txt"]
        self.assertEqual({"member": (8, 1_700_000_000.0)}, check.members)
        self.assertEqual(self.fs.namespace.entry_attrs["/"].member_observations["member"].started_at, check.verified_at)

    def test_check_from_a_listing_expires_with_the_listing_not_with_now(self):
        self.age_checks()
        self.list_root()
        with self.fs.namespace.listing_lock:
            listing = self.fs.namespace.entry_attrs["/"]
            # The read behind the listing began just inside the age.
            member_at = time.monotonic() - self.revalidate_after + 5
            self.fs.namespace.entry_attrs["/"] = listing._replace(
                member_observations={"member": _Observation(member_at, member_at)},
            )
        self.read_through("/f.txt")
        self.rewrite_member("f.txt", b"changed-and-longer")
        with self.count_stats() as stat:
            self.read_through("/f.txt")
            stat.assert_not_called()
            # Ten seconds on, a stat taken at the listing would be stale:
            # so are this check and the listing, and the change is seen.
            self.age_checks(10)
            with self.fs.namespace.listing_lock:
                self.fs.namespace.entry_attrs["/"] = listing._replace(
                    member_observations={"member": _Observation(member_at - 10, member_at - 10)},
                )
            self.assertEqual(b"changed-and-longer", self.read_through("/f.txt"))
        # The check's stat, and one confirming the refetch's transfer.
        self.assertEqual(2, stat.call_count)

    def test_changed_listing_falls_back_to_a_stat_and_refetches(self):
        self.rewrite_member("f.txt", b"ORIGINAL", mtime=1_600_000_000)
        self.age_checks()
        self.list_root()
        with self.count_stats() as stat:
            self.assertEqual(b"ORIGINAL", self.read_through("/f.txt"))
        # The check's stat, and one confirming the refetch's transfer.
        self.assertEqual(2, stat.call_count)

    def test_listing_older_than_the_age_is_ignored(self):
        self.list_root()
        with self.fs.namespace.listing_lock:
            listing = self.fs.namespace.entry_attrs["/"]
            member_at = listing.member_observations["member"].started_at - self.revalidate_after - 5
            self.fs.namespace.entry_attrs["/"] = listing._replace(
                member_observations={"member": _Observation(member_at, member_at)},
            )
        self.age_checks(self.revalidate_after + 100)
        with self.count_stats() as stat:
            self.read_through("/f.txt")
        self.assertEqual(1, stat.call_count)

    def test_dropped_name_is_not_trusted(self):
        self.age_checks()
        self.list_root()
        self.fs.namespace.forget_listed_attrs("/f.txt", removing=False)
        with self.count_stats() as stat:
            self.read_through("/f.txt")
        self.assertEqual(1, stat.call_count)

    def test_owed_recheck_is_not_answered_from_a_listing(self):
        self.age_checks()
        self.list_root()
        with self.fs._member_checks_lock:
            self.fs._recheck["/f.txt"] = {"member"}
        with self.count_stats() as stat:
            self.read_through("/f.txt")
        # The check's stat, and one confirming the refetch's transfer.
        self.assertEqual(2, stat.call_count)

    def test_member_without_a_baseline_is_stat_ed(self):
        with self.fs._member_checks_lock:
            self.fs._member_checks.pop("/f.txt")
        os.removexattr(self.cache_dir / "f.txt", StorageFS.MEMBER_STAT_XATTR)
        self.list_root()
        with self.count_stats() as stat:
            self.read_through("/f.txt")
        self.assertEqual(1, stat.call_count)


class TestRecomputeRecordsStat(RevalidateTestBase):
    """Observe sync admission when a read-only open recomputes missing bytes."""

    def _recompute(self, output, *, mtime=None):
        cache_path = self.cache_dir / "derived.bin"

        def run(virtual_path, path, timeout=None):
            path.write_bytes(output)
            if mtime is not None:  # like cp -p from a preserved copy
                os.utime(path, (mtime, mtime))
            return SimpleNamespace(success=True, output="", error="", duration=0.0, timed_out=False)

        engine = self.fs.recompute_engine
        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", side_effect=run):
            self.assertEqual(self.read_through("/derived.bin"), output)
        return cache_path

    def _row(self, **changes):
        self.fs.state_manager.set_file_metadata(dataclasses.replace(FileMetadata(
            virtual_path="/derived.bin", size=0, checksum=None, last_access=1.0,
            last_modified=0.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=True, recompute_cmd="make", encrypted=False, encryption_key_id=None,
        ), **changes))

    def test_recompute_heals_and_queues_sync_on_subsequent_cached_open(self):
        self._row()
        state = self.fs.state_manager
        queue = self.fs.sync_manager
        before = state.get_file_metadata("/derived.bin")
        output = b"recomputed bytes"
        cache_path = self._recompute(output)
        first = state.get_file_metadata("/derived.bin")
        self.assertEqual(
            (first.sync_status, first.size, first.last_modified, first.dirty_generation),
            (SyncStatus.CLEAN, before.size, before.last_modified, before.dirty_generation),
        )
        self.assertEqual(queue.get_queue_size(), 0)
        # The size-0 row stays outside the eviction index until the
        # cached open heals it and a sync publishes the new bytes as CLEAN.
        self.assertEqual(list(state.iter_lru_paths(recomputable=True)), [])

        self.assertEqual(self.read_through("/derived.bin"), output)
        self.assertEqual(queue.get_queue_size(), 1)
        task = queue.task_queue.get_nowait()
        self.assertEqual((task.virtual_path, task.priority), ("/derived.bin", 100))
        queue.task_queue.task_done()

        st = cache_path.stat()
        row = self.fs.state_manager.get_file_metadata("/derived.bin")
        self.assertEqual((row.sync_status, row.size, row.last_modified),
                         (SyncStatus.DIRTY, st.st_size, st.st_mtime))
        self.assertEqual(row.dirty_generation, before.dirty_generation + 1)
        record = read_cache_metadata(cache_path)
        self.assertEqual((record.sync_status, record.size), (SyncStatus.DIRTY, st.st_size))
        self.assertEqual(list(self.fs.state_manager.iter_lru_paths(recomputable=True)), [])

        # Once the sync publishes CLEAN, the new size makes it a candidate.
        self.assertTrue(self.fs.state_manager.publish_sync_status(
            "/derived.bin", row.dirty_generation, SyncStatus.CLEAN, checksum="synced"))
        self.assertEqual(list(self.fs.state_manager.iter_lru_paths(recomputable=True)), ["/derived.bin"])
        self.assertFalse(self.fs.cache_manager.heal_stale_clean("/derived.bin", cache_path))

    def test_recompute_that_restores_the_recorded_stat_stays_clean(self):
        output = b"preserved output"
        self._row(size=len(output), last_modified=1_600_000_000.0, checksum="synced")
        before = self.fs.state_manager.get_file_metadata("/derived.bin")
        cache_path = self._recompute(output, mtime=1_600_000_000.0)
        row = self.fs.state_manager.get_file_metadata("/derived.bin")
        self.assertEqual((row.sync_status, row.dirty_generation, row.size, row.checksum),
                         (SyncStatus.CLEAN, before.dirty_generation, len(output), "synced"))
        self.assertEqual(cache_path.stat().st_mtime, row.last_modified)
        self.assertEqual(self.read_through("/derived.bin"), output)
        self.assertEqual(self.fs.sync_manager.get_queue_size(), 0)
        self.assertEqual(list(self.fs.state_manager.iter_lru_paths(recomputable=True)), ["/derived.bin"])

    def test_recompute_leaves_a_dirty_row_alone(self):
        self._row(sync_status=SyncStatus.DIRTY, size=5, last_modified=2.0)
        before = self.fs.state_manager.get_file_metadata("/derived.bin")
        self._recompute(b"recomputed bytes")
        row = self.fs.state_manager.get_file_metadata("/derived.bin")
        self.assertEqual((row.size, row.last_modified, row.sync_status, row.dirty_generation),
                         (5, 2.0, SyncStatus.DIRTY, before.dirty_generation))
        self.assertEqual(self.fs.sync_manager.get_queue_size(), 1)


class TestEvictionAccessAfterRename(RevalidateTestBase):
    def _read_at(self, path, timestamp, contents):
        with patch("storage.fs.time.time", return_value=timestamp):
            self.assertEqual(self.read_through(path), contents)

    def _assert_rename_keeps_the_source_access(self, *, directory):
        source = "/a/child" if directory else "/a"
        destination = "/z/child" if directory else "/z"
        (self.member_dir / source[1:]).parent.mkdir(parents=True, exist_ok=True)
        self.rewrite_member(source[1:], b"hot")
        self.rewrite_member("cold", b"cold")
        if not directory:
            self.rewrite_member("z", b"replaced")
        state = self.fs.state_manager
        self._read_at(source, 10.0, b"hot")
        self._read_at("/cold", 20.0, b"cold")
        state.flush_access_times()
        previous = state.get_file_metadata(source).last_access
        with patch.object(state, "ACCESS_FLUSH_INTERVAL_SECONDS", float("inf")):
            self._read_at(source, 30.0, b"hot")
            if not directory:
                self._read_at("/z", 40.0, b"replaced")
            self.assertEqual(state.get_file_metadata(source).last_access, previous)
            source_access = state._pending_access_updates[source]
            self.fs.rename("/a", "/z")

        with patch("storage.fs.time.time", return_value=50.0):
            self.assertTrue(self.fs.cache_manager.evict_lru_files(1))
        self.assertEqual(state.get_file_metadata(destination).last_access, source_access)
        self.assertEqual((self.cache_dir / destination[1:]).read_bytes(), b"hot")
        self.assertFalse((self.cache_dir / "cold").exists())

    def test_completed_read_follows_file_rename_over_a_recent_destination(self):
        self._assert_rename_keeps_the_source_access(directory=False)

    def test_completed_read_follows_directory_rename(self):
        self._assert_rename_keeps_the_source_access(directory=True)

    def test_read_completing_at_the_local_move_marks_the_repointed_path(self):
        self.rewrite_member("a", b"hot")
        state = self.fs.state_manager
        fh = self.fs.open("/a", os.O_RDONLY)
        try:
            state.flush_access_times()
            previous = state.get_file_metadata("/a").last_access

            local_move = threading.Event()
            read_blocked_or_done = threading.Event()
            real_lock = state._access_lock
            real_rename = Path.rename

            class ObservedAccessLock:
                def __enter__(self):
                    if not real_lock.acquire(blocking=False):
                        read_blocked_or_done.set()
                        real_lock.acquire()

                def __exit__(self, *exc):
                    real_lock.release()

            def read_at_move():
                try:
                    if not local_move.wait(timeout=5):
                        raise AssertionError("rename did not reach the local move")
                    return self.fs.read("/a", 3, 0, fh)
                finally:
                    read_blocked_or_done.set()

            def cache_rename(path, target):
                if path == self.cache_dir / "a":
                    local_move.set()
                    self.assertTrue(read_blocked_or_done.wait(timeout=5),
                                    "read neither reached the access lock nor finished")
                return real_rename(path, target)

            with patch.object(state, "_access_lock", ObservedAccessLock()), \
                    patch.object(Path, "rename", cache_rename), \
                    patch.object(state, "ACCESS_FLUSH_INTERVAL_SECONDS", float("inf")), \
                    ThreadPoolExecutor(max_workers=1) as executor:
                read = executor.submit(read_at_move)
                self.fs.rename("/a", "/z")
                self.assertEqual(read.result(timeout=5), b"hot")
                self.assertNotIn("/a", state._pending_access_updates)
                self.assertGreater(state._pending_access_updates["/z"], previous)

            state.flush_access_times()
            self.assertGreater(state.get_file_metadata("/z").last_access, previous)
        finally:
            self.fs.release("/z", fh)

    def test_refused_rename_keeps_accesses_at_each_original_name(self):
        for name in ("a/child", "z/other"):
            (self.member_dir / name).parent.mkdir()
            self.rewrite_member(name, b"member bytes")
        state = self.fs.state_manager
        with patch.object(state, "ACCESS_FLUSH_INTERVAL_SECONDS", float("inf")):
            self._read_at("/a/child", 30.0, b"member bytes")
            self._read_at("/z/other", 40.0, b"member bytes")
            source_access = state._pending_access_updates["/a/child"]
            target_access = state._pending_access_updates["/z/other"]
            with self.assertRaises(FuseOSError) as raised:
                self.fs.rename("/a", "/z")
        self.assertEqual(raised.exception.errno, errno.ENOTEMPTY)

        state.flush_access_times()
        self.assertEqual(state.get_file_metadata("/a/child").last_access, source_access)
        self.assertEqual(state.get_file_metadata("/z/other").last_access, target_access)
        self.assertIsNone(state.get_file_metadata("/z/child"))


class TestEvictionAccessRace(RevalidateTestBase):
    def _assert_eviction_rechecks_recent_read(self, *, flush):
        hot, cold = "/hot.txt", "/cold.txt"
        self.rewrite_member(hot[1:], b"hot")
        self.rewrite_member(cold[1:], b"cold")
        with patch("storage.fs.time.time", return_value=10.0):
            fh = self.fs.open(hot, os.O_RDONLY)
        state = self.fs.state_manager
        cache = self.fs.cache_manager
        real_guard = cache.path_guard

        def read_and_release_before_guard(path):
            if path == hot:
                self.assertEqual(state.get_file_metadata(hot).last_access, 10.0)
                with patch("storage.fs.time.time", return_value=40.0):
                    self.assertEqual(self.fs.read(hot, 3, 0, fh), b"hot")
                self.fs.release(hot, fh)
                if flush:
                    state._flush_access_updates(force=True)
                self.assertEqual(state.get_file_metadata(hot).last_access, 40.0 if flush else 10.0)
            return real_guard(path)

        try:
            with patch("storage.fs.time.time", return_value=20.0):
                self.assertEqual(self.read_through(cold), b"cold")
            # A one-row page selects hot first. Its demand read and release
            # happen after that selection, before the real path guard.
            with patch.object(state, "WRITE_BATCH_SIZE", 1), \
                    patch.object(state, "ACCESS_FLUSH_INTERVAL_SECONDS", float("inf")), \
                    patch.object(cache, "path_guard", side_effect=read_and_release_before_guard), \
                    patch("storage.fs.time.time", return_value=30.0):
                self.assertTrue(cache.evict_lru_files(1))
        finally:
            self.fs.release(hot, fh)

        self.assertTrue((self.cache_dir / hot[1:]).is_file(), "evicted the newly accessed file")
        self.assertFalse((self.cache_dir / cold[1:]).exists())

    def test_eviction_rechecks_pending_access_after_selection(self):
        self._assert_eviction_rechecks_recent_read(flush=False)

    def test_eviction_rechecks_flushed_access_after_selection(self):
        self._assert_eviction_rechecks_recent_read(flush=True)

    def _evict_when_an_access_moves_past_the_page_bound(self, *, keep_touching):
        pinned, hot = "/pinned.txt", "/hot.txt"
        for path, content in ((pinned, b"pinned"), (hot, b"hot")):
            self.rewrite_member(path[1:], content)
        cache = self.fs.cache_manager
        state = self.fs.state_manager
        real_guard = cache.path_guard
        pinned_visits = 0

        def read_during_first_page(path):
            nonlocal pinned_visits
            if path == pinned:
                pinned_visits += 1
                self.assertLessEqual(pinned_visits, 2, "eviction retried more than once")
                if pinned_visits == 1 or keep_touching:
                    fh = hot_fh if pinned_visits == 1 else self.fs.open(hot, os.O_RDONLY)
                    clock.return_value += 10.0
                    try:
                        self.assertEqual(self.fs.read(hot, 3, 0, fh), b"hot")
                    finally:
                        self.fs.release(hot, fh)
                    state._flush_access_updates(force=True)
                    self.assertEqual(state.get_file_metadata(hot).last_access, clock.return_value)
            return real_guard(path)

        with patch("storage.fs.time.time", return_value=10.0) as clock:
            pinned_fh = self.fs.open(pinned, os.O_RDONLY)
            try:
                clock.return_value = 20.0
                hot_fh = self.fs.open(hot, os.O_RDONLY)
                try:
                    # Only the pinned row fits on page one. The read advances
                    # hot's committed timestamp before its page can be fetched.
                    clock.return_value = 30.0
                    with patch.object(state, "WRITE_BATCH_SIZE", 1), \
                            patch.object(cache, "path_guard", side_effect=read_during_first_page):
                        self.assertEqual(cache.evict_lru_files(cache.block_size), not keep_touching)
                finally:
                    self.fs.release(hot, hot_fh)
            finally:
                self.fs.release(pinned, pinned_fh)

        self.assertEqual((self.cache_dir / hot[1:]).exists(), keep_touching)
        self.assertEqual(pinned_visits, 2)

    def test_later_page_access_refresh_reaches_the_only_reclaimable_copy(self):
        self._evict_when_an_access_moves_past_the_page_bound(keep_touching=False)

    def test_later_page_access_causes_at_most_one_retry(self):
        self._evict_when_an_access_moves_past_the_page_bound(keep_touching=True)

    def test_pinned_tier_without_newer_rows_is_walked_once(self):
        pinned = "/pinned.txt"
        self.rewrite_member(pinned[1:], b"pinned")
        fh = self.fs.open(pinned, os.O_RDONLY)
        cache = self.fs.cache_manager
        try:
            with patch.object(cache, "path_guard", wraps=cache.path_guard) as guard:
                self.assertFalse(cache.evict_lru_files(1))
            guard.assert_called_once_with(pinned)
        finally:
            self.fs.release(pinned, fh)


class TestMountStartupClearsEvictionHints(unittest.TestCase):
    """A mark left by a crashed mount does not survive into the next one."""

    def test_storage_fs_startup_clears_marks_left_in_the_index(self):
        from storage.state import StateManager

        temp_dir = Path(tempfile.mkdtemp())
        try:
            cache_dir = temp_dir / "cache"
            cache_dir.mkdir()
            member_dir = temp_dir / "member"
            member_dir.mkdir()
            db = temp_dir / "state.db"
            cached = cache_dir / "populated.bin"
            cached.write_bytes(b"bytes")
            (member_dir / "populated.bin").write_bytes(b"bytes")
            st = cached.stat()
            previous = StateManager(str(db))
            previous.set_file_metadata(FileMetadata(
                virtual_path="/populated.bin", size=st.st_size, checksum="c", last_access=1.0,
                last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
                recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
            ))
            previous.add_file_location(FileLocation("/populated.bin", "member", "c", 1.0, False))
            # The crash: the mark committed, the second stat never ran.
            previous.mark_cache_absent(["/populated.bin"])
            previous.close()

            fs = StorageFS(
                cache_root=cache_dir, state_db=db,
                backends={"member": LocalBackend("member", str(member_dir))},
                cache_size=10 * 1024 * 1024, start_sync=False,
            )
            try:
                self.assertEqual(list(fs.state_manager.iter_lru_paths()), ["/populated.bin"])
                fs.cache_manager.max_size_bytes = fs.cache_manager.block_size
                self.assertTrue(fs.cache_manager.ensure_space(1))
                self.assertFalse(cached.exists())
            finally:
                fs.sync_manager.stop()
                fs.state_manager.close()
        finally:
            shutil.rmtree(temp_dir)


class TestRefreshRound5(RevalidateTestBase):
    """#208 round 5: the stale mark's coverage, a refreshed inode's own
    record, read denials, the copied descriptor's evidence, the refresh's
    pin, errnos and failures by exception."""

    growing_copy = TestLiveRead.growing_copy
    partials = TestLiveRead.partials
    stale_copy = TestLiveRead.stale_copy

    def tearDown(self):
        self.fs._close_stale_witnesses()
        super().tearDown()

    def stale_mark(self, name="live.log"):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        try:
            os.getxattr(self.cache_dir / name, STALE_LAST_GOOD_XATTR)
        except OSError:
            return False
        return True

    def assert_errno(self, code, fn, *args):
        with self.assertRaises(OSError) as raised:
            fn(*args)
        self.assertEqual(raised.exception.errno, code)

    def assert_witness_closed(self, witness):
        try:
            st = os.fstat(witness.fd)
        except OSError as exc:
            self.assertEqual(exc.errno, errno.EBADF)
        else:
            self.assertNotEqual((st.st_dev, st.st_ino), witness.key)

    def changed_v1(self):
        """v1 cached and checked, the member at v2, the check past the age."""
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.rewrite_member("live.log", b"version 2!", mtime=1_100_000_000)
        self.age_checks()

    def test_discovery_preserves_unindexed_member_errors(self):
        for code in (errno.EACCES, errno.EIO):
            with self.subTest(code=code), patch.object(self.member, "exists", return_value=False), \
                    patch.object(self.member, "exists_or_raise", side_effect=OSError(code, "probe")):
                with self.assertRaises(OSError) as raised:
                    self.fs.open("/unindexed", os.O_RDONLY)
                self.assertEqual(raised.exception.errno, code)

    def test_real_confirmation_denial_cannot_serve_last_good(self):
        self.changed_v1()
        new_stat = self.member.stat("/live.log")
        with patch.object(self.member, "stat", side_effect=[
                new_stat, PermissionError(errno.EACCES, "confirmation denied")]):
            self.assert_errno(errno.EACCES, self.fs.open, "/live.log", os.O_RDONLY)
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.partials(), [])

    def test_confirmation_denial_survives_an_invalidation_error(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        self.changed_v1()
        new_stat = self.member.stat("/live.log")
        with patch.object(self.member, "stat", side_effect=[
                new_stat, PermissionError(errno.EACCES, "confirmation denied")]), \
                patch.object(self.fs, "_invalidate_file_cache",
                             side_effect=OSError(errno.EIO, "invalidation failed")):
            self.assert_errno(errno.EACCES, self.fs.open, "/live.log", os.O_RDONLY)
        cached = self.cache_dir / "live.log"
        self.assertEqual(cached.read_bytes(), b"version 1")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.member.set_available(False)
        self.assert_errno(errno.EACCES, self.read_through, "/live.log")
        self.assertEqual(self.partials(), [])

    def test_local_staging_permission_error_preserves_last_good(self):
        self.changed_v1()
        cached = self.cache_dir / "live.log"
        inode = cached.stat().st_ino
        denied = PermissionError(errno.EPERM, "local staging attributes")
        with patch("storage.cache.copy_member_attributes", side_effect=denied):
            self.assertEqual(self.read_through("/live.log"), b"version 1")
            self.age_checks()
            self.assert_errno(errno.EPERM, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual(cached.stat().st_ino, inode)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertEqual(self.partials(), [])

    def test_write_only_failed_refresh_keeps_the_observed_read_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.changed_v1()
        copy = self.member.copy_to_local

        def grow_and_revoke(virtual_path, staging):
            copy(virtual_path, staging)
            self.rewrite_member("live.log", b"version 3 is larger", mtime=1_200_000_000).chmod(0o200)

        with patch.object(self.member, "copy_to_local", side_effect=grow_and_revoke), \
                patch.object(self.fs, "_invalidate_file_cache",
                             side_effect=OSError(errno.EIO, "invalidation failed")):
            with self.assertRaises(OSError) as raised:
                self.fs.open(path, os.O_WRONLY)

            self.assert_errno(errno.EACCES, self.read_through, path)
            self.member.set_available(False)
            self.assert_errno(errno.EACCES, self.read_through, path)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        cached = self.cache_dir / "live.log"
        self.assertEqual(cached.read_bytes(), b"version 1")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(self.partials(), [])

    def test_cold_read_denial_wins_without_capacity(self):
        self.rewrite_member("f.txt", b"secret", mtime=1_000_000_000).chmod(0o200)
        with patch.object(self.fs.cache_manager, "ensure_space", return_value=False) as space, \
                self.count_fetches() as copies:
            self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_RDONLY)
            space.assert_not_called()
            self.assert_errno(errno.ENOSPC, self.fs.open, "/f.txt", os.O_WRONLY)
            space.assert_called()
        copies.assert_not_called()
        self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_cold_write_only_unbounded_copy_keeps_eagain(self):
        path = "/f.txt"
        self.rewrite_member("f.txt", b"secret", mtime=1_000_000_000).chmod(0o200)
        with patch.object(self.member, "supports_bounded_copy", False), self.count_fetches() as copy:
            self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_WRONLY)
        copy.assert_not_called()
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.partials(), [])

    def test_source_open_permission_error_cannot_serve_last_good(self):
        self.changed_v1()
        real_open = os.open
        source = self.member_dir / "live.log"

        def open_source(path, *args, **kwargs):
            if Path(path) == source:
                raise PermissionError(errno.EACCES, "source open denied")
            return real_open(path, *args, **kwargs)

        with patch("storage.backends.local.os.open", side_effect=open_source):
            self.assert_errno(errno.EACCES, self.read_through, "/live.log")
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.partials(), [])

    def test_descriptor_denial_survives_metadata_copy_error(self):
        from storage.backends import local

        self.changed_v1()
        source = self.member_dir / "live.log"
        real_stream = local.copy_bounded_stream

        def revoke_after_read(read, write, bound):
            real_stream(read, write, bound)
            source.chmod(0o200)

        with patch.object(local, "copy_bounded_stream", side_effect=revoke_after_read), \
                patch.object(local, "_listxattr", side_effect=OSError(errno.EIO, "attrs")), \
                patch.object(self.fs.sync_manager, "queue_sync") as sync:
            self.assert_errno(errno.EACCES, self.read_through, "/live.log")
        sync.assert_not_called()
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.partials(), [])

    def test_descriptor_denial_survives_confirm_cancellation(self):
        from storage.backends import local
        from storage.backends.ssh_pool import BulkCapacityCancelled
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.changed_v1()
        source = self.member_dir / "live.log"
        new_stat = self.member.stat(path)
        real_stream = local.copy_bounded_stream

        def revoke_after_read(read, write, bound):
            real_stream(read, write, bound)
            source.chmod(0o200)

        with patch.object(local, "copy_bounded_stream", side_effect=revoke_after_read), \
                patch.object(self.member, "stat", side_effect=[
                    new_stat, BulkCapacityCancelled("confirmation cancelled")]), \
                patch.object(self.fs, "_invalidate_file_cache",
                             side_effect=OSError(errno.EIO, "invalidation failed")):
            self.assert_errno(errno.EINTR, self.fs.open, path, os.O_RDONLY)

        self.member.set_available(False)
        self.assert_errno(errno.EACCES, self.read_through, path)
        cached = self.cache_dir / "live.log"
        self.assertEqual(cached.read_bytes(), b"version 1")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(self.partials(), [])

    def test_readable_source_metadata_copy_error_keeps_eio(self):
        from storage.backends import local

        self.changed_v1()
        with patch.object(local, "_listxattr", side_effect=OSError(errno.EIO, "attrs")):
            self.assert_errno(errno.EIO, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertEqual(self.partials(), [])

    def test_aged_stat_denial_is_not_an_outage(self):
        self.changed_v1()
        with patch.object(self.member, "stat", side_effect=PermissionError(errno.EACCES, "denied")):
            with self.assertRaises(OSError) as raised:
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        self.assertFalse((self.cache_dir / "live.log").exists())

    def test_read_mode_denial_wins_without_refresh_capacity(self):
        self.changed_v1()
        (self.member_dir / "live.log").chmod(0o200)
        with patch.object(self.fs.cache_manager, "ensure_space", return_value=False) as reserve:
            self.assert_errno(errno.EACCES, self.fs.open, "/live.log", os.O_RDONLY)
        reserve.assert_not_called()
        self.assertFalse((self.cache_dir / "live.log").exists())

    def test_larger_confirmation_denial_precedes_retry_space(self):
        path = "/live.log"
        self.changed_v1()
        cache = self.fs.cache_manager
        cache.max_size_bytes = cache.get_total_cache_size() + cache.block_size
        copy = self.member.copy_to_local

        def grow_and_revoke(virtual_path, staging):
            copy(virtual_path, staging)
            self.rewrite_member("live.log", b"x" * (cache.block_size + 1),
                                mtime=1_200_000_000).chmod(0o200)

        with patch.object(self.member, "copy_to_local", side_effect=grow_and_revoke) as copies, \
                patch.object(cache, "ensure_space", wraps=cache.ensure_space) as reserve, \
                patch.object(self.fs, "_record_fetched") as publish, \
                patch.object(self.member, "copy_from_local") as upload, \
                patch.object(self.fs.sync_manager, "queue_sync") as queue:
            self.assert_errno(errno.EACCES, self.read_through, path)
        copies.assert_called_once()
        reserve.assert_called_once_with(cache.block_size)
        publish.assert_not_called()
        upload.assert_not_called()
        queue.assert_not_called()
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.partials(), [])
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def test_readable_larger_confirmation_preserves_retry_enospc(self):
        path = "/live.log"
        self.changed_v1()
        cache = self.fs.cache_manager
        cache.max_size_bytes = cache.get_total_cache_size() + cache.block_size
        with self.growing_copy(extra=b"+" * cache.block_size) as copies, patch.object(
                cache, "ensure_space", wraps=cache.ensure_space) as reserve:
            self.assert_errno(errno.ENOSPC, self.fs.open, path, os.O_RDWR)
            # Put the member back at a version whose initial reservation fits,
            # so the reader also reaches and fails the growth admission.
            self.rewrite_member("live.log", b"version 2!", mtime=1_300_000_000)
            self.age_checks()
            self.assertEqual(self.read_through(path), b"version 1")
        self.assertEqual(copies.call_count, 2)
        self.assertEqual(
            [args for args, _ in reserve.call_args_list], [(cache.block_size,)] * 4)
        self.assertTrue(self.stale_mark())
        self.assertEqual(self.partials(), [])
        self.assertEqual(self.fs.cache_manager._whole_file_temps, {})

    def assert_failed_refresh_revoked_writes(self):
        path = "/live.log"
        self.member.set_available(False)
        self.assertEqual(self.read_through(path), b"version 1")
        self.assert_errno(errno.EACCES, self.fs.open, path, os.O_WRONLY | os.O_TRUNC)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 1")
        self.assertEqual(self.partials(), [])

    def test_refresh_growth_denial_survives_retry_enospc(self):
        self.changed_v1()
        cache = self.fs.cache_manager
        cache.max_size_bytes = cache.get_total_cache_size() + cache.block_size
        copy = self.member.copy_to_local

        def grow_and_revoke(path, staging):
            copy(path, staging)
            self.rewrite_member("live.log", b"+" * (cache.block_size + 1),
                                mtime=1_200_000_000).chmod(0o444)

        with patch.object(self.member, "copy_to_local", side_effect=grow_and_revoke) as copies:
            self.assert_errno(errno.ENOSPC, self.fs.open, "/live.log", os.O_RDWR)
        copies.assert_called_once()
        self.assert_failed_refresh_revoked_writes()

    def test_refresh_confirmation_denial_survives_retry_io_error(self):
        self.changed_v1()
        copy = self.member.copy_to_local
        source = self.member_dir / "live.log"

        def revoke_then_fail(path, staging):
            if copies.call_count == 2:
                source.chmod(0o644)  # a later grant cannot override the denial on a failed fill
                raise OSError(errno.EIO, "retry transfer failed")
            copy(path, staging)
            source.chmod(0o444)

        with patch.object(self.member, "copy_to_local", side_effect=revoke_then_fail) as copies:
            self.assert_errno(errno.EIO, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual(copies.call_count, 2)
        self.assert_failed_refresh_revoked_writes()

    def test_refresh_descriptor_denial_survives_cancelled_transfer(self):
        from storage.backends.ssh_pool import BulkCapacityCancelled

        self.changed_v1()
        copy = self.member.copy_to_local
        source = self.member_dir / "live.log"

        def revoke_and_cancel(path, staging):
            source.chmod(0o444)
            copy(path, staging)
            source.chmod(0o644)  # only the copied descriptor observed the denial
            raise BulkCapacityCancelled("cancelled during transfer")

        with patch.object(self.member, "copy_to_local", side_effect=revoke_and_cancel):
            self.assert_errno(errno.EINTR, self.fs.open, "/live.log", os.O_RDONLY)
        self.assert_failed_refresh_revoked_writes()

    def test_aged_same_version_write_denial_survives_the_read_that_observed_it(self):
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        src.chmod(0o644)
        self.assertEqual(self.read_through("/f.txt"), b"original")
        src.chmod(0o444)
        self.age_checks()
        with self.count_fetches() as copies:
            self.assertEqual(self.read_through("/f.txt"), b"original")
            for flags in (os.O_WRONLY, os.O_RDWR):
                self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", flags)
        copies.assert_not_called()
        self.fs.chmod("/f.txt", 0o644)
        self.age_checks()
        self.fs.release("/f.txt", self.fs.open("/f.txt", os.O_RDWR))

    def test_unpersisted_write_denial_preserves_reads_and_blocks_mutation(self):
        path = "/f.txt"
        source = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "f.txt"
        source.chmod(0o444)
        self.age_checks()
        setxattr = os.setxattr

        def refuse_attributes(target, name, *args, **kwargs):
            if name == MEMBER_ATTRS_XATTR and xattr_targets(target, cached):
                raise OSError(errno.EIO, "cannot persist narrowed source mode")
            return setxattr(target, name, *args, **kwargs)

        with patch.object(os, "setxattr", side_effect=refuse_attributes):
            self.assertEqual(self.read_through(path), b"original")
            self.assert_errno(errno.EACCES, self.fs.open, path, os.O_RDWR)
            self.age_checks()
            self.assertEqual(self.read_through(path), b"original")
            self.member.set_available(False)
            self.assertEqual(self.read_through(path), b"original")
            for flags in (os.O_RDWR, os.O_WRONLY, os.O_WRONLY | os.O_TRUNC):
                self.assert_errno(errno.EACCES, self.fs.open, path, flags)
            self.assert_errno(errno.EACCES, self.fs.truncate, path, 0)
        self.assertEqual(cached.read_bytes(), b"original")
        self.assert_errno(errno.EACCES, self.fs.open, path, os.O_WRONLY)
        self.assertEqual(self.fs._stale_witnesses, {})
        self.fs.chmod(path, 0o644)
        self.fs.release(path, self.fs.open(path, os.O_RDWR))

    def test_unreadable_imported_mode_refuses_cached_admission(self):
        path = "/f.txt"
        source = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        source.chmod(0o644)
        self.assertEqual(self.read_through(path), b"original")
        source.chmod(0o444)
        self.age_checks()
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "f.txt"
        getxattr = os.getxattr
        record = getxattr(cached, MEMBER_ATTRS_XATTR)
        self.assertEqual(stat.S_IMODE(json.loads(record)["attrs"]["st_mode"]), 0o444)
        self.restart()
        self.member.set_available(False)

        def unreadable(target, name, *args, **kwargs):
            if name == MEMBER_ATTRS_XATTR and xattr_targets(target, cached):
                raise OSError(errno.EIO, "cannot examine the persisted member mode")
            return getxattr(target, name, *args, **kwargs)

        with patch.object(os, "getxattr", side_effect=unreadable):
            for flags in (os.O_RDONLY, os.O_RDWR, os.O_RDWR | os.O_TRUNC):
                with self.subTest(flags=flags):
                    self.assert_errno(errno.EIO, self.read_through, path, flags)
            with self.subTest(operation="truncate"):
                self.assert_errno(errno.EIO, self.fs.truncate, path, 0)
        self.assertEqual(cached.read_bytes(), b"original")
        self.assertEqual(getxattr(cached, MEMBER_ATTRS_XATTR), record)
        self.assertEqual(self.read_through(path), b"original")
        self.assert_errno(errno.EACCES, self.fs.open, path, os.O_RDWR)

    def test_ns_only_baseline_refetches_an_older_same_size_version_after_restart(self):
        real_stat = self.member.stat

        def ns_only(path):
            st = real_stat(path)
            return SimpleNamespace(st_size=st.st_size, st_mtime_ns=st.st_mtime_ns,
                                   st_mode=st.st_mode)

        self.rewrite_member("f.txt", b"original", mtime=1_700_000_000)
        with patch.object(self.member, "stat", side_effect=ns_only):
            self.assertEqual(self.read_through("/f.txt"), b"original")
            self.restart()
            self.rewrite_member("f.txt", b"newbytes", mtime=1_600_000_000)
            with self.count_fetches() as copies:
                fh = self.fs.open("/f.txt", os.O_RDWR)
                try:
                    self.assertEqual(self.fs.read("/f.txt", 32, 0, fh), b"newbytes")
                finally:
                    self.fs.release("/f.txt", fh)
            self.assertEqual(copies.call_count, 1)

    def test_colliding_float_mtimes_do_not_clear_the_known_stale_mark(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        src = self.rewrite_member("f.txt", b"original")
        initial = 1_700_000_000_000_000_000
        os.utime(src, ns=(initial, initial))
        self.assertEqual(self.read_through("/f.txt"), b"original")
        cached = self.cache_dir / "f.txt"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, b"1")
        self.restart()
        src.write_bytes(b"newbytes")
        os.utime(src, ns=(initial + 1, initial + 1))
        self.assertEqual(src.stat().st_mtime, cached.stat().st_mtime)
        self.assertNotEqual(src.stat().st_mtime_ns, cached.stat().st_mtime_ns)
        with patch.object(self.fs.cache_manager, "ensure_space", return_value=False):
            self.assert_errno(errno.ENOSPC, self.fs.open, "/f.txt", os.O_RDWR)
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), b"1")
        self.assertEqual(self.read_through("/f.txt"), b"original")

    def test_stable_descriptor_cannot_confirm_the_name_after_a_replacement(self):
        from storage.backends import local
        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        replacement = self.rewrite_member("replacement", b"newbytes", mtime=1_100_000_000)
        real_stream = local.copy_bounded_stream

        def replace_after_open(read, write, bound):
            os.replace(replacement, src)
            real_stream(read, write, bound)
            self.assertEqual(bound.source_stats[0].st_ino, os.fstat(read.__self__.fileno()).st_ino)
            self.assertNotEqual(bound.source_stats[0].st_ino, src.stat().st_ino)

        with patch.object(self.member, "stat", return_value=SimpleNamespace(st_size=8)), \
                patch.object(local, "copy_bounded_stream", side_effect=replace_after_open):
            self.assert_errno(errno.EAGAIN, self.fs.open, "/f.txt", os.O_RDONLY)
        self.assertEqual(src.read_bytes(), b"newbytes")
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/f.txt"))

    def test_bounded_fill_reads_xattrs_from_its_open_source_during_a_swap(self):
        from storage.backends import local

        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        replacement = self.rewrite_member("replacement", b"newbytes", mtime=1_000_000_000)
        aside = src.with_name("aside")
        os.setxattr(src, "user.tag", b"original attrs")
        os.setxattr(replacement, "user.tag", b"replacement attrs")
        real_list, real_stat = local._listxattr, self.member.stat
        swapped = False

        def list_during_swap(entry):
            nonlocal swapped
            if entry == src or isinstance(entry, int):
                os.rename(src, aside)
                os.replace(replacement, src)
                swapped = True
                self.assertIsInstance(entry, int)
                self.assertEqual(os.getxattr(entry, "user.tag"), b"original attrs")
                self.assertEqual(os.getxattr(src, "user.tag"), b"replacement attrs")
            return real_list(entry)

        def restore_before_confirmation(path):
            if swapped and aside.exists():
                os.replace(aside, src)
            return real_stat(path)

        with patch.object(local, "_listxattr", side_effect=list_during_swap), \
                patch.object(self.member, "stat", side_effect=restore_before_confirmation):
            # Renaming changed ctime even though the original pathname
            # identity and mtime were restored before confirmation.
            self.assert_errno(errno.EAGAIN, self.read_through, "/f.txt")
        self.assertTrue(swapped)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(os.getxattr(self.cache_dir / "f.txt", "user.tag"), b"original attrs")

    def test_path_identity_can_disprove_matching_size_and_mtime(self):
        from storage.backends import local

        src = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        replacement = self.rewrite_member("replacement", b"newbytes", mtime=1_000_000_000)
        real_stream = local.copy_bounded_stream

        def replace_after_open(read, write, bound):
            os.replace(replacement, src)
            real_stream(read, write, bound)

        with patch.object(local, "copy_bounded_stream", side_effect=replace_after_open):
            self.assert_errno(errno.EAGAIN, self.fs.open, "/f.txt", os.O_RDONLY)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.read_through("/f.txt"), b"newbytes")

    def test_the_copy_is_marked_before_the_refresh_stages(self):
        # A daemon restarting offline mid-refresh finds the copy marked: no
        # writer is admitted on bytes known to be old.
        self.changed_v1()
        copy, seen = self.member.copy_to_local, {}

        def crash_point(path, temp):
            seen["marked"] = self.stale_mark()
            copy(path, temp)
            restarted = self._make_fs()
            try:
                self.member.set_available(False)
                with self.assertRaises(FuseOSError) as raised:
                    restarted.open("/live.log", os.O_RDWR)
                seen["errno"] = raised.exception.errno
                seen["read"] = restarted.read(
                    "/live.log", 64, 0, fh := restarted.open("/live.log", os.O_RDONLY))
                restarted.release("/live.log", fh)
            finally:
                self.member.set_available(True)
                restarted.sync_manager.stop()
                restarted.state_manager.close()

        with patch.object(self.member, "copy_to_local", side_effect=crash_point):
            self.read_through("/live.log")
        self.assertEqual(seen, {"marked": True, "errno": errno.EAGAIN, "read": b"version 1"})
        # The restart swept the in-flight copy, so that refresh failed and the
        # copy stays marked (a transfer's own ENOENT is not the member's
        # absence). The next refresh's verified copy is a new inode, never
        # marked.
        self.assertTrue(self.stale_mark())
        self.age_checks()
        self.assertEqual(self.read_through("/live.log"), b"version 2!")
        self.assertFalse(self.stale_mark())

    def test_a_mark_that_cannot_be_written_takes_the_invalidation(self):
        import storage.fs as fs_module
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        self.changed_v1()
        real = os.setxattr

        def refuse(path, name, *a, **kw):
            if name == STALE_LAST_GOOD_XATTR:
                raise OSError(errno.ENOSPC, "no xattr space")
            return real(path, name, *a, **kw)

        with patch.object(fs_module.os, "setxattr", side_effect=refuse), self.growing_copy():
            # The unmarked copy is dropped. The unstable refetch has no
            # last-good copy to fall back to.
            self.assert_errno(errno.EAGAIN, self.fs.open, "/live.log", os.O_RDONLY)
            self.assert_errno(errno.EAGAIN, self.fs.open, "/live.log", os.O_RDWR)
        self.assertFalse((self.cache_dir / "live.log").exists())

    def test_an_unreadable_stale_mark_refuses_cached_admission(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        self.stale_copy()
        getxattr = os.getxattr

        def read(path, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR:
                raise OSError(errno.EIO, "xattr could not be read")
            return getxattr(path, name, *args, **kwargs)

        with patch.object(os, "getxattr", side_effect=read):
            self.assert_errno(errno.EIO, self.fs.open, "/live.log", os.O_RDWR)
            self.assert_errno(errno.EIO, self.read_through, "/live.log")
        self.assertEqual(self.read_through("/live.log"), b"version 1")

    def test_unreadable_persisted_denial_is_unknown_after_restart(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        source = self.rewrite_member("live.log", b"last good")
        self.assertEqual(self.read_through(path), b"last good")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.restart()
        getxattr = os.getxattr

        def unreadable(target, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR and xattr_targets(target, cached):
                raise OSError(errno.EIO, "cannot examine access marker")
            return getxattr(target, name, *args, **kwargs)

        self.member.set_available(False)
        with patch.object(os, "getxattr", side_effect=unreadable):
            self.assert_errno(errno.EIO, self.read_through, path)
        self.assert_errno(errno.EACCES, self.read_through, path)
        self.member.set_available(True)
        for source_present in (True, False):
            with self.subTest(source_present=source_present):
                if not source_present:
                    source.unlink()
                self.age_checks()
                with patch.object(os, "getxattr", side_effect=unreadable):
                    self.assert_errno(errno.EIO, self.read_through, path)
                self.assertEqual(getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(cached.read_bytes(), b"last good")

    def test_older_same_size_evidence_does_not_clear_a_mark_without_a_baseline(self):
        cached = self.stale_copy()
        with self.fs._member_checks_lock:
            check = self.fs._member_checks["/live.log"]
            self.fs._member_checks["/live.log"] = dataclasses.replace(check, members={})
        self.rewrite_member("live.log", b"older!!!!", mtime=900_000_000)
        for _ in range(2):
            self.age_checks()
            self.assert_errno(errno.EAGAIN, self.fs.open, "/live.log", os.O_RDWR)
            self.assertTrue(self.stale_mark())
        self.assertEqual(cached.read_bytes(), b"version 1")

    def test_size_only_can_confirm_a_never_versioned_copy(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR
        self.rewrite_member("live.log", b"version 1")
        size_and_mode = SimpleNamespace(st_size=9, st_mode=stat.S_IFREG | 0o644)
        with self.without_descriptor_evidence(), patch.object(
                self.member, "stat", return_value=size_and_mode):
            self.assertEqual(self.read_through("/live.log"), b"version 1")
            os.setxattr(self.cache_dir / "live.log", STALE_LAST_GOOD_XATTR, b"1")
            self.age_checks()
            self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))
        self.assertFalse(self.stale_mark())

    def test_touch_of_a_marked_copy_is_refused_and_records_nothing(self):
        cached = self.stale_copy()
        before = cached.stat().st_mtime
        self.assert_errno(errno.EAGAIN, self.fs.utimens, "/live.log", (5.0, 5.0))
        self.assertEqual(cached.stat().st_mtime, before)
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                         SyncStatus.CLEAN)
        # Read-only stays served.
        self.assertEqual(self.read_through("/live.log"), b"version 1")

    def test_a_link_of_a_marked_copy_is_refused(self):
        # The mount has no hard links at all (fusepy's default, EROFS); a
        # marked copy is no exception, and nothing is recorded.
        self.stale_copy()
        self.assert_errno(errno.EROFS, self.fs.link, "/other.log", "/live.log")
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                         SyncStatus.CLEAN)
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/other.log"))

    def test_the_mark_clears_when_the_member_is_back_at_the_copys_version(self):
        self.stale_copy()
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.age_checks()
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertFalse(self.stale_mark())
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))

    def test_the_mark_clears_when_the_member_no_longer_has_the_file(self):
        self.stale_copy()
        (self.member_dir / "live.log").unlink()
        self.age_checks()
        self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertFalse(self.stale_mark())
        self.fs.release("/live.log", self.fs.open("/live.log", os.O_RDWR))

    def test_a_refresh_that_finds_the_file_gone_clears_the_mark(self):
        # Gone between the check and the fill: the copy is the one left.
        self.stale_copy()
        self.age_checks()
        with patch.object(self.member, "exists_or_raise", return_value=False):
            fh = self.fs.open("/live.log", os.O_RDWR)
            self.fs.release("/live.log", fh)
        self.assertFalse(self.stale_mark())

    def test_a_refresh_that_finds_the_file_gone_keeps_a_read_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"last good")
        self.assertEqual(self.read_through(path), b"last good")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        with patch.object(self.member, "exists_or_raise", return_value=False):
            self.age_checks()
            self.assert_errno(errno.EACCES, self.read_through, path)
            self.age_checks()
            self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_WRONLY)
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(cached.read_bytes(), b"last good")

    def refreshed_with_checksums(self):
        from storage.models import FileLocation
        self.changed_v1()
        row = self.fs.state_manager.get_file_metadata("/live.log")
        row.checksum = "hash-of-v1"
        self.fs.state_manager.set_file_metadata(row)
        for name in ("member", "cache"):
            self.fs.state_manager.add_file_location(FileLocation(
                virtual_path="/live.log", backend_name=name, checksum="hash-of-v1",
                last_synced=time.time(), is_cached=name == "cache"))
        self.fs.cache_manager.sync_cache_metadata(
            "/live.log", self.fs.state_manager.get_file_metadata("/live.log"),
            cache_path=self.cache_dir / "live.log")
        return self.cache_inode("live.log")

    def test_an_in_place_refresh_carries_no_old_checksum(self):
        inode = self.refreshed_with_checksums()
        self.assertEqual(self.read_through("/live.log"), b"version 2!")
        self.assertNotEqual(self.cache_inode("live.log"), inode)
        row = self.fs.state_manager.get_file_metadata("/live.log")
        self.assertIsNone(row.checksum)
        self.assertEqual((row.size, row.sync_status), (10, SyncStatus.CLEAN))
        for loc in self.fs.state_manager.get_file_locations("/live.log"):
            self.assertNotEqual(loc.checksum, "hash-of-v1", loc.backend_name)
        record = read_cache_metadata(self.cache_dir / "live.log")
        self.assertIsNone(record.checksum)

    def seed_same_stat_replacement_with_a_member_digest(self):
        from storage.checksums import ChecksumRecord

        path = "/live.log"
        self.rewrite_member("live.log", b"version 1", mtime=1_000_000_000)
        self.assertEqual(self.read_through(path), b"version 1")
        state = self.fs.state_manager
        self.assertIsNone(state.get_file_metadata(path).checksum)
        state.put_member_checksum(path, "member", ChecksumRecord(
            checksum="old-member-hash", timestamp=time.time(),
            basis=(9, 1_000_000_000, None)))
        self.rewrite_member("live.log", b"version 2", mtime=1_000_000_000)
        self.fs._recheck[path] = {"member"}
        self.age_checks()

    def test_equal_stat_replacement_cannot_leave_old_digest_before_row_update(self):
        self.seed_same_stat_replacement_with_a_member_digest()
        with patch.object(self.fs, "_record_fetched", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.open("/live.log", os.O_RDONLY)
        self.restart()
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 2")
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/live.log", "member"))

    def test_equal_stat_replacement_cannot_leave_old_digest_after_row_update(self):
        self.seed_same_stat_replacement_with_a_member_digest()
        record = self.fs.state_manager.record_cached_stat

        def crash_after_row(*args, **kwargs):
            self.assertTrue(record(*args, **kwargs))
            raise KeyboardInterrupt

        with patch.object(self.fs.state_manager, "record_cached_stat", side_effect=crash_after_row):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.open("/live.log", os.O_RDONLY)
        self.restart()
        self.assertEqual(self.fs.sweep_stale_cache_metadata(), 0)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 2")
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/live.log", "member"))

    def test_refresh_does_not_replace_bytes_when_old_digest_cannot_be_removed(self):
        import sqlite3

        self.seed_same_stat_replacement_with_a_member_digest()
        with patch.object(self.fs.state_manager, "delete_member_checksums",
                          side_effect=sqlite3.OperationalError("database is locked")):
            self.assertEqual(self.read_through("/live.log"), b"version 1")
            self.age_checks()
            self.assert_errno(errno.EIO, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 1")
        self.assertTrue(self.stale_mark())

    def test_a_crash_after_the_replace_heals_clean(self):
        self.refreshed_with_checksums()

        class Crash(BaseException):  # a crash, not a failure the open handles
            pass

        uploads = patch.object(self.member, "copy_from_local",
                               side_effect=AssertionError("upload of a refreshed copy"))
        with patch.object(self.fs, "_record_fetched", side_effect=Crash):
            with self.assertRaises(Crash):
                self.fs.open("/live.log", os.O_RDONLY)
        # Named, the row still describing v1.
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 2!")
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").size, 9)
        self.restart()
        with uploads:
            self.assertEqual(self.fs.sweep_stale_cache_metadata(), 0)
            row = self.fs.state_manager.get_file_metadata("/live.log")
            self.assertEqual((row.size, row.sync_status, row.checksum),
                             (10, SyncStatus.CLEAN, None))
            self.assertTrue(all(not loc.checksum for loc in
                                self.fs.state_manager.get_file_locations("/live.log")))
            self.assertEqual(self.read_through("/live.log"), b"version 2!")
            self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                             SyncStatus.CLEAN)

    def test_failed_invalidation_repair_cannot_admit_a_stale_writer(self):
        import sqlite3

        path = "/live.log"
        self.crash_after_installing_refresh()
        self.rewrite_member("live.log", b"version 3 is newest", mtime=1_200_000_000)
        cached = self.cache_dir / "live.log"
        state = self.fs.state_manager
        record = state.record_cached_stat
        calls = []

        def fail_once(*args, **kwargs):
            calls.append(args[0])
            if len(calls) == 1:
                raise sqlite3.OperationalError("row repair failed once")
            return record(*args, **kwargs)

        with patch.object(state, "record_cached_stat", side_effect=fail_once), \
                patch.object(self.fs.sync_manager, "queue_sync") as sync:
            self.assert_errno(errno.EIO, self.fs.open, path, os.O_RDWR)
            self.assertEqual(calls, [path])
            self.assertEqual(cached.read_bytes(), b"version 2!")
            self.assertEqual(state.get_file_metadata(path).size, 9)
            self.assertNotIn(path, self.fs._member_checks)
            sync.assert_not_called()

            # A reader can still recover the inode offline. Completing that
            # repair does not make it a safe write baseline for v3.
            self.member.set_available(False)
            try:
                self.assertEqual(self.read_through(path), b"version 2!")
                self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_RDWR)
            finally:
                self.member.set_available(True)

            fh = self.fs.open(path, os.O_RDWR)
            try:
                self.assertEqual(self.fs.read(path, 64, 0, fh), b"version 3 is newest")
            finally:
                self.fs.release(path, fh)

    def test_unpersisted_stale_mark_still_refuses_offline_writes(self):
        import sqlite3

        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        path = "/live.log"
        self.crash_after_installing_refresh()
        self.rewrite_member("live.log", b"version 3 is newest", mtime=1_200_000_000)
        cached = self.cache_dir / "live.log"
        setxattr = os.setxattr

        def fail_stale_mark(target, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR and xattr_targets(target, cached):
                raise OSError(errno.ENOSPC, "cannot persist stale mark")
            return setxattr(target, name, *args, **kwargs)

        with patch.object(self.fs.state_manager, "record_cached_stat",
                          side_effect=sqlite3.OperationalError("row repair failed once")) as repair, \
                patch.object(os, "setxattr", side_effect=fail_stale_mark):
            self.assert_errno(errno.EIO, self.fs.open, path, os.O_RDWR)
        repair.assert_called_once()
        with self.assertRaises(OSError) as absent:
            os.getxattr(cached, STALE_LAST_GOOD_XATTR)
        self.assertEqual(absent.exception.errno, errno.ENODATA)

        self.member.set_available(False)
        try:
            self.assertEqual(self.read_through(path), b"version 2!")
            for flags in (os.O_WRONLY, os.O_RDWR):
                self.assert_errno(errno.EAGAIN, self.fs.open, path, flags)
            self.assert_errno(errno.EAGAIN, self.fs.truncate, path, 1)
            self.assert_errno(errno.EAGAIN, self.fs.utimens, path, (10, 10))
            self.assertEqual(cached.read_bytes(), b"version 2!")
        finally:
            self.member.set_available(True)

        fh = self.fs.open(path, os.O_RDWR)
        try:
            self.assertEqual(self.fs.read(path, 64, 0, fh), b"version 3 is newest")
        finally:
            self.fs.release(path, fh)
        self.assertFalse(self.fs._is_stale_last_good(cached))

    def test_read_denial_survives_repair_failure_and_offline_reopen(self):
        import sqlite3

        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        path = "/live.log"
        self.crash_after_installing_refresh()
        (self.member_dir / "live.log").chmod(0o200)
        cached = self.cache_dir / "live.log"
        with patch.object(self.fs.state_manager, "record_cached_stat",
                          side_effect=sqlite3.OperationalError("row repair failed once")) as repair:
            self.assert_errno(errno.EACCES, self.fs.open, path, os.O_RDONLY)
        repair.assert_called_once()
        self.restart()

        self.member.set_available(False)
        try:
            for flags in (os.O_RDONLY, os.O_RDWR):
                self.assert_errno(errno.EACCES, self.fs.open, path, flags)
            self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_WRONLY)
            self.assert_errno(errno.EAGAIN, self.fs.truncate, path, 1)
            self.assertEqual(cached.read_bytes(), b"version 2!")
            self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), b"read-denied")
        finally:
            self.member.set_available(True)

        # The source's new accessible version must be fetched to lift the
        # retained inode's admission restriction.
        (self.member_dir / "live.log").chmod(0o644)
        self.rewrite_member("live.log", b"version 3 is newest", mtime=1_200_000_000)
        self.assertEqual(self.read_through(path), b"version 3 is newest")
        self.assertFalse(self.fs._is_stale_last_good(cached))

    def unwritable_access_marker(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        setxattr = os.setxattr

        def refuse_marker(target, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR:
                raise OSError(errno.ENOSPC, "cannot persist access marker")
            return setxattr(target, name, *args, **kwargs)

        return patch.object(os, "setxattr", side_effect=refuse_marker)

    def test_read_denial_persistence_writes_the_witnessed_inode(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        real_setxattr = os.setxattr
        for retry in (False, True):
            with self.subTest(retry=retry):
                cached = self.cache_dir / f"denied-{retry}"
                alias = self.cache_dir / f"alias-{retry}"
                replacement = self.cache_dir / f"replacement-{retry}"
                cached.write_bytes(b"original")
                os.link(cached, alias)
                replacement.write_bytes(b"new bytes")

                def publish_before_write(target, key, value, *args, **kwargs):
                    if key == STALE_LAST_GOOD_XATTR:
                        os.replace(replacement, cached)
                    return real_setxattr(target, key, value, *args, **kwargs)

                if retry:
                    with self.fs._reserve_stale_witness(cached, cached.stat()) as witness, \
                            self.unwritable_access_marker():
                        self.assertFalse(self.fs._mark_last_good_stale(cached, witness, read_denied=True))
                    with patch.object(os, "setxattr", side_effect=publish_before_write):
                        self.assertEqual(self.fs._last_good_mark(cached), STALE_READ_DENIED)
                else:
                    with self.fs._reserve_stale_witness(cached, cached.stat()) as witness, \
                            patch.object(os, "setxattr", side_effect=publish_before_write):
                        self.assertTrue(self.fs._mark_last_good_stale(cached, witness, read_denied=True))

                self.assertEqual(cached.read_bytes(), b"new bytes")
                self.assertNotIn(STALE_LAST_GOOD_XATTR, os.listxattr(cached))
                self.assertEqual(alias.read_bytes(), b"original")
                self.assertEqual(os.getxattr(alias, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)

    def test_open_checks_the_replacement_descriptor(self):
        from storage.cache_metadata import (
            STALE_LAST_GOOD_XATTR, STALE_READ_DENIED, copy_member_attributes,
        )

        cases = (
            ("read-mark", os.O_RDONLY, STALE_READ_DENIED, 0o644, errno.EACCES),
            ("write-mark", os.O_WRONLY, b"1", 0o644, errno.EAGAIN),
            ("read-mode", os.O_RDONLY, None, 0o200, errno.EACCES),
            ("write-mode", os.O_WRONLY, None, 0o444, errno.EACCES),
            ("allowed", os.O_RDONLY, None, 0o644, None),
        )
        for name, flags, mark, mode, error in cases:
            with self.subTest(name=name):
                path = "/" + name
                self.rewrite_member(name, b"old")
                self.assertEqual(self.read_through(path), b"old")
                cached = self.cache_dir / name
                replacement = self.cache_dir / (name + "-replacement")
                replacement.write_bytes(b"new")
                fd = os.open(replacement, os.O_RDWR)
                try:
                    copy_member_attributes(fd, SimpleNamespace(st_mode=stat.S_IFREG | mode))
                finally:
                    os.close(fd)
                if mark is not None:
                    os.setxattr(replacement, STALE_LAST_GOOD_XATTR, mark)

                real_open = os.open
                opened = []

                def replace_before_open(target, open_flags, *args, **kwargs):
                    if os.fsdecode(target) == str(cached) and open_flags == flags:
                        os.replace(replacement, cached)
                        fd = real_open(target, open_flags, *args, **kwargs)
                        opened.append(fd)
                        return fd
                    return real_open(target, open_flags, *args, **kwargs)

                def read_or_close():
                    handle = self.fs.open(path, flags)
                    try:
                        if flags == os.O_RDONLY:
                            return self.fs.read(path, 3, 0, handle)
                    finally:
                        self.fs.release(path, handle)

                with patch.object(os, "open", side_effect=replace_before_open):
                    if error is None:
                        self.assertEqual(read_or_close(), b"new")
                    else:
                        self.assert_errno(error, read_or_close)
                self.assertEqual(len(opened), 1)
                self.assert_errno(errno.EBADF, os.fstat, opened[0])

    def test_aged_open_with_no_marker_needs_no_metadata_descriptor(self):
        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        self.age_checks()
        with patch.object(self.fs, "_verified_cache_metadata",
                          side_effect=OSError(errno.EMFILE, "no extra metadata descriptor")) as metadata:
            self.assertEqual(self.read_through(path), b"original")
        metadata.assert_not_called()

    @unittest.skipIf(os.geteuid() == 0, "root can read the backing inode's user xattrs")
    def test_chmod_that_makes_access_marker_unreadable_fails_closed(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, b"1")
        self.fs.chmod(path, 0o200)
        self.age_checks()
        fd = os.open(cached, os.O_WRONLY)
        try:
            self.assert_errno(errno.EACCES, os.getxattr, fd, STALE_LAST_GOOD_XATTR)
        finally:
            os.close(fd)
        self.assert_errno(errno.EACCES, self.fs.open, path, os.O_WRONLY)
        self.assert_errno(errno.EACCES, os.getxattr, cached, STALE_LAST_GOOD_XATTR)
        # The prefix fence also requires readable xattrs. Restore the mode
        # directly on this synthetic backing file to test marker recovery.
        cached.chmod(0o644)
        self.age_checks()
        self.assertEqual(self.read_through(path), b"original")
        self.assert_errno(errno.ENODATA, os.getxattr, cached, STALE_LAST_GOOD_XATTR)

    def test_nonzero_path_truncate_checks_replacement_permissions(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, copy_member_attributes

        cases = (
            ("denied-mode", 0o444, None, errno.EACCES, b"new"),
            ("stale", 0o644, b"1", errno.EAGAIN, b"new"),
            ("allowed", 0o644, None, None, b"n"),
        )
        for name, mode, mark, error, expected in cases:
            with self.subTest(name=name):
                path = "/" + name
                self.rewrite_member(name, b"old")
                self.assertEqual(self.read_through(path), b"old")
                cached = self.cache_dir / name
                replacement = self.cache_dir / (name + "-replacement")
                replacement.write_bytes(b"new")
                fd = os.open(replacement, os.O_RDWR)
                try:
                    copy_member_attributes(fd, SimpleNamespace(st_mode=stat.S_IFREG | mode))
                finally:
                    os.close(fd)
                if mark is not None:
                    os.setxattr(replacement, STALE_LAST_GOOD_XATTR, mark)

                size_change = self.fs.cache_manager.cache_size_change

                def publish_before_truncate(cache_path):
                    # A completed stream publishes under the index guard,
                    # after the pathname checks but before truncate takes it.
                    os.replace(replacement, cached)
                    return size_change(cache_path)

                with patch.object(self.fs.cache_manager, "cache_size_change",
                                  side_effect=publish_before_truncate):
                    if error is None:
                        self.fs.truncate(path, 1)
                    else:
                        self.assert_errno(error, self.fs.truncate, path, 1)
                self.assertEqual(cached.read_bytes(), expected)

    def test_read_denial_invalidation_keeps_a_replacement(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"old")
        self.assertEqual(self.read_through(path), b"old")
        cached = self.cache_dir / "live.log"
        alias = self.cache_dir / "alias"
        replacement = self.cache_dir / "replacement"
        os.link(cached, alias)
        old = cached.stat()
        replacement.write_bytes(b"new")
        os.utime(replacement, ns=(old.st_atime_ns, old.st_mtime_ns))

        invalidate = self.fs._invalidate_file_cache

        def replace_before_invalidation(*args, **kwargs):
            os.replace(replacement, cached)
            return invalidate(*args, **kwargs)

        with self.fs._reserve_stale_witness(cached, old) as witness, \
                patch.object(self.fs, "_invalidate_file_cache", side_effect=replace_before_invalidation):
            self.fs._invalidate_read_denied(self.fs._resolve_path(path), witness)

        self.assertEqual(cached.read_bytes(), b"new")
        self.assertEqual(os.getxattr(alias, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertNotIn(STALE_LAST_GOOD_XATTR, os.listxattr(cached))

    def test_write_denial_persistence_writes_the_witnessed_inode(self):
        from storage.cache_metadata import imported_mode_denies_write

        cached = self.cache_dir / "write-denied"
        alias = self.cache_dir / "write-alias"
        replacement = self.cache_dir / "write-replacement"
        cached.write_bytes(b"original")
        cached.chmod(0o644)
        os.link(cached, alias)
        replacement.write_bytes(b"new bytes")
        real_setxattr = os.setxattr

        def publish_before_write(target, key, value, *args, **kwargs):
            if key == MEMBER_ATTRS_XATTR:
                os.replace(replacement, cached)
            return real_setxattr(target, key, value, *args, **kwargs)

        with self.fs._reserve_stale_witness(cached, cached.stat()) as witness, \
                patch.object(os, "setxattr", side_effect=publish_before_write), \
                self.fs._member_checks_lock:
            self.fs._persist_member_write_denial(cached, witness)

        self.assertEqual(cached.read_bytes(), b"new bytes")
        self.assertNotIn(MEMBER_ATTRS_XATTR, os.listxattr(cached))
        self.assertEqual(alias.read_bytes(), b"original")
        self.assertTrue(imported_mode_denies_write(alias, alias.stat()))

    def test_clearing_stale_mark_never_clears_replacement_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        alias = self.cache_dir / "clear-alias"
        replacement = self.cache_dir / "clear-replacement"
        os.link(cached, alias)
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, b"1")
        replacement.write_bytes(b"new bytes")
        os.setxattr(replacement, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.age_checks()
        real_removexattr = os.removexattr

        def publish_before_clear(target, key, *args, **kwargs):
            if key == STALE_LAST_GOOD_XATTR:
                os.replace(replacement, cached)
            return real_removexattr(target, key, *args, **kwargs)

        with patch.object(os, "removexattr", side_effect=publish_before_clear):
            self.assert_errno(errno.EACCES, self.read_through, path)
        self.assertEqual(cached.read_bytes(), b"new bytes")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertNotIn(STALE_LAST_GOOD_XATTR, os.listxattr(alias))

    def deny_read_with_unwritable_marker(self, path):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        self.age_checks()
        with self.unwritable_access_marker(), patch.object(
                self.member, "stat", side_effect=PermissionError(errno.EACCES, "revoked")):
            with self.assertRaises(PermissionError) as denied:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(denied.exception.errno, errno.EACCES)
        cached = self.cache_dir / path.lstrip("/")
        with self.assertRaises(OSError) as absent:
            os.getxattr(cached, STALE_LAST_GOOD_XATTR)
        self.assertEqual(absent.exception.errno, errno.ENODATA)

    def test_unpersisted_denial_survives_a_held_writer_changing_size(self):
        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        fh = self.fs.open(path, os.O_WRONLY)
        try:
            self.deny_read_with_unwritable_marker(path)
            with self.unwritable_access_marker():
                self.assert_errno(errno.EACCES, self.read_through, path)
            self.assertEqual(self.fs.write(path, b" plus local edit", 8, fh), 16)
            self.assertEqual(self.fs.state_manager.get_file_metadata(path).sync_status,
                             SyncStatus.DIRTY)
        finally:
            self.fs.release(path, fh)

        self.member.set_available(False)
        self.assert_errno(errno.EACCES, self.read_through, path)
        self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_WRONLY)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"original plus local edit")

    def test_unpersisted_denial_survives_a_failed_rename_after_local_move(self):
        path, moved = "/live.log", "/moved.log"
        source = self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        inode = self.cache_inode("live.log")
        fh = self.fs.open(path, os.O_WRONLY)
        try:
            self.deny_read_with_unwritable_marker(path)
        finally:
            self.fs.release(path, fh)

        with patch.object(self.fs.namespace, "_propagate_dir_operation",
                          side_effect=OSError(errno.EIO, "member propagation failed")) as propagate:
            self.assert_errno(errno.EIO, self.fs.rename, path, moved)
        propagate.assert_called_once()
        self.assertTrue(source.exists())
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.cache_inode("moved.log"), inode)

        self.member.set_available(False)
        self.assert_errno(errno.EACCES, self.read_through, moved)
        self.assert_errno(errno.EAGAIN, self.fs.open, moved, os.O_WRONLY)
        self.assertEqual((self.cache_dir / "moved.log").read_bytes(), b"original")

    def test_volatile_denial_protects_alias_until_last_link_is_unlinked(self):
        path = "/live.log"
        cached = self.cache_dir / "live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        aliases = ("/alias.log", "/live.log.member")
        for alias in aliases:
            os.link(cached, self.cache_dir / alias.lstrip("/"))
        fh = self.fs.open(path, os.O_WRONLY)
        try:
            self.deny_read_with_unwritable_marker(path)
        finally:
            self.fs.release(path, fh)
        witness, = self.fs._stale_witnesses.values()
        self.assertEqual(os.fstat(witness.fd).st_nlink, 3)

        self.rewrite_member("live.log", b"verified replacement")
        with self.unwritable_access_marker():
            self.assertEqual(self.read_through(path), b"verified replacement")
        self.assertEqual(os.fstat(witness.fd).st_nlink, 2)

        self.member.set_available(False)
        with self.unwritable_access_marker(), patch.object(self.member, "delete_file"):
            for alias in aliases:
                aliased = self.cache_dir / alias.lstrip("/")
                self.assertNotEqual(cached.stat().st_ino, aliased.stat().st_ino)
                self.assert_errno(errno.EACCES, self.read_through, alias)
                self.assert_errno(errno.EAGAIN, self.fs.open, alias, os.O_WRONLY)
                self.assert_errno(errno.EAGAIN, self.fs.utimens, alias, (10, 10))
                self.assertEqual(aliased.read_bytes(), b"original")
                self.fs.unlink(alias)
        self.assertEqual(self.fs._stale_witnesses, {})
        self.assert_witness_closed(witness)

    def test_witness_budget_stops_new_probes_without_losing_offline_dirty_or_denial(self):
        denied, due, dirty = "/denied.log", "/due.log", "/dirty.log"
        self.rewrite_member("denied.log", b"restricted")
        self.rewrite_member("due.log", b"warm")
        self.assertEqual(self.read_through(denied), b"restricted")
        self.assertEqual(self.read_through(due), b"warm")
        fh = self.fs.create(dirty, 0o644)
        self.assertEqual(self.fs.write(dirty, b"local edit", 0, fh), 10)
        self.fs.release(dirty, fh)

        with patch.object(self.fs, "_STALE_WITNESS_LIMIT", 1):
            fh = self.fs.open(denied, os.O_WRONLY)
            try:
                self.deny_read_with_unwritable_marker(denied)
            finally:
                self.fs.release(denied, fh)
            witness, = self.fs._stale_witnesses.values()

            with self.count_stats() as stats:
                self.assert_errno(errno.EAGAIN, self.read_through, due)
            stats.assert_not_called()

            self.rewrite_member("cold.log", b"cold")
            self.assertEqual(self.read_through("/cold.log"), b"cold")
            self.member.set_available(False)
            self.assertEqual(self.read_through(dirty), b"local edit")
            self.assertEqual(self.fs.state_manager.get_file_metadata(dirty).sync_status,
                             SyncStatus.DIRTY)
            with self.unwritable_access_marker():
                self.assert_errno(errno.EACCES, self.read_through, denied)
            self.assertEqual(len(self.fs._stale_witnesses), 1)

            # The denied inode becomes durable when its marker can be written.
            self.assert_errno(errno.EACCES, self.read_through, denied)
            self.assertEqual(self.fs._stale_witnesses, {})
            self.assert_witness_closed(witness)
            self.member.set_available(True)
            self.assertEqual(self.read_through(due), b"warm")
            self.assertEqual(self.fs._stale_witnesses, {})

    def test_witness_emfile_does_not_probe_or_mutate_the_cached_inode(self):
        path = "/live.log"
        self.rewrite_member("live.log", b"cached")
        self.assertEqual(self.read_through(path), b"cached")
        self.age_checks()
        real_open = os.open

        def no_witness(target, flags, *args, **kwargs):
            if flags & os.O_PATH:
                raise OSError(errno.EMFILE, "descriptor table exhausted")
            return real_open(target, flags, *args, **kwargs)

        with patch.object(os, "open", side_effect=no_witness), self.count_stats() as stats:
            self.assert_errno(errno.EMFILE, self.read_through, path)
        stats.assert_not_called()
        self.assertEqual(self.fs._stale_witnesses, {})
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"cached")
        self.assertEqual(self.read_through(path), b"cached")

    def test_an_already_durable_denial_does_not_keep_a_witness(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"cached")
        self.assertEqual(self.read_through(path), b"cached")
        fh = self.fs.open(path, os.O_WRONLY)
        cached = self.cache_dir / "live.log"
        try:
            os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
            self.age_checks()
            with self.unwritable_access_marker(), patch.object(
                    self.member, "stat", side_effect=PermissionError(errno.EACCES, "revoked")):
                self.assert_errno(errno.EACCES, self.read_through, path)
            self.assertEqual(self.fs._stale_witnesses, {})
            self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        finally:
            self.fs.release(path, fh)

    def test_a_durable_denial_keeps_its_errno_when_no_witness_fits(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"cached")
        self.assertEqual(self.read_through(path), b"cached")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.age_checks()
        real_open = os.open

        def no_witness(target, flags, *args, **kwargs):
            if flags & os.O_PATH:
                raise OSError(errno.EMFILE, "descriptor table exhausted")
            return real_open(target, flags, *args, **kwargs)

        with self.count_stats() as stats:
            with patch.object(self.fs, "_STALE_WITNESS_LIMIT", 0):
                self.assert_errno(errno.EACCES, self.read_through, path)
            with patch.object(os, "open", side_effect=no_witness):
                self.assert_errno(errno.EACCES, self.read_through, path)
        stats.assert_not_called()
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)

    def test_discard_clears_a_volatile_mark_without_removing_an_absent_xattr(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        path = "/live.log"
        self.rewrite_member("live.log", b"cached")
        self.assertEqual(self.read_through(path), b"cached")
        fh = self.fs.open(path, os.O_WRONLY)
        try:
            self.deny_read_with_unwritable_marker(path)
        finally:
            self.fs.release(path, fh)
        self.member.set_available(False)
        remove = os.removexattr

        def broken_remove(target, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR:
                raise OSError(errno.EIO, "cannot remove cache marker")
            return remove(target, name, *args, **kwargs)

        with self.unwritable_access_marker(), patch.object(os, "removexattr", side_effect=broken_remove):
            self.fs.release(path, self.fs.open(path, os.O_WRONLY | os.O_TRUNC))
            self.assertEqual(self.read_through(path), b"")
        self.assertEqual(self.fs._stale_witnesses, {})

    def test_discard_retries_durable_marker_cleanup_without_losing_new_bytes(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.member.set_available(False)
        remove = os.removexattr

        def broken_remove(target, name, *args, **kwargs):
            if name == STALE_LAST_GOOD_XATTR:
                raise OSError(errno.EIO, "cannot remove discarded marker")
            return remove(target, name, *args, **kwargs)

        with patch.object(os, "removexattr", side_effect=broken_remove):
            fh = self.fs.open(path, os.O_WRONLY | os.O_TRUNC)
            try:
                self.assertEqual(self.fs.write(path, b"new bytes", 0, fh), 9)
            finally:
                self.fs.release(path, fh)
            self.assertEqual(cached.read_bytes(), b"new bytes")
            self.assert_errno(errno.EIO, self.read_through, path)

        self.assertEqual(self.read_through(path), b"new bytes")
        self.assertEqual(self.fs._stale_witnesses, {})

    def test_discard_reservation_failure_and_truncate_error_keep_marked_bytes(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.member.set_available(False)
        baseline_mtime = cached.stat().st_mtime_ns
        real_open = os.open

        def refuse_open(flag, error):
            def fault(target, flags, *args, **kwargs):
                if flags & flag:
                    raise OSError(error, "discard open failed")
                return real_open(target, flags, *args, **kwargs)
            return patch.object(os, "open", side_effect=fault)

        with patch.object(self.fs, "_STALE_WITNESS_LIMIT", 0):
            self.assert_errno(errno.EAGAIN, self.fs.truncate, path, 0)
            self.assert_errno(errno.EAGAIN, self.fs.open, path, os.O_WRONLY | os.O_TRUNC)
            self.assert_errno(errno.EAGAIN, self.fs.create, path, 0o600)
        with refuse_open(os.O_PATH, errno.EMFILE):
            self.assert_errno(errno.EMFILE, self.fs.open, path, os.O_WRONLY | os.O_TRUNC)
        with patch.object(os, "ftruncate", side_effect=OSError(errno.EIO, "discard failed")):
            self.assert_errno(errno.EIO, self.fs.open, path, os.O_WRONLY | os.O_TRUNC)

        self.assertEqual(self.fs._stale_witnesses, {})
        self.assertEqual(cached.read_bytes(), b"original")
        self.assertEqual(cached.stat().st_mtime_ns, baseline_mtime)
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(self.fs.sweep_stale_cache_metadata(), 0)
        self.assertEqual(self.fs.state_manager.get_file_metadata(path).sync_status, SyncStatus.CLEAN)

    def test_discard_identity_is_known_before_original_bytes_are_truncated(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        inode = cached.stat().st_ino
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.member.set_available(False)
        original_fstat = os.fstat

        def fail_after_truncate(fd):
            st = original_fstat(fd)
            if st.st_ino == inode and st.st_size == 0:
                raise OSError(errno.EIO, "discard identity lookup failed")
            return st

        with patch.object(os, "fstat", side_effect=fail_after_truncate):
            fh = self.fs.open(path, os.O_WRONLY | os.O_TRUNC)
        try:
            self.assertEqual(self.fs.write(path, b"new bytes", 0, fh), 9)
        finally:
            self.fs.release(path, fh)
        self.assertEqual(self.read_through(path), b"new bytes")
        self.assertEqual(self.fs._stale_witnesses, {})

    def test_read_only_discard_still_returns_a_read_only_handle(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, b"1")
        self.member.set_available(False)
        fh = self.fs.open(path, os.O_RDONLY | os.O_TRUNC)
        try:
            self.assertEqual(self.fs.read(path, 9, 0, fh), b"")
            self.assert_errno(errno.EBADF, self.fs.write, path, b"bad", 0, fh)
        finally:
            self.fs.release(path, fh)
        self.assertEqual(cached.read_bytes(), b"")
        self.assertEqual(self.fs._stale_witnesses, {})

    def test_pending_discard_does_not_authorize_a_reopen_after_remount(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.member.set_available(False)
        with patch.object(os, "removexattr", side_effect=OSError(errno.EIO, "marker removal failed")):
            fh = self.fs.open(path, os.O_WRONLY | os.O_TRUNC)
            try:
                self.assertEqual(self.fs.write(path, b"new bytes", 0, fh), 9)
            finally:
                self.fs.release(path, fh)
        self.assertEqual(len(self.fs._stale_witnesses), 1)
        self.restart()
        self.member.set_available(False)
        self.assertEqual(self.fs._stale_witnesses, {})
        self.assert_errno(errno.EACCES, self.read_through, path)
        self.assertEqual(cached.read_bytes(), b"new bytes")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)

    def test_pending_discard_cannot_clear_replacement_or_a_new_read_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        for replace in (False, True):
            with self.subTest(replace=replace):
                name = f"{replace}.log"
                path = f"/{name}"
                self.member.set_available(True)
                self.rewrite_member(name, b"original")
                self.assertEqual(self.read_through(path), b"original")
                cached = self.cache_dir / name
                os.setxattr(cached, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
                self.member.set_available(False)
                with patch.object(os, "removexattr",
                                  side_effect=OSError(errno.EIO, "marker removal failed")):
                    self.fs.truncate(path, 0)

                local = cached.stat()
                witness = self.fs._stale_witnesses[(local.st_dev, local.st_ino)]
                if replace:
                    replacement = cached.with_suffix(".replacement")
                    replacement.write_bytes(b"replacement")
                    os.setxattr(replacement, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
                    real_open = os.open

                    def replace_before_cleanup(target, flags, *args, **kwargs):
                        if Path(target) == cached:
                            os.replace(replacement, cached)
                        return real_open(target, flags, *args, **kwargs)

                    with patch.object(os, "open", side_effect=replace_before_cleanup):
                        self.assert_errno(errno.EAGAIN, self.read_through, path)
                    self.assertEqual(cached.read_bytes(), b"replacement")
                    self.fs._reap_stale_inode(local)
                else:
                    self.fs._mark_last_good_stale(cached, witness, read_denied=True)
                    self.assertEqual(cached.read_bytes(), b"")

                self.assert_errno(errno.EACCES, self.read_through, path)
                self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
                self.assertEqual(self.fs._stale_witnesses, {})

    def test_discard_cannot_adopt_a_replacement_after_marker_lookup(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        path = "/live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")
        cached = self.cache_dir / "live.log"
        replacement = self.cache_dir / "replacement"
        replacement.write_bytes(b"replacement")
        for name in (cached, replacement):
            os.setxattr(name, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        self.member.set_available(False)
        read_stale_mark = self.fs._read_stale_mark

        def replace_after_lookup(target):
            mark = read_stale_mark(target)
            if mark == STALE_READ_DENIED and replacement.exists():
                os.replace(replacement, cached)
            return mark

        with patch.object(self.fs, "_read_stale_mark", side_effect=replace_after_lookup):
            self.assert_errno(errno.EAGAIN, self.fs.create, path, 0o600)

        self.assertEqual(cached.read_bytes(), b"replacement")
        self.assertEqual(os.getxattr(cached, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.assertEqual(self.fs._stale_witnesses, {})

    def test_witness_cleanup_after_eviction_and_unmount(self):
        path = "/live.log"
        cached = self.cache_dir / "live.log"
        self.rewrite_member("live.log", b"original")
        self.assertEqual(self.read_through(path), b"original")

        for evict in (True, False):
            with self.subTest(evict=evict):
                fh = self.fs.open(path, os.O_WRONLY)
                try:
                    self.deny_read_with_unwritable_marker(path)
                finally:
                    self.fs.release(path, fh)
                witness, = self.fs._stale_witnesses.values()
                if evict:
                    cache = self.fs.cache_manager
                    self.assertEqual(cache._evict_if_still_clean(path, cached), cache.block_size)
                    self.assertFalse(cached.exists())
                else:
                    self.fs.destroy("/")
                    self.assertEqual(cached.read_bytes(), b"original")
                self.assertEqual(self.fs._stale_witnesses, {})
                self.assert_witness_closed(witness)
                if evict:
                    self.assertEqual(self.read_through(path), b"original")

    def test_verified_publication_closes_the_last_link_witness(self):
        self.changed_v1()
        cached = self.cache_dir / "live.log"
        replace = os.replace
        record = self.fs._record_fetched
        displaced = []

        def observe_replacement(source, target, *args, **kwargs):
            if Path(target) == cached:
                witness, = self.fs._stale_witnesses.values()
                self.assertEqual(os.fstat(witness.fd).st_ino, cached.stat().st_ino)
                displaced.append(witness)
            return replace(source, target, *args, **kwargs)

        def record_install(*args, **kwargs):
            witness, = displaced
            self.assertEqual(self.fs._stale_witnesses, {})
            self.assert_witness_closed(witness)
            return record(*args, **kwargs)

        with patch.object(os, "replace", side_effect=observe_replacement), patch.object(
                self.fs, "_record_fetched", side_effect=record_install) as written:
            self.assertEqual(self.read_through("/live.log"), b"version 2!")
        written.assert_called_once()

    def test_unreadable_recovery_record_does_not_make_a_refresh_dirty(self):
        from storage.cache_metadata import XATTR_CACHE_METADATA_NAME

        self.crash_after_installing_refresh()
        cached = self.cache_dir / "live.log"
        state = self.fs.state_manager
        getxattr = os.getxattr

        def fail_recovery_read(path, name, *args, **kwargs):
            if name == XATTR_CACHE_METADATA_NAME and Path(path) == cached:
                raise OSError(errno.EIO, "cannot read recovery record")
            return getxattr(path, name, *args, **kwargs)

        with patch.object(os, "getxattr", side_effect=fail_recovery_read), \
                patch.object(self.fs.sync_manager, "queue_sync") as sync:
            self.assertFalse(self.fs.cache_manager.evict_lru_files(bytes_needed=10))
            self.assertEqual(self.fs.sweep_stale_cache_metadata(), 0)
            sync.assert_not_called()
            row = state.get_file_metadata("/live.log")
            self.assertEqual((row.size, row.sync_status, row.dirty_generation),
                             (9, SyncStatus.CLEAN, 0))
            self.assertEqual(cached.read_bytes(), b"version 2!")
        self.assertTrue(self.fs.cache_manager.evict_lru_files(bytes_needed=10))
        self.assertIsNone(state.get_file_metadata("/live.log").checksum)

    def test_eviction_heals_verified_replacement_before_the_sweep(self):
        self.refreshed_with_checksums()
        with patch.object(self.fs, "_record_fetched", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.open("/live.log", os.O_RDONLY)
        self.restart()
        cached = self.cache_dir / "live.log"
        self.assertEqual(cached.read_bytes(), b"version 2!")
        state = self.fs.state_manager
        self.assertEqual(state.get_file_metadata("/live.log").size, 9)
        unlink = Path.unlink

        def inspect_before_unlink(path, *args, **kwargs):
            if path == cached:
                repaired = state.get_file_metadata("/live.log")
                self.assertEqual((repaired.size, repaired.checksum), (10, None))
                self.assertTrue(all(not loc.checksum for loc in state.get_file_locations("/live.log")))
            return unlink(path, *args, **kwargs)

        with patch.object(self.fs.sync_manager, "queue_sync") as sync, \
                patch.object(Path, "unlink", inspect_before_unlink):
            self.assertTrue(self.fs.cache_manager.evict_lru_files(bytes_needed=10))
        sync.assert_not_called()
        self.assertFalse(cached.exists())
        row = state.get_file_metadata("/live.log")
        self.assertEqual((row.size, row.last_modified, row.sync_status, row.checksum),
                         (10, 1_100_000_000, SyncStatus.CLEAN, None))
        self.assertEqual(row.dirty_generation, 0)
        for location in state.get_file_locations("/live.log"):
            self.assertNotEqual(location.backend_name, "cache")
            self.assertFalse(location.checksum)

    def test_startup_scan_snapshot_can_predate_a_verified_refresh(self):
        self.refreshed_with_checksums()
        cached = self.cache_dir / "live.log"
        old_stat = cached.stat()
        self.assertEqual(self.read_through("/live.log"), b"version 2!")
        self.assertFalse(self.fs.cache_manager.heal_stale_clean(
            "/live.log", cached, stat_size=old_stat.st_size, stat_mtime=old_stat.st_mtime))
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                         SyncStatus.CLEAN)

    def test_a_crash_after_equal_stat_replacement_forgets_the_old_checksums(self):
        self.crash_after_installing_refresh(equal_stat=True)
        self.assertEqual(self.fs.sweep_stale_cache_metadata(), 0)
        row = self.fs.state_manager.get_file_metadata("/live.log")
        self.assertEqual((row.size, row.last_modified, row.sync_status, row.checksum),
                         (9, 1_000_000_000, SyncStatus.CLEAN, None))
        self.assertTrue(all(not loc.checksum for loc in
                            self.fs.state_manager.get_file_locations("/live.log")))
        self.assertEqual(self.read_through("/live.log"), b"version 2")

    def test_equal_stat_replacement_refills_without_old_checksum_after_eviction_crash(self):
        self.crash_after_installing_refresh(equal_stat=True)
        cached = self.cache_dir / "live.log"
        unlink = Path.unlink

        def crash_after_unlink(path, *args, **kwargs):
            unlink(path, *args, **kwargs)
            if path == cached:
                raise KeyboardInterrupt

        with patch.object(Path, "unlink", crash_after_unlink):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.cache_manager.evict_lru_files(bytes_needed=9)
        self.assertFalse(cached.exists())
        self.restart()
        self.assertEqual(self.read_through("/live.log"), b"version 2")
        row = self.fs.state_manager.get_file_metadata("/live.log")
        self.assertEqual((row.sync_status, row.checksum, row.dirty_generation),
                         (SyncStatus.CLEAN, None, 0))

    def test_eviction_keeps_a_verified_copy_when_its_row_repair_fails(self):
        import sqlite3

        self.crash_after_installing_refresh(equal_stat=True)
        cached = self.cache_dir / "live.log"
        state = self.fs.state_manager
        inode = cached.stat().st_ino
        with patch.object(state, "record_cached_stat",
                          side_effect=sqlite3.OperationalError("row write failed")) as repair:
            self.assertFalse(self.fs.cache_manager.evict_lru_files(bytes_needed=9))
        repair.assert_called_once()
        self.assertEqual(cached.stat().st_ino, inode)
        self.assertEqual(cached.read_bytes(), b"version 2")
        self.assertEqual(state.get_file_metadata("/live.log").checksum, "hash-of-v1")
        self.assertTrue(self.fs.cache_manager.evict_lru_files(bytes_needed=9))
        self.assertIsNone(state.get_file_metadata("/live.log").checksum)

    def crash_after_installing_refresh(self, *, equal_stat=False):
        old_inode = self.refreshed_with_checksums()
        if equal_stat:
            self.rewrite_member("live.log", b"version 2", mtime=1_000_000_000)
            self.fs._recheck["/live.log"] = {"member"}
        with patch.object(self.fs, "_record_fetched", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.open("/live.log", os.O_RDONLY)
        self.assertNotEqual(self.cache_inode("live.log"), old_inode)
        self.restart()
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").checksum, "hash-of-v1")

    def test_an_invalidation_after_a_lost_row_update_does_not_mark_dirty(self):
        # The same crash, then a change found before any sweep: the copy is
        # dropped as CLEAN, not kept as a lost write.
        self.refreshed_with_checksums()
        with patch.object(self.fs, "_record_fetched", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fs.open("/live.log", os.O_RDONLY)
        self.restart()
        self.fs._invalidate_file_cache("/live.log")
        self.assertFalse((self.cache_dir / "live.log").exists())
        self.assertEqual(self.fs.state_manager.get_file_metadata("/live.log").sync_status,
                         SyncStatus.CLEAN)

    def test_a_warm_refresh_after_read_revocation_gives_eacces(self):
        self.changed_v1()
        real = self.member.stat

        def revoked(path):
            st = real(path)
            return SimpleNamespace(st_size=st.st_size, st_mtime=st.st_mtime,
                                   st_mtime_ns=st.st_mtime_ns, st_mode=stat.S_IFREG | 0o200)

        # The refresh does not settle (the member keeps growing), so only the
        # denial decides: never last good.
        with patch.object(self.member, "stat", side_effect=revoked), self.growing_copy():
            self.assert_errno(errno.EACCES, self.fs.open, "/live.log", os.O_RDONLY)
            # The copy is dropped, not kept for later opens.
            self.assertFalse((self.cache_dir / "live.log").exists())
            # And the next open, within the age, too: last good is not served.
            self.assert_errno(errno.EACCES, self.fs.open, "/live.log", os.O_RDONLY)

    def test_a_denial_in_any_confirmation_survives_a_mode_less_one(self):
        # Probe: a token, no mode. First confirmation: 0o200 and no mtime
        # (UNCONFIRMED). Second: a token without a mode (AGREED), so no
        # stat of the installed version reports a mode.
        self.rewrite_member("f.txt", b"secret", mtime=1_000_000_000)
        real, calls = self.member.stat, []

        def stats(path):
            calls.append(path)
            st = real(path)
            if len(calls) == 2:
                return SimpleNamespace(st_size=st.st_size, st_mode=stat.S_IFREG | 0o200)
            return SimpleNamespace(st_size=st.st_size, st_mtime_ns=st.st_mtime_ns)

        with patch.object(self.member, "stat", side_effect=stats):
            self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_RDONLY)
        self.assertEqual(len(calls), 3)
        # Whatever is installed is never readable through the mount.
        self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_RDONLY)

    def test_a_read_denial_does_not_import_the_earlier_write_grant(self):
        self.rewrite_member("f.txt", b"secret", mtime=1_000_000_000)
        probe = SimpleNamespace(st_size=6, st_mtime=1_000_000_000)
        denies_read = SimpleNamespace(st_size=6, st_mode=stat.S_IFREG | 0o200)
        denies_write = SimpleNamespace(st_size=6, st_mtime=1_000_000_000,
                                      st_mode=stat.S_IFREG | 0o400)
        with patch.object(self.member, "stat", side_effect=[probe, denies_read, denies_write]):
            self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_WRONLY)
        self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_RDONLY)

    def test_aged_check_enforces_a_read_denial_at_the_same_stat(self):
        source = self.rewrite_member("f.txt", b"secret", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/f.txt"), b"secret")
        source.chmod(0o200)
        self.age_checks()
        self.assert_errno(errno.EACCES, self.fs.open, "/f.txt", os.O_RDONLY)
        self.assertFalse((self.cache_dir / "f.txt").exists())

    def test_descriptor_change_with_size_only_path_stats_cannot_publish(self):
        from storage.backends import local
        source = self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real_stream = local.copy_bounded_stream

        def rewrite_after_copy(read, write, bound):
            real_stream(read, write, bound)
            self.rewrite_member("f.txt", b"newbytes", mtime=1_100_000_000)

        with patch.object(self.member, "stat", return_value=SimpleNamespace(st_size=8)), \
                patch.object(local, "copy_bounded_stream", side_effect=rewrite_after_copy):
            self.assert_errno(errno.EAGAIN, self.fs.open, "/f.txt", os.O_RDONLY)
        self.assertEqual(source.read_bytes(), b"newbytes")
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/f.txt"))

    def test_the_copied_descriptor_contradicting_the_path_publishes_nothing(self):
        # A is renamed away and a same-size B with another mtime opened; A
        # is back before the confirmation, so the pathname stats agree.
        from storage.backends import local
        self.rewrite_member("f.txt", b"AAAAAAAA", mtime=1_000_000_000)
        src = self.member_dir / "f.txt"
        aside = self.member_dir / "f.txt.aside"
        real_open, swapped = local.os.open, []

        def swapping_open(path, flags, *a, **kw):
            if str(path) == str(src) and not swapped:
                swapped.append(path)
                os.rename(src, aside)
                src.write_bytes(b"BBBBBBBB")
                os.utime(src, (1_200_000_000, 1_200_000_000))
                try:
                    return real_open(path, flags, *a, **kw)
                finally:
                    os.replace(aside, src)
            return real_open(path, flags, *a, **kw)

        uploads = patch.object(self.member, "copy_from_local",
                               side_effect=AssertionError("upload"))
        with patch.object(local.os, "open", side_effect=swapping_open), uploads:
            self.assert_errno(errno.EAGAIN, self.fs.open, "/f.txt", os.O_RDWR)
        self.assertTrue(swapped)
        self.assertFalse((self.cache_dir / "f.txt").exists())
        self.assertEqual(self.partials(), [])
        # Unmolested, the same file installs.
        self.assertEqual(self.read_through("/f.txt"), b"AAAAAAAA")

    def test_the_local_copy_reads_no_more_than_the_cap_plus_one_at_the_descriptor(self):
        from storage.backends import base, local
        src = self.rewrite_member("big.bin", b"z" * (1 << 20))
        consumed = []
        real_stream = local.copy_bounded_stream

        def stream(read, write, bound):
            real_stream(read, write, bound)
            consumed.append(os.lseek(read.__self__.fileno(), 0, os.SEEK_CUR))

        with patch.object(local, "copy_bounded_stream", side_effect=stream), \
                base.bounded_copy(100) as bound:
            self.member.copy_to_local("/big.bin", self.temp_dir / "out")
        self.assertEqual(consumed, [101])
        self.assertTrue(bound.grew)
        del src

    def test_the_copy_being_refreshed_is_pinned_against_its_own_eviction(self):
        # Room for one copy only: the refresh's reservation could be met by
        # evicting the copy it would fall back to.
        self.changed_v1()
        self.fs.cache_manager.max_size_bytes = 15
        with self.growing_copy():
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 1")
        self.assertTrue(self.stale_mark())
        self.assertEqual(self.fs._refreshing, set())

    def test_fallback_stays_pinned_until_its_descriptor_is_registered(self):
        self.changed_v1()
        cached = self.cache_dir / "live.log"
        ensure = self.fs._ensure_file_in_cache
        attempts = []

        def try_evict(*args, **kwargs):
            installed = ensure(*args, **kwargs)
            attempts.append(self.fs.cache_manager._evict_if_still_clean("/live.log", cached))
            return installed

        with self.growing_copy(), patch.object(
                self.fs, "_ensure_file_in_cache", side_effect=try_evict):
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertEqual(attempts, [0])
        self.assertEqual(self.fs._refreshing, set())

    def test_a_conflict_view_whose_member_has_no_file_is_enoent(self):
        self.assert_errno(errno.ENOENT, self.fs.open, "/absent.txt.member", os.O_RDONLY)

    def test_a_conflict_view_that_does_not_fit_is_enospc(self):
        self.rewrite_member("f.txt", b"member bytes")
        cache = self.fs.cache_manager
        cache.max_size_bytes = cache.block_size - 1
        self.assert_errno(errno.ENOSPC, self.fs.open, "/f.txt.member", os.O_RDONLY)

    def test_an_access_time_update_failing_after_the_install_is_not_enospc(self):
        import sqlite3
        self.rewrite_member("f.txt", b"member bytes")
        real, calls = self.fs.state_manager.update_access_time, []

        def once(path, *, accessed_at=None):
            calls.append(path)
            if len(calls) == 1:  # the open records demand access after publishing
                self.assertTrue((self.cache_dir / "f.txt").is_file())
                raise sqlite3.OperationalError("database is locked")
            return real(path, accessed_at=accessed_at)

        with patch.object(self.fs.state_manager, "update_access_time", side_effect=once):
            self.assertEqual(self.read_through("/f.txt"), b"member bytes")
        row = self.fs.state_manager.get_file_metadata("/f.txt")
        self.assertEqual(row.sync_status, SyncStatus.CLEAN)
        # Baselined as an install: the next open within the age stats nothing.
        with self.count_stats() as stats:
            self.assertEqual(self.read_through("/f.txt"), b"member bytes")
        self.assertEqual(stats.call_count, 0)

    def test_failed_reservation_cannot_claim_a_concurrent_install(self):
        self.rewrite_member("f.txt", b"member bytes")
        cached = self.cache_dir / "f.txt"

        def concurrent_install(_size):
            cached.write_bytes(b"stream bytes")
            return False

        with patch.object(self.fs.cache_manager, "ensure_space", side_effect=concurrent_install), \
                patch.object(self.fs, "_record_fetched") as record_fetched:
            self.assert_errno(errno.ENOSPC, self.fs.open, "/f.txt", os.O_RDWR)
        record_fetched.assert_not_called()
        self.assertEqual(cached.read_bytes(), b"stream bytes")
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/f.txt"))

    def refresh_raising(self, method, exc, writer_errno):
        self.changed_v1()
        with patch.object(self.member, method, side_effect=exc):
            self.assertEqual(self.read_through("/live.log"), b"version 1")
        self.assertTrue(self.stale_mark())
        # The failure counts as the check: within the age, the writer finds
        # the mark without asking the member.
        with self.count_fetches() as fetches:
            self.assert_errno(errno.EAGAIN, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual(fetches.call_count, 0)
        # Past the age, a writer whose refresh raises gets its class.
        self.age_checks()
        with patch.object(self.member, method, side_effect=exc):
            self.assert_errno(writer_errno, self.fs.open, "/live.log", os.O_RDWR)
        self.assertEqual((self.cache_dir / "live.log").read_bytes(), b"version 1")

    def test_a_refresh_without_capacity_in_time_keeps_last_good(self):
        from storage.backends.ssh_pool import BulkCapacityTimeout
        self.refresh_raising("copy_to_local", BulkCapacityTimeout("no capacity"), errno.EAGAIN)

    def test_a_refresh_whose_member_is_unreachable_keeps_last_good(self):
        from storage.backends.ssh_pool import MemberUnavailable
        self.refresh_raising("exists_or_raise", MemberUnavailable("down"), errno.EHOSTUNREACH)

    def test_a_no_baseline_check_reads_st_mtime_ns_alone(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        self.assertEqual(self.read_through("/f.txt"), b"original")
        with self.fs._member_checks_lock:
            for path, check in list(self.fs._member_checks.items()):
                self.fs._member_checks[path] = dataclasses.replace(
                    check, members={}, verified_at=check.verified_at - 3600)
        real = self.member.stat
        ns_only = lambda path: SimpleNamespace(  # noqa: E731
            st_size=real(path).st_size, st_mtime=None, st_mtime_ns=real(path).st_mtime_ns)
        with patch.object(self.member, "stat", side_effect=ns_only), \
                self.count_fetches() as fetches:
            self.assertEqual(self.read_through("/f.txt"), b"original")
        self.assertEqual(fetches.call_count, 0)

    def test_a_fill_makes_at_most_two_confirming_stats(self):
        self.rewrite_member("f.txt", b"original", mtime=1_000_000_000)
        real, calls = self.member.stat, []

        def stats(path):
            calls.append(path)
            if len(calls) == 1:
                return real(path)  # the probe
            raise OSError(errno.EIO, "stat failed")

        with patch.object(self.member, "stat", side_effect=stats):
            self.assert_errno(errno.EAGAIN, self.fs.open, "/f.txt", os.O_RDWR)
        self.assertEqual(len(calls), 3)  # the probe and two confirmations


if __name__ == "__main__":
    unittest.main()

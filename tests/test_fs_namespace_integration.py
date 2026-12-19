import concurrent.futures
import errno
import json
import os
import shutil
import sqlite3
import stat
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from fuse import FuseOSError

from storage.backends.base import ChecksumUnavailable
from storage.backends.local import LocalBackend
from storage.checksums import ChecksumRecord, fast_checksum_bytes
from storage.control import ControlError, request_control_payload
from storage.desktop_additions import DESKTOP_GENERATION_XATTR, DesktopAdditions
from storage.fs import StorageFS
from storage.member_repairs import MemberRepairs
from storage.links import link_checksum
from storage.models import FileLocation, FileMetadata, SyncStatus
from storage.namespace import _Observation
from storage.sync import DirOperation


class TestExplicitDirectoryRefresh(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory(prefix="storage-refresh-", dir="/tmp")
        self.addCleanup(self.scratch.cleanup)
        root = Path(self.scratch.name)
        self.mount = root / "mount"
        self.cache = root / "cache"
        self.cache.mkdir()
        self.members = [root / name for name in ("first", "second")]
        for member in self.members:
            for folder in ("here", "elsewhere", "here/nested"):
                (member / folder).mkdir(parents=True, exist_ok=True)
        self.backends = {p.name: LocalBackend(p.name, str(p)) for p in self.members}
        self.fs = StorageFS(
            cache_root=self.cache, state_db=root / "index", backends=self.backends,
            cache_size=10 * 1024 * 1024, start_sync=False, revalidate_after=86400,
            readdir_ttl=86400, desktop_mountpoint=self.mount,
        )
        self.fs._streaming_manager.init()
        self.addCleanup(self.fs.destroy, str(self.mount))

    def request(self, path="/here", **cursor):
        request = {"command": "desktop.refresh.v1", "mount_hex": os.fsencode(self.mount).hex(),
                   "directory_hex": os.fsencode(path).hex(), **cursor}
        return request_control_payload(self.cache, json.dumps(request).encode(), 2)

    def start(self, path="/here"):
        receipt = self.request(path, since_us=time.monotonic_ns() // 1000)
        self.assertEqual("queued", receipt["status"])
        return receipt["id"]

    def finish(self, job, path="/here"):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            result = self.request(path, id=job)["status"]
            if result != "queued":
                return result
            time.sleep(0.01)
        self.fail("Explicit refresh did not finish")

    def read(self, path):
        fd = self.fs.open(path, os.O_RDONLY)
        try:
            return self.fs.read(path, 4096, 0, fd)
        finally:
            self.fs.release(path, fd)

    def test_native_refresh_requires_the_live_generation_when_supplied(self):
        namespace = self.fs.namespace
        since = time.monotonic_ns() // 1000
        generation = namespace.desktop_additions.generation
        other = "0" * 32 if generation != "0" * 32 else "1" * 32
        with patch.object(namespace, "_begin_listing_locked") as begin:
            with self.assertRaisesRegex(ControlError, "mount generation"):
                self.request(since_us=since, mount_generation=other)
            begin.assert_not_called()

        started = self.request(since_us=since, mount_generation=generation)
        self.assertEqual("queued", started["status"])
        with self.assertRaisesRegex(ControlError, "mount generation"):
            self.request(id=started["id"], mount_generation=other)
        self.assertEqual("ok", self.finish(started["id"]))

    def assert_refreshed_bytes(self, path, expected):
        # The first read schedules validation. Inspect the cache without
        # repeatedly opening the FUSE path and pinning its old generation.
        self.read(path)
        cached = self.cache / path.lstrip("/")
        deadline = time.monotonic() + 5
        while cached.read_bytes() != expected and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(expected, self.read(path))

    def test_refresh_serves_updates_with_high_ttls_and_coalesces(self):
        first, second = self.members
        for name in ("changed.txt", "cold-stat.txt", "gone.txt", "warm.txt", "kept-on-second"):
            (first / "here" / name).write_bytes(b"old")
        (second / "here/kept-on-second").write_bytes(b"duplicate kept")
        (first / "elsewhere/other.txt").write_bytes(b"old")
        (first / "here/nested/nested.txt").write_bytes(b"old")
        # Exercise a cold child stat memo as well as the listing fast path.
        self.assertEqual(3, self.fs.getattr("/here/cold-stat.txt")["st_size"])
        self.assertEqual(b"old", self.read("/here/warm.txt"))
        self.assertEqual(b"old", self.read("/elsewhere/other.txt"))
        self.assertEqual(b"old", self.read("/here/nested/nested.txt"))
        self.assertIn("gone.txt", self.fs.readdir("/here", 0))
        self.assertIn("other.txt", self.fs.readdir("/elsewhere", 0))
        old_other = self.fs.namespace.readdir_snapshot["/elsewhere"]
        for file in (first / "here/warm.txt", first / "here/changed.txt",
                     first / "elsewhere/other.txt", first / "here/nested/nested.txt"):
            file.write_bytes(b"changed and longer")
        for name in ("gone.txt", "cold-stat.txt", "kept-on-second"):
            (first / "here" / name).unlink()
        (first / "here/new.txt").write_bytes(b"new")
        self.assertNotIn("new.txt", self.fs.readdir("/here", 0))
        self.assertEqual(b"old", self.read("/here/warm.txt"))

        entered, release = threading.Event(), threading.Event()
        list_first = self.backends["first"].listdir_attrs

        def hold(path):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test failed to release scan")
            return list_first(path)

        with patch.object(self.backends["first"], "listdir_attrs", side_effect=hold) as one, \
             patch.object(self.backends["second"], "listdir_attrs",
                          wraps=self.backends["second"].listdir_attrs) as two, \
             patch.object(self.backends["first"], "copy_to_local",
                          wraps=self.backends["first"].copy_to_local) as copy, \
             patch.object(self.fs.namespace, "schedule_checksum_task") as checksum:
            try:
                job = self.start()
                self.assertTrue(entered.wait(5))
                self.assertEqual(job, self.start())
                self.assertIn("gone.txt", self.fs.readdir("/here", 0))
                self.assertEqual("expired", self.request("/elsewhere", id=job)["status"])
            finally:
                release.set()
            self.assertEqual("ok", self.finish(job))
            one.assert_called_once_with("/here")
            two.assert_called_once_with("/here")
            copy.assert_not_called()
            checksum.assert_not_called()

        self.assertIs(self.fs.namespace.readdir_snapshot["/elsewhere"], old_other)
        self.assertEqual(b"old", self.read("/elsewhere/other.txt"))
        self.assertEqual(b"old", self.read("/here/nested/nested.txt"))
        entries = self.fs.readdir("/here", 0)
        self.assertIn("new.txt", entries)
        self.assertIn("kept-on-second", entries)
        self.assertNotIn("gone.txt", entries)
        with self.assertRaises(FuseOSError) as missing:
            self.fs.getattr("/here/cold-stat.txt")
        self.assertEqual(errno.ENOENT, missing.exception.errno)
        self.assertEqual(18, self.fs.getattr("/here/changed.txt")["st_size"])
        self.assertEqual(b"old", (self.cache / "here/warm.txt").read_bytes())
        self.assert_refreshed_bytes("/here/warm.txt", b"changed and longer")

    def test_partial_and_offline_preserve_failed_contribution_and_cached_data(self):
        first, second = self.members
        (first / "here/warm.txt").write_bytes(b"before")
        (first / "here/offline-clean.txt").write_bytes(b"cached")
        (second / "here/from-failed.txt").write_bytes(b"offline metadata")
        self.assertEqual(b"before", self.read("/here/warm.txt"))
        self.assertEqual(b"cached", self.read("/here/offline-clean.txt"))
        fd = self.fs.open("/here/warm.txt", os.O_RDWR)
        try:
            self.fs.write("/here/warm.txt", b"local dirty", 0, fd)
            self.assertIn("from-failed.txt", self.fs.readdir("/here", 0))
            (first / "here/warm.txt").write_bytes(b"remote replacement")
            (first / "here/offline-clean.txt").write_bytes(b"remote replacement")
            (first / "here/new.txt").touch()
            (second / "here/from-failed.txt").unlink()
            self.backends["second"].set_available(False)
            with patch.object(self.backends["second"], "listdir_attrs", side_effect=TimeoutError):
                self.assertEqual("partial", self.finish(self.start()))
                self.assertIn("new.txt", self.fs.readdir("/here", 0))
                self.assertIn("from-failed.txt", self.fs.readdir("/here", 0))
                self.assertEqual(16, self.fs.getattr("/here/from-failed.txt")["st_size"])
                snapshot = self.fs.namespace.readdir_snapshot["/here"]
                with patch.object(self.backends["first"], "listdir_attrs", side_effect=TimeoutError):
                    self.backends["first"].set_available(False)
                    self.assertEqual("unavailable", self.finish(self.start()))
                    self.assertIs(self.fs.namespace.readdir_snapshot["/here"], snapshot)
                    self.assertEqual(b"cached", self.read("/here/offline-clean.txt"))
                self.assertEqual(b"local dirty", self.read("/here/warm.txt"))
        finally:
            for backend in self.backends.values():
                backend.set_available(True)
            self.fs.release("/here/warm.txt", fd)
        self.assertEqual(SyncStatus.DIRTY, self.fs.state_manager.get_file_metadata("/here/warm.txt").sync_status)
        self.assertEqual("ok", self.finish(self.start()))
        self.assertNotIn("from-failed.txt", self.fs.readdir("/here", 0))
        self.assert_refreshed_bytes("/here/offline-clean.txt", b"remote replacement")

    def test_partial_permission_denial_does_not_prove_absence(self):
        first, second = self.members
        (first / "here/healthy.txt").touch()
        (second / "here/known.txt").write_bytes(b"previous")
        self.assertIn("known.txt", self.fs.readdir("/here", 0))
        denied = PermissionError(errno.EACCES, "member denied the request")
        unavailable = self.backends["second"]
        with patch.object(unavailable, "listdir_attrs", side_effect=denied), \
             patch.object(unavailable, "lstat", side_effect=denied), \
             patch.object(unavailable, "stat", side_effect=denied), \
             patch.object(self.fs, "_streaming_reads", True):
            self.assertEqual("partial", self.finish(self.start()))
            self.assertIn("healthy.txt", self.fs.readdir("/here", 0))
            self.assertEqual(8, self.fs.getattr("/here/known.txt")["st_size"])
            with self.assertRaises(FuseOSError) as lookup_failure:
                self.fs.getattr("/here/unknown.txt")
            self.assertEqual(errno.EACCES, lookup_failure.exception.errno)
            with self.assertRaises(FuseOSError) as failure:
                self.fs.open("/here/unknown.txt", os.O_RDONLY)
            self.assertEqual(errno.EACCES, failure.exception.errno)

    def test_whole_file_open_preserves_access_denial(self):
        (self.members[1] / "here/denied.txt").touch()
        denied = PermissionError(errno.EACCES, "member denied the request")
        member = self.backends["second"]
        for operation in ("exists", "copy_to_local"):
            with self.subTest(operation=operation), patch.object(member, operation, side_effect=denied):
                with self.assertRaises(FuseOSError) as failure:
                    self.fs.open("/here/denied.txt", os.O_RDONLY)
                self.assertEqual(errno.EACCES, failure.exception.errno)
                self.assertFalse((self.cache / "here/denied.txt").exists())

    def test_whole_file_conflict_alias_preserves_access_denial(self):
        (self.members[0] / "here/conflict").write_bytes(b"one")
        (self.members[1] / "here/conflict").write_bytes(b"four")
        self.assertIn("conflict.second", self.fs.readdir("/here", 0))
        self.assertEqual(4, self.fs.getattr("/here/conflict.second")["st_size"])
        denied = PermissionError(errno.EACCES, "the conflict copy cannot be read")
        with patch.object(self.backends["second"], "copy_to_local", side_effect=denied):
            with self.assertRaises(FuseOSError) as failure:
                self.fs.open("/here/conflict.second", os.O_RDONLY)
            self.assertEqual(errno.EACCES, failure.exception.errno)
            self.assertFalse((self.cache / "here/conflict.second").exists())

    def test_whole_file_transfer_preserves_nonabsence_failure(self):
        first, second = self.members
        (first / "here/both").write_bytes(b"one")
        (second / "here/both").write_bytes(b"four")
        self.assertIn("both.first", self.fs.readdir("/here", 0))
        for target in ("/here/both", "/here/both.first"):
            for failure, expected in ((OSError("remote read failed"), errno.EIO),
                                      (OSError(errno.ENOSPC, "cannot stage the file"), errno.ENOSPC)):
                with self.subTest(target=target, error=expected), \
                     patch.object(self.backends["first"], "copy_to_local", side_effect=failure):
                    with self.assertRaises(FuseOSError) as opened:
                        self.fs.open(target, os.O_RDONLY)
                    self.assertEqual(expected, opened.exception.errno)

    def test_whole_file_open_does_not_treat_partial_outage_as_absence(self):
        (self.members[1] / "here/retained").write_bytes(b"prior observation")
        self.assertIn("retained", self.fs.readdir("/here", 0))
        self.assertEqual(17, self.fs.getattr("/here/retained")["st_size"])
        unavailable = self.backends["second"]
        unavailable.set_available(False)
        with patch.object(unavailable, "listdir_attrs", side_effect=TimeoutError):
            self.assertEqual("partial", self.finish(self.start()))
            with self.assertRaises(FuseOSError) as failure:
                self.fs.open("/here/retained", os.O_RDONLY)
            self.assertEqual(errno.EHOSTUNREACH, failure.exception.errno)

    def test_cold_scan_and_control_scope_validation(self):
        (self.members[0] / "here/cold.txt").touch()
        self.assertNotIn("/here", self.fs.namespace.readdir_snapshot)
        with self.assertRaises(ControlError):
            self.request("/here/../elsewhere", since_us=time.monotonic_ns() // 1000)
        self.assertEqual("expired", self.request(since_us=0)["status"])
        self.assertEqual("ok", self.finish(self.start()))
        self.assertIn("cold.txt", self.fs.readdir("/here", 0))
        self.assertNotIn("/elsewhere", self.fs.namespace.readdir_snapshot)

    def test_whole_file_fill_across_refresh_revalidates_the_next_open(self):
        backend = self.backends["first"]
        copy = backend.copy_to_local

        def pause_copy(entered, release, path, target):
            copy(path, target)
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release the whole-file copy")

        self.check_fill_across_refresh(backend, "copy_to_local", pause_copy)

    def test_stream_finalizing_across_refresh_revalidates_the_next_open(self):
        backend = self.backends["first"]
        read_range = backend.read_file

        def pause_read(entered, release, path, offset, size):
            data = read_range(path, offset, size)
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release the streaming read")
            return data

        with patch.object(self.fs, "_streaming_reads", True):
            self.check_fill_across_refresh(backend, "read_file", pause_read, streaming=True)

    def check_fill_across_refresh(self, backend, operation, hold, *, streaming=False):
        path = "/here/in-flight.txt"
        remote = self.members[0] / "here/in-flight.txt"
        old, new = b"original", b"replacement with a different size"
        remote.write_bytes(old)
        replacement = remote.with_name("replacement.txt")
        replacement.write_bytes(new)
        entered, release = threading.Event(), threading.Event()
        stale_confirmation = threading.Event()
        stat_member = backend.stat
        original_stat = stat_member(path)

        def observe(requested):
            # Model a member whose stat still sees the transferred version
            # while its listing already sees the replacement. On a real stat
            # disagreement the whole-copy path retries and streaming discards.
            if requested == path and stale_confirmation.is_set():
                return original_stat
            return stat_member(requested)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool, \
             patch.object(backend, "stat", side_effect=observe), \
             patch.object(backend, operation, side_effect=lambda *args: hold(entered, release, *args)):
            if streaming:
                old_reader = self.fs.open(path, os.O_RDONLY)
                stream = self.fs._prefetch_sessions[path]
                read = pool.submit(self.fs.read, path, len(old), 0, old_reader)
            else:
                old_reader = None
                opening = pool.submit(self.fs.open, path, os.O_RDONLY)
            try:
                try:
                    self.assertTrue(entered.wait(5), "the member did not read the old bytes")
                    replacement.replace(remote)
                    self.assertEqual("ok", self.finish(self.start()))
                finally:
                    stale_confirmation.set()
                    release.set()
                    if not streaming:
                        old_reader = opening.result(timeout=5)
                if streaming:
                    self.assertEqual(old, read.result(timeout=5))
                    self.assertTrue(stream.background_finished.wait(5))
                    self.assertTrue(stream.finalized)
                stale_confirmation.clear()
                self.assertEqual(old, (self.cache / "here/in-flight.txt").read_bytes())
                self.assertEqual(old, self.fs.read(path, 4096, 0, old_reader))
                self.assertEqual(old, self.read(path))
                self.assertEqual(old, self.fs.read(path, 4096, 0, old_reader))
            finally:
                if old_reader is not None:
                    self.fs.release(path, old_reader)
        self.assert_refreshed_bytes(path, new)

    def test_second_explicit_partial_refresh_keeps_size_conflict(self):
        self.check_partial_size_conflict(retry_explicitly=True)

    def test_slow_explicit_refresh_can_replay_its_directory_view(self):
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = namespace.listing_max_stale = 5
        (self.members[0] / "here/arrival").touch()
        now = [time.monotonic()]
        original = self.backends["first"].listdir_attrs

        def slow(path):
            now[0] += 10
            return original(path)

        with patch("storage.namespace.time", wraps=time) as clock, \
             patch.object(self.backends["first"], "listdir_attrs", side_effect=slow) as listing:
            clock.monotonic.side_effect = lambda: now[0]
            self.assertEqual("ok", self.finish(self.start()))
            # Attribute evidence still ages from the start of the scan.
            publication = namespace.last_explicit_refresh("/here")
            self.assertEqual("expired", namespace.listing_state(publication.listed_at, now[0]))
            self.assertIn("arrival", self.fs.readdir("/here", 0))
            listing.assert_called_once_with("/here")

    def test_progressive_retry_keeps_size_conflict_while_a_member_is_pending(self):
        namespace = self.fs.namespace
        (self.members[0] / "here/x").write_bytes(b"one")
        (self.members[1] / "here/x").write_bytes(b"four")
        offline = self.backends["second"]
        now = [time.monotonic()]
        entered, release = threading.Event(), threading.Event()

        def held_failure(path):
            entered.set()
            if not release.wait(5):
                raise AssertionError("retry did not return before the held member")
            raise TimeoutError("synthetic outage")

        with patch("storage.namespace.time", wraps=time) as clock:
            clock.monotonic.side_effect = lambda: now[0]
            self.assertIn("x.second", self.fs.readdir("/here", 0))
            now[0] += 1
            with patch.object(offline, "listdir_attrs", side_effect=TimeoutError):
                self.assertEqual("partial", self.finish(self.start()))
            namespace.progressive_listings = True
            namespace.readdir_snapshot_ttl = namespace.listing_max_stale = 5
            now[0] += 10
            with patch.object(offline, "listdir_attrs", side_effect=held_failure):
                try:
                    entries = self.fs.readdir("/here", 0)
                    self.assertTrue(entered.wait(5))
                    self.assertIn("x.first", entries)
                    self.assertIn("x.second", entries)
                    self.assertNotIn("x", entries)
                finally:
                    release.set()
                deadline = time.monotonic() + 5
                while namespace._listings_in_flight and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertFalse(namespace._listings_in_flight)
            self.assertIn("x.second", self.fs.readdir("/here", 0))

    def test_ordinary_partial_retry_after_refresh_keeps_size_conflict(self):
        self.check_partial_size_conflict(retry_explicitly=False)

    def check_partial_size_conflict(self, *, retry_explicitly):
        first, second = self.members
        (first / "here/x").write_bytes(b"one")
        lost = second / "here/x"
        lost.write_bytes(b"four")
        namespace = self.fs.namespace

        def assert_split(second_size):
            entries = set(self.fs.readdir("/here", 0))
            self.assertEqual({"x.first", "x.second"}, entries & {"x", "x.first", "x.second"})
            self.assertEqual({"first": 3, "second": second_size}, namespace.size_split_markers("/here/x")[0])

        with patch.object(namespace, "schedule_checksum_task") as checksum:
            assert_split(4)
            self.backends["second"].set_available(False)
            try:
                with patch.object(self.backends["second"], "listdir_attrs", side_effect=TimeoutError):
                    self.assertEqual("partial", self.finish(self.start()))
                    assert_split(4)
                    if retry_explicitly:
                        self.assertEqual("partial", self.finish(self.start()))
                    else:
                        previous = namespace.readdir_snapshot["/here"]
                        namespace._schedule_refresh("/here")
                        deadline = time.monotonic() + 5
                        while namespace.readdir_snapshot["/here"] is previous and time.monotonic() < deadline:
                            time.sleep(0.01)
                        self.assertIsNot(previous, namespace.readdir_snapshot["/here"])
                    assert_split(4)
            finally:
                self.backends["second"].set_available(True)
            lost.write_bytes(b"new length")
            self.assertEqual("ok", self.finish(self.start()))
            assert_split(10)
            lost.unlink()
            self.assertEqual("ok", self.finish(self.start()))
            self.assertEqual({"x"}, set(self.fs.readdir("/here", 0)) & {"x", "x.first", "x.second"})
            checksum.assert_not_called()

    def test_member_confirmed_missing_directory_contributes_no_names(self):
        first, second = self.members
        (first / "here/gone.txt").touch()
        (second / "here/second.txt").touch()
        self.assertIn("gone.txt", self.fs.readdir("/here", 0))
        (first / "here/gone.txt").unlink()
        (first / "here/nested").rmdir()
        (first / "here").rmdir()
        self.assertEqual("ok", self.finish(self.start()))
        self.assertEqual({".", "..", "nested", "second.txt"}, set(self.fs.readdir("/here", 0)))
        (second / "here/second.txt").unlink()
        (second / "here/nested").rmdir()
        (second / "here").rmdir()
        (self.cache / "here").mkdir()
        (self.cache / "here/local.txt").touch()
        self.assertEqual("ok", self.finish(self.start()))
        self.assertEqual({".", "..", "local.txt"}, set(self.fs.readdir("/here", 0)))

    def test_forgotten_child_does_not_answer_from_retained_attributes(self):
        remote = self.members[1] / "here/offline.txt"
        remote.write_bytes(b"known")
        self.assertIn("offline.txt", self.fs.readdir("/here", 0))
        offline = self.backends["second"]
        offline.set_available(False)
        with patch.object(offline, "listdir_attrs", side_effect=TimeoutError):
            self.assertEqual("partial", self.finish(self.start()))
            self.assertEqual(5, self.fs.getattr("/here/offline.txt")["st_size"])
            self.fs.namespace.forget_listed_attrs("/here/offline.txt")
            with self.assertRaises(FuseOSError) as failure:
                self.fs.getattr("/here/offline.txt")
            self.assertEqual(errno.EHOSTUNREACH, failure.exception.errno)

    def test_open_check_that_precedes_publication_cannot_hide_a_change(self):
        remote = self.members[0] / "here/warm.txt"
        remote.write_bytes(b"old")
        self.assertEqual(b"old", self.read("/here/warm.txt"))
        entered, release = threading.Event(), threading.Event()
        list_first = self.backends["first"].listdir_attrs

        def hold(path):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release the listing")
            return list_first(path)

        with patch.object(self.backends["first"], "listdir_attrs", side_effect=hold):
            try:
                refresh = self.start()
                self.assertTrue(entered.wait(5))
                # A mount can have an older baseline on disk and need to
                # verify it while a directory scan is still waiting.
                self.fs._member_checks.pop("/here/warm.txt")
                self.assertEqual(b"old", self.read("/here/warm.txt"))
                remote.write_bytes(b"later and longer")
            finally:
                release.set()
            self.assertEqual("ok", self.finish(refresh))
        self.assert_refreshed_bytes("/here/warm.txt", b"later and longer")

    def test_child_stat_in_flight_cannot_reinstate_confirmed_absence(self):
        remote = self.members[0] / "here/vanishing.txt"
        remote.write_bytes(b"soon gone")
        listing_entered, release_listing = threading.Event(), threading.Event()
        stat_entered, release_stat = threading.Event(), threading.Event()
        list_first = self.backends["first"].listdir_attrs
        lstat_first = self.backends["first"].lstat

        def hold_listing(path):
            listing_entered.set()
            if not release_listing.wait(5):
                raise TimeoutError("test did not release the listing")
            return list_first(path)

        def hold_stat(path):
            attrs = lstat_first(path)
            stat_entered.set()
            if not release_stat.wait(5):
                raise TimeoutError("test did not release the stat")
            return attrs

        with patch.object(self.backends["first"], "listdir_attrs", side_effect=hold_listing), \
             patch.object(self.backends["first"], "lstat", side_effect=hold_stat), \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            try:
                refresh = self.start()
                self.assertTrue(listing_entered.wait(5))
                before = pool.submit(self.fs.getattr, "/here/vanishing.txt")
                self.assertTrue(stat_entered.wait(5))
                remote.unlink()
                release_listing.set()
                self.assertEqual("ok", self.finish(refresh))
            finally:
                release_listing.set()
                release_stat.set()
            self.assertEqual(9, before.result(timeout=5)["st_size"])
        with self.assertRaises(FuseOSError) as missing:
            self.fs.getattr("/here/vanishing.txt")
        self.assertEqual(errno.ENOENT, missing.exception.errno)

    def test_ordinary_retry_keeps_failed_member_attributes_from_partial_refresh(self):
        remote = self.members[1] / "here/offline.txt"
        remote.write_bytes(b"last known")
        self.assertIn("offline.txt", self.fs.readdir("/here", 0))
        remote.unlink()
        offline = self.backends["second"]
        offline.set_available(False)
        namespace = self.fs.namespace
        with patch.object(offline, "listdir_attrs", side_effect=TimeoutError):
            self.assertEqual("partial", self.finish(self.start()))
            self.assertEqual(10, self.fs.getattr("/here/offline.txt")["st_size"])
            first_snapshot = namespace.readdir_snapshot["/here"]
            namespace._schedule_refresh("/here")
            deadline = time.monotonic() + 5
            while (namespace.readdir_snapshot["/here"] is first_snapshot
                   and time.monotonic() < deadline):
                time.sleep(0.01)
            self.assertIsNot(namespace.readdir_snapshot["/here"], first_snapshot)
            self.assertIn("offline.txt", self.fs.readdir("/here", 0))
            self.assertEqual(10, self.fs.getattr("/here/offline.txt")["st_size"])

    def test_cold_readdir_joins_failed_scan_and_gets_last_known_names(self):
        (self.members[0] / "here/remembered.txt").touch()
        self.assertIn("remembered.txt", self.fs.readdir("/here", 0))
        namespace = self.fs.namespace
        with namespace.listing_lock:
            # Listing expiry discards the usable snapshot but keeps member
            # names available for fallback, as in _publish_listing.
            del namespace.readdir_snapshot["/here"]
            del namespace.entry_attrs["/here"]
        namespace.refresh_member_timeout = 0.3
        entered, release = threading.Event(), threading.Event()

        def hold(_path):
            entered.set()
            release.wait(5)
            raise TimeoutError("member unavailable")

        with patch.object(self.backends["first"], "listdir_attrs", side_effect=hold) as one, \
             patch.object(self.backends["second"], "listdir_attrs", side_effect=TimeoutError) as two:
            try:
                refresh = self.start()
                self.assertTrue(entered.wait(5))
                self.assertIn("remembered.txt", self.fs.readdir("/here", 0))
                self.assertEqual("unavailable", self.finish(refresh))
                one.assert_called_once_with("/here")
                two.assert_called_once_with("/here")
            finally:
                release.set()

    def test_readdir_after_explicit_member_timeout_does_not_rescan_immediately(self):
        (self.members[0] / "here/healthy.txt").touch()
        self.assertIn("healthy.txt", self.fs.readdir("/here", 0))
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.refresh_member_timeout = 0.4
        release = threading.Event()

        def hold(_path):
            release.wait(5)
            raise TimeoutError("member unavailable")

        with patch.object(self.backends["second"], "listdir_attrs", side_effect=hold):
            try:
                self.assertEqual("partial", self.finish(self.start()))
                self.assertIn("healthy.txt", self.fs.readdir("/here", 0))
                with namespace.listing_lock:
                    self.assertNotIn("/here", namespace._background_refreshes)
            finally:
                release.set()

    def test_desktop_monitor_only_retries_incomplete_view_before_listing_ttl(self):
        namespace = self.fs.namespace
        (self.members[0] / "here/healthy.txt").touch()
        self.assertIn("healthy.txt", self.fs.readdir("/here", 0))
        _, entries = namespace.readdir_snapshot["/here"]
        namespace.readdir_snapshot["/here"] = (
            time.monotonic() - 2 * namespace.refresh_member_timeout, entries,
        )
        request = {"mount_hex": os.fsencode(self.mount).hex(),
                   "directory_hex": b"/here".hex(), "revision": 0}
        with patch.object(namespace, "_schedule_refresh") as schedule:
            self.assertEqual("ok", namespace.poll_desktop_additions(request)["status"])
            schedule.assert_not_called()
            namespace._fresh_members["/here"].remove("second")
            self.assertEqual("ok", namespace.poll_desktop_additions(request)["status"])
            schedule.assert_called_once_with("/here")

    def test_explicit_observation_survives_a_racing_local_child_update(self):
        self.assertEqual({".", "..", "nested"}, set(self.fs.readdir("/here", 0)))
        (self.members[0] / "here/new-member-child").touch()
        namespace = self.fs.namespace
        persist = namespace._persist_observation
        entered, release, mutation_called = (threading.Event() for _ in range(3))

        def hold(*args):
            entered.set()
            self.assertTrue(release.wait(5))
            return persist(*args)

        def create():
            mutation_called.set()
            return self.fs.create("/here/local-child", 0o644)

        with patch.object(namespace, "_persist_observation", side_effect=hold), \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            job = self.start()
            self.assertTrue(entered.wait(5))
            created = pool.submit(create)
            try:
                self.assertTrue(mutation_called.wait(5))
                with self.assertRaises(concurrent.futures.TimeoutError):
                    created.result(timeout=0.3)
            finally:
                release.set()
                self.fs.release("/here/local-child", created.result(timeout=5))
            self.assertEqual("ok", self.finish(job))
        _, payload, invalidations = next(row for row in self.fs.state_manager.load_directory_observations(16)
                                         if row[0] == "/here")
        self.assertIn("new-member-child", json.loads(payload)[1]["first"])
        self.assertIn("local-child", invalidations)

    def test_verify_finishing_before_refresh_leaves_the_explicit_scan_authoritative(self):
        self.check_overlapping_verify(verify_first=True)

    def test_verify_finishing_after_refresh_cannot_replace_the_explicit_result(self):
        self.check_overlapping_verify(verify_first=False)

    def check_overlapping_verify(self, *, verify_first):
        first = self.members[0] / "here"
        warm = first / "warm.txt"
        warm.write_bytes(b"old")
        self.assertEqual(b"old", self.read("/here/warm.txt"))
        self.assertIn("warm.txt", self.fs.readdir("/here", 0))
        namespace = self.fs.namespace
        previous = namespace.readdir_snapshot["/here"]
        scan_entered, release_scan = threading.Event(), threading.Event()
        verify_read, release_verify = threading.Event(), threading.Event()
        list_first = self.backends["first"].listdir_attrs
        (first / "duplicate.txt").write_bytes(b"one")
        (self.members[1] / "here/duplicate.txt").write_bytes(b"two")

        def list_member(path):
            if not scan_entered.is_set():
                scan_entered.set()
                if not release_scan.wait(5):
                    raise TimeoutError("test did not release the explicit scan")
                return list_first(path)
            older = list_first(path)
            verify_read.set()
            if not release_verify.wait(5):
                raise TimeoutError("test did not release verification")
            return older

        with patch.object(self.backends["first"], "listdir_attrs", side_effect=list_member), \
             patch.object(namespace, "schedule_checksum_task") as checksum, \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            try:
                refresh = self.start()
                self.assertTrue(scan_entered.wait(5))
                verify = pool.submit(namespace.verify_listing, "/here")
                self.assertTrue(verify_read.wait(5))
                warm.write_bytes(b"new and longer")
                (first / "new.txt").touch()
                if verify_first:
                    release_verify.set()
                    self.assertEqual({"first", "second"}, set(verify.result(timeout=5)["duplicate.txt"]))
                    self.assertIs(namespace.readdir_snapshot["/here"], previous)
                release_scan.set()
                self.assertEqual("ok", self.finish(refresh))
                release_verify.set()
                self.assertEqual({"first", "second"}, set(verify.result(timeout=5)["duplicate.txt"]))
                self.assertEqual(2, checksum.call_count)
                self.assertEqual({"/here/duplicate.txt"}, {call.args[1] for call in checksum.call_args_list})
            finally:
                release_scan.set()
                release_verify.set()
        self.assertIn("new.txt", self.fs.readdir("/here", 0))
        self.assert_refreshed_bytes("/here/warm.txt", b"new and longer")


class TestFSNamespaceIntegration(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.cache_dir = self.temp_dir / "cache"
        self.cache_dir.mkdir()
        self.backend1_dir = self.temp_dir / "backend1"
        self.backend2_dir = self.temp_dir / "backend2"
        self.backend1_dir.mkdir()
        self.backend2_dir.mkdir()
        self.db_path = self.temp_dir / "state.db"

        self.backends = {
            "backend1": LocalBackend("backend1", str(self.backend1_dir)),
            "backend2": LocalBackend("backend2", str(self.backend2_dir)),
        }

        self.fs = StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends=self.backends,
            cache_size=10 * 1024 * 1024,
            num_sync_workers=1,
        )

    def tearDown(self):
        self.fs.namespace.shutdown()
        self.fs._checksum_queues.shutdown()
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _wait_for(self, predicate, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return predicate()

    def test_readdir_merges_backends_and_cache(self):
        # Files on different backends
        (self.backend1_dir / "foo.txt").write_text("one")
        (self.backend2_dir / "bar.txt").write_text("two")

        # Cache entry only
        cache_file = self.cache_dir / "baz.txt"
        cache_file.write_text("three")

        entries = set(self.fs.readdir('/', None))
        self.assertIn('foo.txt', entries)
        self.assertIn('bar.txt', entries)
        self.assertIn('baz.txt', entries)

    def test_progressive_listing_shares_scan_and_expands_after_first_success(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        (self.backend1_dir / "late").write_bytes(b"content")
        (self.backend2_dir / "early").touch()
        entered = threading.Event()
        release = threading.Event()
        original = self.backends["backend1"].listdir_attrs

        def slow(path):
            entered.set()
            if not release.wait(4):
                raise AssertionError("first listing waited for the slow member")
            return original(path)

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=slow) as later, \
             patch.object(self.backends["backend2"], "listdir_attrs",
                          wraps=self.backends["backend2"].listdir_attrs) as early:
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "early"})
                self.assertTrue(entered.wait(2))
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "early"})
                # A name absent from the first response still resolves on its member.
                self.assertEqual(self.fs.getattr("/late")["st_size"], 7)
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: "late" in self.fs.readdir("/", 0)))
            self.assertEqual((early.call_count, later.call_count), (1, 1))

    def test_desktop_subscription_replays_only_committed_late_names(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        streaming = self.fs._streaming_manager
        streaming._poll_desktop_additions = namespace.poll_desktop_additions
        late_member = self.backends["backend1"]
        original = late_member.listdir_attrs
        release = threading.Event()
        (self.backend1_dir / "late").write_text("new")
        (self.backend1_dir / "duplicate").write_text("same")
        (self.backend2_dir / "duplicate").write_text("same")
        (self.backend2_dir / "early").write_text("old")
        since = time.monotonic_ns() // 1000

        def late(path):
            if not release.wait(4):
                raise AssertionError("first listing waited for the slow member")
            return original(path)

        def poll(directory=b"/", **cursor):
            request = {
                "command": "desktop.additions.v1",
                "mount_hex": os.fsencode(mount).hex(),
                "directory_hex": directory.hex(),
                **cursor,
            }
            return request_control_payload(self.cache_dir, json.dumps(request).encode(), 2)

        streaming.init()
        try:
            with patch.object(late_member, "listdir_attrs", side_effect=late):
                try:
                    self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "duplicate", "early"})
                    self.assertEqual(poll(since_us=since)["added"], [])
                finally:
                    release.set()
                result = {}

                def delivered():
                    result.update(poll(since_us=since))
                    return bool(result["added"])

                self.assertTrue(self._wait_for(delivered))
                self.assertEqual(result["status"], "ok")
                self.assertEqual(result["generation"].encode("ascii"),
                                 self.fs.getxattr("/", DESKTOP_GENERATION_XATTR))
                self.assertEqual(result["added"], [b"late".hex()])
                self.assertIn("late", self.fs.readdir("/", 0))
                self.assertEqual(self.fs.getattr("/late")["st_size"], 3)
                self.assertEqual(poll(b"/different", since_us=since)["added"], [])
                self.assertEqual(poll(generation=result["generation"],
                                      after=result["through"])["added"], [])
                self.assertEqual(poll(generation="0" * 32, after=0)["status"],
                                 "generation-changed")

                namespace.invalidate_dir_cache_entry("/")
                invalidated = poll(since_us=since)
                self.assertEqual((invalidated["status"], invalidated["added"]), ("gap", []))
        finally:
            streaming.destroy()

    def test_desktop_replay_rejects_a_plain_name_after_hash_conflict(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        since = time.monotonic_ns() // 1000
        request = {
            "mount_hex": os.fsencode(mount).hex(),
            "directory_hex": b"/".hex(),
            "since_us": since,
        }
        third = self.temp_dir / "third"
        third.mkdir()
        self.backends["backend3"] = LocalBackend("backend3", str(third))
        (self.backend2_dir / "late").write_bytes(b"one")
        (third / "late").write_bytes(b"two")
        release_second = threading.Event()
        release_third = threading.Event()

        def held(gate, operation):
            def listdir(path):
                self.assertTrue(gate.wait(4), "directory member was not released")
                return operation(path)
            return listdir

        with patch.object(namespace, "_schedule_directory_checksums", return_value={}), \
                patch.object(self.backends["backend2"], "listdir_attrs",
                             side_effect=held(release_second, self.backends["backend2"].listdir_attrs)), \
                patch.object(self.backends["backend3"], "listdir_attrs",
                             side_effect=held(release_third, self.backends["backend3"].listdir_attrs)):
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", ".."})
                release_second.set()
                self.assertTrue(self._wait_for(lambda: namespace.poll_desktop_additions(request)["added"]))
            finally:
                release_second.set()
                release_third.set()
            self.assertTrue(self._wait_for(lambda: not namespace._first_publications))

        initial = namespace.poll_desktop_additions(request)
        self.assertEqual((initial["status"], initial["added"]), ("ok", [b"late".hex()]))
        snapshot_request = {
            "mount_hex": request["mount_hex"], "directory_hex": request["directory_hex"],
            "generation": initial["generation"], "revision": 0,
        }
        original_view = namespace.poll_desktop_additions(snapshot_request)
        self.assertEqual(original_view["status"], "ok")
        self.assertEqual([name for name, _ in original_view["entries"]], [b"late".hex()])
        with self.fs._checksum_lock:
            for member, digest in (("backend2", "aa"), ("backend3", "bb")):
                self.fs._checksum_records[("/late", member)] = ChecksumRecord(
                    checksum=digest, timestamp=time.time(),
                )

        self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "late.backend2", "late.backend3"})
        replay = namespace.poll_desktop_additions(request)
        self.assertEqual((replay["status"], replay["added"]), ("gap", []))
        snapshot_replay = namespace.poll_desktop_additions(snapshot_request)
        self.assertEqual(snapshot_replay["status"], "ok")
        self.assertEqual(snapshot_replay["revision"], original_view["revision"])
        self.assertEqual(
            {name for name, _ in snapshot_replay["entries"]},
            {b"late.backend2".hex(), b"late.backend3".hex()},
        )

    def test_desktop_generation_is_virtual_at_the_enabled_mount_root(self):
        key = DESKTOP_GENERATION_XATTR
        namespace = self.fs.namespace
        os.setxattr(self.cache_dir, key, b"untrusted backing attribute")
        self.assertNotIn(key, self.fs.listxattr("/"))
        with self.assertRaises(FuseOSError) as disabled:
            self.fs.getxattr("/", key)
        self.assertEqual(errno.ENODATA, disabled.exception.errno)

        desktop = namespace.desktop_additions = DesktopAdditions(self.temp_dir / "mount")
        generation = desktop.generation.encode("ascii")
        self.assertIn(key, self.fs.listxattr("/"))
        self.assertEqual(generation, self.fs.getxattr("/", key))
        with self.assertRaises(FuseOSError) as child:
            self.fs.getxattr("/child", key)
        self.assertEqual(errno.ENODATA, child.exception.errno)
        with self.assertRaises(FuseOSError) as write:
            self.fs.setxattr("/", key, b"replaced", 0)
        self.assertEqual(errno.EPERM, write.exception.errno)
        with self.assertRaises(FuseOSError) as remove:
            self.fs.removexattr("/", key)
        self.assertEqual(errno.EPERM, remove.exception.errno)
        self.assertEqual(generation, self.fs.getxattr("/", key))

    def test_unsubscribable_directory_can_leave_other_rows_replayable(self):
        journal = DesktopAdditions("/mount")
        since = time.monotonic_ns() // 1000
        journal.record("/known", 1, {"item"})
        long_path = "/" + "/".join(["d" * 64] * 13)
        journal.record(long_path, 2, {f"new-{index}" for index in range(129)})
        result = journal.poll({
            "mount_hex": b"/mount".hex(), "directory_hex": b"/known".hex(),
            "since_us": since,
        }, lambda path, revision, name: True)
        self.assertEqual((result["status"], result["added"]), ("ok", [b"item".hex()]))

    def test_desktop_journal_explicitly_degrades_on_overflow(self):
        journal = DesktopAdditions("/mount")
        request = {"mount_hex": b"/mount".hex(), "directory_hex": b"/".hex()}
        since = time.monotonic_ns() // 1000
        journal.record("/", 1, {str(i) for i in range(129)})
        current = lambda path, revision, name: True
        result = journal.poll({**request, "since_us": since}, current)
        self.assertEqual((result["status"], result["added"]), ("gap", []))
        result = journal.poll({**request, "generation": journal.generation, "after": 0}, current)
        self.assertEqual((result["status"], result["added"]), ("gap", []))

    def test_progressive_concurrent_readers_share_each_member_observation(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        (self.backend1_dir / "first").touch()
        (self.backend2_dir / "second").touch()
        directory = self.temp_dir / "third"
        directory.mkdir()
        (directory / "third").touch()
        self.backends["backend3"] = LocalBackend("backend3", str(directory))
        gates = {name: threading.Event() for name in self.backends}
        started = threading.Barrier(len(gates) + 1)
        calls = []
        calls_lock = threading.Lock()

        def gated(member, original):
            def read(path):
                with calls_lock:
                    calls.append(member)
                started.wait(timeout=3)
                gates[member].wait(4)
                return original(path)
            return read

        for member, backend in self.backends.items():
            backend.listdir_attrs = gated(member, backend.listdir_attrs)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as readers:
            first = readers.submit(self.fs.readdir, "/", 0)
            try:
                started.wait(timeout=3)
                second = readers.submit(self.fs.readdir, "/", 0)
                gates["backend3"].set()
                self.assertEqual(set(first.result(2)), {".", "..", "third"})
                self.assertEqual(set(second.result(2)), {".", "..", "third"})
                gates["backend1"].set()
                self.assertTrue(self._wait_for(lambda: "first" in self.fs.readdir("/", 0)))
                self.assertNotIn("second", self.fs.readdir("/", 0))
            finally:
                for gate in gates.values():
                    gate.set()
            self.assertTrue(self._wait_for(lambda: "second" in self.fs.readdir("/", 0)))
            self.assertCountEqual(calls, self.backends)

    def test_progressive_cold_lookup_claims_scan_before_starting_member_work(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        original = namespace._progressive_readdir

        def before_member_work(*args):
            # The initial cache miss and in-flight registration must be
            # indivisible. A second caller can arrive before member work starts.
            with namespace.listing_lock:
                self.assertIn("/", namespace._first_publications)
            return original(*args)

        with patch.object(namespace, "_progressive_readdir", side_effect=before_member_work):
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", ".."})
        self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))

    def test_progressive_empty_success_and_late_invalidation(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        (self.backend2_dir / "removed").touch()
        captured = threading.Event()
        release = threading.Event()
        original = self.backends["backend2"].listdir_attrs

        def stale(path):
            answer = original(path)
            captured.set()
            release.wait(4)
            return answer

        with patch.object(self.backends["backend2"], "listdir_attrs", side_effect=stale):
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", ".."})
                self.assertTrue(captured.wait(2))
                (self.backend2_dir / "removed").unlink()
                namespace.invalidate_dir_cache_entry("/")
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertNotIn("/", namespace.readdir_snapshot)
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", ".."})
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertNotIn("removed", self.fs.readdir("/", 0))

    def test_progressive_failed_member_does_not_win_the_race(self):
        self.fs.namespace.progressive_listings = True
        failed = threading.Event()
        original = self.backends["backend2"].listdir_attrs
        (self.backend2_dir / "healthy").touch()

        def fail(path):
            failed.set()
            raise OSError(errno.EIO, "fixture")

        def succeed(path):
            self.assertTrue(failed.wait(2))
            return original(path)

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=fail), \
             patch.object(self.backends["backend2"], "listdir_attrs", side_effect=succeed):
            self.assertIn("healthy", self.fs.readdir("/", 0))
            self.assertTrue(self._wait_for(lambda: not self.fs.namespace._listings_in_flight))

    def test_progressive_retries_fresh_partial_listing_only_after_peer_is_reachable(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.refresh_member_timeout = 0
        peer = self.backends["backend2"]
        (self.backend1_dir / "healthy").touch()

        with patch.object(peer, "listdir_attrs", side_effect=ConnectionError):
            self.assertIn("healthy", self.fs.readdir("/", 0))
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))

        peer.set_available(False)
        with patch.object(namespace, "_schedule_refresh") as refresh:
            self.assertIn("healthy", self.fs.readdir("/", 0))
            refresh.assert_not_called()
            peer.set_available(True)
            self.assertIn("healthy", self.fs.readdir("/", 0))
            refresh.assert_called_once_with("/")

    def test_progressive_new_publication_does_not_renew_an_old_member_miss(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.negative_window = 10
        self.fs.readdir("/", 0)
        self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))

        with namespace.listing_lock:
            listing = namespace.entry_attrs["/"]
            observation = listing.member_observations["backend1"]
            listing.member_observations["backend1"] = _Observation(
                observation.started_at - 11, observation.finished_at - 11,
            )
        path = "/unknown.txt"
        resolved = namespace.resolve_path(path)
        self.assertEqual(namespace.read_source_hints(resolved), ({}, {"backend2"}))
        # The aged miss was captured before this write, while the union is
        # still recently published. Test kernel lookup, not just its hints.
        (self.backend1_dir / "unknown.txt").write_text("arrived after listing")
        self.assertEqual(self.fs.getattr(path)["st_size"], len("arrived after listing"))

    def test_progressive_preserves_size_split_while_holder_is_pending_or_failed(self):
        namespace = self.fs.namespace
        (self.backend1_dir / "split").write_bytes(b"first")
        (self.backend2_dir / "split").write_bytes(b"second copy")
        expected = {".", "..", "split.backend1", "split.backend2"}
        self.assertEqual(set(self.fs.readdir("/", 0)), expected)
        namespace.progressive_listings = True
        with namespace.listing_lock:
            namespace.readdir_snapshot.pop("/")

        entered, release = threading.Event(), threading.Event()

        def fail_after_first_publication(path):
            entered.set()
            if not release.wait(5):
                raise AssertionError("the first publication waited for the peer")
            raise OSError(errno.EIO, "fixture failure")

        with patch.object(self.backends["backend2"], "listdir_attrs",
                          side_effect=fail_after_first_publication):
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), expected)
                self.assertTrue(entered.wait(2))
                self.assertIsNone(namespace.listed_member_attrs(
                    namespace.resolve_path("/split.backend2"), "backend2", 0))
                present, missing = namespace.read_source_hints(namespace.resolve_path("/absent"))
                self.assertEqual(present, {})
                self.assertEqual(missing, {"backend1"})
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(set(self.fs.readdir("/", 0)), expected)

    def test_progressive_discarded_first_publication_is_replaced(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        (self.backend1_dir / "old").touch()
        (self.backend2_dir / "obsolete").touch()
        entered, release = threading.Event(), threading.Event()
        original = self.backends["backend2"].listdir_attrs

        def hold_peer(path):
            entered.set()
            if not release.wait(5):
                raise AssertionError("the replacement waited for the peer")
            return original(path)

        with patch.object(self.backends["backend2"], "listdir_attrs", side_effect=hold_peer) as peer:
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "old"})
                self.assertTrue(entered.wait(2))
                (self.backend1_dir / "old").unlink()
                (self.backend2_dir / "obsolete").unlink()
                (self.backend2_dir / "recovered").touch()
                for name in ("new", "newer"):
                    (self.backend1_dir / name).touch()
                    with namespace.listing_lock:
                        # Warm cache-first reads may replay a committed view.
                        # When that view was discarded, its completed Future
                        # must not answer the fresh request.
                        namespace.readdir_snapshot.pop("/")
                    self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", name})
                    (self.backend1_dir / name).unlink()
                self.assertEqual(peer.call_count, 1)
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(peer.call_count, 1)
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "newer", "recovered"})
            with namespace.listing_lock:
                namespace.readdir_snapshot.pop("/")
            self.fs.readdir("/", 0)
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "recovered"})
            self.assertEqual(peer.call_count, 2)

    def test_progressive_takeover_keeps_peer_completion_during_local_listing(self):
        for invalidate in (False, True):
            with self.subTest(invalidate=invalidate):
                self._peer_completes_during_local_listing(invalidate)

    def _peer_completes_during_local_listing(self, invalidate):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.invalidate_dir_cache_entry("/")
        old = self.backend1_dir / "old"
        new = self.backend1_dir / "new"
        late = self.backend2_dir / "late"
        old.touch()
        late.touch()
        peer_entered, release_peer, local_entered, release_local = (
            threading.Event() for _ in range(4))
        read_peer = self.backends["backend2"].listdir_attrs
        read_local = namespace._local_listing

        def peer_listing(path):
            if peer_entered.is_set():
                raise ConnectionError("peer became unavailable")
            result = read_peer(path)
            peer_entered.set()
            self.assertTrue(release_peer.wait(5))
            return result

        def hold_local(path):
            local_entered.set()
            self.assertTrue(release_local.wait(5))
            return read_local(path)

        with patch.object(self.backends["backend2"], "listdir_attrs",
                          side_effect=peer_listing) as peer, \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as caller:
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "old"})
                self.assertTrue(peer_entered.wait(2))
                old.unlink()
                new.touch()
                with namespace.listing_lock:
                    namespace.readdir_snapshot.pop("/")
                with patch.object(namespace, "_local_listing", side_effect=hold_local):
                    replacement = caller.submit(self.fs.readdir, "/", 0)
                    self.assertTrue(local_entered.wait(2))
                    release_peer.set()
                    # Wait for the done callback to forward B while the
                    # replacement is still in its local directory read.
                    namespace._listing_executor("backend2", foreground=True).submit(
                        lambda: None).result(2)
                    if invalidate:
                        late.unlink()
                        namespace.invalidate_dir_cache_entry("/")
                    release_local.set()
                    result = set(replacement.result(2))
                self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
                if invalidate:
                    self.assertEqual(result, {".", "..", "new"})
                    self.assertEqual(set(self.fs.readdir("/", 0)), result)
                    self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
                    self.assertEqual(peer.call_count, 2)
                else:
                    self.assertEqual(peer.call_count, 1)
                    self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "new", "late"})
            finally:
                release_peer.set()
                release_local.set()
                new.unlink(missing_ok=True)
                late.unlink(missing_ok=True)

    def test_progressive_discarded_read_shares_background_member(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.readdir_snapshot_ttl = 10
        namespace.listing_max_stale = 20
        self.fs.readdir("/", 0)
        self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
        blocked, release, peer_done = (threading.Event() for _ in range(3))
        first = self.backends["backend1"]
        second = self.backends["backend2"]
        original = first.listdir_attrs
        second_original = second.listdir_attrs

        def hold(path):
            blocked.set()
            if not release.wait(5):
                raise AssertionError("fixture did not release the background listing")
            return original(path)

        def available(path):
            result = second_original(path)
            peer_done.set()
            return result

        with patch.object(first, "listdir_attrs", side_effect=hold) as held, \
             patch.object(second, "listdir_attrs", side_effect=available) as healthy:
            try:
                with namespace.listing_lock:
                    at, entries = namespace.readdir_snapshot["/"]
                    namespace.readdir_snapshot["/"] = (at - 15, entries)
                self.fs.readdir("/", 0)
                self.assertTrue(blocked.wait(2))
                self.assertTrue(peer_done.wait(2))
                # Drain the second member's background executor before takeover.
                namespace._listing_executor("backend2").submit(lambda: None).result(2)
                (self.backend1_dir / "late").touch()
                for expected_calls, name in enumerate(("fresh", "fresher"), start=2):
                    (self.backend2_dir / name).touch()
                    with namespace.listing_lock:
                        namespace.readdir_snapshot.pop("/")
                    self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", name})
                    self.assertEqual(held.call_count, 1)
                    self.assertEqual(healthy.call_count, expected_calls)
                    (self.backend2_dir / name).unlink()
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(held.call_count, 1)
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "fresher", "late"})

    def test_progressive_late_member_publishes_across_expiry(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.readdir_snapshot_ttl = 10
        namespace.listing_max_stale = 20
        (self.backend1_dir / "old").touch()
        blocked, release = threading.Event(), threading.Event()
        peer = self.backends["backend2"]
        original = peer.listdir_attrs
        elapsed = 0

        def hold(path):
            blocked.set()
            if not release.wait(5):
                raise AssertionError("fixture did not release the late listing")
            return original(path)

        with patch("storage.namespace.time", wraps=time) as clock, \
             patch.object(peer, "listdir_attrs", side_effect=hold) as held:
            clock.monotonic.side_effect = lambda: time.monotonic() + elapsed
            try:
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "old"})
                self.assertTrue(blocked.wait(2))
                (self.backend1_dir / "old").unlink()
                (self.backend1_dir / "new").touch()
                (self.backend2_dir / "late").touch()
                elapsed = 30
                with namespace.listing_lock:
                    namespace.readdir_snapshot.pop("/")
                self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "new"})
                elapsed = 60
            finally:
                release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(held.call_count, 1)
            with namespace.listing_lock:
                self.assertEqual(set(namespace.readdir_snapshot["/"][1]),
                                 {".", "..", "new", "late"})
            self.assertEqual(set(self.fs.readdir("/", 0)), {".", "..", "new", "late"})
            self.assertEqual(held.call_count, 1)

    def test_progressive_total_outage_serves_local_and_last_known_names(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        # Force each scan through the member path while keeping its previous
        # positive observations available for failure fallback.
        namespace.readdir_snapshot_ttl = 0
        (self.backend1_dir / "retained").touch()
        handle = self.fs.create("/dirty", 0o600)
        try:
            self.fs.write("/dirty", b"local bytes", 0, handle)
        finally:
            self.fs.release("/dirty", handle)
        self.fs.readdir("/", 0)
        self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
        self.assertIn("retained", self.fs._dir_cache["/"]["backend1"])

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=TimeoutError), \
             patch.object(self.backends["backend2"], "listdir_attrs", side_effect=ConnectionError):
            self.assertCountEqual(self.fs.readdir("/", 0), [".", "..", "dirty", "retained"])
            self.assertCountEqual(self.fs.readdir("/cold", 0), [".", ".."])
        self.assertEqual((self.cache_dir / "dirty").read_bytes(), b"local bytes")

    def test_a_newer_member_miss_displaces_an_older_stat_memo_while_its_peer_lists(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        old = self.backend1_dir / "memo.txt"
        old.write_bytes(b"old")
        (self.backend2_dir / "memo.txt").write_bytes(b"healthy peer")
        peer_entered, peer_release = threading.Event(), threading.Event()
        queue_release = threading.Event()
        first = self.backends["backend1"]
        second = self.backends["backend2"]
        original = second.listdir_attrs

        def held_listing(path):
            peer_entered.set()
            if not peer_release.wait(10):
                raise TimeoutError("test did not release the second listing")
            return original(path)

        # Occupy the first member's only listing worker. The directory scan
        # starts before getattr, while this member call runs after unlink.
        with patch.object(first, "listing_concurrency", return_value=1):
            worker = namespace._listing_executor("backend1", foreground=True)
        worker.submit(queue_release.wait, 10)
        with patch.object(second, "listdir_attrs", side_effect=held_listing), \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as caller:
            scan = caller.submit(self.fs.readdir, "/", 0)
            try:
                self.assertTrue(peer_entered.wait(2))
                self.assertEqual(self.fs.getattr("/memo.txt")["st_size"], 3)
                old.unlink()
                queue_release.set()
                self.assertCountEqual(scan.result(timeout=2), [".", ".."])
                with patch.object(first, "lstat", wraps=first.lstat) as stale_source:
                    self.assertEqual(self.fs.getattr("/memo.txt")["st_size"], len(b"healthy peer"))
                    stale_source.assert_not_called()
            finally:
                queue_release.set()
                peer_release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))

    def test_kernel_lookup_cannot_validate_old_stat_with_new_memos_evidence(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        path = "/coherent.txt"
        member_file = self.backend1_dir / "coherent.txt"
        member_file.write_bytes(b"old")
        self.assertEqual(self.fs.getattr(path)["st_size"], 3)
        member_file.unlink()
        with patch.object(self.backends["backend2"], "listdir_attrs", side_effect=ConnectionError):
            self.fs.readdir("/", 0)
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
        member_file.write_bytes(b"new verified content")

        old = namespace._stat_memo[path][None]
        real_hints = namespace.read_source_hints

        def publish_new_stat():
            now = time.monotonic()
            attrs = dict(old.attrs, st_size=member_file.stat().st_size)
            namespace._stat_memo_put(path, None, attrs, namespace._stat_epoch,
                                      _Observation(now, now), "backend1")

        def publish_before_separate_hint_read(resolved):
            publish_new_stat()
            return real_hints(resolved)

        # An independent hint read let a concurrent stat validate older
        # bytes. One coherent read may still answer the earlier genuine
        # miss before the new stat commits. It cannot return the old size.
        with patch.object(namespace, "read_source_hints", side_effect=publish_before_separate_hint_read):
            try:
                attrs = self.fs.getattr(path)
            except FuseOSError as exc:
                self.assertEqual(exc.errno, errno.ENOENT)
            else:
                self.assertEqual(attrs["st_size"], len(b"new verified content"))

        publish_new_stat()
        self.assertEqual(self.fs.getattr(path)["st_size"], len(b"new verified content"))

    def test_overlapping_member_miss_and_stat_force_lookup_and_stream_probes(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.negative_window = 60
        first, second = self.backends.values()
        path = "/memo.txt"
        member_file = self.backend1_dir / "memo.txt"
        member_file.write_bytes(b"initial copy")
        peer_file = self.backend2_dir / "memo.txt"
        peer_file.write_bytes(b"peer copy")
        enumeration_waiting, enumerate_now = threading.Event(), threading.Event()
        peer_waiting, release_peer = threading.Event(), threading.Event()
        original_first, original_second = first.listdir_attrs, second.listdir_attrs

        def wait_for_lease(path):
            enumeration_waiting.set()
            if not enumerate_now.wait(5):
                raise TimeoutError("test did not release bulk admission")
            return original_first(path)

        def wait_for_peer(path):
            peer_waiting.set()
            if not release_peer.wait(5):
                raise TimeoutError("test did not release the peer listing")
            return original_second(path)

        with patch.object(first, "listdir_attrs", side_effect=wait_for_lease), \
             patch.object(second, "listdir_attrs", side_effect=wait_for_peer), \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as caller:
            scan = caller.submit(self.fs.readdir, "/", 0)
            try:
                self.assertTrue(enumeration_waiting.wait(2))
                self.assertTrue(peer_waiting.wait(2))
                self.assertEqual(self.fs.getattr(path)["st_size"], len(b"initial copy"))
                member_file.unlink()
                enumerate_now.set()
                self.assertCountEqual(scan.result(timeout=2), [".", ".."])

                with patch.object(first, "stat", wraps=first.stat) as stream_probe:
                    self.assertIs(self.fs._select_stream_source(path).backend, second)
                    stream_probe.assert_called_once_with(path)

                peer_file.unlink()
                with patch.object(first, "is_available", return_value=False):
                    with self.assertRaises(FuseOSError) as outage:
                        self.fs.getattr(path)
                    self.assertEqual(outage.exception.errno, errno.EHOSTUNREACH)
                peer_file.write_bytes(b"peer copy")

                with patch.object(first, "lstat", wraps=first.lstat) as lookup_probe:
                    self.assertEqual(self.fs.getattr(path)["st_size"], len(b"peer copy"))
                    lookup_probe.assert_called_once_with(path)
            finally:
                enumerate_now.set()
                release_peer.set()
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))

    def test_overlapping_member_miss_does_not_skip_a_newly_arrived_copy(self):
        namespace = self.fs.namespace
        namespace.negative_window = 60
        first = self.backends["backend1"]
        path = "/new.txt"
        stat_waiting, allow_stat = threading.Event(), threading.Event()
        original = first.lstat

        def wait_for_lease(path):
            stat_waiting.set()
            if not allow_stat.wait(5):
                raise TimeoutError("test did not release stat admission")
            return original(path)

        with patch.object(first, "lstat", side_effect=wait_for_lease), \
             concurrent.futures.ThreadPoolExecutor(max_workers=1) as caller:
            lookup = caller.submit(self.fs.getattr, path)
            try:
                self.assertTrue(stat_waiting.wait(2))
                self.assertCountEqual(self.fs.readdir("/", 0), [".", ".."])
                (self.backend1_dir / "new.txt").write_bytes(b"new copy")
                allow_stat.set()
                self.assertEqual(lookup.result(timeout=2)["st_size"], len(b"new copy"))
            finally:
                allow_stat.set()

        with patch.object(first, "stat", wraps=first.stat) as stream_probe:
            self.assertIs(self.fs._select_stream_source(path).backend, first)
            stream_probe.assert_called_once_with(path)
        with patch.object(first, "lstat", wraps=first.lstat) as lookup_probe:
            self.assertEqual(self.fs.getattr(path)["st_size"], len(b"new copy"))
            lookup_probe.assert_called_once_with(path)

    def test_readdir_falls_back_to_last_known_on_error(self):
        # Prime cache with successful listing
        (self.backend1_dir / "primed.txt").write_text("data")
        list(self.fs.readdir('/', None))

        # Simulate backend failure on subsequent calls
        original = self.backends['backend1'].listdir
        def _failing(_path):
            raise RuntimeError("backend offline")
        self.backends['backend1'].listdir = _failing

        entries = set(self.fs.readdir('/', None))
        self.assertIn('primed.txt', entries)

        # Restore for cleanliness
        self.backends['backend1'].listdir = original

    def test_readdir_uses_recent_snapshot_for_bursty_calls(self):
        (self.backend1_dir / "snap.txt").write_text("data")
        entries = set(self.fs.readdir('/', None))
        self.assertIn('snap.txt', entries)

        with patch.object(self.backends['backend1'], 'listdir_attrs', side_effect=RuntimeError('should not be called')):
            snap_entries = set(self.fs.readdir('/', None))
        self.assertIn('snap.txt', snap_entries)


    def test_getattr_remote_only_file(self):
        content = "hello"
        (self.backend1_dir / "remote.txt").write_text(content)

        attrs = self.fs.getattr('/remote.txt')
        self.assertTrue(stat.S_ISREG(attrs['st_mode']))
        self.assertEqual(attrs['st_size'], len(content))
        self.assertNotEqual(attrs['st_mtime'], 0)
        self.assertNotEqual(attrs['st_uid'], 0)

    def test_getattr_remote_only_directory(self):
        (self.backend2_dir / "subdir").mkdir()

        attrs = self.fs.getattr('/subdir')
        self.assertTrue(stat.S_ISDIR(attrs['st_mode']))

    def test_getattr_skips_unavailable_backend(self):
        content = "from-backend2"
        (self.backend2_dir / "fast.txt").write_text(content)

        self.backends["backend1"].set_available(False)

        with patch.object(self.backends["backend1"], "stat", side_effect=AssertionError("unavailable backend should not be probed")):
            attrs = self.fs.getattr('/fast.txt')

        self.assertEqual(attrs['st_size'], len(content))

    def test_getattr_targeted_unavailable_backend_returns_hostunreach(self):
        self.backends["backend1"].set_available(False)

        with self.assertRaises(FuseOSError) as ctx:
            self.fs.getattr('/missing.backend1')

        self.assertEqual(ctx.exception.errno, errno.EHOSTUNREACH)

    def test_readdir_probes_backend_even_if_marked_unavailable(self):
        self.backends["backend1"].set_available(False)
        (self.backend1_dir / "recover.txt").write_text("data")

        entries = set(self.fs.readdir('/', None))

        self.assertIn("recover.txt", entries)

    def test_readdir_thread_safety(self):
        (self.backend1_dir / "threaded.txt").write_text("data")

        def worker():
            list(self.fs.readdir('/', None))

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def test_readdir_prefers_listdir_attrs_when_available(self):
        (self.backend1_dir / "attrs.txt").write_text("data")

        with patch.object(self.backends["backend1"], "listdir", side_effect=RuntimeError("listdir should not be used")):
            entries = set(self.fs.readdir('/', None))

        self.assertIn("attrs.txt", entries)

    def test_readdir_schedules_checksums_only_for_collisions(self):
        (self.backend1_dir / "left.txt").write_text("left")
        (self.backend2_dir / "right.txt").write_text("right")

        with patch.object(self.fs, "_schedule_checksum_task") as schedule_task:
            list(self.fs.readdir('/', None))
        schedule_task.assert_not_called()

        # A different size is a conflict without hashing.
        (self.backend2_dir / "left.txt").write_text("same-name")
        self.fs._invalidate_dir_cache_entry('/')
        with patch.object(self.fs, "_schedule_checksum_task") as schedule_task:
            self.assertIn("left.txt.backend2", set(self.fs.readdir('/', None)))
        schedule_task.assert_not_called()

        # The same size proves nothing: both copies are hashed.
        (self.backend2_dir / "left.txt").write_text("lift")
        self.fs._invalidate_dir_cache_entry('/')
        with patch.object(self.fs, "_schedule_checksum_task") as schedule_task:
            self.assertIn("left.txt", set(self.fs.readdir('/', None)))
        self.assertEqual(schedule_task.call_count, 2)

    def test_getattr_after_readdir_uses_listing_attrs(self):
        (self.backend1_dir / "listed.txt").write_text("listed")
        (self.backend2_dir / "listeddir").mkdir()
        list(self.fs.readdir('/', None))

        with patch.object(self.backends["backend1"], "stat", side_effect=AssertionError("listed entry was probed")), \
                patch.object(self.backends["backend2"], "stat", side_effect=AssertionError("listed entry was probed")):
            file_attrs = self.fs.getattr('/listed.txt')
            dir_attrs = self.fs.getattr('/listeddir')

        self.assertTrue(stat.S_ISREG(file_attrs['st_mode']))
        self.assertEqual(file_attrs['st_size'], len("listed"))
        self.assertEqual(file_attrs['st_mtime'], (self.backend1_dir / "listed.txt").stat().st_mtime)
        self.assertTrue(stat.S_ISDIR(dir_attrs['st_mode']))

    def test_source_hints_keep_newer_listed_type_over_an_old_stat(self):
        path = "/changed-type"
        member_path = self.backend2_dir / path[1:]
        member_path.touch()
        self.assertTrue(stat.S_ISREG(self.fs.getattr(path)["st_mode"]))
        member_path.unlink()
        member_path.symlink_to("elsewhere")
        self.assertIn(path[1:], self.fs.readdir("/", 0))

        namespace = self.fs.namespace
        present, missing = namespace.read_source_hints(namespace.resolve_path(path))
        self.assertEqual(set(present), {"backend2"})
        self.assertTrue(stat.S_ISLNK(present["backend2"]))
        self.assertEqual(missing, {"backend1"})

    def test_getattr_listing_attrs_follow_member_order(self):
        (self.backend1_dir / "both.txt").write_text("one")
        (self.backend2_dir / "both.txt").write_text("second member")
        list(self.fs.readdir('/', None))

        self.assertEqual(self.fs.getattr('/both.txt')['st_size'], len("one"))
        self.assertEqual(self.fs.getattr('/both.txt.backend2')['st_size'], len("second member"))

        self.backends["backend1"].set_available(False)
        self.assertEqual(self.fs.getattr('/both.txt')['st_size'], len("second member"))

    def test_getattr_refreshes_after_serving_expired_attributes(self):
        self.fs.namespace.readdir_snapshot_ttl = 0.05
        self.fs.namespace.listing_max_stale = 0.05
        (self.backend1_dir / "aging.txt").write_text("old")
        list(self.fs.readdir('/', None))
        (self.backend1_dir / "aging.txt").write_text("newer bytes")
        time.sleep(0.1)

        self.assertEqual(self.fs.getattr('/aging.txt')['st_size'], len("old"))
        self._wait_refreshed()
        self.assertEqual(self.fs.getattr('/aging.txt')['st_size'], len("newer bytes"))

    def test_getattr_probes_members_after_invalidation(self):
        (self.backend1_dir / "sub").mkdir()
        (self.backend1_dir / "sub" / "f.txt").write_text("old")
        list(self.fs.readdir('/sub', None))
        (self.backend1_dir / "sub" / "f.txt").write_text("newer bytes")

        self.fs._invalidate_dir_cache_entry('/sub/f.txt')
        self.assertEqual(self.fs.getattr('/sub/f.txt')['st_size'], len("newer bytes"))

    def test_getattr_answers_unlisted_name_from_fresh_listing(self):
        # Ruling oq-listing-negative-lookup A: a name no available member
        # listed in a fresh listing does not exist; no member is asked. A
        # file added on a member behind the mount stays invisible until the
        # listing is no longer fresh.
        list(self.fs.readdir('/', None))
        (self.backend2_dir / "late.txt").write_text("late")

        with patch.object(self.backends["backend1"], "stat", side_effect=AssertionError("probed")), \
                patch.object(self.backends["backend2"], "stat", side_effect=AssertionError("probed")):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.getattr('/late.txt')
        self.assertEqual(raised.exception.errno, errno.ENOENT)

    def test_getattr_probes_unlisted_name_once_listing_is_stale(self):
        self.fs.namespace.readdir_snapshot_ttl = 0.05
        list(self.fs.readdir('/', None))
        (self.backend2_dir / "late.txt").write_text("late")
        time.sleep(0.1)

        self.assertEqual(self.fs.getattr('/late.txt')['st_size'], len("late"))

    def test_getattr_probes_unlisted_name_when_a_member_listing_failed(self):
        (self.backend1_dir / "primed.txt").write_text("p")
        list(self.fs.readdir('/', None))
        self.fs._readdir_snapshot.clear()
        (self.backend2_dir / "late.txt").write_text("late")
        with patch.object(self.backends["backend2"], "listdir_attrs", side_effect=RuntimeError("down")):
            list(self.fs.readdir('/', None))

        self.assertEqual(self.fs.getattr('/late.txt')['st_size'], len("late"))

    def test_getattr_probes_unlisted_name_when_a_member_listed_without_attrs(self):
        (self.backend2_dir / "late.txt").write_text("late")
        with patch.object(self.backends["backend2"], "listdir_attrs", return_value=None), \
                patch.object(self.backends["backend2"], "listdir", return_value=[]):
            list(self.fs.readdir('/', None))

        self.assertEqual(self.fs.getattr('/late.txt')['st_size'], len("late"))

    def test_getattr_unlisted_name_skips_unavailable_member(self):
        list(self.fs.readdir('/', None))
        self.backends["backend2"].set_available(False)
        with patch.object(self.backends["backend1"], "stat", side_effect=AssertionError("probed")):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.getattr('/late.txt')
        self.assertEqual(raised.exception.errno, errno.ENOENT)

    def test_getattr_keeps_source_loss_for_retained_name_without_attribute_view(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.readdir_snapshot_ttl = 10
        namespace.listing_max_stale = 20
        (self.backend2_dir / "known").mkdir()
        (self.backend1_dir / "other").mkdir()
        self.fs.readdir("/", 0)
        self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
        self.assertIn("known", self.fs.readdir("/", 0))
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/known"))

        # Warm cache-first views are retained past expiry. Exercise the
        # distinct fallback where only the known member names survive.
        with namespace.dir_cache_lock, namespace.listing_lock:
            namespace.entry_attrs.pop("/")
            namespace.readdir_snapshot.pop("/")
            namespace._view_inputs.pop("/")
        self.assertNotIn("/", namespace.entry_attrs)
        self.assertIn("known", self.fs._dir_cache["/"]["backend2"])

        self.backends["backend2"].set_available(False)
        with self.assertRaises(FuseOSError) as attr_error:
            self.fs.getattr("/known")
        self.assertEqual(attr_error.exception.errno, errno.EHOSTUNREACH)

    def test_getattr_keeps_source_loss_for_indexed_name_during_partial_outage(self):
        path = "/recorded.txt"
        now = time.time()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path=path, size=5, checksum="recorded", last_access=now,
            last_modified=now, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        self.fs.state_manager.add_file_location(FileLocation(
            virtual_path=path, backend_name="backend2", checksum="recorded",
            last_synced=now, is_cached=False,
        ))
        # This listing predates the holder getting the file.
        self.fs.readdir("/", None)
        (self.backend2_dir / path[1:]).write_text("bytes")
        self.backends["backend2"].set_available(False)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.getattr(path)
        self.assertEqual(raised.exception.errno, errno.EHOSTUNREACH)

    def test_getattr_probes_name_dropped_from_listing(self):
        # A dropped name is unknown, not absent: a file synced after the
        # listing and then evicted is on a member the listing never saw.
        list(self.fs.readdir('/', None))
        (self.backend1_dir / "synced.txt").write_text("synced")
        self.fs.namespace.forget_listed_attrs('/synced.txt')

        self.assertEqual(self.fs.getattr('/synced.txt')['st_size'], len("synced"))

    def test_xattr_handlers_do_not_follow_a_cached_link(self):
        # ditz cache-scans-follow-symlinks: an lsetxattr on a link through
        # the mount reaches setxattr with the link's path; it must not land
        # on the link's target (another cached file, or any host file).
        target = self.cache_dir / "target.txt"
        target.write_text("target")
        (self.cache_dir / "link").symlink_to("target.txt")
        with self.assertRaises(FuseOSError):
            self.fs.setxattr('/link', 'user.note', b'v', 0)
        self.assertNotIn('user.note', os.listxattr(str(target)))
        os.setxattr(str(target), 'user.kept', b'1')
        with self.assertRaises(FuseOSError):
            self.fs.removexattr('/link', 'user.kept')
        self.assertIn('user.kept', os.listxattr(str(target)))
        with self.assertRaises(FuseOSError):
            self.fs.getxattr('/link', 'user.kept')
        self.assertNotIn('user.kept', self.fs.listxattr('/link'))

    def test_chown_and_utimens_change_a_cached_link_not_its_target(self):
        # chown -h and touch -h reach the handlers with the link's path.
        target = self.cache_dir / "target.txt"
        target.write_text("target")
        os.utime(target, (1_000_000, 1_000_000))
        (self.cache_dir / "link").symlink_to("target.txt")
        self.fs.utimens('/link', (2_000_000, 2_000_000))
        self.assertEqual(os.stat(target).st_mtime, 1_000_000)
        self.assertEqual(os.lstat(self.cache_dir / "link").st_mtime, 2_000_000)
        with patch("storage.fs.os.chown") as chown:
            self.fs.chown('/link', os.getuid(), os.getgid())
        self.assertEqual(chown.call_args.kwargs, {"follow_symlinks": False})

    def test_cache_state_does_not_count_a_cached_link(self):
        (self.cache_dir / "target.txt").write_text("target")
        (self.cache_dir / "link").symlink_to("target.txt")
        payload = json.loads(self.fs.getxattr('/link', StorageFS.CACHE_STATE_XATTR))
        self.assertFalse(payload["cache_present"])
        self.assertEqual(payload["cache_size"], 0)

    def test_symlink_creates_a_cached_link_with_a_dirty_link_row(self):
        # fusepy passes the link path first; the target must exist.
        (self.backend1_dir / "target.txt").write_text("target")
        list(self.fs.readdir('/', None))
        with patch.object(self.fs.sync_manager, "queue_sync") as queue_sync:
            self.fs.symlink('/link', 'target.txt')
        self.assertEqual(os.readlink(self.cache_dir / "link"), "target.txt")
        self.assertFalse(os.path.lexists(self.cache_dir / "target.txt"))
        self.assertIn('link', self.fs.readdir('/', None))
        row = self.fs.state_manager.get_file_metadata('/link')
        self.assertEqual(row.link_target, "target.txt")
        self.assertEqual(row.sync_status, SyncStatus.DIRTY)
        self.assertGreater(row.dirty_generation, 0)
        queue_sync.assert_called_once_with('/link', priority=100)
        self.assertTrue(stat.S_ISLNK(self.fs.getattr('/link')['st_mode']))
        self.assertEqual(self.fs.readlink('/link'), "target.txt")

    def test_symlink_to_a_cached_only_target_or_a_directory(self):
        (self.cache_dir / "new.txt").write_text("not synced yet")
        (self.backend2_dir / "dir").mkdir()
        with patch.object(self.fs.sync_manager, "queue_sync"):
            self.fs.symlink('/a', 'new.txt')
            self.fs.symlink('/b', 'dir')
            self.fs.symlink('/dir/up', '../new.txt')
        self.assertEqual(self.fs.state_manager.get_file_metadata('/b').link_target, "dir")
        self.assertEqual(os.readlink(self.cache_dir / "dir" / "up"), "../new.txt")

    def test_refused_symlinks_are_eperm_and_leave_nothing(self):
        (self.backend1_dir / "target.txt").write_text("target")
        (self.backend1_dir / "sub").mkdir()
        cases = (('/abs', '/etc/passwd'),          # absolute
                 ('/esc', '../target.txt'),        # escapes the mount root
                 ('/sub/esc', '../../x'),
                 ('/dangling', 'missing.txt'),     # nothing there yet
                 ('/target.txt.backend1', 'x'))    # a conflict view's name
        for link, target in cases:
            with self.assertRaises(FuseOSError, msg=link) as raised:
                self.fs.symlink(link, target)
            self.assertEqual(raised.exception.errno, errno.EPERM, link)
            name = link.lstrip('/')
            self.assertFalse(os.path.lexists(self.cache_dir / name), link)
            self.assertIsNone(self.fs.state_manager.get_file_metadata(link), link)

    def test_symlink_through_a_link_is_eperm(self):
        # out is a member's link to a directory outside the mount: out/..
        # would climb from there, whatever the lexical path says.
        outside = self.temp_dir / "outside"
        (outside / "dir").mkdir(parents=True)
        (self.backend1_dir / "out").symlink_to(outside / "dir")
        (self.backend1_dir / "secret").write_text("in the mount")
        (self.cache_dir / "real").mkdir()
        (self.cache_dir / "real" / "f").write_text("x")
        (self.cache_dir / "dl").symlink_to("real")
        (self.cache_dir / "plain").write_text("a file")
        for target in ("out/../secret", "dl/f", "out/", "out/.", "plain/..", "dl/"):
            with self.assertRaises(FuseOSError, msg=target) as raised:
                self.fs.symlink('/link', target)
            self.assertEqual(raised.exception.errno, errno.EPERM, target)
            self.assertFalse(os.path.lexists(self.cache_dir / "link"))

    def test_symlink_over_a_stale_row_replaces_it(self):
        # A synced, evicted file later removed on its member outside the
        # mount leaves a row with a newer generation; the link must not be
        # merged into it (it would never sync as a link).
        (self.backend1_dir / "target.txt").write_text("target")
        now = time.time()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path='/x', size=5, checksum="old", last_access=now, last_modified=now,
            sync_status=SyncStatus.CLEAN, replica_count=1, recomputable=False,
            recompute_cmd=None, encrypted=False, encryption_key_id=None, dirty_generation=4,
        ))
        with patch.object(self.fs.sync_manager, "queue_sync"):
            self.fs.symlink('/x', 'target.txt')
        row = self.fs.state_manager.get_file_metadata('/x')
        self.assertEqual(row.link_target, "target.txt")
        self.assertEqual(row.sync_status, SyncStatus.DIRTY)
        self.assertEqual(self.fs.state_manager.get_file_locations('/x'), [])

    def test_symlink_with_a_member_down_cannot_prove_a_miss(self):
        (self.backend1_dir / "target.txt").write_text("target")
        self.backends["backend2"].set_available(False)
        # A target not found may be on the member that is down.
        with self.assertRaises(FuseOSError) as raised:
            self.fs.symlink('/other', 'maybe-on-backend2')
        self.assertEqual(raised.exception.errno, errno.EHOSTUNREACH)
        self.assertFalse(os.path.lexists(self.cache_dir / "other"))
        # A row at the name may describe a copy on that member: kept.
        now = time.time()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path='/kept', size=5, checksum="c", last_access=now, last_modified=now,
            sync_status=SyncStatus.CLEAN, replica_count=1, recomputable=False,
            recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        with self.assertRaises(FuseOSError) as raised:
            self.fs.symlink('/kept', 'target.txt')
        self.assertEqual(raised.exception.errno, errno.EEXIST)
        self.assertEqual(self.fs.state_manager.get_file_metadata('/kept').checksum, "c")
        # A free name is taken, as create takes it; sync settles a clash.
        with patch.object(self.fs.sync_manager, "queue_sync"):
            self.fs.symlink('/new', 'target.txt')
        self.assertEqual(os.readlink(self.cache_dir / "new"), "target.txt")

    def test_a_row_is_kept_when_a_member_cannot_answer(self):
        # getattr passes over a member whose lstat fails; that miss must not
        # drop the only record of the copy on it.
        (self.backend1_dir / "target.txt").write_text("target")
        now = time.time()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path='/x', size=5, checksum="c", last_access=now, last_modified=now,
            sync_status=SyncStatus.CLEAN, replica_count=1, recomputable=False,
            recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        member = self.backends["backend2"]
        with patch.object(member, "lstat", side_effect=OSError(errno.EIO, "io")):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.symlink('/x', 'target.txt')
        self.assertEqual(raised.exception.errno, errno.EEXIST)
        self.assertEqual(self.fs.state_manager.get_file_metadata('/x').checksum, "c")
        self.assertFalse(os.path.lexists(self.cache_dir / "x"))

    def test_a_refused_symlink_keeps_a_stale_row(self):
        now = time.time()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path='/x', size=5, checksum="c", last_access=now, last_modified=now,
            sync_status=SyncStatus.CLEAN, replica_count=1, recomputable=False,
            recompute_cmd=None, encrypted=False, encryption_key_id=None,
        ))
        with self.assertRaises(FuseOSError):
            self.fs.symlink('/x', 'missing.txt')
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata('/x'))

    def test_symlink_to_a_conflict_view_is_eperm(self):
        (self.backend1_dir / "f").write_text("one")
        with self.assertRaises(FuseOSError) as raised:
            self.fs.symlink('/link', 'f.backend1')
        self.assertEqual(raised.exception.errno, errno.EPERM)

    def test_symlink_over_an_existing_name_is_eexist(self):
        (self.backend1_dir / "target.txt").write_text("target")
        (self.backend2_dir / "taken").write_text("on a member only")
        with self.assertRaises(FuseOSError) as raised:
            self.fs.symlink('/taken', 'target.txt')
        self.assertEqual(raised.exception.errno, errno.EEXIST)
        self.assertFalse(os.path.lexists(self.cache_dir / "taken"))

    def test_symlink_row_failure_removes_the_cached_link(self):
        (self.backend1_dir / "target.txt").write_text("target")
        with patch.object(self.fs.state_manager, "set_file_metadata",
                          side_effect=sqlite3.OperationalError("disk I/O error")):
            with self.assertRaises(sqlite3.OperationalError):
                self.fs.symlink('/link', 'target.txt')
        self.assertFalse(os.path.lexists(self.cache_dir / "link"))

    def test_rename_of_a_link_to_a_directory_moves_the_link(self):
        (self.cache_dir / "dir").mkdir()
        (self.cache_dir / "dir" / "inside.txt").write_text("x")
        with patch.object(self.fs.sync_manager, "queue_sync"):
            self.fs.symlink('/link', 'dir')
            self.fs.rename('/link', '/moved')
        self.assertEqual(os.readlink(self.cache_dir / "moved"), "dir")
        self.assertTrue((self.cache_dir / "dir" / "inside.txt").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata('/link'))
        self.assertEqual(self.fs.state_manager.get_file_metadata('/moved').link_target, "dir")

    def test_getattr_reports_a_listed_member_symlink_as_a_link(self):
        # Listings are lstat: a member's link is listed as a link, and
        # getattr answers that without asking the member (whose stat may
        # follow it, as SSH's does).
        (self.backend1_dir / "target.txt").write_text("target")
        (self.backend1_dir / "link.txt").symlink_to("target.txt")
        list(self.fs.readdir('/', None))

        member = self.backends["backend1"]
        with patch.object(member, "stat", wraps=member.stat) as member_stat, \
                patch.object(member, "lstat", wraps=member.lstat) as member_lstat:
            attrs = self.fs.getattr('/link.txt')
        self.assertTrue(stat.S_ISLNK(attrs['st_mode']))
        self.assertEqual(attrs['st_size'], len("target.txt"))
        member_stat.assert_not_called()
        member_lstat.assert_not_called()

    def test_getattr_without_a_listing_lstats_the_member(self):
        # A member whose stat follows links (SSH) must still report the link.
        (self.backend1_dir / "target.txt").write_text("target")
        (self.backend1_dir / "link.txt").symlink_to("target.txt")
        member = self.backends["backend1"]
        following = os.stat(self.backend1_dir / "link.txt")
        with patch.object(member, "stat", return_value=following):
            attrs = self.fs.getattr('/link.txt')
        self.assertTrue(stat.S_ISLNK(attrs['st_mode']))

    def test_readlink_answers_a_link_only_on_a_member(self):
        (self.backend1_dir / "sub").mkdir()
        (self.backend1_dir / "sub" / "link.txt").symlink_to("../target.txt")
        self.assertEqual(self.fs.readlink('/sub/link.txt'), "../target.txt")
        # Nothing was fetched: the cache holds no copy of the link's target.
        self.assertFalse(os.path.lexists(self.cache_dir / "sub" / "link.txt"))

    def test_readlink_prefers_the_cached_link(self):
        (self.backend1_dir / "link.txt").symlink_to("member-target")
        (self.cache_dir / "link.txt").symlink_to("cached-target")
        self.assertEqual(self.fs.readlink('/link.txt'), "cached-target")

    def test_readlink_of_a_member_regular_file_is_einval(self):
        (self.backend1_dir / "plain.txt").write_text("x")
        with self.assertRaises(FuseOSError) as raised:
            self.fs.readlink('/plain.txt')
        self.assertEqual(raised.exception.errno, errno.EINVAL)

    def test_readlink_asks_members_in_getattr_order(self):
        # The first member holding the name decides, as for getattr.
        (self.backend1_dir / "name").write_text("a file here")
        (self.backend2_dir / "name").symlink_to("elsewhere")
        with self.assertRaises(FuseOSError) as raised:
            self.fs.readlink('/name')
        self.assertEqual(raised.exception.errno, errno.EINVAL)
        # A member without the name is passed over.
        (self.backend2_dir / "only2").symlink_to("there")
        self.assertEqual(self.fs.readlink('/only2'), "there")

    def test_readlink_of_a_conflict_view_asks_only_that_member(self):
        (self.backend1_dir / "name").symlink_to("one")
        (self.backend2_dir / "name").symlink_to("the second")
        self.assertEqual(self.fs.readlink('/name.backend2'), "the second")
        self.assertEqual(self.fs.readlink('/name.backend1'), "one")

    def test_readlink_passes_over_a_failing_member_without_the_name(self):
        # As getattr's lstat would: a member whose readlink fails and whose
        # lstat finds nothing is passed over, and one that cannot readlink
        # is not unreachable.
        (self.backend2_dir / "link").symlink_to("there")
        first = self.backends["backend1"]
        for error in (PermissionError(errno.EACCES, "denied"), OSError(errno.ENOSYS, "no")):
            with patch.object(first, "readlink", side_effect=error):
                self.assertEqual(self.fs.readlink('/link'), "there")
        (self.backend2_dir / "link").unlink()
        with patch.object(first, "readlink", side_effect=OSError(errno.ENOSYS, "no")):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.readlink('/link')
        self.assertEqual(raised.exception.errno, errno.ENOENT)

    def test_readlink_failure_on_the_member_holding_the_name_is_the_answer(self):
        # getattr reports backend1's link; its readlink failing must not
        # answer with backend2's different link.
        (self.backend1_dir / "link").symlink_to("first")
        (self.backend2_dir / "link").symlink_to("second")
        first = self.backends["backend1"]
        for error, expected in ((OSError(errno.EIO, "io"), errno.EIO),
                                (PermissionError(errno.EACCES, "denied"), errno.EACCES),
                                (OSError("no errno"), errno.EIO),
                                (RuntimeError("bug"), errno.EIO)):
            with patch.object(first, "readlink", side_effect=error):
                with self.assertRaises(FuseOSError) as raised:
                    self.fs.readlink('/link')
            self.assertEqual(raised.exception.errno, expected, error)
        # An lstat that cannot tell (EACCES: getattr may have answered from
        # an earlier listing) keeps the failure too.
        with patch.object(first, "readlink", side_effect=OSError(errno.EIO, "io")), \
                patch.object(first, "lstat", side_effect=PermissionError(errno.EACCES, "denied")):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.readlink('/link')
        self.assertEqual(raised.exception.errno, errno.EIO)

    def test_readlink_of_a_missing_name_is_enoent(self):
        with self.assertRaises(FuseOSError) as raised:
            self.fs.readlink('/nowhere')
        self.assertEqual(raised.exception.errno, errno.ENOENT)

    def test_readlink_with_the_holder_unreachable_is_ehostunreach(self):
        (self.backend1_dir / "link").symlink_to("t")
        self.backends["backend1"].set_available(False)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.readlink('/link')
        self.assertEqual(raised.exception.errno, errno.EHOSTUNREACH)

    def test_readdir_checksum_scheduling_skips_directories_without_isdir(self):
        (self.backend1_dir / "shared").mkdir()
        (self.backend2_dir / "shared").mkdir()
        (self.backend1_dir / "dup.txt").write_text("a")
        (self.backend2_dir / "dup.txt").write_text("b")

        with patch.object(self.fs, "_schedule_checksum_task") as schedule_task, \
                patch.object(self.backends["backend1"], "isdir", side_effect=AssertionError("isdir probed")), \
                patch.object(self.backends["backend2"], "isdir", side_effect=AssertionError("isdir probed")):
            list(self.fs.readdir('/', None))

        scheduled = sorted((call.args[0].name, call.args[1]) for call in schedule_task.call_args_list)
        self.assertEqual(scheduled, [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])

    def test_getattr_probes_first_member_listed_without_attrs(self):
        # The first member decides: a listing without attributes for it means
        # its stat, not the next member's listing, answers.
        (self.backend1_dir / "both.txt").write_text("first")
        (self.backend2_dir / "both.txt").write_text("second member")
        with patch.object(self.backends["backend1"], "listdir_attrs", return_value=None):
            list(self.fs.readdir('/', None))

        self.assertEqual(self.fs.getattr('/both.txt')['st_size'], len("first"))

    def test_getattr_probes_listing_with_missing_fields(self):
        (self.backend1_dir / "partial.txt").write_text("partial")
        listing = [("partial.txt", {"st_mode": 0o100644, "st_size": None, "st_mtime": None})]
        with patch.object(self.backends["backend1"], "listdir_attrs", return_value=listing):
            list(self.fs.readdir('/', None))

        attrs = self.fs.getattr('/partial.txt')
        self.assertEqual(attrs['st_size'], len("partial"))
        self.assertIsNotNone(attrs['st_mtime'])

    def test_readdir_does_not_publish_listing_that_raced_invalidation(self):
        # Members are listed under dir_cache_lock; an invalidation (a watcher
        # callback) can land between that and publication, while checksums
        # are scheduled. The listing it raced must not be published.
        (self.backend1_dir / "raced.txt").write_text("old")
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums

        def schedule_then_change(*args, **kwargs):
            real(*args, **kwargs)
            (self.backend1_dir / "raced.txt").write_text("newer bytes")
            self.fs._invalidate_dir_cache_entry('/')

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=schedule_then_change):
            with self.assertRaises(FuseOSError) as raced:
                self.fs.readdir('/', None)
            self.assertEqual(raced.exception.errno, errno.EAGAIN)

        self.assertNotIn('/', namespace.entry_attrs)
        self.assertNotIn('/', self.fs._readdir_snapshot)
        self.assertEqual(self.fs.getattr('/raced.txt')['st_size'], len("newer bytes"))

    def test_readdir_publishes_listing_despite_unrelated_invalidation(self):
        (self.backend1_dir / "kept.txt").write_text("kept")
        (self.backend1_dir / "elsewhere").mkdir()
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums

        def schedule_then_unrelated_change(*args, **kwargs):
            real(*args, **kwargs)
            self.fs._invalidate_dir_cache_entry('/elsewhere/other.txt')

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=schedule_then_unrelated_change):
            list(self.fs.readdir('/', None))

        self.assertIn('/', namespace.entry_attrs)
        self.assertIn('/', self.fs._readdir_snapshot)
        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._listing_generation, {})

    def test_readdir_failure_clears_in_flight_bookkeeping(self):
        # The in-flight maps are cleaned in a `finally`; a listing that
        # raises must not leave its directory marked in flight forever.
        namespace = self.fs.namespace

        with patch.object(namespace, "_list_members", side_effect=RuntimeError("listing failed")):
            with self.assertRaisesRegex(RuntimeError, "listing failed"):
                namespace.readdir('/')

        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._listing_generation, {})

    def _wrap_listdir_attrs(self, backend_name, before=None, after=None):
        backend = self.backends[backend_name]
        real = backend.listdir_attrs

        def wrapped(path):
            if before:
                before(path)
            result = real(path)
            if after:
                after(path)
            return result

        return patch.object(backend, "listdir_attrs", side_effect=wrapped)

    def test_readdir_lists_members_concurrently(self):
        # Each member's listing waits for the other's to start; listed one
        # after the other, the barrier breaks and both fall back to nothing.
        (self.backend1_dir / "one.txt").write_text("1")
        (self.backend2_dir / "two.txt").write_text("2")
        barrier = threading.Barrier(2, timeout=2)
        wait = lambda _path: barrier.wait()

        with self._wrap_listdir_attrs("backend1", before=wait), \
                self._wrap_listdir_attrs("backend2", before=wait):
            entries = set(self.fs.readdir('/', None))

        self.assertIn("one.txt", entries)
        self.assertIn("two.txt", entries)
        self.assertIn("/", self.fs.namespace.entry_attrs)
        self.assertEqual(set(self.fs.namespace.entry_attrs["/"][1]), {"backend1", "backend2"})

    def test_readdir_lists_members_outside_dir_cache_lock(self):
        (self.backend1_dir / "one.txt").write_text("1")
        held = []

        def probe_lock(_path):
            # Give the caller time to start waiting for this listing; a
            # caller holding the lock meanwhile never releases it in time.
            time.sleep(0.2)
            free = self.fs._dir_cache_lock.acquire(timeout=1)
            if free:
                self.fs._dir_cache_lock.release()
            held.append(not free)

        with self._wrap_listdir_attrs("backend1", before=probe_lock), \
                self._wrap_listdir_attrs("backend2", before=probe_lock):
            list(self.fs.readdir('/', None))

        self.assertEqual(held, [False, False])

    def test_readdir_concurrent_member_failure_falls_back_to_last_known(self):
        (self.backend1_dir / "primed.txt").write_text("1")
        (self.backend2_dir / "other.txt").write_text("2")
        list(self.fs.readdir('/', None))
        # Expire the snapshot and attributes, keeping dir_cache's last names.
        self.fs._readdir_snapshot.clear()
        self.fs.namespace.entry_attrs.clear()
        (self.backend2_dir / "newer.txt").write_text("3")

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=RuntimeError("offline")):
            entries = set(self.fs.readdir('/', None))

        self.assertIn("primed.txt", entries)
        self.assertIn("newer.txt", entries)
        # The failed member keeps its last names and contributes no attributes.
        self.assertEqual(self.fs._dir_cache["/"]["backend1"], {"primed.txt"})
        self.assertNotIn("backend1", self.fs.namespace.entry_attrs["/"][1])
        self.assertIn("backend2", self.fs.namespace.entry_attrs["/"][1])

    def test_readdir_does_not_publish_listing_raced_during_member_io(self):
        # Members are listed outside dir_cache_lock, so an invalidation can
        # land while one is being listed. Neither the listing nor its names
        # in dir_cache may outlive it.
        (self.backend1_dir / "raced.txt").write_text("old")

        def change(_path):
            (self.backend1_dir / "raced.txt").write_text("newer bytes")
            self.fs._invalidate_dir_cache_entry('/')

        with self._wrap_listdir_attrs("backend1", after=change):
            with self.assertRaises(FuseOSError) as raced:
                self.fs.readdir('/', None)
        self.assertEqual(raced.exception.errno, errno.EAGAIN)
        namespace = self.fs.namespace
        self.assertNotIn('/', namespace.entry_attrs)
        self.assertNotIn('/', self.fs._readdir_snapshot)
        self.assertNotIn('/', self.fs._dir_cache)
        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(self.fs.getattr('/raced.txt')['st_size'], len("newer bytes"))

    def test_readdir_publishes_listing_raced_by_child_invalidation(self):
        # A watcher event for a child (_on_remote_change) during member I/O
        # does not keep the listing from being published (a directory with a
        # steady stream of them would never get one): the child's attributes
        # are left out and its name is unknown, so getattr stats it.
        (self.backend1_dir / "kept.txt").write_text("1")
        list(self.fs.readdir('/', None))
        self.fs._readdir_snapshot.clear()
        self.fs.namespace.entry_attrs.clear()
        (self.backend1_dir / "child.txt").write_text("new")

        def change(_path):
            self.fs._invalidate_dir_cache_entry('/child.txt')

        with self._wrap_listdir_attrs("backend1", after=change):
            entries = set(self.fs.readdir('/', None))

        self.assertIn("child.txt", entries)
        namespace = self.fs.namespace
        _, attrs, unknown, _ = namespace.entry_attrs['/']
        self.assertEqual(unknown, {"child.txt"})
        self.assertNotIn("child.txt", attrs["backend1"])
        self.assertIn("kept.txt", attrs["backend1"])
        self.assertIn('/', self.fs._readdir_snapshot)
        self.assertEqual(self.fs.getattr('/child.txt')['st_size'], 3)
        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._child_races, {})

    def test_readdir_waits_for_member_listings_when_cache_listing_fails(self):
        finished = threading.Event()

        def slow(_path):
            time.sleep(0.3)

        with self._wrap_listdir_attrs("backend1", after=lambda _p: (slow(_p), finished.set())), \
                patch.object(self.fs.namespace.cache_manager, "get_cache_path",
                             side_effect=OSError(errno.EIO, "cache unreadable")):
            with self.assertRaises(OSError):
                self.fs.namespace.readdir('/')
            self.assertTrue(finished.is_set())

        self.assertEqual(self.fs.namespace._listings_in_flight, {})

    def test_readdir_listing_raced_by_child_eviction_leaves_the_name_unknown(self):
        # Evicting or invalidating a cached child (forget_listed_attrs with
        # removing=True) during member I/O publishes the listing without the
        # child's attributes, the name unknown. A write (removing=False)
        # does not even do that: it changes no member's bytes yet.
        for removing in (True, False):
            with self.subTest(removing=removing):
                (self.backend1_dir / "kept.txt").write_text("1")
                self.fs._readdir_snapshot.clear()
                self.fs.namespace.entry_attrs.clear()
                list(self.fs.readdir('/', None))
                previous = self.fs._dir_cache['/']
                self.fs._readdir_snapshot.clear()
                self.fs.namespace.entry_attrs.clear()

                def evict(_path):
                    self.fs.namespace.forget_listed_attrs('/kept.txt', removing=removing)

                with self._wrap_listdir_attrs("backend1", after=evict):
                    list(self.fs.readdir('/', None))

                namespace = self.fs.namespace
                self.assertIn('/', namespace.entry_attrs)
                self.assertIn('/', self.fs._readdir_snapshot)
                self.assertIsNot(self.fs._dir_cache['/'], previous)
                _, attrs, unknown, _ = namespace.entry_attrs['/']
                # A write changes no member's bytes yet, so its name keeps
                # the listed attributes; an eviction does not.
                self.assertEqual("kept.txt" in unknown, removing)
                self.assertEqual("kept.txt" in attrs["backend1"], not removing)

    def test_readdir_reuses_one_thread_for_single_channel_members(self):
        for member in self.backends.values():
            member.listing_concurrency = lambda: 1
        threads = {"backend1": set(), "backend2": set()}

        def record(name):
            return lambda _path: threads[name].add(threading.current_thread())

        with self._wrap_listdir_attrs("backend1", before=record("backend1")), \
                self._wrap_listdir_attrs("backend2", before=record("backend2")):
            for _ in range(3):
                self.fs._readdir_snapshot.clear()
                list(self.fs.readdir('/', None))

        self.assertEqual(len(threads["backend1"]), 1)
        self.assertEqual(len(threads["backend2"]), 1)
        self.assertNotEqual(threads["backend1"], threads["backend2"])
        self.assertNotIn(threading.current_thread(), threads["backend1"] | threads["backend2"])

    def test_readdir_lists_inline_after_shutdown(self):
        (self.backend1_dir / "one.txt").write_text("1")
        list(self.fs.readdir('/', None))
        listing_threads = [
            t for t in threading.enumerate() if t.name.startswith("readdir-backend")
        ]
        self.assertTrue(listing_threads)

        self.fs.namespace.shutdown()
        for thread in listing_threads:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

        self.fs._readdir_snapshot.clear()
        seen = []
        with self._wrap_listdir_attrs("backend1", before=lambda _p: seen.append(threading.current_thread())):
            entries = set(self.fs.readdir('/', None))
        self.assertIn("one.txt", entries)
        self.assertEqual(seen, [threading.current_thread()])
        self.assertEqual(self.fs.namespace._listing_executors, {})

    def test_conflict_view_invalidation_drops_canonical_listing(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("two")
        list(self.fs.readdir('/', None))
        (self.backend2_dir / "dup.txt").write_text("changed on two")

        self.fs._invalidate_dir_cache_entry('/dup.txt.backend2')

        self.assertEqual(self.fs.getattr('/dup.txt.backend2')['st_size'], len("changed on two"))

    def test_child_invalidation_keeps_sibling_attrs(self):
        (self.backend1_dir / "changed.txt").write_text("old")
        (self.backend1_dir / "sibling.txt").write_text("sibling")
        list(self.fs.readdir('/', None))

        self.fs._invalidate_dir_cache_entry('/changed.txt')
        (self.backend1_dir / "changed.txt").write_text("newer bytes")

        with patch.object(self.backends["backend1"], "lstat", wraps=self.backends["backend1"].lstat) as member_stat:
            self.assertEqual(self.fs.getattr('/sibling.txt')['st_size'], len("sibling"))
            self.assertEqual(self.fs.getattr('/changed.txt')['st_size'], len("newer bytes"))
        member_stat.assert_called_once_with('/changed.txt')

    def test_listing_never_expires_with_unbounded_ttl(self):
        # Watchers on every member: the listing stays until invalidated, with
        # no cap on its attributes' age, and nothing refreshes it.
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = float('inf')
        (self.backend1_dir / "kept.txt").write_text("old")
        list(self.fs.readdir('/', None))
        with namespace.listing_lock:  # a very old listing
            at, snapshot = namespace.readdir_snapshot['/']
            listing = namespace.entry_attrs['/']
            namespace.readdir_snapshot['/'] = (at - 10 ** 7, snapshot)
            namespace.entry_attrs['/'] = listing._replace(started_at=at - 10 ** 7)
        (self.backend1_dir / "kept.txt").write_text("newer bytes")
        (self.backend1_dir / "appeared.txt").write_text("new")

        self.assertEqual(self.fs.getattr('/kept.txt')['st_size'], len("old"))
        self.assertNotIn("appeared.txt", set(self.fs.readdir('/', None)))
        self.assertEqual(namespace._background_refreshes, set())

        self.fs._invalidate_dir_cache_entry('/')
        self.assertIn("appeared.txt", set(self.fs.readdir('/', None)))

    def test_readdir_retains_expired_listing_attrs(self):
        (self.backend1_dir / "a").mkdir()
        (self.backend1_dir / "b").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 0.05
        self.fs.namespace.listing_max_stale = 0.05
        list(self.fs.readdir('/a', None))
        time.sleep(0.1)
        list(self.fs.readdir('/b', None))

        self.assertEqual(set(self.fs.namespace.entry_attrs), {'/a', '/b'})

    def test_readdir_keeps_stale_listing_attrs_until_max_stale(self):
        (self.backend1_dir / "a").mkdir()
        (self.backend1_dir / "b").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 0.05
        list(self.fs.readdir('/a', None))
        time.sleep(0.1)
        list(self.fs.readdir('/b', None))

        self.assertEqual(set(self.fs.namespace.entry_attrs), {'/a', '/b'})

    # Stale-while-revalidate (docs/browsing_latency_plan.md D1).

    def _make_stale(self, path='/'):
        """List path, then age its listing past the fresh window."""
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        list(self.fs.readdir(path, None))
        with namespace.listing_lock:
            at, snapshot = namespace.readdir_snapshot[path]
            listing = namespace.entry_attrs[path]
            aged = at - 61.0
            namespace.readdir_snapshot[path] = (aged, snapshot)
            namespace.entry_attrs[path] = listing._replace(started_at=aged)

    def _wait_refreshed(self, path='/'):
        namespace = self.fs.namespace
        self.assertTrue(self._wait_for(lambda: path not in namespace._background_refreshes))

    def test_stale_readdir_serves_old_listing_and_refreshes_in_background(self):
        (self.backend1_dir / "old.txt").write_text("o")
        self._make_stale()
        (self.backend2_dir / "new.txt").write_text("n")

        first = set(self.fs.readdir('/', None))
        self.assertIn("old.txt", first)
        self.assertNotIn("new.txt", first)
        self._wait_refreshed()

        self.assertIn("new.txt", set(self.fs.readdir('/', None)))
        self.assertEqual(self.fs.namespace._listings_in_flight, {})
        self.assertEqual(self.fs.namespace._listing_generation, {})

    def test_stale_getattr_answers_from_listing_and_refreshes(self):
        (self.backend1_dir / "f.txt").write_text("old")
        self._make_stale()
        (self.backend1_dir / "f.txt").write_text("newer bytes")

        with patch.object(self.backends["backend1"], "stat", side_effect=AssertionError("probed")), \
                patch.object(self.backends["backend2"], "stat", side_effect=AssertionError("probed")):
            self.assertEqual(self.fs.getattr('/f.txt')['st_size'], len("old"))
        self._wait_refreshed()
        self.assertEqual(self.fs.getattr('/f.txt')['st_size'], len("newer bytes"))

    def test_stale_listing_does_not_answer_enoent(self):
        list(self.fs.readdir('/', None))
        self._make_stale()
        (self.backend2_dir / "late.txt").write_text("late")

        self.assertEqual(self.fs.getattr('/late.txt')['st_size'], len("late"))
        self._wait_refreshed()

    def test_one_background_refresh_per_directory(self):
        (self.backend1_dir / "f.txt").write_text("f")
        self._make_stale()
        started, release = threading.Event(), threading.Event()
        calls = []

        def before(path):
            calls.append(path)
            started.set()
            release.wait(5)

        with self._wrap_listdir_attrs("backend1", before=before):
            began = time.monotonic()
            for _ in range(5):
                list(self.fs.readdir('/', None))
                self.fs.getattr('/f.txt')
            # Served while the refresh is still blocked in its member listing.
            self.assertLess(time.monotonic() - began, 2.0)
            self.assertFalse(release.is_set())
            self.assertTrue(started.wait(5))
            for _ in range(5):
                list(self.fs.readdir('/', None))
            release.set()
            self._wait_refreshed()
        self.assertEqual(calls, ['/'])

    def test_background_refresh_runs_off_the_calling_thread(self):
        self._make_stale()
        namespace = self.fs.namespace
        seen = []
        real = namespace._list_members

        def record(*args, **kwargs):
            seen.append(threading.current_thread().name)
            return real(*args, **kwargs)

        with patch.object(namespace, "_list_members", side_effect=record):
            list(self.fs.readdir('/', None))
            self._wait_refreshed()
        self.assertEqual(len(seen), 1)
        self.assertTrue(seen[0].startswith("readdir-refresh"), seen)

    def test_background_refresh_raced_by_invalidation_is_not_published(self):
        (self.backend1_dir / "f.txt").write_text("old")
        self._make_stale()
        namespace = self.fs.namespace
        started, release = threading.Event(), threading.Event()

        def before(_path):
            started.set()
            release.wait(5)

        with self._wrap_listdir_attrs("backend1", before=before):
            list(self.fs.readdir('/', None))
            self.assertTrue(started.wait(5))
            self.fs._invalidate_dir_cache_entry('/')
            release.set()
            self._wait_refreshed()

        self.assertNotIn('/', namespace.entry_attrs)
        self.assertNotIn('/', self.fs._readdir_snapshot)
        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._listing_generation, {})

    def test_background_refresh_raced_by_child_invalidation_is_published(self):
        (self.backend1_dir / "f.txt").write_text("old")
        self._make_stale()
        namespace = self.fs.namespace
        stale_at = namespace.entry_attrs['/'][0]
        started, release = threading.Event(), threading.Event()

        def before(_path):
            started.set()
            release.wait(5)

        with self._wrap_listdir_attrs("backend1", before=before):
            list(self.fs.readdir('/', None))
            self.assertTrue(started.wait(5))
            self.fs._invalidate_dir_cache_entry('/f.txt')
            release.set()
            self._wait_refreshed()

        # The refresh replaced the stale listing, minus the child, which
        # is unknown: it may have changed after the refresh read it.
        self.assertGreater(namespace.entry_attrs['/'][0], stale_at)
        self.assertIn("f.txt", namespace.entry_attrs['/'][2])
        self.assertNotIn("f.txt", namespace.entry_attrs['/'][1]["backend1"])

    def test_too_many_child_invalidations_drop_the_listing_instead(self):
        (self.backend1_dir / "a.txt").write_text("1")
        (self.backend1_dir / "b.txt").write_text("1")
        namespace = self.fs.namespace

        def change(_path):
            self.fs._invalidate_dir_cache_entry('/a.txt')
            self.fs._invalidate_dir_cache_entry('/b.txt')

        with patch("storage.namespace._MAX_CHILD_RACES", 1), \
                self._wrap_listdir_attrs("backend1", after=change):
            with self.assertRaises(FuseOSError) as raced:
                self.fs.readdir('/', None)
            self.assertEqual(raced.exception.errno, errno.EAGAIN)

        self.assertNotIn('/', namespace.entry_attrs)
        self.assertEqual(namespace._child_races, {})

    def test_child_invalidation_before_a_listing_began_does_not_touch_it(self):
        (self.backend1_dir / "f.txt").write_text("1")
        namespace = self.fs.namespace
        earlier = namespace._begin_listing('/')  # keeps the directory in flight
        try:
            self.fs._invalidate_dir_cache_entry('/f.txt')
            later = namespace._begin_listing('/')
            self.assertGreater(later.child_seq, earlier.child_seq)
            try:
                namespace._list_members('/', later)
            finally:
                namespace._end_listing('/')
        finally:
            namespace._end_listing('/')
        self.assertEqual(namespace.entry_attrs['/'][2], set())
        self.assertIn("f.txt", namespace.entry_attrs['/'][1]["backend1"])

    def test_background_refresh_gives_up_on_a_hung_member(self):
        (self.backend1_dir / "f.txt").write_text("1")
        (self.backend1_dir / "d").mkdir()
        (self.backend1_dir / "d" / "g.txt").write_text("1")
        namespace = self.fs.namespace
        namespace.refresh_member_timeout = 0.5
        self._make_stale('/')
        self._make_stale('/d')
        stale_at = namespace.entry_attrs['/'][0]
        release = threading.Event()
        calls = []

        def hang(_path):
            calls.append(_path)
            release.wait(10)

        try:
            with self._wrap_listdir_attrs("backend1", before=hang):
                list(self.fs.readdir('/', None))
                self._wait_refreshed('/')
                # Published without the hung member's attributes; its names
                # are the previous ones.
                self.assertGreater(namespace.entry_attrs['/'][0], stale_at)
                self.assertNotIn("backend1", namespace._fresh_members['/'])
                self.assertIn("f.txt", self.fs._dir_cache['/']["backend1"])
                with namespace._listing_executors_lock:
                    self.assertIn("backend1", namespace._hung_listings)

                # The next refresh does not wait for it, nor queue behind it.
                begun = time.monotonic()
                list(self.fs.readdir('/d', None))
                self._wait_refreshed('/d')
                self.assertLess(time.monotonic() - begun, 0.4)
                self.assertEqual(calls, ["/"])
                self.assertNotIn("backend1", namespace._fresh_members['/d'])
        finally:
            release.set()
        self.assertTrue(self._wait_for(lambda: not namespace._hung_listings))
        self.assertEqual(namespace._listings_in_flight, {})

    def test_refresh_skips_a_member_busy_with_a_prior_refresh(self):
        # A member's worker held by another refresh makes this one time
        # out while queued: the cancel
        # succeeds, but the next refresh must not wait again.
        (self.backend1_dir / "d").mkdir()
        namespace = self.fs.namespace
        namespace.refresh_member_timeout = 0.3
        self._make_stale('/')
        self._make_stale('/d')
        release, held = threading.Event(), threading.Event()
        executor = namespace._listing_executor("backend1")
        executor.submit(lambda: (held.set(), release.wait(10)))
        self.assertTrue(held.wait(5))
        try:
            list(self.fs.readdir('/', None))
            self._wait_refreshed('/')
            with namespace._listing_executors_lock:
                self.assertIn("backend1", namespace._hung_listings)
            begun = time.monotonic()
            list(self.fs.readdir('/d', None))
            self._wait_refreshed('/d')
            self.assertLess(time.monotonic() - begun, 0.25)
        finally:
            release.set()
        self.assertTrue(self._wait_for(lambda: not namespace._hung_listings))

    def test_background_refresh_of_a_lone_member_stops_waiting_too(self):
        member = {"backend1": self.backends["backend1"]}
        namespace = self.fs.namespace
        namespace.backends = member
        namespace.refresh_member_timeout = 0.3
        (self.backend1_dir / "f.txt").write_text("1")
        self._make_stale('/')
        release = threading.Event()
        try:
            with self._wrap_listdir_attrs("backend1", before=lambda _p: release.wait(10)):
                begun = time.monotonic()
                list(self.fs.readdir('/', None))
                self._wait_refreshed('/')
                self.assertLess(time.monotonic() - begun, 3.0)
                self.assertIn("f.txt", self.fs._dir_cache['/']["backend1"])
                with namespace._listing_executors_lock:
                    self.assertIn("backend1", namespace._hung_listings)
        finally:
            release.set()
        self.assertTrue(self._wait_for(lambda: not namespace._hung_listings))

    def test_listing_raced_on_a_size_split_name_is_not_published(self):
        (self.backend1_dir / "dup.txt").write_bytes(b"one")
        (self.backend2_dir / "dup.txt").write_bytes(b"longer")
        namespace = self.fs.namespace

        def change(_path):
            namespace.forget_listed_attrs('/dup.txt', removing=True)

        with self._wrap_listdir_attrs("backend1", after=change):
            with self.assertRaises(FuseOSError) as raced:
                self.fs.readdir('/', None)
            self.assertEqual(raced.exception.errno, errno.EAGAIN)
        self.assertNotIn('/', namespace.entry_attrs)

    def test_eviction_of_a_replicated_name_does_not_starve_the_listing(self):
        (self.backend1_dir / "dup.txt").write_bytes(b"same")
        (self.backend2_dir / "dup.txt").write_bytes(b"same")
        namespace = self.fs.namespace

        def evict(_path):
            namespace.forget_listed_attrs('/dup.txt', removing=True)

        with self._wrap_listdir_attrs("backend1", after=evict):
            list(self.fs.readdir('/', None))
        self.assertIn("dup.txt", namespace.entry_attrs['/'][2])

    def test_dir_cache_is_bounded_with_listing_state(self):
        namespace = self.fs.namespace
        namespace.listing_limit = 2
        with self.fs._dir_cache_lock:
            for name in ("/x", "/y", "/z"):
                self.fs._dir_cache[name] = {"backend1": set()}  # fallback names only
        (self.backend1_dir / "a").mkdir()
        list(self.fs.readdir('/a', None))
        self.assertEqual(set(self.fs._dir_cache), {"/z", "/a"})

    def test_refresh_listings_are_not_interactive(self):
        # The refresh thread is started from a FUSE request, which is
        # interactive; its member listings must not inherit that, or an
        # abandoned one would hold the pool's reserved channel.
        from storage.backends.base import interactive_request, is_interactive_request
        (self.backend1_dir / "f.txt").write_text("1")
        self._make_stale()
        seen = {}

        def record(_path):
            seen[threading.current_thread().name] = is_interactive_request()

        with self._wrap_listdir_attrs("backend1", before=record), interactive_request():
            list(self.fs.readdir('/', None))
            self._wait_refreshed()
        self.assertEqual(len(seen), 1)
        self.assertTrue(all(name.startswith("readdir-") for name in seen), seen)
        self.assertEqual(set(seen.values()), {False})

    def test_listing_limit_drops_the_least_recently_used_directory(self):
        for name in ("a", "b", "c"):
            (self.backend1_dir / name).mkdir()
        namespace = self.fs.namespace
        namespace.listing_limit = 2
        list(self.fs.readdir('/a', None))
        list(self.fs.readdir('/b', None))
        # Using /a makes /b the least recently used.
        list(self.fs.readdir('/a', None))
        list(self.fs.readdir('/c', None))

        self.assertEqual(set(namespace.entry_attrs), {'/a', '/c'})
        self.assertEqual(set(namespace.readdir_snapshot), {'/a', '/c'})
        self.assertEqual(set(namespace._view_inputs), {'/a', '/c'})
        self.assertEqual(set(self.fs._dir_cache), {'/a', '/c'})
        self.assertEqual(set(namespace._listing_as_of), {'/a', '/c'})

    # Member stat answers for paths no listing answers.

    def _count_stats(self, name="backend1"):
        backend = self.backends[name]
        return patch.object(backend, "lstat", side_effect=backend.lstat)

    def test_path_reached_without_listing_asks_a_member_once_per_window(self):
        (self.backend1_dir / "deep").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 60.0
        with self._count_stats() as stat_mock:
            first = self.fs.getattr('/deep')
            second = self.fs.getattr('/deep')
        self.assertEqual(first, second)
        self.assertTrue(stat.S_ISDIR(first['st_mode']))
        self.assertEqual(stat_mock.call_count, 1)

    def test_remembered_stat_ends_with_the_window(self):
        (self.backend1_dir / "deep").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 0.1
        with self._count_stats() as stat_mock:
            self.fs.getattr('/deep')
            time.sleep(0.2)
            self.fs.getattr('/deep')
        self.assertEqual(stat_mock.call_count, 2)

    def test_no_window_remembers_nothing(self):
        (self.backend1_dir / "deep").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 0
        with self._count_stats() as stat_mock:
            self.fs.getattr('/deep')
            self.fs.getattr('/deep')
        self.assertEqual(stat_mock.call_count, 2)

    def test_remembered_stat_is_dropped_by_the_writes_that_drop_listings(self):
        (self.backend1_dir / "deep").mkdir()
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        drops = {
            "dir invalidation": lambda: self.fs._invalidate_dir_cache_entry('/deep'),
            "child invalidation": lambda: namespace.forget_listed_attrs('/deep', removing=True),
            "write": lambda: namespace.forget_listed_attrs('/deep', removing=False),
            "subtree": lambda: namespace.invalidate_listing_subtree('/deep'),
            "ancestor subtree": lambda: namespace.invalidate_listing_subtree('/'),
            "resync": namespace.invalidate_all_listings,
        }
        for label, drop in drops.items():
            namespace.invalidate_all_listings()
            with self.subTest(label), self._count_stats() as stat_mock:
                self.fs.getattr('/deep')
                drop()
                self.fs.getattr('/deep')
                self.assertEqual(stat_mock.call_count, 2)

    def test_stat_that_began_before_a_drop_is_not_remembered(self):
        (self.backend1_dir / "deep").mkdir()
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        backend = self.backends["backend1"]
        real = backend.lstat
        calls = []

        def stat_then_invalidate(path):
            result = real(path)
            if not calls:
                self.fs._invalidate_dir_cache_entry('/deep')
            calls.append(path)
            return result

        with patch.object(backend, "lstat", side_effect=stat_then_invalidate):
            self.fs.getattr('/deep')
            self.fs.getattr('/deep')
        self.assertEqual(len(calls), 2)

    def test_a_drop_elsewhere_does_not_keep_a_stat_from_being_stored(self):
        (self.backend1_dir / "deep").mkdir()
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        backend = self.backends["backend1"]
        real = backend.lstat
        calls = []

        def stat_during_a_write_elsewhere(path):
            result = real(path)
            namespace.forget_listed_attrs('/elsewhere.txt', removing=False)
            calls.append(path)
            return result

        with patch.object(backend, "lstat", side_effect=stat_during_a_write_elsewhere):
            self.fs.getattr('/deep')
            self.fs.getattr('/deep')
        self.assertEqual(len(calls), 1)

    def test_older_stat_does_not_replace_a_newer_one(self):
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        now = time.monotonic()
        epoch = namespace._stat_epoch
        namespace._stat_memo_put('/p', None, {"st_size": 2}, epoch, _Observation(now, now), "backend1")
        namespace._stat_memo_put('/p', None, {"st_size": 1}, epoch, _Observation(now - 1.0, now - 1.0), "backend1")
        lookup = namespace._read_lookup_evidence(namespace.resolve_path("/p"), kernel_lookup=False)
        self.assertEqual(lookup.memo.attrs["st_size"], 2)

    def test_trimmed_drop_records_refuse_older_stats(self):
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        namespace._MAX_STAT_DROPS = 2
        epoch = namespace._stat_epoch
        with namespace.listing_lock:
            for name in ("/a", "/b", "/c"):
                namespace._drop_stat_memo_locked({name})
        now = time.monotonic()
        namespace._stat_memo_put('/a', None, {"st_size": 1}, epoch, _Observation(now, now), "backend1")
        lookup = namespace._read_lookup_evidence(namespace.resolve_path("/a"), kernel_lookup=False)
        self.assertIsNone(lookup.memo)

    def test_remembered_stat_is_not_served_when_every_member_is_down(self):
        (self.backend1_dir / "deep").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 60.0
        self.fs.getattr('/deep')
        with patch.object(self.backends["backend1"], "is_available", return_value=False), \
                patch.object(self.backends["backend2"], "is_available", return_value=False):
            with self.assertRaises(FuseOSError) as caught:
                self.fs.getattr('/deep')
        self.assertEqual(caught.exception.errno, errno.EHOSTUNREACH)

    def test_remembered_stat_is_not_served_for_the_member_that_answered_when_it_is_down(self):
        (self.backend1_dir / "deep").mkdir()
        self.fs.namespace.readdir_snapshot_ttl = 60.0
        self.fs.getattr('/deep')  # backend1 answers
        with patch.object(self.backends["backend1"], "is_available", return_value=False):
            with self.assertRaises(FuseOSError) as caught:
                self.fs.getattr('/deep')  # backend2 lacks it
        self.assertEqual(caught.exception.errno, errno.EHOSTUNREACH)

    def test_stat_memo_is_bounded(self):
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 60.0
        namespace.stat_memo_limit = 2
        for name in ("a", "b", "c"):
            (self.backend1_dir / name).mkdir()
            self.fs.getattr('/' + name)
        self.assertEqual(set(namespace._stat_memo), {'/b', '/c'})

    def test_resync_drops_old_listings_and_retries_an_in_flight_scan(self):
        (self.backend1_dir / "f.txt").write_text("1")
        namespace = self.fs.namespace
        list(self.fs.readdir('/', None))
        directory = self.backend1_dir / "d"
        directory.mkdir()
        (directory / "old.txt").touch()
        started, release = threading.Event(), threading.Event()

        def after(_path):
            started.set()
            self.assertTrue(release.wait(5))

        with self._wrap_listdir_attrs("backend1", after=after):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                read = pool.submit(self.fs.readdir, "/d", None)
                try:
                    self.assertTrue(started.wait(5))
                    (directory / "old.txt").rename(directory / "current.txt")
                    namespace.invalidate_all_listings()
                finally:
                    release.set()
                self.assertEqual(set(read.result(timeout=5)), {".", "..", "current.txt"})
        self.assertEqual(set(namespace.entry_attrs), {"/d"})
        self.assertEqual(set(namespace.readdir_snapshot), {"/d"})
        self.assertEqual(set(self.fs._dir_cache), {"/d"})
        self.assertEqual(namespace._listings_in_flight, {})

    def test_older_background_refresh_does_not_replace_newer_listing(self):
        # A background refresh reads the old directory, then stalls; a
        # an explicit verification reads the new
        # file and publishes. The refresh finishing last must not put the
        # older read back, or the new file would be ENOENT for a window.
        (self.backend1_dir / "old.txt").write_text("o")
        namespace = self.fs.namespace
        namespace.listing_max_stale = 120.0
        self._make_stale()
        reads, release, stalled = [], threading.Event(), threading.Event()
        real_cache_path = namespace.cache_manager.get_cache_path

        def stall_in_refresh(path):
            if threading.current_thread().name.startswith("readdir-refresh"):
                stalled.set()
                release.wait(5)
            return real_cache_path(path)

        with self._wrap_listdir_attrs("backend1", after=reads.append), \
                self._wrap_listdir_attrs("backend2", after=reads.append), \
                patch.object(namespace.cache_manager, "get_cache_path", side_effect=stall_in_refresh):
            list(self.fs.readdir('/', None))  # stale: schedules the refresh
            self.assertTrue(stalled.wait(5))
            self.assertTrue(self._wait_for(lambda: len(reads) >= 2))  # both members read

            (self.backend2_dir / "new.txt").write_text("n")
            namespace.verify_listing("/")
            self.assertIn("new.txt", set(self.fs.readdir('/', None)))
            release.set()
            self._wait_refreshed()

        self.assertIn("new.txt", set(self.fs.readdir('/', None)))
        self.assertEqual(self.fs.getattr('/new.txt')['st_size'], 1)
        with self.fs._dir_cache_lock:
            self.assertIn("new.txt", self.fs._dir_cache['/']['backend2'])

    def test_superseded_foreground_listing_answers_with_the_newer_one(self):
        # A foreground listing that read before a later listing published
        # returns the published names, not its own older read.
        (self.backend1_dir / "old.txt").write_text("o")
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums
        state = {"done": False}

        def publish_newer_first(*args, **kwargs):
            real(*args, **kwargs)
            if not state["done"]:
                state["done"] = True
                (self.backend2_dir / "new.txt").write_text("n")
                generation = namespace._begin_listing('/')
                try:
                    namespace._list_members('/', generation)
                finally:
                    namespace._end_listing('/')

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=publish_newer_first):
            entries = set(self.fs.readdir('/', None))
        self.assertIn("new.txt", entries)

    def test_listings_publish_whole_while_another_is_between_steps(self):
        # A later listing (on another thread) pauses after its member reads
        # while an earlier one finishes. Publication is one step, so the
        # earlier one never sees half of the later one: it publishes its own
        # read, and the later one replaces it when it resumes.
        (self.backend1_dir / "old.txt").write_text("o")
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums
        inner_paused, inner_go = threading.Event(), threading.Event()
        inner_done = threading.Event()
        state = {"started": False}

        def inner():
            generation = namespace._begin_listing('/')
            try:
                namespace._list_members('/', generation)
            finally:
                namespace._end_listing('/')
                inner_done.set()

        def hook(*args, **kwargs):
            real(*args, **kwargs)
            if threading.current_thread().name == "inner-listing":
                inner_paused.set()
                inner_go.wait(5)
            elif not state["started"]:
                state["started"] = True
                (self.backend2_dir / "new.txt").write_text("n")
                threading.Thread(target=inner, name="inner-listing", daemon=True).start()
                self.assertTrue(inner_paused.wait(5))

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=hook):
            outer = set(self.fs.readdir('/', None))
            self.assertNotIn("new.txt", outer)  # its own read; nothing newer published yet
            with namespace.listing_lock:
                self.assertEqual(namespace._listing_as_of['/'], namespace.readdir_snapshot['/'][0])
            inner_go.set()
            self.assertTrue(inner_done.wait(5))

        with namespace.listing_lock:
            self.assertEqual(namespace._listing_as_of['/'], namespace.readdir_snapshot['/'][0])
        self.assertIn("new.txt", set(self.fs.readdir('/', None)))

    def test_background_refresh_lists_no_member_inline_after_shutdown(self):
        namespace = self.fs.namespace
        self._make_stale()
        namespace.shutdown()
        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=AssertionError("listed")), \
                patch.object(self.backends["backend2"], "listdir_attrs", side_effect=AssertionError("listed")):
            namespace._list_members('/', namespace._begin_listing('/'), background=True)
        namespace._end_listing('/')

    def test_zero_window_has_no_stale_phase(self):
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = 0
        namespace.listing_max_stale = 3600.0
        list(self.fs.readdir('/', None))
        (self.backend2_dir / "new.txt").write_text("n")
        self.assertIn("new.txt", set(self.fs.readdir('/', None)))
        self.assertEqual(namespace._background_refreshes, set())

    def test_negative_answers_are_bounded_with_unbounded_window(self):
        # Watchers on every member: listings never expire, but a missing
        # name is stat'd once the listing is older than negative_window, so
        # a dropped watcher event does not hide a file for good.
        namespace = self.fs.namespace
        namespace.readdir_snapshot_ttl = float('inf')
        namespace.negative_window = 60.0
        list(self.fs.readdir('/', None))
        (self.backend2_dir / "late.txt").write_text("late")
        with self.assertRaises(FuseOSError):
            self.fs.getattr('/late.txt')
        with namespace.listing_lock:
            listing = namespace.entry_attrs['/']
            namespace.entry_attrs['/'] = listing._replace(started_at=listing.started_at - 61.0)
        self.assertEqual(self.fs.getattr('/late.txt')['st_size'], len("late"))

    def test_stale_listing_reached_through_unknown_name_refreshes(self):
        (self.backend1_dir / "f.txt").write_text("f")
        self._make_stale()
        self.fs.namespace.forget_listed_attrs('/f.txt')
        self.fs.getattr('/f.txt')
        self.assertTrue(self._wait_for(lambda: '/' in self.fs.namespace.entry_attrs
                                       and 'f.txt' not in self.fs.namespace.entry_attrs['/'][2]))

    def test_served_snapshot_shows_conflict_split_after_hashing(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("two")
        self.fs.namespace.readdir_snapshot_ttl = 60.0
        with patch.object(self.fs, "_schedule_checksum_task"):  # no hashing yet
            self.assertIn("dup.txt", set(self.fs.readdir('/', None)))
        from storage.checksums import ChecksumRecord
        with self.fs._checksum_lock:
            for member, digest in (("backend1", "aa"), ("backend2", "bb")):
                self.fs._checksum_records[("/dup.txt", member)] = ChecksumRecord(
                    checksum=digest, timestamp=time.time())
        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=AssertionError("relisted")):
            entries = set(self.fs.readdir('/', None))
        self.assertIn("dup.txt.backend1", entries)
        self.assertIn("dup.txt.backend2", entries)
        self.assertNotIn("dup.txt", entries)

    def test_directory_rename_drops_subdirectory_listings(self):
        (self.backend1_dir / "current" / "sub").mkdir(parents=True)
        (self.backend1_dir / "current" / "sub" / "old.txt").write_text("o")
        (self.backend1_dir / "next" / "sub").mkdir(parents=True)
        (self.backend1_dir / "next" / "sub" / "new.txt").write_text("n")
        (self.cache_dir / "current").mkdir()
        (self.cache_dir / "next").mkdir()
        list(self.fs.readdir('/current/sub', None))
        list(self.fs.readdir('/next/sub', None))

        self.fs.rename('/current', '/current.old')
        self.fs.rename('/next', '/current')

        for gone in ('/current/sub', '/next/sub'):
            self.assertNotIn(gone, self.fs.namespace.entry_attrs)
        self.assertEqual(self.fs.getattr('/current/sub/new.txt')['st_size'], 1)
        self.assertIn("new.txt", set(self.fs.readdir('/current/sub', None)))

    def test_rmdir_drops_its_listings(self):
        (self.cache_dir / "gone").mkdir()
        (self.backend1_dir / "gone").mkdir()
        list(self.fs.readdir('/gone', None))
        self.fs.rmdir('/gone')
        self.assertNotIn('/gone', self.fs.namespace.entry_attrs)
        self.assertNotIn('/gone', self.fs.namespace._view_inputs)

    def test_background_refresh_failure_keeps_stale_listing(self):
        (self.backend1_dir / "f.txt").write_text("f")
        self._make_stale()
        namespace = self.fs.namespace
        with patch.object(namespace, "_list_members", side_effect=RuntimeError("boom")):
            self.assertIn("f.txt", set(self.fs.readdir('/', None)))
            self._wait_refreshed()
        self.assertIn('/', namespace.entry_attrs)
        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._listing_generation, {})

    def test_restart_keeps_positive_entries_during_a_blocked_failed_member_read(self):
        (self.backend1_dir / "known.txt").write_bytes(b"observed")
        self.assertIn("known.txt", self.fs.readdir("/", None))
        self.fs.destroy("/")
        self.fs = StorageFS(self.cache_dir, self.db_path, self.backends,
                            cache_size=10 * 1024 * 1024, start_sync=False,
                            progressive_listings=True)
        entered, release = threading.Event(), threading.Event()

        def disconnect(path):
            entered.set()
            if not release.wait(10):
                raise TimeoutError("test did not release member")
            raise ConnectionError("synthetic disconnect")

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=disconnect):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                try:
                    result = pool.submit(self.fs.readdir, "/", None)
                    self.assertTrue(entered.wait(5))
                    self.assertIn("known.txt", result.result(timeout=1))
                    result = pool.submit(self.fs.getattr, "/known.txt")
                    self.assertEqual(result.result(timeout=1)["st_size"], 8)
                finally:
                    release.set()
            self._wait_refreshed()
        self.assertIn("known.txt", self.fs.readdir("/", None))
        self.assertEqual(self.fs.getattr("/known.txt")["st_size"], 8)

    def test_local_create_keeps_observed_siblings_while_members_are_blocked(self):
        (self.backend2_dir / "member-child").write_bytes(b"older observation")
        self.assertIn("member-child", self.fs.readdir("/", None))
        self.fs.namespace.progressive_listings = True
        blocked, release = threading.Event(), threading.Event()
        original = self.backends["backend1"].listdir_attrs

        def hold(path):
            blocked.set()
            if not release.wait(10):
                raise TimeoutError("test did not release member")
            return original(path)

        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=hold):
            fh = self.fs.create("/local-child", 0o644)
            try:
                self.assertEqual(set(self.fs.readdir("/", None)),
                                 {".", "..", "member-child", "local-child"})
                self.assertTrue(blocked.wait(5))
                self.assertEqual(self.fs.getattr("/member-child")["st_size"], 17)
            finally:
                release.set()
                self.fs.release("/local-child", fh)
            self._wait_refreshed()

    def test_local_changes_back_off_after_superseding_a_background_refresh(self):
        self.assertEqual({".", ".."}, set(self.fs.readdir("/", None)))
        namespace = self.fs.namespace
        entered, release = threading.Event(), threading.Event()
        list_member = self.backends["backend1"].listdir_attrs

        def hold(path):
            entered.set()
            self.assertTrue(release.wait(5))
            return list_member(path)

        with patch("storage.namespace._SUPERSEDED_REFRESH_DELAY", 30), \
             patch.object(self.backends["backend1"], "listdir_attrs", side_effect=hold) as listing:
            first = self.fs.create("/first", 0o644)
            try:
                self.assertIn("first", self.fs.readdir("/", None))
                self.assertTrue(entered.wait(5))
                second = self.fs.create("/second", 0o644)
                try:
                    release.set()
                    self._wait_refreshed()
                    for _ in range(3):
                        self.assertIn("second", self.fs.readdir("/", None))
                        self.assertNotIn("/", namespace._background_refreshes)
                    listing.assert_called_once_with("/")
                finally:
                    self.fs.release("/second", second)
            finally:
                release.set()
                self.fs.release("/first", first)

    def test_local_create_preserves_literal_child_in_desktop_snapshot(self):
        namespace = self.fs.namespace
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        literal = "local-child.backend1"
        (self.cache_dir / literal).write_bytes(b"literal")
        self.assertIn(literal, self.fs.readdir("/", None))
        writer = self.fs.create("/local-child", 0o644)
        try:
            reply = namespace.poll_desktop_additions({
                "mount_hex": os.fsencode(mount).hex(),
                "directory_hex": b"/".hex(),
                "revision": 0,
            })
            self.assertEqual("ok", reply["status"])
            self.assertEqual({b"local-child", os.fsencode(literal)},
                             {bytes.fromhex(name) for name, _ in reply["entries"]})
        finally:
            self.fs.release("/local-child", writer)

    def test_initial_desktop_snapshot_reports_already_enumerated_removals(self):
        namespace = self.fs.namespace
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        namespace.readdir_snapshot_ttl = 0
        attached = time.monotonic_ns() // 1000
        first = self.backend1_dir / "first.txt"
        second = self.backend1_dir / "second.txt"
        restored = self.backend1_dir / "restored.txt"
        for child in (first, second, restored):
            child.write_text("member only")
        self.assertTrue({child.name for child in (first, second, restored)}.issubset(
            self.fs.readdir("/", None)))
        first.unlink()
        restored.unlink()
        self.assertNotIn(first.name, self.fs.readdir("/", None))
        second.unlink()
        restored.write_text("back")
        self.assertNotIn(second.name, self.fs.readdir("/", None))
        request = {
            "mount_hex": os.fsencode(mount).hex(), "directory_hex": b"/".hex(),
            "revision": 0, "since_us": attached,
        }
        reply = namespace.poll_desktop_additions(request)
        self.assertEqual("ok", reply["status"])
        self.assertEqual({first.name, second.name},
                         {os.fsdecode(bytes.fromhex(name)) for name in reply["removed"]})
        self.assertEqual({os.fsencode(restored.name)}, {bytes.fromhex(name) for name, _ in reply["entries"]})
        followup = {key: value for key, value in request.items() if key != "since_us"}
        followup["revision"] = reply["revision"]
        self.assertEqual("unchanged", namespace.poll_desktop_additions(followup)["status"])

    def test_initial_desktop_snapshot_reports_a_gap_after_view_eviction(self):
        namespace = self.fs.namespace
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        namespace.readdir_snapshot_ttl = 0
        namespace.listing_limit = 1
        for member_root in (self.backend1_dir, self.backend2_dir):
            (member_root / "observed").mkdir()
            (member_root / "other").mkdir()
        removed = self.backend1_dir / "observed" / "gone.txt"
        removed.write_text("member only")
        request = {
            "mount_hex": os.fsencode(mount).hex(), "directory_hex": b"/observed".hex(),
            "revision": 0, "since_us": time.monotonic_ns() // 1000,
        }
        self.assertIn(removed.name, self.fs.readdir("/observed", None))
        removed.unlink()
        self.assertNotIn(removed.name, self.fs.readdir("/observed", None))
        self.assertEqual([os.fsencode(removed.name).hex()],
                         namespace.poll_desktop_additions(request)["removed"])

        self.fs.readdir("/other", None)
        self.assertNotIn("/observed", namespace.desktop_additions.revisions)
        self.assertEqual("too-large", namespace.poll_desktop_additions(request)["status"])
        self.fs.readdir("/observed", None)
        self.assertEqual("too-large", namespace.poll_desktop_additions(request)["status"])
        later = {**request, "since_us": time.monotonic_ns() // 1000}
        self.assertEqual("ok", namespace.poll_desktop_additions(later)["status"])

    def test_initial_desktop_snapshot_removes_conflict_aliases_served_after_publication(self):
        from storage.checksums import ChecksumRecord

        namespace = self.fs.namespace
        mount = self.temp_dir / "mount"
        namespace.desktop_additions = DesktopAdditions(mount)
        (self.backend1_dir / "dup.txt").write_text("one")
        replica = self.backend2_dir / "dup.txt"
        replica.write_text("two")
        namespace.readdir_snapshot_ttl = 60.0
        attached = time.monotonic_ns() // 1000
        with patch.object(self.fs, "_schedule_checksum_task"):
            self.assertIn("dup.txt", self.fs.readdir("/", None))
        with self.fs._checksum_lock:
            for member, digest in (("backend1", "aa"), ("backend2", "bb")):
                self.fs._checksum_records[("/dup.txt", member)] = ChecksumRecord(
                    checksum=digest, timestamp=time.time())
        aliases = {"dup.txt.backend1", "dup.txt.backend2"}
        self.assertTrue(aliases.issubset(self.fs.readdir("/", None)))
        replica.unlink()
        namespace.readdir_snapshot_ttl = 0
        self.assertIn("dup.txt", self.fs.readdir("/", None))
        reply = namespace.poll_desktop_additions({
            "mount_hex": os.fsencode(mount).hex(), "directory_hex": b"/".hex(),
            "revision": 0, "since_us": attached,
        })
        self.assertEqual("ok", reply["status"])
        self.assertEqual(aliases, {os.fsdecode(bytes.fromhex(name)) for name in reply["removed"]})

    def test_initial_desktop_snapshot_retires_names_from_a_restored_readdir(self):
        remote = self.backend1_dir / "old.txt"
        remote.write_text("remembered member-only entry")
        self.assertIn(remote.name, self.fs.readdir("/", None))
        self.fs.destroy("/")
        remote.unlink()
        mount = self.temp_dir / "mount"
        self.fs = StorageFS(self.cache_dir, self.db_path, self.backends,
                            cache_size=10 * 1024 * 1024, start_sync=False, readdir_ttl=60.0,
                            desktop_mountpoint=mount)
        namespace = self.fs.namespace
        self.assertNotIn("/", namespace.desktop_additions.revisions)
        attached = time.monotonic_ns() // 1000
        with patch.object(namespace, "_schedule_refresh"):
            self.assertIn(remote.name, self.fs.readdir("/", None))
        namespace.readdir_snapshot_ttl = 0
        self.assertNotIn(remote.name, self.fs.readdir("/", None))
        reply = namespace.poll_desktop_additions({
            "mount_hex": os.fsencode(mount).hex(), "directory_hex": b"/".hex(),
            "revision": 0, "since_us": attached,
        })
        self.assertEqual("ok", reply["status"])
        self.assertEqual([os.fsencode(remote.name).hex()], reply["removed"])

    def test_initial_desktop_snapshot_bounds_combined_removals(self):
        desktop = DesktopAdditions(self.temp_dir / "mount")
        with patch("storage.desktop_additions.DESKTOP_VIEW_NAME_LIMIT", 3):
            desktop.published("/", 4, ["a", "b", "c"])
            desktop.published("/", 4, ["keep"])
            desktop.served("/", 4, ["now-hidden-alias", "keep"])
            reply = desktop.snapshot("/", 0, None, ["keep"], {})
        self.assertEqual("too-large", reply["status"])
        self.assertNotIn("removed", reply)

    def test_restart_after_local_rename_keeps_only_unchanged_member_names(self):
        (self.backend1_dir / "before.txt").write_bytes(b"original")
        (self.backend2_dir / "uncached-sibling.txt").write_bytes(b"sibling")
        reader = self.fs.open("/before.txt", os.O_RDONLY)
        self.fs.release("/before.txt", reader)
        self.assertIn("before.txt", self.fs.readdir("/", None))
        with patch.object(self.fs.state_manager, "store_directory_observation",
                          wraps=self.fs.state_manager.store_directory_observation) as saved:
            self.fs.rename("/before.txt", "/after.txt")
            saved.assert_not_called()
        self.fs.destroy("/")
        self.fs = StorageFS(self.cache_dir, self.db_path, self.backends,
                            cache_size=10 * 1024 * 1024, start_sync=False,
                            progressive_listings=True)
        namespace = self.fs.namespace
        with patch.object(self.backends["backend1"], "listdir_attrs", side_effect=TimeoutError), \
             patch.object(self.backends["backend2"], "listdir_attrs", side_effect=TimeoutError):
            names = self.fs.readdir("/", None)
            self.assertIn("after.txt", names)
            self.assertIn("uncached-sibling.txt", names)
            self.assertNotIn("before.txt", names)
            self.assertEqual(7, self.fs.getattr("/uncached-sibling.txt")["st_size"])
            self.assertTrue(self._wait_for(lambda: not namespace._background_refreshes))

    def test_cold_listing_retries_a_single_superseded_scan(self):
        path = self.backend1_dir / "stale-name"
        path.write_bytes(b"old")
        raced = False

        def invalidate_once(_path):
            nonlocal raced
            if not raced:
                path.rename(self.backend1_dir / "current-name")
                self.fs.namespace.invalidate_dir_cache_entry("/")
                raced = True

        with self._wrap_listdir_attrs("backend1", after=invalidate_once):
            names = self.fs.readdir("/", None)
        self.assertTrue(raced)
        self.assertIn("current-name", names)
        self.assertNotIn("stale-name", names)

    def test_cold_scan_racing_multiple_creates_serves_new_local_names(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        namespace.readdir_snapshot_ttl = 0
        (self.backend2_dir / "remote-child").touch()
        entered, first_release, rest_release = (threading.Event() for _ in range(3))

        def hold_after_read(_path):
            if not entered.is_set():
                entered.set()
                self.assertTrue(first_release.wait(5))
            else:
                self.assertTrue(rest_release.wait(5))

        with self._wrap_listdir_attrs("backend2", after=hold_after_read), \
             self._wrap_listdir_attrs("backend1", before=lambda _path: rest_release.wait(5)):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                reading = pool.submit(self.fs.readdir, "/", None)
                try:
                    self.assertTrue(entered.wait(3))
                    first = self.fs.create("/one", 0o644)
                    second = self.fs.create("/two", 0o644)
                    self.fs.release("/one", first)
                    self.fs.release("/two", second)
                    first_release.set()
                    self.assertEqual(set(reading.result(timeout=3)), {".", "..", "one", "two"})
                finally:
                    first_release.set()
                    rest_release.set()
            self.assertTrue(self._wait_for(
                lambda: "remote-child" in namespace.readdir_snapshot.get("/", (None, ()))[1],
            ))

    def test_cold_empty_success_is_distinct_from_all_unavailable(self):
        namespace = self.fs.namespace
        namespace.progressive_listings = True
        with patch.object(self.backends["backend1"], "listdir_attrs",
                          side_effect=ConnectionError("no member 1")):
            self.assertEqual(set(self.fs.readdir("/", None)), {".", ".."})
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(namespace._fresh_members["/"], {"backend2"})
        namespace.invalidate_all_listings()
        with patch.object(self.backends["backend1"], "listdir_attrs",
                          side_effect=ConnectionError("no member 1")), \
             patch.object(self.backends["backend2"], "listdir_attrs",
                          side_effect=ConnectionError("no member 2")):
            self.assertEqual(set(self.fs.readdir("/", None)), {".", ".."})
            self.assertTrue(self._wait_for(lambda: not namespace._listings_in_flight))
            self.assertEqual(namespace._fresh_members["/"], set())
            present, missing = namespace.read_source_hints(namespace.resolve_path("/undecided"))
            self.assertEqual((present, missing), ({}, set()))

    def test_expired_listing_and_child_attrs_survive_blocked_refresh(self):
        (self.backend1_dir / "old.txt").write_bytes(b"old")
        namespace = self.fs.namespace
        namespace.listing_max_stale = 60.0
        self._make_stale()
        (self.backend2_dir / "new.txt").write_bytes(b"new")
        member = self.backends["backend1"]
        original = member.listdir_attrs
        entered, release = threading.Event(), threading.Event()

        def blocked(path):
            entered.set()
            if not release.wait(10):
                raise TimeoutError("test did not release member")
            return original(path)

        with patch.object(member, "listdir_attrs", side_effect=blocked):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                try:
                    listing = pool.submit(self.fs.readdir, "/", None)
                    self.assertTrue(entered.wait(5))
                    self.assertEqual(set(listing.result(timeout=1)), {".", "..", "old.txt"})
                    child = pool.submit(self.fs.getattr, "/old.txt")
                    self.assertEqual(child.result(timeout=1)["st_size"], 3)
                finally:
                    release.set()
            self._wait_refreshed()
        self.assertIn("new.txt", self.fs.readdir("/", None))

    def test_shutdown_tolerates_a_background_refresh_in_flight(self):
        (self.backend1_dir / "f.txt").write_text("f")
        (self.backend1_dir / "sub").mkdir()
        self._make_stale('/')
        self._make_stale('/sub')
        namespace = self.fs.namespace
        started, release = threading.Event(), threading.Event()

        def before(_path):
            started.set()
            release.wait(5)

        with self._wrap_listdir_attrs("backend1", before=before):
            list(self.fs.readdir('/', None))     # running
            self.assertTrue(started.wait(5))
            list(self.fs.readdir('/sub', None))  # queued behind it
            namespace.shutdown()
            release.set()
            self.assertTrue(self._wait_for(lambda: not namespace._background_refreshes))

        self.assertEqual(namespace._listings_in_flight, {})
        self.assertEqual(namespace._listing_generation, {})
        # After shutdown a stale listing schedules nothing.
        self._make_stale('/sub')
        list(self.fs.readdir('/sub', None))
        self.assertEqual(namespace._background_refreshes, set())

    def test_conflict_view_compares_member_links_by_target(self):
        # ditz symlink-replication: a link copy is compared by its target
        # string, on the hash worker, never by what it points at, and a link
        # to a directory is no longer passed over as a directory.
        (self.backend1_dir / "real").mkdir()
        (self.backend2_dir / "real").mkdir()
        (self.backend1_dir / "linked").symlink_to("real")
        (self.backend2_dir / "linked").symlink_to("real")
        listing_thread = threading.get_ident()
        readlink_threads = []
        for backend in self.backends.values():
            real = backend.readlink

            def readlink(path, _real=real):
                readlink_threads.append(threading.get_ident())
                return _real(path)

            patcher = patch.object(backend, "readlink", side_effect=readlink)
            patcher.start()
            self.addCleanup(patcher.stop)
        hashes = self._hashes()

        entries = self._list_and_settle()
        self.assertIn("linked", entries)
        self.assertNotIn("linked.backend1", entries)
        self.assertEqual(len(readlink_threads), 2)
        self.assertNotIn(listing_thread, readlink_threads)
        self.assertEqual(hashes, [])
        self.assertEqual(self.fs._checksum_records[("/linked", "backend1")].checksum,
                         link_checksum("real"))

        (self.backend2_dir / "linked").unlink()
        (self.backend2_dir / "linked").symlink_to("real/.")
        self._list_and_settle()  # hashes; the next listing applies them
        entries = self._list_and_settle()
        self.assertIn("linked.backend1", entries)
        self.assertIn("linked.backend2", entries)

    def test_view_hashes_never_download(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        member = self.backends["backend2"]
        with patch.object(member, "get_fast_checksum",
                          side_effect=ChecksumUnavailable(errno.EIO, "no remote hash")) as hashed:
            self.assertIn("dup.txt", self._list_and_settle())
            self.assertEqual(hashed.call_args.kwargs, {"allow_download": False})
            # Unverified: plain name, marked in the xattr, and not retried
            # while the listing reports the same basis.
            self.assertIn("dup.txt", self._list_and_settle())
            self.assertEqual(hashed.call_count, 1)
        record = self.fs._checksum_records[("/dup.txt", "backend2")]
        self.assertIsNone(record.checksum)
        entries = yaml.safe_load(self.fs.getxattr('/dup.txt', StorageFS.CHECKSUM_XATTR))
        self.assertIn(f"backend2:unverified:{record.timestamp}", entries)

    def test_hash_that_could_not_run_records_nothing_and_is_retried(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        member = self.backends["backend2"]
        with patch.object(member, "get_fast_checksum",
                          side_effect=ConnectionResetError("dropped")) as hashed:
            self.assertIn("dup.txt", self._list_and_settle())
            self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)
            self._list_and_settle()
            self.assertEqual(hashed.call_count, 2)
        self._list_and_settle()
        self.assertIsNotNone(self.fs._checksum_records[("/dup.txt", "backend2")].checksum)

    def test_failed_replacement_hash_drops_the_old_record(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        member = self.backends["backend2"]
        self.assertIn(("/dup.txt", "backend2"), self.fs._checksum_records)
        with patch.object(member, "get_fast_checksum", side_effect=ConnectionResetError("dropped")):
            self.fs._schedule_checksum_task(member, "/dup.txt", replace=True)
            self.assertTrue(self._wait_for(
                lambda: ("/dup.txt", "backend2") not in self.fs._checksum_records))

    def test_local_write_to_size_split_name_keeps_the_listing(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("three")
        self.fs.namespace.readdir_snapshot_ttl = float('inf')
        self.assertIn("dup.txt.backend2", set(self.fs.readdir('/', None)))
        # What mark_file_dirty does on every write: no member changed yet.
        self.fs.namespace.forget_listed_attrs('/dup.txt.backend2', removing=False)
        self.assertIn('/', self.fs.namespace.readdir_snapshot)

    def test_change_to_size_split_name_relists_its_directory(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("three")
        (self.backend2_dir / "sibling.txt").write_text("retained")
        self.fs.namespace.readdir_snapshot_ttl = float('inf')  # as with watchers
        self.assertIn("dup.txt.backend2", set(self.fs.readdir('/', None)))
        (self.backend2_dir / "dup.txt").write_text("one")
        # A watcher event for the name (or a write to a copy) forgets it.
        self.fs._on_remote_change('/dup.txt')
        with patch.object(self.backends["backend2"], "lstat", side_effect=AssertionError("cold stat")):
            self.assertEqual(8, self.fs.getattr("/sibling.txt")["st_size"])
        entries = set(self.fs.readdir('/', None))
        self.assertIn("dup.txt", entries)
        self.assertIn("sibling.txt", entries)
        self.assertTrue(self._wait_for(lambda: not self.fs.namespace._background_refreshes))
        self.assertNotIn("dup.txt.backend2", self.fs.readdir('/', None))

    def test_failed_member_listing_keeps_size_split_and_hashes_nothing_there(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("three")
        (self.backend1_dir / "eq.txt").write_text("same")
        (self.backend2_dir / "eq.txt").write_text("same")
        self.assertIn("dup.txt.backend2", set(self.fs.readdir('/', None)))
        self.fs._forget_checksums({"/eq.txt"})
        with patch.object(self.fs, "_schedule_checksum_task") as schedule_task, \
                patch.object(self.backends["backend2"], "listdir_attrs",
                             side_effect=ConnectionResetError("dropped")):
            namespace = self.fs.namespace
            entries = set(namespace._list_members('/', namespace._begin_listing('/')))
            namespace._end_listing('/')
        self.assertIn("dup.txt.backend1", entries)
        self.assertIn("dup.txt.backend2", entries)
        self.assertNotIn("dup.txt", entries)
        # eq.txt is listed only by backend1 this round: nothing to compare.
        schedule_task.assert_not_called()

    def test_hash_dropped_from_full_queue_forgets_the_old_record(self):
        (self.backend2_dir / "a.txt").write_text("a")
        (self.backend2_dir / "b.txt").write_text("b")
        member = self.backends["backend2"]
        with self.fs._checksum_lock:
            for name in ("/a.txt", "/b.txt"):
                self.fs._checksum_records[(name, "backend2")] = ChecksumRecord(
                    checksum="old", timestamp=time.time())
        self.fs._checksum_queues.limit = 1
        started, release = threading.Event(), threading.Event()

        def hold():
            started.set()
            release.wait(5)

        blocker = self.fs._checksum_queues.submit("backend2", hold)
        self.assertTrue(started.wait(5))
        # A new basis (a listing's hash); a replacing hash is never dropped.
        self.fs._schedule_checksum_task(member, "/a.txt", (1, 1.0, None))
        self.fs._schedule_checksum_task(member, "/b.txt", (1, 1.0, None))  # drops /a.txt's
        self.assertNotIn(("/a.txt", "backend2"), self.fs._checksum_records)
        self.assertNotIn(("/a.txt", "backend2"), self.fs._checksum_tasks)
        release.set()
        blocker.result(timeout=5)
        self.assertTrue(self._wait_for(
            lambda: self.fs._checksum_records[("/b.txt", "backend2")].checksum != "old"))

    def test_size_split_xattr_carries_listed_sizes(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("three")
        # A listing that stays published (_list_and_settle's expires at once).
        self.assertIn("dup.txt.backend1", set(self.fs.readdir('/', None)))
        entries = yaml.safe_load(self.fs.getxattr('/dup.txt.backend1', StorageFS.CHECKSUM_XATTR))
        self.assertEqual(sorted(e.rsplit(":", 1)[0] for e in entries),
                         ["backend1:size=3", "backend2:size=5"])
        self.assertIn(StorageFS.CHECKSUM_XATTR, self.fs.listxattr('/dup.txt.backend2'))

    def test_one_hash_at_a_time_per_member(self):
        for i in range(6):
            for member_dir in (self.backend1_dir, self.backend2_dir):
                (member_dir / f"dup{i}.bin").write_bytes(b"x" * 64)
        lock = threading.Lock()
        running = {name: 0 for name in self.backends}
        peak = {name: 0 for name in self.backends}
        for name, backend in self.backends.items():
            real = backend.get_fast_checksum

            def tracked(path, _name=name, _real=real, **kwargs):
                with lock:
                    running[_name] += 1
                    peak[_name] = max(peak[_name], running[_name])
                time.sleep(0.02)
                try:
                    return _real(path, **kwargs)
                finally:
                    with lock:
                        running[_name] -= 1

            patcher = patch.object(backend, "get_fast_checksum", side_effect=tracked)
            patcher.start()
            self.addCleanup(patcher.stop)

        self._list_and_settle()
        self.assertEqual(peak, {name: 1 for name in self.backends})
        self.assertEqual(len(self.fs._checksum_records), 12)

    def test_release_of_conflict_copy_hashes_off_the_calling_thread(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("three")
        (self.backend1_dir / "sibling.txt").write_text("unchanged")
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        member = self.backends["backend2"]
        real = member.get_fast_checksum
        hash_threads = []

        def recorded(path, **kwargs):
            hash_threads.append(threading.get_ident())
            return real(path, **kwargs)

        with patch.object(member, "get_fast_checksum", side_effect=recorded):
            fh = self.fs.open('/dup.txt.backend2', os.O_WRONLY | os.O_TRUNC)
            self.fs.write('/dup.txt.backend2', b"fresh", 0, fh)
            self.fs.release('/dup.txt.backend2', fh)
            self.assertEqual((self.backend2_dir / "dup.txt").read_bytes(), b"fresh")
            # Retire just the invalidated size split and keep the observed sibling.
            namespace = self.fs.namespace
            self.assertEqual({}, namespace.size_split_markers("/dup.txt")[0])
            self.assertIn("sibling.txt", namespace.readdir_snapshot["/"][1])
            self.assertTrue(self._wait_for(
                lambda: ("/dup.txt", "backend2") in self.fs._checksum_records))
        self.assertEqual(len(hash_threads), 1)
        self.assertNotEqual(hash_threads[0], threading.get_ident())
        self.assertEqual(self.fs._checksum_records[("/dup.txt", "backend2")].checksum,
                         fast_checksum_bytes(b"fresh"))

    OLD = b"old"
    NEW = b"newer bytes"

    def _cache_clean(self, name, content):
        """A cached copy of /name with a CLEAN row describing it."""
        cache_path = self.cache_dir / name
        cache_path.write_bytes(content)
        st = cache_path.lstat()
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path=f"/{name}", size=st.st_size, checksum="c", last_access=1.0,
            last_modified=st.st_mtime, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False,
            encryption_key_id=None,
        ))
        return cache_path

    def _listed_then_synced(self, name):
        """List /name at OLD, then a local write of NEW that has synced.

        The watcher's echo of the sync is lost (nothing invalidates the
        listing), and the readdir TTL is unbounded, as with watchers on.
        """
        self.fs.sync_manager.stop()
        self.fs.namespace.readdir_snapshot_ttl = float('inf')
        (self.backend1_dir / name).write_bytes(self.OLD)
        list(self.fs.readdir('/', None))
        cache_path = self._cache_clean(name, self.NEW)
        (self.backend1_dir / name).write_bytes(self.NEW)
        return cache_path

    def test_eviction_forgets_listing_attrs(self):
        cache_path = self._listed_then_synced("evicted.txt")

        self.assertTrue(self.fs.cache_manager.evict_lru_files(bytes_needed=1))

        self.assertFalse(cache_path.exists())
        self.assertEqual(self.fs.getattr('/evicted.txt')['st_size'], len(self.NEW))

    def test_eviction_keeps_a_racing_listing_from_restoring_old_attributes(self):
        # A listing that read the member before the sync and publishes after
        # the eviction must not put the old attributes back: it is published
        # without them.
        self.fs.sync_manager.stop()
        self.fs.namespace.readdir_snapshot_ttl = float('inf')
        (self.backend1_dir / "raced.txt").write_bytes(self.OLD)
        cache_path = self._cache_clean("raced.txt", self.NEW)
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums

        def schedule_then_sync_and_evict(*args, **kwargs):
            real(*args, **kwargs)
            (self.backend1_dir / "raced.txt").write_bytes(self.NEW)
            self.assertTrue(self.fs.cache_manager.evict_lru_files(bytes_needed=1))

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=schedule_then_sync_and_evict):
            list(self.fs.readdir('/', None))

        self.assertFalse(cache_path.exists())
        self.assertIn("raced.txt", namespace.entry_attrs['/'][2])
        self.assertNotIn("raced.txt", namespace.entry_attrs['/'][1]["backend1"])
        self.assertEqual(self.fs.getattr('/raced.txt')['st_size'], len(self.NEW))

    def test_invalidation_forgets_listing_attrs(self):
        # _invalidate_file_cache alone, without the watcher's directory
        # invalidation that _on_remote_change also makes.
        cache_path = self._listed_then_synced("invalidated.txt")

        self.fs._invalidate_file_cache('/invalidated.txt')

        self.assertFalse(cache_path.exists())
        self.assertEqual(self.fs.getattr('/invalidated.txt')['st_size'], len(self.NEW))

    def test_conflict_copy_invalidation_forgets_canonical_listing(self):
        (self.backend1_dir / "dup.txt").write_bytes(b"one")
        (self.backend2_dir / "dup.txt").write_bytes(self.OLD)
        self.fs.sync_manager.stop()
        self.fs.namespace.readdir_snapshot_ttl = float('inf')
        list(self.fs.readdir('/', None))
        cache_path = self.cache_dir / "dup.txt.backend2"
        cache_path.write_bytes(self.NEW)
        (self.backend2_dir / "dup.txt").write_bytes(self.NEW)

        self.fs._invalidate_file_cache('/dup.txt.backend2')

        self.assertFalse(cache_path.exists())
        self.assertEqual(self.fs.getattr('/dup.txt.backend2')['st_size'], len(self.NEW))

    def test_local_write_forgets_listing_attrs(self):
        self.fs.sync_manager.stop()
        (self.backend1_dir / "written.txt").write_bytes(self.OLD)
        (self.backend2_dir / "written.txt").write_bytes(self.OLD)
        list(self.fs.readdir('/', None))
        fd = self.fs.open('/written.txt', os.O_RDWR)
        listing = self.fs.namespace.entry_attrs['/'][1]
        self.assertIn("written.txt", listing["backend1"])

        self.fs.write('/written.txt', self.NEW, 0, fd)
        self.fs.release('/written.txt', fd)

        self.assertNotIn("written.txt", listing["backend1"])
        self.assertNotIn("written.txt", listing["backend2"])
        # The copy is the only record of the write; getattr reads it.
        self.assertEqual(self.fs.getattr('/written.txt')['st_size'], len(self.NEW))

    def test_write_during_a_listing_does_not_discard_it(self):
        # Writes come at write rate; a listing must not be thrown away for
        # each one, or a directory with an active writer is never listed
        # for long enough to answer getattr. The written copy exists, so the
        # listing is not consulted for it.
        self.fs.sync_manager.stop()
        (self.backend1_dir / "appended.txt").write_bytes(self.OLD)
        fd = self.fs.open('/appended.txt', os.O_RDWR)
        namespace = self.fs.namespace
        real = namespace._schedule_directory_checksums

        def schedule_then_write(*args, **kwargs):
            real(*args, **kwargs)
            self.fs.write('/appended.txt', self.NEW, 0, fd)

        with patch.object(namespace, "_schedule_directory_checksums", side_effect=schedule_then_write):
            list(self.fs.readdir('/', None))
        self.fs.release('/appended.txt', fd)

        self.assertIn('/', namespace.entry_attrs)
        self.assertEqual(self.fs.getattr('/appended.txt')['st_size'], len(self.NEW))

    def test_forgetting_listing_attrs_does_not_wait_for_a_listing(self):
        # A listing holds dir_cache_lock across its member round trips;
        # eviction and invalidation run under the index and descriptor
        # locks and must not wait for it.
        evicted = self._listed_then_synced("evicted.txt")
        invalidated = self._cache_clean("invalidated.txt", self.NEW)
        written = self._cache_clean("written.txt", self.NEW)
        finished = threading.Event()

        def evict_and_invalidate():
            written.write_bytes(self.NEW + self.NEW)
            self.fs.cache_manager.mark_file_dirty('/written.txt', written)
            self.fs._invalidate_file_cache('/invalidated.txt')
            self.fs.cache_manager.evict_lru_files(bytes_needed=1)
            finished.set()

        worker = threading.Thread(target=evict_and_invalidate, daemon=True)
        with self.fs._dir_cache_lock:
            worker.start()
            self.assertTrue(finished.wait(5.0))
        worker.join()
        self.assertFalse(evicted.exists())
        self.assertFalse(invalidated.exists())
        self.assertTrue(written.exists())

    def _hashes(self):
        """Wrap every member's get_fast_checksum; return the list of
        (member, path) it is called with."""
        calls = []
        for name, backend in self.backends.items():
            real = backend.get_fast_checksum

            def counted(path, *args, _name=name, _real=real, **kwargs):
                calls.append((_name, path))
                return _real(path, *args, **kwargs)

            patcher = patch.object(backend, "get_fast_checksum", side_effect=counted)
            patcher.start()
            self.addCleanup(patcher.stop)
        return calls

    def _list_and_settle(self, path='/'):
        """List path past the snapshot and wait for its checksum tasks."""
        self.fs.namespace.readdir_snapshot_ttl = 0
        self.fs.namespace.listing_max_stale = 0  # relist at once, not in the background
        entries = set(self.fs.readdir(path, None))

        def settled():
            # A done callback drops its task and records its result under
            # the lock; reading outside it could land in between.
            with self.fs._checksum_lock:
                return not self.fs._checksum_tasks

        self.assertTrue(self._wait_for(settled))
        return entries

    def test_repeated_readdir_hashes_recorded_checksum_once(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()

        for _ in range(3):
            self.assertIn("dup.txt", self._list_and_settle())

        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])
        st = (self.backend2_dir / "dup.txt").stat()
        self.assertEqual(
            self.fs._checksum_records[("/dup.txt", "backend2")].basis,
            (4, st.st_mtime, st.st_ctime),
        )

    def _remount(self):
        """A fresh StorageFS on the same index, as after an unmount."""
        self.fs.namespace.shutdown()
        self.fs._checksum_queues.shutdown()
        self.fs.sync_manager.stop()
        self.fs.state_manager.close()
        self.fs = StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends=self.backends,
            cache_size=10 * 1024 * 1024,
            num_sync_workers=1,
        )

    def test_persisted_hashes_split_the_first_listing_after_a_remount(self):
        (self.backend1_dir / "dup.txt").write_text("aaaa")
        (self.backend2_dir / "dup.txt").write_text("bbbb")
        self._list_and_settle()
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self._remount()
        hashes = self._hashes()
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self.assertEqual(hashes, [])
        record = self.fs._checksum_records[("/dup.txt", "backend2")]
        self.assertEqual(record.checksum, fast_checksum_bytes(b"bbbb"))

    def test_persisted_hash_from_another_basis_is_not_used(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        self._remount()
        target = self.backend2_dir / "dup.txt"
        before = target.stat()
        time.sleep(0.02)
        target.write_text("diff")
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))  # only ctime moved
        hashes = self._hashes()
        self._list_and_settle()
        self.assertEqual(hashes, [("backend2", "/dup.txt")])
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        row = self.fs.state_manager.get_member_checksum("/dup.txt", "backend2")
        self.assertEqual(row.checksum, fast_checksum_bytes(b"diff"))

    def test_forgotten_hashes_leave_the_index_too(self):
        (self.backend1_dir / "d").mkdir()
        (self.backend2_dir / "d").mkdir()
        for name in ("d/dup.txt", "dup.txt"):
            (self.backend1_dir / name).write_text("same")
            (self.backend2_dir / name).write_text("same")
        self._list_and_settle('/d')
        self._list_and_settle('/')
        state = self.fs.state_manager
        self.assertIsNotNone(state.get_member_checksum("/dup.txt", "backend1"))
        # A watcher event: the member changed, even if its stat did not.
        self.fs._on_remote_change('/dup.txt')
        self.assertIsNone(state.get_member_checksum("/dup.txt", "backend1"))
        self.assertIsNone(state.get_member_checksum("/dup.txt", "backend2"))
        self.fs._forget_checksums({"/d"}, subtree=True)
        self.assertIsNone(state.get_member_checksum("/d/dup.txt", "backend2"))

    def test_unverified_and_failed_hashes_are_not_persisted(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        state = self.fs.state_manager
        self.assertIsNotNone(state.get_member_checksum("/dup.txt", "backend2"))
        member = self.backends["backend2"]
        with patch.object(member, "get_fast_checksum",
                          side_effect=ChecksumUnavailable(errno.EIO, "no remote hash")):
            self.fs._schedule_checksum_task(member, "/dup.txt", replace=True)
            self.assertTrue(self._wait_for(
                lambda: self.fs._checksum_records[("/dup.txt", "backend2")].checksum is None))
        self.assertIsNone(state.get_member_checksum("/dup.txt", "backend2"))
        # Without a basis a digest is kept in memory only.
        self.fs._schedule_checksum_task(member, "/dup.txt", replace=True)
        self.assertTrue(self._wait_for(
            lambda: self.fs._checksum_records[("/dup.txt", "backend2")].checksum is not None))
        self.assertIsNone(state.get_member_checksum("/dup.txt", "backend2"))
        st = (self.backend2_dir / "dup.txt").stat()
        basis = (st.st_size, st.st_mtime, st.st_ctime)
        self.fs._schedule_checksum_task(member, "/dup.txt", basis, replace=True)
        self.assertTrue(self._wait_for(
            lambda: state.get_member_checksum("/dup.txt", "backend2") is not None))
        with patch.object(member, "get_fast_checksum", side_effect=ConnectionResetError("dropped")):
            self.fs._schedule_checksum_task(member, "/dup.txt", basis, replace=True)
            self.assertTrue(self._wait_for(
                lambda: state.get_member_checksum("/dup.txt", "backend2") is None))

    def _upload(self, name, content):
        """What a sync of name does to backend2: copy, then the callback."""
        cache_path = self.temp_dir / "upload-src"
        cache_path.write_bytes(content)
        member = self.backends["backend2"]
        member.copy_from_local(cache_path, name)
        self.fs._record_member_written(name, member, cache_path, fast_checksum_bytes(content))

    def test_synced_upload_is_recorded_with_the_members_basis(self):
        (self.backend1_dir / "dup.txt").write_text("aaaa")
        self._upload("/dup.txt", b"bbbb")
        st = (self.backend2_dir / "dup.txt").stat()
        row = self.fs.state_manager.get_member_checksum("/dup.txt", "backend2")
        self.assertEqual(row.checksum, fast_checksum_bytes(b"bbbb"))
        self.assertEqual(row.basis, (4, st.st_mtime, st.st_ctime))
        # Not tracked by the view yet: persisted, not held in memory.
        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)
        hashes = self._hashes()
        self._list_and_settle()  # backend1's hash lands after this listing
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self.assertEqual(hashes, [("backend1", "/dup.txt")])

    def test_synced_upload_replaces_a_tracked_record_and_its_hash(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self.assertIn("dup.txt", self._list_and_settle())
        target = self.backend2_dir / "dup.txt"
        before = target.stat()
        # A same-size rewrite that keeps the mtime: on a member without
        # ctime, no listing could tell. The upload's own record does.
        self._upload("/dup.txt", b"diff")
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
        st = target.stat()
        self.fs._record_member_written(
            "/dup.txt", self.backends["backend2"], self.temp_dir / "upload-src",
            fast_checksum_bytes(b"diff"))
        record = self.fs._checksum_records[("/dup.txt", "backend2")]
        self.assertEqual(record.checksum, fast_checksum_bytes(b"diff"))
        self.assertEqual(record.basis, (4, st.st_mtime, st.st_ctime))
        hashes = self._hashes()
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self.assertEqual(hashes, [])

    def test_upload_of_unknown_content_drops_the_record(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        cache_path = self.temp_dir / "upload-src"
        cache_path.write_bytes(b"same")
        self.fs._record_member_written("/dup.txt", self.backends["backend2"], cache_path, None)
        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2"))
        # A member stat that fails leaves nothing either.
        self._upload("/dup.txt", b"same")
        self.assertIsNotNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2"))
        with patch.object(self.backends["backend2"], "stat", side_effect=OSError("gone")):
            self.fs._record_member_written(
                "/dup.txt", self.backends["backend2"], cache_path, fast_checksum_bytes(b"same"))
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2"))

    def _age_rows(self, seconds):
        """Make every persisted row look checked `seconds` ago."""
        state = self.fs.state_manager
        with state._checksum_db_lock:
            state._checksum_conn.execute(
                "UPDATE member_checksums SET verified_at = verified_at - ?", (seconds,))
            state._checksum_conn.commit()

    def _reverify_and_settle(self):
        self.fs._reverify_tick()

        def settled():
            with self.fs._checksum_lock:
                return not self.fs._checksum_tasks
        self.assertTrue(self._wait_for(settled))

    def test_reverify_finds_a_rewrite_the_basis_hides(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self.assertIn("dup.txt", self._list_and_settle())
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        old_basis = self.fs._checksum_records[("/dup.txt", "backend2")].basis
        (self.backend2_dir / "dup.txt").write_text("diff")
        # What a member without ctime reports after a same-second rewrite:
        # the basis the record was made from.
        real_stat = self.backends["backend2"].stat

        def same_basis(path):
            st = real_stat(path)
            return os.stat_result((st.st_mode, st.st_ino, st.st_dev, st.st_nlink, st.st_uid,
                                   st.st_gid, old_basis[0], st.st_atime, old_basis[1],
                                   old_basis[2]))
        hashes = self._hashes()
        with patch.object(self.backends["backend2"], "stat", side_effect=same_basis):
            self._reverify_and_settle()
        # One file per member per pass: backend1's row and backend2's.
        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])
        record = self.fs._checksum_records[("/dup.txt", "backend2")]
        self.assertEqual(record.checksum, fast_checksum_bytes(b"diff"))
        self.assertEqual(record.basis, old_basis)
        self.assertEqual(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2").checksum,
                         fast_checksum_bytes(b"diff"))
        self.fs.namespace.readdir_snapshot_ttl = float('inf')
        self.assertIn("dup.txt.backend2", set(self.fs.readdir('/', None)))

    def test_reverify_takes_only_old_rows_and_moves_them_back(self):
        for name in ("a.txt", "b.txt"):
            (self.backend1_dir / name).write_text("same")
            (self.backend2_dir / name).write_text("same")
        self._list_and_settle()
        hashes = self._hashes()
        self._reverify_and_settle()
        self.assertEqual(hashes, [])  # checked within the hour
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        self._reverify_and_settle()
        self._reverify_and_settle()
        # Each pass took the member's oldest row; the second, the other one.
        self.assertEqual(sorted(p for m, p in hashes if m == "backend2"), ["/a.txt", "/b.txt"])
        self._reverify_and_settle()
        self.assertEqual(len(hashes), 4)  # both rows checked again: nothing old is left

    def test_reverify_skips_a_busy_member_and_drops_vanished_files(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        hashes = self._hashes()
        with patch.object(self.fs._checksum_queues, "idle", return_value=False):
            self._reverify_and_settle()
        self.assertEqual(hashes, [])
        (self.backend2_dir / "dup.txt").unlink()
        self._reverify_and_settle()
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2"))
        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)
        self.assertIsNotNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend1"))

    def test_reverify_that_cannot_settle_skips_the_row_unchanged(self):
        for name in ("dup.txt", "next.txt"):
            (self.backend1_dir / name).write_text("same")
            (self.backend2_dir / name).write_text("same")
        self._list_and_settle()
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        state = self.fs.state_manager
        member = self.backends["backend2"]
        first = state.oldest_member_checksum("backend2", time.time())
        hashes = []
        real = member.get_fast_checksum

        def no_digest(path, *args, **kwargs):
            hashes.append(path)
            raise ChecksumUnavailable(errno.EIO, "no remote hash")
        with patch.object(member, "get_fast_checksum", side_effect=no_digest):
            self._reverify_and_settle()
        # Not marked checked: no digest verifies nothing.
        self.assertEqual(state.get_member_checksum(first[0], "backend2"), first[1])
        self.assertEqual(state.oldest_member_checksum("backend2", time.time())[2], first[2])
        # But skipped: the next pass takes the other name.
        with patch.object(member, "get_fast_checksum", side_effect=real) as hashed:
            self._reverify_and_settle()
        self.assertEqual(hashed.call_args.args[0], [p for p in ("/dup.txt", "/next.txt")
                                                   if p != first[0]][0])
        self.assertEqual(hashes, [first[0]])

    def test_reverify_of_a_file_changing_while_hashed_skips_it(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        member = self.backends["backend2"]
        real = member.get_fast_checksum
        target = self.backend2_dir / "dup.txt"

        def grow(path, *args, **kwargs):
            result = real(path, *args, **kwargs)
            with open(target, "a") as fh:
                fh.write("more")
            return result
        with patch.object(member, "get_fast_checksum", side_effect=grow):
            self._reverify_and_settle()
        row = self.fs.state_manager.get_member_checksum("/dup.txt", "backend2")
        self.assertEqual(row.checksum, fast_checksum_bytes(b"same"))
        hashes = self._hashes()
        self._reverify_and_settle()
        self.assertNotIn(("backend2", "/dup.txt"), hashes)

    def test_reverify_of_a_row_from_another_basis_drops_it_unhashed(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        time.sleep(0.02)
        (self.backend2_dir / "dup.txt").write_text("other")
        hashes = self._hashes()
        self._reverify_and_settle()
        self.assertNotIn(("backend2", "/dup.txt"), hashes)
        self.assertIsNone(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2"))
        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)

    def test_row_a_failed_delete_left_is_never_loaded(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        state = self.fs.state_manager
        with patch.object(state, "delete_member_checksums", side_effect=sqlite3.OperationalError("locked")):
            self.fs._on_remote_change('/dup.txt')
        self.assertIsNotNone(state.get_member_checksum("/dup.txt", "backend2"))
        hashes = self._hashes()
        self._list_and_settle()
        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])

    def test_failed_persist_keeps_the_record_and_refuses_the_old_row(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        state = self.fs.state_manager
        with patch.object(state, "put_member_checksum", side_effect=sqlite3.ProgrammingError("closed")):
            self._upload("/dup.txt", b"diff")
        self.assertEqual(self.fs._checksum_records[("/dup.txt", "backend2")].checksum,
                         fast_checksum_bytes(b"diff"))
        with self.fs._checksum_lock:
            self.assertTrue(self.fs._persisted_row_refused(("/dup.txt", "backend2")))
            self.assertFalse(self.fs._persisted_row_refused(("/dup.txt", "backend1")))
        # A later successful write lifts it.
        self._upload("/dup.txt", b"diff")
        with self.fs._checksum_lock:
            self.assertFalse(self.fs._persisted_row_refused(("/dup.txt", "backend2")))

    def test_refused_rows_are_deleted_once_the_index_is_back(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        (self.backend1_dir / "other.txt").write_text("same")
        (self.backend2_dir / "other.txt").write_text("same")
        self._list_and_settle()
        state = self.fs.state_manager
        with patch.object(state, "delete_member_checksums", side_effect=sqlite3.OperationalError("locked")):
            self.fs._on_remote_change('/dup.txt')
        self.assertIsNotNone(state.get_member_checksum("/dup.txt", "backend2"))
        # The next successful write retries the delete, so the next mount
        # does not load the row either.
        self._upload("/other.txt", b"same")
        self.assertIsNone(state.get_member_checksum("/dup.txt", "backend2"))
        self.assertEqual(self.fs._persisted_refused, set())

    def test_reverify_of_a_row_replaced_since_it_was_read_does_nothing(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        member = self.backends["backend2"]
        stale = self.fs.state_manager.get_member_checksum("/dup.txt", "backend2")
        self._upload("/dup.txt", b"diff")
        hashes = self._hashes()
        self.fs._schedule_reverify(member, "/dup.txt", stale)
        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_tasks)
        self.assertEqual(hashes, [])
        self.assertEqual(self.fs.state_manager.get_member_checksum("/dup.txt", "backend2").checksum,
                         fast_checksum_bytes(b"diff"))

    def test_verify_results_keep_pending_directories(self):
        self.fs.VERIFY_RESULTS_KEPT = 2
        for d in ("a", "b", "c"):
            (self.backend1_dir / d).mkdir()
            (self.backend2_dir / d).mkdir()
            (self.backend1_dir / d / "dup.txt").write_text("same")
            (self.backend2_dir / d / "dup.txt").write_text("same")
        member = self.backends["backend1"]
        started, release = threading.Event(), threading.Event()
        real = member.get_fast_checksum

        def hold_a(path, *args, **kwargs):
            if path == "/a/dup.txt":
                started.set()
                release.wait(5)
            return real(path, *args, **kwargs)
        with patch.object(member, "get_fast_checksum", side_effect=hold_a):
            self.fs.setxattr('/a', StorageFS.VERIFY_XATTR, b"1", 0)
            self.assertTrue(started.wait(5))
            self.fs.setxattr('/b', StorageFS.VERIFY_XATTR, b"1", 0)
            self.fs.setxattr('/c', StorageFS.VERIFY_XATTR, b"1", 0)
            # /a is still pending: /b, settled or not, would go first.
            self.assertEqual(json.loads(self.fs.getxattr('/a', StorageFS.VERIFY_XATTR))["known"], 1)
            release.set()
            self.assertTrue(self._wait_for(lambda: not self.fs._checksum_tasks))
        self.assertEqual(json.loads(self.fs.getxattr('/a', StorageFS.VERIFY_XATTR)),
                         {"known": 1, "pending": 0, "verified": 1, "unverified": 0})

    def test_refused_retry_runs_before_a_write_under_it(self):
        (self.backend1_dir / "d").mkdir()
        (self.backend2_dir / "d").mkdir()
        (self.backend1_dir / "d" / "dup.txt").write_text("same")
        (self.backend2_dir / "d" / "dup.txt").write_text("same")
        self._list_and_settle('/d')
        state = self.fs.state_manager
        with patch.object(state, "delete_member_checksums", side_effect=sqlite3.OperationalError("locked")):
            self.fs._forget_checksums({"/d"}, subtree=True)
        self._upload("/d/dup.txt", b"same")
        self.assertIsNotNone(state.get_member_checksum("/d/dup.txt", "backend2"))
        self.assertEqual(self.fs._persisted_refused, set())

    def test_write_under_a_refusal_the_retry_cannot_lift_is_skipped(self):
        (self.backend1_dir / "d").mkdir()
        (self.backend2_dir / "d").mkdir()
        (self.backend1_dir / "d" / "dup.txt").write_text("same")
        (self.backend2_dir / "d" / "dup.txt").write_text("same")
        self._list_and_settle('/d')
        state = self.fs.state_manager
        with patch.object(state, "delete_member_checksums", side_effect=sqlite3.OperationalError("locked")):
            self.fs._forget_checksums({"/d"}, subtree=True)
            with patch.object(state, "put_member_checksum") as put:
                self._upload("/d/dup.txt", b"diff")
            put.assert_not_called()
        # The key itself is refused too: its old row is never loaded.
        self.assertIn(("/d/dup.txt", "backend2", False), self.fs._persisted_refused)
        # Once deletes work again, a successful delete clears the backlog.
        self.fs._forget_checksums({"/elsewhere"})
        self.assertEqual(self.fs._persisted_refused, set())
        self.assertIsNone(state.get_member_checksum("/d/dup.txt", "backend2"))

    def test_settled_verify_results_are_dropped_first(self):
        self.fs.VERIFY_RESULTS_KEPT = 2
        for d in ("a", "b", "c"):
            (self.backend1_dir / d).mkdir()
            (self.backend2_dir / d).mkdir()
            (self.backend1_dir / d / "dup.txt").write_text("same")
            (self.backend2_dir / d / "dup.txt").write_text("same")
        for d in ("/a", "/b", "/c"):
            self.fs.setxattr(d, StorageFS.VERIFY_XATTR, b"1", 0)
            self.assertTrue(self._wait_for(lambda: not self.fs._checksum_tasks))
        known = {d: json.loads(self.fs.getxattr(d, StorageFS.VERIFY_XATTR))["known"]
                 for d in ("/a", "/b", "/c")}
        self.assertEqual(known, {"/a": 0, "/b": 1, "/c": 1})

    def test_reverify_thread_runs_from_init_and_stops_at_destroy(self):
        self.fs._checksum_reverify_interval = 0.05
        ticks = threading.Event()
        with patch.object(self.fs, "_reverify_tick", side_effect=lambda: ticks.set()):
            self.fs.init('/')
            self.assertTrue(ticks.wait(5))
            thread = self.fs._reverify_thread
            self.fs.destroy('/')
        self.assertFalse(thread.is_alive())

    def test_verify_of_a_file_is_refused(self):
        (self.backend1_dir / "f.txt").write_text("x")
        with self.assertRaises(FuseOSError) as ctx:
            self.fs.setxattr('/f.txt', StorageFS.VERIFY_XATTR, b"1", 0)
        self.assertEqual(ctx.exception.errno, errno.ENOTDIR)

    def test_reverify_superseded_by_an_upload_records_nothing(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        self._list_and_settle()
        self._age_rows(2 * StorageFS.CHECKSUM_REVERIFY_MIN_AGE)
        member = self.backends["backend2"]
        started, release = threading.Event(), threading.Event()

        def slow(path, *args, **kwargs):
            started.set()
            release.wait(5)
            return "0" * 32

        with patch.object(member, "get_fast_checksum", side_effect=slow):
            self.fs._reverify_tick()
            self.assertTrue(started.wait(5))
            self._upload("/dup.txt", b"newer")
            release.set()
            self.assertTrue(self._wait_for(lambda: not self.fs._checksum_tasks))
        row = self.fs.state_manager.get_member_checksum("/dup.txt", "backend2")
        self.assertEqual(row.checksum, fast_checksum_bytes(b"newer"))

    def test_forced_verify_rehashes_and_counts(self):
        zero = {"known": 0, "pending": 0, "verified": 0, "unverified": 0}
        self.assertEqual(json.loads(self.fs.getxattr('/', StorageFS.VERIFY_XATTR)), zero)
        (self.backend1_dir / "ok.txt").write_text("same")
        (self.backend2_dir / "ok.txt").write_text("same")
        (self.backend1_dir / "nohash.txt").write_text("same")
        (self.backend2_dir / "nohash.txt").write_text("same")
        (self.backend1_dir / "split.txt").write_text("one")
        (self.backend2_dir / "split.txt").write_text("three")
        (self.backend1_dir / "only1.txt").write_text("x")
        member = self.backends["backend2"]
        real = member.get_fast_checksum

        def no_hash_for_one(path, *args, **kwargs):
            if path == "/nohash.txt":
                raise ChecksumUnavailable(errno.EIO, "no remote hash")
            return real(path, *args, **kwargs)
        with patch.object(member, "get_fast_checksum", side_effect=no_hash_for_one):
            self._list_and_settle()
            hashes = self._hashes()
            # The listing expires at once here (ttl 0): verify lists itself.
            self.fs.setxattr('/', StorageFS.VERIFY_XATTR, b"1", 0)
            self.assertTrue(self._wait_for(lambda: not self.fs._checksum_tasks))
        # Both names on both members hashed again; the size split was not.
        self.assertEqual(sorted(hashes), [
            ("backend1", "/nohash.txt"), ("backend1", "/ok.txt"),
            ("backend2", "/nohash.txt"), ("backend2", "/ok.txt"),
        ])
        self.assertEqual(json.loads(self.fs.getxattr('/', StorageFS.VERIFY_XATTR)),
                         {"known": 1, "pending": 0, "verified": 1, "unverified": 1})
        self.assertNotIn(StorageFS.VERIFY_XATTR, self.fs.listxattr('/'))

    def test_readdir_rehashes_member_rewritten_with_same_size_and_mtime(self):
        # A tagger that preserves mtime: only ctime shows the change, and a
        # local member's listing carries it.
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()
        self._list_and_settle()
        hashes.clear()

        target = self.backend2_dir / "dup.txt"
        before = target.stat()
        time.sleep(0.02)
        target.write_text("diff")
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
        self.assertNotEqual(target.stat().st_ctime, before.st_ctime)
        self._list_and_settle()

        self.assertEqual(hashes, [("backend2", "/dup.txt")])
        self.assertIn("dup.txt.backend2", self._list_and_settle())

    def test_hashing_writes_nothing_the_watcher_would_see(self):
        # Watched members report xattr writes as ATTRIB, and the watcher's
        # invalidation drops the checksum records. A hash that wrote to the
        # member would undo itself, and every listing would hash again.
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()
        for name, backend in self.backends.items():
            for method in ("set_xattr", "write_file", "copy_from_local", "truncate_file"):
                if hasattr(backend, method):
                    patcher = patch.object(
                        backend, method,
                        side_effect=lambda path, *a, **kw: self.fs._on_remote_change(path),
                    )
                    patcher.start()
                    self.addCleanup(patcher.stop)

        self._list_and_settle()
        self._list_and_settle()

        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])

    def test_member_whose_size_changed_splits_without_a_hash(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()
        self._list_and_settle()
        hashes.clear()

        (self.backend2_dir / "dup.txt").write_text("different")
        # The listing that sees the new size splits the name itself.
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self.assertIn("dup.txt.backend2", self._list_and_settle())
        self.assertEqual(hashes, [])

    def test_readdir_rehashes_member_whose_mtime_changed(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()
        self._list_and_settle()
        hashes.clear()

        # Same size, different bytes: only the mtime shows the change.
        target = self.backend2_dir / "dup.txt"
        before = target.stat().st_mtime
        target.write_text("diff")
        os.utime(target, (before + 10, before + 10))
        self._list_and_settle()

        self.assertEqual(hashes, [("backend2", "/dup.txt")])
        entries = self._list_and_settle()
        self.assertIn("dup.txt.backend1", entries)
        self.assertIn("dup.txt.backend2", entries)

    def test_watcher_invalidation_of_uncached_file_rehashes_it(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        hashes = self._hashes()
        self._list_and_settle()
        hashes.clear()

        self.assertFalse((self.cache_dir / "dup.txt").exists())
        self.fs._on_remote_change('/dup.txt')
        self.assertNotIn(("/dup.txt", "backend1"), self.fs._checksum_records)
        self._list_and_settle()

        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])

    def test_invalidation_while_hashing_drops_the_result(self):
        (self.backend1_dir / "dup.txt").write_text("same")
        (self.backend2_dir / "dup.txt").write_text("same")
        started, release = threading.Event(), threading.Event()
        member = self.backends["backend2"]
        real = member.get_fast_checksum

        def slow(path, **kwargs):
            started.set()
            release.wait(5)
            return real(path, **kwargs)

        self.fs.namespace.readdir_snapshot_ttl = 0

        self.fs.namespace.listing_max_stale = 0  # relist at once, not in the background
        with patch.object(member, "get_fast_checksum", side_effect=slow):
            list(self.fs.readdir('/', None))
            self.assertTrue(started.wait(5))
            running = self.fs._checksum_tasks[("/dup.txt", "backend2")]
            self.fs._invalidate_file_cache('/dup.txt')
            # Callbacks run in the order added, so this one runs after the
            # fs's own has decided whether to record.
            callbacks_done = threading.Event()
            running.add_done_callback(lambda _: callbacks_done.set())
            release.set()
            self.assertTrue(callbacks_done.wait(5))
            self.assertIsNotNone(running.result())

        self.assertNotIn(("/dup.txt", "backend2"), self.fs._checksum_records)

    def test_rename_onto_an_existing_file_replaces_it(self):
        """ditz rename-over-existing-file: the save path of most editors."""
        for path, data in (("/src.txt", b"new contents"), ("/dst.txt", b"old")):
            fh = self.fs.create(path, 0o644)
            self.fs.write(path, data, 0, fh)
            self.fs.release(path, fh)
        state = self.fs.state_manager
        self.assertTrue(self._wait_for(lambda: all(
            state.get_file_metadata(p).sync_status == SyncStatus.CLEAN
            for p in ("/src.txt", "/dst.txt")), timeout=30.0))
        holders = state.get_location_backends("/src.txt")
        self.assertTrue(holders)
        self.fs.rename("/src.txt", "/dst.txt")
        self.assertIsNone(state.get_file_metadata("/src.txt"))
        row = state.get_file_metadata("/dst.txt")
        self.assertEqual(len(b"new contents"), row.size)
        self.assertEqual(holders, state.get_location_backends("/dst.txt"))
        fh = self.fs.open("/dst.txt", os.O_RDONLY)
        self.assertEqual(b"new contents", self.fs.read("/dst.txt", 100, 0, fh))
        self.fs.release("/dst.txt", fh)
        members = {"backend1": self.backend1_dir, "backend2": self.backend2_dir}
        for name in holders:
            self.assertEqual(b"new contents", (members[name] / "dst.txt").read_bytes())
        for root in members.values():
            self.assertFalse((root / "src.txt").exists())

    def test_rename_onto_a_directory_whose_files_were_evicted_is_refused(self):
        """The cache directory is empty, but the index still has its files."""
        self.fs.sync_manager.stop()
        self.fs.mkdir("/src", 0o755)
        self.fs.mkdir("/dst", 0o755)
        (self.backend1_dir / "dst").mkdir(exist_ok=True)
        (self.backend1_dir / "dst" / "kept.txt").write_bytes(b"member copy")
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/dst/kept.txt", size=11, checksum="c", last_access=1.0,
            last_modified=1.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False,
            encryption_key_id=None,
        ))
        self.assertFalse((self.cache_dir / "dst" / "kept.txt").exists())
        with self.assertRaises(FuseOSError) as raised:
            self.fs.rename("/src", "/dst")
        self.assertEqual(errno.ENOTEMPTY, raised.exception.errno)
        self.assertTrue((self.cache_dir / "src").is_dir())
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata("/dst/kept.txt"))
        self.assertTrue((self.backend1_dir / "dst" / "kept.txt").exists())

    def test_a_file_onto_a_directory_with_evicted_files_is_eisdir(self):
        """As rename(2): the source is a file, so the target's contents do not matter."""
        self.fs.sync_manager.stop()
        fh = self.fs.create("/f.txt", 0o644)
        self.fs.release("/f.txt", fh)
        self.fs.mkdir("/dst", 0o755)
        self.fs.state_manager.set_file_metadata(FileMetadata(
            virtual_path="/dst/kept.txt", size=11, checksum="c", last_access=1.0,
            last_modified=1.0, sync_status=SyncStatus.CLEAN, replica_count=1,
            recomputable=False, recompute_cmd=None, encrypted=False,
            encryption_key_id=None,
        ))
        with self.assertRaises(FuseOSError) as raised:
            self.fs.rename("/f.txt", "/dst")
        self.assertEqual(errno.EISDIR, raised.exception.errno)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.rename("/missing", "/dst")
        self.assertEqual(errno.ENOENT, raised.exception.errno)
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata("/dst/kept.txt"))

    def test_rename_and_unlink_forget_recorded_checksums(self):
        (self.backend1_dir / "sub").mkdir()
        (self.backend2_dir / "sub").mkdir()
        for member_dir in (self.backend1_dir, self.backend2_dir):
            (member_dir / "sub" / "dup.txt").write_text("same")
            (member_dir / "gone.txt").write_text("same")
        (self.cache_dir / "sub").mkdir()
        self._list_and_settle('/sub')
        self._list_and_settle('/')
        self.assertIn(("/sub/dup.txt", "backend1"), self.fs._checksum_records)
        self.assertIn(("/gone.txt", "backend1"), self.fs._checksum_records)

        self.fs.rename('/sub', '/moved')
        (self.cache_dir / "gone.txt").write_text("same")
        self.fs.unlink('/gone.txt')

        self.assertEqual(
            {k for k in self.fs._checksum_records if k[0] in ("/sub/dup.txt", "/gone.txt")},
            set(),
        )

    def test_readdir_rehashes_symlinks_every_listing(self):
        # A symlink's listed attributes are the link's, which do not change
        # when its target does, so they cannot vouch for a recorded checksum.
        for member_dir in (self.backend1_dir, self.backend2_dir):
            (member_dir / "target.txt").write_text("same")
            (member_dir / "link.txt").symlink_to("target.txt")
        hashes = self._hashes()

        readlinks = []
        for name, backend in self.backends.items():
            patcher = patch.object(
                backend, "readlink",
                side_effect=lambda path, _real=backend.readlink, _name=name:
                    readlinks.append((_name, path)) or _real(path))
            patcher.start()
            self.addCleanup(patcher.stop)

        self._list_and_settle()
        self._list_and_settle()

        # Links compare by target string: read again every listing, never
        # hashed as content.
        self.assertEqual(sum(1 for h in hashes if h[1] == "/link.txt"), 0)
        self.assertEqual(sum(1 for r in readlinks if r[1] == "/link.txt"), 4)
        self.assertEqual(sum(1 for h in hashes if h[1] == "/target.txt"), 2)

    def test_conflict_view_survives_skipped_rehash_and_clears_on_change(self):
        (self.backend1_dir / "dup.txt").write_text("one")
        (self.backend2_dir / "dup.txt").write_text("two!")
        hashes = self._hashes()

        self._list_and_settle()
        for _ in range(2):
            entries = self._list_and_settle()
            self.assertIn("dup.txt.backend1", entries)
            self.assertIn("dup.txt.backend2", entries)
            self.assertNotIn("dup.txt", entries)
        # Different sizes: split from the listing, never hashed.
        self.assertEqual(hashes, [])

        (self.backend2_dir / "dup.txt").write_text("one")
        self._list_and_settle()
        entries = self._list_and_settle()
        self.assertIn("dup.txt", entries)
        self.assertNotIn("dup.txt.backend2", entries)
        # Now the same size: both copies hashed once, and they match.
        self.assertEqual(sorted(hashes), [("backend1", "/dup.txt"), ("backend2", "/dup.txt")])

    def test_dir_cache_scoped_per_instance(self):
        # Populate cache in first instance
        (self.backend1_dir / "onlyfirst.txt").write_text("one")
        list(self.fs.readdir('/', None))

        # New instance with same cache path but different DB should not share dir_cache
        other_db = self.temp_dir / "other.db"
        other_fs = StorageFS(
            cache_root=self.cache_dir,
            state_db=other_db,
            backends=self.backends,
            cache_size=10 * 1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
        )
        self.assertEqual({}, other_fs._dir_cache)
        other_fs.state_manager.close()

    def test_mkdir_propagates_to_backends(self):
        self.fs.mkdir('/newdir', 0o755)

        self.assertTrue((self.cache_dir / 'newdir').is_dir())
        self.assertTrue(self._wait_for(lambda: self.backends['backend1'].isdir('/newdir')))
        self.assertTrue(self._wait_for(lambda: self.backends['backend2'].isdir('/newdir')))

    def test_rmdir_propagates_to_backends(self):
        path = '/todelete'
        self.fs.mkdir(path, 0o755)
        self.assertTrue((self.cache_dir / 'todelete').is_dir())

        self.fs.rmdir(path)

        self.assertFalse((self.cache_dir / 'todelete').exists())
        self.assertTrue(self._wait_for(lambda: not self.backends['backend1'].isdir(path)))
        self.assertTrue(self._wait_for(lambda: not self.backends['backend2'].isdir(path)))

    def test_rename_directory_syncs_backends_and_state(self):
        self.fs.mkdir('/dir', 0o755)
        vfd = self.fs.create('/dir/file.txt', 0o644)
        data = b'data'
        self.fs.write('/dir/file.txt', data, 0, vfd)
        self.fs.release('/dir/file.txt', vfd)

        self.assertTrue(self.fs.sync_manager.sync_now('/dir/file.txt', timeout=5.0))

        self.fs.rename('/dir', '/renamed')

        self.assertTrue((self.cache_dir / 'renamed').is_dir())
        self.assertFalse((self.cache_dir / 'dir').exists())

        self.assertTrue(self._wait_for(lambda: not self.backend1_dir.joinpath('dir').exists()))
        self.assertTrue(self._wait_for(lambda: self.backend1_dir.joinpath('renamed').is_dir()))
        self.assertTrue(self._wait_for(lambda: self.backend1_dir.joinpath('renamed', 'file.txt').exists()))
        self.assertTrue(self._wait_for(lambda: not self.backend2_dir.joinpath('dir').exists()))
        self.assertTrue(self._wait_for(lambda: self.backend2_dir.joinpath('renamed').is_dir()))

        old_meta = self.fs.state_manager.get_file_metadata('/dir/file.txt')
        new_meta = self.fs.state_manager.get_file_metadata('/renamed/file.txt')
        self.assertIsNone(old_meta)
        self.assertIsNotNone(new_meta)

        entries = set(self.fs.readdir('/', None))
        self.assertIn('renamed', entries)
        self.assertNotIn('dir', entries)

    def test_rename_file_targets_only_backends_with_existing_location(self):
        vfd = self.fs.create('/staged.tmp', 0o644)
        data = b'staged-data'
        self.fs.write('/staged.tmp', data, 0, vfd)
        self.fs.release('/staged.tmp', vfd)

        self.assertTrue(self.fs.sync_manager.sync_now('/staged.tmp', timeout=5.0))

        remote_locations = [
            loc.backend_name
            for loc in self.fs.state_manager.get_file_locations('/staged.tmp')
            if not loc.is_cached
        ]
        self.assertEqual(1, len(remote_locations))
        remote_backend = remote_locations[0]
        untouched_backend = 'backend2' if remote_backend == 'backend1' else 'backend1'

        # /final.txt is not the namespace's, so the member move refuses to
        # replace (rename_noreplace); a member without the file gets neither.
        original_remote_rename = self.backends[remote_backend].rename_noreplace
        refuse = AssertionError("rename should not fan out to backends without the file")

        with patch.object(
            self.backends[remote_backend],
            'rename_noreplace',
            wraps=original_remote_rename,
        ) as rename_remote, patch.object(
            self.backends[untouched_backend], 'rename', side_effect=refuse,
        ), patch.object(
            self.backends[untouched_backend], 'rename_noreplace', side_effect=refuse,
        ):
            self.fs.rename('/staged.tmp', '/final.txt')

        rename_remote.assert_called_once_with('/staged.tmp', '/final.txt')
        self.assertTrue(self.backends[remote_backend].exists('/final.txt'))
        self.assertFalse(self.backends[remote_backend].exists('/staged.tmp'))

        new_locations = [
            loc.backend_name
            for loc in self.fs.state_manager.get_file_locations('/final.txt')
            if not loc.is_cached
        ]
        self.assertEqual([remote_backend], new_locations)

    def test_mkdir_retry_targets_failed_backend(self):
        path = '/needretry'
        original = self.backends['backend2'].mkdir

        def failing_mkdir(_path):
            raise RuntimeError("backend2 offline")

        self.backends['backend2'].mkdir = failing_mkdir
        try:
            with patch.object(self.fs.sync_manager, 'queue_dir_sync') as mock_queue:
                self.fs.mkdir(path, 0o755)
            mock_queue.assert_called_with(
                path,
                DirOperation.MKDIR,
                mode=0o755,
                backend_hint='backend2',
                priority=80,
                force=True,
            )
        finally:
            self.backends['backend2'].mkdir = original

    def test_rmdir_retry_targets_failed_backend(self):
        path = '/deleteme'
        self.fs.mkdir(path, 0o755)
        original = self.backends['backend1'].rmdir

        def failing_rmdir(_path):
            raise RuntimeError("backend1 busy")

        self.backends['backend1'].rmdir = failing_rmdir
        try:
            with patch.object(self.fs.sync_manager, 'queue_dir_sync') as mock_queue:
                self.fs.rmdir(path)
            mock_queue.assert_called_with(
                path,
                DirOperation.RMDIR,
                backend_hint='backend1',
                priority=80,
                force=True,
            )
        finally:
            self.backends['backend1'].rmdir = original

    def _write_synced(self, path, data):
        fh = self.fs.create(path, 0o644)
        self.fs.write(path, data, 0, fh)
        self.fs.release(path, fh)
        self.assertTrue(self.fs.sync_manager.sync_now(path, timeout=5.0))

    def _repairs(self):
        return sorted((m, r.old_path, r.new_path)
                      for r in MemberRepairs(self.cache_dir).list() for m in r.members)

    def test_a_namespace_directory_is_no_evidence_for_every_member(self):
        """/b is the namespace's empty directory, made on backend1 only;
        backend2 holds an empty /b made independently. Renaming /a onto /b
        replaces /b in the cache, but neither member's /b, since nothing
        member-specific says either is the one the user meant
        (CTO-183-DIR-PROVENANCE): both keep /a, and backend2's /b keeps its
        identity and metadata."""
        self.fs.sync_manager.stop()       # keep the queued mkdir retry from running
        self.fs.mkdir("/a", 0o755)
        with patch.object(self.backends["backend2"], "mkdir",
                          side_effect=OSError("backend2 offline")):
            self.fs.mkdir("/b", 0o755)
        self.assertFalse((self.backend2_dir / "b").exists())
        (self.backend2_dir / "b").mkdir(mode=0o701)
        os.utime(self.backend2_dir / "b", ns=(1_000_000_000, 1_000_000_000))
        before = os.stat(self.backend2_dir / "b")
        self.fs.rename("/a", "/b")
        after = os.stat(self.backend2_dir / "b")
        self.assertEqual((before.st_ino, before.st_mode, before.st_mtime_ns),
                         (after.st_ino, after.st_mode, after.st_mtime_ns))
        for member_dir in (self.backend1_dir, self.backend2_dir):
            self.assertTrue((member_dir / "a").is_dir(), member_dir)
            self.assertTrue((member_dir / "b").is_dir(), member_dir)
        self.assertTrue(self.fs.cache_manager.get_cache_path("/b").is_dir())
        self.assertFalse(self.fs.cache_manager.get_cache_path("/a").exists())
        self.assertEqual([("backend1", "/a", "/b"), ("backend2", "/a", "/b")], self._repairs())

    def test_a_recorded_copy_is_replaced_and_an_unrecorded_name_is_kept(self):
        """Per member: /y.txt's copy is recorded on backend1 only. Renaming
        /x.txt over it replaces backend1's /y.txt (the request, on the
        evidence the mount has), while backend2, which holds an unrelated
        /y.txt the mount never recorded, keeps both of its objects."""
        self._write_synced("/x.txt", b"moved bytes")
        self._write_synced("/y.txt", b"namespace y")
        # /x.txt on both members, recorded on both; /y.txt recorded on
        # backend1 only, with an unrelated object on backend2.
        for name, root in (("backend1", self.backend1_dir), ("backend2", self.backend2_dir)):
            (root / "x.txt").write_bytes(b"moved bytes")
            (root / "y.txt").write_bytes(b"namespace y")
            for path in ("/x.txt", "/y.txt"):
                self.fs.state_manager.add_file_location(FileLocation(
                    virtual_path=path, backend_name=name, checksum="test",
                    last_synced=time.time(), is_cached=False))
        if (self.backend2_dir / "y.txt").exists():
            (self.backend2_dir / "y.txt").unlink()
        self.fs.state_manager.remove_file_location("/y.txt", "backend2")
        (self.backend2_dir / "y.txt").write_bytes(b"unrelated writer")
        self.assertEqual({"backend1", "backend2"},
                         set(self.fs.state_manager.get_location_backends("/x.txt")))
        self.assertEqual({"backend1"}, set(self.fs.state_manager.get_location_backends("/y.txt")))
        self.fs.rename("/x.txt", "/y.txt")
        self.assertEqual(b"moved bytes", (self.backend1_dir / "y.txt").read_bytes())
        self.assertFalse((self.backend1_dir / "x.txt").exists())
        self.assertEqual(b"unrelated writer", (self.backend2_dir / "y.txt").read_bytes())
        self.assertEqual(b"moved bytes", (self.backend2_dir / "x.txt").read_bytes())
        self.assertEqual([("backend2", "/x.txt", "/y.txt")], self._repairs())

    def test_a_member_with_no_source_is_recorded_not_reported_moved(self):
        """A member with /x.txt's copy recorded no longer has it: nothing
        moved there, so the intent settles to a repair, never to success."""
        self._write_synced("/x.txt", b"bytes")
        located = sorted(self.fs.state_manager.get_location_backends("/x.txt"))
        gone = located[0]
        (self.temp_dir / gone / "x.txt").unlink()
        self.fs.rename("/x.txt", "/z.txt")
        records = [r for r in MemberRepairs(self.cache_dir).list() if gone in r.members]
        self.assertEqual(1, len(records))
        self.assertIn("no source", records[0].reason)

    def test_rename_failed_on_a_member_is_recorded_for_repair(self):
        """The member that missed the rename gets a repair record, not a
        queued replay; the member that took it gets neither."""
        self.fs.mkdir('/orig', 0o755)
        target = '/renamed'
        original = self.backends['backend2'].rename_noreplace

        def failing_rename(old, new):
            raise RuntimeError("backend2 down")

        self.backends['backend2'].rename_noreplace = failing_rename
        try:
            with patch.object(self.fs.sync_manager, 'queue_dir_sync') as mock_queue:
                self.fs.rename('/orig', target)
            mock_queue.assert_not_called()
        finally:
            self.backends['backend2'].rename_noreplace = original
        self.assertEqual(
            [(('backend2',), '/orig', target, 'open')],
            [(r.members, r.old_path, r.new_path, r.state)
             for r in self.fs.cache_manager.member_repairs.list()],
        )

    def test_mkdir_retry_eventually_replicates(self):
        path = '/asyncdir'
        backend2 = self.backends['backend2']
        call_count = {'n': 0}
        original = backend2.mkdir
        retry_entered = threading.Event()
        release_retry = threading.Event()

        def flaky_mkdir(target):
            call_count['n'] += 1
            if call_count['n'] == 1:
                raise RuntimeError("transient failure")
            retry_entered.set()
            if not release_retry.wait(10):
                raise AssertionError("test did not release the directory retry")
            return original(target)

        backend2.mkdir = flaky_mkdir
        try:
            self.fs.mkdir(path, 0o755)
            self.assertTrue(retry_entered.wait(5), "failed member was not retried")
            # Inspect the failed first attempt while the actual retry is gated.
            self.assertFalse(backend2.isdir(path))
            release_retry.set()

            def replicated():
                return backend2.isdir(path)

            self.assertTrue(self._wait_for(replicated, timeout=5.0))
            self.assertEqual(2, call_count['n'])
        finally:
            release_retry.set()
            backend2.mkdir = original



if __name__ == '__main__':
    unittest.main()

import errno
import json
import math
import os
import re
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fuse import FuseOSError

from storage.backends.base import (
    current_capacity_cancel_probe, current_interactive_cancel_probe, is_interactive_request,
)
from storage.backends.local import LocalBackend
from storage.backends.ssh_pool import BulkCapacityCancelled, BulkCapacityTimeout
from storage.cache_metadata import (
    MEMBER_ATTRS_XATTR, PREFIX_XATTR, regular_file_stat, streaming_prefix_marker, streaming_prefix_source,
)
from storage.control import CONTROL_SOCKET_NAME, STAGE_PREFIX, ControlError, request_control_payload
from storage.fs import StorageFS
from storage.models import SyncStatus
from storage.mount_profiles import parse_keep_after_close
from storage.streaming import (
    ACTIVE_DOWNLOAD_BURST, LOCAL_PUBLICATION, PrefetchSession, StreamingOpen, StreamSource, _DownloadPool,
    _PublicationYielded,
    validate_download_limits,
)


class SlowRangeLocalBackend(LocalBackend):
    """Local backend test double with controllable read/copy latency and failures."""

    def __init__(self, name, root_path, range_delay=0.0, copy_delay=0.0,
                 fail_after_offset=None, max_read_bytes=None):
        super().__init__(name, root_path)
        self.range_delay = range_delay
        self.copy_delay = copy_delay
        self.fail_after_offset = fail_after_offset
        self.max_read_bytes = max_read_bytes
        # When set, a background worker's range read signals worker_in_read
        # and blocks until worker_gate is set; foreground reads pass through.
        self.worker_gate = None
        self.worker_in_read = threading.Event()

    def read_file(self, virtual_path: str, offset: int, size: int) -> bytes:
        if self.fail_after_offset is not None and offset >= self.fail_after_offset:
            raise OSError(errno.EIO, "simulated backend range read failure")
        gate = self.worker_gate
        if gate is not None and threading.current_thread().name.startswith("storage-prefetch-"):
            self.worker_in_read.set()
            gate.wait(timeout=10.0)
        if self.range_delay:
            time.sleep(self.range_delay)
        data = super().read_file(virtual_path, offset, size)
        if self.max_read_bytes is not None and len(data) > self.max_read_bytes:
            return data[:self.max_read_bytes]
        return data

    def copy_to_local(self, virtual_path: str, local_path: Path):
        if self.copy_delay:
            time.sleep(self.copy_delay)
        return super().copy_to_local(virtual_path, local_path)


class TestDownloadPoolCapacity(unittest.TestCase):
    def test_members_sharing_transport_do_not_amplify_worker_demand(self):
        def session(name, scope):
            backend = Mock(name=name)
            backend.name = name
            backend.background_range_capacity.return_value = 1
            backend.io_capacity_scope.return_value = scope
            return PrefetchSession(
                canonical_path=f"/{name}", virtual_path=f"/{name}", backend=backend,
                file_size=1, final_cache_path=Path(name),
                partial_cache_path=Path(f"{name}.partial"), chunk_size=1, io_fd=-1,
            )

        shared = object()
        first = session("root1", shared)
        sibling = session("root2", shared)
        publication = session("publication", shared)
        other_publication = session("other-publication", shared)
        separate = session("other", object())

        pool = _DownloadPool(None, None, None)
        pool.running[first] = False
        pool.ready = {
            sibling: (True, False), separate: (True, False),
            publication: (False, True), other_publication: (False, True),
        }
        # Queued publications share the extra worker allowance even when
        # their root names differ. An independent scope can still take a turn.
        self.assertEqual(list(pool._eligible(reserve=True)), [separate, publication])
        self.assertIs(pool._take(), publication)
        self.assertIs(pool._take(), separate)
        self.assertIsNone(pool._take())

        del pool.running[first]
        self.assertEqual(list(pool._eligible(reserve=True)), [sibling])
        self.assertIs(pool._take(), other_publication)
        self.assertIsNone(pool._take())
        del pool.running[publication]
        self.assertIs(pool._take(), sibling)


class TestFSStreamingIntegration(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.cache_dir = self.temp_dir / "cache"
        self.cache_dir.mkdir()
        self.backend_dir = self.temp_dir / "backend"
        self.backend_dir.mkdir()
        self.db_path = self.temp_dir / "state.db"

        self.backend = SlowRangeLocalBackend(
            "backend",
            str(self.backend_dir),
            range_delay=0.02,
            copy_delay=0.35,
        )

        self.fs = self._make_fs()

    def _make_fs(self, keep_after_close="128K,50%", chunk_size=32 * 1024, *, streaming_reads=True):
        return StorageFS(
            cache_root=self.cache_dir,
            state_db=self.db_path,
            backends={"backend": self.backend},
            cache_size=32 * 1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
            streaming_reads=streaming_reads,
            streaming_chunk_size=chunk_size,
            **({
                "streaming_keep_after_close": parse_keep_after_close(keep_after_close),
                "streaming_read_ahead_window": 4 * chunk_size,
            } if keep_after_close is not None else {}),
        )

    def _remake_fs(self, keep_after_close="128K,50%", chunk_size=32 * 1024):
        self.fs.destroy('/')
        self.fs = self._make_fs(keep_after_close, chunk_size)

    def tearDown(self):
        if self.backend.worker_gate is not None:
            self.backend.worker_gate.set()
        try:
            self.fs.destroy('/')
        except Exception:
            pass
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _wait_for(self, predicate, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return predicate()

    def test_startup_preserves_partials_in_control_recovery_stages(self):
        stale = self.cache_dir / "ordinary" / "fetch.storage.partial"
        stale.parent.mkdir()
        stale.write_bytes(b"stale")
        retained = []
        for digits in (16, 32):
            displaced = self.cache_dir / (STAGE_PREFIX + "a" * digits) / "moved" / "nested"
            displaced.mkdir(parents=True)
            partial = displaced / "file.storage.partial"
            partial.write_bytes(b"recovery data")
            retained.append(partial)

        self._remake_fs()

        self.assertFalse(stale.exists())
        for partial in retained:
            self.assertEqual(partial.read_bytes(), b"recovery data")

    def test_mount_init_continues_when_the_control_thread_cannot_start(self):
        server = self.fs._streaming_manager._control_server
        start_thread = threading.Thread.start

        def reject_control_thread(thread):
            if thread.name == "storage-control-socket":
                raise RuntimeError("cannot start test control thread")
            start_thread(thread)

        with patch.object(threading.Thread, "start", reject_control_thread), \
                patch.object(self.fs.sync_manager, "start") as start_sync, \
                self.assertLogs(server._logger, "WARNING") as logged:
            self.fs.init("/")
        start_sync.assert_called_once_with()
        self.assertIn("cannot start test control thread", "\n".join(logged.output))
        self.assertFalse((self.cache_dir / CONTROL_SOCKET_NAME).exists())
        self.assertIsNone(server._listener)
        self.assertIsNone(server._thread)
        self.assertIsNone(server._cache_fd)
        self.assertIsNone(server.cache_identity)

        server.start()
        status = request_control_payload(self.cache_dir, b'{"command":"status"}', 2)
        self.assertEqual(tuple(status["mount"]["cache"]), server.cache_identity)

    def test_download_workers_grow_for_runnable_files_and_retire_when_idle(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=2)
        manager._download_pool.idle_seconds = 0.05
        self.backend.worker_gate = threading.Event()
        sessions = []
        for index in range(3):
            name = f"ramp-{index}.bin"
            payload = os.urandom(512 * 1024)
            (self.backend_dir / name).write_bytes(payload)
            path = "/" + name
            fd = self.fs.open(path, os.O_RDONLY)
            sessions.append((path, fd, self._session_for(fd)))
            self.assertEqual(self.fs.read(path, 32 * 1024, 0, fd), payload[:32 * 1024])
        self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot() == (2, 2, 1)))

        for path, fd, session in sessions:
            self.fs.release(path, fd)
            self.assertTrue(session.detached)
        self.assertEqual(manager._download_pool.snapshot(), (2, 2, 0))
        self.backend.worker_gate.set()
        for _, _, session in sessions:
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.assertEqual(session.io_fd, -1)
        self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot() == (0, 0, 0)))

    def test_open_preserves_descriptor_and_member_probe_errors_without_copy(self):
        name = "failure.bin"
        path = "/" + name
        payload = os.urandom(128 * 1024)
        (self.backend_dir / name).write_bytes(payload)
        actual_open = os.open

        def cannot_create(path, *args, **kwargs):
            if Path(path).name.startswith(".storage-staging-"):
                raise OSError(errno.EMFILE, "synthetic descriptor budget", path)
            return actual_open(path, *args, **kwargs)

        with patch.object(self.backend, "copy_to_local") as copy:
            with patch("storage.streaming.os.open", side_effect=cannot_create), \
                    self.assertRaises(FuseOSError) as fd_error:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(fd_error.exception.errno, errno.EMFILE)
            with patch.object(self.backend, "stat", side_effect=OSError(errno.EACCES, "denied", path)), \
                    self.assertLogs(self.fs.logger, level="WARNING") as logs, self.assertRaises(FuseOSError) as denied:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            self.assertNotIn(name, "\n".join(logs.output))
            copy.assert_not_called()
        stats = self.fs._streaming_stats_snapshot()
        self.assertEqual(stats["streaming_open_error_descriptors"], 1)
        self.assertEqual(stats["streaming_open_error_source_probe"], 1)
        self._assert_not_cached(name)
        self.assertEqual(self.fs._streaming_manager.list_download_sessions(), [])

        fd = self.fs.open(path, os.O_RDONLY)
        self.assertEqual(self.fs.read(path, 4096, 0, fd), payload[:4096])
        with patch.object(self.backend, "read_file", side_effect=OSError(errno.EACCES, "denied")), \
                self.assertRaises(FuseOSError) as denied:
            self.fs.read(path, 4096, 4096, fd)
        self.assertEqual(denied.exception.errno, errno.EACCES)
        self.fs.release(path, fd)

    def test_member_probe_failure_can_use_an_alternate_member(self):
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "alternate.bin").write_bytes(payload)
        alternate = LocalBackend("alternate", str(self.backend_dir), speed_priority=99)
        self.fs.backends[alternate.name] = alternate
        with patch.object(self.backend, "stat", side_effect=OSError(errno.EACCES, "denied")):
            fd = self.fs.open("/alternate.bin", os.O_RDONLY)
            self.assertIs(self._session_for(fd).backend, alternate)
            self.assertEqual(self.fs.read("/alternate.bin", 4096, 0, fd), payload[:4096])
            self.fs.release("/alternate.bin", fd)

    def test_nonrange_member_goes_whole_file_without_a_stream_probe(self):
        payload = os.urandom(96 * 1024)
        path = "/nonrange.bin"
        (self.backend_dir / "nonrange.bin").write_bytes(payload)
        self.backend.copy_delay = 0
        with patch.object(self.backend, "supports_range_reads", return_value=False), \
                patch.object(self.backend, "stat", wraps=self.backend.stat) as member_stat, \
                patch.object(self.backend, "copy_to_local", wraps=self.backend.copy_to_local) as copy, \
                patch.object(self.backend, "read_file") as range_read:
            fd = self.fs.open(path, os.O_RDONLY)
            try:
                with self.fs._fd_lock:
                    self.assertIsNone(self.fs._fd_map[fd].prefetch_session)
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            finally:
                self.fs.release(path, fd)
            # Only the full fill's before/after stats, with no streaming probe.
            self.assertEqual(member_stat.call_count, 2)
            copy.assert_called_once()
            range_read.assert_not_called()
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_fallback_opens"], 1)

    def test_nonrange_member_with_failing_stat_leaves_copy_unconfirmed(self):
        (self.backend_dir / "nonrange.bin").write_bytes(b"payload")
        self.backend.copy_delay = 0
        with patch.object(self.backend, "supports_range_reads", return_value=False), \
                patch.object(self.backend, "stat", side_effect=OSError(errno.EIO, "stat failed")), \
                patch.object(self.backend, "copy_to_local", wraps=self.backend.copy_to_local) as copy, \
                self.assertRaises(FuseOSError) as failure:
            self.fs.open("/nonrange.bin", os.O_RDONLY)
        copy.assert_called_once()
        self.assertEqual(failure.exception.errno, errno.EAGAIN)
        self._assert_not_cached("nonrange.bin")

    def test_nonrange_member_without_the_file_leaves_a_range_member_to_stream(self):
        payload = os.urandom(96 * 1024)
        other_dir = self.temp_dir / "other"
        other_dir.mkdir()
        (other_dir / "elsewhere.bin").write_bytes(payload)
        other = LocalBackend("other", str(other_dir), speed_priority=99)
        self.fs.backends[other.name] = other
        with patch.object(self.backend, "supports_range_reads", return_value=False):
            fd = self.fs.open("/elsewhere.bin", os.O_RDONLY)
        self.assertIs(self._session_for(fd).backend, other)
        self.assertEqual(self.fs.read("/elsewhere.bin", 4096, 0, fd), payload[:4096])
        self.fs.release("/elsewhere.bin", fd)

    def _recompute_into_cache(self, payload):
        """Patch the recompute engine to write payload into the cache path; returns the patcher."""
        from types import SimpleNamespace

        def recompute(requested_path, cache_path, timeout):
            Path(cache_path).parent.mkdir(parents=True, exist_ok=True)
            Path(cache_path).write_bytes(payload)
            return SimpleNamespace(success=True)

        engine = self.fs.recompute_engine
        stack = ExitStack()
        stack.enter_context(patch.object(engine, "can_recompute", return_value=True))
        self.recompute = stack.enter_context(patch.object(engine, "recompute_file", side_effect=recompute))
        return stack

    def test_unreachable_stream_sources_still_recompute_a_recomputable_file(self):
        payload = os.urandom(32 * 1024)
        (self.backend_dir / "derived.bin").write_bytes(payload)
        with patch.object(self.backend, "is_available", return_value=False), \
                patch.object(self.backend, "supports_reconnect_probe", return_value=False):
            with self.assertRaises(FuseOSError) as unreachable:
                self.fs.open("/derived.bin", os.O_RDONLY)
            self.assertEqual(unreachable.exception.errno, errno.EHOSTUNREACH)
            with self._recompute_into_cache(b"recomputed"):
                fd = self.fs.open("/derived.bin", os.O_RDONLY)
                self.recompute.assert_called_once()
        with self.fs._fd_lock:
            self.assertIsNone(self.fs._fd_map[fd].prefetch_session)
        self.assertEqual(self.fs.read("/derived.bin", 4096, 0, fd), b"recomputed")
        self.fs.release("/derived.bin", fd)

    def test_whole_file_discovery_failure_still_allows_recompute(self):
        path = "/derived-whole.bin"
        with patch.object(self.backend, "is_available", return_value=False), \
                patch.object(self.backend, "supports_reconnect_probe", return_value=True), \
                patch.object(self.backend, "exists_or_raise",
                             side_effect=OSError(errno.EHOSTUNREACH, "retry failed")) as probe:
            with self.assertRaises(OSError) as unreachable:
                self.fs.open(path, os.O_RDWR)
            self.assertEqual(unreachable.exception.errno, errno.EHOSTUNREACH)
            with self._recompute_into_cache(b"recomputed"):
                fd = self.fs.open(path, os.O_RDWR)
                try:
                    self.recompute.assert_called_once()
                    self.assertEqual(self.fs.read(path, 4096, 0, fd), b"recomputed")
                finally:
                    self.fs.release(path, fd)
            self.assertEqual(probe.call_count, 2)

    def test_whole_file_discovery_continues_after_a_backend_probe_exception(self):
        path = "/later-member.bin"
        other_dir = self.temp_dir / "other-whole"
        other_dir.mkdir()
        (other_dir / path.lstrip("/")).write_bytes(b"alternate member")
        other = LocalBackend("other", str(other_dir), speed_priority=99)
        self.fs.backends[other.name] = other

        with patch.object(self.backend, "exists_or_raise",
                          side_effect=RuntimeError("backend probe failed")) as probe:
            fd = self.fs.open(path, os.O_RDWR)
            try:
                self.assertEqual(self.fs.read(path, 4096, 0, fd), b"alternate member")
            finally:
                self.fs.release(path, fd)
        probe.assert_called_once_with(path)

    def test_whole_file_discovery_does_not_recompute_after_a_member_denial(self):
        path = "/denied-whole.bin"
        other_dir = self.temp_dir / "other-denied"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir), speed_priority=99)
        self.fs.backends[other.name] = other

        with patch.object(self.backend, "exists_or_raise", side_effect=OSError(errno.EIO, "probe failed")), \
                patch.object(other, "exists_or_raise", side_effect=PermissionError(errno.EACCES, "denied")), \
                self._recompute_into_cache(b"recomputed"):
            with self.assertRaises(PermissionError) as denied:
                self.fs.open(path, os.O_RDWR)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            self.recompute.assert_not_called()

    def test_failed_source_probe_still_recomputes_a_recomputable_file(self):
        (self.backend_dir / "probe.bin").write_bytes(b"member")
        with patch.object(self.backend, "stat", side_effect=OSError(errno.EACCES, "denied")):
            with self.assertRaises(FuseOSError) as denied:
                self.fs.open("/probe.bin", os.O_RDONLY)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            with self._recompute_into_cache(b"recomputed"):
                fd = self.fs.open("/probe.bin", os.O_RDONLY)
        self.assertEqual(self.fs.read("/probe.bin", 4096, 0, fd), b"recomputed")
        self.fs.release("/probe.bin", fd)

    def test_pinned_member_missing_the_file_recomputes_without_another_member(self):
        # Revalidation pinned the member it checked; the file is gone there
        # by the time the stream probes it. Another member's copy is not
        # adopted unchecked: the file is recomputed, or the open is ENOENT.
        other_dir = self.temp_dir / "other"
        other_dir.mkdir()
        (other_dir / "pinned.bin").write_bytes(b"unchecked copy")
        other = LocalBackend("other", str(other_dir), speed_priority=99)
        self.fs.backends[other.name] = other
        with patch.object(other, "read_file") as other_read, patch.object(other, "copy_to_local") as other_copy:
            self.fs._refetch_pins["/pinned.bin"] = self.backend
            with self.assertRaises(FuseOSError) as missing:
                self.fs.open("/pinned.bin", os.O_RDONLY)
            self.assertEqual(missing.exception.errno, errno.ENOENT)
            self.fs._refetch_pins["/pinned.bin"] = self.backend
            with self._recompute_into_cache(b"recomputed"):
                fd = self.fs.open("/pinned.bin", os.O_RDONLY)
            other_read.assert_not_called()
            other_copy.assert_not_called()
        self.assertEqual(self.fs.read("/pinned.bin", 4096, 0, fd), b"recomputed")
        self.fs.release("/pinned.bin", fd)
        self.assertNotIn("/pinned.bin", self.fs._refetch_pins)

    def test_open_that_loses_admission_joins_the_session_that_won(self):
        # R2-I1: two cold opens of one file both miss the registry; the
        # cache has room for one partial. The loser must attach to the
        # winner's session, not fail with ENOSPC.
        manager = self.fs._streaming_manager
        size = 4 * 1024 * 1024
        with open(self.backend_dir / "contended.bin", "wb") as handle:
            handle.truncate(size)
        self.fs.cache_manager.max_size_bytes = size + 64 * 1024
        real_select = manager.select_stream_source
        winner = {}

        def other_open_registers_first(canonical_path):
            source = real_select(canonical_path)
            if not winner:
                winner["session"] = None
                winner["session"] = manager._create_or_attach_prefetch_session(canonical_path, canonical_path)
            return source

        with patch.object(manager, "select_stream_source", side_effect=other_open_registers_first):
            fd = self.fs.open("/contended.bin", os.O_RDONLY)
        self.assertIsInstance(winner["session"], PrefetchSession)
        self.assertIs(self._session_for(fd), winner["session"])
        self.assertEqual(winner["session"].refcount, 2)
        self.assertEqual(self.fs._streaming_stats_snapshot().get("streaming_open_error_cache_space", 0), 0)
        self.assertEqual(list(self.cache_dir.glob(".storage-staging-*")), [])
        self.fs.release("/contended.bin", fd)
        manager._release_prefetch_session(winner["session"])

    def test_staging_cleanup_survives_non_oserror_and_unrepresentable_sizes(self):
        # R2-I3: whatever is raised after the staging file is opened, it is
        # removed and its descriptor closed; a size no local file can have
        # is refused before anything is created.
        from storage.streaming import StreamSource
        manager = self.fs._streaming_manager
        (self.backend_dir / "huge.bin").write_bytes(b"x" * 4096)
        before = manager.session_descriptor_count()
        with patch("storage.streaming.os.ftruncate", side_effect=OverflowError("too big")), \
                self.assertLogs(self.fs.logger, level="ERROR"), \
                self.assertRaises(FuseOSError) as overflow:
            self.fs.open("/huge.bin", os.O_RDONLY)
        self.assertEqual(overflow.exception.errno, errno.EIO)
        self.assertEqual(list(self.cache_dir.glob(".storage-staging-*")), [])
        self.assertEqual(manager.session_descriptor_count(), before)

        with patch.object(manager, "select_stream_source",
                          return_value=StreamSource(self.backend, None, 1 << 63)), \
                self.assertRaises(FuseOSError) as too_big:
            self.fs.open("/huge.bin", os.O_RDONLY)
        self.assertEqual(too_big.exception.errno, errno.EFBIG)
        self.assertEqual(list(self.cache_dir.glob(".storage-staging-*")), [])

    def test_enospc_at_registration_counts_as_cache_space(self):
        (self.backend_dir / "full.bin").write_bytes(b"x" * 8192)
        real_replace = os.replace

        def full(src, dst):
            if Path(src).name.startswith(".storage-staging-"):
                raise OSError(errno.ENOSPC, "cache filesystem full")
            return real_replace(src, dst)

        with patch("storage.streaming.os.replace", side_effect=full), \
                self.assertRaises(FuseOSError) as nospace:
            self.fs.open("/full.bin", os.O_RDONLY)
        self.assertEqual(nospace.exception.errno, errno.ENOSPC)
        stats = self.fs._streaming_stats_snapshot()
        self.assertEqual(stats["streaming_open_error_cache_space"], 1)
        self.assertNotIn("streaming_open_error_cache_register", stats)

    def test_probe_failure_is_not_counted_when_recompute_serves_the_open(self):
        (self.backend_dir / "counted.bin").write_bytes(b"member")
        with patch.object(self.backend, "stat", side_effect=OSError(errno.EACCES, "denied")):
            with self._recompute_into_cache(b"recomputed"):
                fd = self.fs.open("/counted.bin", os.O_RDONLY)
            self.fs.release("/counted.bin", fd)
            self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_open_error_source_probe"], 0)
            (self.cache_dir / "counted.bin").unlink()
            with self.assertRaises(FuseOSError):
                self.fs.open("/counted.bin", os.O_RDONLY)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_open_error_source_probe"], 1)

    def test_unexpected_session_error_is_eio_at_open(self):
        (self.backend_dir / "odd.bin").write_bytes(b"x" * 4096)
        with patch.object(self.fs._streaming_manager, "_create_or_attach_prefetch_session",
                          side_effect=RuntimeError("unexpected")), \
                self.assertLogs(self.fs.logger, level="ERROR"), \
                self.assertRaises(FuseOSError) as failure:
            self.fs.open("/odd.bin", os.O_RDONLY)
        self.assertEqual(failure.exception.errno, errno.EIO)

    def test_file_gone_from_member_mid_read_is_stale_not_absent(self):
        # Other member errnos pass through read() unchanged
        # (test_open_preserves_descriptor_and_member_probe_errors_without_copy).
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "vanish.bin").write_bytes(payload)
        fd = self.fs.open("/vanish.bin", os.O_RDONLY)
        self.assertEqual(self.fs.read("/vanish.bin", 4096, 0, fd), payload[:4096])
        (self.backend_dir / "vanish.bin").unlink()
        with self.assertRaises(FuseOSError) as stale:
            self.fs.read("/vanish.bin", 4096, 64 * 1024, fd)
        self.assertEqual(stale.exception.errno, errno.ESTALE)
        # The session error is reported the same way to a later read.
        with self.assertRaises(FuseOSError) as again:
            self.fs.read("/vanish.bin", 4096, 96 * 1024, fd)
        self.assertEqual(again.exception.errno, errno.ESTALE)
        self.fs.release("/vanish.bin", fd)

    def test_file_not_found_without_an_errno_is_stale_too(self):
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "noerrno.bin").write_bytes(payload)
        fd = self.fs.open("/noerrno.bin", os.O_RDONLY)
        with patch.object(self.backend, "read_file", side_effect=FileNotFoundError("/noerrno.bin")), \
                self.assertRaises(FuseOSError) as stale:
            self.fs.read("/noerrno.bin", 4096, 64 * 1024, fd)
        self.assertEqual(stale.exception.errno, errno.ESTALE)
        self.fs.release("/noerrno.bin", fd)

    def test_retained_fill_is_dropped_when_sessions_near_the_descriptor_limit(self):
        manager = self.fs._streaming_manager
        self.backend.worker_gate = threading.Event()
        payload = os.urandom(384 * 1024)
        for name in ("kept.bin", "dropped.bin"):
            (self.backend_dir / name).write_bytes(payload)
        open_fds = []
        for name in ("kept.bin", "dropped.bin"):
            fd = self.fs.open("/" + name, os.O_RDONLY)
            open_fds.append(("/" + name, fd, self._session_for(fd)))
            self.assertEqual(self.fs.read("/" + name, 256 * 1024, 0, fd), payload[:256 * 1024])
            self.assertTrue(self._session_for(fd).readers_consumed)
        kept, dropped = open_fds
        # Two registered sessions: a soft limit of 5 leaves room to retain
        # one (they hold under half of it); a soft limit of 2 does not.
        with patch("storage.streaming.resource.getrlimit", return_value=(5, 4096)):
            self.fs.release(kept[0], kept[1])
        self.assertFalse(kept[2].detached)
        with patch("storage.streaming.resource.getrlimit", return_value=(2, 4096)), \
                self.assertLogs(self.fs.logger, level="WARNING"):
            self.fs.release(dropped[0], dropped[1])
        self.assertTrue(dropped[2].detached)
        self.assertEqual(
            self.fs._streaming_stats_snapshot()["streaming_retained_descriptor_cancellations"], 1,
        )
        self.backend.worker_gate.set()
        self.assertTrue(kept[2].background_finished.wait(timeout=5))
        self.assertTrue(dropped[2].background_finished.wait(timeout=5))
        self.assertEqual((self.cache_dir / "kept.bin").read_bytes(), payload)
        self._assert_not_cached("dropped.bin")
        self.assertEqual(manager.list_download_sessions(), [])
    def _source_discovery_members(self):
        other_dir = self.temp_dir / "other-member"
        holder_dir = self.temp_dir / "holder-member"
        other_dir.mkdir()
        holder_dir.mkdir()
        self.backend.speed_priority = 0
        other = LocalBackend("other", str(other_dir), speed_priority=1)
        holder = LocalBackend("holder", str(holder_dir), speed_priority=2)
        self.fs.backends.update({other.name: other, holder.name: holder})
        return other, holder, holder_dir

    def test_source_discovery_reaches_only_holder_in_partial_or_complete_listing(self):
        other, holder, holder_dir = self._source_discovery_members()
        payload = b"only member holding these bytes"
        for listing_failure in (False, True):
            with self.subTest(partial_listing=listing_failure):
                name = "partial.txt" if listing_failure else "complete.txt"
                path = "/" + name
                (holder_dir / name).write_bytes(payload)
                self.fs.namespace.invalidate_all_listings()
                if listing_failure:
                    with patch.object(self.backend, "listdir_attrs", side_effect=TimeoutError("listing stalled")):
                        self.assertIn(name, self.fs.readdir("/", None))
                else:
                    self.assertIn(name, self.fs.readdir("/", None))
                with patch.object(self.backend, "stat", side_effect=TimeoutError("unrelated stat stalled")) as stall, \
                        patch.object(self.backend, "lstat", side_effect=TimeoutError("unrelated lookup stalled")) as lookup, \
                        patch.object(other, "stat", wraps=other.stat) as known_miss, \
                        patch.object(holder, "stat", wraps=holder.stat) as source_stat:
                    self.assertEqual(self.fs.getattr(path)["st_size"], len(payload))
                    fd = self.fs.open(path, os.O_RDONLY)
                    try:
                        self.assertIs(self._session_for(fd).backend, holder)
                        source_stat.assert_called_once_with(path)
                        self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                    finally:
                        self.fs.release(path, fd)
                stall.assert_not_called()
                lookup.assert_not_called()
                known_miss.assert_not_called()

    def test_source_discovery_keeps_unavailability_and_can_recover_the_only_holder(self):
        other, holder, holder_dir = self._source_discovery_members()
        self.fs.namespace.invalidate_all_listings()
        path = "/only-holder.txt"
        content = b"readable after retry"
        (holder_dir / path[1:]).write_bytes(content)
        holder.set_available(False)
        with patch.object(holder, "stat", wraps=holder.stat) as holder_stat, \
                patch.object(other, "stat", wraps=other.stat) as peer_stat:
            with self.assertRaises(FuseOSError) as outage:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(outage.exception.errno, errno.EHOSTUNREACH)
            holder_stat.assert_not_called()
            peer_stat.assert_called_once_with(path)
            holder.set_available(True)
            fd = self.fs.open(path, os.O_RDONLY)
            try:
                # A full read can legitimately trigger a publication check.
                holder_stat.assert_called_once_with(path)
                self.assertEqual(self.fs.read(path, len(content), 0, fd), content)
            finally:
                self.fs.release(path, fd)

    def test_source_discovery_definitive_fresh_misses_do_not_probe_members(self):
        other, holder, _ = self._source_discovery_members()
        path = "/missing.txt"
        self.assertNotIn(path[1:], self.fs.readdir("/", None))
        with patch.object(self.backend, "stat", side_effect=TimeoutError("unrelated stat stalled")) as first, \
                patch.object(other, "stat", wraps=other.stat) as second, \
                patch.object(holder, "stat", wraps=holder.stat) as third:
            with self.assertRaises(FuseOSError) as missing:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(missing.exception.errno, errno.ENOENT)
        first.assert_not_called()
        second.assert_not_called()
        third.assert_not_called()

    def test_source_discovery_preserves_transient_lookup_error_instead_of_negative_answer(self):
        other, holder, holder_dir = self._source_discovery_members()
        path = "/transient.txt"
        payload = b"only holder returned after one timeout"
        (holder_dir / path[1:]).write_bytes(payload)
        with patch.object(holder, "stat", side_effect=TimeoutError("member is slow")) as probe:
            with self.assertRaises(FuseOSError) as timeout:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(timeout.exception.errno, errno.ETIMEDOUT)
        probe.assert_called_once_with(path)
        self.assertEqual(self.fs.getattr(path)["st_size"], len(payload))
        with patch.object(self.backend, "stat", side_effect=AssertionError("re-probed known non-holder")) as wrong:
            fd = self.fs.open(path, os.O_RDONLY)
            self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            self.fs.release(path, fd)
        wrong.assert_not_called()

    def test_source_discovery_preserves_duplicate_priority_and_a_live_pin(self):
        _, holder, holder_dir = self._source_discovery_members()
        path = "/duplicated.txt"
        first = b"canonical priority"
        second = b"other member has a different copy"
        (self.backend_dir / path[1:]).write_bytes(first)
        (holder_dir / path[1:]).write_bytes(second)
        list(self.fs.readdir("/", None))
        fd = self.fs.open(path, os.O_RDONLY)
        try:
            self.assertEqual(self.fs.read(path, len(first), 0, fd), first)
        finally:
            self.fs.release(path, fd)
        view = path + ".holder"
        fd = self.fs.open(view, os.O_RDONLY)
        try:
            self.assertEqual(self.fs.read(view, len(second), 0, fd), second)
        finally:
            self.fs.release(view, fd)

        path = "/pinned.txt"
        (self.backend_dir / path[1:]).write_bytes(first)
        (holder_dir / path[1:]).write_bytes(second)
        self.fs._refetch_pins[path] = holder
        with patch.object(holder, "stat", side_effect=PermissionError(errno.EACCES, "denied")) as pinned, \
                patch.object(self.backend, "stat", wraps=self.backend.stat) as alternate:
            with self.assertRaises(FuseOSError) as denied:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(denied.exception.errno, errno.EACCES)
        pinned.assert_called_once_with(path)
        alternate.assert_not_called()

    def test_foreground_overlapping_range_can_use_interactive_reserve(self):
        payload = os.urandom(512 * 1024)
        (self.backend_dir / "reserve.bin").write_bytes(payload)
        chunk = 32 * 1024
        path = "/reserve.bin"
        bulk_waiting = threading.Event()
        bulk_available = threading.Event()
        self.addCleanup(bulk_available.set)
        reader_done = threading.Event()
        results = []

        def await_bulk(_path, fetch):
            bulk_waiting.set()
            if not bulk_available.wait(timeout=8):
                raise TimeoutError("bulk-capacity gate did not release")
            return fetch()

        def read_next(fd):
            try:
                results.append(self.fs.read(path, chunk, chunk, fd))
            finally:
                reader_done.set()

        with patch.object(self.backend, "run_background_range_read", side_effect=await_bulk), \
                patch.object(self.backend, "read_file", wraps=self.backend.read_file) as read:
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read(path, chunk, 0, fd), payload[:chunk])
            self.assertTrue(bulk_waiting.wait(timeout=3))
            reader = threading.Thread(target=read_next, args=(fd,), daemon=True)
            reader.start()
            try:
                self.assertTrue(reader_done.wait(timeout=3), "reader joined a speculative lease waiter")
                self.assertEqual(results, [payload[chunk:2 * chunk]])
                self.fs.release(path, fd)
            finally:
                bulk_available.set()
                reader.join(timeout=3)
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.assertEqual([call.args for call in read.call_args_list], [(path, 0, chunk), (path, chunk, chunk)])

    def test_more_than_sixty_four_qualified_fills_can_remain_parked(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        self.backend.worker_gate = threading.Event()
        self.backend.range_delay = 0
        payload = os.urandom(384 * 1024)
        retained = []
        for index in range(70):
            name = f"retained-{index}.bin"
            (self.backend_dir / name).write_bytes(payload)
            path = "/" + name
            fd = self.fs.open(path, os.O_RDONLY)
            retained.append(self._session_for(fd))
            self.assertEqual(self.fs.read(path, 128 * 1024, 0, fd), payload[:128 * 1024])
            self.fs.release(path, fd)
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3))
        self.assertEqual(self.fs._streaming_stats_snapshot()["retained_streaming_sessions"], 70)
        self.assertEqual(manager._download_pool.snapshot(), (1, 1, 69))
        for session in retained:
            self.assertEqual(manager.cancel_download_session(session.session_id), "cancelled")
        self.backend.worker_gate.set()
        for session in retained:
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.assertEqual(session.io_fd, -1)
        self.assertEqual(manager.list_download_sessions(), [])

    def test_automatic_workers_grow_beyond_an_explicit_throttle(self):
        manager = self.fs._streaming_manager
        self.backend.worker_gate = threading.Event()
        payload = os.urandom(384 * 1024)
        manager.update_download_limits(max_download_workers=1)
        handles = []
        for index in range(6):
            path = f"/automatic-{index}.bin"
            (self.backend_dir / path[1:]).write_bytes(payload)
            fd = self.fs.open(path, os.O_RDONLY)
            handles.append((path, fd, self._session_for(fd)))
            self.assertEqual(self.fs.read(path, 32 * 1024, 0, fd), payload[:32 * 1024])
        self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot() == (1, 1, 5)))
        self.assertIsNone(manager.update_download_limits(max_download_workers=None)["max_download_workers"])
        # A local member sets no capacity of its own: automatic mode gives it
        # AUTOMATIC_UNLIMITED_MEMBER_WORKERS, not a thread per ready file.
        self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot() == (4, 4, 2)))
        # A member's own capacity governs where it sets one.
        with patch.object(self.backend, "background_range_capacity", return_value=6):
            manager.update_download_limits(max_download_workers=None)
            self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot() == (6, 6, 0)))
        for path, fd, _ in handles:
            self.fs.release(path, fd)
        self.backend.worker_gate.set()
        for _, _, session in handles:
            self.assertTrue(session.background_finished.wait(timeout=3))

    def test_no_worker_available_closes_retained_partial_without_copying(self):
        payload = os.urandom(384 * 1024)
        (self.backend_dir / "unavailable-worker.bin").write_bytes(payload)
        path = "/unavailable-worker.bin"
        with patch.object(threading.Thread, "start", side_effect=OSError(errno.EAGAIN, "thread limit")), \
                patch.object(self.backend, "copy_to_local") as copy:
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read(path, 128 * 1024, 0, fd), payload[:128 * 1024])
            self.assertTrue(session.readers_consumed)
            self.fs.release(path, fd)
        copy.assert_not_called()
        self.assertTrue(session.background_finished.is_set())
        self.assertEqual(session.io_fd, -1)
        self._assert_not_cached("unavailable-worker.bin")

    def test_small_read_keeps_an_unrelated_retained_fill_and_local_writes(self):
        self.fs.cache_manager.max_size_bytes = 512 * 1024
        self.backend.worker_gate = threading.Event()
        payload = os.urandom(384 * 1024)
        for name in ("retained.bin", "new-reader.bin"):
            (self.backend_dir / name).write_bytes(payload)
        fd = self.fs.create("/dirty.bin", 0o644)
        self.fs.write("/dirty.bin", b"local write", 0, fd)
        self.fs.release("/dirty.bin", fd)

        fd = self.fs.open("/retained.bin", os.O_RDONLY)
        retained = self._session_for(fd)
        self.assertEqual(self.fs.read("/retained.bin", 128 * 1024, 0, fd), payload[:128 * 1024])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3))
        self.fs.release("/retained.bin", fd)
        self.assertFalse(retained.detached)

        fd = self.fs.open("/new-reader.bin", os.O_RDONLY)
        self._session_for(fd)
        self.assertEqual(self.fs.read("/new-reader.bin", 4096, 0, fd), payload[:4096])
        self.fs.release("/new-reader.bin", fd)
        self.assertFalse(retained.detached)
        self.assertEqual((self.cache_dir / "dirty.bin").read_bytes(), b"local write")

        self.backend.worker_gate.set()
        self.assertTrue(retained.background_finished.wait(timeout=3))
        self.assertEqual(retained.io_fd, -1)
        self.assertEqual((self.cache_dir / "retained.bin").read_bytes(), payload)

    def test_full_cache_returns_mixed_cached_and_transient_ranges(self):
        manager = self.fs.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 2 * block
        payload = b"a" * block + b"b" * block + b"c" * block
        (self.backend_dir / "mixed.bin").write_bytes(payload)
        dirty = self.fs.create("/dirty.bin", 0o644)
        self.fs.write("/dirty.bin", b"local bytes", 0, dirty)
        try:
            reader = self.fs.open("/mixed.bin", os.O_RDONLY)
            session = self._session_for(reader)
            try:
                self.assertEqual(manager.get_total_cache_size(), block)
                self.assertEqual(self.fs.read("/mixed.bin", block, 0, reader), payload[:block])
                self.assertEqual(self.fs.read("/mixed.bin", 2 * block, 0, reader), payload[:2 * block])
                self.assertEqual(self.fs.read("/mixed.bin", block, 2 * block, reader), payload[2 * block:])
                with session.lock:
                    self.assertEqual(session.available_ranges, [(0, block)])
                    self.assertTrue(session.cache_full)
                    self.assertFalse(session.prefetch_complete)
                    # Speculation pauses while the cache is full, and only
                    # because of it: bytes are still missing.
                    self.assertTrue(session.read_ahead_started)
                    next_fetch = self.fs._streaming_manager._next_background_fetch
                    self.assertIsNone(next_fetch(session))
                    session.cache_full = False
                    self.assertIsNotNone(next_fetch(session))
                    session.cache_full = True
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
                self.assertEqual((self.cache_dir / "dirty.bin").read_bytes(), b"local bytes")
            finally:
                self.fs.release("/mixed.bin", reader)
        finally:
            self.fs.release("/dirty.bin", dirty)

    def _fill_cache_but_one_block(self, name, blocks):
        """A member file of `blocks` blocks and a dirty local block, with a
        budget of three blocks: the dirty block and two of the file fit."""
        manager = self.fs.cache_manager
        block = manager.block_size
        manager.max_size_bytes = 3 * block
        payload = bytes([65 + index for index in range(blocks) for _ in range(block)])
        (self.backend_dir / name).write_bytes(payload)
        dirty = self.fs.create("/dirty.bin", 0o644)
        self.fs.write("/dirty.bin", b"local bytes", 0, dirty)
        self.fs.release("/dirty.bin", dirty)
        self.assertEqual(manager.get_total_cache_size(), block)
        self.assertEqual(self.fs.state_manager.get_file_metadata("/dirty.bin").sync_status,
                         SyncStatus.DIRTY)
        return payload

    def test_last_close_stops_a_qualified_fill_the_foreground_found_full(self):
        """No background fetch in flight: the last close itself stops a
        qualified fill that cannot be cached, releasing its partial and
        charge, instead of retaining it with nothing left to run."""
        manager = self.fs.cache_manager
        block = manager.block_size
        payload = self._fill_cache_but_one_block("full.bin", 4)
        streaming = self.fs._streaming_manager
        with patch.object(streaming, "_next_background_fetch", return_value=None):
            reader = self.fs.open("/full.bin", os.O_RDONLY)
            session = self._session_for(reader)
            self.assertEqual(self.fs.read("/full.bin", 2 * block, 0, reader), payload[:2 * block])
            self.assertEqual(self.fs.read("/full.bin", block, 2 * block, reader),
                             payload[2 * block:3 * block])
            with session.lock:
                self.assertTrue(session.readers_consumed)
                self.assertTrue(session.cache_full)
                self.assertEqual(session.in_flight_ranges, [])
            self.assertEqual(manager.get_total_cache_size(), 3 * block)
            self.fs.release("/full.bin", reader)
        self.assertTrue(session.stop_requested)
        self.assertTrue(session.detached)
        self.assertTrue(session.background_finished.wait(timeout=3))
        self.assertEqual(session.io_fd, -1)
        self._assert_not_cached("full.bin")
        self.assertEqual(manager.get_total_cache_size(), block)

    def test_readerless_fill_stops_when_its_background_chunk_does_not_fit(self):
        manager = self.fs.cache_manager
        block = manager.block_size
        payload = self._fill_cache_but_one_block("retained.bin", 4)
        self.backend.worker_gate = threading.Event()
        reader = self.fs.open("/retained.bin", os.O_RDONLY)
        session = self._session_for(reader)
        self.assertEqual(self.fs.read("/retained.bin", 2 * block, 0, reader), payload[:2 * block])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3))
        self.fs.release("/retained.bin", reader)
        with session.lock:
            self.assertTrue(session.readers_consumed)
            self.assertFalse(session.stop_requested)  # retained: a qualified fill
        self.assertEqual(manager.get_total_cache_size(), 3 * block)

        self.backend.worker_gate.set()
        self.assertTrue(session.background_finished.wait(timeout=3))
        self.assertTrue(session.stop_requested)
        self.assertTrue(session.detached)
        self.assertIsNone(session.error)
        self.assertEqual(session.io_fd, -1)
        self._assert_not_cached("retained.bin")
        self.assertEqual(manager.get_total_cache_size(), block)

    def test_write_open_reports_a_full_cache_as_enospc(self):
        manager = self.fs.cache_manager
        (self.backend_dir / "big.bin").write_bytes(b"b" * (4 * manager.block_size))
        manager.max_size_bytes = 2 * manager.block_size
        with patch.object(self.backend, "copy_to_local") as copy:
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/big.bin", os.O_RDWR)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        copy.assert_not_called()

    def test_superseded_partial_stays_charged_until_its_last_reader_closes(self):
        """R2-I1: a FUSE reader of a superseded session holds a ref, and its
        release closes its own descriptor before dropping it, so the
        session descriptor (and with it the charge) outlives every reader."""
        manager = self.fs.cache_manager
        block = manager.block_size
        payload = os.urandom(96 * 1024)
        (self.backend_dir / "superseded.bin").write_bytes(payload)
        held, at_finalize, go = self._hold_finalize()
        with held:
            vfd_a, session = self._stream_whole_file("superseded.bin", payload)
            self.assertTrue(at_finalize.wait(timeout=5))
            vfd_b = self.fs.open("/superseded.bin", os.O_RDONLY)
            self.assertIs(self._session_for(vfd_b), session)
            (self.cache_dir / "superseded.bin").write_bytes(b"winner")
            manager.mark_cache_size_dirty()
            go.set()
            self.assertTrue(self._wait_for(lambda: session.finalized))
        self.assertTrue(session.detached)
        self.assertGreaterEqual(session.io_fd, 0)
        self.assertEqual(os.fstat(session.io_fd).st_nlink, 0)
        expected = len(payload) + block
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), expected)
        self.fs.release("/superseded.bin", vfd_a)
        self.assertGreaterEqual(session.io_fd, 0)
        self.assertEqual(manager.get_total_cache_size(), expected)
        self.assertEqual(self.fs.read("/superseded.bin", 4096, 0, vfd_b), payload[:4096])
        self.fs.release("/superseded.bin", vfd_b)
        self.assertEqual(session.io_fd, -1)
        self.assertEqual(manager.get_total_cache_size(), block)
        self.assertEqual((self.cache_dir / "superseded.bin").read_bytes(), b"winner")

    def test_writes_to_a_published_inode_its_reader_holds_are_charged_once(self):
        """R4: a download is installed while its reader still has it open,
        so its session descriptor holds the inode and carries its charge.
        A writable descriptor on the installed name then grows, truncates
        and O_TRUNCs that inode. Each change moves the descriptor's charge,
        never a second charge for the name, so the total stays what a
        rescan counts and no grant spends the same block twice."""
        cache = self.fs.cache_manager
        block = cache.block_size
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "grown.bin").write_bytes(payload)
        cache.max_size_bytes = len(payload) + 2 * block
        final = self.cache_dir / "grown.bin"

        def assert_total(expected):
            self.assertEqual(cache.get_total_cache_size(), expected)
            cache.mark_cache_size_dirty()
            self.assertEqual(cache.get_total_cache_size(), expected)

        reader, session = self._stream_whole_file("grown.bin", payload)
        self.assertTrue(self._wait_for(lambda: session.finalized))
        self.assertGreaterEqual(session.io_fd, 0)  # the reader keeps it open
        self.assertEqual(os.fstat(session.io_fd).st_ino, final.stat().st_ino)
        assert_total(len(payload))

        writer = self.fs.open("/grown.bin", os.O_RDWR)
        try:
            # Two new allocated blocks past the end.
            self.assertEqual(self.fs.write("/grown.bin", b"g" * (2 * block), len(payload), writer),
                             2 * block)
            self.assertEqual(final.stat().st_size, len(payload) + 2 * block)
            assert_total(len(payload) + 2 * block)
            # The budget is spent: a competing grant gets nothing.
            self.assertFalse(cache.ensure_space(block))
            assert_total(len(payload) + 2 * block)

            self.fs.truncate("/grown.bin", block)
            assert_total(block)
            truncating = self.fs.open("/grown.bin", os.O_WRONLY | os.O_TRUNC)
            try:
                assert_total(0)
                self.assertEqual(self.fs.write("/grown.bin", b"t" * block, 0, truncating), block)
                assert_total(block)
            finally:
                self.fs.release("/grown.bin", truncating)
        finally:
            self.fs.release("/grown.bin", writer)
        self.assertGreaterEqual(session.io_fd, 0)
        assert_total(block)

        self.fs.release("/grown.bin", reader)
        self.assertEqual(session.io_fd, -1)
        assert_total(block)
        # Exactly the rest of the budget is free, and no more.
        self.assertTrue(cache.ensure_space(len(payload) + block))
        self.assertFalse(cache.ensure_space(len(payload) + 2 * block))
        self.assertEqual(final.read_bytes(), b"t" * block)
        assert_total(block)

    def test_unlinked_published_stream_is_charged_through_either_last_close(self):
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = block

        for stream_closes_first in (True, False):
            with self.subTest(stream_closes_first=stream_closes_first):
                name = f"published-{stream_closes_first}.bin"
                path = "/" + name
                contender_name = f"contender-{stream_closes_first}.bin"
                contender_path = "/" + contender_name
                original, replacement, contender = (os.urandom(block) for _ in range(3))
                (self.backend_dir / name).write_bytes(original)
                (self.backend_dir / contender_name).write_bytes(contender)
                stream, session = self._stream_whole_file(name, original)
                self.assertTrue(session.background_finished.wait(timeout=5))
                self.assertTrue((self.cache_dir / name).exists())
                ordinary = self.fs.open(path, os.O_RDONLY)
                entry = self.fs._fd_map[ordinary]
                self.assertIsNone(entry.prefetch_session)
                old = os.fstat(entry.real_fd)
                self.fs.unlink(path)
                self.assertEqual(os.fstat(entry.real_fd).st_nlink, 0)
                first, last = (stream, ordinary) if stream_closes_first else (ordinary, stream)
                self.fs.release(path, first)
                self.assertEqual(self.fs.read(path, block, 0, last), original)
                cache.mark_cache_size_dirty()
                self.assertEqual(cache.get_total_cache_size(), block)

                (self.backend_dir / name).write_bytes(replacement)
                competing = self.fs.open(contender_path, os.O_RDONLY)
                competing_session = self._session_for(competing)
                new = self.fs.open(path, os.O_RDONLY)
                new_session = self._session_for(new)
                new_stat = os.fstat(new_session.io_fd)
                self.assertNotEqual((new_stat.st_dev, new_stat.st_ino), (old.st_dev, old.st_ino))
                self.assertEqual(self.fs.read(contender_path, block, 0, competing), contender)
                self.assertEqual(self.fs.read(path, block, 0, new), replacement)
                self.assertEqual(competing_session.available_ranges, [])
                self.assertEqual(new_session.available_ranges, [])

                self.fs.release(path, last)
                self.assertEqual(cache.get_total_cache_size(), 0)
                self.assertEqual(self.fs.read(contender_path, block, 0, competing), contender)
                self.assertEqual(competing_session.available_ranges, [(0, block)])
                self.assertEqual(cache.get_total_cache_size(), block)
                self.assertEqual(self.fs.read(path, block, 0, new), replacement)
                self.assertEqual(new_session.available_ranges, [])
                self.fs.release(path, new)
                self.fs.release(contender_path, competing)
                self.assertTrue(competing_session.background_finished.wait(timeout=5))
                if (self.cache_dir / contender_name).exists():
                    self.fs.unlink(contender_path)
                self.assertEqual(cache.get_total_cache_size(), 0)

    def _check_streamed_refresh_charge(self, *, ordinary_readers, keep_stream):
        cache = self.fs.cache_manager
        block = cache.block_size
        original, replacement = os.urandom(block), os.urandom(block)
        cache.max_size_bytes = block
        name = "streamed-refresh.bin"
        path = "/" + name
        source = self.backend_dir / name
        cached = self.cache_dir / name
        source.write_bytes(original)
        os.utime(source, (1_700_000_000, 1_700_000_000))

        with ExitStack() as readers:
            stream, session = self._stream_whole_file(name, original)
            readers.callback(self.fs.release, path, stream)
            self.assertTrue(session.background_finished.wait(timeout=5))
            self.assertEqual(cached.read_bytes(), original)
            self.assertEqual(self.fs.state_manager.get_file_metadata(path).sync_status, SyncStatus.CLEAN)
            if not keep_stream:
                self.fs.release(path, stream)
                self.assertEqual(session.io_fd, -1)

            ordinary = []
            for _ in range(ordinary_readers):
                reader = self.fs.open(path, os.O_RDONLY)
                readers.callback(self.fs.release, path, reader)
                self.assertIsNone(self.fs._fd_map[reader].prefetch_session)
                ordinary.append(reader)
            self.assertEqual(cache.get_total_cache_size(), block)

            source.write_bytes(replacement)
            os.utime(source, (1_700_000_100, 1_700_000_100))
            with self.fs._member_checks_lock:
                check = self.fs._member_checks[path]
                self.fs._member_checks[path] = replace(check, verified_at=check.verified_at - 10_000)

            new = self.fs.open(path, os.O_RDONLY)
            readers.callback(self.fs.release, path, new)
            refresh = self._session_for(new)
            self.assertFalse(cached.exists())
            if keep_stream:
                self.assertEqual(os.fstat(session.io_fd).st_nlink, 0)
            for reader in ordinary:
                fd = self.fs._fd_map[reader].real_fd
                self.assertEqual(os.fstat(fd).st_nlink, 0)
                self.assertEqual(self.fs.read(path, block, 0, reader), original)
            if keep_stream or ordinary:
                cache.mark_cache_size_dirty()
                self.assertEqual(cache.get_total_cache_size(), block)
                self.assertEqual(self.fs.read(path, block, 0, new), replacement)
                self.assertEqual(refresh.available_ranges, [])
                if keep_stream:
                    self.fs.release(path, stream)
                    self.assertEqual(session.io_fd, -1)
                for reader in ordinary:
                    self.assertEqual(cache.get_total_cache_size(), block)
                    self.assertEqual(self.fs.read(path, block, 0, reader), original)
                    self.fs.release(path, reader)

            self.assertEqual(cache.get_total_cache_size(), 0)
            self.assertEqual(self.fs.read(path, block, 0, new), replacement)
            self.assertTrue(refresh.background_finished.wait(timeout=5))
            self.assertEqual(cached.read_bytes(), replacement)
            self.assertEqual(cache.get_total_cache_size(), block)

        self.assertEqual(refresh.io_fd, -1)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), block)

    def test_streamed_refresh_charges_displaced_ordinary_readers_once(self):
        self._check_streamed_refresh_charge(ordinary_readers=2, keep_stream=False)

    def test_streamed_refresh_reuses_an_existing_stream_charge(self):
        self._check_streamed_refresh_charge(ordinary_readers=1, keep_stream=True)

    def test_streamed_refresh_frees_an_inode_without_readers(self):
        self._check_streamed_refresh_charge(ordinary_readers=0, keep_stream=False)

    def test_streaming_close_waits_for_a_published_reader_to_register_its_charge(self):
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = block
        payload = os.urandom(block)
        path = '/concurrent-ownership.bin'
        (self.backend_dir / path[1:]).write_bytes(payload)
        stream, session = self._stream_whole_file(path[1:], payload)
        self.assertTrue(session.background_finished.wait(timeout=5))
        self.assertTrue((self.cache_dir / path[1:]).exists())
        register = cache.track_cached_descriptor
        close = cache.close_streaming_fd
        registering, settling, resume = (threading.Event() for _ in range(3))

        def held_registration(fd):
            registering.set()
            self.assertTrue(resume.wait(timeout=5))
            register(fd)

        def observe_close(fd):
            settling.set()
            close(fd)

        with patch.object(cache, "track_cached_descriptor", side_effect=held_registration), \
                patch.object(cache, "close_streaming_fd", side_effect=observe_close), \
                ThreadPoolExecutor(max_workers=3) as calls:
            opening = calls.submit(self.fs.open, path, os.O_RDONLY)
            try:
                self.assertTrue(registering.wait(timeout=5))
                closing = calls.submit(self.fs.release, path, stream)
                self.assertTrue(settling.wait(timeout=5))
                # Settlement waits for registration, with no allocation
                # lock held. An unrelated grant can still be evaluated.
                self.assertFalse(calls.submit(cache.ensure_space, block).result(timeout=2))
                with self.assertRaises(TimeoutError):
                    closing.result(timeout=0.2)
            finally:
                resume.set()
            ordinary = opening.result(timeout=5)
            closing.result(timeout=5)

        self.fs.unlink(path)
        cache.mark_cache_size_dirty()
        self.assertFalse(cache.ensure_space(block))
        self.assertEqual(self.fs.read(path, block, 0, ordinary), payload)
        self.fs.release(path, ordinary)
        self.assertTrue(cache.ensure_space(block))
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_a_reader_gets_its_bytes_while_a_held_charge_is_unmeasurable(self):
        """R6: an installed download's session descriptor (its reader still
        attached) cannot be stat'd after a direct write changed the inode,
        so allocations are withheld. With a rescan pending, another file's
        streaming reader still gets its bytes, uncached, instead of the
        held descriptor's EIO; once the descriptor is measurable the next
        read caches again, and the writer's own outcome is untouched."""
        cache = self.fs.cache_manager
        block = cache.block_size
        held_payload = os.urandom(64 * 1024)
        other_payload = os.urandom(64 * 1024)
        (self.backend_dir / "held.bin").write_bytes(held_payload)
        (self.backend_dir / "other.bin").write_bytes(other_payload)
        held_reader, session = self._stream_whole_file("held.bin", held_payload)
        self.assertTrue(self._wait_for(lambda: session.finalized))
        session_fd = session.io_fd
        self.assertGreaterEqual(session_fd, 0)
        real_fstat = os.fstat

        def fstat(target):
            if target == session_fd:
                raise OSError(errno.EIO, "fstat failed")
            return real_fstat(target)

        writer = self.fs.open("/held.bin", os.O_RDWR)
        try:
            with patch("os.fstat", side_effect=fstat):
                self.assertEqual(self.fs.write("/held.bin", b"w" * block, len(held_payload), writer),
                                 block)
                self.assertTrue(cache._streaming_fds[session_fd].unmeasured)
                cache.mark_cache_size_dirty()
                other = self.fs.open("/other.bin", os.O_RDONLY)
                other_session = self._session_for(other)
                self.assertEqual(self.fs.read("/other.bin", 4096, 0, other), other_payload[:4096])
                with other_session.lock:
                    self.assertTrue(other_session.cache_full)
                    self.assertEqual(other_session.available_ranges, [])
                self.assertEqual(self.fs.read("/held.bin", 4096, 0, held_reader), held_payload[:4096])
            self.assertEqual(self.fs.read("/other.bin", 4096, 4096, other), other_payload[4096:8192])
            with other_session.lock:
                self.assertNotEqual(other_session.available_ranges, [])
            self.fs.release("/other.bin", other)
        finally:
            self.fs.release("/held.bin", writer)
        self.fs.release("/held.bin", held_reader)
        self.assertEqual((self.cache_dir / "held.bin").read_bytes(), held_payload + b"w" * block)
        expected = cache.get_total_cache_size()
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), expected)

    def test_readerless_publication_keeps_its_blocks_until_the_session_closes(self):
        """R3-I2: a readerless fill installs its file (CLEAN, with a member
        location) while its session descriptor still holds the inode, and
        no FUSE descriptor pins the path. A grant at capacity in that
        window, whether it reaches the index lock while finalize holds it or
        runs after the rows are stored, frees nothing it cannot reclaim, and
        the next grant after the last close does."""
        cache = self.fs.cache_manager
        streaming = self.fs._streaming_manager
        block = cache.block_size
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "published.bin").write_bytes(payload)
        cache.max_size_bytes = len(payload)
        final = self.cache_dir / "published.bin"

        in_rows, rows_go = threading.Event(), threading.Event()
        at_record, record_go = threading.Event(), threading.Event()
        self.addCleanup(rows_go.set)
        self.addCleanup(record_go.set)
        real_locations = streaming._add_finalized_locations
        real_on_finalized = streaming.on_finalized

        def held_locations(session, metadata):
            real_locations(session, metadata)
            in_rows.set()
            rows_go.wait(timeout=10.0)

        def held_record(session):
            at_record.set()
            record_go.wait(timeout=10.0)
            return real_on_finalized(session)

        reached = threading.Event()
        real_evict = cache._evict_if_still_clean

        def reaching_evict(*args, **kwargs):
            reached.set()
            return real_evict(*args, **kwargs)

        def competing_grant(results):
            with patch.object(cache, "_evict_if_still_clean", side_effect=reaching_evict):
                results.append(cache.ensure_space(block))

        hold, at_finalize, go_tail = self._hold_finalize()
        with hold, patch.object(streaming, "_add_finalized_locations", side_effect=held_locations), \
                patch.object(streaming, "on_finalized", side_effect=held_record):
            vfd = self.fs.open("/published.bin", os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read("/published.bin", len(payload), 0, vfd), payload)
            self.assertTrue(at_finalize.wait(timeout=3.0))
            self.fs.release("/published.bin", vfd)
            go_tail.set()

            # Inside finalize's index-lock section: the grant takes the cache
            # lock, then waits for the index lock finalize holds. Finalize
            # takes no cache lock before it lets go, so both finish.
            self.assertTrue(in_rows.wait(timeout=3.0))
            first = []
            grant = threading.Thread(target=competing_grant, args=(first,))
            grant.start()
            # Usually it is waiting there by now; the outcome does not
            # depend on it.
            reached.wait(timeout=1.0)
            rows_go.set()
            grant.join(timeout=5.0)
            self.assertFalse(grant.is_alive(), "the grant and finalize deadlocked")
            self.assertEqual(first, [False])

            # After the rows and before the session descriptor closes.
            self.assertTrue(at_record.wait(timeout=3.0))
            self.assertGreaterEqual(session.io_fd, 0)
            self.assertEqual(self.fs.state_manager.get_file_metadata("/published.bin").sync_status,
                             SyncStatus.CLEAN)
            self.assertFalse(cache.ensure_space(block))
            self.assertEqual(final.read_bytes(), payload)
            self.assertEqual(cache.get_total_cache_size(), len(payload))
            cache.mark_cache_size_dirty()
            self.assertEqual(cache.get_total_cache_size(), len(payload))
            record_go.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertEqual(session.io_fd, -1)
        self.assertEqual(cache.get_total_cache_size(), len(payload))
        self.assertTrue(cache.ensure_space(block))
        self.assertFalse(final.exists())
        self.assertEqual(cache.get_total_cache_size(), 0)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_a_blocked_local_write_does_not_stall_a_write_to_another_file(self):
        """Lead delta: a direct write whose pwrite is stuck (slow disk,
        page-cache pressure) must not hold the cache lock, so a write to a
        different file completes with ample room and no eviction. Both are
        then charged once."""
        cache = self.fs.cache_manager
        block = 4096  # a literal, so the same test runs against the base too
        cache.get_total_cache_size()
        fa = self.fs.create("/a.bin", 0o644)
        fb = self.fs.create("/b.bin", 0o644)
        with self.fs._fd_lock:
            real_fd_a = self.fs._fd_map[fa].real_fd
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        real_pwrite = os.pwrite

        def pwrite(fd, data, offset):
            if fd == real_fd_a:
                entered.set()
                release.wait(timeout=10.0)
            return real_pwrite(fd, data, offset)

        results = {}

        def write(name, fh, byte):
            results[name] = self.fs.write("/" + name, byte * (2 * block), 0, fh)

        try:
            with patch("os.pwrite", side_effect=pwrite), \
                    patch.object(cache, "_evict_if_still_clean",
                                 side_effect=AssertionError("evicted with ample room")):
                writer_a = threading.Thread(target=write, args=("a.bin", fa, b"a"))
                writer_a.start()
                self.assertTrue(entered.wait(timeout=5.0))
                writer_b = threading.Thread(target=write, args=("b.bin", fb, b"b"))
                writer_b.start()
                writer_b.join(timeout=3.0)
                b_finished_while_a_blocked = not writer_b.is_alive()
                release.set()
                writer_a.join(timeout=5.0)
                writer_b.join(timeout=5.0)
            self.assertTrue(b_finished_while_a_blocked,
                            "a write to b.bin waited for a stuck write to a.bin")
            self.assertEqual(results, {"a.bin": 2 * block, "b.bin": 2 * block})
        finally:
            self.fs.release("/a.bin", fa)
            self.fs.release("/b.bin", fb)
        self.assertEqual((self.cache_dir / "a.bin").read_bytes(), b"a" * (2 * block))
        self.assertEqual((self.cache_dir / "b.bin").read_bytes(), b"b" * (2 * block))
        self.assertEqual(cache.get_total_cache_size(), 4 * block)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), 4 * block)

    def test_a_stuck_stream_write_does_not_stall_a_write_to_another_file(self):
        """Lead delta: a streaming chunk's local pwrite into its partial is
        stuck; with ample room an ordinary write to a different file must
        still complete (no eviction, no pressure scan)."""
        cache = self.fs.cache_manager
        block = 4096  # a literal, so the same test runs against the base too
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "stream.bin").write_bytes(payload)
        fb = self.fs.create("/b.bin", 0o644)
        reader = self.fs.open("/stream.bin", os.O_RDONLY)
        session = self._session_for(reader)
        io_fd = session.io_fd
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        real_pwrite = os.pwrite

        def pwrite(fd, data, offset):
            if fd == io_fd:
                entered.set()
                release.wait(timeout=10.0)
            return real_pwrite(fd, data, offset)

        read_result, write_result = [], []
        try:
            with patch("os.pwrite", side_effect=pwrite), \
                    patch.object(cache, "_evict_if_still_clean",
                                 side_effect=AssertionError("evicted with ample room")):
                streaming = threading.Thread(
                    target=lambda: read_result.append(self.fs.read("/stream.bin", 4096, 0, reader)))
                streaming.start()
                self.assertTrue(entered.wait(timeout=5.0))
                writer = threading.Thread(
                    target=lambda: write_result.append(
                        self.fs.write("/b.bin", b"b" * (2 * block), 0, fb)))
                writer.start()
                writer.join(timeout=3.0)
                b_finished_while_stream_stuck = not writer.is_alive()
                release.set()
                streaming.join(timeout=5.0)
                writer.join(timeout=5.0)
            self.assertTrue(b_finished_while_stream_stuck,
                            "a write to b.bin waited for a stuck streaming write")
            self.assertEqual(write_result, [2 * block])
            self.assertEqual(read_result, [payload[:4096]])
        finally:
            self.fs.release("/b.bin", fb)
            self.fs.release("/stream.bin", reader)
        expected = cache.get_total_cache_size()
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), expected)

    def test_a_refused_background_chunk_leaves_the_cursor_at_its_first_byte(self):
        """Lead nit: the cursor used to step one byte past a refused
        chunk, so the next unbounded chunk started unaligned and skipped
        that byte until the wrap pass."""
        streaming = self.fs._streaming_manager
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "cursor.bin").write_bytes(payload)
        reader = self.fs.open("/cursor.bin", os.O_RDONLY)
        session = self._session_for(reader)
        fetch = (64 * 1024, 96 * 1024)
        try:
            # No demand has started read-ahead. Model the pool turn's claim
            # and range read, then make its real local store refuse the chunk.
            with patch.object(streaming, "_next_background_fetch", return_value=(fetch, False)):
                claimed, wrapped = streaming._claim_background_chunk(session)
            try:
                read = streaming._read_member_range(session, *claimed)
                with patch.object(self.fs.cache_manager, "write_streaming_chunk", return_value=False):
                    streaming._store_background_chunk(session, claimed, wrapped, read)
            finally:
                streaming._release_claim(session, claimed)
            with session.lock:
                self.assertEqual(session.background_cursor, fetch[0])
                self.assertTrue(session.cache_full)
                cursor_chunk, _ = streaming._unbounded_read_ahead_chunk(
                    session, session.background_cursor, session.background_wrapped,
                )
            self.assertEqual(cursor_chunk % session.chunk_size, 0)
        finally:
            self.fs.release("/cursor.bin", reader)

    def test_an_append_write_is_charged_where_it_lands(self):
        """pwrite on an O_APPEND descriptor writes at end of file, not at
        the offset given; the charge follows the bytes."""
        manager = self.fs.cache_manager
        block = manager.block_size
        fh = self.fs.create("/append.bin", 0o644)
        self.fs.write("/append.bin", b"a" * block, 0, fh)
        self.fs.release("/append.bin", fh)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), block)
        with patch.object(manager, "_scan_total_cache_size",
                          side_effect=AssertionError("unexpected full cache scan")):
            fh = self.fs.open("/append.bin", os.O_WRONLY | os.O_APPEND)
            try:
                self.assertEqual(self.fs.write("/append.bin", b"b" * block, 0, fh), block)
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
            finally:
                self.fs.release("/append.bin", fh)
        self.assertEqual((self.cache_dir / "append.bin").read_bytes(), b"a" * block + b"b" * block)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), 2 * block)

    def test_local_writes_and_truncates_are_charged_without_a_rescan(self):
        manager = self.fs.cache_manager
        block = manager.block_size
        manager.get_total_cache_size()
        with patch.object(manager, "_scan_total_cache_size",
                          side_effect=AssertionError("unexpected full cache scan")):
            fh = self.fs.create("/local.bin", 0o644)
            try:
                self.fs.write("/local.bin", b"x" * (3 * block), 0, fh)
                self.fs.write("/local.bin", b"y" * 10, block, fh)
                self.fs.truncate("/local.bin", block + 1)
                self.assertEqual(manager.get_total_cache_size(), 2 * block)
            finally:
                self.fs.release("/local.bin", fh)
            reopened = self.fs.open("/local.bin", os.O_WRONLY | os.O_TRUNC)
            self.fs.release("/local.bin", reopened)
            self.assertEqual(manager.get_total_cache_size(), 0)
        manager.mark_cache_size_dirty()
        self.assertEqual(manager.get_total_cache_size(), 0)

    def _open_retained_fill(self, name, payload, read_bytes=128 * 1024):
        """Open, read enough to keep it after close, and close: a retained fill.

        Needs worker_gate set, so the worker is parked mid-chunk. The read
        is one foreground fetch of read_bytes from the start.
        """
        (self.backend_dir / name).write_bytes(payload)
        path = "/" + name
        fd = self.fs.open(path, os.O_RDONLY)
        session = self._session_for(fd)
        self.assertEqual(self.fs.read(path, read_bytes, 0, fd), payload[:read_bytes])
        self.assertTrue(session.readers_consumed)
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3))
        self.fs.release(path, fd)
        self.assertFalse(session.detached)
        return session

    def test_whole_file_fill_can_retry_after_a_retained_fill_releases_blocks(self):
        cache = self.fs.cache_manager
        cache.max_size_bytes = 512 * 1024
        self.backend.worker_gate = threading.Event()
        payload = os.urandom(384 * 1024)
        retained = self._open_retained_fill("retained.bin", payload)
        written = os.urandom(448 * 1024)
        (self.backend_dir / "write-open.bin").write_bytes(written)

        with self.assertRaises(FuseOSError) as full:
            self.fs.open("/write-open.bin", os.O_RDWR)
        self.assertEqual(full.exception.errno, errno.ENOSPC)
        self.assertFalse(retained.detached)

        manager = self.fs._streaming_manager
        self.assertEqual(manager.cancel_download_session(retained.session_id), "cancelled")
        self.backend.worker_gate.set()
        self.assertTrue(retained.background_finished.wait(timeout=3))
        self.assertEqual(retained.io_fd, -1)
        fd = self.fs.open("/write-open.bin", os.O_RDWR)
        self.assertEqual(self.fs.read("/write-open.bin", len(written), 0, fd), written)
        self.fs.release("/write-open.bin", fd)

    def test_whole_file_fill_still_fails_when_retained_fills_cannot_cover_it(self):
        self.fs.cache_manager.max_size_bytes = 512 * 1024
        self.backend.worker_gate = threading.Event()
        retained = self._open_retained_fill("retained.bin", os.urandom(256 * 1024))
        (self.backend_dir / "too-big.bin").write_bytes(os.urandom(768 * 1024))
        with self.assertRaises(FuseOSError):
            self.fs.open("/too-big.bin", os.O_RDWR)
        # Nothing is cancelled for a fill it cannot make room for.
        self.assertFalse(retained.detached)

    def test_closed_fill_is_not_retained_when_no_worker_can_start(self):
        manager = self.fs._streaming_manager
        real_start = threading.Thread.start

        def start(thread):
            if thread.name == "storage-prefetch-worker":
                raise RuntimeError("worker creation failed")
            return real_start(thread)

        payload = os.urandom(384 * 1024)
        (self.backend_dir / "unstaffed.bin").write_bytes(payload)
        with patch.object(threading.Thread, "start", start):
            fd = self.fs.open("/unstaffed.bin", os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read("/unstaffed.bin", 128 * 1024, 0, fd), payload[:128 * 1024])
            self.assertTrue(session.readers_consumed)
            self.assertEqual(manager._download_pool.snapshot(), (0, 0, 1))
            self.fs.release("/unstaffed.bin", fd)
        self.assertTrue(session.detached)
        self.assertTrue(session.background_finished.is_set())
        self.assertEqual(session.io_fd, -1)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertEqual(manager._download_pool.snapshot(), (0, 0, 0))
        self.assertFalse((self.cache_dir / "unstaffed.bin.storage.partial").exists())
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unstaffed_cancellations"], 1)

    def test_worker_blocked_on_one_members_bulk_capacity_yields_to_another(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        other = SlowRangeLocalBackend("other", str(self.backend_dir), range_delay=0.0)
        payload = os.urandom(256 * 1024)
        for name in ("blocked.bin", "free.bin"):
            (self.backend_dir / name).write_bytes(payload)
        released = threading.Event()
        self.addCleanup(released.set)
        yields = []

        def await_bulk(_path, fetch):
            # Like the SSH pool's bulk wait: poll the turn's probe.
            probe = current_capacity_cancel_probe()
            while not released.is_set():
                reason = probe()
                if reason:
                    yields.append(reason)
                    raise BulkCapacityCancelled(reason)
                time.sleep(0.02)
            return fetch()

        def select(path):
            backend = other if path == "/free.bin" else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
            blocked_fd = self.fs.open("/blocked.bin", os.O_RDONLY)
            blocked = self._session_for(blocked_fd)
            self.assertEqual(self.fs.read("/blocked.bin", 128 * 1024, 0, blocked_fd), payload[:128 * 1024])
            self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot()[1] == 1))
            free_fd = self.fs.open("/free.bin", os.O_RDONLY)
            free = self._session_for(free_fd)
            self.assertIs(free.backend, other)
            self.assertEqual(self.fs.read("/free.bin", 128 * 1024, 0, free_fd), payload[:128 * 1024])
            self.assertTrue(free.background_finished.wait(timeout=10))
            self.assertTrue(free.finalized)
            self.assertFalse(blocked.prefetch_complete)
            self.assertTrue(yields)
            released.set()
            self.assertTrue(blocked.background_finished.wait(timeout=10))
            self.assertTrue(blocked.finalized)
            self.fs.release("/free.bin", free_fd)
            self.fs.release("/blocked.bin", blocked_fd)
        self.assertEqual((self.cache_dir / "free.bin").read_bytes(), payload)
        self.assertEqual((self.cache_dir / "blocked.bin").read_bytes(), payload)

    def test_download_worker_start_retry_and_inline_discard_on_release(self):
        manager = self.fs._streaming_manager
        manager._download_pool.idle_seconds = 0.05
        real_start = threading.Thread.start
        start_failures = True
        attempts = 0

        def start(thread):
            nonlocal attempts
            if thread.name == "storage-prefetch-worker":
                attempts += 1
                if start_failures or attempts == 1:
                    raise RuntimeError("worker creation failed")
            return real_start(thread)

        def read_file(name):
            payload = os.urandom(8192)
            (self.backend_dir / name).write_bytes(payload)
            path = "/" + name
            fd = self.fs.open(path, os.O_RDONLY)
            self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            return path, fd, payload

        with patch.object(threading.Thread, "start", start):
            path, fd, payload = read_file("no-workers.bin")
            self.assertGreaterEqual(attempts, 2)
            self.fs.release(path, fd)
            # Finished by the release with no worker: not confirmed, so
            # discarded, not published.
            self.assertFalse((self.cache_dir / "no-workers.bin").exists())
            self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
            self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], 1)
            self.assertEqual(manager._download_pool.snapshot(), (0, 0, 0))

            start_failures = False
            attempts = 0
            path, fd, payload = read_file("retry.bin")
            session = self._session_for(fd)
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.fs.release(path, fd)
            self.assertEqual(attempts, 2)
            self.assertEqual((self.cache_dir / "retry.bin").read_bytes(), payload)

    def _bulk_gate(self, poll_probe=True):
        """A run_background_range_read that waits for bulk capacity until released.

        Like the SSH pool's bulk wait, it polls the turn's cancellation
        probe (unless poll_probe is False) and raises BulkCapacityCancelled
        with the probe's reason. Returns (fake, released, waiting, reasons).
        """
        released = threading.Event()
        self.addCleanup(released.set)
        waiting = threading.Event()
        reasons = []

        def await_bulk(_path, fetch):
            probe = current_capacity_cancel_probe()
            waiting.set()
            while not released.is_set():
                reason = probe() if poll_probe else None
                if reason:
                    reasons.append(reason)
                    raise BulkCapacityCancelled(reason)
                time.sleep(0.02)
            return fetch()

        return await_bulk, released, waiting, reasons

    def _fail_worker_starts(self, after):
        """A Thread.start that fails for download workers past the first `after`."""
        real_start = threading.Thread.start
        started = []

        def start(thread):
            if thread.name == "storage-prefetch-worker":
                started.append(thread)
                if len(started) > after:
                    raise RuntimeError("worker creation failed")
            return real_start(thread)

        return start, started

    def test_bulk_wait_ends_when_readers_fetch_every_byte(self):
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "foreground.bin").write_bytes(payload)
        path = "/foreground.bin"
        half = 128 * 1024
        await_bulk, released, waiting, reasons = self._bulk_gate()
        with patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read(path, half, 0, fd), payload[:half])
            self.assertTrue(waiting.wait(timeout=3))
            # The interactive reserve serves the rest while the turn still
            # waits for a bulk channel that never comes free.
            self.assertEqual(self.fs.read(path, half, half, fd), payload[half:])
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.assertTrue(session.finalized)
            self.assertFalse(released.is_set())
            self.assertTrue(reasons)
            self.fs.release(path, fd)
        self.assertEqual((self.cache_dir / "foreground.bin").read_bytes(), payload)
        self.assertEqual(self.fs._streaming_manager.list_download_sessions(), [])

    def _open_blocked_and_complete(self, await_bulk, waiting):
        """Open a file whose turn waits for bulk capacity, then read a second file whole.

        Both are on self.backend. Returns (blocked, blocked_fd, complete, complete_fd).
        """
        payload = os.urandom(256 * 1024)
        for name in ("blocked.bin", "complete.bin"):
            (self.backend_dir / name).write_bytes(payload)
        blocked_fd = self.fs.open("/blocked.bin", os.O_RDONLY)
        blocked = self._session_for(blocked_fd)
        self.assertEqual(self.fs.read("/blocked.bin", 128 * 1024, 0, blocked_fd), payload[:128 * 1024])
        self.assertTrue(waiting.wait(timeout=3))
        complete_fd = self.fs.open("/complete.bin", os.O_RDONLY)
        complete = self._session_for(complete_fd)
        self.assertEqual(self.fs.read("/complete.bin", len(payload), 0, complete_fd), payload)
        self.assertTrue(complete.prefetch_complete)
        return blocked, blocked_fd, complete, complete_fd, payload

    def test_publication_turn_is_not_held_by_the_members_bulk_ceiling(self):
        # The fake never yields, so only the scheduler can start the
        # publication: one member bulk slot, held by the blocked turn.
        await_bulk, released, waiting, _ = self._bulk_gate(poll_probe=False)
        with patch.object(self.backend, "run_background_range_read", side_effect=await_bulk), \
                patch.object(self.backend, "background_range_capacity", return_value=1):
            blocked, blocked_fd, complete, complete_fd, payload = self._open_blocked_and_complete(
                await_bulk, waiting)
            self.assertTrue(complete.background_finished.wait(timeout=3))
            self.assertTrue(complete.finalized)
            self.assertFalse(blocked.prefetch_complete)
            released.set()
            self.assertTrue(blocked.background_finished.wait(timeout=5))
            self.fs.release("/complete.bin", complete_fd)
            self.fs.release("/blocked.bin", blocked_fd)
        self.assertEqual((self.cache_dir / "complete.bin").read_bytes(), payload)
        self.assertEqual((self.cache_dir / "blocked.bin").read_bytes(), payload)

    def test_busy_workers_yield_to_a_queued_publication_on_their_own_member(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        await_bulk, released, waiting, reasons = self._bulk_gate()
        with patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
            blocked, blocked_fd, complete, complete_fd, payload = self._open_blocked_and_complete(
                await_bulk, waiting)
            self.assertTrue(complete.background_finished.wait(timeout=5))
            self.assertTrue(complete.finalized)
            self.assertTrue(reasons)
            self.assertFalse(blocked.prefetch_complete)
            released.set()
            self.assertTrue(blocked.background_finished.wait(timeout=5))
            self.fs.release("/complete.bin", complete_fd)
            self.fs.release("/blocked.bin", blocked_fd)
        self.assertEqual((self.cache_dir / "complete.bin").read_bytes(), payload)
        self.assertEqual((self.cache_dir / "blocked.bin").read_bytes(), payload)

    def test_worker_yields_when_the_pools_second_worker_could_not_start(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=2)
        other = SlowRangeLocalBackend("other", str(self.backend_dir), range_delay=0.0)
        payload = os.urandom(256 * 1024)
        for name in ("blocked.bin", "free.bin"):
            (self.backend_dir / name).write_bytes(payload)
        await_bulk, released, waiting, reasons = self._bulk_gate()
        start, started = self._fail_worker_starts(after=1)

        def select(path):
            backend = other if path == "/free.bin" else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "run_background_range_read", side_effect=await_bulk), \
                patch.object(threading.Thread, "start", start):
            blocked_fd = self.fs.open("/blocked.bin", os.O_RDONLY)
            blocked = self._session_for(blocked_fd)
            self.assertEqual(self.fs.read("/blocked.bin", 128 * 1024, 0, blocked_fd), payload[:128 * 1024])
            self.assertTrue(waiting.wait(timeout=3))
            free_fd = self.fs.open("/free.bin", os.O_RDONLY)
            free = self._session_for(free_fd)
            self.assertIs(free.backend, other)
            self.assertEqual(self.fs.read("/free.bin", 128 * 1024, 0, free_fd), payload[:128 * 1024])
            self.assertTrue(free.background_finished.wait(timeout=10))
            self.assertTrue(free.finalized)
            self.assertGreater(len(started), 1)
            self.assertEqual(manager._download_pool.snapshot()[0], 1)
            self.assertTrue(reasons)
            self.assertFalse(blocked.prefetch_complete)
            released.set()
            self.assertTrue(blocked.background_finished.wait(timeout=10))
            self.fs.release("/free.bin", free_fd)
            self.fs.release("/blocked.bin", blocked_fd)
        self.assertEqual((self.cache_dir / "free.bin").read_bytes(), payload)
        self.assertEqual((self.cache_dir / "blocked.bin").read_bytes(), payload)

    def test_concurrent_last_closes_without_workers_respect_explicit_limit(self):
        self._check_concurrent_last_closes_without_workers(limit=1, slots=1)

    def test_concurrent_last_closes_without_workers_respect_automatic_limit(self):
        self._check_concurrent_last_closes_without_workers(limit=None, slots=2)

    def _check_concurrent_last_closes_without_workers(self, limit, slots):
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        manager.update_download_limits(max_download_workers=limit)
        start, attempted_workers = self._fail_worker_starts(after=0)
        real_finalize = manager._finalize_streaming_session
        paused = {f"/{index}.bin": threading.Event() for index in range(slots)}
        resume = threading.Event()

        def finalize(session):
            if session.canonical_path in paused:
                paused[session.canonical_path].set()
                resume.wait(timeout=10)
            return real_finalize(session)

        files = []
        with patch.object(threading.Thread, "start", start), \
                patch.object(self.backend, "background_range_capacity", return_value=1), \
                patch.object(manager, "_finalize_streaming_session", side_effect=finalize):
            for index in range(slots + 1):
                payload = os.urandom(8192)
                path = f"/{index}.bin"
                (self.backend_dir / path[1:]).write_bytes(payload)
                fd = self.fs.open(path, os.O_RDONLY)
                session = self._session_for(fd)
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                self.assertTrue(session.prefetch_complete)
                files.append((path, fd, session))
            self.assertEqual(pool.snapshot(), (0, 0, slots + 1))

            closers = []
            with patch.object(self.backend, "stat", wraps=self.backend.stat) as stat:
                try:
                    for path, fd, _ in files[:-1]:
                        closer = threading.Thread(target=self.fs.release, args=(path, fd), daemon=True)
                        closer.start()
                        closers.append(closer)
                        self.assertTrue(paused[path].wait(timeout=3), path)
                    path, fd, pending = files[-1]
                    self.fs.release(path, fd)
                    self.assertFalse(pending.finalized)
                    self.assertEqual(pool.snapshot(), (0, slots, 1))
                    self.assertIsNone(pool.take_unstaffed())
                finally:
                    resume.set()
                    for closer in closers:
                        closer.join(timeout=5)
                stat.assert_not_called()
            self.assertTrue(all(not closer.is_alive() for closer in closers))
        self.assertTrue(attempted_workers)
        self.assertTrue(all(worker.ident is None for worker in attempted_workers))
        for path, _, session in files:
            self.assertTrue(session.finalized, path)
            self.assertTrue(session.background_finished.is_set(), path)
            self.assertEqual(session.io_fd, -1, path)
            self.assertFalse((self.cache_dir / path[1:]).exists(), path)
        self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], slots + 1)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertEqual(pool.snapshot(), (0, 0, 0))

    def test_cancel_reports_a_partial_unlink_failure_after_detaching(self):
        manager = self.fs._streaming_manager
        self.backend.worker_gate = threading.Event()
        session = self._open_retained_fill("retained.bin", b"x" * (384 * 1024))
        partial = session.partial_cache_path
        unlink = Path.unlink

        def fail_unlink(path, *args, **kwargs):
            if path == partial:
                raise PermissionError(errno.EACCES, "Permission denied", path)
            return unlink(path, *args, **kwargs)

        command = json.dumps({"command": "downloads.cancel", "id": session.session_id})
        with patch.object(Path, "unlink", fail_unlink), self.assertLogs(manager.logger, "WARNING") as logged:
            outcome = manager._handle_control_request(command)

        self.assertEqual(outcome, {
            "id": session.session_id,
            "result": "cleanup-failed",
            "reason": f"could not remove partial cache file {str(partial)!r}: Permission denied",
        })
        self.assertIn(str(partial), "\n".join(logged.output))
        self.assertTrue(session.detached)
        self.assertTrue(session.stop_requested)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertEqual(manager._handle_control_request(command), {
            "id": session.session_id, "result": "not-found",
        })
        self.backend.worker_gate.set()
        self.assertTrue(session.background_finished.wait(timeout=3))
        self.assertTrue(partial.exists())
        self.assertFalse((self.cache_dir / "retained.bin").exists())

        self._remake_fs()
        self.assertFalse(partial.exists())

    def test_stalled_publication_does_not_hold_the_members_range_slot(self):
        manager = self.fs._streaming_manager
        real_finalize = manager._finalize_streaming_session
        paused = threading.Event()
        resume = threading.Event()
        self.addCleanup(resume.set)

        def finalize(session):
            if session.canonical_path == "/publishing.bin":
                paused.set()
                resume.wait(timeout=10)
            return real_finalize(session)

        publishing_payload = os.urandom(64 * 1024)
        (self.backend_dir / "publishing.bin").write_bytes(publishing_payload)
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "reading.bin").write_bytes(payload)
        with patch.object(self.backend, "background_range_capacity", return_value=1), \
                patch.object(manager, "_finalize_streaming_session", side_effect=finalize):
            publishing_fd = self.fs.open("/publishing.bin", os.O_RDONLY)
            publishing = self._session_for(publishing_fd)
            # One chunk read; the worker fetches the last one and moves
            # on to publication, which stalls.
            self.assertEqual(self.fs.read("/publishing.bin", 32 * 1024, 0, publishing_fd),
                             publishing_payload[:32 * 1024])
            self.assertTrue(paused.wait(timeout=3))
            try:
                reading_fd = self.fs.open("/reading.bin", os.O_RDONLY)
                reading = self._session_for(reading_fd)
                self.assertEqual(self.fs.read("/reading.bin", 128 * 1024, 0, reading_fd), payload[:128 * 1024])
                self.assertTrue(reading.background_finished.wait(timeout=5))
                self.assertTrue(reading.finalized)
                self.assertFalse(publishing.finalized)
            finally:
                resume.set()
            self.assertTrue(publishing.background_finished.wait(timeout=3))
            self.fs.release("/reading.bin", reading_fd)
            self.fs.release("/publishing.bin", publishing_fd)
        self.assertEqual((self.cache_dir / "publishing.bin").read_bytes(), publishing_payload)
        self.assertEqual((self.cache_dir / "reading.bin").read_bytes(), payload)

    def test_publications_arriving_faster_than_drained_do_not_starve_range_reads(self):
        class Fake:
            """A queued session as the pool sees it; hashed by identity."""

            def __init__(self, name):
                self.canonical_path = name
                self.refcount = 0
                self.backend = SimpleNamespace(
                    name="member", io_capacity_scope=lambda: "member",
                    background_range_capacity=lambda: None,
                )

        pool = _DownloadPool(1, lambda session: None, self.fs.logger)
        ranged = Fake("/retained")
        taken = []
        with pool.condition:
            pool.ready[ranged] = (False, False)
            for index in range(ACTIVE_DOWNLOAD_BURST + 1):
                # One more publication is queued before every take.
                pool.ready[Fake(f"/published-{index}")] = (False, True)
                session = pool._take()
                taken.append(session)
                del pool.running[session]
        self.assertTrue(all(session is not ranged for session in taken[:-1]))
        self.assertIs(taken[-1], ranged)

    def test_automatic_workers_bound_blocked_confirmations_without_limiting_readers(self):
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        paths = [f"/confirm-{index}.bin" for index in range(12)]
        healthy_path = "/healthy.bin"
        payload = os.urandom(64 * 1024)
        for path in [*paths, healthy_path]:
            (self.backend_dir / path[1:]).write_bytes(payload)

        other = SlowRangeLocalBackend("healthy", str(self.backend_dir))
        gate = threading.Event()
        first_confirming = threading.Event()
        real_stat = self.backend.stat
        real_start = threading.Thread.start
        workers_started = []
        sessions = []

        def confirm(path):
            if threading.current_thread().name == "storage-prefetch-worker":
                first_confirming.set()
                gate.wait(timeout=15)
            return real_stat(path)

        def select(path):
            backend = other if path == healthy_path else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        def start(thread):
            if thread.name == "storage-prefetch-worker":
                workers_started.append(thread)
            return real_start(thread)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "background_range_capacity", return_value=1), \
                patch.object(self.backend, "stat", side_effect=confirm), \
                patch.object(self.backend, "copy_to_local", wraps=self.backend.copy_to_local) as copy, \
                patch.object(threading.Thread, "start", start):
            try:
                for index, path in enumerate(paths):
                    fd = self.fs.open(path, os.O_RDONLY)
                    session = self._session_for(fd)
                    sessions.append((path, fd, session))
                    # The first file completes on a ranged turn. The rest
                    # complete in their readers and queue for publication.
                    size = len(payload) // 2 if index == 0 else len(payload)
                    self.assertEqual(self.fs.read(path, size, 0, fd), payload[:size])
                    if index == 0:
                        self.assertTrue(first_confirming.wait(timeout=3))

                self.assertEqual(len(workers_started), 2)
                self.assertGreater(pool.snapshot()[2], 0)
                self.assertFalse(any(session.finalized for _, _, session in sessions))
                copy.assert_not_called()

                fd = self.fs.open(healthy_path, os.O_RDONLY)
                healthy = self._session_for(fd)
                size = len(payload) // 2
                self.assertEqual(self.fs.read(healthy_path, size, 0, fd), payload[:size])
                self.assertTrue(healthy.background_finished.wait(timeout=3))
                self.assertTrue(healthy.finalized)
                self.fs.release(healthy_path, fd)
                self.assertEqual(len(workers_started), 3)
            finally:
                gate.set()
            for path, fd, session in sessions:
                self.assertTrue(session.background_finished.wait(timeout=3), path)
                self.assertTrue(session.finalized, path)
                self.fs.release(path, fd)
                self.assertEqual((self.cache_dir / path[1:]).read_bytes(), payload)
        self.fs.destroy("/")
        self.assertEqual(pool.snapshot(), (0, 0, 0))

    def test_automatic_worker_can_publish_with_no_bulk_capacity(self):
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        path = "/publish-without-bulk.bin"
        (self.backend_dir / path[1:]).write_bytes(payload)
        with patch.object(self.backend, "background_range_capacity", return_value=0):
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            self.assertTrue(session.background_finished.wait(timeout=3))
            self.assertTrue(session.finalized)
            self.assertEqual(manager._download_pool.snapshot(), (1, 0, 0))
            self.fs.release(path, fd)

    def test_take_checks_capacity_only_until_each_priority_has_a_choice(self):
        checks = []

        class Fake:
            def __init__(self, name):
                self.canonical_path = name
                self.refcount = 0
                self.backend = SimpleNamespace(
                    name="member", io_capacity_scope=lambda: "member",
                    background_range_capacity=lambda: checks.append(name),
                )

        pool = _DownloadPool(1, lambda session: None, self.fs.logger)
        with pool.condition:
            for index in range(3):
                pool.ready[Fake(f"/active-{index}")] = (True, False)
                pool.ready[Fake(f"/retained-{index}")] = (False, False)
            publication = Fake("/published")
            pool.ready[publication] = (False, True)
            # Only _take's own scan: the contention refresh after a take
            # checks every queued session by design (_eligible).
            with patch.object(pool, "_refresh_contention"):
                self.assertIs(pool._take(), publication)
        self.assertEqual(checks, ["/active-0", "/retained-0"])

    def _bulk_gated_stat(self, gate, applies):
        """A stat that waits on gate when called as a bulk request and applies()."""
        real_stat = self.backend.stat
        bulk_calls = []

        def stat(path):
            if not is_interactive_request() and applies():
                bulk_calls.append(path)
                gate.wait(timeout=10)
            return real_stat(path)

        return stat, bulk_calls

    def test_confirming_stat_on_a_worker_cannot_wedge_the_pool(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        other = SlowRangeLocalBackend("other", str(self.backend_dir), range_delay=0.0)
        payload = os.urandom(64 * 1024)
        for name in ("gated.bin", "free.bin"):
            (self.backend_dir / name).write_bytes(payload)
        gate = threading.Event()
        self.addCleanup(gate.set)
        # Like sync holding every bulk channel: a bulk stat from a download
        # worker would wait for the whole test.
        stat, bulk_calls = self._bulk_gated_stat(
            gate, lambda: threading.current_thread().name.startswith("storage-prefetch-"))

        def select(path):
            backend = other if path == "/free.bin" else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "stat", side_effect=stat):
            gated_fd = self.fs.open("/gated.bin", os.O_RDONLY)
            gated = self._session_for(gated_fd)
            # One chunk read; the worker fetches the rest, then finalizes.
            self.assertEqual(self.fs.read("/gated.bin", 32 * 1024, 0, gated_fd), payload[:32 * 1024])
            self.assertTrue(gated.background_finished.wait(timeout=5))
            self.assertTrue(gated.finalized)
            free_fd = self.fs.open("/free.bin", os.O_RDONLY)
            free = self._session_for(free_fd)
            self.assertEqual(self.fs.read("/free.bin", 32 * 1024, 0, free_fd), payload[:32 * 1024])
            self.assertTrue(free.background_finished.wait(timeout=5))
            self.assertTrue(free.finalized)
            self.assertEqual(bulk_calls, [])
            self.fs.release("/free.bin", free_fd)
            self.fs.release("/gated.bin", gated_fd)
        self.assertEqual((self.cache_dir / "gated.bin").read_bytes(), payload)

    def test_inline_publication_makes_no_member_stat_and_discards(self):
        start, _ = self._fail_worker_starts(after=0)
        payload = os.urandom(8192)
        (self.backend_dir / "inline.bin").write_bytes(payload)
        real_stat = self.backend.stat
        armed = threading.Event()
        stats = []

        def stat(path):
            if armed.is_set():
                stats.append(path)
            return real_stat(path)

        with patch.object(threading.Thread, "start", start), \
                patch.object(self.backend, "stat", side_effect=stat):
            fd = self.fs.open("/inline.bin", os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read("/inline.bin", len(payload), 0, fd), payload)
            armed.set()
            self.fs.release("/inline.bin", fd)
        # The member could be stat'ed, but an inline publication does not.
        self.assertEqual(stats, [])
        self.assertTrue(session.finalized)
        self.assertEqual(session.io_fd, -1)
        self.assertFalse((self.cache_dir / "inline.bin").exists())
        self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], 1)
        # The next open (with workers) fetches the file again.
        with patch.object(self.backend, "read_file", wraps=self.backend.read_file) as read:
            fd = self.fs.open("/inline.bin", os.O_RDONLY)
            again = self._session_for(fd)
            self.assertEqual(self.fs.read("/inline.bin", len(payload), 0, fd), payload)
            self.assertTrue(again.background_finished.wait(timeout=5))
            self.fs.release("/inline.bin", fd)
        self.assertTrue(read.called)
        self.assertEqual((self.cache_dir / "inline.bin").read_bytes(), payload)

    def test_inline_publication_without_a_token_discards(self):
        start, _ = self._fail_worker_starts(after=0)
        name = "inline-tokenless.bin"
        path = "/" + name
        payload = b"x" * 8192
        (self.backend_dir / name).write_bytes(payload)
        with patch.object(threading.Thread, "start", start), \
                patch.object(self.backend, "stat", return_value=SimpleNamespace(st_size=len(payload))):
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            with patch.object(self.backend, "stat",
                              side_effect=AssertionError("inline member stat")) as confirm:
                self.fs.release(path, fd)
            confirm.assert_not_called()
        self.assertTrue(session.finalized)
        self.assertFalse((self.cache_dir / name).exists())
        self.assertFalse(session.partial_cache_path.exists())
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], 1)

    def test_tokenless_worker_discards_when_publication_wait_expires(self):
        name = "expired-tokenless.bin"
        path = "/" + name
        payload = b"x" * 8192
        (self.backend_dir / name).write_bytes(payload)
        reasons = []

        def stat(_path):
            probe = current_interactive_cancel_probe()
            if probe is not None:
                reason = probe(object(), 1.0)
                reasons.append(reason)
                raise BulkCapacityCancelled(reason)
            return SimpleNamespace(st_size=len(payload))

        with patch.object(self.backend, "stat", side_effect=stat), \
                patch.object(self.backend, "interactive_wait_budget", return_value=1.0):
            fd = self.fs.open(path, os.O_RDONLY)
            try:
                session = self._session_for(fd)
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                self.assertTrue(session.background_finished.wait(timeout=5))
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            finally:
                self.fs.release(path, fd)
        self.assertEqual(reasons, ["streaming publication's channel wait budget"])
        self.assertTrue(session.confirmation_timed_out)
        self.assertFalse((self.cache_dir / name).exists())
        self.assertFalse(session.partial_cache_path.exists())
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], 1)

    def test_destroy_during_tokenless_confirmation_discards_the_candidate(self):
        manager = self.fs._streaming_manager
        name = "destroy-tokenless.bin"
        path = "/" + name
        payload = b"x" * 8192
        (self.backend_dir / name).write_bytes(payload)
        confirmed = threading.Event()
        finish = threading.Event()
        confirm = manager._confirm_publication

        def confirm_after_destroy(session, io_fd):
            result = confirm(session, io_fd)
            confirmed.set()
            if not finish.wait(timeout=5):
                raise AssertionError("destroy did not release confirmation")
            return result

        with patch.object(self.backend, "stat", return_value=SimpleNamespace(st_size=len(payload))), \
                patch.object(manager, "_confirm_publication", side_effect=confirm_after_destroy):
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            shutdown = threading.Thread(target=manager.destroy)
            try:
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                self.assertTrue(confirmed.wait(timeout=5))
                shutdown.start()
                self.assertTrue(self._wait_for(lambda: manager._destroying, timeout=3))
                finish.set()
                shutdown.join(timeout=5)
                self.assertFalse(shutdown.is_alive())
                self.assertTrue(session.background_finished.wait(timeout=5))
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
            finally:
                finish.set()
                self.fs.release(path, fd)
                if shutdown.ident is not None:
                    shutdown.join(timeout=5)
        self.assertFalse((self.cache_dir / name).exists())
        self.assertFalse(session.partial_cache_path.exists())

    def test_tokenless_worker_installs_with_only_confirmed_permissions(self):
        import stat
        name = "worker-tokenless.bin"
        path = "/" + name
        payload = b"x" * 8192
        (self.backend_dir / name).write_bytes(payload)
        probe = SimpleNamespace(st_size=len(payload), st_mode=stat.S_IFREG | 0o644)
        after = SimpleNamespace(st_size=len(payload))
        with patch.object(self.backend, "stat", side_effect=[probe, after]) as member_stat:
            fd = self.fs.open(path, os.O_RDONLY)
            try:
                session = self._session_for(fd)
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                self.assertTrue(session.background_finished.wait(timeout=5))
            finally:
                self.fs.release(path, fd)
        self.assertEqual(member_stat.call_count, 2)
        cached = self.cache_dir / name
        self.assertEqual(cached.read_bytes(), payload)
        self.assertEqual(self.fs.getattr(path)["st_mode"] & 0o222, 0)
        check = self.fs._member_checks.get(path)
        self.assertTrue(check is None or not check.members)

    def test_retained_fill_whose_version_changed_releases_its_charge(self):
        manager = self.fs._streaming_manager
        self.backend.worker_gate = threading.Event()
        real_stat = self.backend.stat

        def stat(path):
            st = real_stat(path)
            if not threading.current_thread().name.startswith("storage-prefetch-"):
                return st
            # The confirming stat sees a newer version (one second later).
            fields = {key: getattr(st, key) for key in (
                "st_mode", "st_uid", "st_gid", "st_nlink", "st_size", "st_atime", "st_ctime",
                "st_atime_ns")}
            fields.update(st_mtime=st.st_mtime + 1, st_mtime_ns=st.st_mtime_ns + 1_000_000_000)
            return SimpleNamespace(**fields)

        with patch.object(self.backend, "stat", side_effect=stat):
            retained = self._open_retained_fill("changed.bin", os.urandom(256 * 1024))
            self.backend.worker_gate.set()
            self.assertTrue(retained.background_finished.wait(timeout=5))
        stats = self.fs._streaming_stats_snapshot()
        self.assertEqual(stats.get("streaming_member_changed_discards"), 1)
        self.assertFalse([key for key in stats if key.startswith("streaming_retained_")
                          and key.endswith("_cancellations")])
        self.assertTrue(retained.detached)
        self.assertEqual(retained.io_fd, -1)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertFalse((self.cache_dir / "changed.bin").exists())
        self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
        self.assertEqual(self.fs.cache_manager.get_total_cache_size(), 0)

    def test_bulk_timeout_after_readers_complete_the_file_is_not_an_error(self):
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "raced.bin").write_bytes(payload)
        waiting = threading.Event()
        completed = threading.Event()
        self.addCleanup(completed.set)

        def timed_out(_path, _fetch):
            waiting.set()
            # Paused between the timeout and its handling while the reader
            # fetches the last byte.
            completed.wait(timeout=10)
            raise BulkCapacityTimeout("no bulk SFTP capacity came free")

        with patch.object(self.backend, "run_background_range_read", side_effect=timed_out):
            fd = self.fs.open("/raced.bin", os.O_RDONLY)
            session = self._session_for(fd)
            self.assertEqual(self.fs.read("/raced.bin", 32 * 1024, 0, fd), payload[:32 * 1024])
            self.assertTrue(waiting.wait(timeout=3))
            self.assertEqual(self.fs.read("/raced.bin", 32 * 1024, 32 * 1024, fd), payload[32 * 1024:])
            self.assertTrue(session.prefetch_complete)
            completed.set()
            self.assertTrue(session.background_finished.wait(timeout=5))
            self.assertIsNone(session.error)
            self.assertTrue(session.finalized)
            self.fs.release("/raced.bin", fd)
        self.assertEqual((self.cache_dir / "raced.bin").read_bytes(), payload)

    def test_background_bytes_are_written_after_the_member_channel_is_returned(self):
        manager = self.fs._streaming_manager
        state = {"held": False}
        writes = []
        real_write = manager._write_session_bytes

        def lease(_path, fetch):
            state["held"] = True
            try:
                return fetch()
            finally:
                state["held"] = False

        def write(session, offset, data):
            if threading.current_thread().name.startswith("storage-prefetch-"):
                writes.append(state["held"])
            return real_write(session, offset, data)

        payload = os.urandom(128 * 1024)
        (self.backend_dir / "lease.bin").write_bytes(payload)
        with patch.object(self.backend, "run_background_range_read", side_effect=lease), \
                patch.object(manager, "_write_session_bytes", side_effect=write):
            fd = self.fs.open("/lease.bin", os.O_RDONLY)
            session = self._session_for(fd)
            # Half the file: consumed, so the worker fetches the rest.
            self.assertEqual(self.fs.read("/lease.bin", 64 * 1024, 0, fd), payload[:64 * 1024])
            self.assertTrue(session.readers_consumed)
            self.assertTrue(session.background_finished.wait(timeout=5))
            self.fs.release("/lease.bin", fd)
        self.assertTrue(writes)
        self.assertEqual(set(writes), {False})
        self.assertEqual((self.cache_dir / "lease.bin").read_bytes(), payload)

    def test_retained_fill_whose_turn_raises_is_not_stranded(self):
        manager = self.fs._streaming_manager
        self.backend.worker_gate = threading.Event()
        raise_now = threading.Event()
        real_probe = manager._bulk_wait_probe

        def probe(session):
            # Outside every handler in _run_download_turn: the turn raises
            # into the pool.
            if raise_now.is_set():
                raise RuntimeError("unexpected turn failure")
            return real_probe(session)

        with patch.object(manager, "_bulk_wait_probe", side_effect=probe):
            retained = self._open_retained_fill("raises.bin", os.urandom(384 * 1024))
            raise_now.set()
            self.backend.worker_gate.set()
            self.assertTrue(retained.background_finished.wait(timeout=5))
        self.assertIsNotNone(retained.error)
        self.assertTrue(retained.detached)
        self.assertEqual(retained.io_fd, -1)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertTrue(self._wait_for(lambda: manager._download_pool.snapshot()[1:] == (0, 0)))

    INVALID_DOWNLOAD_LIMITS = (
        {"max_streaming_sessions": 0},
        {"max_streaming_sessions": 1025},
        {"max_download_workers": 0},
        {"max_retained_streaming_sessions": -1},
        {"max_retained_streaming_sessions": 1025},
        {"max_download_workers": True},
        {"max_streaming_sessions": 2.0},
        {"max_streaming_sessions": "2"},
        {"max_streaming_sessions": None},
        {"max_parallel_downloads": 2},
    )

    def test_invalid_download_limits_are_rejected(self):
        manager = self.fs._streaming_manager
        before = manager.download_limits()
        for limits in self.INVALID_DOWNLOAD_LIMITS:
            with self.subTest(limits=limits):
                with self.assertRaises(ValueError):
                    validate_download_limits(limits)
                with self.assertRaises(ValueError):
                    manager.update_download_limits(**limits)
                self.assertEqual(manager.download_limits(), before)
        for limits in ({"max_download_workers": None}, {"max_download_workers": 33}):
            with self.subTest(limits=limits):
                validate_download_limits(limits)

    def _channel_busy_stat(self, busy, applies=lambda path: True):
        """A stat whose interactive requests find the member's one channel taken.

        Like the SSH pool: while busy is set the request waits, polling the
        interactive wait probe and ending with BulkCapacityCancelled when it
        gives a reason; with no probe it waits (as for the connect
        deadline) until busy clears.
        """
        real_stat = self.backend.stat
        reasons = []

        def stat(path):
            if is_interactive_request() and applies(path):
                probe = current_interactive_cancel_probe()
                token, started = object(), time.monotonic()
                deadline = started + 10
                while busy.is_set() and time.monotonic() < deadline:
                    reason = probe(token, time.monotonic() - started) if probe else None
                    if reason:
                        reasons.append(reason)
                        raise BulkCapacityCancelled(reason)
                    time.sleep(0.02)
            return real_stat(path)

        return stat, reasons

    def test_confirmation_waiting_for_a_channel_yields_the_worker(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        other = SlowRangeLocalBackend("other", str(self.backend_dir), range_delay=0.0)
        payload = os.urandom(64 * 1024)
        for name in ("waiting.bin", "free.bin"):
            (self.backend_dir / name).write_bytes(payload)
        busy = threading.Event()
        self.addCleanup(busy.clear)
        stat, reasons = self._channel_busy_stat(busy, lambda path: path == "/waiting.bin")

        def select(path):
            backend = other if path == "/free.bin" else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "stat", side_effect=stat):
            waiting_fd = self.fs.open("/waiting.bin", os.O_RDONLY)
            waiting = self._session_for(waiting_fd)
            busy.set()
            # The whole file by the reader; the worker's turn publishes,
            # and its confirming stat finds the channel taken.
            self.assertEqual(self.fs.read("/waiting.bin", len(payload), 0, waiting_fd), payload)
            free_fd = self.fs.open("/free.bin", os.O_RDONLY)
            free = self._session_for(free_fd)
            self.assertEqual(self.fs.read("/free.bin", 32 * 1024, 0, free_fd), payload[:32 * 1024])
            self.assertTrue(free.background_finished.wait(timeout=5))
            self.assertTrue(free.finalized)
            self.assertTrue(reasons)
            self.assertFalse(waiting.finalized)
            busy.clear()
            self.assertTrue(waiting.background_finished.wait(timeout=5))
            self.assertTrue(waiting.finalized)
            self.fs.release("/free.bin", free_fd)
            self.fs.release("/waiting.bin", waiting_fd)
        self.assertEqual((self.cache_dir / "waiting.bin").read_bytes(), payload)

    def test_yielded_confirmation_is_not_held_by_the_members_bulk_ceiling(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=2)
        other = SlowRangeLocalBackend("other", str(self.backend_dir), range_delay=0.0)
        payload = os.urandom(64 * 1024)
        for name in ("bulk.bin", "confirming.bin", "free.bin"):
            (self.backend_dir / name).write_bytes(payload)
        busy = threading.Event()
        self.addCleanup(busy.clear)
        stat, reasons = self._channel_busy_stat(busy, lambda path: path == "/confirming.bin")
        await_bulk, released, waiting, _ = self._bulk_gate(poll_probe=False)

        def select(path):
            backend = other if path == "/free.bin" else self.backend
            st = backend.stat(path)
            return StreamSource(backend, st, st.st_size)

        with patch.object(manager, "select_stream_source", side_effect=select), \
                patch.object(self.backend, "stat", side_effect=stat), \
                patch.object(self.backend, "background_range_capacity", return_value=1), \
                patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
            # One worker holds the member's only bulk slot, and keeps it.
            bulk_fd = self.fs.open("/bulk.bin", os.O_RDONLY)
            self.assertEqual(self.fs.read("/bulk.bin", 32 * 1024, 0, bulk_fd), payload[:32 * 1024])
            self.assertTrue(waiting.wait(timeout=3))
            # The other publishes a complete file; its confirmation waits
            # for a channel and yields to a file on another member.
            confirming_fd = self.fs.open("/confirming.bin", os.O_RDONLY)
            confirming = self._session_for(confirming_fd)
            busy.set()
            self.assertEqual(self.fs.read("/confirming.bin", len(payload), 0, confirming_fd), payload)
            free_fd = self.fs.open("/free.bin", os.O_RDONLY)
            free = self._session_for(free_fd)
            self.assertEqual(self.fs.read("/free.bin", 32 * 1024, 0, free_fd), payload[:32 * 1024])
            self.assertTrue(free.background_finished.wait(timeout=5))
            self.assertTrue(reasons)
            self.assertFalse(confirming.finalized)
            # The interactive reserve frees while bulk stays saturated.
            busy.clear()
            self.assertTrue(confirming.background_finished.wait(timeout=5))
            self.assertTrue(confirming.finalized)
            self.assertFalse(released.is_set())
            released.set()
            for path, fd in (("/free.bin", free_fd), ("/confirming.bin", confirming_fd),
                             ("/bulk.bin", bulk_fd)):
                self.fs.release(path, fd)
        self.assertEqual((self.cache_dir / "confirming.bin").read_bytes(), payload)

    def test_stop_during_a_confirmation_wait_cleans_up_the_session(self):
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "unmounting.bin").write_bytes(payload)
        busy = threading.Event()
        self.addCleanup(busy.clear)
        stat, reasons = self._channel_busy_stat(busy)
        real_finalize = self.fs._streaming_manager._finalize_streaming_session
        confirming = threading.Event()

        def finalize(session):
            confirming.set()
            return real_finalize(session)

        with patch.object(self.backend, "stat", side_effect=stat), \
                patch.object(self.fs._streaming_manager, "_finalize_streaming_session", side_effect=finalize):
            fd = self.fs.open("/unmounting.bin", os.O_RDONLY)
            session = self._session_for(fd)
            busy.set()
            self.assertEqual(self.fs.read("/unmounting.bin", len(payload), 0, fd), payload)
            self.fs.release("/unmounting.bin", fd)
            self.assertTrue(confirming.wait(timeout=3))
            # Unmount while the worker's confirmation waits for a channel.
            stopper = threading.Thread(target=self.fs.destroy, args=("/",), daemon=True)
            stopper.start()
            stopper.join(timeout=10)
            self.assertFalse(stopper.is_alive(), "destroy did not finish")
        # The stop ends the wait (its reason is the session, not a yield).
        self.assertTrue(session.background_finished.wait(timeout=3))
        self.assertEqual(reasons[-1:], ["streaming session"])
        self.assertEqual(session.io_fd, -1)
        self.assertFalse(session.finalized)
        self.assertFalse((self.cache_dir / "unmounting.bin").exists())

    def test_repeated_short_previews_do_not_query_unrelated_cache_extents(self):
        cache = self.fs.cache_manager
        block = cache.block_size
        for index in range(2048):
            (self.cache_dir / f"cached-{index}.bin").write_bytes(b"c")
        cache.mark_cache_size_dirty()
        original_size = cache.get_total_cache_size()
        cache.max_size_bytes = original_size + block
        chunk = self.fs._streaming_chunk_size
        preview_size = min(block, chunk // 2)
        payload = b"p" * (4 * chunk)
        for index in range(4):
            (self.backend_dir / f"preview-{index}.bin").write_bytes(payload)

        with patch.object(cache, "_scan_total_cache_size", wraps=cache._scan_total_cache_size) as scans, \
                patch.object(cache, "_path_data_bytes", wraps=cache._path_data_bytes) as extents:
            for index in range(4):
                path = f"/preview-{index}.bin"
                fd = self.fs.open(path, os.O_RDONLY)
                try:
                    session = self._session_for(fd)
                    self.assertEqual(self.fs.read(path, preview_size, 0, fd), payload[:preview_size])
                    self.assertEqual(session.available_ranges, [(0, preview_size)])
                finally:
                    self.fs.release(path, fd)
                self.assertTrue(session.detached)
                self.assertEqual(session.io_fd, -1)

            self.assertEqual(cache.get_total_cache_size(), original_size)
            self.assertEqual((scans.call_count, extents.call_count), (0, 0))

    @contextmanager
    def _simulate_partial_extent_fallback(self, session):
        cache = self.fs.cache_manager
        block = cache.block_size
        partial = session.partial_cache_path
        st = os.fstat(session.io_fd)
        # Model external xattr sectors on filesystems where st_blocks
        # includes them. The sparse session carries a real stream xattr.
        self.assertTrue(os.getxattr(session.io_fd, self.fs._STREAM_STATE_XATTR))
        allocated = SimpleNamespace(st_dev=st.st_dev, st_ino=st.st_ino, st_size=st.st_size,
                                    st_nlink=st.st_nlink, st_blocks=block // 512)
        extent_ranges = cache._extent_ranges
        extents_available = threading.Event()

        def unsupported_for_partial(real_fd, start, end):
            inode = os.fstat(real_fd)
            if not extents_available.is_set() and (inode.st_dev, inode.st_ino) == (st.st_dev, st.st_ino):
                raise OSError(errno.ENOTSUP, "injected unsupported extent probe")
            return extent_ranges(real_fd, start, end)

        def scan_stat(path):
            current = regular_file_stat(path)
            if path == partial and current is not None:
                return allocated
            return current

        with patch("storage.cache.regular_file_stat", side_effect=scan_stat), \
                patch.object(cache, "_extent_ranges", side_effect=unsupported_for_partial):
            yield extents_available

    def test_cancelled_untracked_partial_releases_the_scan_fallback_charge(self):
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = block
        payload = os.urandom(block)
        path = "/no-extents.bin"
        next_path = "/fits-after-close.bin"
        (self.backend_dir / path[1:]).write_bytes(payload)
        (self.backend_dir / next_path[1:]).write_bytes(payload)
        fd = self.fs.open(path, os.O_RDONLY)
        session = self._session_for(fd)
        held = self.fs.open(path, os.O_RDONLY)
        self.assertIs(self._session_for(held), session)
        partial = session.partial_cache_path
        io_fd = session.io_fd
        closing, resume = threading.Event(), threading.Event()
        close = cache.close_streaming_fd

        def held_close(real_fd):
            if real_fd == io_fd:
                closing.set()
                self.assertTrue(resume.wait(timeout=5))
            close(real_fd)

        with self._simulate_partial_extent_fallback(session):
            cache.mark_cache_size_dirty()
            self.assertEqual(cache.get_total_cache_size(), block)
            self.assertEqual(self.fs.read(path, block, 0, fd), payload)
            self.assertTrue(session.cache_full)
            self.assertNotIn(io_fd, cache._streaming_fds)
            self.fs.release(path, fd)
            self.assertTrue(partial.exists())
            self.assertEqual(cache.get_total_cache_size(), block)
            with patch.object(cache, "close_streaming_fd", side_effect=held_close), \
                    patch.object(self.fs, "_streaming_reads", False), ThreadPoolExecutor(max_workers=1) as calls:
                release = calls.submit(self.fs.release, path, held)
                try:
                    self.assertTrue(closing.wait(timeout=3))
                    self.assertFalse(partial.exists())
                    self.assertEqual(os.fstat(io_fd).st_nlink, 0)
                    for _ in range(2):
                        cache.mark_cache_size_dirty()
                        self.assertEqual(cache.get_total_cache_size(), block)
                    with self.assertRaises(FuseOSError) as full:
                        self.fs.open(next_path, os.O_RDONLY)
                    self.assertEqual(full.exception.errno, errno.ENOSPC)
                finally:
                    resume.set()
                release.result(timeout=5)
                self.assertEqual(self._read_whole(next_path, block), payload)
            self.assertEqual(session.io_fd, -1)
        self.assertEqual(cache.get_total_cache_size(), block)

    def test_first_extent_grant_replaces_the_scan_fallback_charge(self):
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = block
        payload = os.urandom(block)
        path = "/extents-return.bin"
        (self.backend_dir / path[1:]).write_bytes(payload)
        fd = self.fs.open(path, os.O_RDONLY)
        session = self._session_for(fd)
        try:
            with self._simulate_partial_extent_fallback(session) as extents_available:
                cache.mark_cache_size_dirty()
                self.assertEqual(cache.get_total_cache_size(), block)
                extents_available.set()
                self.assertEqual(self.fs.read(path, block, 0, fd), payload)
                self.assertEqual(session.available_ranges, [(0, block)])
                self.assertEqual(cache.get_total_cache_size(), block)
        finally:
            self.fs.release(path, fd)

    def test_cancelled_partial_keeps_its_charge_until_the_worker_releases_its_fd(self):
        block = self.fs.cache_manager.block_size
        chunk = max(32 * 1024, 2 * block)
        self._remake_fs(chunk_size=chunk)
        cache = self.fs.cache_manager
        cache.max_size_bytes = chunk + block
        payload = b"s" * (16 * chunk)
        path = "/held.bin"
        (self.backend_dir / "held.bin").write_bytes(payload)
        partial = self.cache_dir / "held.bin.storage.partial"
        self.backend.worker_gate = threading.Event()

        first = self.fs.open(path, os.O_RDONLY)
        second = self.fs.open(path, os.O_RDONLY)
        old = self._session_for(first)
        self.assertIs(self._session_for(second), old)
        self.assertEqual(self.fs.read(path, chunk, 0, first), payload[:chunk])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3))
        old_inode = partial.stat().st_ino
        self.fs.release(path, first)
        self.assertTrue(partial.exists())
        self.assertEqual(self.fs.read(path, block, 0, second), payload[:block])
        self.fs.release(path, second)
        self.assertFalse(partial.exists())
        self.assertGreaterEqual(old.io_fd, 0)
        self.assertEqual(cache.get_total_cache_size(), chunk)

        successor = self.fs.open(path, os.O_RDONLY)
        try:
            self.assertNotEqual(partial.stat().st_ino, old_inode)
            self.assertEqual(self.fs.read(path, block, chunk, successor), payload[chunk:chunk + block])
            self.assertEqual(cache.get_total_cache_size(), chunk + block)

            self.backend.worker_gate.set()
            self.assertTrue(old.background_finished.wait(timeout=3))
            self.assertEqual(old.io_fd, -1)
            self.assertTrue(partial.exists())
            self.assertEqual(cache.get_total_cache_size(), block)
        finally:
            self.backend.worker_gate.set()
            self.fs.release(path, successor)
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_replacing_a_named_orphan_releases_its_charge_before_the_next_read(self):
        block = self.fs.cache_manager.block_size
        chunk = max(32 * 1024, 2 * block)
        self._remake_fs(chunk_size=chunk)
        cache = self.fs.cache_manager
        cache.max_size_bytes = block
        payload = b"o" * (4 * chunk)
        path = "/orphan-accounting.bin"
        partial = self.cache_dir / "orphan-accounting.bin.storage.partial"
        (self.backend_dir / "orphan-accounting.bin").write_bytes(payload)
        first = self.fs.open(path, os.O_RDONLY)
        old = self._session_for(first)
        self.assertEqual(self.fs.read(path, block, 0, first), payload[:block])
        old_inode = partial.stat().st_ino

        real_unlink = Path.unlink

        def fail_partial_unlink(target, *args, **kwargs):
            if target == partial:
                raise PermissionError(errno.EACCES, "fixture leaves a named orphan")
            return real_unlink(target, *args, **kwargs)

        with patch.object(Path, "unlink", autospec=True, side_effect=fail_partial_unlink):
            self.fs.release(path, first)
        self.assertEqual(old.io_fd, -1)
        self.assertEqual(partial.stat().st_ino, old_inode)
        self.assertEqual(cache.get_total_cache_size(), block)
        self.assertFalse(cache._size_dirty)

        real_replace = os.replace
        real_lock = cache._lock
        accounting_lock_available = []
        dirty_at_unlock = []
        replacement_seen = False

        class ObserveCacheUnlock:
            def __enter__(self):
                return real_lock.__enter__()

            def __exit__(self, *exc):
                if replacement_seen and not dirty_at_unlock:
                    dirty_at_unlock.append(cache._size_dirty)
                return real_lock.__exit__(*exc)

        def probe_cache_lock():
            acquired = real_lock.acquire(blocking=False)
            if acquired:
                real_lock.release()
            accounting_lock_available.append(acquired)

        def replace(src, dst):
            nonlocal replacement_seen
            real_replace(src, dst)
            if dst == partial:
                # Probe from another thread because the lock is reentrant.
                # A concurrent grant cannot observe the rename with the old total.
                probe = threading.Thread(target=probe_cache_lock)
                probe.start()
                probe.join(timeout=3)
                replacement_seen = True

        with patch.object(cache, "_lock", ObserveCacheUnlock()), \
                patch("storage.streaming.os.replace", side_effect=replace):
            second = self.fs.open(path, os.O_RDONLY)
        try:
            self.assertEqual(accounting_lock_available, [False])
            self.assertEqual(dirty_at_unlock, [True])
            self.assertNotEqual(partial.stat().st_ino, old_inode)
            self.assertEqual(cache.get_total_cache_size(), 0)
            self.assertEqual(self.fs.read(path, block, 0, second), payload[:block])
            self.assertEqual(self._session_for(second).available_ranges, [(0, block)])
            self.assertEqual(cache.get_total_cache_size(), block)
        finally:
            self.fs.release(path, second)
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_destroy_landing_after_a_confirmation_yield_cleans_up(self):
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "yielding.bin").write_bytes(payload)
        busy = threading.Event()
        self.addCleanup(busy.clear)
        stat, _ = self._channel_busy_stat(busy)
        real_finish = manager._finish_background_session
        yielded = threading.Event()
        resume = threading.Event()
        self.addCleanup(resume.set)

        def finish(session):
            try:
                return real_finish(session)
            except _PublicationYielded:
                # Between the contention yield and the turn's requeue.
                yielded.set()
                resume.wait(timeout=10)
                raise

        def contended(_session):
            return lambda _token, _waited: "streaming publication yielded to other work"

        with patch.object(self.backend, "stat", side_effect=stat), \
                patch.object(manager, "_publication_wait_probe", side_effect=contended), \
                patch.object(manager, "_finish_background_session", side_effect=finish):
            fd = self.fs.open("/yielding.bin", os.O_RDONLY)
            session = self._session_for(fd)
            busy.set()
            self.assertEqual(self.fs.read("/yielding.bin", len(payload), 0, fd), payload)
            self.fs.release("/yielding.bin", fd)
            self.assertTrue(yielded.wait(timeout=3))
            # destroy's complete_too pass, with the pool already closing.
            with pool.condition:
                pool.closing = True
            with manager.prefetch_sessions_lock:
                manager._detach_for_destroy(session, complete_too=True)
            resume.set()
            self.assertTrue(session.background_finished.wait(timeout=3))
        self.assertEqual(session.io_fd, -1)
        self.assertFalse(session.finalized)
        self.assertFalse((self.cache_dir / "yielding.bin").exists())
        self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [])
        self.assertEqual(manager.list_download_sessions(), [])

    def test_same_member_confirmations_do_not_trade_the_worker(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        busy = threading.Event()
        self.addCleanup(busy.clear)
        stat, reasons = self._channel_busy_stat(busy)
        sessions = []
        with patch.object(self.backend, "stat", side_effect=stat), \
                patch.object(self.backend, "interactive_wait_budget", return_value=1.0):
            busy.set()
            for name in ("first-held.bin", "second-held.bin"):
                payload = os.urandom(64 * 1024)
                (self.backend_dir / name).write_bytes(payload)
                fd = self.fs.open("/" + name, os.O_RDONLY)
                sessions.append(self._session_for(fd))
                self.assertEqual(self.fs.read("/" + name, len(payload), 0, fd), payload)
                self.fs.release("/" + name, fd)
            for session in sessions:
                self.assertTrue(session.background_finished.wait(timeout=8))
        # Each waited out its own budget once; neither yielded to the other.
        self.assertEqual(reasons, ["streaming publication's channel wait budget"] * 2)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_unconfirmed_discards"], 2)
        for name in ("first-held.bin", "second-held.bin"):
            self.assertFalse((self.cache_dir / name).exists())

    @staticmethod
    def _probe_session(budget):
        backend = SimpleNamespace(name="backend", io_capacity_scope=lambda: "backend",
                                  interactive_wait_budget=lambda: budget)
        return SimpleNamespace(stop_requested=False, backend=backend,
                               confirmation_waited=0.0, confirmation_timed_out=False)

    def _with_contention(self, members):
        pool = self.fs._streaming_manager._download_pool
        with pool.condition:
            saved, pool.contended = pool.contended, frozenset(members)

        def restore():
            with pool.condition:
                pool.contended = saved

        self.addCleanup(restore)
        return pool

    def test_waiters_ignore_shared_capacity_and_yield_to_other_transports(self):
        manager = self.fs._streaming_manager
        session = self._probe_session(5.0)
        session.prefetch_complete = False
        session.error = None
        shared_scope = object()
        session.backend.io_capacity_scope = lambda: shared_scope
        pool = self._with_contention({shared_scope, (LOCAL_PUBLICATION, shared_scope)})
        confirmation = manager._publication_wait_probe(session)
        token = object()
        self.assertIsNone(confirmation(token, 1.0))

        pool.contended = frozenset({shared_scope})
        bulk, _restart = manager._bulk_wait_probe(session)
        with patch("storage.streaming.time.monotonic", side_effect=(0.0, 1.0, 2.0)):
            self.assertIsNone(bulk())
            self.assertIsNone(bulk())
            pool.contended = frozenset({object()})
            self.assertEqual(bulk(), "streaming turn yielded to other work")
        self.assertEqual(confirmation(token, 1.0), "streaming publication yielded to other work")

    def test_confirmation_wait_budget_is_not_reset_by_a_yield(self):
        manager = self.fs._streaming_manager
        pool = self._with_contention({"other"})
        session = self._probe_session(1.0)
        probe = manager._publication_wait_probe(session)
        acquisition = object()
        self.assertIsNone(probe(acquisition, 0.0))
        self.assertIsNone(probe(acquisition, 0.4))
        self.assertEqual(probe(acquisition, 0.6), "streaming publication yielded to other work")
        self.assertAlmostEqual(session.confirmation_waited, 0.6)
        # The requeued attempt (a new turn's probe) has 0.4 s left.
        probe = manager._publication_wait_probe(session)
        with pool.condition:
            pool.contended = frozenset()
        acquisition = object()
        self.assertIsNone(probe(acquisition, 0.0))
        self.assertIsNone(probe(acquisition, 0.3))
        self.assertEqual(probe(acquisition, 0.4), "streaming publication's channel wait budget")
        self.assertTrue(session.confirmation_timed_out)

    def test_late_polls_still_reach_the_yield_and_the_budget(self):
        manager = self.fs._streaming_manager
        self._with_contention({"other"})
        # Polls 0.3 s apart in one acquisition (a loaded host).
        probe = manager._publication_wait_probe(self._probe_session(10.0))
        acquisition = object()
        self.assertIsNone(probe(acquisition, 0.0))
        self.assertIsNone(probe(acquisition, 0.3))
        self.assertEqual(probe(acquisition, 0.6), "streaming publication yielded to other work")
        pool = self._with_contention(set())
        session = self._probe_session(1.0)
        probe = manager._publication_wait_probe(session)
        answers = [probe(acquisition, waited) for waited in (0.0, 0.3, 0.6, 0.9, 1.2)]
        self.assertEqual(answers, [None] * 4 + ["streaming publication's channel wait budget"])

    def test_a_granted_wait_is_charged_before_the_retry(self):
        manager = self.fs._streaming_manager
        self._with_contention(set())
        session = self._probe_session(1.0)
        probe = manager._publication_wait_probe(session)
        first = object()
        self.assertIsNone(probe(first, 0.0))
        self.assertIsNone(probe(first, 0.3))
        # The channel came free at 0.7 s, after the last poll; the grant
        # reports the whole wait, and cannot be refused.
        self.assertIsNone(probe(first, 0.7, granted=True))
        # The stat failed; the retry has the 0.3 s that is left.
        retry = object()
        self.assertIsNone(probe(retry, 0.0))
        self.assertIsNone(probe(retry, 0.2))
        self.assertEqual(probe(retry, 0.3), "streaming publication's channel wait budget")

    def test_confirmation_wait_budget_counts_only_time_spent_waiting(self):
        manager = self.fs._streaming_manager
        self._with_contention(set())
        session = self._probe_session(1.0)
        clock = [0.0]
        with patch("storage.streaming.time.monotonic", side_effect=lambda: clock[0]):
            probe = manager._publication_wait_probe(session)
            # A short wait, a channel, then the stat runs and fails (5 s
            # of wall time); the retry is a new acquisition.
            first = object()
            self.assertIsNone(probe(first, 0.0))
            self.assertIsNone(probe(first, 0.1))
            clock[0] = 5.0
            retry = object()
            self.assertIsNone(probe(retry, 0.0), "the stat's own time was charged as waiting")
            self.assertIsNone(probe(retry, 0.8))
            self.assertFalse(session.confirmation_timed_out)
            # 0.1 s + 0.9 s of waiting reach the budget.
            self.assertEqual(probe(retry, 0.9), "streaming publication's channel wait budget")

    def test_failed_rename_leaves_the_planted_partial_charged(self):
        cache = self.fs.cache_manager
        cache.max_size_bytes = 1024 * 1024
        payload = os.urandom(384 * 1024)
        (self.backend_dir / "planted.bin").write_bytes(payload)
        planted = self.cache_dir / "planted.bin.storage.partial"
        planted.write_bytes(b"p" * (128 * 1024))
        cache.mark_cache_size_dirty()
        real_replace = os.replace
        before = []

        def replace(src, dst):
            if ".storage-staging-" in str(src):
                before.append(cache.get_total_cache_size())
                raise OSError(errno.EIO, "simulated rename failure")
            return real_replace(src, dst)

        with patch("storage.streaming.os.replace", side_effect=replace):
            with self.assertRaises(FuseOSError) as failed:
                self.fs.open("/planted.bin", os.O_RDONLY)
        self.assertEqual(failed.exception.errno, errno.EIO)
        self.assertEqual(before, [128 * 1024])
        self.assertEqual(list(self.cache_dir.rglob("*.storage.partial")), [planted])
        self.assertEqual(cache.get_total_cache_size(), 128 * 1024)

    def test_offer_during_turn_failure_recovery_starts_no_second_turn(self):
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        self.backend.worker_gate = threading.Event()
        raise_now = threading.Event()
        real_probe = manager._bulk_wait_probe
        real_recover = pool.on_turn_failure
        seen = []

        def probe(session):
            if raise_now.is_set():
                raise RuntimeError("unexpected turn failure")
            return real_probe(session)

        def recover(session):
            # A reader's read offers the session between the exception and
            # the recovery.
            with session.lock:
                manager._schedule_background(session)
            with pool.condition:
                seen.append((session in pool.running, session in pool.ready))
            return real_recover(session)

        with patch.object(manager, "_bulk_wait_probe", side_effect=probe), \
                patch.object(pool, "on_turn_failure", recover):
            retained = self._open_retained_fill("recovering.bin", os.urandom(384 * 1024))
            raise_now.set()
            self.backend.worker_gate.set()
            self.assertTrue(retained.background_finished.wait(timeout=5))
        self.assertEqual(seen, [(True, False)])
        self.assertIsNotNone(retained.error)
        self.assertEqual(manager.list_download_sessions(), [])
        self.assertTrue(self._wait_for(lambda: pool.snapshot()[1:] == (0, 0)))

    def test_bulk_wait_yield_interval_restarts_for_each_acquisition(self):
        manager = self.fs._streaming_manager
        session = SimpleNamespace(stop_requested=False, prefetch_complete=False, error=None,
                                  backend=self.backend)
        pool = manager._download_pool
        with pool.condition:
            saved, pool.contended = pool.contended, frozenset({"other"})
        try:
            with patch("storage.streaming.DOWNLOAD_TURN_YIELD_SECONDS", 0.05):
                probe, restart = manager._bulk_wait_probe(session)
                self.assertIsNone(probe())
                time.sleep(0.1)
                self.assertIsNotNone(probe())
                # A retry after a lost connection waits its own interval.
                restart()
                self.assertIsNone(probe())
                session.prefetch_complete = True
                self.assertIsNotNone(probe())
        finally:
            with pool.condition:
                pool.contended = saved

    def test_unexpected_download_finalize_error_releases_worker_for_next_file(self):
        manager = self.fs._streaming_manager
        manager.update_download_limits(max_download_workers=1)
        real_finalize = manager._finalize_streaming_session

        def finalize(session):
            if session.canonical_path == "/error.bin":
                raise RuntimeError("unexpected finalize failure")
            return real_finalize(session)

        with patch.object(manager, "_finalize_streaming_session", side_effect=finalize):
            for name in ("error.bin", "survivor.bin"):
                path = "/" + name
                payload = os.urandom(8192)
                (self.backend_dir / name).write_bytes(payload)
                fd = self.fs.open(path, os.O_RDONLY)
                session = self._session_for(fd)
                self.assertEqual(self.fs.read(path, len(payload), 0, fd), payload)
                self.fs.release(path, fd)
                self.assertTrue(session.background_finished.wait(timeout=3))
                self.assertEqual(session.io_fd, -1)
        self.assertEqual((self.cache_dir / "survivor.bin").read_bytes(), payload)

    def test_streaming_open_and_read_without_waiting_full_copy(self):
        payload = os.urandom(256 * 1024)
        remote_file = self.backend_dir / "large.bin"
        remote_file.write_bytes(payload)

        vfd = self.fs.open('/large.bin', os.O_RDONLY)
        with self.fs._fd_lock:
            entry = self.fs._fd_map[vfd]
        self.assertIsNotNone(entry.prefetch_session)

        cache_path = self.cache_dir / "large.bin"
        partial_path = self.cache_dir / "large.bin.storage.partial"
        self.assertTrue(partial_path.exists())
        self.assertFalse(cache_path.exists())

        first = self.fs.read('/large.bin', 4096, 0, vfd)
        self.assertEqual(first, payload[:4096])
        # Reading on past the keep-after-close threshold (128 KiB here) lifts
        # the read-ahead bound, so the worker fetches the rest while open.
        rest = self.fs.read('/large.bin', 128 * 1024, 4096, vfd)
        self.assertEqual(rest, payload[4096:4096 + 128 * 1024])

        self.assertTrue(self._wait_for(lambda: cache_path.exists() and not partial_path.exists(), timeout=8.0))
        self.assertEqual(cache_path.read_bytes(), payload)

        self.fs.release('/large.bin', vfd)

    def _stream_whole(self, name, size):
        vfd = self.fs.open("/" + name, os.O_RDONLY)
        try:
            data = self.fs.read("/" + name, size, 0, vfd)
        finally:
            self.fs.release("/" + name, vfd)
        cache_path = self.cache_dir / name
        self.assertTrue(self._wait_for(cache_path.exists, timeout=8.0))
        return data, cache_path

    def test_streaming_fill_without_member_mode_is_read_only(self):
        # Size and mtime known, mode missing: the staging file's own mode
        # (owner-writable) must not become the reported, enforced one.
        import stat as stat_module
        from types import SimpleNamespace
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "nomode.bin").write_bytes(payload)
        os.chmod(self.backend_dir / "nomode.bin", 0o444)
        fake = SimpleNamespace(st_size=len(payload), st_mtime=1_600_000_000.0, st_mode=None)
        with patch.object(self.backend, "stat", return_value=fake):
            data, cache_path = self._stream_whole("nomode.bin", len(payload))
        self.assertEqual(data, payload)
        attrs = self.fs.getattr("/nomode.bin")
        self.assertEqual(attrs["st_mode"] & 0o222, 0)
        self.assertEqual(attrs["st_mtime"], 1_600_000_000.0)
        with self.assertRaises(FuseOSError) as raised:
            self.fs.open("/nomode.bin", os.O_WRONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        # An explicit chmod through the mount grants write.
        self.fs.chmod("/nomode.bin", 0o644)
        self.fs.release("/nomode.bin", self.fs.open("/nomode.bin", os.O_WRONLY))
        self.assertTrue(stat_module.S_ISREG(attrs["st_mode"]))

    def _stream_and_finish(self, name, size):
        """Read name whole through a stream and wait for its session to end."""
        vfd = self.fs.open("/" + name, os.O_RDONLY)
        with self.fs._fd_lock:
            session = self.fs._fd_map[vfd].prefetch_session
        self.assertIsNotNone(session)
        try:
            data = self.fs.read("/" + name, size, 0, vfd)
            self.assertTrue(self._wait_for(
                lambda: session.finalized or session.error is not None, timeout=8.0))
        finally:
            self.fs.release("/" + name, vfd)
        return data, session

    def _no_timestamp_fill(self, name, stat_kwargs):
        """Stream name whole from a member whose stat gives no comparable
        timestamp; return (bytes read, cache path) once it is installed."""
        payload = os.urandom(96 * 1024)
        (self.backend_dir / name).write_bytes(payload)
        with patch.object(self.backend, "stat", **stat_kwargs):
            data, session = self._stream_and_finish(name, len(payload))
        cache_path = self.cache_dir / name
        self.assertTrue(self._wait_for(cache_path.exists, timeout=8.0), "stream not installed")
        self.assertEqual(data, payload)
        self.assertEqual(cache_path.read_bytes(), payload)
        return payload, cache_path

    def _assert_warm_and_offline(self, name, payload):
        with patch.object(self.backend, "read_file",
                          side_effect=AssertionError("member read on a warm open")), \
                patch.object(self.backend, "copy_to_local",
                             side_effect=AssertionError("member download on a warm open")):
            vfd = self.fs.open("/" + name, os.O_RDONLY)
            try:
                self.assertEqual(self.fs.read("/" + name, len(payload), 0, vfd), payload)
            finally:
                self.fs.release("/" + name, vfd)
            self.backend.set_available(False)
            try:
                vfd = self.fs.open("/" + name, os.O_RDONLY)
                try:
                    self.assertEqual(self.fs.read("/" + name, len(payload), 0, vfd), payload)
                finally:
                    self.fs.release("/" + name, vfd)
            finally:
                self.backend.set_available(True)

    def test_stream_from_a_member_without_stat_is_installed(self):
        # The member has no stat: the session sized the file by get_size.
        payload, _ = self._no_timestamp_fill(
            "nostat.bin", {"side_effect": NotImplementedError()})
        self._assert_warm_and_offline("nostat.bin", payload)
        attrs = self.fs.getattr("/nostat.bin")
        self.assertEqual(attrs["st_size"], len(payload))
        self.assertEqual(attrs["st_mode"] & 0o222, 0)  # no member mode: fails closed

    def test_stream_from_a_size_only_stat_is_installed(self):
        from types import SimpleNamespace
        payload, _ = self._no_timestamp_fill(
            "sizeonly.bin", {"side_effect": lambda path: SimpleNamespace(
                st_size=(self.backend_dir / "sizeonly.bin").stat().st_size)})
        self._assert_warm_and_offline("sizeonly.bin", payload)
        self.assertEqual(self.fs.getattr("/sizeonly.bin")["st_mode"] & 0o222, 0)

    def test_stream_with_size_and_mode_but_no_mtime_keeps_the_mode(self):
        import stat as stat_module
        from types import SimpleNamespace
        payload, _ = self._no_timestamp_fill(
            "partial.bin", {"side_effect": lambda path: SimpleNamespace(
                st_size=(self.backend_dir / "partial.bin").stat().st_size,
                st_mode=stat_module.S_IFREG | 0o640, st_uid=4242)})
        attrs = self.fs.getattr("/partial.bin")
        self.assertEqual((stat_module.S_IMODE(attrs["st_mode"]), attrs["st_uid"]), (0o640, 4242))
        self._assert_warm_and_offline("partial.bin", payload)

    def test_cold_streaming_open_without_owner_read_is_refused(self):
        import stat as stat_module
        from types import SimpleNamespace
        for mode in (0o200, 0o040):
            with self.subTest(mode=oct(mode)):
                name = f"noread{mode:o}.bin"
                (self.backend_dir / name).write_bytes(os.urandom(64 * 1024))
                real = self.backend.stat
                with patch.object(self.backend, "stat", side_effect=lambda path: SimpleNamespace(
                        st_size=real(path).st_size, st_mtime_ns=real(path).st_mtime_ns,
                        st_mtime=real(path).st_mtime, st_mode=stat_module.S_IFREG | mode)):
                    with self.assertRaises(FuseOSError) as raised:
                        self.fs.open("/" + name, os.O_RDONLY)  # the first, cold open
                self.assertEqual(raised.exception.errno, errno.EACCES)

    def test_open_that_finds_the_stream_finished_checks_the_installed_inode(self):
        # The probe has no mode, the confirmation reports 0o200 (same size and
        # mtime): the installed inode records 0o200. An open that attaches to
        # the finished session and falls back to that inode is refused.
        import stat as stat_module
        from types import SimpleNamespace
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "late.bin").write_bytes(payload)
        real, seen = self.backend.stat, []

        def stats(path):
            seen.append(path)
            st = real(path)
            mode = None if len(seen) == 1 else stat_module.S_IFREG | 0o200
            return SimpleNamespace(st_size=st.st_size, st_mtime=st.st_mtime,
                                   st_mtime_ns=st.st_mtime_ns, st_mode=mode)

        with patch.object(self.backend, "stat", side_effect=stats):
            vfd = self.fs.open("/late.bin", os.O_RDONLY)
            with self.fs._fd_lock:
                session = self.fs._fd_map[vfd].prefetch_session
            self.fs.read("/late.bin", len(payload), 0, vfd)
            self.assertTrue(self._wait_for(lambda: session.finalized, timeout=8.0))

        def attach_finished(requested, canonical, **kwargs):
            with session.lock:
                session.refcount += 1
            return session

        # The race: the open saw no cached file and attached to the session,
        # which then finished and installed before os.open.
        with patch.object(self.fs, "_create_or_attach_prefetch_session", side_effect=attach_finished), \
                patch.object(self.fs.cache_manager, "is_cached", return_value=False):
            with self.assertRaises(FuseOSError) as raised:
                self.fs.open("/late.bin", os.O_RDONLY)
        self.assertEqual(raised.exception.errno, errno.EACCES)
        self.fs.release("/late.bin", vfd)

    def test_changed_cached_file_streams_again_for_a_read_only_open(self):
        # Streaming on: a read-only open of a changed cached file takes the
        # ordinary path, a stream, with no whole-file download first.
        import dataclasses
        first = os.urandom(64 * 1024)
        member = self.backend_dir / "kept.bin"
        member.write_bytes(first)
        os.utime(member, (1_600_000_000, 1_600_000_000))
        self._stream_and_finish("kept.bin", len(first))
        self.assertTrue(self._wait_for((self.cache_dir / "kept.bin").exists, timeout=8.0))
        second = os.urandom(64 * 1024)
        member.write_bytes(second)
        os.utime(member, (1_650_000_000, 1_650_000_000))
        with self.fs._member_checks_lock:
            for path, check in list(self.fs._member_checks.items()):
                self.fs._member_checks[path] = dataclasses.replace(
                    check, verified_at=check.verified_at - 10_000)
        with patch.object(self.backend, "copy_to_local",
                          side_effect=AssertionError("a whole-file download")):
            vfd = self.fs.open("/kept.bin", os.O_RDONLY)
            try:
                with self.fs._fd_lock:
                    self.assertIsNotNone(self.fs._fd_map[vfd].prefetch_session)
                self.assertEqual(self.fs.read("/kept.bin", 4096, 0, vfd), second[:4096])
            finally:
                self.fs.release("/kept.bin", vfd)

    def test_streaming_fill_with_an_unconfirmed_mode_grants_no_write(self):
        # No version token, a mode only the probe reported: the staging
        # file's own owner write is not granted through the mount.
        import stat as stat_module
        from types import SimpleNamespace
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "staged.bin").write_bytes(payload)
        seen = []

        def probe_then_size_only(path):
            seen.append(path)
            if len(seen) == 1:
                return SimpleNamespace(st_size=len(payload), st_mode=stat_module.S_IFREG | 0o644)
            return SimpleNamespace(st_size=len(payload))

        with patch.object(self.backend, "stat", side_effect=probe_then_size_only):
            self._stream_and_finish("staged.bin", len(payload))
            self.assertTrue(self._wait_for((self.cache_dir / "staged.bin").exists, timeout=8.0))
        self.assertEqual(self.fs.getattr("/staged.bin")["st_mode"] & 0o222, 0)

    def _assert_tokenless_stream_with_failed_confirmation_is_discarded(self, error):
        name = "failed-confirmation.bin"
        path = "/" + name
        payload = b"x" * (64 * 1024)
        (self.backend_dir / name).write_bytes(payload)
        probe = SimpleNamespace(st_size=len(payload))
        failure = OSError(error, "member confirmation failed")
        with patch.object(self.backend, "stat", side_effect=[probe, failure, failure]):
            data, session = self._stream_and_finish(name, len(payload))
            self.assertTrue(session.background_finished.wait(timeout=8.0))

        self.assertEqual(data, payload)
        self.assertFalse((self.cache_dir / name).exists())
        self.assertFalse(session.partial_cache_path.exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata(path))
        self.assertEqual(self.fs.state_manager.get_file_locations(path), [])

    def test_tokenless_stream_with_confirmation_absent_is_discarded(self):
        self._assert_tokenless_stream_with_failed_confirmation_is_discarded(errno.ENOENT)

    def test_tokenless_stream_with_confirmation_io_error_is_discarded(self):
        self._assert_tokenless_stream_with_failed_confirmation_is_discarded(errno.EIO)

    def test_rewrite_during_range_reads_with_a_lost_final_stat_is_not_published(self):
        # A comparable probe; the member is rewritten (same size) while the
        # ranges are read; the stat after the stream fails. The mixed bytes
        # are never installed under either version, and a later open with
        # the member answering reads the new version.
        old, new = b"o" * (96 * 1024), b"n" * (96 * 1024)
        member = self.backend_dir / "mixed.bin"
        member.write_bytes(old)
        os.utime(member, (1_600_000_000, 1_600_000_000))
        real_read, real_stat = self.backend.read_file, self.backend.stat
        state = {"rewritten": False, "stats": 0}

        def read_then_rewrite(path, offset, size):
            data = real_read(path, offset, size)
            if not state["rewritten"]:
                state["rewritten"] = True
                member.write_bytes(new)
                os.utime(member, (1_650_000_000, 1_650_000_000))
            return data

        def probe_then_fail(path):
            state["stats"] += 1
            if state["stats"] == 1:
                return real_stat(path)
            raise OSError(errno.EIO, "stat failed")

        with patch.object(self.backend, "read_file", side_effect=read_then_rewrite), \
                patch.object(self.backend, "stat", side_effect=probe_then_fail):
            data, session = self._stream_and_finish("mixed.bin", len(old))
            self.assertTrue(self._wait_for(lambda: self.fs._streaming_manager._streaming_stats.get(
                "streaming_unconfirmed_discards") == 1, timeout=8.0))
        self.assertNotIn("streaming_member_changed_discards",
                         self.fs._streaming_manager._streaming_stats)
        self.assertNotEqual(data, new)  # it read from both versions
        self.assertFalse((self.cache_dir / "mixed.bin").exists())
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/mixed.bin"))
        data2, _ = self._stream_and_finish("mixed.bin", len(new))
        self.assertEqual(data2, new)
        self.assertTrue(self._wait_for((self.cache_dir / "mixed.bin").exists, timeout=8.0))
        self.assertEqual((self.cache_dir / "mixed.bin").read_bytes(), new)
        self.assertEqual(self.fs.getattr("/mixed.bin")["st_mtime"], 1_650_000_000)

    def test_stream_whose_size_only_stat_changes_size_is_discarded(self):
        # Control: positive evidence of another version still discards.
        from types import SimpleNamespace
        payload = os.urandom(96 * 1024)
        (self.backend_dir / "grew.bin").write_bytes(payload)
        sizes = iter([len(payload), len(payload) + 1, len(payload) + 1, len(payload) + 1])
        with patch.object(self.backend, "stat",
                          side_effect=lambda path: SimpleNamespace(st_size=next(sizes))):
            data, session = self._stream_and_finish("grew.bin", len(payload))
            self.assertTrue(self._wait_for(lambda: self.fs._streaming_manager._streaming_stats.get(
                "streaming_member_changed_discards") == 1, timeout=8.0))
        self.assertEqual(data, payload)
        self.assertFalse((self.cache_dir / "grew.bin").exists())

    def test_streaming_fill_of_a_member_changed_since_its_probe_is_discarded(self):
        old, new = b"o" * (64 * 1024), b"n" * (64 * 1024)
        member = self.backend_dir / "moved.bin"
        member.write_bytes(old)
        os.utime(member, (1_600_000_000, 1_600_000_000))
        real_stat, calls = self.backend.stat, []

        def stat(path):
            calls.append(path)
            if len(calls) == 2:  # the confirmation at finalize: replaced meanwhile
                member.write_bytes(new)
                os.utime(member, (1_650_000_000, 1_650_000_000))
            return real_stat(path)

        with patch.object(self.backend, "stat", side_effect=stat):
            data, session = self._stream_and_finish("moved.bin", len(old))
            # Counted once the partial is gone and the session finished.
            self.assertTrue(self._wait_for(lambda: self.fs._streaming_manager._streaming_stats.get(
                "streaming_member_changed_discards") == 1, timeout=8.0))
        self.assertEqual(data, old)  # the reader kept its bytes
        cache_path = self.cache_dir / "moved.bin"
        self.assertFalse(cache_path.exists())  # nothing pairs 1_650_000_000 with old bytes
        self.assertFalse((self.cache_dir / "moved.bin.storage.partial").exists())
        self.assertEqual(self.fs._streaming_manager._streaming_stats.get(
            "streaming_member_changed_discards"), 1)
        # A reopen fetches the replacement; stat and fstat report its mtime.
        self.assertEqual(self._stream_whole("moved.bin", len(new))[0], new)
        self.assertEqual(self.fs.getattr("/moved.bin")["st_mtime"], 1_650_000_000)
        with open(cache_path, "rb") as f:
            self.assertEqual((f.read(), os.fstat(f.fileno()).st_mtime), (new, 1_650_000_000))

    def test_tokenless_stream_with_confirmation_permission_denied_is_discarded(self):
        import stat as stat_module
        from types import SimpleNamespace

        payload = b"x" * (64 * 1024)
        for denied in (errno.EACCES, errno.EPERM):
            with self.subTest(denied=denied):
                name = f"denied-{denied}.bin"
                path = "/" + name
                (self.backend_dir / name).write_bytes(payload)
                probe = SimpleNamespace(st_size=len(payload),
                                        st_mode=stat_module.S_IFREG | 0o640)
                failure = OSError(denied, "member confirmation denied")
                with patch.object(self.backend, "stat",
                                  side_effect=[probe, failure, failure]) as member_stat:
                    vfd = self.fs.open(path, os.O_RDONLY)
                    try:
                        with self.fs._fd_lock:
                            session = self.fs._fd_map[vfd].prefetch_session
                        self.assertIsNotNone(session)
                        self.assertEqual(self.fs.read(path, len(payload), 0, vfd), payload)
                        self.assertTrue(session.background_finished.wait(timeout=8.0))
                        self.assertEqual(self.fs.read(path, len(payload), 0, vfd), payload)
                    finally:
                        self.fs.release(path, vfd)
                self.assertFalse((self.cache_dir / name).exists())
                self.assertFalse(session.partial_cache_path.exists())
                self.assertIsNone(self.fs.state_manager.get_file_metadata(path))
                self.assertEqual(member_stat.call_count, 2)

    def test_new_reader_cannot_attach_while_denied_stream_logs_discard(self):
        name = "discard-in-progress.bin"
        path = "/" + name
        payload = b"x" * (64 * 1024)
        (self.backend_dir / name).write_bytes(payload)
        probe = SimpleNamespace(st_size=len(payload))
        failure = PermissionError(errno.EACCES, "member confirmation denied")
        entered_log, allow_log = threading.Event(), threading.Event()
        manager = self.fs._streaming_manager
        real_info = manager.logger.info

        def hold_discard_log(message, *args, **kwargs):
            if message.startswith("streaming not installed path="):
                entered_log.set()
                if not allow_log.wait(timeout=8.0):
                    raise AssertionError("discard log was not released")
            real_info(message, *args, **kwargs)

        with patch.object(self.backend, "stat", side_effect=[probe, failure, failure]), \
                patch.object(manager.logger, "info", side_effect=hold_discard_log):
            vfd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(vfd)
            try:
                self.assertEqual(self.fs.read(path, len(payload), 0, vfd), payload)
                self.assertTrue(entered_log.wait(timeout=8.0))
                self.assertEqual(self.fs.read(path, len(payload), 0, vfd), payload)
                with self.assertRaises(FuseOSError) as denied:
                    self._read_whole(path, len(payload))
                self.assertEqual(denied.exception.errno, errno.EACCES)
            finally:
                allow_log.set()
                self.fs.release(path, vfd)
                self.assertTrue(session.background_finished.wait(timeout=8.0))

    def test_interrupted_confirmation_fails_the_session_and_wakes_readers(self):
        from storage.backends.ssh_pool import BulkCapacityTimeout
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "cut.bin").write_bytes(payload)
        real_stat, calls = self.backend.stat, []

        def stat(path):
            calls.append(path)
            if len(calls) >= 2:
                raise BulkCapacityTimeout("no capacity")
            return real_stat(path)

        with patch.object(self.backend, "stat", side_effect=stat):
            data, session = self._stream_and_finish("cut.bin", len(payload))
        self.assertEqual(data, payload)
        self.assertIsInstance(session.error, OSError)
        self.assertEqual(session.error.errno, errno.EAGAIN)
        self.assertTrue(session.background_finished.wait(timeout=5))
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/cut.bin"))
        self.assertFalse((self.cache_dir / "cut.bin").exists())

    def test_reopen_does_not_join_a_complete_stream_with_failed_confirmation(self):
        path = "/cut.bin"
        payload = b"x" * (64 * 1024)
        (self.backend_dir / path.lstrip("/")).write_bytes(payload)
        initial = self.backend.stat(path)
        timeout = BulkCapacityTimeout("no capacity to confirm publication")
        denied = PermissionError(errno.EACCES, "fresh member probe denied")
        with patch.object(self.backend, "stat", side_effect=[initial, timeout, denied]) as member_stat:
            first = self.fs.open(path, os.O_RDONLY)
            try:
                session = self._session_for(first)
                self.assertEqual(self.fs.read(path, len(payload), 0, first), payload)
                self.assertTrue(session.background_finished.wait(timeout=5))
                self.assertTrue(session.prefetch_complete)
                self.assertEqual(session.error.errno, errno.EAGAIN)
                with self.assertRaises(OSError) as failure:
                    second = self.fs.open(path, os.O_RDONLY)
                    self.fs.release(path, second)
                self.assertEqual(failure.exception.errno, errno.EACCES)
                self.assertEqual(member_stat.call_count, 3)
                self.assertEqual(self.fs.read(path, len(payload), 0, first), payload)
            finally:
                self.fs.release(path, first)
        self.assertFalse((self.cache_dir / path.lstrip("/")).exists())

    def test_streaming_open_uses_cached_file_without_prefetch_session(self):
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "warm.bin").write_bytes(payload)

        cache_path = self.cache_dir / "warm.bin"
        cache_path.write_bytes(payload)
        partial_path = self.cache_dir / "warm.bin.storage.partial"
        self.assertFalse(partial_path.exists())

        stats_before = self.fs._streaming_stats_snapshot()

        vfd_first = self.fs.open('/warm.bin', os.O_RDONLY)
        with self.fs._fd_lock:
            first_entry = self.fs._fd_map[vfd_first]
        self.assertIsNone(first_entry.prefetch_session)
        first = self.fs.read('/warm.bin', 4096, 0, vfd_first)
        self.assertEqual(first, payload[:4096])
        self.fs.release('/warm.bin', vfd_first)

        vfd_second = self.fs.open('/warm.bin', os.O_RDONLY)
        with self.fs._fd_lock:
            second_entry = self.fs._fd_map[vfd_second]
        self.assertIsNone(second_entry.prefetch_session)
        second = self.fs.read('/warm.bin', 4096, 8192, vfd_second)
        self.assertEqual(second, payload[8192:12288])
        self.fs.release('/warm.bin', vfd_second)

        with self.fs._prefetch_sessions_lock:
            self.assertNotIn('/warm.bin', self.fs._prefetch_sessions)
        self.assertFalse(partial_path.exists())

        stats_after = self.fs._streaming_stats_snapshot()
        self.assertEqual(
            stats_after["streaming_sessions_started"],
            stats_before["streaming_sessions_started"],
        )
        self.assertEqual(
            stats_after["streaming_fallback_opens"],
            stats_before["streaming_fallback_opens"],
        )
        self.assertEqual(
            stats_after["foreground_fetches"],
            stats_before["foreground_fetches"],
        )
        self.assertEqual(
            stats_after["background_fetches"],
            stats_before["background_fetches"],
        )

    def test_streaming_seek_fetches_missed_range(self):
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "seek.bin").write_bytes(payload)

        vfd = self.fs.open('/seek.bin', os.O_RDONLY)
        prefix = self.fs.read('/seek.bin', 1024, 0, vfd)
        self.assertEqual(prefix, payload[:1024])

        offset = 180 * 1024
        jumped = self.fs.read('/seek.bin', 1024, offset, vfd)
        self.assertEqual(jumped, payload[offset:offset + 1024])

        self.fs.release('/seek.bin', vfd)

    def test_streaming_prefetch_follows_first_read_forward(self):
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "follow.bin").write_bytes(payload)

        vfd = self.fs.open('/follow.bin', os.O_RDONLY)
        offset = 1024 * 1024
        sample = self.fs.read('/follow.bin', 4096, offset, vfd)
        self.assertEqual(sample, payload[offset:offset + 4096])

        chunk = self.fs._streaming_chunk_size
        with self.fs._prefetch_sessions_lock:
            session = self.fs._prefetch_sessions.get('/follow.bin')
        self.assertIsNotNone(session)

        time.sleep(0.15)
        with session.lock:
            ranges = list(session.available_ranges)

        self.assertTrue(self.fs._is_range_available(ranges, offset, offset + 4096))
        self.assertFalse(self.fs._is_range_available(ranges, 0, chunk))
        self.fs.release('/follow.bin', vfd)

    def test_streaming_state_xattr_tracks_progress(self):
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "xattr.bin").write_bytes(payload)

        vfd = self.fs.open('/xattr.bin', os.O_RDONLY)
        first = self.fs.read('/xattr.bin', 4096, 0, vfd)
        self.assertEqual(first, payload[:4096])

        cache_path = self.cache_dir / "xattr.bin"
        partial_path = self.cache_dir / "xattr.bin.storage.partial"
        self.assertTrue(self._wait_for(lambda: partial_path.exists() or cache_path.exists(), timeout=3.0))
        probe_path = partial_path if partial_path.exists() else cache_path

        try:
            raw = os.getxattr(str(probe_path), self.fs._STREAM_STATE_XATTR)
        except OSError as exc:
            if exc.errno in (getattr(errno, "EOPNOTSUPP", -1), getattr(errno, "ENOTSUP", -1), getattr(errno, "ENODATA", -1)):
                self.skipTest("xattrs unsupported in this environment")
            raise

        state = json.loads(raw.decode())
        self.assertEqual(state["file_size"], len(payload))
        self.assertGreaterEqual(state["downloaded_bytes"], 4096)

        # Read past the keep-after-close threshold so the close lets the
        # session run to "complete".
        self.fs.read('/xattr.bin', 128 * 1024, 0, vfd)
        self.fs.release('/xattr.bin', vfd)

        # The partial is renamed into place before the session is marked
        # finalized and the "complete" state is written, so wait for the
        # terminal state itself, not for the final path to exist.
        def final_state():
            if not cache_path.exists():
                return None
            try:
                raw = os.getxattr(str(cache_path), self.fs._STREAM_STATE_XATTR)
            except OSError as exc:
                if exc.errno in (getattr(errno, "EOPNOTSUPP", -1), getattr(errno, "ENOTSUP", -1)):
                    self.skipTest("xattrs unsupported in this environment")
                return None  # ENODATA: renamed, state not yet written
            return json.loads(raw.decode())

        self.assertTrue(self._wait_for(
            lambda: (final_state() or {}).get("status") == "complete", timeout=8.0,
        ))
        state = final_state()
        self.assertEqual(state["status"], "complete")
        self.assertTrue(state["finalized"])

    def test_streaming_tolerates_backend_short_reads(self):
        self.backend.max_read_bytes = 1024
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "short.bin").write_bytes(payload)

        vfd = self.fs.open('/short.bin', os.O_RDONLY)
        head = self.fs.read('/short.bin', 8192, 0, vfd)
        self.assertEqual(head, payload[:8192])

        middle_offset = 64 * 1024
        middle = self.fs.read('/short.bin', 4096, middle_offset, vfd)
        self.assertEqual(middle, payload[middle_offset:middle_offset + 4096])

        self.fs.release('/short.bin', vfd)


    def test_streaming_read_surfaces_backend_range_failures(self):
        self.backend.fail_after_offset = 64 * 1024
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "fault.bin").write_bytes(payload)

        vfd = self.fs.open('/fault.bin', os.O_RDONLY)
        ok = self.fs.read('/fault.bin', 4096, 0, vfd)
        self.assertEqual(ok, payload[:4096])

        with self.assertRaises(FuseOSError) as ctx:
            self.fs.read('/fault.bin', 4096, 96 * 1024, vfd)
        self.assertEqual(ctx.exception.errno, errno.EIO)

        self.fs.release('/fault.bin', vfd)

    def test_streaming_failure_reuses_cached_prefix_offline(self):
        self.backend.fail_after_offset = 64 * 1024
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "offline-prefix.bin").write_bytes(payload)

        vfd = self.fs.open('/offline-prefix.bin', os.O_RDONLY)
        head = self.fs.read('/offline-prefix.bin', 4096, 0, vfd)
        self.assertEqual(head, payload[:4096])

        with self.assertRaises(FuseOSError):
            self.fs.read('/offline-prefix.bin', 4096, 96 * 1024, vfd)

        self.fs.release('/offline-prefix.bin', vfd)

        cache_path = self.cache_dir / "offline-prefix.bin"
        partial_path = self.cache_dir / "offline-prefix.bin.storage.partial"
        self.assertTrue(self._wait_for(lambda: cache_path.exists(), timeout=5.0))
        self.assertFalse(partial_path.exists())

        cached_size = cache_path.stat().st_size
        self.assertGreater(cached_size, 0)
        self.assertLess(cached_size, len(payload))

        self.backend.set_available(False)

        retry_vfd = self.fs.open('/offline-prefix.bin', os.O_RDONLY)
        retry_head = self.fs.read('/offline-prefix.bin', 4096, 0, retry_vfd)
        retry_tail = self.fs.read('/offline-prefix.bin', 4096, max(0, cached_size - 4096), retry_vfd)
        self.fs.release('/offline-prefix.bin', retry_vfd)

        self.assertEqual(retry_head, payload[:4096])
        self.assertEqual(retry_tail, payload[max(0, cached_size - 4096):cached_size])

    def test_member_range_denial_discards_prefix_for_new_readers(self):
        payload = b"data" * (32 * 1024)
        read_file = self.backend.read_file
        for background, code in ((False, errno.EACCES), (True, errno.EPERM)):
            with self.subTest(background=background, code=code):
                name = f"range-denial-{background}.bin"
                path = "/" + name
                (self.backend_dir / name).write_bytes(payload)
                head_size = self.fs._streaming_chunk_size if background else 4096

                def deny_tail(member_path, offset, size):
                    if offset >= head_size:
                        raise OSError(code, "member denied the range read")
                    return read_file(member_path, offset, size)

                with patch.object(self.backend, "read_file", side_effect=deny_tail):
                    vfd = self.fs.open(path, os.O_RDONLY)
                    session = self._session_for(vfd)
                    try:
                        self.assertEqual(self.fs.read(path, head_size, 0, vfd), payload[:head_size])
                        if background:
                            self.assertTrue(session.background_finished.wait(timeout=5))
                        with self.assertRaises(FuseOSError) as denied:
                            self.fs.read(path, 4096, head_size, vfd)
                        self.assertEqual(denied.exception.errno, code)
                        # The denial affects publication; the admitted reader
                        # can still finish reading bytes it already fetched.
                        self.assertEqual(self.fs.read(path, head_size, 0, vfd), payload[:head_size])
                    finally:
                        self.fs.release(path, vfd)

                partial = self.cache_dir / (name + self.fs._PARTIAL_SUFFIX)
                self.assertTrue(self._wait_for(lambda: not partial.exists()))
                self.assertFalse((self.cache_dir / name).exists())
                self.backend.set_available(False)
                try:
                    with self.assertRaises(FuseOSError) as offline:
                        self._read_whole(path, head_size)
                    self.assertEqual(offline.exception.errno, errno.EHOSTUNREACH)
                finally:
                    self.backend.set_available(True)

    def test_local_range_write_permission_error_keeps_offline_prefix(self):
        name = "range-staging-permission.bin"
        path = "/" + name
        payload = b"data" * (32 * 1024)
        (self.backend_dir / name).write_bytes(payload)
        vfd = self.fs.open(path, os.O_RDONLY)
        try:
            self.assertEqual(self.fs.read(path, 4096, 0, vfd), payload[:4096])
            with patch.object(self.fs.cache_manager, "write_streaming_chunk",
                              side_effect=OSError(errno.EPERM, "local staging error")):
                with self.assertRaises(FuseOSError) as denied:
                    self.fs.read(path, 4096, 96 * 1024, vfd)
                self.assertEqual(denied.exception.errno, errno.EPERM)
        finally:
            self.fs.release(path, vfd)

        self.assertTrue(self._wait_for((self.cache_dir / name).exists))
        self.backend.set_available(False)
        try:
            self.assertEqual(self._read_whole(path, 4096), payload[:4096])
        finally:
            self.backend.set_available(True)

    def _sync_now(self, path):
        from storage.sync_executor import SyncExecutor
        from storage.sync_tasks import SyncTask
        executor = SyncExecutor(
            worker_id=0, state_manager=self.fs.state_manager, cache_manager=self.fs.cache_manager,
            replication_manager=self.fs.replication_manager, config=self.fs.sync_manager.config,
        )
        executor.process(SyncTask(path))

    def _read_whole(self, path, size):
        vfd = self.fs.open(path, os.O_RDONLY)
        try:
            data = b""
            while len(data) < size:
                chunk = self.fs.read(path, 32 * 1024, len(data), vfd)
                if not chunk:
                    break
                data += chunk
            return data
        finally:
            self.fs.release(path, vfd)

    def _fail_streamed_refetch(self, path, payload):
        """Open and read past fail_after_offset, so the session fails after a prefix."""
        vfd = self.fs.open(path, os.O_RDONLY)
        try:
            self.assertIsNotNone(self._session_for(vfd))
            self.assertEqual(self.fs.read(path, 4096, 0, vfd), payload[:4096])
            with self.assertRaises(FuseOSError):
                self.fs.read(path, 4096, 96 * 1024, vfd)
        finally:
            self.fs.release(path, vfd)
        partial = self.cache_dir / (path.lstrip('/') + ".storage.partial")
        self.assertTrue(self._wait_for(lambda: not partial.exists(), timeout=5.0))

    def test_failed_refetch_of_an_evicted_file_never_reaches_the_member(self):
        # ditz streaming-promoted-prefix-false-conflict, worse case: an
        # evicted file keeps its CLEAN row and location checksums. A failed
        # streamed refetch promoted its prefix, the next open saw a lost
        # write (the row's stat is the whole file's) and marked it DIRTY,
        # and the sync, finding the member unchanged, uploaded the prefix
        # over it.
        self.backend.copy_delay = 0
        payload = os.urandom(192 * 1024)
        fh = self.fs.create('/evicted.bin', 0o644)
        self.fs.write('/evicted.bin', payload, 0, fh)
        self.fs.release('/evicted.bin', fh)
        self._sync_now('/evicted.bin')
        self.assertEqual(payload, (self.backend_dir / "evicted.bin").read_bytes())
        cache_path = self.cache_dir / "evicted.bin"
        self.assertGreater(self.fs.cache_manager._evict_if_still_clean('/evicted.bin', cache_path), 0)

        self.backend.fail_after_offset = 64 * 1024
        self._fail_streamed_refetch('/evicted.bin', payload)
        self.assertFalse(cache_path.exists(), "a prefix was promoted for an indexed file")

        self.backend.fail_after_offset = None
        self.assertEqual(self._read_whole('/evicted.bin', len(payload)), payload)
        self.assertEqual(SyncStatus.CLEAN, self.fs.state_manager.get_file_metadata('/evicted.bin').sync_status)
        self._sync_now('/evicted.bin')
        self.assertEqual(payload, (self.backend_dir / "evicted.bin").read_bytes())

    def test_failed_refetch_after_invalidation_is_no_conflict(self):
        # The issue's case: after _invalidate_file_cache the row is CLEAN with
        # size 0 and no checksum; a promoted prefix then looked like a write,
        # and the sync reported CONFLICT on a file nobody wrote.
        self.backend.copy_delay = 0
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "changed.bin").write_bytes(payload)
        self.assertEqual(self._read_whole('/changed.bin', len(payload)), payload)
        self.assertTrue(self._wait_for(lambda: (self.cache_dir / "changed.bin").exists(), timeout=5.0))
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata('/changed.bin'))

        changed = os.urandom(192 * 1024)
        (self.backend_dir / "changed.bin").write_bytes(changed)
        self.fs._invalidate_file_cache('/changed.bin')
        self.backend.fail_after_offset = 64 * 1024
        self._fail_streamed_refetch('/changed.bin', changed)
        self.assertFalse((self.cache_dir / "changed.bin").exists())

        self.backend.fail_after_offset = None
        self.assertEqual(self._read_whole('/changed.bin', len(changed)), changed)
        self.assertTrue(self._wait_for(lambda: (self.cache_dir / "changed.bin").exists(), timeout=5.0))
        row = self.fs.state_manager.get_file_metadata('/changed.bin')
        self.assertEqual(SyncStatus.CLEAN, row.sync_status)
        self.assertEqual(len(changed), row.size)

    def test_full_fetch_losing_to_a_promoted_prefix_does_not_index_it(self):
        # Council round 1 on #146: a full fetch (a write-open) copies the
        # whole file while a streaming session for the same never-cached
        # path fails and promotes its prefix; the fetch's link then finds
        # the prefix at the path and used to index it as the whole file
        # (CLEAN, prefix size), so it was served truncated and, once
        # written, synced over the member.
        self.backend.copy_delay = 0
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "raced.bin").write_bytes(payload)

        real_copy = self.backend.copy_to_local
        in_copy = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)
        copies = []

        def held_copy(virtual_path, local_path):
            copies.append(virtual_path)
            if len(copies) == 1:
                in_copy.set()
                self.assertTrue(go.wait(timeout=10.0))
            return real_copy(virtual_path, local_path)

        # The read-ahead worker waits at its first read until the failure is
        # set up, so it can neither finish the file nor pass 64 KiB first.
        self.backend.worker_gate = threading.Event()
        rvfd = self.fs.open('/raced.bin', os.O_RDONLY)
        self.assertIsNotNone(self._session_for(rvfd))
        self.assertEqual(self.fs.read('/raced.bin', 4096, 0, rvfd), payload[:4096])

        outcome = {}

        def write_open():
            try:
                outcome["vfd"] = self.fs.open('/raced.bin', os.O_RDWR)
            except BaseException as exc:  # noqa: BLE001 - reported below
                outcome["error"] = exc

        with patch.object(self.backend, "copy_to_local", side_effect=held_copy):
            writer = threading.Thread(target=write_open, daemon=True)
            writer.start()
            self.assertTrue(in_copy.wait(timeout=5.0))
            self.backend.fail_after_offset = 64 * 1024
            with self.assertRaises(FuseOSError):
                self.fs.read('/raced.bin', 4096, 96 * 1024, rvfd)
            self.fs.release('/raced.bin', rvfd)
            self.backend.worker_gate.set()
            cache_path = self.cache_dir / "raced.bin"
            self.assertTrue(self._wait_for(lambda: cache_path.exists(), timeout=5.0))
            self.assertLess(cache_path.stat().st_size, len(payload))  # the prefix won
            go.set()
            writer.join(timeout=5.0)
        self.assertFalse(writer.is_alive())
        self.assertNotIn("error", outcome)
        self.fs.release('/raced.bin', outcome["vfd"])

        self.assertEqual(payload, cache_path.read_bytes())
        row = self.fs.state_manager.get_file_metadata('/raced.bin')
        self.assertEqual(len(payload), row.size)
        self.assertEqual(SyncStatus.CLEAN, row.sync_status)

    def test_a_member_file_carrying_the_prefix_marker_is_fetched_whole_and_indexed(self):
        # Council round 2 on #146: a member file may carry the marker (an
        # older local member copy kept xattrs). A whole-file fetch clears it,
        # or the file would be served unindexed for ever.
        from storage.cache_metadata import PREFIX_XATTR
        member_file = self.backend_dir / "marked.bin"
        member_file.write_bytes(b"whole file")
        os.setxattr(str(member_file), PREFIX_XATTR, b"1")
        # Read-only, as the local member's copy keeps it: removing a user
        # xattr needs write permission (council round 3, Codex).
        os.chmod(member_file, 0o444)
        # The whole-file fetch path (a write-open's; a read-only open streams).
        self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path('/marked.bin')))
        cache_path = self.cache_dir / "marked.bin"
        self.assertNotIn(PREFIX_XATTR, os.listxattr(str(cache_path)))
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata('/marked.bin'))

    def test_an_owner_unreadable_marked_copy_is_cleared(self):
        # Council round 5 on #146: getxattr needs read permission, and the
        # copy keeps the member file's mode (write-only here).
        from storage.cache import _remove_prefix_marker
        from storage.cache_metadata import PREFIX_XATTR
        for mode, marked in ((0o200, True), (0o200, False), (0o000, True), (0o000, False)):
            path = self.cache_dir / f"wo-{mode:o}-{marked}"
            path.write_bytes(b"x")
            if marked:
                os.setxattr(str(path), PREFIX_XATTR, b"1")
            os.chmod(path, mode)
            _remove_prefix_marker(path)
            self.assertEqual(mode, os.stat(path).st_mode & 0o777)
            os.chmod(path, 0o600)
            self.assertNotIn(PREFIX_XATTR, os.listxattr(str(path)))

    def test_a_read_only_member_file_without_the_marker_is_fetched(self):
        # Council round 4 on #146: on a read-only copy the kernel answers
        # EACCES before ENODATA, so removing an absent marker failed the
        # fetch of every read-only file.
        member_file = self.backend_dir / "plain-ro.bin"
        member_file.write_bytes(b"whole file")
        os.chmod(member_file, 0o444)
        self.assertTrue(self.fs._ensure_file_in_cache(self.fs._resolve_path('/plain-ro.bin')))
        cache_path = self.cache_dir / "plain-ro.bin"
        self.assertEqual(b"whole file", cache_path.read_bytes())
        self.assertEqual(0o444, self.fs.getattr("/plain-ro.bin")["st_mode"] & 0o777)
        self.assertEqual(0o644, os.stat(cache_path).st_mode & 0o777)
        self.assertIsNotNone(self.fs.state_manager.get_file_metadata('/plain-ro.bin'))

    def test_unindexed_prefix_is_set_aside_only_when_unopened_and_unindexed(self):
        cache_path = self.cache_dir / "p.bin"
        cache_path.write_bytes(b"prefix")
        self._mark_clean_prefix(cache_path)
        with patch.object(self.backend, "is_available", return_value=False):
            vfd = self.fs.open('/p.bin', os.O_RDONLY)
        try:
            self.assertIsNone(self.fs._set_aside_unindexed_prefix('/p.bin', cache_path))
            self.assertTrue(cache_path.exists())
        finally:
            self.fs.release('/p.bin', vfd)
        aside = self.fs._set_aside_unindexed_prefix('/p.bin', cache_path)
        self.assertIsNotNone(aside)
        self.assertFalse(cache_path.exists())
        self.assertEqual(aside.read_bytes(), b"prefix")
        self.fs._restore_set_aside_prefix('/p.bin', aside, cache_path, restore=True)
        self._assert_prefix_restored(cache_path)

        # An indexed file is never a droppable prefix, marker or not.
        fh = self.fs.create('/q.bin', 0o644)
        self.fs.release('/q.bin', fh)
        q_path = self.cache_dir / "q.bin"
        self._mark_clean_prefix(q_path)
        self.assertIsNone(self.fs._set_aside_unindexed_prefix('/q.bin', q_path))
        self.assertTrue(q_path.exists())

    def test_streaming_session_is_shared_across_readers(self):
        payload = os.urandom(512 * 1024)
        (self.backend_dir / "shared.bin").write_bytes(payload)

        vfd_a = self.fs.open('/shared.bin', os.O_RDONLY)
        vfd_b = self.fs.open('/shared.bin', os.O_RDONLY)

        with self.fs._fd_lock:
            entry_a = self.fs._fd_map[vfd_a]
            entry_b = self.fs._fd_map[vfd_b]

        self.assertIsNotNone(entry_a.prefetch_session)
        self.assertIs(entry_a.prefetch_session, entry_b.prefetch_session)

        read_a = self.fs.read('/shared.bin', 2048, 0, vfd_a)
        read_b = self.fs.read('/shared.bin', 2048, 2048, vfd_b)
        self.assertEqual(read_a, payload[:2048])
        self.assertEqual(read_b, payload[2048:4096])

        self.fs.release('/shared.bin', vfd_a)
        self.fs.release('/shared.bin', vfd_b)



    def test_streaming_prefetch_continues_after_last_reader_release(self):
        # streaming_keep_after_close = "0" restores the behaviour before the
        # threshold: any read keeps read-ahead going after the last close.
        self._remake_fs("0")
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "orphan.bin").write_bytes(payload)

        vfd = self.fs.open('/orphan.bin', os.O_RDONLY)
        _ = self.fs.read('/orphan.bin', 4096, 0, vfd)
        self.fs.release('/orphan.bin', vfd)

        self.assertTrue(
            self._wait_for(
                lambda: '/orphan.bin' not in self.fs._prefetch_sessions,
                timeout=8.0,
            )
        )

        cache_path = self.cache_dir / "orphan.bin"
        partial_path = self.cache_dir / "orphan.bin.storage.partial"
        self.assertTrue(cache_path.exists())
        self.assertFalse(partial_path.exists())
        self.assertEqual(cache_path.read_bytes(), payload)

    def test_streaming_keep_after_close_zero_still_cancels_without_a_read(self):
        self._remake_fs("0")
        (self.backend_dir / "unread.bin").write_bytes(os.urandom(256 * 1024))

        vfd = self.fs.open('/unread.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.fs.release('/unread.bin', vfd)

        self.assertTrue(session.detached)
        self._assert_not_cached("unread.bin")

    def test_streaming_keep_after_close_bytes_and_percent(self):
        # "64K,90%" on a 2 MiB file: 64 KiB is reached first.
        self._remake_fs("64K,90%")
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "custom.bin").write_bytes(payload)

        vfd = self.fs.open('/custom.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.fs.read('/custom.bin', 60 * 1024, 0, vfd)
        with session.lock:
            self.assertFalse(session.readers_consumed)
        self.fs.read('/custom.bin', 4 * 1024, 60 * 1024, vfd)
        with session.lock:
            self.assertTrue(session.readers_consumed)
        self.fs.release('/custom.bin', vfd)

        cache_path = self.cache_dir / "custom.bin"
        self.assertTrue(self._wait_for(cache_path.exists, timeout=8.0))
        self.assertEqual(cache_path.read_bytes(), payload)

    def test_streaming_keep_after_close_full_percent_cancels_partial_reader(self):
        # "100%": only a reader of the whole file qualifies, and by then every
        # byte has arrived, so a close with anything missing cancels.
        self._remake_fs("100%")
        self.backend.range_delay = 0.03
        # 4 MiB so the worker, running alongside the 768 KiB read, cannot
        # finish the file before the close.
        payload = os.urandom(4 * 1024 * 1024)
        (self.backend_dir / "most.bin").write_bytes(payload)

        vfd = self.fs.open('/most.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.fs.read('/most.bin', 768 * 1024, 0, vfd)
        self.fs.release('/most.bin', vfd)

        self.assertTrue(session.detached)
        self.assertTrue(self._wait_for(lambda: session.io_fd == -1, timeout=3.0))
        self._assert_not_cached("most.bin")

    def test_streaming_prefetch_continues_after_consuming_reader_release(self):
        # 4 chunks of 32 KiB read sequentially reach the keep-after-close
        # threshold (min(4 chunks, half the file)), so read-ahead outlives
        # the close.
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "orphan.bin").write_bytes(payload)

        vfd = self.fs.open('/orphan.bin', os.O_RDONLY)
        for offset in range(0, 4 * 32 * 1024, 16 * 1024):
            self.assertEqual(
                self.fs.read('/orphan.bin', 16 * 1024, offset, vfd),
                payload[offset:offset + 16 * 1024],
            )
        self.fs.release('/orphan.bin', vfd)

        self.assertTrue(
            self._wait_for(
                lambda: '/orphan.bin' not in self.fs._prefetch_sessions,
                timeout=8.0,
            )
        )

        cache_path = self.cache_dir / "orphan.bin"
        partial_path = self.cache_dir / "orphan.bin.storage.partial"
        self.assertTrue(cache_path.exists())
        self.assertFalse(partial_path.exists())

    def _real_fd(self, vfd):
        with self.fs._fd_lock:
            return self.fs._fd_map[vfd].real_fd

    def test_streaming_open_reads_the_session_inode_when_its_path_is_gone(self):
        # The attached session's partial path no longer names its file (a
        # rename race, or the path was removed); the reader still opens the
        # session's own inode instead of failing or opening another file.
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "race.bin").write_bytes(payload)
        seed_vfd = self.fs.open('/race.bin', os.O_RDONLY)
        session = self._session_for(seed_vfd)
        self.assertEqual(self.fs.read('/race.bin', 4096, 0, seed_vfd), payload[:4096])
        session.partial_cache_path.unlink()

        retry_vfd = self.fs.open('/race.bin', os.O_RDONLY)
        self.assertIs(self._session_for(retry_vfd), session)
        self.assertEqual(os.fstat(self._real_fd(retry_vfd)).st_ino, os.fstat(session.io_fd).st_ino)
        self.assertEqual(self.fs.read('/race.bin', 4096, 0, retry_vfd), payload[:4096])
        self.fs.release('/race.bin', retry_vfd)
        self.fs.release('/race.bin', seed_vfd)

    def test_state_xattr_is_written_to_the_session_inode_not_its_path(self):
        # R2-N5: a session's state never lands on another file at its path.
        manager = self.fs._streaming_manager
        (self.backend_dir / "state.bin").write_bytes(os.urandom(64 * 1024))
        vfd = self.fs.open('/state.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        partial = session.partial_cache_path
        os.rename(partial, self.cache_dir / "aside")
        partial.write_bytes(b"successor")
        manager._update_streaming_state_xattr(session, "probe-state")
        with self.assertRaises(OSError):
            os.getxattr(str(partial), self.fs._STREAM_STATE_XATTR)
        state = json.loads(os.getxattr(session.io_fd, self.fs._STREAM_STATE_XATTR))
        self.assertEqual(state["status"], "probe-state")
        partial.unlink()
        os.rename(self.cache_dir / "aside", partial)
        self.fs.release('/state.bin', vfd)

    def test_attached_open_keeps_its_session_inode_when_a_successor_takes_the_path(self):
        # Council round 2 on #190 (R2-C1): an open attaches to session A and,
        # before it opens a descriptor, A fails and another open replaces it
        # with B at the same partial path. Opened by path, the first opener
        # would read B's sparse file through A's range map: zeros for bytes
        # A has. It must get A's inode.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "swap.bin").write_bytes(payload)
        vfd_a = self.fs.open('/swap.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        self.assertEqual(self.fs.read('/swap.bin', 4096, 0, vfd_a), payload[:4096])

        real_create = manager._create_or_attach_prefetch_session
        successor = {}

        def attach_then_replace(virtual_path, canonical_path, **kwargs):
            attached = real_create(virtual_path, canonical_path, **kwargs)
            self.assertIs(attached, session_a)
            with session_a.lock:
                session_a.error = OSError(errno.EHOSTUNREACH, "simulated drop")
                manager._schedule_background(session_a)
            successor["session"] = real_create(virtual_path, canonical_path)
            return attached

        with patch.object(manager, "_create_or_attach_prefetch_session", side_effect=attach_then_replace):
            vfd_c = self.fs.open('/swap.bin', os.O_RDONLY)
        session_b = successor["session"]
        self.assertIsInstance(session_b, PrefetchSession)
        self.assertIsNot(session_b, session_a)
        self.assertIs(self._session_for(vfd_c), session_a)
        self.assertEqual(os.stat(session_a.partial_cache_path).st_ino, os.fstat(session_b.io_fd).st_ino)
        self.assertEqual(os.fstat(self._real_fd(vfd_c)).st_ino, os.fstat(session_a.io_fd).st_ino)
        # A's bytes, not B's hole.
        self.assertEqual(self.fs.read('/swap.bin', 4096, 0, vfd_c), payload[:4096])
        self.fs.release('/swap.bin', vfd_c)
        self.fs.release('/swap.bin', vfd_a)
        manager._release_prefetch_session(session_b)

    def test_streaming_release_drops_reader_ref_when_close_fails(self):
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "closefail.bin").write_bytes(payload)

        vfd = self.fs.open('/closefail.bin', os.O_RDONLY)
        with self.fs._fd_lock:
            entry = self.fs._fd_map[vfd]
        self.assertIsNotNone(entry.prefetch_session)

        with self.assertRaises(FuseOSError) as ctx:
            with patch("storage.fs.os.close", side_effect=OSError(errno.EIO, "simulated close failure")):
                self.fs.release('/closefail.bin', vfd)

        self.assertEqual(ctx.exception.errno, errno.EIO)
        with entry.prefetch_session.lock:
            self.assertEqual(entry.prefetch_session.refcount, 0)
        with self.fs._fd_lock:
            self.assertNotIn(vfd, self.fs._fd_map)

    def test_streaming_release_before_first_read_cleans_session(self):
        for index in range(4):
            payload = os.urandom(64 * 1024)
            (self.backend_dir / f"idle-{index}.bin").write_bytes(payload)

        for index in range(3):
            path = f"/idle-{index}.bin"
            vfd = self.fs.open(path, os.O_RDONLY)
            self.fs.release(path, vfd)

            partial_path = self.cache_dir / f"idle-{index}.bin.storage.partial"
            final_path = self.cache_dir / f"idle-{index}.bin"
            self.assertFalse(partial_path.exists())
            self.assertFalse(final_path.exists())

        self.assertTrue(self._wait_for(lambda: len(self.fs._prefetch_sessions) == 0, timeout=3.0))

        vfd = self.fs.open('/idle-3.bin', os.O_RDONLY)
        with self.fs._fd_lock:
            entry = self.fs._fd_map[vfd]
        self.assertIsNotNone(entry.prefetch_session)
        self.fs.release('/idle-3.bin', vfd)

    def test_streaming_release_before_first_read_marks_cancelled_not_failed(self):
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "cancelled.bin").write_bytes(payload)

        with patch.object(
            self.fs._streaming_manager,
            "_cleanup_cancelled_session",
            wraps=self.fs._streaming_manager._cleanup_cancelled_session,
        ) as cancelled_cleanup:
            with patch.object(
                self.fs._streaming_manager,
                "_cleanup_failed_session",
                wraps=self.fs._streaming_manager._cleanup_failed_session,
            ) as failed_cleanup:
                vfd = self.fs.open('/cancelled.bin', os.O_RDONLY)
                self.fs.release('/cancelled.bin', vfd)

                self.assertTrue(self._wait_for(lambda: len(self.fs._prefetch_sessions) == 0, timeout=3.0))
                # The stop unregisters at once; the worker's tail, which runs
                # the cancelled cleanup, follows on its own thread.
                self.assertTrue(self._wait_for(lambda: cancelled_cleanup.call_count >= 1, timeout=3.0))
                self.assertEqual(failed_cleanup.call_count, 0)


    def _session_for(self, vfd):
        with self.fs._fd_lock:
            session = self.fs._fd_map[vfd].prefetch_session
        self.assertIsNotNone(session)
        return session

    def test_cancel_refuses_a_finalizing_download(self):
        # All bytes arrived (prefetch_complete) but finalize has not run: a
        # cancel then would race finalize, so it reports busy and changes
        # nothing, even with no readers.
        (self.backend_dir / "finalizing.bin").write_bytes(os.urandom(128 * 1024))
        manager = self.fs._streaming_manager
        vfd = self.fs.open('/finalizing.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        try:
            with session.lock:
                # As if the last reader had closed: refcount 0 is otherwise
                # cancellable, so only prefetch_complete makes this busy.
                readers, session.refcount = session.refcount, 0
                session.prefetch_complete = True
            try:
                self.assertEqual(manager.cancel_download_session(session.session_id), "busy")
                self.assertEqual(manager.cancel_download_session_with_reason(session.session_id),
                                 ("busy", "finalizing"))
                with session.lock:
                    self.assertFalse(session.stop_requested)
                row, = manager.list_download_sessions()
                self.assertEqual(row["status"], "finalizing")
                with session.lock:
                    session.prefetch_complete = False
                    session.error = OSError(5, "simulated member failure")
                try:
                    self.assertEqual(manager.cancel_download_session_with_reason(session.session_id),
                                     ("busy", "stopping"))
                finally:
                    with session.lock:
                        session.error = None
            finally:
                with session.lock:
                    session.refcount = readers
                    session.prefetch_complete = False
        finally:
            self.fs.release('/finalizing.bin', vfd)

    def test_streaming_unread_session_uses_no_worker_and_reopens_fresh(self):
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "reopen.bin").write_bytes(payload)

        vfd_a = self.fs.open('/reopen.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        self.assertEqual(self.fs._streaming_stats_snapshot()["download_workers"], 0)
        self.fs.release('/reopen.bin', vfd_a)
        self.assertTrue(session_a.detached)
        self.assertTrue(session_a.background_finished.is_set())
        self.assertEqual(session_a.io_fd, -1)

        vfd_b = self.fs.open('/reopen.bin', os.O_RDONLY)
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session_a)
        self.assertEqual(self.fs.read('/reopen.bin', len(payload), 0, vfd_b), payload)
        self.fs.release('/reopen.bin', vfd_b)
        self.assertTrue(session_b.background_finished.wait(timeout=3.0))
        self.assertEqual((self.cache_dir / "reopen.bin").read_bytes(), payload)

    def test_streaming_stop_and_finalize_cannot_both_proceed(self):
        # The stop decision and the detach must be one session.lock section.
        # Right after release's stop section exits, run what a worker
        # finishing the last chunk would do: complete the ranges and
        # finalize. Finalize must see the session detached and not rename the
        # partial (which a successor may already own) into the cache as CLEAN.
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "gap.bin").write_bytes(payload)
        manager = self.fs._streaming_manager
        # The real worker cannot finish the file first: nothing is read, so
        # it waits for a first read until the stop wakes it.

        vfd = self.fs.open('/gap.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        real_lock = session.lock
        test_thread = threading.get_ident()
        state = {"depth": 0, "fired": False}

        def worker_finishes_last_chunk():
            with real_lock:
                session.available_ranges = [(0, session.file_size)]
                session.prefetch_complete = True
            manager._finalize_streaming_session(session)

        class GapLock:
            def __enter__(proxy):
                real_lock.acquire()
                if threading.get_ident() == test_thread:
                    state["depth"] += 1
                return proxy

            def __exit__(proxy, *exc):
                fire = False
                if threading.get_ident() == test_thread:
                    state["depth"] -= 1
                    fire = state["depth"] == 0 and session.stop_requested and not state["fired"]
                real_lock.release()
                if fire:
                    state["fired"] = True
                    worker_finishes_last_chunk()
                return False

            def acquire(proxy, *args, **kwargs):
                return real_lock.acquire(*args, **kwargs)

            def release(proxy):
                real_lock.release()

        session.lock = GapLock()
        try:
            self.fs.release('/gap.bin', vfd)
        finally:
            session.lock = real_lock

        self.assertTrue(state["fired"])
        self.assertTrue(session.detached)
        self.assertFalse(session.finalized)
        self.assertFalse((self.cache_dir / "gap.bin").exists())
        self.assertFalse((self.cache_dir / "gap.bin.storage.partial").exists())
        self.assertFalse(self.fs.cache_manager.is_cached("/gap.bin"))
        self.assertIsNone(self.fs.state_manager.get_file_metadata("/gap.bin"))

    def test_streaming_failed_session_cleanup_is_single_shot(self):
        # The worker's tail and release can both clean up one failed session.
        # A successor created after the first cleanup must survive the second.
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "twice.bin").write_bytes(payload)
        partial_path = self.cache_dir / "twice.bin.storage.partial"
        manager = self.fs._streaming_manager

        vfd_a = self.fs.open('/twice.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        with session_a.lock:
            session_a.error = OSError(errno.EIO, "simulated failure")
            manager._schedule_background(session_a)
        self.assertTrue(session_a.background_finished.wait(timeout=3.0))

        # First cleanup, as the worker's tail runs it once no reader is left:
        # claimed, then run.
        with session_a.lock:
            self.assertTrue(manager._claim_failed_cleanup(session_a))
        manager._cleanup_failed_session(session_a)
        self.assertFalse(partial_path.exists())

        # A successor session takes the path (it is open by two handles here
        # only because the test keeps vfd_a to release it afterwards).
        vfd_b = self.fs.open('/twice.bin', os.O_RDONLY)
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session_a)
        partial_inode = partial_path.stat().st_ino

        # Second cleanup, through release of the failed session's reader. It
        # stops at failed_cleanup_claimed (the first cleanup claimed it), so
        # it never reaches the detached guard in promote/claim; that guard is
        # covered by test_streaming_stopped_session_leaves_successor_partial_alone.
        self.fs.release('/twice.bin', vfd_a)

        self.assertTrue(partial_path.exists())
        self.assertEqual(partial_path.stat().st_ino, partial_inode)
        with self.fs._prefetch_sessions_lock:
            self.assertIs(self.fs._prefetch_sessions.get('/twice.bin'), session_b)
        self.assertEqual(self.fs.read('/twice.bin', 4096, 0, vfd_b), payload[:4096])
        self.fs.release('/twice.bin', vfd_b)

    def test_streaming_stopped_session_leaves_successor_partial_alone(self):
        # Once stopped, a session no longer owns the partial path: its late
        # cleanup, failure promotion and state xattr updates must not touch
        # the file a new session for the same path created there.
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "successor.bin").write_bytes(payload)
        partial_path = self.cache_dir / "successor.bin.storage.partial"
        cache_path = self.cache_dir / "successor.bin"
        manager = self.fs._streaming_manager

        vfd_a = self.fs.open('/successor.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        self.fs.release('/successor.bin', vfd_a)
        self.assertTrue(session_a.detached)
        self.assertFalse(partial_path.exists())

        # The successor's worker cannot fetch or finish: it waits for a
        # first read, and none happens until the checks below are done.
        vfd_b = self.fs.open('/successor.bin', os.O_RDONLY)
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session_a)
        self.assertTrue(partial_path.exists())
        partial_inode = partial_path.stat().st_ino
        state_before = os.getxattr(str(partial_path), self.fs._STREAM_STATE_XATTR)

        with session_a.lock:
            session_a.error = OSError(errno.EIO, "late failure")
            session_a.available_ranges = [(0, 4096)]
            self.assertTrue(manager._claim_failed_cleanup(session_a))
        manager._update_streaming_state_xattr(session_a, "error")
        manager._cleanup_failed_session(session_a)
        manager._cleanup_cancelled_session(session_a)
        manager._finalize_streaming_session(session_a)

        self.assertTrue(partial_path.exists())
        self.assertEqual(partial_path.stat().st_ino, partial_inode)
        self.assertFalse(cache_path.exists())
        self.assertEqual(os.getxattr(str(partial_path), self.fs._STREAM_STATE_XATTR), state_before)
        with self.fs._prefetch_sessions_lock:
            self.assertIs(self.fs._prefetch_sessions.get('/successor.bin'), session_b)

        self.assertEqual(self.fs.read('/successor.bin', 4096, 0, vfd_b), payload[:4096])
        self.fs.release('/successor.bin', vfd_b)


    def _assert_not_cached(self, name):
        self.assertFalse((self.cache_dir / name).exists())
        self.assertFalse((self.cache_dir / f"{name}.storage.partial").exists())
        self.assertFalse(self.fs.cache_manager.is_cached(f"/{name}"))
        self.assertIsNone(self.fs.state_manager.get_file_metadata(f"/{name}"))

    def test_streaming_small_read_then_close_does_not_fetch_whole_file(self):
        # A content sniff: a few KiB from the start, then close. The session
        # stops; nothing is renamed into the cache or recorded.
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "sniff.bin").write_bytes(payload)

        vfd = self.fs.open('/sniff.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.assertEqual(self.fs.read('/sniff.bin', 4096, 0, vfd), payload[:4096])
        self.fs.release('/sniff.bin', vfd)

        with self.fs._prefetch_sessions_lock:
            self.assertNotIn('/sniff.bin', self.fs._prefetch_sessions)
        self.assertTrue(session.background_finished.wait(timeout=3.0))
        self.assertEqual(session.io_fd, -1)
        with session.lock:
            fetched = sum(end - start for start, end in session.available_ranges)
        self.assertLess(fetched, len(payload))
        time.sleep(0.3)
        self._assert_not_cached("sniff.bin")

    def test_streaming_scattered_small_reads_do_not_count_as_consumption(self):
        # A thumbnailer: small reads at scattered offsets add up past the
        # threshold but no contiguous span reaches it.
        self.backend.range_delay = 0.03
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "thumb.bin").write_bytes(payload)

        vfd = self.fs.open('/thumb.bin', os.O_RDONLY)
        # 8 reads of 24 KiB (192 KiB in all) against a 128 KiB threshold,
        # spaced 8 chunks apart so the worker, which follows the reader,
        # cannot finish the file before the close.
        for offset in range(0, len(payload), 256 * 1024):
            self.assertEqual(
                self.fs.read('/thumb.bin', 24 * 1024, offset, vfd),
                payload[offset:offset + 24 * 1024],
            )
        session = self._session_for(vfd)
        with session.lock:
            self.assertFalse(session.readers_consumed)
        self.fs.release('/thumb.bin', vfd)

        self.assertTrue(self._wait_for(lambda: session.io_fd == -1, timeout=3.0))
        self._assert_not_cached("thumb.bin")

    def test_streaming_reopen_after_stop_while_worker_mid_chunk(self):
        # The stop lands while the worker is mid-chunk, and release returns
        # without waiting for it. The reopen right after gets a fresh
        # session on a fresh partial file; the old worker's late write goes
        # to its own unlinked inode, and the new session caches correct bytes.
        self.backend.range_delay = 0.3
        payload = os.urandom(512 * 1024)
        (self.backend_dir / "midchunk.bin").write_bytes(payload)

        vfd_a = self.fs.open('/midchunk.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        # One chunk, so the worker starts read-ahead.
        self.assertEqual(self.fs.read('/midchunk.bin', 32 * 1024, 0, vfd_a), payload[:32 * 1024])
        self.assertTrue(self._wait_for(lambda: bool(session_a.in_flight_ranges), timeout=2.0))

        self.fs.release('/midchunk.bin', vfd_a)
        self.assertTrue(session_a.detached)
        self.assertFalse(session_a.background_finished.is_set())

        vfd_b = self.fs.open('/midchunk.bin', os.O_RDONLY)
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session_a)
        for offset in range(0, len(payload), 64 * 1024):
            self.assertEqual(
                self.fs.read('/midchunk.bin', 64 * 1024, offset, vfd_b),
                payload[offset:offset + 64 * 1024],
            )
        self.fs.release('/midchunk.bin', vfd_b)

        self.assertTrue(self._wait_for(lambda: session_a.io_fd == -1, timeout=3.0))
        cache_path = self.cache_dir / "midchunk.bin"
        self.assertTrue(self._wait_for(cache_path.exists, timeout=8.0))
        self.assertEqual(cache_path.read_bytes(), payload)

    def test_streaming_stopping_release_does_not_wait_for_the_worker(self):
        # A release that waited for a worker mid-chunk would hold the release
        # (and, with the single-threaded loop, every other operation) for the
        # fetch.
        self.backend.range_delay = 1.5
        payload = os.urandom(512 * 1024)
        (self.backend_dir / "slow.bin").write_bytes(payload)

        vfd = self.fs.open('/slow.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        # One chunk, so the worker starts read-ahead.
        self.fs.read('/slow.bin', 32 * 1024, 0, vfd)
        self.assertTrue(self._wait_for(lambda: bool(session.in_flight_ranges), timeout=3.0))

        started = time.monotonic()
        self.fs.release('/slow.bin', vfd)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertTrue(session.detached)
        self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertEqual(session.io_fd, -1)
        self._assert_not_cached("slow.bin")

    def test_streaming_reopen_after_stop_restarts_cleanly(self):
        self.backend.range_delay = 0.03
        payload = os.urandom(1024 * 1024)
        (self.backend_dir / "again.bin").write_bytes(payload)

        vfd = self.fs.open('/again.bin', os.O_RDONLY)
        first = self._session_for(vfd)
        self.fs.read('/again.bin', 4096, 0, vfd)
        self.fs.release('/again.bin', vfd)
        self.assertTrue(first.detached)

        vfd = self.fs.open('/again.bin', os.O_RDONLY)
        second = self._session_for(vfd)
        self.assertIsNot(second, first)
        self.assertEqual(self.fs.read('/again.bin', 8192, 300 * 1024, vfd), payload[300 * 1024:308 * 1024])
        self.fs.release('/again.bin', vfd)
        self.assertTrue(self._wait_for(lambda: second.io_fd == -1, timeout=3.0))
        self._assert_not_cached("again.bin")

    def test_streaming_session_complete_before_finalize_is_not_stopped(self):
        # All bytes arrived but the worker has not renamed yet when the last
        # reader closes: the close must not cancel it.
        payload = os.urandom(16 * 1024)
        (self.backend_dir / "done.bin").write_bytes(payload)
        manager = self.fs._streaming_manager
        real_finalize = manager._finalize_streaming_session
        gate = threading.Event()

        def held_finalize(session):
            gate.wait(timeout=5.0)
            real_finalize(session)

        with patch.object(manager, "_finalize_streaming_session", side_effect=held_finalize):
            vfd = self.fs.open('/done.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read('/done.bin', len(payload), 0, vfd), payload)
            with session.lock:
                self.assertTrue(session.prefetch_complete)
                self.assertFalse(session.finalized)
            releaser = threading.Thread(target=self.fs.release, args=('/done.bin', vfd))
            releaser.start()
            self.assertTrue(self._wait_for(lambda: session.refcount == 0, timeout=2.0))
            self.assertFalse(session.detached)
            gate.set()
            releaser.join(timeout=5.0)

        cache_path = self.cache_dir / "done.bin"
        self.assertTrue(self._wait_for(cache_path.exists, timeout=5.0))
        self.assertEqual(cache_path.read_bytes(), payload)


    def _release_in_thread(self, path, vfd):
        releaser = threading.Thread(target=self.fs.release, args=(path, vfd), daemon=True)
        releaser.start()
        return releaser

    def test_streaming_failed_release_does_not_wait_for_worker_mid_fetch(self):
        # A foreground fetch fails while the worker is blocked in a remote
        # read. The last release must return without waiting for that read
        # (with the single-threaded loop it would stall the mount); the
        # worker cleans up when it ends.
        self.backend.worker_gate = threading.Event()
        payload = os.urandom(256 * 1024)
        (self.backend_dir / "errjoin.bin").write_bytes(payload)
        partial_path = self.cache_dir / "errjoin.bin.storage.partial"

        vfd = self.fs.open('/errjoin.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        # One chunk, so the worker starts read-ahead.
        self.assertEqual(self.fs.read('/errjoin.bin', 32 * 1024, 0, vfd), payload[:32 * 1024])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3.0))

        self.backend.fail_after_offset = 128 * 1024
        with self.assertRaises(FuseOSError):
            self.fs.read('/errjoin.bin', 4096, 192 * 1024, vfd)

        releaser = self._release_in_thread('/errjoin.bin', vfd)
        releaser.join(timeout=1.0)
        self.assertFalse(releaser.is_alive(), "release waited for the worker's remote read")
        self.assertFalse(session.background_finished.is_set())
        self.assertTrue(partial_path.exists())

        self.backend.worker_gate.set()
        self.assertTrue(session.background_finished.wait(timeout=3.0))
        self.assertEqual(session.io_fd, -1)
        self.assertTrue(session.detached)
        self.assertFalse(partial_path.exists())
        with self.fs._prefetch_sessions_lock:
            self.assertNotIn('/errjoin.bin', self.fs._prefetch_sessions)
        # The worker's tail promoted the contiguous prefix it had.
        cached = (self.cache_dir / "errjoin.bin").read_bytes()
        self.assertGreater(len(cached), 0)
        self.assertEqual(cached, payload[:len(cached)])

    def test_streaming_failed_release_after_worker_tail_cleans_up(self):
        # The worker's tail ran while a reader still held the failed session,
        # so it left cleanup to the release. The thread has not ended yet
        # (here held after its tail; in practice, just scheduled out) when
        # the last release comes: release must clean up now, without waiting
        # for the thread, or nothing ever removes the session.
        manager = self.fs._streaming_manager
        real_finish = manager._finish_background_session
        tail_done = threading.Event()
        hold = threading.Event()
        self.addCleanup(hold.set)

        def held_finish(session):
            real_finish(session)
            tail_done.set()
            hold.wait(timeout=10.0)

        payload = os.urandom(128 * 1024)
        (self.backend_dir / "tail.bin").write_bytes(payload)
        partial_path = self.cache_dir / "tail.bin.storage.partial"

        with patch.object(manager, "_finish_background_session", side_effect=held_finish):
            vfd = self.fs.open('/tail.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            with session.lock:
                session.error = OSError(errno.EIO, "simulated failure")
                manager._schedule_background(session)
            self.assertTrue(tail_done.wait(timeout=3.0))
            self.assertFalse(session.background_finished.is_set())
            self.assertTrue(partial_path.exists())

            releaser = self._release_in_thread('/tail.bin', vfd)
            releaser.join(timeout=1.0)
            self.assertFalse(releaser.is_alive(), "release waited for the worker turn")
            self.assertFalse(session.background_finished.is_set())
            self.assertEqual(session.io_fd, -1)
            self.assertTrue(session.detached)
            self.assertFalse(partial_path.exists())
            with self.fs._prefetch_sessions_lock:
                self.assertNotIn('/tail.bin', self.fs._prefetch_sessions)
            hold.set()

    def test_streaming_failed_session_cleaned_by_exactly_one_side(self):
        # Release drops the last ref of a failed session while the worker is
        # just short of its tail; the tail then runs before release goes on.
        # Who cleans up must be decided with the decrement: the tail sees no
        # readers and cleans up, and release must not clean up as well (two
        # cleanups in flight can both pass promotion's detached check).
        manager = self.fs._streaming_manager
        real_finalize = manager._finalize_streaming_session
        real_stop = manager._stop_and_detach_session
        real_cleanup = manager._cleanup_failed_session
        at_tail = threading.Event()
        go_tail = threading.Event()
        self.addCleanup(go_tail.set)
        cleanups = []

        def held_finalize(session):
            at_tail.set()
            go_tail.wait(timeout=5.0)
            real_finalize(session)

        def stop_then_tail(session):
            result = real_stop(session)
            go_tail.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))
            return result

        def counted_cleanup(session):
            cleanups.append(threading.current_thread().name)
            real_cleanup(session)

        payload = os.urandom(128 * 1024)
        (self.backend_dir / "once.bin").write_bytes(payload)

        with patch.object(manager, "_finalize_streaming_session", side_effect=held_finalize), \
                patch.object(manager, "_stop_and_detach_session", side_effect=stop_then_tail), \
                patch.object(manager, "_cleanup_failed_session", side_effect=counted_cleanup):
            vfd = self.fs.open('/once.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            with session.lock:
                session.error = OSError(errno.EIO, "simulated failure")
                manager._schedule_background(session)
            self.assertTrue(at_tail.wait(timeout=3.0))
            self.fs.release('/once.bin', vfd)

        self.assertTrue(session.background_finished.is_set())
        self.assertEqual(len(cleanups), 1, cleanups)
        self.assertTrue(cleanups[0].startswith("storage-prefetch-"), cleanups)
        self.assertEqual(session.io_fd, -1)
        self.assertTrue(session.detached)

    def test_streaming_concurrent_first_opens_share_one_partial(self):
        # Two opens of one uncached file both miss the registry and prepare a
        # partial before either registers. The loser attaches to the winner;
        # neither preparation may remove or replace the file the registered
        # session writes, and both readers must see the file's bytes.
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "race.bin").write_bytes(payload)
        partial_path = self.cache_dir / "race.bin.storage.partial"
        import storage.streaming as streaming_module
        real_session_cls = streaming_module.PrefetchSession
        first_prepared = threading.Event()
        second_prepared = threading.Event()
        go_first = threading.Event()
        go_second = threading.Event()
        self.addCleanup(go_first.set)
        self.addCleanup(go_second.set)
        calls = []
        calls_lock = threading.Lock()

        def paused_session(**kwargs):
            # Runs after the partial is prepared, before registration.
            with calls_lock:
                calls.append(threading.current_thread().name)
                first = len(calls) == 1
            if first:
                first_prepared.set()
                go_first.wait(timeout=5.0)
            else:
                second_prepared.set()
                go_second.wait(timeout=5.0)
            return real_session_cls(**kwargs)

        results = {}

        def opener(name):
            try:
                # The unlocked body: StorageFS.open holds the path's lock, so
                # two opens of one path never reach the registry together
                # through it; this drives the streaming manager's own guard.
                results[name] = self.fs._open('/race.bin', os.O_RDONLY)
            except Exception as exc:
                results[name] = exc

        with patch.object(streaming_module, "PrefetchSession", side_effect=paused_session):
            first = threading.Thread(target=opener, args=("first",), name="opener-first")
            second = threading.Thread(target=opener, args=("second",), name="opener-second")
            first.start()
            self.assertTrue(first_prepared.wait(timeout=3.0))
            second.start()
            self.assertTrue(second_prepared.wait(timeout=3.0))
            go_first.set()
            first.join(timeout=5.0)
            go_second.set()
            second.join(timeout=5.0)

        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertIsInstance(results["first"], int, results["first"])
        self.assertIsInstance(results["second"], int, results["second"])
        session = self._session_for(results["first"])
        self.assertIs(self._session_for(results["second"]), session)
        self.assertTrue(partial_path.exists())
        self.assertEqual(os.fstat(session.io_fd).st_ino, partial_path.stat().st_ino)
        self.assertEqual(
            [p.name for p in self.cache_dir.iterdir() if p.name.endswith(".storage.partial")],
            ["race.bin.storage.partial"],
        )

        for vfd in (results["first"], results["second"]):
            for offset in range(0, len(payload), 32 * 1024):
                self.assertEqual(
                    self.fs.read('/race.bin', 32 * 1024, offset, vfd),
                    payload[offset:offset + 32 * 1024],
                )
        self.fs.release('/race.bin', results["first"])
        self.fs.release('/race.bin', results["second"])
        cache_path = self.cache_dir / "race.bin"
        self.assertTrue(self._wait_for(cache_path.exists, timeout=5.0))
        self.assertEqual(cache_path.read_bytes(), payload)

    def test_streaming_first_open_replaces_orphan_partial(self):
        # A partial a detached session failed to unlink is left at the path.
        # The next session's registration renames its own file over it.
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "orphan-partial.bin").write_bytes(payload)
        partial_path = self.cache_dir / "orphan-partial.bin.storage.partial"
        partial_path.write_bytes(b"stale" * 100)
        orphan_inode = partial_path.stat().st_ino

        vfd = self.fs.open('/orphan-partial.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.assertNotEqual(partial_path.stat().st_ino, orphan_inode)
        self.assertEqual(os.fstat(session.io_fd).st_ino, partial_path.stat().st_ino)
        self.assertEqual(partial_path.stat().st_size, len(payload))
        self.assertEqual(
            [p.name for p in self.cache_dir.iterdir() if p.name.endswith(".storage.partial")],
            ["orphan-partial.bin.storage.partial"],
        )
        self.assertEqual(self.fs.read('/orphan-partial.bin', 4096, 0, vfd), payload[:4096])
        self.fs.release('/orphan-partial.bin', vfd)

    def test_default_qualification_and_window_for_a_two_gib_file(self):
        mib = 1024 ** 2
        self._remake_fs(keep_after_close=None, chunk_size=mib)
        manager = self.fs._streaming_manager
        # A synthetic session gives the planner a realistic file size
        # without allocating or transferring a 2 GiB payload.
        session = PrefetchSession(
            canonical_path="/large.bin", virtual_path="/large.bin",
            backend=self.backend, file_size=2048 * mib, chunk_size=mib, io_fd=-1,
            final_cache_path=self.cache_dir / "large.bin",
            partial_cache_path=self.cache_dir / "large.bin.storage.partial",
        )
        with session.lock:
            manager._record_foreground_read(session, 0, mib)
            session.has_foreground_read = True
            self.assertFalse(session.readers_consumed)
            self.assertEqual(manager._next_background_fetch(session), ((mib, 2 * mib), False))
            session.available_ranges = [(0, 4 * mib)]
            self.assertEqual(manager._next_background_fetch(session), ((4 * mib, 5 * mib), False))
            session.available_ranges = [(0, 5 * mib)]
            self.assertIsNone(manager._next_background_fetch(session))

            manager._record_foreground_read(session, 1024 * mib, 1200 * mib)
            manager._record_foreground_read(session, mib, 644_245_094)
            self.assertFalse(session.readers_consumed)
            manager._record_foreground_read(session, 644_245_094, 644_245_095)
            self.assertTrue(session.readers_consumed)

    def test_constructor_refuses_a_window_that_set_would_refuse(self):
        # Checked before the download pool starts, so nothing is left running.
        from unittest import mock
        from storage.streaming import StreamingReadManager
        from storage.streaming_settings import MAX_READ_AHEAD_WINDOW
        for bad in (MAX_READ_AHEAD_WINDOW + 1, -1, True):
            with self.subTest(value=bad):
                with self.assertRaisesRegex(ValueError, "read-ahead window"):
                    StreamingReadManager(
                        cache_manager=mock.Mock(), state_manager=mock.Mock(),
                        logger=mock.Mock(), get_config=mock.Mock(),
                        select_stream_source=mock.Mock(), streaming_reads=True,
                        streaming_chunk_size=1024 * 1024,
                        partial_suffix=".partial", stream_state_xattr="user.storage.stream",
                        read_ahead_window=bad,
                    )

    def test_control_window_round_trips_the_integer_that_get_reports(self):
        # A JSON client reads the window as an integer and can send it back.
        manager = self.fs._streaming_manager
        request = manager._handle_control_request
        limits = request(json.dumps({"command": "streaming.get"}))["limits"]
        window = limits["streaming_read_ahead_window"]
        self.assertIsInstance(window, int)
        updated = request(json.dumps({
            "command": "streaming.set",
            "limits": {"streaming_read_ahead_window": window + 1},
        }))["limits"]
        self.assertEqual(window + 1, updated["streaming_read_ahead_window"])
        updated = request(json.dumps({
            "command": "streaming.set", "limits": {"streaming_read_ahead_window": 0},
        }))["limits"]
        self.assertEqual(0, updated["streaming_read_ahead_window"])

        for bad in (-1, True, 4.0, None, [1]):
            with self.subTest(value=bad):
                with self.assertRaisesRegex(ControlError, "streaming_read_ahead_window"):
                    request(json.dumps({
                        "command": "streaming.set",
                        "limits": {"streaming_read_ahead_window": bad},
                    }))
        self.assertEqual(0, manager.download_limits()["streaming_read_ahead_window"])

        # A percentage too precise to report is refused before it is
        # installed, so the policy and later gets are unaffected.
        policy = limits["streaming_keep_after_close"]
        with self.assertRaisesRegex(ControlError, "decimal places"):
            request(json.dumps({
                "command": "streaming.set",
                "limits": {"streaming_keep_after_close": "all:0." + "0" * 4299 + "1%"},
            }))
        self.assertEqual(policy, request(json.dumps({"command": "streaming.get"}))
                         ["limits"]["streaming_keep_after_close"])

        # keep-after-close stays string-only: get reports a structure, not
        # the string set accepts.
        with self.assertRaisesRegex(ControlError, "streaming_keep_after_close"):
            request(json.dumps({
                "command": "streaming.set",
                "limits": {"streaming_keep_after_close": limits["streaming_keep_after_close"]},
            }))

    def test_live_window_shrink_withdraws_speculative_bulk_wait(self):
        chunk = 32 * 1024
        payload = os.urandom(8 * chunk)
        path = "/park-window.bin"
        (self.backend_dir / path[1:]).write_bytes(payload)
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        ready_to_poll = threading.Event()
        waiting = threading.Event()

        def await_bulk(_path, _fetch):
            probe = current_capacity_cancel_probe()
            waiting.set()
            if not ready_to_poll.wait(timeout=5):
                raise AssertionError("bulk wait was never polled")
            reason = probe()
            if reason is None:
                raise AssertionError("obsolete bulk wait was not cancelled")
            raise BulkCapacityCancelled(reason)

        fd = self.fs.open(path, os.O_RDONLY)
        session = self._session_for(fd)
        try:
            with patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
                self.assertEqual(self.fs.read(path, chunk, 0, fd), payload[:chunk])
                self.assertTrue(waiting.wait(timeout=3))
                manager.update_download_limits(streaming_read_ahead_window=0)
                ready_to_poll.set()
                self.assertTrue(self._wait_for(lambda: pool.snapshot()[1:] == (0, 0)))
                with session.lock:
                    self.assertEqual(session.available_ranges, [(0, chunk)])
                    self.assertEqual(session.in_flight_ranges, [])
                    self.assertIsNone(session.error)
                self.assertEqual(self.fs.read(path, 4096, chunk, fd), payload[chunk:chunk + 4096])
            manager.update_download_limits(streaming_read_ahead_window=17)
            self.assertTrue(self._wait_for(lambda: pool.snapshot()[1:] == (0, 0)))
            with session.lock:
                self.assertEqual(session.available_ranges, [(0, chunk + 4096 + 17)])
                self.assertIsNone(session.error)
        finally:
            ready_to_poll.set()
            self.fs.release(path, fd)

    def test_live_window_shrink_ignores_racing_speculative_bulk_timeout(self):
        chunk = 32 * 1024
        payload = os.urandom(8 * chunk)
        path = "/timeout-window.bin"
        (self.backend_dir / path[1:]).write_bytes(payload)
        manager = self.fs._streaming_manager
        pool = manager._download_pool
        waiting = threading.Event()
        deliver_timeout = threading.Event()
        first_wait = True

        def await_bulk(_path, fetch):
            nonlocal first_wait
            if first_wait:
                first_wait = False
                # The pool has made its last poll and selected a timeout.
                self.assertIsNone(current_capacity_cancel_probe()())
                waiting.set()
                if not deliver_timeout.wait(timeout=5):
                    raise AssertionError("bulk timeout was never released")
                raise BulkCapacityTimeout("no bulk SFTP capacity came free")
            return fetch()

        reads, spy = self._record_member_reads()
        with spy, patch.object(self.backend, "run_background_range_read", side_effect=await_bulk):
            fd = self.fs.open(path, os.O_RDONLY)
            session = self._session_for(fd)
            try:
                self.assertEqual(self.fs.read(path, chunk, 0, fd), payload[:chunk])
                self.assertTrue(waiting.wait(timeout=3))
                original_window = manager.download_limits()["streaming_read_ahead_window"]
                manager.update_download_limits(streaming_read_ahead_window=0)
                self.assertEqual(self.fs.read(path, 4096, chunk, fd), payload[chunk:chunk + 4096])
                # Restore the original value before the timeout is handled.
                manager.update_download_limits(streaming_read_ahead_window=original_window)
                deliver_timeout.set()
                self.assertTrue(self._wait_for(lambda: pool.snapshot()[1:] == (0, 0)))
                with session.lock:
                    self.assertEqual(session.available_ranges, [(0, chunk + 4096 + original_window)])
                    self.assertIsNone(session.error)
                    self.assertFalse(session.readers_consumed)
                background = [(offset, length) for offset, length, is_bg in reads if is_bg]
                self.assertEqual(background[0], (chunk + 4096, chunk))
            finally:
                deliver_timeout.set()
                self.fs.release(path, fd)

    def test_streaming_open_sniffer_does_not_pull_whole_file(self):
        # A reader reads the first chunk, which starts read-ahead, and holds
        # the file open. Until the readers show consumption, read-ahead stays
        # within the configured window past what they read and follows the reader
        # when it moves.
        self.backend.range_delay = 0.005
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "held.bin").write_bytes(payload)
        chunk = 32 * 1024
        window = 96 * 1024 + 17
        manager = self.fs._streaming_manager
        manager.update_download_limits(streaming_read_ahead_window=str(window))
        # create=True so that, without the bound, the test fails on the
        # forbidden fetch below rather than on a missing attribute.
        real_bounded = getattr(manager, "_bounded_read_ahead_range", None)
        real_read_file = self.backend.read_file
        parked_at = []
        background_reads = []

        def spy_bounded(session):
            # The worker asks this under session.lock; None means it is
            # parked at the bound for the reader's current offset.
            result = real_bounded(session)
            if result is None:
                parked_at.append(session.last_foreground_offset)
            return result

        def spy_read_file(virtual_path, offset, size):
            if threading.current_thread().name.startswith("storage-prefetch-"):
                background_reads.append((offset, size))
            return real_read_file(virtual_path, offset, size)

        def fetched(session):
            with session.lock:
                return list(session.available_ranges)

        with patch.object(manager, "_bounded_read_ahead_range", side_effect=spy_bounded, create=True), \
                patch.object(self.backend, "read_file", side_effect=spy_read_file):
            vfd = self.fs.open('/held.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read('/held.bin', chunk, 0, vfd), payload[:chunk])
            first_end = chunk + window
            self.assertTrue(self._wait_for(
                lambda: 0 in parked_at or any(start >= first_end for start, _ in background_reads),
                timeout=5.0,
            ))
            self.assertEqual(fetched(session), [(0, first_end)])
            self.assertTrue(all(start < first_end for start, _ in background_reads), background_reads)

            # The bound follows the reader to a new offset, forward only.
            offset = 1024 * 1024
            self.assertEqual(self.fs.read('/held.bin', 4096, offset, vfd), payload[offset:offset + 4096])
            self.assertTrue(self._wait_for(lambda: offset in parked_at, timeout=5.0))
            second_end = offset + 4096 + window
            self.assertEqual(fetched(session), [(0, first_end), (offset, second_end)])
            self.assertTrue(
                all(start < first_end or offset <= start < second_end for start, _ in background_reads),
                background_reads,
            )
            with session.lock:
                self.assertFalse(session.prefetch_complete)
                self.assertFalse(session.readers_consumed)

            self.fs.release('/held.bin', vfd)
        self.assertTrue(session.detached)
        self._assert_not_cached("held.bin")

    def test_streaming_consuming_reader_lifts_read_ahead_bound(self):
        # Once a contiguous span reaches the threshold, read-ahead runs to the
        # end of the file while the reader still holds it open.
        self.backend.range_delay = 0.005
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "lift.bin").write_bytes(payload)

        vfd = self.fs.open('/lift.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        for offset in range(0, 4 * 32 * 1024, 16 * 1024):
            self.assertEqual(
                self.fs.read('/lift.bin', 16 * 1024, offset, vfd),
                payload[offset:offset + 16 * 1024],
            )
        with session.lock:
            self.assertTrue(session.readers_consumed)
        cache_path = self.cache_dir / "lift.bin"
        self.assertTrue(self._wait_for(cache_path.exists, timeout=8.0))
        self.assertEqual(cache_path.read_bytes(), payload)
        self.fs.release('/lift.bin', vfd)

    def test_streaming_keep_after_close_zero_leaves_read_ahead_unbounded(self):
        # "0" restores the old behaviour while open too: any read counts as
        # consumption, so the worker prefetches the whole file.
        self._remake_fs("0")
        self.backend.range_delay = 0.005
        payload = os.urandom(1024 * 1024)
        (self.backend_dir / "zero.bin").write_bytes(payload)

        vfd = self.fs.open('/zero.bin', os.O_RDONLY)
        self.assertEqual(self.fs.read('/zero.bin', 4096, 0, vfd), payload[:4096])
        cache_path = self.cache_dir / "zero.bin"
        # 32 sequential turns; generous for loaded gate hosts.
        self.assertTrue(self._wait_for(cache_path.exists, timeout=30.0))
        self.assertEqual(cache_path.read_bytes(), payload)
        self.fs.release('/zero.bin', vfd)

    def test_streaming_span_trim_keeps_the_latest_read(self):
        # Past the tracked-span bound the shortest span is dropped, but never
        # the one the latest read joined: the read-ahead bound is measured
        # from it, and sequential short reads must be able to grow it.
        payload = os.urandom(4 * 1024 * 1024)
        (self.backend_dir / "spans.bin").write_bytes(payload)
        manager = self.fs._streaming_manager
        vfd = self.fs.open('/spans.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        with session.lock:
            for index in range(64):
                manager._record_foreground_read(session, index * 64 * 1024, index * 64 * 1024 + 2048)
            manager._record_foreground_read(session, 4096 * 1024 - 1024, 4096 * 1024 - 512)
            spans = list(session.foreground_read_spans)
            self.assertFalse(session.readers_consumed)
        self.assertEqual(len(spans), 64)
        self.assertIn((4096 * 1024 - 1024, 4096 * 1024 - 512), spans)
        self.fs.release('/spans.bin', vfd)


    def _record_member_reads(self, on_background_read=None):
        """Patch the backend to log (offset, size, background) per range read."""
        reads = []
        real_read_file = self.backend.read_file

        def spy_read_file(virtual_path, offset, size):
            background = threading.current_thread().name.startswith("storage-prefetch-")
            reads.append((offset, size, background))
            data = real_read_file(virtual_path, offset, size)
            if background and on_background_read is not None:
                on_background_read()
            return data

        return reads, patch.object(self.backend, "read_file", side_effect=spy_read_file)

    def _sniff(self, name, size, read_size=4096):
        payload = os.urandom(size)
        (self.backend_dir / name).write_bytes(payload)
        reads, spy = self._record_member_reads()
        with spy:
            vfd = self.fs.open(f'/{name}', os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read(f'/{name}', read_size, 0, vfd), payload[:read_size])
            self.fs.release(f'/{name}', vfd)
            # The release stops the worker; once it has exited, every range
            # read the session will ever make is in reads.
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        return reads

    def test_streaming_sniff_requests_only_what_it_reads(self):
        # A content-type sniff of an uncached multi-MiB file at the default
        # 1 MiB chunk: the member is asked for the 4 KiB read, nothing else.
        self._remake_fs(keep_after_close=None, chunk_size=1024 * 1024)
        reads = self._sniff("sniff-large.bin", 6 * 1024 * 1024)
        self.assertEqual(reads, [(0, 4096, False)])
        self._assert_not_cached("sniff-large.bin")

    def test_streaming_sniff_of_file_under_one_chunk_is_not_kept(self):
        # Below one chunk the old rounding fetched the whole file, which then
        # finalized into the cache.
        self._remake_fs(keep_after_close=None, chunk_size=1024 * 1024)
        reads = self._sniff("sniff-small.bin", 700 * 1024)
        self.assertEqual(reads, [(0, 4096, False)])
        self._assert_not_cached("sniff-small.bin")

    def test_streaming_reads_below_one_chunk_start_no_read_ahead(self):
        # Sequential reads that stop short of one chunk (32 KiB here) are
        # served from the member as asked, with no speculative fetch.
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "short.bin").write_bytes(payload)
        reads, spy = self._record_member_reads()
        with spy:
            vfd = self.fs.open('/short.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            for offset in range(0, 28 * 1024, 4096):
                self.assertEqual(
                    self.fs.read('/short.bin', 4096, offset, vfd),
                    payload[offset:offset + 4096],
                )
            self.fs.release('/short.bin', vfd)
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertEqual(reads, [(offset, 4096, False) for offset in range(0, 28 * 1024, 4096)])
        self._assert_not_cached("short.bin")

    def test_streaming_consuming_reader_starts_read_ahead_after_one_chunk(self):
        # Once the readers' span reaches one chunk the worker prefetches
        # ahead of them, from where they are, without being asked.
        chunk = 32 * 1024
        payload = os.urandom(2 * 1024 * 1024)
        (self.backend_dir / "consume.bin").write_bytes(payload)
        background_read = threading.Event()
        reads, spy = self._record_member_reads(on_background_read=background_read.set)
        with spy:
            vfd = self.fs.open('/consume.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            for offset in range(0, chunk, 8 * 1024):
                self.assertEqual(
                    self.fs.read('/consume.bin', 8 * 1024, offset, vfd),
                    payload[offset:offset + 8 * 1024],
                )
            self.assertTrue(background_read.wait(timeout=5.0))
            self.fs.release('/consume.bin', vfd)
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        background = [(offset, size) for offset, size, is_bg in reads if is_bg]
        # Read-ahead starts past what the reader already fetched.
        self.assertGreaterEqual(background[0][0], chunk)
        foreground = [(offset, size) for offset, size, is_bg in reads if not is_bg]
        self.assertEqual(foreground, [(offset, 8 * 1024) for offset in range(0, chunk, 8 * 1024)])

    def test_streaming_scattered_reader_falls_back_to_chunk_fetches(self):
        # A reader making many tiny scattered reads would leave one range per
        # read. Past the fragment limit its reads fetch the missing run out
        # to the chunk boundary, so the range list stays bounded.
        from storage.streaming import STREAMING_MAX_FOREGROUND_FRAGMENTS as limit

        self.backend.range_delay = 0
        chunk = 32 * 1024
        stride = 2048
        payload = os.urandom(4 * 1024 * 1024)
        (self.backend_dir / "scatter.bin").write_bytes(payload)
        reads, spy = self._record_member_reads()
        with spy:
            vfd = self.fs.open('/scatter.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            for offset in range(0, len(payload), stride):
                self.assertEqual(
                    self.fs.read('/scatter.bin', 1, offset, vfd),
                    payload[offset:offset + 1],
                )
            self.fs.release('/scatter.bin', vfd)
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertFalse(any(background for _o, _s, background in reads))
        # The first reads cost one byte each; past the limit a read's fetch
        # runs to the end of its chunk.
        self.assertEqual(reads[:limit + 1], [(offset, 1, False) for offset in range(0, (limit + 1) * stride, stride)])
        # What bounds the range list: every fetch past the limit ends on a
        # chunk boundary or at the end of the file, so it merges into a run
        # of whole chunks.
        # (the read that makes the limit-th range is itself one byte)
        for offset, size, _bg in reads[limit + 1:]:
            end = offset + size
            self.assertTrue(end % chunk == 0 or end == len(payload), (offset, size))
        # The first fallback fetch reaches back to the start of the missing
        # run (the byte after the last range) and out to the chunk end.
        self.assertEqual(reads[limit + 1], (limit * stride + 1, ((limit + 1) * stride // chunk + 1) * chunk - (limit * stride + 1), False))
        with session.lock:
            self.assertLessEqual(len(session.available_ranges), limit + 1 + len(payload) // chunk)
        offset, size, _bg = reads[-1]
        self.assertEqual(offset + size, len(payload))
        self.assertGreater(size, 1)

    # Concurrent writers, destroy and failed cleanup. Each test parks one
    # side at an Event (no sleeps) and runs the other side in between.

    def _hold_finalize(self):
        """Patch the worker's finalize to wait; returns (patcher, at_finalize, go)."""
        manager = self.fs._streaming_manager
        real_finalize = manager._finalize_streaming_session
        at_finalize = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)

        def held_finalize(session):
            at_finalize.set()
            go.wait(timeout=10.0)
            real_finalize(session)

        return patch.object(manager, "_finalize_streaming_session", side_effect=held_finalize), at_finalize, go

    def _stream_whole_file(self, name, payload):
        vfd = self.fs.open('/' + name, os.O_RDONLY)
        session = self._session_for(vfd)
        for offset in range(0, len(payload), 32 * 1024):
            self.assertEqual(
                self.fs.read('/' + name, 32 * 1024, offset, vfd),
                payload[offset:offset + 32 * 1024],
            )
        return vfd, session

    def _read_through_fs(self, name, size):
        vfd = self.fs.open('/' + name, os.O_RDONLY)
        try:
            with self.fs._fd_lock:
                self.assertIsNone(self.fs._fd_map[vfd].prefetch_session)
            return self.fs.read('/' + name, size, 0, vfd)
        finally:
            self.fs.release('/' + name, vfd)

    def _assert_cache_holds(self, name, expected, dirty=True):
        cache_path = self.cache_dir / name
        self.assertEqual(cache_path.read_bytes(), expected)
        st = cache_path.stat()
        meta = self.fs.state_manager.get_file_metadata('/' + name)
        self.assertIsNotNone(meta)
        self.assertEqual(meta.size, st.st_size)
        self.assertEqual(meta.last_modified, st.st_mtime)
        if dirty:
            self.assertEqual(meta.sync_status, SyncStatus.DIRTY)
        self.assertEqual(
            [p.name for p in self.cache_dir.iterdir() if p.name.endswith(".storage.partial")], [],
        )
        with self.fs._prefetch_sessions_lock:
            self.assertNotIn('/' + name, self.fs._prefetch_sessions)

    def _write_open_and_edit(self, name, edit):
        vfd = self.fs.open('/' + name, os.O_RDWR)
        with self.fs._fd_lock:
            self.assertIsNone(self.fs._fd_map[vfd].prefetch_session)
        self.assertEqual(self.fs.write('/' + name, edit, 0, vfd), len(edit))
        return vfd

    def test_closed_stream_finalizing_late_is_evicted_before_a_newer_read(self):
        payload = b"a" * (384 * 1024)
        for name in ("earlier.bin", "later.bin"):
            (self.backend_dir / name).write_bytes(payload)
        self.backend.worker_gate = threading.Event()
        with patch("storage.fs.time.time", return_value=10.0):
            vfd = self.fs.open('/earlier.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read('/earlier.bin', 128 * 1024, 0, vfd), payload[:128 * 1024])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3.0))
        self.fs.release('/earlier.bin', vfd)
        self.assertEqual(session.refcount, 0)
        self.assertFalse(session.detached)
        # A batch flush while the file has no row must not lose the read.
        self.assertIsNone(self.fs.state_manager.get_file_metadata('/earlier.bin'))
        self.fs.state_manager.get_all_file_metadata()

        with patch.object(self.fs, "_streaming_reads", False), patch("storage.fs.time.time", return_value=20.0):
            self.assertEqual(self._read_through_fs("later.bin", len(payload)), payload)
        with patch("storage.fs.time.time", return_value=30.0):
            self.assertIn("earlier.bin", list(self.fs.readdir('/', None)))
        with patch("storage.fs.time.time", return_value=40.0):
            self.backend.worker_gate.set()
            self.assertTrue(session.background_finished.wait(timeout=3.0))

        self.assertTrue(session.finalized)
        earlier = self.cache_dir / "earlier.bin"
        self.assertTrue(earlier.is_file())
        self.assertEqual(earlier.stat().st_mtime, (self.backend_dir / "earlier.bin").stat().st_mtime)
        self.fs.cache_manager.max_size_bytes = 2 * len(payload)
        self.assertTrue(self.fs.cache_manager.ensure_space(len(payload)))
        self.assertFalse(earlier.exists())
        self.assertEqual((self.cache_dir / "later.bin").read_bytes(), payload)
        row = self.fs.state_manager.get_file_metadata('/earlier.bin')
        self.assertEqual(row.last_access, math.nextafter(10.0, math.inf))

    def test_read_between_finalize_snapshot_and_row_store_is_kept(self):
        # The finalizer snapshots session.last_access, then stores the row.
        # A read in between advances the session and queues an update; a
        # batch flush before the row exists matches nothing. The stored row
        # must still carry that read.
        first_read = math.nextafter(10.0, math.inf)
        latest_read = math.nextafter(first_read, math.inf)
        payload = b"g" * (384 * 1024)
        (self.backend_dir / "gap.bin").write_bytes(payload)
        self.backend.worker_gate = threading.Event()
        with patch("storage.fs.time.time", return_value=10.0):
            vfd = self.fs.open('/gap.bin', os.O_RDONLY)
            session = self._session_for(vfd)
            self.assertEqual(self.fs.read('/gap.bin', 128 * 1024, 0, vfd), payload[:128 * 1024])
        self.assertTrue(self.backend.worker_in_read.wait(timeout=3.0))

        cache_manager = self.fs.cache_manager
        real_store = cache_manager.store_file_metadata
        injected = []

        def read_in_the_gap(metadata, *args, **kwargs):
            if metadata.virtual_path == '/gap.bin' and not injected:
                injected.append(metadata.last_access)
                with patch("storage.fs.time.time", return_value=5.0):
                    self.fs._mark_demand_access(self.fs._fd_map[vfd])
                self.fs.state_manager._flush_access_updates(force=True)
                injected.append(self.fs.state_manager.get_file_metadata('/gap.bin'))
            return real_store(metadata, *args, **kwargs)

        state_manager = self.fs.state_manager
        real_update = state_manager.update_access_time
        replay_under_index_lock = []

        def record_replay(path, **kwargs):
            if path == '/gap.bin' and kwargs.get("accessed_at") == latest_read and len(injected) == 2:
                # The access batch takes its lock before the index lock.
                replay_under_index_lock.append(state_manager.metadata_lock._is_owned())
            return real_update(path, **kwargs)

        with patch.object(cache_manager, "store_file_metadata", side_effect=read_in_the_gap), \
                patch.object(state_manager, "update_access_time", side_effect=record_replay):
            self.backend.worker_gate.set()
            self.assertTrue(session.background_finished.wait(timeout=3.0))
        self.fs.release('/gap.bin', vfd)

        self.assertTrue(session.finalized)
        # The snapshot predates the read, and the flush found no row.
        self.assertEqual(injected, [first_read, None])
        self.assertEqual(replay_under_index_lock, [False])
        self.fs.state_manager._flush_access_updates(force=True)
        self.assertEqual(self.fs.state_manager.get_file_metadata('/gap.bin').last_access, latest_read)

    def test_finalized_stream_stays_pinned_and_its_open_handle_can_heat_it(self):
        payload = b"a" * (32 * 1024)
        for name in ("held.bin", "other.bin"):
            (self.backend_dir / name).write_bytes(payload)
        with patch("storage.fs.time.time", return_value=10.0):
            vfd, session = self._stream_whole_file("held.bin", payload)
            self.assertTrue(session.background_finished.wait(timeout=3.0))
        self.assertTrue(session.finalized)

        def read_other():
            with patch.object(self.fs, "_streaming_reads", False), patch("storage.fs.time.time", return_value=10.125):
                self.assertEqual(self._read_through_fs("other.bin", len(payload)), payload)

        held = self.cache_dir / "held.bin"
        other = self.cache_dir / "other.bin"
        read_other()
        self.fs.cache_manager.max_size_bytes = 2 * len(payload)
        self.assertTrue(self.fs.cache_manager.ensure_space(len(payload)))
        self.assertTrue(held.is_file())
        self.assertFalse(other.exists())

        read_other()
        with patch("storage.fs.time.time", return_value=10.2):
            self.assertEqual(self.fs.read('/held.bin', len(payload), 0, vfd), payload)
        self.fs.release('/held.bin', vfd)
        self.assertTrue(self.fs.cache_manager.ensure_space(len(payload)))
        self.assertEqual(held.read_bytes(), payload)
        self.assertFalse(other.exists())
        self.assertEqual(self.fs.state_manager.get_file_metadata('/held.bin').last_access, 10.2)

    def test_streaming_finalize_keeps_an_open_writers_file(self):
        # A write-open during a stream fetches the whole file into the cache
        # path and writes to it. The stream's finalize must not replace that
        # file: the writer's bytes would be on an unlinked inode and the
        # index row would describe bytes the cache no longer holds.
        self.backend.copy_delay = 0
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "writer.bin").write_bytes(payload)
        edit = b"W" * 4096
        expected = edit + payload[len(edit):]

        hold, at_finalize, go = self._hold_finalize()
        with hold:
            rvfd, session = self._stream_whole_file("writer.bin", payload)
            self.assertTrue(at_finalize.wait(timeout=3.0))
            wvfd = self._write_open_and_edit("writer.bin", edit)
            cache_file = self.cache_dir / "writer.bin"
            winning_mtime = cache_file.stat().st_mtime_ns
            winning_attrs = os.getxattr(cache_file, MEMBER_ATTRS_XATTR)
            go.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertEqual(cache_file.stat().st_mtime_ns, winning_mtime)
        self.assertEqual(os.getxattr(cache_file, MEMBER_ATTRS_XATTR), winning_attrs)

        with self.fs._fd_lock:
            writer_fd = self.fs._fd_map[wvfd].real_fd
        self.assertEqual(os.fstat(writer_fd).st_ino, (self.cache_dir / "writer.bin").stat().st_ino)
        self.assertEqual(self._read_through_fs("writer.bin", len(payload)), expected)
        self._assert_cache_holds("writer.bin", expected)
        self.assertTrue(session.detached)
        # The streaming reader keeps the bytes it opened.
        self.assertEqual(self.fs.read('/writer.bin', 4096, 0, rvfd), payload[:4096])
        self.fs.release('/writer.bin', rvfd)
        self.assertEqual(session.io_fd, -1)
        self.fs.release('/writer.bin', wvfd)
        self._assert_cache_holds("writer.bin", expected)

    def test_streaming_finalize_keeps_a_closed_writers_file(self):
        # As above, but the writer has closed before the stream finishes: no
        # descriptor names the path any more, and its bytes still win.
        self.backend.copy_delay = 0
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "closed.bin").write_bytes(payload)
        edit = b"C" * 4096
        expected = edit + payload[len(edit):]

        hold, at_finalize, go = self._hold_finalize()
        with hold:
            rvfd, session = self._stream_whole_file("closed.bin", payload)
            self.assertTrue(at_finalize.wait(timeout=3.0))
            wvfd = self._write_open_and_edit("closed.bin", edit)
            self.fs.release('/closed.bin', wvfd)
            go.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertTrue(session.background_finished.is_set())

        self.assertEqual(self._read_through_fs("closed.bin", len(payload)), expected)
        self._assert_cache_holds("closed.bin", expected)
        self.fs.release('/closed.bin', rvfd)

    def test_streaming_finalize_records_a_write_landing_before_the_row(self):
        # ditz streaming-finalize-row-window: once the partial is installed a
        # write-open finds the file cached. Its write must be recorded even
        # though the never-cached file had no index row yet: finalize stores
        # the row under the index lock it holds from the install, so the
        # write's mark_dirty lands on that row instead of finding none (and
        # finalize then storing CLEAN from its pre-write stat).
        self.backend.copy_delay = 0
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "window.bin").write_bytes(payload)
        edit = b"E" * 4096
        expected = edit + payload[len(edit):]

        # The index lock, traced: finalize is let go only once the writer
        # has either finished inside the window (the old code) or found the
        # lock held and is waiting for it (the fix), never on a timer.
        writer_settled = threading.Event()
        real_lock = self.fs.state_manager._db_lock

        class TracedLock:
            def acquire(self, blocking=True, timeout=-1):
                if threading.current_thread().name == "window-writer":
                    if real_lock.acquire(blocking=False):
                        return True
                    writer_settled.set()
                return real_lock.acquire(blocking, timeout)

            def release(self):
                real_lock.release()

            __enter__ = acquire

            def __exit__(self, *exc):
                real_lock.release()

        self.fs.state_manager._db_lock = TracedLock()
        self.addCleanup(setattr, self.fs.state_manager, "_db_lock", real_lock)

        cache = self.fs.cache_manager
        real_store = cache.store_file_metadata
        at_store = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)

        def held_store(metadata, **kwargs):
            if threading.current_thread().name.startswith("storage-prefetch-"):
                at_store.set()
                self.assertTrue(go.wait(timeout=10.0))
            return real_store(metadata, **kwargs)

        outcome = {}

        def write_through_mount():
            try:
                vfd = self._write_open_and_edit("window.bin", edit)
                self.fs.release('/window.bin', vfd)
                outcome["done"] = True
            except BaseException as exc:  # noqa: BLE001 - reported below
                outcome["error"] = exc
            finally:
                writer_settled.set()

        with patch.object(cache, "store_file_metadata", side_effect=held_store):
            rvfd, session = self._stream_whole_file("window.bin", payload)
            self.assertTrue(at_store.wait(timeout=3.0))
            self.assertTrue((self.cache_dir / "window.bin").exists())
            writer = threading.Thread(target=write_through_mount, name="window-writer", daemon=True)
            writer.start()
            self.assertTrue(writer_settled.wait(timeout=3.0))
            go.set()
            writer.join(timeout=5.0)
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertFalse(writer.is_alive())
        self.assertNotIn("error", outcome)
        self.assertTrue(session.background_finished.is_set())

        self._assert_cache_holds("window.bin", expected)
        self.assertIn("/window.bin", self.fs.sync_manager._queued_tasks)
        self.fs.release('/window.bin', rvfd)

    def test_streaming_session_does_not_start_over_a_writers_file(self):
        # The mirror case: a read-open found the file uncached, and a
        # write-open fetched it and wrote to it before the read-open
        # registered its session. The reader must get the writer's file, not
        # a stream of the member's older bytes that would later replace it.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        real_select = manager.select_stream_source
        in_setup = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)

        def paused_select(canonical_path):
            if threading.current_thread().name == "late-reader":
                in_setup.set()
                go.wait(timeout=10.0)
            return real_select(canonical_path)

        payload = os.urandom(64 * 1024)
        (self.backend_dir / "mirror.bin").write_bytes(payload)
        edit = b"M" * 4096
        expected = edit + payload[len(edit):]
        results = {}

        def reader():
            try:
                # The unlocked body: StorageFS.open holds the path's lock, so
                # the write-open below could not run inside this open through
                # it; this drives the streaming manager's own refusal.
                results["reader"] = self.fs._open('/mirror.bin', os.O_RDONLY)
            except Exception as exc:
                results["reader"] = exc

        with patch.object(manager, "select_stream_source", side_effect=paused_select):
            late = threading.Thread(target=reader, name="late-reader")
            late.start()
            self.assertTrue(in_setup.wait(timeout=3.0))
            wvfd = self._write_open_and_edit("mirror.bin", edit)
            go.set()
            late.join(timeout=5.0)
        self.assertFalse(late.is_alive())

        rvfd = results["reader"]
        self.assertIsInstance(rvfd, int, rvfd)
        with self.fs._fd_lock:
            self.assertIsNone(self.fs._fd_map[rvfd].prefetch_session)
        self.assertEqual(self.fs.read('/mirror.bin', len(payload), 0, rvfd), expected)
        self.fs.release('/mirror.bin', rvfd)
        self.fs.release('/mirror.bin', wvfd)
        self._assert_cache_holds("mirror.bin", expected)

    def test_streaming_open_racing_destroy_registers_no_session(self):
        # An open misses the registry and prepares its partial; destroy runs
        # to the end before the open registers. The open must not register
        # a session or retry the interrupted open as a whole-file copy.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        import storage.streaming as streaming_module
        real_session_cls = streaming_module.PrefetchSession
        prepared = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)

        def paused_session(**kwargs):
            prepared.set()
            go.wait(timeout=10.0)
            return real_session_cls(**kwargs)

        payload = os.urandom(64 * 1024)
        (self.backend_dir / "unmount.bin").write_bytes(payload)
        results = {}

        def opener():
            try:
                results["open"] = self.fs.open('/unmount.bin', os.O_RDONLY)
            except Exception as exc:
                results["open"] = exc

        with patch.object(streaming_module, "PrefetchSession", side_effect=paused_session):
            thread = threading.Thread(target=opener, name="racing-open")
            thread.start()
            self.assertTrue(prepared.wait(timeout=3.0))
            manager.destroy()
            go.set()
            thread.join(timeout=5.0)
        self.assertFalse(thread.is_alive())

        self.assertIsInstance(results["open"], FuseOSError)
        self.assertEqual(results["open"].errno, errno.EINTR)
        self.assertEqual(list(self.cache_dir.glob("*.storage.partial")), [])
        self._assert_not_cached("unmount.bin")

    def test_streaming_destroy_leaves_an_open_during_destroy_alone(self):
        # destroy has taken the sessions and is waiting for a worker when an
        # open of the same file comes in. The open must not register a new
        # session at the partial path destroy is about to unlink.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        payload = os.urandom(128 * 1024)
        (self.backend_dir / "during.bin").write_bytes(payload)
        in_join = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)

        vfd_a = self.fs.open('/during.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        real_shutdown = manager._download_pool.shutdown

        def held_shutdown(timeout):
            in_join.set()
            go.wait(timeout=10.0)
            real_shutdown(timeout)

        with patch.object(manager._download_pool, 'shutdown', side_effect=held_shutdown):
            destroyer = threading.Thread(target=manager.destroy, name="destroyer")
            destroyer.start()
            self.assertTrue(in_join.wait(timeout=3.0))
            with self.assertRaises(FuseOSError) as interrupted:
                self.fs.open('/during.bin', os.O_RDONLY)
            self.assertEqual(interrupted.exception.errno, errno.EINTR)
            go.set()
            destroyer.join(timeout=5.0)
        self.assertFalse(destroyer.is_alive())
        self.assertTrue(session_a.detached)
        self.fs.release('/during.bin', vfd_a)
        self._assert_not_cached("during.bin")

    def test_streaming_open_waits_for_a_session_being_cleaned_up(self):
        # The worker's tail has decided to clean up a failed session (no
        # readers) and is promoting its prefix when an open comes in. The
        # open must not attach (promotion truncates the partial to its
        # contiguous prefix, so reads past it would come back short), and
        # must not detach the session from under the promotion. It waits
        # for the cleanup, and then the prefix the cleanup promoted is not
        # the file (council round 2 on #190, R2-C2): the open drops it and
        # streams the whole file again, never serving the short prefix.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        real_promote = manager._promote_failed_session_cache_prefix
        in_promote = threading.Event()
        go_promote = threading.Event()
        self.addCleanup(go_promote.set)

        def held_promote(session):
            in_promote.set()
            go_promote.wait(timeout=10.0)
            return real_promote(session)

        payload = os.urandom(192 * 1024)
        (self.backend_dir / "cleanup.bin").write_bytes(payload)
        hold, at_finalize, go_tail = self._hold_finalize()
        results = {}

        def opener():
            try:
                results["open"] = self.fs.open('/cleanup.bin', os.O_RDONLY)
            except Exception as exc:
                results["open"] = exc

        with hold, patch.object(manager, "_promote_failed_session_cache_prefix", side_effect=held_promote):
            vfd_a = self.fs.open('/cleanup.bin', os.O_RDONLY)
            session = self._session_for(vfd_a)
            # Available: [0, 4K) and [16K, 20K); the contiguous prefix is 4K.
            self.assertEqual(self.fs.read('/cleanup.bin', 4096, 0, vfd_a), payload[:4096])
            self.assertEqual(
                self.fs.read('/cleanup.bin', 4096, 16 * 1024, vfd_a), payload[16 * 1024:20 * 1024],
            )
            with session.lock:
                session.error = OSError(errno.EIO, "simulated failure")
                manager._schedule_background(session)
            self.assertTrue(at_finalize.wait(timeout=3.0))
            # The worker is short of its tail, so this release leaves cleanup to it.
            self.fs.release('/cleanup.bin', vfd_a)
            go_tail.set()
            self.assertTrue(in_promote.wait(timeout=3.0))

            with patch.object(self.backend, "copy_to_local") as copy:
                thread = threading.Thread(target=opener, name="waiting-open")
                thread.start()
                thread.join(timeout=0.3)
                self.assertTrue(thread.is_alive(), "open did not wait for the claimed cleanup")
                self.assertEqual(session.refcount, 0)
                go_promote.set()
                thread.join(timeout=5.0)
                self.assertFalse(thread.is_alive())
                copy.assert_not_called()
            self.assertTrue(session.background_finished.wait(timeout=5.0))
        self.assertTrue(session.detached)
        vfd_b = results["open"]
        self.assertIsInstance(vfd_b, int)
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session)
        data = b""
        while len(data) < len(payload):
            chunk = self.fs.read('/cleanup.bin', 32 * 1024, len(data), vfd_b)
            self.assertTrue(chunk)
            data += chunk
        self.assertEqual(data, payload)
        self.fs.release('/cleanup.bin', vfd_b)
        self.assertTrue(session_b.background_finished.wait(timeout=5.0))
        self.assertEqual((self.cache_dir / "cleanup.bin").read_bytes(), payload)
        stats = self.fs._streaming_stats_snapshot()
        self.assertEqual(stats["streaming_open_cleanup_waits"], 1)
        self.assertEqual(stats["streaming_prefix_refetches"], 1)

    def _hold_promotion(self, name, payload):
        """Fail a session on name after a 4 KiB prefix and hold its promotion.

        Returns (session, in_promote, go_promote, stack); the caller enters
        stack (it holds the patches) before calling.
        """
        manager = self.fs._streaming_manager
        real_promote = manager._promote_failed_session_cache_prefix
        in_promote = threading.Event()
        go_promote = threading.Event()
        self.addCleanup(go_promote.set)

        def held_promote(session):
            in_promote.set()
            go_promote.wait(timeout=10.0)
            return real_promote(session)

        stack = ExitStack()
        # Closed even if the setup below fails before the caller gets the stack.
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(manager, "_promote_failed_session_cache_prefix", side_effect=held_promote))
        hold, at_finalize, go_tail = self._hold_finalize()
        stack.enter_context(hold)
        vfd = self.fs.open('/' + name, os.O_RDONLY)
        session = self._session_for(vfd)
        self.assertEqual(self.fs.read('/' + name, 4096, 0, vfd), payload[:4096])
        with session.lock:
            session.error = OSError(errno.EIO, "simulated failure")
            manager._schedule_background(session)
        self.assertTrue(at_finalize.wait(timeout=3.0))
        # The worker is short of its tail, so this release leaves cleanup
        # (and the held promotion) to the worker.
        self.fs.release('/' + name, vfd)
        go_tail.set()
        return session, in_promote, go_promote, stack

    def test_reopen_promoted_prefix_refills_when_member_returns(self):
        payload = b"head" * 1024 + b"tail" * (32 * 1024)
        self.backend.copy_delay = 0
        for mode in ("range", "whole-file-fallback", "streaming-disabled"):
            with self.subTest(mode=mode):
                name = mode + ".bin"
                path = "/" + name
                (self.backend_dir / name).write_bytes(payload)
                session, in_promote, go_promote, stack = self._hold_promotion(name, payload)
                with stack:
                    self.assertTrue(in_promote.wait(timeout=3.0))
                    go_promote.set()
                    self.assertTrue(session.background_finished.wait(timeout=5.0))

                cache_path = self.cache_dir / name
                self.assertEqual(cache_path.read_bytes(), payload[:4096])
                marker = os.getxattr(cache_path, PREFIX_XATTR)
                self.assertEqual(streaming_prefix_source(marker, cache_path.stat()), self.backend.name)
                self.assertIsNone(self.fs.state_manager.get_file_metadata(path))
                if mode == "streaming-disabled":
                    self.fs.destroy("/")
                    self.fs = self._make_fs(streaming_reads=False)

                self.backend.set_available(False)
                try:
                    self.assertEqual(self._read_whole(path, len(payload)), payload[:4096])
                finally:
                    self.backend.set_available(True)

                with patch.object(self.backend, "supports_range_reads",
                                  return_value=mode != "whole-file-fallback"), \
                        patch.object(self.backend, "copy_to_local", wraps=self.backend.copy_to_local) as copy:
                    result = self._read_whole(path, len(payload))
                self.assertEqual(len(result), len(payload))
                self.assertEqual(result, payload)
                self.assertEqual(copy.call_count, 0 if mode == "range" else 1)

    def test_post_wait_retry_on_a_nonrange_member_does_not_take_the_prefix(self):
        # R3-C1: the open waits out a failed session's cleanup; meanwhile
        # the range member is gone and the retry selects a member without
        # range reads. The whole-file path would serve the promoted prefix
        # as the cached file; the open drops it and copies the whole file.
        self.backend.copy_delay = 0
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "nonrange-wait.bin").write_bytes(payload)
        results = {}

        def opener():
            try:
                results["open"] = self.fs.open('/nonrange-wait.bin', os.O_RDONLY)
            except Exception as exc:
                results["open"] = exc

        with patch.object(self.backend, "copy_to_local", wraps=self.backend.copy_to_local) as copy:
            session, in_promote, go_promote, stack = self._hold_promotion("nonrange-wait.bin", payload)
            with stack:
                self.assertTrue(in_promote.wait(timeout=3.0))
                thread = threading.Thread(target=opener, name="waiting-open")
                with patch.object(self.backend, "supports_range_reads", return_value=False):
                    thread.start()
                    thread.join(timeout=0.3)
                    self.assertTrue(thread.is_alive())
                    go_promote.set()
                    thread.join(timeout=5.0)
                self.assertFalse(thread.is_alive())
            copy.assert_called_once()
        fd = results["open"]
        self.assertIsInstance(fd, int)
        self.assertEqual(self.fs.read('/nonrange-wait.bin', len(payload), 0, fd), payload)
        self.fs.release('/nonrange-wait.bin', fd)
        self.assertEqual((self.cache_dir / "nonrange-wait.bin").read_bytes(), payload)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_prefix_refetches"], 1)

    def test_prefix_that_is_no_longer_a_prefix_is_retried_not_eagain(self):
        # R3-N1: the drop finds no prefix any more (indexed or replaced):
        # the open tries again instead of returning EAGAIN.
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "changed.bin").write_bytes(payload)
        real_create = manager._create_or_attach_prefetch_session
        outcomes = [StreamingOpen.PREFIX_CACHED]

        def first_prefix(virtual_path, canonical_path, **kwargs):
            if outcomes:
                return outcomes.pop()
            return real_create(virtual_path, canonical_path, **kwargs)

        with patch.object(manager, "_create_or_attach_prefetch_session", side_effect=first_prefix):
            fd = self.fs.open('/changed.bin', os.O_RDONLY)
        self.assertEqual(self.fs.read('/changed.bin', len(payload), 0, fd), payload)
        self.fs.release('/changed.bin', fd)

    def test_failed_recompute_keeps_a_cached_prefix(self):
        # R3-I4: recompute moves the prefix aside for the command and puts
        # it back when the command fails, so offline opens keep its bytes;
        # a successful recompute replaces it; a held prefix is not touched.
        from types import SimpleNamespace
        cache_path = self.cache_dir / "derived-prefix.bin"
        cache_path.write_bytes(b"prefix")
        self._mark_clean_prefix(cache_path)
        resolved = self.fs._resolve_path('/derived-prefix.bin')
        engine = self.fs.recompute_engine
        seen = []

        def failing(requested_path, path, timeout):
            seen.append(Path(path).exists())
            return SimpleNamespace(success=False)

        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", side_effect=failing):
            self.assertFalse(self.fs._try_recompute(resolved))
        self.assertEqual(seen, [False])  # the command ran with the path vacant
        self.assertEqual(cache_path.read_bytes(), b"prefix")
        os.getxattr(str(cache_path), PREFIX_XATTR)
        self.assertEqual(list(self.cache_dir.glob(".storage-prefix-*")), [])

        self.backend.set_available(False)
        try:
            held = self.fs.open('/derived-prefix.bin', os.O_RDONLY)
        finally:
            self.backend.set_available(True)
        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file") as never:
            self.assertFalse(self.fs._try_recompute(resolved))
            never.assert_not_called()
        self.fs.release('/derived-prefix.bin', held)

        with self._recompute_into_cache(b"whole recomputed file"):
            self.assertTrue(self.fs._try_recompute(resolved))
        self.assertEqual(cache_path.read_bytes(), b"whole recomputed file")
        self.assertEqual(list(self.cache_dir.glob(".storage-prefix-*")), [])

    def _mark_clean_prefix(self, cache_path):
        marker = streaming_prefix_marker(self.backend.name, cache_path.stat())
        os.setxattr(cache_path, PREFIX_XATTR, marker)

    def _prefix_and_resolved(self, name):
        cache_path = self.cache_dir / name
        cache_path.write_bytes(b"prefix")
        self._mark_clean_prefix(cache_path)
        return cache_path, self.fs._resolve_path('/' + name)

    def _assert_prefix_restored(self, cache_path):
        from storage.cache_metadata import PREFIX_XATTR
        self.assertEqual(cache_path.read_bytes(), b"prefix")
        os.getxattr(str(cache_path), PREFIX_XATTR)
        self.assertEqual(list(self.cache_dir.glob(".storage-prefix-*")), [])

    def test_failed_recompute_output_is_replaced_by_the_saved_prefix(self):
        # R4-I1: a command that writes some output and then fails left a
        # file the restore could not link over, and the saved prefix was
        # discarded. Its output is not the file: removed, prefix restored.
        from types import SimpleNamespace
        cache_path, resolved = self._prefix_and_resolved("partial-output.bin")
        engine = self.fs.recompute_engine

        def leaves_output(requested_path, path, timeout):
            Path(path).write_bytes(b"half a file")
            return SimpleNamespace(success=False)

        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", side_effect=leaves_output):
            self.assertFalse(self.fs._try_recompute(resolved))
        self._assert_prefix_restored(cache_path)

    def test_recompute_cannot_adopt_a_prefix_promoted_to_its_output_path(self):
        cache_path, resolved = self._prefix_and_resolved("raced-recompute.bin")
        engine = self.fs.recompute_engine

        def concurrent_prefix(requested_path, output_path, timeout):
            output_path.write_bytes(b"new prefix")
            self._mark_clean_prefix(output_path)
            return SimpleNamespace(success=True)

        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", side_effect=concurrent_prefix):
            self.assertFalse(self.fs._try_recompute(resolved))
        self.assertEqual(cache_path.read_bytes(), b"new prefix")
        saved = list(self.cache_dir.glob(".storage-prefix-*"))
        self.assertEqual(len(saved), 1)
        self.assertEqual(saved[0].read_bytes(), b"prefix")

    def test_prefix_restore_without_hard_links_uses_rename_noreplace(self):
        from types import SimpleNamespace
        cache_path, resolved = self._prefix_and_resolved("nolinks.bin")
        engine = self.fs.recompute_engine
        renamed = []

        def noreplace(src, dst):
            # A stand-in, so the test does not depend on the host's renameat2.
            renamed.append((Path(src).name.startswith(".storage-prefix-"), Path(dst)))
            if os.path.lexists(dst):
                return False
            os.rename(src, dst)
            return True

        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", return_value=SimpleNamespace(success=False)), \
                patch("storage.fs.os.link", side_effect=OSError(errno.EPERM, "no hard links")), \
                patch("storage.fs.rename_noreplace", side_effect=noreplace):
            self.assertFalse(self.fs._try_recompute(resolved))
        self.assertEqual(renamed, [(True, cache_path)])
        self._assert_prefix_restored(cache_path)

    def test_failed_prefix_restore_keeps_the_saved_copy(self):
        # Neither hard links nor RENAME_NOREPLACE: the prefix cannot go back
        # without a check-then-rename, so the saved copy stays (logged)
        # instead of being deleted.
        from types import SimpleNamespace
        cache_path, resolved = self._prefix_and_resolved("stuck-prefix.bin")
        engine = self.fs.recompute_engine
        with patch.object(engine, "can_recompute", return_value=True), \
                patch.object(engine, "recompute_file", return_value=SimpleNamespace(success=False)), \
                patch("storage.fs.os.link", side_effect=OSError(errno.EPERM, "no hard links")), \
                patch("storage.fs.rename_noreplace", side_effect=OSError(errno.EINVAL, "unsupported")), \
                self.assertLogs(self.fs.logger, level="WARNING"):
            self.assertFalse(self.fs._try_recompute(resolved))
        self.assertFalse(cache_path.exists())
        saved = list(self.cache_dir.glob(".storage-prefix-*"))
        self.assertEqual(len(saved), 1)
        self.assertEqual(saved[0].read_bytes(), b"prefix")

    def test_cold_opens_of_one_file_are_serialized_through_staging(self):
        # R3-I1 (disputed): a second open of the same file cannot fail
        # admission against a first open paused between staging and
        # registration, because fs.open holds the file's path lock for the
        # whole open; it then joins the first open's session.
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "serial.bin").write_bytes(payload)
        real_truncate = os.ftruncate
        staged = threading.Event()
        go = threading.Event()
        self.addCleanup(go.set)
        entered = []
        real_create = manager._create_or_attach_prefetch_session

        def paused_truncate(fd, size):
            if not staged.is_set():
                staged.set()
                go.wait(timeout=10.0)
            return real_truncate(fd, size)

        def counted(virtual_path, canonical_path, **kwargs):
            entered.append(threading.current_thread().name)
            return real_create(virtual_path, canonical_path, **kwargs)

        results = {}

        def open_as(name):
            try:
                results[name] = self.fs.open('/serial.bin', os.O_RDONLY)
            except Exception as exc:
                results[name] = exc

        with patch("storage.streaming.os.ftruncate", side_effect=paused_truncate), \
                patch.object(manager, "_create_or_attach_prefetch_session", side_effect=counted):
            first = threading.Thread(target=open_as, args=("first",), name="first")
            first.start()
            self.assertTrue(staged.wait(timeout=3.0))
            second = threading.Thread(target=open_as, args=("second",), name="second")
            second.start()
            second.join(timeout=0.3)
            self.assertTrue(second.is_alive())
            self.assertEqual(entered, ["first"])
            go.set()
            first.join(timeout=5.0)
            second.join(timeout=5.0)
        self.assertIsInstance(results["first"], int)
        self.assertIsInstance(results["second"], int)
        self.assertIs(self._session_for(results["first"]), self._session_for(results["second"]))
        for name in ("second", "first"):
            self.fs.release('/serial.bin', results[name])

    def test_replacement_read_fits_beside_a_held_failed_partial(self):
        manager = self.fs._streaming_manager
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = 2 * block
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "tight.bin").write_bytes(payload)
        path = "/tight.bin"
        old_fd = self.fs.open(path, os.O_RDONLY)
        old = self._session_for(old_fd)
        self.assertEqual(self.fs.read(path, block, 0, old_fd), payload[:block])
        with old.lock:
            old.error = OSError(errno.EIO, "simulated failure")
            manager._schedule_background(old)
        self.assertTrue(old.background_finished.wait(timeout=3.0))

        new_fd = self.fs.open(path, os.O_RDONLY)
        new = self._session_for(new_fd)
        self.assertIsNot(old, new)
        self.assertEqual(cache.get_total_cache_size(), block)
        self.assertEqual(self.fs.read(path, block, 0, new_fd), payload[:block])
        self.assertEqual(cache.get_total_cache_size(), 2 * block)
        self.assertEqual(self.fs.read(path, block, 0, old_fd), payload[:block])
        self.fs.release(path, old_fd)
        self.assertEqual(cache.get_total_cache_size(), block)
        self.fs.release(path, new_fd)
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_replaced_session_is_charged_before_its_partial_is_unlinked(self):
        # R3-I2: a cache scan between the unlink and the charge would see
        # the space as free while the old reader still pins it. The block
        # the old session wrote is charged through its descriptor, which
        # stays open until its reader's last release.
        manager = self.fs._streaming_manager
        cache = self.fs.cache_manager
        block = cache.block_size
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "charged.bin").write_bytes(payload)
        vfd_a = self.fs.open('/charged.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        self.assertEqual(self.fs.read('/charged.bin', 4096, 0, vfd_a), payload[:4096])
        with session_a.lock:
            session_a.error = OSError(errno.EIO, "simulated failure")
            manager._schedule_background(session_a)
        self.assertTrue(session_a.background_finished.wait(timeout=3.0))
        unlink = manager._unregister_and_unlink
        seen = []

        def measure_at_unlink(session):
            unlink(session)
            self.assertEqual(os.fstat(session.io_fd).st_nlink, 0)
            cache.mark_cache_size_dirty()
            seen.append(cache.get_total_cache_size())

        with patch.object(manager, "_unregister_and_unlink", side_effect=measure_at_unlink):
            vfd_b = self.fs.open('/charged.bin', os.O_RDONLY)
        self.assertEqual(seen, [block])
        self.assertTrue(session_a.detached)
        self.assertEqual(os.fstat(session_a.io_fd).st_nlink, 0)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), block)
        self.fs.release('/charged.bin', vfd_a)
        self.assertEqual(session_a.io_fd, -1)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), 0)
        self.fs.release('/charged.bin', vfd_b)

    def test_non_oserror_at_registration_leaves_nothing_behind(self):
        # R3-I3: whatever the registration rename raises, the staging file
        # and descriptor go and nothing is registered.
        manager = self.fs._streaming_manager
        (self.backend_dir / "audit.bin").write_bytes(b"x" * 8192)
        before = manager.session_descriptor_count()
        with patch("storage.streaming.os.replace", side_effect=RuntimeError("audit hook")), \
                self.assertLogs(self.fs.logger, level="ERROR"), \
                self.assertRaises(FuseOSError) as failure:
            self.fs.open('/audit.bin', os.O_RDONLY)
        self.assertEqual(failure.exception.errno, errno.EIO)
        self.assertEqual(list(self.cache_dir.glob("*.storage.partial")), [])
        self.assertEqual(manager.session_descriptor_count(), before)
        self.assertEqual(manager.list_download_sessions(), [])

    def test_last_finalized_reader_unregisters_before_closing(self):
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "window.bin").write_bytes(payload)
        in_record = threading.Event()
        go = threading.Event()
        real_on_finalized = manager.on_finalized
        real_close = manager._close_streaming_session_resources
        registered_at_close = []

        def held_record(session):
            in_record.set()
            go.wait(timeout=10.0)
            return real_on_finalized(session)

        def observe_close(session):
            with manager.prefetch_sessions_lock:
                registered_at_close.append(manager.prefetch_sessions.get(session.canonical_path))
            return real_close(session)

        hold, at_finalize, go_tail = self._hold_finalize()
        with hold, patch.object(manager, "on_finalized", side_effect=held_record), \
                patch.object(manager, "_close_streaming_session_resources", side_effect=observe_close):
            try:
                vfd, session = self._stream_whole_file("window.bin", payload)
                self.assertTrue(at_finalize.wait(timeout=3.0))
                self.fs.release('/window.bin', vfd)
                go_tail.set()
                self.assertTrue(in_record.wait(timeout=3.0))
                attached = manager._create_or_attach_prefetch_session('/window.bin', '/window.bin')
                self.assertIs(attached, session)
                manager._release_prefetch_session(attached)
                self.assertEqual(registered_at_close, [None])
                self.assertEqual(session.io_fd, -1)
            finally:
                go_tail.set()
                go.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))

    def test_cold_open_racing_publication_keeps_its_inode_charged(self):
        for order in ("attach", "handoff", "settled"):
            with self.subTest(order=order):
                self._check_cold_open_during_publication(order)

    def _check_cold_open_during_publication(self, order):
        cache = self.fs.cache_manager
        block = cache.block_size
        cache.max_size_bytes = block
        manager = self.fs._streaming_manager
        name = f"fswindow-{order}.bin"
        path = "/" + name
        final = self.cache_dir / name
        payload = os.urandom(block)
        (self.backend_dir / name).write_bytes(payload)
        before_attach, attach = threading.Event(), threading.Event()
        in_record, finish_record = threading.Event(), threading.Event()
        settling, finish_close = threading.Event(), threading.Event()
        real_on_finalized = manager.on_finalized
        real_create = manager._create_or_attach_prefetch_session
        real_close = manager._close_streaming_session_resources

        def held_record(session):
            in_record.set()
            self.assertTrue(finish_record.wait(timeout=10.0))
            return real_on_finalized(session)

        def held_attach(virtual_path, canonical_path, **kwargs):
            before_attach.set()
            self.assertTrue(attach.wait(timeout=10.0))
            return real_create(virtual_path, canonical_path, **kwargs)

        def held_close(session):
            settling.set()
            self.assertTrue(finish_close.wait(timeout=10.0))
            return real_close(session)

        hold, at_finalize, go_tail = self._hold_finalize()
        with ExitStack() as releases, ThreadPoolExecutor(max_workers=1) as calls, hold, \
                patch.object(manager, "on_finalized", side_effect=held_record), \
                patch.object(manager, "_close_streaming_session_resources", side_effect=held_close):
            vfd, session = self._stream_whole_file(name, payload)
            try:
                self.assertTrue(at_finalize.wait(timeout=3.0))
                self.fs.release(path, vfd)
                with patch.object(manager, "_create_or_attach_prefetch_session", side_effect=held_attach), \
                        patch.object(manager, "select_stream_source",
                                     wraps=manager.select_stream_source) as source:
                    opening = calls.submit(self.fs.open, path, os.O_RDONLY)
                    self.assertTrue(before_attach.wait(timeout=3.0))
                    self.assertFalse(final.exists())
                    go_tail.set()
                    self.assertTrue(in_record.wait(timeout=3.0))
                    published = final.stat()
                    if order != "attach":
                        finish_record.set()
                        self.assertTrue(settling.wait(timeout=3.0))
                    if order == "settled":
                        finish_close.set()
                        self.assertTrue(session.background_finished.wait(timeout=5.0))
                    attach.set()
                    reader = opening.result(timeout=5.0)
                    releases.callback(self.fs.release, path, reader)
                    source.assert_not_called()
            finally:
                go_tail.set()
                attach.set()
                finish_record.set()
                finish_close.set()
            self.assertTrue(session.background_finished.wait(timeout=5.0))

            with self.fs._fd_lock:
                entry = self.fs._fd_map[reader]
            self.assertIs(entry.prefetch_session, session if order == "attach" else None)
            self.assertEqual(entry.cache_path, final)
            opened = os.fstat(entry.real_fd)
            self.assertEqual((opened.st_dev, opened.st_ino), (published.st_dev, published.st_ino))
            if order != "settled":
                self.fs.unlink(path)
                self.assertEqual(os.fstat(entry.real_fd).st_nlink, 0)
            cache.mark_cache_size_dirty()
            self.assertEqual(cache.get_total_cache_size(), block)
            self.assertFalse(cache.ensure_space(block))
            self.assertEqual(self.fs.read(path, block + 1, 0, reader), payload)
            self.assertEqual(self.fs.read(path, 1, block, reader), b"")

        self.assertTrue(cache.ensure_space(block))
        self.assertEqual(cache.get_total_cache_size(), 0)

    def test_session_reopen_waits_for_its_io_lock_outside_the_descriptor_table_lock(self):
        # R3-N2: a reopen blocked on a busy session must not hold _fd_lock.
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "busy.bin").write_bytes(payload)
        vfd_a = self.fs.open('/busy.bin', os.O_RDONLY)
        session = self._session_for(vfd_a)
        real_reopen = manager.open_session_inode
        reopening = threading.Event()

        def reopen(sess, flags):
            reopening.set()
            return real_reopen(sess, flags)

        results = {}
        with patch.object(manager, "open_session_inode", side_effect=reopen):
            session.io_lock.acquire()
            try:
                thread = threading.Thread(
                    target=lambda: results.setdefault("fd", self.fs.open('/busy.bin', os.O_RDONLY)),
                )
                thread.start()
                self.assertTrue(reopening.wait(timeout=3.0))
                thread.join(timeout=0.2)
                self.assertTrue(thread.is_alive())
                self.assertTrue(self.fs._fd_lock.acquire(timeout=1.0))
                self.fs._fd_lock.release()
            finally:
                session.io_lock.release()
            thread.join(timeout=5.0)
        self.fs.release('/busy.bin', results["fd"])
        self.fs.release('/busy.bin', vfd_a)

    def test_session_reopen_without_procfs_is_eio(self):
        # R3-N3: streaming opens need /proc/self/fd; without it, a logged EIO.
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "noproc.bin").write_bytes(payload)
        real_open = os.open

        def no_proc(path, *args, **kwargs):
            if str(path).startswith("/proc/self/fd/"):
                raise FileNotFoundError(errno.ENOENT, "no procfs", path)
            return real_open(path, *args, **kwargs)

        real_isdir = os.path.isdir
        with patch("storage.streaming.os.open", side_effect=no_proc), \
                patch("storage.streaming.os.path.isdir",
                      side_effect=lambda p: False if p == "/proc/self/fd" else real_isdir(p)), \
                self.assertLogs(self.fs.logger, level="ERROR"), \
                self.assertRaises(FuseOSError) as failure:
            self.fs.open('/noproc.bin', os.O_RDONLY)
        self.assertEqual(failure.exception.errno, errno.EIO)
        self.assertEqual(self.fs._streaming_manager.list_download_sessions(), [])

    def test_streaming_open_never_serves_a_prefix_it_cannot_replace(self):
        # A promoted prefix lands at the cache path after the open's cache
        # check. Dropped and streamed again when nothing holds it; EAGAIN,
        # not the short file, when a descriptor does.
        manager = self.fs._streaming_manager
        payload = os.urandom(96 * 1024)
        (self.backend_dir / "short.bin").write_bytes(payload)
        cache_path = self.cache_dir / "short.bin"
        real_select = manager.select_stream_source
        planted = []

        def plant_prefix(canonical_path):
            source = real_select(canonical_path)
            if not planted:
                planted.append(True)
                cache_path.write_bytes(payload[:4096])
                self._mark_clean_prefix(cache_path)
            return source

        with patch.object(manager, "select_stream_source", side_effect=plant_prefix):
            fd = self.fs.open('/short.bin', os.O_RDONLY)
        self.assertIsNotNone(self._session_for(fd))
        self.assertEqual(self.fs.read('/short.bin', len(payload), 0, fd), payload)
        self.fs.release('/short.bin', fd)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_prefix_refetches"], 1)

        other = self.cache_dir / "held.bin"
        other.write_bytes(b"p" * 100)
        self._mark_clean_prefix(other)
        (self.backend_dir / "held.bin").write_bytes(b"p" * 1024)
        self.backend.set_available(False)
        try:
            held = self.fs.open('/held.bin', os.O_RDONLY)
        finally:
            self.backend.set_available(True)
        try:
            for streaming_reads in (True, False):
                with self.subTest(streaming_reads=streaming_reads), \
                        patch.object(self.fs, "_streaming_reads", streaming_reads):
                    with self.assertRaises(FuseOSError) as busy:
                        self.fs.open('/held.bin', os.O_RDONLY)
                    self.assertEqual(busy.exception.errno, errno.EAGAIN)
                    self.assertEqual(other.read_bytes(), b"p" * 100)
        finally:
            self.fs.release('/held.bin', held)

    def test_online_missing_source_keeps_prefix_for_offline_reads(self):
        cache_path, resolved = self._prefix_and_resolved("missing-prefix.bin")
        for streaming_reads in (True, False):
            with self.subTest(streaming_reads=streaming_reads), \
                    patch.object(self.fs, "_streaming_reads", streaming_reads):
                with self.assertRaises(FuseOSError) as missing:
                    self.fs.open(resolved.requested_path, os.O_RDONLY)
                self.assertEqual(missing.exception.errno, errno.ENOENT)
                self._assert_prefix_restored(cache_path)

    def test_unknown_prefix_provenance_preserves_modified_bytes(self):
        for legacy in (True, False):
            with self.subTest(legacy=legacy):
                name = f"uncertain-{legacy}.bin"
                cache_path, resolved = self._prefix_and_resolved(name)
                (self.backend_dir / name).write_bytes(b"prefix" + b"more bytes")
                old_stat = cache_path.stat()
                cache_path.write_bytes(b"edited")
                os.utime(cache_path, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 1_000_000))
                if legacy:
                    os.setxattr(cache_path, PREFIX_XATTR, b"1")
                with self.assertRaises(FuseOSError) as refused:
                    self.fs.open(resolved.requested_path, os.O_RDONLY)
                self.assertEqual(refused.exception.errno, errno.EIO)
                self.assertEqual(cache_path.read_bytes(), b"edited")
                self.backend.set_available(False)
                try:
                    self.assertEqual(self._read_whole(resolved.requested_path, 64), b"edited")
                finally:
                    self.backend.set_available(True)

    def test_writes_cannot_modify_a_disposable_prefix(self):
        cache_path, resolved = self._prefix_and_resolved("readonly-prefix.bin")
        path = resolved.requested_path
        payload = b"prefix" + b"whole file" * 1024
        (self.backend_dir / "readonly-prefix.bin").write_bytes(payload)
        for operation in (
            lambda: self.fs.open(path, os.O_RDWR),
            lambda: self.fs.open(path, os.O_RDONLY | os.O_TRUNC),
            lambda: self.fs.truncate(path, 0),
            lambda: self.fs.create(path, 0o644),
            lambda: self.fs.utimens(path, (1, 1)),
            lambda: self.fs.chmod(path, 0o600),
            lambda: self.fs.chown(path, -1, -1),
        ):
            with self.assertRaises(FuseOSError) as refused:
                operation()
            self.assertEqual(refused.exception.errno, errno.EROFS)
            self._assert_prefix_restored(cache_path)
        with patch.object(self.fs, "_streaming_reads", False):
            self.assertEqual(self._read_whole(path, len(payload)), payload)
        writable = self.fs.open(path, os.O_RDWR)
        try:
            self.assertEqual(self.fs.write(path, b"edited", 0, writable), 6)
        finally:
            self.fs.release(path, writable)
        self.assertEqual(self._read_whole(path, len(payload)), b"edited" + payload[6:])

    def test_watcher_keeps_a_legacy_prefix_after_the_last_writer_releases(self):
        path = "/legacy-watch.bin"
        cache_path = self.cache_dir / "legacy-watch.bin"
        cache_path.write_bytes(b"prefix")
        fd = self.fs.open(path, os.O_RDWR)
        try:
            # Reproduce a writer admitted before the prefix fence existed.
            os.setxattr(cache_path, PREFIX_XATTR, b"1")
            self.assertEqual(self.fs.write(path, b"edited", 0, fd), 6)
        finally:
            self.fs.release(path, fd)
        self.assertIsNone(self.fs.state_manager.get_file_metadata(path))
        (self.backend_dir / "legacy-watch.bin").write_bytes(b"prefix and remainder")
        self.fs._on_remote_change(path)
        self.assertEqual(cache_path.read_bytes(), b"edited")
        with self.assertRaises(FuseOSError) as refused:
            self.fs.open(path, os.O_RDONLY)
        self.assertEqual(refused.exception.errno, errno.EIO)

    def test_watcher_preserves_known_clean_prefix_until_online_refill(self):
        cache_path, resolved = self._prefix_and_resolved("clean-watch.bin")
        path = resolved.requested_path
        payload = b"prefix and remainder"
        (self.backend_dir / "clean-watch.bin").write_bytes(payload)
        self.backend.set_available(False)
        try:
            self.fs._on_remote_change(path)
            self._assert_prefix_restored(cache_path)
            self.assertEqual(self._read_whole(path, 64), b"prefix")
        finally:
            self.backend.set_available(True)
        self.assertEqual(self._read_whole(path, 64), payload)

    def test_create_does_not_touch_a_prefix_promoted_during_preparation(self):
        path = "/promoted-during-create.bin"
        cache_path = self.cache_dir / "promoted-during-create.bin"
        payload = b"prefix and remainder"
        (self.backend_dir / "promoted-during-create.bin").write_bytes(payload)
        prepare = self.fs.cache_manager.create_cached_file

        def promote_before_preparing(virtual_path):
            cache_path.write_bytes(b"prefix")
            os.utime(cache_path, (1, 1))
            self._mark_clean_prefix(cache_path)
            return prepare(virtual_path)

        with patch.object(self.fs.cache_manager, "create_cached_file", side_effect=promote_before_preparing), \
                self.assertRaises(FuseOSError) as refused:
            self.fs.create(path, 0o644)
        self.assertEqual(refused.exception.errno, errno.EROFS)
        self.assertEqual(cache_path.stat().st_mtime, 1)
        self.assertEqual(self._read_whole(path, 64), payload)

    def test_unreadable_prefix_marker_fences_mutation(self):
        cache_path, resolved = self._prefix_and_resolved("unreadable-marker.bin")
        path = resolved.requested_path
        (self.backend_dir / "unreadable-marker.bin").write_bytes(b"prefix and remainder")
        getxattr = os.getxattr
        operations = (
            lambda: self.fs.open(path, os.O_RDONLY),
            lambda: self.fs.open(path, os.O_RDWR),
            lambda: self.fs.open(path, os.O_RDONLY | os.O_TRUNC),
            lambda: self.fs.truncate(path, 0),
            lambda: self.fs.create(path, 0o644),
        )
        for error in (errno.EIO, errno.EACCES):
            def unreadable(target, name, **kwargs):
                if target == cache_path and name == PREFIX_XATTR:
                    raise OSError(error, os.strerror(error))
                return getxattr(target, name, **kwargs)

            for operation in operations:
                with self.subTest(error=error, operation=operation), \
                        patch("storage.fs.os.getxattr", side_effect=unreadable), \
                        self.assertRaises(FuseOSError) as refused:
                    operation()
                self.assertEqual(refused.exception.errno, error)
                self._assert_prefix_restored(cache_path)

        self.backend.set_available(False)
        try:
            self.assertEqual(self._read_whole(path, 64), b"prefix")
        finally:
            self.backend.set_available(True)

    def test_absent_or_unsupported_prefix_xattrs_allow_mutation(self):
        getxattr = os.getxattr
        for error in (errno.ENODATA, errno.ENOTSUP):
            path = f"/unmarked-{error}.bin"
            cache_path = self.cache_dir / path.lstrip("/")

            def absent(target, name, **kwargs):
                if target == cache_path and name == PREFIX_XATTR:
                    raise OSError(error, os.strerror(error))
                return getxattr(target, name, **kwargs)

            with self.subTest(error=error), patch("storage.fs.os.getxattr", side_effect=absent):
                fd = self.fs.create(path, 0o644)
                try:
                    self.assertEqual(self.fs.write(path, b"new file", 0, fd), 8)
                finally:
                    self.fs.release(path, fd)
                self.fs.truncate(path, 3)
                self.assertEqual(cache_path.read_bytes(), b"new")

    def test_failed_whole_file_refetch_preserves_prefix_after_member_selection(self):
        for streaming in (True, False):
            with self.subTest(streaming=streaming):
                name = f"copy-failure-{streaming}.bin"
                cache_path, resolved = self._prefix_and_resolved(name)
                (self.backend_dir / name).write_bytes(b"prefix" + b"whole file")
                with patch.object(self.fs, "_streaming_reads", streaming), \
                        patch.object(self.backend, "supports_range_reads", return_value=False), \
                        patch.object(self.backend, "copy_to_local", side_effect=OSError(errno.EIO, "copy failed")) as copy, \
                        patch.object(self.fs.recompute_engine, "can_recompute", return_value=True), \
                        patch.object(self.fs.recompute_engine, "recompute_file",
                                     return_value=SimpleNamespace(success=False)):
                    with self.assertRaises(FuseOSError):
                        self.fs.open(resolved.requested_path, os.O_RDONLY)
                    copy.assert_called_once()
                self._assert_prefix_restored(cache_path)
                self.backend.set_available(False)
                try:
                    self.assertEqual(self._read_whole(resolved.requested_path, 64), b"prefix")
                finally:
                    self.backend.set_available(True)

    def test_prefix_refill_source_denial_survives_offline_reopen(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        member_stat = self.backend.stat
        for phase in ("selection", "range-retry", "whole-confirmation"):
            with self.subTest(phase=phase):
                name = phase + ".bin"
                cache_path, resolved = self._prefix_and_resolved(name)
                (self.backend_dir / name).write_bytes(b"prefix and remainder")
                path = resolved.requested_path
                original = cache_path.stat().st_ino
                attempts = 0

                def probe(canonical_path):
                    nonlocal attempts
                    attempts += 1
                    if phase == "selection" or attempts == 2:
                        raise PermissionError(errno.EPERM, "member refused selection")
                    return member_stat(canonical_path)

                def confirm(canonical_path):
                    if phase == "whole-confirmation" and not cache_path.exists():
                        raise PermissionError(errno.EPERM, "member refused confirmation")
                    return member_stat(canonical_path)

                try:
                    with patch.object(self.fs, "_streaming_reads", phase != "whole-confirmation"), \
                            patch.object(self.backend, "stat",
                                         side_effect=confirm if phase == "whole-confirmation" else probe), \
                            self.assertRaises(FuseOSError) as denied:
                        self.fs.open(path, os.O_RDONLY)
                    self.assertEqual(denied.exception.errno, errno.EPERM)
                    self._assert_prefix_restored(cache_path)
                    self.assertEqual(cache_path.stat().st_ino, original)
                    self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
                    self.backend.set_available(False)
                    with self.assertRaises(FuseOSError) as denied:
                        self.fs.open(path, os.O_RDONLY)
                    self.assertEqual(denied.exception.errno, errno.EACCES)
                finally:
                    self.backend.set_available(True)
                self.assertEqual(self._read_whole(path, 64), b"prefix and remainder")

    def test_denied_prefix_keeps_its_marker_when_restoration_cannot_name_it(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        cache_path, resolved = self._prefix_and_resolved("saved-denial.bin")
        (self.backend_dir / cache_path.name).write_bytes(b"prefix and remainder")
        member_stat = self.backend.stat
        attempts = 0

        def refuse_retry(canonical_path):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                raise PermissionError(errno.EACCES, "member refused retry")
            return member_stat(canonical_path)

        with patch.object(self.backend, "stat", side_effect=refuse_retry), \
                patch.object(self.fs, "_put_back_prefix", return_value=False), \
                self.assertRaises(FuseOSError) as denied:
            self.fs.open(resolved.requested_path, os.O_RDONLY)
        self.assertEqual(denied.exception.errno, errno.EACCES)
        self.assertFalse(cache_path.exists())
        saved, = self.cache_dir.glob(".storage-prefix-*")
        self.assertEqual(saved.read_bytes(), b"prefix")
        self.assertEqual(os.getxattr(saved, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)

    def test_prefix_stat_read_denial_precedes_missing_size(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        cache_path, resolved = self._prefix_and_resolved("denied-without-size.bin")
        path = resolved.requested_path
        observation = SimpleNamespace(st_mode=0o200, st_size=None)
        with patch.object(self.backend, "stat", return_value=observation), \
                patch.object(self.backend, "get_size", side_effect=OSError(errno.EIO, "size unavailable")), \
                self.assertRaises(FuseOSError) as denied:
            self._read_whole(path, 64)
        self.assertEqual(denied.exception.errno, errno.EACCES)
        self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self._assert_prefix_restored(cache_path)
        self.backend.set_available(False)
        try:
            with self.assertRaises(FuseOSError) as offline:
                self._read_whole(path, 64)
            self.assertEqual(offline.exception.errno, errno.EACCES)
        finally:
            self.backend.set_available(True)

    def test_late_prefix_refill_checks_its_own_sources_denial(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        name = "late-denied-prefix.bin"
        path = "/" + name
        manager = self.fs._streaming_manager
        cached_outcome = manager._cached_outcome
        promoted = False

        def cache_after_open_started(virtual_path, canonical_path):
            nonlocal promoted
            if not promoted:
                self._prefix_and_resolved(name)
                promoted = True
            return cached_outcome(virtual_path, canonical_path)

        def deny_before_outage(canonical_path):
            self.backend.set_available(False)
            raise PermissionError(errno.EACCES, "prefix source refused the probe")

        cache_path = self.cache_dir / name
        try:
            with patch.object(manager, "_cached_outcome", side_effect=cache_after_open_started), \
                    patch.object(self.backend, "stat", side_effect=deny_before_outage), \
                    self.assertRaises(FuseOSError) as denied:
                self._read_whole(path, 64)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
            self._assert_prefix_restored(cache_path)
            with self.assertRaises(FuseOSError) as offline:
                self._read_whole(path, 64)
            self.assertEqual(offline.exception.errno, errno.EACCES)
        finally:
            self.backend.set_available(True)

    def test_denied_prefix_keeps_its_errno_when_no_witness_fits(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        cache_path, resolved = self._prefix_and_resolved("denied-witness-cap.bin")
        os.setxattr(cache_path, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
        real_open = os.open

        def no_witness(target, flags, *args, **kwargs):
            if flags & os.O_PATH:
                raise OSError(errno.EMFILE, "descriptor table exhausted")
            return real_open(target, flags, *args, **kwargs)

        for streaming in (True, False):
            with self.subTest(streaming=streaming), \
                    patch.object(self.fs, "_streaming_reads", streaming), \
                    patch.object(self.backend, "stat") as member_stat:
                with patch.object(self.fs, "_STALE_WITNESS_LIMIT", 0), \
                        self.assertRaises(FuseOSError) as capped:
                    self._read_whole(resolved.requested_path, 64)
                self.assertEqual(capped.exception.errno, errno.EACCES)
                with patch.object(os, "open", side_effect=no_witness), \
                        self.assertRaises(FuseOSError) as exhausted:
                    self._read_whole(resolved.requested_path, 64)
                self.assertEqual(exhausted.exception.errno, errno.EACCES)
                member_stat.assert_not_called()
        self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self._assert_prefix_restored(cache_path)

    def test_online_prefix_reserves_a_witness_before_member_selection(self):
        cache_path, resolved = self._prefix_and_resolved("witness-cap.bin")
        (self.backend_dir / cache_path.name).write_bytes(b"prefix and remainder")
        manager = self.fs._streaming_manager
        for streaming in (True, False):
            with self.subTest(streaming=streaming), \
                    patch.object(self.fs, "_streaming_reads", streaming), \
                    patch.object(self.fs, "_STALE_WITNESS_LIMIT", 0), \
                    patch.object(manager, "select_stream_source") as range_probe, \
                    patch.object(self.fs, "_select_backend_for_read") as whole_probe, \
                    self.assertRaises(FuseOSError) as refused:
                self.fs.open(resolved.requested_path, os.O_RDONLY)
            self.assertEqual(refused.exception.errno, errno.EAGAIN)
            range_probe.assert_not_called()
            whole_probe.assert_not_called()
            self._assert_prefix_restored(cache_path)

    def test_ranged_refetch_restores_prefix_when_retry_and_recompute_fail(self):
        cache_path, resolved = self._prefix_and_resolved("ranged-outage.bin")
        path = resolved.requested_path
        (self.backend_dir / "ranged-outage.bin").write_bytes(b"prefix and remainder")
        manager = self.fs._streaming_manager
        select_source = manager.select_stream_source
        attempts = []

        def disconnect_on_retry(canonical_path):
            attempts.append(canonical_path)
            if len(attempts) == 1:
                return select_source(canonical_path)
            self.backend.set_available(False)
            raise OSError(errno.EHOSTUNREACH, "member went offline after selection")

        def failed_recompute(requested_path, output_path, timeout):
            output_path.write_bytes(b"failed output")
            return SimpleNamespace(success=False)

        try:
            with patch.object(manager, "select_stream_source", side_effect=disconnect_on_retry) as select, \
                    patch.object(self.fs.recompute_engine, "can_recompute", return_value=True), \
                    patch.object(self.fs.recompute_engine, "recompute_file", side_effect=failed_recompute) as recompute, \
                    self.assertRaises(FuseOSError) as refused:
                self.fs.open(path, os.O_RDONLY)
            self.assertEqual(refused.exception.errno, errno.EHOSTUNREACH)
            self.assertEqual(select.call_count, 2)
            recompute.assert_called_once()
            self._assert_prefix_restored(cache_path)
            self.assertEqual(self._read_whole(path, 64), b"prefix")
        finally:
            self.backend.set_available(True)

    def test_late_prefix_from_offline_source_survives_alternate_source_outcomes(self):
        other_dir = self.temp_dir / "late-prefix-member"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        manager = self.fs._streaming_manager
        select_source = manager.select_stream_source
        self.backend.set_available(False)
        try:
            for outcome in ("ranged", "nonrange", "missing", "probe-error"):
                name = f"late-prefix-{outcome}.bin"
                if outcome in ("ranged", "nonrange"):
                    (other_dir / name).write_bytes(b"prefix and remainder")

                def promote_during_selection(canonical_path):
                    self._prefix_and_resolved(name)
                    if outcome == "probe-error":
                        raise OSError(errno.EACCES, "alternate probe failed")
                    return select_source(canonical_path)

                with self.subTest(outcome=outcome), \
                        patch.object(other, "supports_range_reads", return_value=outcome != "nonrange"), \
                        patch.object(manager, "select_stream_source", side_effect=promote_during_selection) as select:
                    self.assertEqual(self._read_whole("/" + name, 64), b"prefix")
                    select.assert_called_once()
        finally:
            self.backend.set_available(True)

    def test_prefix_source_offline_with_other_member_online(self):
        cache_path, resolved = self._prefix_and_resolved("one-source.bin")
        other_dir = self.temp_dir / "other"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        self.backend.set_available(False)
        try:
            for streaming in (True, False):
                with self.subTest(streaming=streaming), patch.object(self.fs, "_streaming_reads", streaming):
                    self.assertEqual(self._read_whole(resolved.requested_path, 64), b"prefix")
        finally:
            self.backend.set_available(True)
        self._assert_prefix_restored(cache_path)

    def test_existing_prefix_survives_source_outage_during_ranged_selection(self):
        payload = b"prefix and remainder"
        other_dir = self.temp_dir / "replacement-prefix-member"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        manager = self.fs._streaming_manager
        select_source = manager.select_stream_source

        for outcome, disconnect_on in (("first-selection", 1), ("retry", 2), ("missing", 1)):
            with self.subTest(outcome=outcome):
                name = f"known-prefix-outage-{outcome}.bin"
                cache_path, resolved = self._prefix_and_resolved(name)
                (self.backend_dir / name).write_bytes(payload)
                if outcome != "missing":
                    (other_dir / name).write_bytes(payload)
                probes = []

                def source_goes_offline(canonical_path):
                    probes.append(canonical_path)
                    if len(probes) == disconnect_on:
                        self.backend.set_available(False)
                    return select_source(canonical_path)

                try:
                    with patch.object(manager, "select_stream_source", side_effect=source_goes_offline), \
                            self.assertRaises(FuseOSError) as refused:
                        self.fs.open(resolved.requested_path, os.O_RDONLY)
                    self.assertEqual(len(probes), disconnect_on)
                    self.assertEqual(refused.exception.errno, errno.EHOSTUNREACH)
                    self._assert_prefix_restored(cache_path)
                    self.assertFalse(self.fs._partial_cache_path(cache_path).exists())
                    self.assertEqual(self._read_whole(resolved.requested_path, 64), b"prefix")
                finally:
                    self.backend.set_available(True)
                self.assertEqual(self._read_whole(resolved.requested_path, 64), payload)

    def test_range_retry_hands_its_saved_prefix_to_the_whole_copy(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        other_dir = self.temp_dir / "prefix-nonrange-replacement"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        manager = self.fs._streaming_manager
        select = manager.select_stream_source
        restore = self.fs._put_back_prefix

        for durable_denial in (False, True):
            with self.subTest(durable_denial=durable_denial):
                name = f"prefix-range-switch-{durable_denial}.bin"
                cache_path, resolved = self._prefix_and_resolved(name)
                initial_inode = cache_path.stat().st_ino
                (self.backend_dir / name).write_bytes(b"prefix and remainder")
                (other_dir / name).write_bytes(b"prefix and remainder")
                if durable_denial:
                    os.setxattr(cache_path, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED)
                probes = 0

                def switch_to_nonrange(canonical_path):
                    nonlocal probes
                    probes += 1
                    if probes == 2:
                        self.backend.set_available(False)
                    return select(canonical_path)

                def restore_after_copy(*args):
                    if durable_denial and not copy.called:
                        return False  # An unnecessary, intermediate restore failed.
                    return restore(*args)

                path = resolved.requested_path
                try:
                    with patch.object(manager, "select_stream_source", side_effect=switch_to_nonrange), \
                            patch.object(other, "supports_range_reads", return_value=False), \
                            patch.object(other, "copy_to_local", side_effect=OSError(errno.EIO, "copy failed")) as copy, \
                            patch.object(self.fs, "_set_aside_unindexed_prefix",
                                         wraps=self.fs._set_aside_unindexed_prefix) as move, \
                            patch.object(self.fs, "_put_back_prefix", side_effect=restore_after_copy), \
                            self.assertRaises(FuseOSError) as failed:
                        self._read_whole(path, 64)
                    self.assertEqual(failed.exception.errno, errno.EIO)
                    self.assertEqual(probes, 2)
                    copy.assert_called_once()
                    move.assert_called_once()
                    self._assert_prefix_restored(cache_path)
                    self.assertEqual(cache_path.stat().st_ino, initial_inode)
                    if durable_denial:
                        self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
                        with self.assertRaises(FuseOSError) as denied:
                            self._read_whole(path, 64)
                        self.assertEqual(denied.exception.errno, errno.EACCES)
                    else:
                        self.assertEqual(self._read_whole(path, 64), b"prefix")
                finally:
                    self.backend.set_available(True)

    def test_alternate_member_denial_preserves_the_original_offline_prefix(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR

        name = "alternate-denial.bin"
        cache_path, resolved = self._prefix_and_resolved(name)
        (self.backend_dir / name).write_bytes(b"prefix and remainder")
        other_dir = self.temp_dir / "prefix-alternate-denied"
        other_dir.mkdir()
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        manager = self.fs._streaming_manager
        select = manager.select_stream_source
        probes = 0

        def source_goes_offline_on_retry(canonical_path):
            nonlocal probes
            probes += 1
            if probes == 2:
                self.backend.set_available(False)
            return select(canonical_path)

        path = resolved.requested_path
        try:
            with patch.object(manager, "select_stream_source", side_effect=source_goes_offline_on_retry), \
                    patch.object(other, "stat", side_effect=PermissionError(errno.EACCES, "alternate refused")), \
                    self.assertRaises(FuseOSError) as denied:
                self._read_whole(path, 64)
            self.assertEqual(denied.exception.errno, errno.EACCES)
            self.assertEqual(probes, 2)
            self._assert_prefix_restored(cache_path)
            self.assertNotIn(STALE_LAST_GOOD_XATTR, os.listxattr(cache_path))
            self.assertEqual(self._read_whole(path, 64), b"prefix")
        finally:
            self.backend.set_available(True)

    def test_original_member_denial_survives_failure_after_alternate_selection(self):
        from storage.cache_metadata import STALE_LAST_GOOD_XATTR, STALE_READ_DENIED

        name = "denial-before-alternate.bin"
        cache_path, resolved = self._prefix_and_resolved(name)
        other_dir = self.temp_dir / "prefix-alternate-readable"
        other_dir.mkdir()
        (other_dir / name).write_bytes(b"prefix and remainder")
        other = LocalBackend("other", str(other_dir))
        self.fs.backends[other.name] = other
        path = resolved.requested_path

        with patch.object(self.backend, "stat", side_effect=PermissionError(errno.EACCES, "source refused")), \
                patch.object(other, "stat", wraps=other.stat) as alternate_stat, \
                patch("storage.streaming.os.ftruncate", side_effect=OSError(errno.EIO, "staging failed")), \
                self.assertRaises(FuseOSError) as failed:
            self._read_whole(path, 64)
        self.assertEqual(alternate_stat.call_count, 2)
        self.assertEqual(failed.exception.errno, errno.EIO)
        self._assert_prefix_restored(cache_path)
        self.assertEqual(os.getxattr(cache_path, STALE_LAST_GOOD_XATTR), STALE_READ_DENIED)
        self.backend.set_available(False)
        try:
            with self.assertRaises(FuseOSError) as offline:
                self._read_whole(path, 64)
            self.assertEqual(offline.exception.errno, errno.EACCES)
        finally:
            self.backend.set_available(True)

    def test_failed_probe_does_not_serve_a_prefix_cached_meanwhile(self):
        manager = self.fs._streaming_manager
        cache_path = self.cache_dir / "gone.bin"
        (self.backend_dir / "gone.bin").write_bytes(b"x" * 8192)

        def prefix_then_fail(canonical_path):
            cache_path.write_bytes(b"x" * 100)
            self._mark_clean_prefix(cache_path)
            raise OSError(errno.EHOSTUNREACH, "member down")

        with patch.object(manager, "select_stream_source", side_effect=prefix_then_fail), \
                self.assertRaises(FuseOSError) as down:
            self.fs.open('/gone.bin', os.O_RDONLY)
        self.assertEqual(down.exception.errno, errno.EHOSTUNREACH)
        self.assertTrue(cache_path.exists())  # kept for offline opens

        with patch.object(manager, "select_stream_source",
                          side_effect=OSError(errno.EACCES, "member denied access")), \
                self.assertRaises(FuseOSError) as denied:
            self.fs.open('/gone.bin', os.O_RDONLY)
        self.assertEqual(denied.exception.errno, errno.EACCES)
        self.assertEqual(cache_path.read_bytes(), b"x" * 100)

    def test_streaming_open_gives_up_on_a_cleanup_that_does_not_finish(self):
        manager = self.fs._streaming_manager
        payload = os.urandom(64 * 1024)
        (self.backend_dir / "stuck.bin").write_bytes(payload)
        vfd_a = self.fs.open('/stuck.bin', os.O_RDONLY)
        session = self._session_for(vfd_a)
        with session.lock:
            session.failed_cleanup_claimed = True
        with patch("storage.streaming.STREAMING_CLEANUP_WAIT_SECONDS", 0.1), \
                patch.object(self.backend, "copy_to_local") as copy, \
                self.assertRaises(FuseOSError) as retry:
            self.fs.open('/stuck.bin', os.O_RDONLY)
        self.assertEqual(retry.exception.errno, errno.EAGAIN)
        copy.assert_not_called()
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_open_error_existing_session"], 1)
        with session.lock:
            session.failed_cleanup_claimed = False
        self.fs.release('/stuck.bin', vfd_a)

    def test_prefix_promotion_truncates_the_session_inode_it_read(self):
        """Promotion reads session.io_fd before it takes io_lock. Nothing
        can close that descriptor in between: the failed cleanup is
        claimed only with no readers and the worker done (or by the
        worker's own tail), an open meanwhile waits for the claim and is
        refused rather than attached, and unmount closes only idle
        sessions once the FUSE loop has stopped. Pinned through the
        release path with the truncate held and an open racing it."""
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "promoted.bin").write_bytes(payload)
        vfd = self.fs.open('/promoted.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        self.assertEqual(self.fs.read('/promoted.bin', 4096, 0, vfd), payload[:4096])
        with session.lock:
            session.error = OSError(errno.EHOSTUNREACH, "simulated transient drop")
            manager._schedule_background(session)
        self.assertTrue(session.background_finished.wait(timeout=3.0))
        io_fd = session.io_fd
        inode = os.fstat(io_fd).st_ino
        cache = self.fs.cache_manager
        real_truncate = cache.truncate_streaming_fd
        entered, go = threading.Event(), threading.Event()
        self.addCleanup(go.set)
        truncated = []

        def held_truncate(fd, size):
            entered.set()
            go.wait(timeout=10.0)
            truncated.append(os.fstat(fd).st_ino)
            return real_truncate(fd, size)

        with patch.object(cache, "truncate_streaming_fd", side_effect=held_truncate), \
                patch("storage.streaming.STREAMING_CLEANUP_WAIT_SECONDS", 0.1):
            releasing = threading.Thread(target=lambda: self.fs.release('/promoted.bin', vfd))
            releasing.start()
            self.assertTrue(entered.wait(timeout=5.0))
            with self.assertRaises(FuseOSError) as racing:
                self.fs.open('/promoted.bin', os.O_RDONLY)
            self.assertEqual(racing.exception.errno, errno.EAGAIN)
            self.assertEqual(session.io_fd, io_fd)
            self.assertEqual(os.fstat(io_fd).st_ino, inode)
            go.set()
            releasing.join(timeout=5.0)
        self.assertEqual(truncated, [inode])
        self.assertEqual(session.io_fd, -1)
        prefix_charge = cache._round_up(4096)
        self.assertEqual(cache.get_total_cache_size(), prefix_charge)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), prefix_charge)
        with patch.object(self.fs, "_streaming_reads", False):
            self.assertEqual(self._read_whole('/promoted.bin', len(payload)), payload)
        whole_charge = cache._round_up(len(payload))
        self.assertEqual(cache.get_total_cache_size(), whole_charge)
        cache.mark_cache_size_dirty()
        self.assertEqual(cache.get_total_cache_size(), whole_charge)

    def test_streaming_open_replaces_a_failed_session_a_reader_still_holds(self):
        # The session failed (a transient member error) while a reader keeps
        # it open. A new open must not inherit that error for as long as the
        # reader stays: it gets a fresh session, and the old reader keeps
        # its descriptor and its error.
        self.backend.copy_delay = 0
        manager = self.fs._streaming_manager
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "failed.bin").write_bytes(payload)
        vfd_a = self.fs.open('/failed.bin', os.O_RDONLY)
        session_a = self._session_for(vfd_a)
        self.assertEqual(self.fs.read('/failed.bin', 4096, 0, vfd_a), payload[:4096])
        with session_a.lock:
            session_a.error = OSError(errno.EHOSTUNREACH, "simulated transient drop")
            manager._schedule_background(session_a)
            self.assertFalse(session_a.failed_cleanup_claimed)
        self.assertTrue(session_a.background_finished.wait(timeout=3.0))
        self.assertGreaterEqual(session_a.io_fd, 0)

        with patch.object(self.backend, "copy_to_local") as copy:
            vfd_b = self.fs.open('/failed.bin', os.O_RDONLY)
            copy.assert_not_called()
        session_b = self._session_for(vfd_b)
        self.assertIsNot(session_b, session_a)
        self.assertTrue(session_a.detached)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_failed_sessions_replaced"], 1)
        partial = self.cache_dir / "failed.bin.storage.partial"
        self.assertEqual(os.stat(partial).st_ino, os.fstat(session_b.io_fd).st_ino)
        # R2-I2: the replaced session's descriptor and unlinked partial stay
        # charged while its reader holds them.
        self.assertEqual(manager.session_descriptor_count(), 2)
        self.assertEqual(self.fs._streaming_stats_snapshot()["streaming_session_descriptors"], 2)
        block = self.fs.cache_manager.block_size
        self.fs.cache_manager.mark_cache_size_dirty()
        self.assertEqual(self.fs.cache_manager.get_total_cache_size(), block)

        # The old reader keeps its bytes and its error; the new one reads everything.
        self.assertEqual(self.fs.read('/failed.bin', 4096, 0, vfd_a), payload[:4096])
        with self.assertRaises(FuseOSError) as old_error:
            self.fs.read('/failed.bin', 4096, 128 * 1024, vfd_a)
        self.assertEqual(old_error.exception.errno, errno.EHOSTUNREACH)
        for offset in range(0, len(payload), 32 * 1024):
            self.assertEqual(
                self.fs.read('/failed.bin', 32 * 1024, offset, vfd_b), payload[offset:offset + 32 * 1024],
            )

        # The old session's last release closes its descriptor and leaves
        # the successor's partial and cache file alone.
        self.fs.release('/failed.bin', vfd_a)
        self.assertEqual(session_a.io_fd, -1)
        self.assertEqual(self.fs.cache_manager.get_total_cache_size(), len(payload))
        self.assertEqual(manager.session_descriptor_count(), 1)
        self.assertFalse(session_b.detached)
        self.fs.release('/failed.bin', vfd_b)
        self.assertTrue(session_b.background_finished.wait(timeout=5.0))
        self.assertEqual((self.cache_dir / "failed.bin").read_bytes(), payload)

    def test_streaming_open_refetches_after_a_complete_sessions_finalize_failure(self):
        path = "/whole.bin"
        member_file = self.backend_dir / "whole.bin"
        payload = b"a" * (64 * 1024)
        replacement = b"b" * len(payload)
        member_file.write_bytes(payload)
        failed = OSError(errno.EIO, "simulated finalize failure")
        first = self.fs.open(path, os.O_RDONLY)
        try:
            session = self._session_for(first)
            with patch("storage.streaming.copy_member_attributes", side_effect=failed):
                self.assertEqual(self.fs.read(path, len(payload), 0, first), payload)
                self.assertTrue(session.background_finished.wait(timeout=5))
            self.assertIs(session.error, failed)
            self.assertTrue(session.prefetch_complete)

            member_file.write_bytes(replacement)
            second = self.fs.open(path, os.O_RDONLY)
            try:
                self.assertIsNot(self._session_for(second), session)
                self.assertEqual(self.fs.read(path, len(payload), 0, second), replacement)
                self.assertEqual(self.fs.read(path, len(payload), 0, first), payload)
            finally:
                self.fs.release(path, second)
        finally:
            self.fs.release(path, first)

    def test_streaming_claimed_chunk_uses_no_worker_until_read_finishes(self):
        manager = self.fs._streaming_manager
        payload = os.urandom(192 * 1024)
        (self.backend_dir / "claimed.bin").write_bytes(payload)
        vfd = self.fs.open('/claimed.bin', os.O_RDONLY)
        session = self._session_for(vfd)
        with session.lock:
            session.in_flight_ranges.append((0, session.file_size))
            session.readers_consumed = True
            session.read_ahead_started = True
            manager._schedule_background(session)
        self.assertEqual(manager._download_pool.snapshot(), (0, 0, 0))
        with session.lock:
            session.in_flight_ranges.clear()
            manager._schedule_background(session)
        self.assertTrue(session.background_finished.wait(timeout=3.0))
        self.assertEqual((self.cache_dir / "claimed.bin").read_bytes(), payload)
        self.fs.release('/claimed.bin', vfd)

    def test_streaming_staging_file_name_is_not_a_bare_token(self):
        (self.backend_dir / "staged.bin").write_bytes(os.urandom(64 * 1024))
        created = []
        real_open = os.open

        def spy_open(path, *args, **kwargs):
            created.append(Path(path).name)
            return real_open(path, *args, **kwargs)

        with patch.object(os, "open", side_effect=spy_open):
            vfd = self.fs.open('/staged.bin', os.O_RDONLY)
        self.fs.release('/staged.bin', vfd)
        self.assertTrue(any(name.startswith(".storage-staging-") for name in created), created)
        self.assertFalse(any(re.match(r"\.[0-9a-f]{16}\.", name) for name in created), created)

    def _install_case(self, name, final_bytes=None):
        from types import SimpleNamespace
        partial = self.cache_dir / (name + ".storage.partial")
        final = self.cache_dir / name
        partial.write_bytes(b"streamed")
        if final_bytes is not None:
            final.write_bytes(final_bytes)
        session = SimpleNamespace(
            partial_cache_path=partial, final_cache_path=final, canonical_path='/' + name,
        )
        return session, partial, final

    def _no_hard_links(self):
        real_link = os.link

        def link(src, dst, *args, **kwargs):
            if str(src).startswith(str(self.cache_dir)):
                raise OSError(errno.EPERM, "no hard links here")
            return real_link(src, dst, *args, **kwargs)

        return patch("os.link", side_effect=link)

    def test_streaming_install_without_hard_links_does_not_replace(self):
        manager = self.fs._streaming_manager
        session, partial, final = self._install_case("nolink-taken.bin", final_bytes=b"writer")
        with self._no_hard_links():
            outcome = manager._install_partial(session)
        if outcome == "unsupported":
            self.skipTest("the test filesystem has no RENAME_NOREPLACE")
        self.assertEqual(outcome, "taken")
        self.assertEqual(final.read_bytes(), b"writer")
        self.assertTrue(partial.exists())

        session, partial, final = self._install_case("nolink-free.bin")
        with self._no_hard_links():
            self.assertEqual(manager._install_partial(session), "installed")
        self.assertEqual(final.read_bytes(), b"streamed")
        self.assertFalse(partial.exists())

    def test_streaming_install_without_any_no_replace_declines(self):
        # Neither link() nor RENAME_NOREPLACE: a check and a rename would
        # race a writer, so the partial is not installed at all.
        import storage.streaming as streaming_module
        manager = self.fs._streaming_manager
        session, partial, final = self._install_case("noreplace.bin")
        unsupported = OSError(errno.ENOSYS, "no renameat2")
        with self._no_hard_links(), \
                patch.object(streaming_module, "_rename_noreplace", side_effect=unsupported):
            self.assertEqual(manager._install_partial(session), "unsupported")
        self.assertFalse(os.path.lexists(final))
        self.assertTrue(partial.exists())

    def test_streaming_discard_labels_state_with_the_real_outcome(self):
        manager = self.fs._streaming_manager
        for outcome, status in (("taken", "superseded"), ("unsupported", "unsupported")):
            name = f"label-{outcome}.bin"
            (self.backend_dir / name).write_bytes(os.urandom(64 * 1024))
            vfd = self.fs.open('/' + name, os.O_RDONLY)
            session = self._session_for(vfd)
            # As in production, discard runs with no worker fetching.
            with session.lock:
                session.stop_requested = True
                manager._schedule_background(session)
            self.assertTrue(session.background_finished.wait(timeout=5.0))
            with patch.object(manager, "_snapshot_streaming_state") as snapshot, \
                    patch.object(manager, "_log_streaming_state_change"):
                manager._discard_superseded_session(session, outcome)
            snapshot.assert_called_once_with(session, status)
            self.fs.release('/' + name, vfd)
        self.assertEqual(manager._not_installed_reason("taken"), "cache-path-filled")
        self.assertEqual(manager._not_installed_reason("unsupported"), "unsupported")


class TestControlRequests(unittest.TestCase):
    """The mount control dispatcher, called directly: no socket, no mount."""

    VALID_ID = "0123456789abcdef0123456789abcdef"

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        (self.temp_dir / "cache").mkdir()
        (self.temp_dir / "backend").mkdir()
        self.fs = StorageFS(
            cache_root=self.temp_dir / "cache",
            state_db=self.temp_dir / "state.db",
            backends={"backend": LocalBackend("backend", str(self.temp_dir / "backend"))},
            cache_size=1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
            streaming_reads=True,
            streaming_chunk_size=32 * 1024,
            mountpoint="/example",
        )
        self.manager = self.fs._streaming_manager
        # As if published; the socket itself is not started here.
        self.manager._control_server.cache_identity = (1, 2)
        self.initial_limits = self.manager.download_limits()

    def tearDown(self):
        try:
            self.fs.destroy('/')
        finally:
            shutil.rmtree(self.temp_dir, ignore_errors=True)

    def handle(self, request):
        if not isinstance(request, str):
            request = json.dumps(request)
        return self.manager._handle_control_request(request)

    def test_rejected_requests(self):
        set_message = "Provide at least one live streaming limit to set"
        cancel_message = "Provide a complete download ID from 'storage control ... downloads'"
        extra_message = "Unexpected arguments for control command"
        object_message = "Expected a JSON control request object"
        cases = [
            ('{"command": "status", "command": "status"}', "Duplicate field in control request"),
            ('{"command": "streaming.set", "limits": {"max_download_workers": 2, '
             '"max_download_workers": 3}}', "Duplicate field in control request"),
            ("not json", object_message),
            ("[]", object_message),
            ('"status"', object_message),
            ("null", object_message),
            ("[" * 100000, object_message),
            ({}, "Unknown mount control command"),
            ({"command": "streaming.delete"}, "Unknown mount control command"),
            ({"command": None}, "Unknown mount control command"),
            ({"command": ["status"]}, "Unknown mount control command"),
            ({"command": "status", "verbose": True}, extra_message),
            ({"command": "streaming.get", "limits": {}}, extra_message),
            ({"command": "downloads.list", "id": self.VALID_ID}, extra_message),
            ({"command": "streaming.set"}, set_message),
            ({"command": "streaming.set", "limits": {}}, set_message),
            ({"command": "streaming.set", "limits": None}, set_message),
            ({"command": "streaming.set", "limits": [["max_download_workers", 2]]}, set_message),
            ({"command": "streaming.set", "limits": "max_download_workers=2"}, set_message),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2}, "extra": 1},
             set_message),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2, "bogus": 1}},
             "unknown download limit: bogus"),
            ({"command": "streaming.set", "limits": {"self": 1}}, "unknown download limit: self"),
            ({"command": "streaming.set", "limits": {"limits": 1}}, "unknown download limit: limits"),
            ({"command": "streaming.set", "limits": {"max_download_workers": True}},
             "max_download_workers must be a positive integer or automatic"),
            ({"command": "streaming.set", "limits": {
                "streaming_keep_after_close": "0", "max_download_workers": True,
            }}, "max_download_workers must be a positive integer or automatic"),
            ({"command": "streaming.set", "limits": {"max_streaming_sessions": 2.0}},
             "obsolete streaming setting: max_streaming_sessions"),
            ({"command": "streaming.set", "limits": {"max_streaming_sessions": 0}},
             "obsolete streaming setting: max_streaming_sessions"),
            ({"command": "streaming.set", "limits": {
                "streaming_read_ahead_window": 4096, "max_download_workers": 0}},
             "max_download_workers must be a positive integer or automatic"),
            ({"command": "downloads.cancel"}, cancel_message),
            ({"command": "downloads.cancel", "id": self.VALID_ID[:-1]}, cancel_message),
            ({"command": "downloads.cancel", "id": self.VALID_ID + "0"}, cancel_message),
            ({"command": "downloads.cancel", "id": self.VALID_ID.upper()}, cancel_message),
            ({"command": "downloads.cancel", "id": self.VALID_ID + "\n"}, cancel_message),
            ({"command": "downloads.cancel", "id": int(self.VALID_ID, 16)}, cancel_message),
            ({"command": "downloads.cancel", "id": [self.VALID_ID]}, cancel_message),
            ({"command": "downloads.cancel", "id": self.VALID_ID, "force": True}, cancel_message),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2},
              "mountpoint": "/other"},
             "This control socket belongs to the mount at '/example', not '/other'"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2},
              "mountpoint": "/example/"},
             "This control socket belongs to the mount at '/example', not '/example/'"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2},
              "mountpoint": None}, "Expected the target mountpoint as a string"),
            ({"command": "downloads.cancel", "id": self.VALID_ID, "mountpoint": "/other"},
             "This control socket belongs to the mount at '/example', not '/other'"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2}, "cache": [1, 3]},
             "This control socket was published in a different cache directory"),
            ({"command": "downloads.cancel", "id": self.VALID_ID, "cache": [2, 2]},
             "This control socket was published in a different cache directory"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2}, "cache": "1:2"},
             "Expected the target cache identity as [device, inode]"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2}, "cache": [1, True]},
             "Expected the target cache identity as [device, inode]"),
            ({"command": "streaming.set", "limits": {"max_download_workers": 2}, "cache": [1, 2, 3]},
             "Expected the target cache identity as [device, inode]"),
            ({"command": "status", "mountpoint": "/other"},
             "This control socket belongs to the mount at '/example', not '/other'"),
        ]
        for request, message in cases:
            with self.subTest(request=request):
                with self.assertRaises(ControlError) as raised:
                    self.handle(request)
                self.assertTrue(str(raised.exception).startswith(message), str(raised.exception))
                # A rejected request, including a partly valid set, changes nothing.
                self.assertEqual(self.manager.download_limits(), self.initial_limits)

    def test_accepted_requests(self):
        legacy = self.handle("streaming-stats\n")
        self.assertEqual(legacy["active_streaming_sessions"], 0)
        self.assertNotIn("limits", legacy)

        status = self.handle({"command": "status"})
        self.assertEqual(set(status), {"mount", "stats", "limits", "restart_only"})
        self.assertEqual(status["mount"], {"mountpoint": "/example", "pid": os.getpid(),
                                           "cache": [1, 2]})
        named = self.handle({"command": "status", "mountpoint": "/example"})
        self.assertEqual(named["mount"], status["mount"])
        self.assertEqual(named["limits"], status["limits"])
        self.assertEqual(status["limits"], self.initial_limits)
        self.assertTrue(status["restart_only"]["streaming_reads"])
        self.assertEqual(status["restart_only"]["streaming_chunk_size"], 32 * 1024)

        self.assertEqual(
            self.handle({"command": "streaming.get"}),
            {"limits": self.initial_limits, "restart_only": status["restart_only"]},
        )

        changed = self.handle({"command": "streaming.set", "mountpoint": "/example",
                               "cache": [1, 2], "limits": {
            "streaming_read_ahead_window": 4096, "max_download_workers": 2,
        }})
        expected = {**self.initial_limits, "streaming_read_ahead_window": 4096, "max_download_workers": 2}
        self.assertEqual(changed["limits"], expected)
        self.assertEqual(self.manager.download_limits(), expected)

        self.assertEqual(self.handle({"command": "downloads.list"}), {"downloads": []})
        self.assertEqual(
            self.handle({"command": "downloads.cancel", "id": self.VALID_ID}),
            {"id": self.VALID_ID, "result": "not-found"},
        )

    def test_mount_through_a_symlink_reports_its_target(self):
        target = self.temp_dir / "mounted here"
        target.mkdir()
        (self.temp_dir / "link").symlink_to(target)
        fs = StorageFS(
            cache_root=self.temp_dir / "cache",
            state_db=self.temp_dir / "linked.db",
            backends={"backend": LocalBackend("backend", str(self.temp_dir / "backend"))},
            cache_size=1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
            mountpoint=str(self.temp_dir / "link"),
        )
        try:
            self.assertEqual(fs._streaming_manager.mountpoint, str(target.resolve()))
        finally:
            fs.destroy('/')

    def test_final_dot_mountpoint_publishes_without_a_mountpoint(self):
        fs = StorageFS(
            cache_root=self.temp_dir / "cache",
            state_db=self.temp_dir / "other.db",
            backends={"backend": LocalBackend("backend", str(self.temp_dir / "backend"))},
            cache_size=1024 * 1024,
            num_sync_workers=0,
            start_sync=False,
            mountpoint="/example/..",
        )
        try:
            manager = fs._streaming_manager
            self.assertIsNone(manager.mountpoint)
            # The socket still starts, for --cache and streaming-stats.
            with patch.object(manager._control_server, "start") as start:
                with self.assertLogs(manager.logger, "WARNING") as logged:
                    manager.init()
            start.assert_called_once_with()
            self.assertIn("report no mountpoint", logged.output[0])
            self.assertIn("without a final '.' or '..'", logged.output[0])

            manager._control_server.cache_identity = (1, 2)
            status = manager._handle_control_request(json.dumps({"command": "status", "cache": [1, 2]}))
            self.assertIsNone(status["mount"]["mountpoint"])
            self.assertEqual(status["mount"]["cache"], [1, 2])
            changed = manager._handle_control_request(json.dumps({
                "command": "streaming.set", "cache": [1, 2], "limits": {"max_download_workers": 2},
            }))
            self.assertEqual(changed["limits"]["max_download_workers"], 2)
            for named in ("/example/..", "/mnt", "/example"):
                with self.assertRaisesRegex(ControlError, "reports no mountpoint .*use --cache"):
                    manager._handle_control_request(json.dumps({
                        "command": "streaming.set", "mountpoint": named,
                        "limits": {"max_download_workers": 3},
                    }))
            self.assertEqual(manager.download_limits()["max_download_workers"], 2)
        finally:
            fs.destroy('/')

    def test_request_during_stop_says_the_mount_is_stopping(self):
        self.manager._control_server.cache_identity = None  # As stop() leaves it.
        with self.assertRaisesRegex(ControlError, "^This mount is stopping"):
            self.handle({"command": "streaming.set", "cache": [1, 2],
                         "limits": {"max_download_workers": 2}})
        self.assertEqual(self.manager.download_limits(), self.initial_limits)

    def test_update_download_limits_takes_a_dict_or_keywords(self):
        expected = {**self.initial_limits, "max_download_workers": 2, "streaming_read_ahead_window": 4096}
        self.assertEqual(self.manager.update_download_limits({"max_download_workers": 2},
                                                             streaming_read_ahead_window=4096), expected)
        with self.assertRaisesRegex(ValueError, "^unknown download limit: self$"):
            self.manager.update_download_limits({"self": 1})
        with self.assertRaisesRegex(ValueError, "^unknown download limit: self$"):
            self.manager.update_download_limits(**{"self": 1})
        self.assertEqual(self.manager.download_limits(), expected)

    def test_set_after_shutdown_is_refused(self):
        self.fs.destroy('/')
        with self.assertRaisesRegex(ControlError, "^mount is shutting down$"):
            self.handle({"command": "streaming.set", "limits": {"max_download_workers": 2}})
        self.assertEqual(self.manager.download_limits(), self.initial_limits)

class TestDescriptorLimit(unittest.TestCase):
    """mount_storage raises the soft RLIMIT_NOFILE, since streaming descriptors have no count limit."""

    def setUp(self):
        import logging
        self.logger = logging.getLogger("test-descriptor-limit")

    def test_soft_limit_is_raised_to_the_hard_limit(self):
        import resource
        from storage.fs import raise_descriptor_limit
        with patch("storage.fs.resource.getrlimit", return_value=(1024, 524288)), \
                patch("storage.fs.resource.setrlimit") as setrlimit, \
                self.assertLogs(self.logger, level="INFO") as logs:
            self.assertEqual(raise_descriptor_limit(self.logger), 524288)
        setrlimit.assert_called_once_with(resource.RLIMIT_NOFILE, (524288, 524288))
        self.assertIn("from 1024 to 524288", "\n".join(logs.output))

    def test_a_refused_raise_keeps_the_soft_limit_and_never_fails(self):
        from storage.fs import raise_descriptor_limit
        with patch("storage.fs.resource.getrlimit", return_value=(1024, 4096)), \
                patch("storage.fs.resource.setrlimit", side_effect=ValueError("not permitted")), \
                self.assertLogs(self.logger, level="WARNING"):
            self.assertEqual(raise_descriptor_limit(self.logger), 1024)
        with patch("storage.fs.resource.getrlimit", side_effect=OSError(errno.EPERM, "no")), \
                self.assertLogs(self.logger, level="WARNING"):
            self.assertIsNone(raise_descriptor_limit(self.logger))

    def test_limits_already_at_the_ceiling_or_infinite_are_left_alone(self):
        import resource
        from storage.fs import raise_descriptor_limit
        for limits in ((4096, 4096), (resource.RLIM_INFINITY, resource.RLIM_INFINITY),
                       (1024, resource.RLIM_INFINITY)):
            with patch("storage.fs.resource.getrlimit", return_value=limits), \
                    patch("storage.fs.resource.setrlimit") as setrlimit:
                self.assertEqual(raise_descriptor_limit(self.logger), limits[0])
            setrlimit.assert_not_called()

    def test_mount_raises_the_limit_before_serving(self):
        from storage.fs import mount_storage
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("cache", "mount", "member"):
                (root / name).mkdir()
            calls = []
            with patch("storage.fs.raise_descriptor_limit", side_effect=lambda logger: calls.append("limit")), \
                    patch("storage.fs.FUSE", side_effect=lambda *a, **k: calls.append("fuse")):
                mount_storage(
                    str(root / "mount"), root / "cache", root / "cache" / "state.db",
                    {"local0": LocalBackend("local0", str(root / "member"))},
                    1024 * 1024, foreground=True, allow_other=False,
                )
        self.assertEqual(calls, ["limit", "fuse"])


if __name__ == '__main__':
    unittest.main()

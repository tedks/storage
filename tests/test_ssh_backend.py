import concurrent.futures
import errno
import contextvars
import os
import shutil
import socket
import stat
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from storage.backends import ssh as ssh_module
from storage.backends import openssh, openssh_pool, ssh_pool
from storage.backends.base import (
    ChecksumUnavailable,
    MemberSourceMissing,
    bounded_copy,
    bulk_request,
    interactive_wait_cancellation,
    capacity_wait_cancellation,
    interactive_request,
    is_interactive_request,
)
from storage.backends.ssh import SSHBackend, SSHTransportRegistry
from storage.backends.ssh_pool import (
    BulkCapacityCancelled, BulkCapacityTimeout, CommandChannelClosed, CommandTimeout,
    MemberConnection, MemberUnavailable, RootAvailability,
    is_connection_error,
)


# --------------------------------------------------------------------------- #
# Fakes: a paramiko Transport with session channels, and an SFTP client that
# fails loudly if two threads use it at once (paramiko's is not thread-safe).
# --------------------------------------------------------------------------- #

class _FakeChannel:
    def __init__(self, transport):
        self.transport = transport
        self.timeout = None
        self.closed = False
        self.subsystem = None
        self.command = None
        self._out = b""
        self.status_event = threading.Event()
        self.exit_status = -1

    def settimeout(self, timeout):
        self.timeout = timeout

    def get_transport(self):
        return self.transport

    def gettimeout(self):
        return self.timeout

    def _check(self):
        if self.closed or not self.transport.active:
            raise EOFError("channel closed")

    def invoke_subsystem(self, name):
        self._check()
        if self.transport.subsystem_hook is not None:
            self.transport.subsystem_hook(self)
        self.subsystem = name

    def exec_command(self, command):
        self._check()
        self.command = command
        self.transport.commands.append(command)
        rc, out = self.transport.exec_handler(command)
        self._out = out
        self.exit_status = rc
        self.status_event.set()

    def recv(self, size):
        self._check()
        chunk, self._out = self._out[:size], self._out[size:]
        return chunk

    def close(self):
        if not self.closed:
            self.closed = True
            self.transport._channel_closed(self)


class _FakeTransport:
    def __init__(self, max_sessions=10):
        self.active = True
        self.max_sessions = max_sessions
        self.lock = threading.Lock()
        self.open_channels = []
        self.max_open_seen = 0
        self.sessions_opened = 0
        self.refusals = 0
        self.commands = []
        self.exec_handler = lambda _cmd: (0, b"")
        self.open_hook = None
        self.subsystem_hook = None
        self.sock = SimpleNamespace(settimeout_calls=[])
        self.sock.settimeout = self.sock.settimeout_calls.append

    def is_active(self):
        return self.active

    def open_session(self, timeout=None):
        if timeout is None:
            raise AssertionError("open_session without a timeout")
        if self.open_hook is not None:
            self.open_hook(timeout)
        if not self.active:
            raise ssh_module.paramiko.SSHException("SSH session not active")
        with self.lock:
            if len(self.open_channels) >= self.max_sessions:
                self.refusals += 1
                raise ssh_module.paramiko.ChannelException(2, "open failed")
            chan = _FakeChannel(self)
            self.open_channels.append(chan)
            self.sessions_opened += 1
            self.max_open_seen = max(self.max_open_seen, len(self.open_channels))
        return chan

    def _channel_closed(self, chan):
        with self.lock:
            if chan in self.open_channels:
                self.open_channels.remove(chan)

    def close(self):
        self.active = False
        for chan in list(self.open_channels):
            chan.close()


class _FakeRemoteFile:
    def __init__(self, sftp, data: bytes, mode: str = "rb"):
        self._sftp = sftp
        self._data = data
        self._offset = 0
        # paramiko's file is writable only with w, a or + in the mode.
        self._writable = any(flag in mode for flag in "wa+")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def seek(self, offset: int):
        self._offset = offset

    def prefetch(self, file_size=None, max_concurrent_requests=None):
        # paramiko 4 queues read-ahead for [0, file_size) only.
        self._sftp.server.prefetches.append(file_size)

    def stat(self):
        # SFTPFile.stat(): the open handle's attributes (an fstat request).
        return SimpleNamespace(st_size=len(self._data), st_mode=0o100644, st_mtime=1.0)

    def read(self, size: int):
        chunk = self._data[self._offset:self._offset + size]
        self._offset += len(chunk)
        return chunk

    def write(self, data: bytes):
        if not self._writable:
            raise OSError("File not open for writing")
        return len(data)

    def truncate(self, _size: int):
        pass


class _FakeSFTPClient:
    """Built on a channel, as paramiko.SFTPClient(chan) is."""

    # Set by tests: payload served by open(), files that exist, and hooks
    # called at the start of every request.
    def __init__(self, chan, server):
        self.chan = chan
        self.server = server
        self.closed = False
        self._busy = threading.Lock()
        server.clients.append(self)

    def get_channel(self):
        return self.chan

    def close(self):
        self.closed = True
        self.chan.close()

    def _request(self, name, path):
        if not self._busy.acquire(blocking=False):
            self.server.concurrent_use.append(name)
            self._busy.acquire()
        try:
            self.chan._check()
            self.server.requests.append((name, path, self.chan.gettimeout(),
                                         is_interactive_request()))
            hook = self.server.hooks.get(name)
            if hook is not None:
                hook(self, path)
            if self.server.delay:
                time.sleep(self.server.delay)
            self.chan._check()
        finally:
            self._busy.release()

    def stat(self, path):
        self._request("stat", path)
        if path in self.server.missing:
            # paramiko: IOError(errno.ENOENT, text), without the path.
            raise FileNotFoundError(errno.ENOENT, "No such file")
        return SimpleNamespace(st_size=len(self.server.payload), st_mode=0o100644,
                               st_mtime=1.0)

    def lstat(self, path):
        self._request("lstat", path)
        if path in self.server.missing:
            raise FileNotFoundError(errno.ENOENT, "No such file")
        if path in self.server.links:
            return SimpleNamespace(st_size=len(self.server.links[path]), st_mode=0o120777,
                                   st_mtime=1.0)
        return SimpleNamespace(st_size=len(self.server.payload), st_mode=0o100644,
                               st_mtime=1.0)

    def symlink(self, source, dest):
        self._request("symlink", dest)
        if dest in self.server.links or dest not in self.server.missing:
            raise OSError("Failure")  # sftp-server: EEXIST carries no errno
        self.server.missing.discard(dest)
        self.server.links[dest] = source

    def readlink(self, path):
        self._request("readlink", path)
        if path in self.server.missing:
            raise FileNotFoundError(errno.ENOENT, "No such file")
        if path in self.server.links:
            return self.server.links[path]
        # sftp-server: readlink(2)'s EINVAL becomes a status without an errno.
        raise OSError("Bad message")

    def open(self, path, mode):
        self._request("open", path)
        self.server.opens.append((path, mode))
        exists = path not in self.server.missing
        if "r" in mode and not exists:
            raise FileNotFoundError(errno.ENOENT, "No such file")
        if "x" in mode:
            if path in self.server.create_errors:
                raise self.server.create_errors[path]
            if exists:
                raise OSError("Failure")  # SFTP_FAILURE carries no errno
            self.server.missing.discard(path)
        return _FakeRemoteFile(self, self.server.payload, mode)

    def remove(self, path):
        self._request("remove", path)

    def mkdir(self, path):
        self._request("mkdir", path)

    def rmdir(self, path):
        self._request("rmdir", path)

    def listdir(self, path):
        self._request("listdir", path)
        return ["a", "b"]

    def listdir_attr(self, path):
        self._request("listdir_attr", path)
        return [SimpleNamespace(filename="a", st_mode=0o100644, st_size=1,
                                st_mtime=1.0, st_atime=1.0, st_uid=0, st_gid=0,
                                st_nlink=1)]

    def get(self, remote_path, local_path):
        self._request("get", remote_path)
        with open(local_path, "wb") as f:
            f.write(self.server.payload)

    def put(self, local_path, remote_path):
        self._request("put", remote_path)

    def rename(self, old_path, new_path):
        self._request("rename", old_path)

    def posix_rename(self, old_path, new_path):
        self._request("posix_rename", old_path)


class _FakeServer:
    """One fake sshd: the transports it accepted and the SFTP clients on them."""

    def __init__(self, max_sessions=10, payload=b"0123456789abcdef"):
        self.max_sessions = max_sessions
        self.payload = payload
        self.missing = set()
        self.links = {}  # remote path -> link target
        self.hooks = {}
        self.delay = 0.0
        self.clients = []
        self.requests = []
        self.concurrent_use = []
        self.opens = []
        self.prefetches = []
        self.create_errors = {}
        self.transports = []
        self.ssh_clients = []
        self.connect_calls = 0
        self.connect_error = None
        self.connect_gate = None  # an Event a connect waits on, if set
        self.exec_handler = lambda _cmd: (0, b"")
        self.lock = threading.Lock()

    def sftp_factory(self, chan):
        return _FakeSFTPClient(chan, self)

    def new_ssh_client(self):
        client = _FakeSSHClient(self)
        with self.lock:
            self.ssh_clients.append(client)
        return client

    def connect(self):
        """A MemberConnection connect callable."""
        client = self.new_ssh_client()
        client.connect()
        return client

    @property
    def transport(self):
        return self.transports[-1]


class _FakeSSHClient:
    def __init__(self, server):
        self.server = server
        self.transport = None
        self.closed = False
        self.connect_kwargs = []

    def set_missing_host_key_policy(self, _policy):
        pass

    def connect(self, **kwargs):
        self.connect_kwargs.append(kwargs)
        with self.server.lock:
            self.server.connect_calls += 1
        if self.server.connect_gate is not None:
            self.server.connect_gate.wait(timeout=10)
        error = self.server.connect_error
        if callable(error):
            error = error(kwargs)
        if error is not None:
            raise error
        self.transport = _FakeTransport(self.server.max_sessions)
        self.transport.exec_handler = self.server.exec_handler
        with self.server.lock:
            self.server.transports.append(self.transport)

    def get_transport(self):
        return self.transport

    def close(self):
        self.closed = True
        if self.transport is not None:
            self.transport.close()


def _pool(server, **kwargs):
    kwargs.setdefault("connect_timeout", 2.0)
    kwargs.setdefault("retry_interval", 5.0)
    return MemberConnection("ssh0", server.connect,
                            sftp_client_factory=server.sftp_factory, **kwargs)


def _run_threads(count, target):
    errors = []

    def wrapped(index):
        try:
            target(index)
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=wrapped, args=(i,), daemon=True) for i in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    stuck = [thread for thread in threads if thread.is_alive()]
    if stuck:
        raise AssertionError(f"{len(stuck)} of {count} worker threads never finished")
    return errors


class _InThread:
    """Run fn in a thread; result or exception is kept for the test."""

    def __init__(self, fn, interactive=False):
        self.result = None
        self.error = None
        self.done = threading.Event()

        def target():
            try:
                if interactive:
                    with interactive_request():
                        self.result = fn()
                else:
                    self.result = fn()
            except BaseException as exc:
                self.error = exc
            finally:
                self.done.set()

        self.thread = threading.Thread(target=target, daemon=True)
        self.thread.start()

    def join(self, timeout=10):
        self.thread.join(timeout)
        return not self.thread.is_alive()


class _Holder:
    """A thread that holds one SFTP lease until release() (a lease belongs to
    the thread that took it)."""

    def __init__(self, pool, interactive=False):
        self.pool = pool
        self._release = threading.Event()
        self._released = threading.Event()
        self._acquired = threading.Event()
        self.lease = None
        self.error = None
        self._release_error = None

        def target():
            try:
                if interactive:
                    with interactive_request():
                        self.lease = pool.acquire_sftp(1.0)
                else:
                    self.lease = pool.acquire_sftp(1.0)
            except BaseException as exc:
                self.error = exc
                self._acquired.set()
                return
            self._acquired.set()
            self._release.wait(timeout=20)
            pool.release(self.lease, self._release_error)
            self._released.set()

        threading.Thread(target=target, daemon=True).start()
        if not self._acquired.wait(timeout=10):
            raise AssertionError("holder did not acquire")
        if self.error is not None:
            raise self.error

    def release(self, error=None):
        """Release from the holding thread, as an operation that raised error."""
        self._release_error = error
        self._release.set()
        if not self._released.wait(timeout=10):
            raise AssertionError("holder did not release")


# --------------------------------------------------------------------------- #
# The pool on its own
# --------------------------------------------------------------------------- #

class TestMemberConnectionPool(unittest.TestCase):

    def test_default_bulk_capacity_wait_drains_past_old_transfer_wait(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=0.1, bulk_wait=0.1)
        holders = [_Holder(pool) for _ in range(3)]
        waiter = _InThread(lambda: pool.acquire_sftp(1.0))
        try:
            self.assertIsNone(pool.bulk_capacity_wait_timeout)
            self.assertFalse(waiter.done.wait(0.3), "default bulk wait expired")
            self.assertEqual(3, pool.snapshot()["bulk_leased"])
            holders[0].release()
            self.assertTrue(waiter.join(3), "queued lease did not drain")
            self.assertIsNone(waiter.error)
            pool.release(waiter.result)
        finally:
            pool.close()
            for holder in holders:
                holder.release()
            waiter.join(3)
        self.assertEqual(0, pool.snapshot()["bulk_leased"])

    def test_discarded_lease_wakes_untimed_capacity_waiter(self):
        pool = _pool(_FakeServer())
        holders = [_Holder(pool) for _ in range(3)]
        denied = threading.Event()
        entered = threading.Event()
        original_can_open = pool._can_open_locked

        def observe(interactive):
            allowed = original_can_open(interactive)
            if not interactive and not allowed:
                denied.set()
            return allowed

        def wait_for_channel():
            with pool.sftp(1.0):
                entered.set()

        waiter = None
        try:
            with patch.object(pool, "_can_open_locked", side_effect=observe):
                waiter = _InThread(wait_for_channel)
                self.assertTrue(denied.wait(3), "waiter missed the real bulk cap")
                self.assertFalse(entered.is_set())
                # A non-timeout channel error discards this exact lease.
                # Its release must notify a waiter that has no deadline.
                holders[0].release(ValueError("discard this SFTP reply"))
                self.assertTrue(holders[0].lease.client.closed,
                                "error release returned the channel as healthy")
                self.assertTrue(entered.wait(3), "discard did not wake waiter")
                self.assertTrue(waiter.join(3))
                self.assertIsNone(waiter.error)
                self.assertTrue(pool.available())
        finally:
            pool.close()
            for holder in holders:
                holder.release()
            if waiter is not None:
                waiter.join(3)
        self.assertEqual(0, pool.snapshot()["bulk_leased"])

    def test_bulk_capacity_timeout_is_distinct_and_close_cancels_default_wait(self):
        server = _FakeServer()
        pool = _pool(server, bulk_capacity_wait_timeout=0.1)
        holders = [_Holder(pool) for _ in range(3)]
        try:
            waiter = _InThread(lambda: pool.acquire_sftp(1.0))
            self.assertTrue(waiter.join(3))
            self.assertIsInstance(waiter.error, BulkCapacityTimeout)
            self.assertTrue(pool.available())
        finally:
            pool.close()
            for holder in holders:
                holder.release()
        self.assertEqual(0, pool.snapshot()["bulk_leased"])

        pool = _pool(_FakeServer())
        holders = [_Holder(pool) for _ in range(3)]
        waiter = _InThread(lambda: pool.acquire_sftp(1.0))
        try:
            self.assertFalse(waiter.done.wait(0.1))
            pool.close()
            self.assertTrue(waiter.join(3), "close left a waiter blocked")
            self.assertIsInstance(waiter.error, MemberUnavailable)
            self.assertNotIsInstance(waiter.error, BulkCapacityTimeout)
        finally:
            pool.close()
            for holder in holders:
                holder.release()

    def test_callback_cancel_probe_interrupts_untimed_capacity_wait(self):
        pool = _pool(_FakeServer())
        holders = [_Holder(pool) for _ in range(3)]
        cancelled = threading.Event()
        denied = threading.Event()
        original_can_open = pool._can_open_locked

        def observe(interactive):
            allowed = original_can_open(interactive)
            if not interactive and not allowed:
                denied.set()
            return allowed

        def wait():
            with capacity_wait_cancellation(
                lambda: "request" if cancelled.is_set() else None
            ):
                return pool.acquire_sftp(1.0)

        waiter = None
        try:
            with patch.object(pool, "_can_open_locked", side_effect=observe):
                waiter = _InThread(wait)
                self.assertTrue(denied.wait(3))
                self.assertFalse(waiter.done.is_set())
                cancelled.set()
                self.assertTrue(waiter.join(3))
                self.assertIsInstance(waiter.error, BulkCapacityCancelled)
                self.assertEqual(3, pool.snapshot()["bulk_leased"])
        finally:
            pool.close()
            for holder in holders:
                holder.release()
            if waiter is not None:
                waiter.join(3)

    def test_bulk_context_nests_and_does_not_reclassify_a_held_lease(self):
        server = _FakeServer()
        pool = _pool(server)
        try:
            with interactive_request():
                self.assertTrue(is_interactive_request())
                with pool.sftp(1.0) as held:
                    with bulk_request():
                        self.assertFalse(is_interactive_request())
                        with pool.sftp(1.0) as nested:
                            self.assertIs(held, nested)
                            self.assertEqual(0, pool.snapshot()["bulk_leased"])
                        with interactive_request():
                            self.assertTrue(is_interactive_request())
                    self.assertTrue(is_interactive_request())
            self.assertFalse(is_interactive_request())
        finally:
            pool.close()

    def test_many_threads_share_one_connect_and_at_most_pool_size_channels(self):
        server = _FakeServer()
        server.delay = 0.002
        pool = _pool(server)

        def work(_index):
            for _ in range(25):
                with pool.sftp(1.0) as sftp:
                    sftp.stat("/data/x")

        self.assertEqual(_run_threads(16, work), [])
        self.assertEqual(server.connect_calls, 1)
        self.assertEqual(len(server.transports), 1)
        self.assertLessEqual(server.transport.max_open_seen, 4)
        self.assertEqual(server.concurrent_use, [])
        self.assertEqual(len(server.requests), 16 * 25)
        pool.close()

    def test_sftp_channel_opened_with_timeout_and_subsystem(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=3.0)
        with pool.sftp(7.0) as sftp:
            self.assertEqual(sftp.chan.subsystem, "sftp")
            self.assertEqual(sftp.chan.gettimeout(), 7.0)
        # Back to the metadata timeout once the lease is returned.
        self.assertEqual(sftp.chan.gettimeout(), 3.0)
        pool.close()

    def test_saturated_background_pool_still_serves_an_interactive_request(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=0.3,
                     bulk_capacity_wait_timeout=0.3)
        held = [_Holder(pool) for _ in range(3)]  # the bulk limit
        try:
            started = time.monotonic()
            bulk = _InThread(lambda: pool.acquire_sftp(1.0))
            self.assertTrue(bulk.join())
            self.assertIsInstance(bulk.error, BulkCapacityTimeout)
            self.assertLess(time.monotonic() - started, 2.0)
            interactive = _InThread(lambda: pool.acquire_sftp(1.0), interactive=True)
            self.assertTrue(interactive.join())
            self.assertIsNone(interactive.error)
            pool.release(interactive.result)
            self.assertEqual(server.transport.max_open_seen, 4)
        finally:
            for holder in held:
                holder.release()
        self.assertTrue(pool.available())
        pool.close()

    def test_lease_wait_times_out_without_marking_the_member_down(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=0.2, sftp_channels=1,
                     bulk_capacity_wait_timeout=0.2)
        holder = _Holder(pool)
        waiter = _InThread(lambda: pool.acquire_sftp(1.0))
        self.assertTrue(waiter.join())
        self.assertIsInstance(waiter.error, BulkCapacityTimeout)
        self.assertTrue(pool.available())
        holder.release()
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertEqual(server.connect_calls, 1)
        pool.close()

    def test_single_channel_hands_off_to_waiting_readers_then_bulk(self):
        server = _FakeServer()
        pool = _pool(server, sftp_channels=1, connect_timeout=5)
        self.addCleanup(pool.close)
        order = []

        def use_channel(kind):
            with pool.sftp(1.0):
                order.append(kind)

        burst = ssh_pool._SFTP_INTERACTIVE_BURST
        with pool.sftp(1.0):
            bulk = _InThread(lambda: use_channel("bulk"))
            readers = [_InThread(lambda: use_channel("reader"), interactive=True)
                       for _ in range(burst + 1)]
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                with pool._cond:
                    if len(pool._bulk_sftp_waiters) == 1 and pool._interactive_sftp_waiters == burst + 1:
                        break
                time.sleep(0.01)
            else:
                self.fail("channel waiters did not queue")

        for waiter in [bulk, *readers]:
            self.assertTrue(waiter.join())
            self.assertIsNone(waiter.error)
        self.assertEqual(order, ["reader"] * burst + ["bulk", "reader"])
        self.assertEqual(server.transport.max_open_seen, 1)

    def test_interactive_wait_probe_ends_a_wait_for_the_only_channel(self):
        server = _FakeServer()
        pool = _pool(server, sftp_channels=1, connect_timeout=5)
        # The member's one channel, held by a bulk transfer.
        holder = _Holder(pool)
        polls = []

        def probe(_token, _waited):
            polls.append(time.monotonic())
            return "yielded" if len(polls) >= 3 else None

        def confirm():
            with interactive_wait_cancellation(probe):
                return pool.acquire_sftp(1.0)

        started = time.monotonic()
        waiter = _InThread(confirm, interactive=True)
        try:
            self.assertTrue(waiter.join(3), "the wait outlived its probe")
            self.assertIsInstance(waiter.error, BulkCapacityCancelled)
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertEqual(3, len(polls))
        finally:
            holder.release()

        # A free channel is taken without asking the probe at all.
        def take_free():
            with interactive_wait_cancellation(lambda _token, _waited: "never asked"):
                lease = pool.acquire_sftp(1.0)
            pool.release(lease)
            return True

        taker = _InThread(take_free, interactive=True)
        self.assertTrue(taker.join(3))
        self.assertIsNone(taker.error)
        self.assertTrue(taker.result)
        self.assertEqual(1, server.transport.max_open_seen)
        pool.close()

    def test_interactive_wait_probe_is_asked_once_more_at_the_deadline(self):
        class ShortWaits(threading.Condition):
            """Each wait returns after half its timeout, as if woken early:
            the time inside cond.wait then falls short of the deadline."""

            def wait(self, timeout=None):
                super().wait(None if timeout is None else timeout / 2)
                return False

        server = _FakeServer()
        pool = _pool(server, sftp_channels=1, connect_timeout=0.05)
        pool._cond = ShortWaits()
        holder = _Holder(pool)
        calls = []

        def probe(token, waited, granted=False):
            calls.append((token, waited, granted))
            # The budget is the deadline itself.
            return "budget spent" if waited >= 0.05 else None

        def confirm():
            with interactive_wait_cancellation(probe):
                return pool.acquire_sftp(1.0)

        waiter = _InThread(confirm, interactive=True)
        try:
            self.assertTrue(waiter.join(3))
            # A spent budget ends as a cancellation, not a member failure,
            # although less than the deadline was spent inside cond.wait.
            self.assertIsInstance(waiter.error, BulkCapacityCancelled)
            self.assertEqual(0.0, calls[0][1])
            self.assertTrue(all(call[0] is calls[0][0] for call in calls))
            self.assertGreaterEqual(calls[-1][1], 0.05)
            self.assertFalse(any(call[2] for call in calls))
        finally:
            holder.release()
            pool.close()

    def test_granted_interactive_wait_reports_its_last_interval(self):
        server = _FakeServer()
        pool = _pool(server, sftp_channels=1, connect_timeout=5)
        holder = _Holder(pool)
        calls = []
        polled = threading.Event()

        def probe(token, waited, granted=False):
            calls.append((token, waited, granted))
            if waited > 0:
                polled.set()
            return None

        def confirm():
            with interactive_wait_cancellation(probe):
                lease = pool.acquire_sftp(1.0)
            pool.release(lease)

        waiter = _InThread(confirm, interactive=True)
        try:
            self.assertTrue(polled.wait(3))
            time.sleep(0.05)
            holder.release()
            self.assertTrue(waiter.join(3))
            self.assertIsNone(waiter.error)
        finally:
            holder.release()
            pool.close()
        token = calls[0][0]
        self.assertTrue(all(call[0] is token for call in calls))
        polls = [waited for _token, waited, granted in calls if not granted]
        grants = [waited for _token, waited, granted in calls if granted]
        # The grant's report covers the wait after the last poll too.
        self.assertEqual(1, len(grants))
        self.assertGreaterEqual(grants[0], max(polls))
        self.assertIs(calls[-1][2], True)

    def test_a_raising_grant_report_does_not_strand_the_channel(self):
        server = _FakeServer()
        pool = _pool(server, sftp_channels=1, connect_timeout=5)
        holder = _Holder(pool)
        polled = threading.Event()

        def probe(_token, waited, granted=False):
            if granted:
                raise RuntimeError("probe bug")
            if waited > 0:
                polled.set()
            return None

        def confirm():
            with interactive_wait_cancellation(probe):
                lease = pool.acquire_sftp(1.0)
            held = pool.snapshot()
            pool.release(lease)
            return held

        waiter = _InThread(confirm, interactive=True)
        try:
            self.assertTrue(polled.wait(3))
            holder.release()
            self.assertTrue(waiter.join(3))
            # The caller got its lease despite the report raising.
            self.assertIsNone(waiter.error)
        finally:
            holder.release()
        # And released, the only channel serves the next caller.
        other = _InThread(lambda: pool.release(pool.acquire_sftp(1.0)) or True, interactive=True)
        self.assertTrue(other.join(3))
        self.assertIsNone(other.error)
        self.assertEqual(1, pool.snapshot()["idle"])
        self.assertEqual(1, server.transport.max_open_seen)
        pool.close()

    def test_lease_is_reentrant_within_a_thread(self):
        server = _FakeServer()
        pool = _pool(server, sftp_channels=1)
        with pool.sftp(5.0) as outer:
            with pool.sftp(1.0) as inner:
                self.assertIs(inner, outer)
                self.assertEqual(inner.chan.gettimeout(), 1.0)
            self.assertEqual(outer.chan.gettimeout(), 5.0)
        self.assertEqual(pool.snapshot()["idle"], 1)
        pool.close()

    def test_refused_channel_shrinks_the_pool_and_leaves_the_member_available(self):
        server = _FakeServer(max_sessions=2)
        pool = _pool(server)
        def work(_index):
            with pool.sftp(1.0) as sftp:
                sftp.stat("/data/x")
                time.sleep(0.05)

        self.assertEqual(_run_threads(4, work), [])
        self.assertGreaterEqual(server.transport.refusals, 1)
        self.assertLessEqual(server.transport.max_open_seen, 2)
        snapshot = pool.snapshot()
        self.assertEqual(snapshot["sftp_cap"], 1)
        self.assertEqual(snapshot["exec_cap"], 1)
        self.assertTrue(pool.available())
        self.assertEqual(server.connect_calls, 1)
        self.assertEqual(server.concurrent_use, [])
        pool.close()

    def test_a_server_that_refuses_every_channel_fails_the_request_only(self):
        server = _FakeServer(max_sessions=0)
        pool = _pool(server)
        with self.assertRaises(ConnectionError):
            with pool.sftp(1.0):
                pass
        self.assertTrue(pool.available())
        pool.close()

    def test_transport_death_mid_operation_reconnects_once_with_a_new_generation(self):
        server = _FakeServer()
        pool = _pool(server)
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        first_generation = pool.snapshot()["generation"]
        first_transport = server.transport

        def die(_sftp, _path):
            server.hooks.pop("stat")
            first_transport.close()
            raise ssh_module.paramiko.SSHException("Server connection dropped: ")

        server.hooks["stat"] = die
        with self.assertRaises(ssh_module.paramiko.SSHException):
            with pool.sftp(1.0) as sftp:
                sftp.stat("/data/x")
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertEqual(server.connect_calls, 2)
        self.assertGreater(pool.snapshot()["generation"], first_generation)
        self.assertTrue(server.ssh_clients[0].closed)
        self.assertTrue(pool.available())
        pool.close()

    def test_stale_generation_channels_are_discarded_on_return(self):
        server = _FakeServer()
        pool = _pool(server)
        old = _Holder(pool)
        other = pool.acquire_sftp(1.0)
        # Another operation finds the transport gone.
        server.transport.close()
        pool.release(other, EOFError("gone"))
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        old.release()
        self.assertTrue(old.lease.client.closed)
        snapshot = pool.snapshot()
        self.assertEqual(snapshot["idle"], 1)
        self.assertEqual(snapshot["sftp_open"], 1)
        pool.close()

    def test_timeout_with_a_live_transport_drops_only_the_channel(self):
        server = _FakeServer()
        pool = _pool(server)
        lease = pool.acquire_sftp(1.0)
        pool.release(lease, socket.timeout("timed out"))
        self.assertTrue(lease.client.closed)
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertEqual(server.connect_calls, 1)
        pool.close()

    def test_timeout_with_a_dead_transport_closes_it(self):
        server = _FakeServer()
        pool = _pool(server)
        lease = pool.acquire_sftp(1.0)

        def no_reply(_timeout):
            raise ssh_module.paramiko.SSHException("Timeout opening channel.")

        server.transport.open_hook = no_reply
        pool.release(lease, socket.timeout("timed out"))
        self.assertTrue(server.ssh_clients[0].closed)
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertEqual(server.connect_calls, 2)
        pool.close()

    def test_check_keeps_a_live_transport_and_drops_a_dead_one(self):
        server = _FakeServer()
        pool = _pool(server)
        with pool.sftp(1.0):
            pass
        pool.check(RuntimeError("outside failure"))
        self.assertFalse(server.ssh_clients[0].closed)

        def no_reply(_timeout):
            raise ssh_module.paramiko.SSHException("Timeout opening channel.")

        server.transport.open_hook = no_reply
        pool.check(RuntimeError("outside failure"))
        self.assertTrue(server.ssh_clients[0].closed)
        self.assertTrue(pool.available())
        pool.close()

    def test_requests_that_stall_on_a_live_transport_mark_the_member_down(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=2)

        def hang(_sftp, _path):
            raise socket.timeout("timed out")

        server.hooks["stat"] = hang
        for attempt in range(2):
            self.assertTrue(pool.available())
            with self.assertRaises(socket.timeout):
                with pool.sftp(1.0) as sftp:
                    sftp.stat("/data/x")
        self.assertFalse(pool.available())
        with self.assertRaises(MemberUnavailable):
            pool.acquire_sftp(1.0)

    def test_a_successful_request_resets_the_stall_count(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=2)
        for _ in range(3):
            lease = pool.acquire_sftp(1.0)
            pool.release(lease, socket.timeout("timed out"))
            with pool.sftp(1.0) as sftp:
                sftp.stat("/data/x")
        self.assertTrue(pool.available())
        self.assertEqual(pool.snapshot()["stalls"], 0)
        pool.close()

    def test_mark_down_wins_over_a_connect_in_flight(self):
        server = _FakeServer()
        gate = threading.Event()
        server.connect_gate = gate
        pool = _pool(server, connect_timeout=10.0)
        connecting = _InThread(lambda: pool.acquire_sftp(1.0))
        while server.connect_calls == 0:
            time.sleep(0.01)
        pool.mark_down()
        gate.set()
        self.assertTrue(connecting.join())
        self.assertIsInstance(connecting.error, MemberUnavailable)
        self.assertTrue(server.ssh_clients[0].closed)
        self.assertFalse(pool.available())

    def test_close_is_terminal(self):
        server = _FakeServer()
        pool = _pool(server, retry_interval=0.0)
        with pool.sftp(1.0):
            pass
        pool.close()
        pool.clear_down()
        self.assertFalse(pool.available())
        with self.assertRaises(MemberUnavailable):
            pool.acquire_sftp(1.0)
        self.assertEqual(server.connect_calls, 1)

    def test_pool_caps_are_relearned_on_a_new_transport(self):
        server = _FakeServer(max_sessions=2)
        pool = _pool(server)
        holders = [_Holder(pool) for _ in range(2)]
        third = _InThread(lambda: pool.acquire_sftp(1.0))
        time.sleep(0.05)
        # Shrunk to one channel: the third waits for both to come back.
        holders[0].release()
        holders[1].release()
        self.assertTrue(third.join())
        self.assertIsNone(third.error)
        self.assertEqual(pool.snapshot()["sftp_cap"], 1)
        pool.release(third.result)
        server.max_sessions = 10
        server.transport.close()
        with pool.sftp(1.0):
            pass
        self.assertEqual(pool.snapshot()["sftp_cap"], 4)
        pool.close()

    def test_nested_connection_error_is_acted_on_even_if_the_outer_call_swallows_it(self):
        server = _FakeServer()
        pool = _pool(server)
        with pool.sftp(1.0):
            dead = server.transport
            try:
                with pool.sftp(1.0):
                    dead.close()
                    raise ssh_module.paramiko.SSHException("Server connection dropped: ")
            except ssh_module.paramiko.SSHException:
                pass  # the outer caller carries on
        self.assertTrue(server.ssh_clients[0].closed)
        with pool.sftp(1.0):
            pass
        self.assertEqual(server.connect_calls, 2)
        pool.close()

    def test_background_requests_wait_longer_for_a_channel(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=0.1, bulk_wait=1.0, sftp_channels=1)
        holder = _Holder(pool)
        waiter = _InThread(lambda: pool.acquire_sftp(1.0))
        time.sleep(0.3)  # past connect_timeout
        self.assertFalse(waiter.done.is_set())
        holder.release()
        self.assertTrue(waiter.join())
        self.assertIsNone(waiter.error)
        pool.release(waiter.result)
        pool.close()

    def test_pool_errors_count_as_connection_errors_but_spare_the_channel(self):
        self.assertTrue(is_connection_error(MemberUnavailable("busy")))
        server = _FakeServer()
        pool = _pool(server)
        lease = pool.acquire_sftp(1.0)
        pool.release(lease, MemberUnavailable("nested exec refused"))
        self.assertFalse(lease.client.closed)
        pool.close()

    def test_errno_errors_are_not_read_as_connection_loss_by_their_message(self):
        local = FileNotFoundError(errno.ENOENT, "No such file", "/cache/videofiles/x")
        self.assertFalse(is_connection_error(local))
        self.assertTrue(is_connection_error(OSError("Socket is closed")))
        self.assertTrue(is_connection_error(ConnectionResetError(errno.ECONNRESET, "reset")))

    def test_run_command_bounds_total_time_and_output(self):
        server = _FakeServer()
        server.exec_handler = lambda _cmd: (0, b"x" * (ssh_pool.MAX_COMMAND_OUTPUT + 1))
        pool = _pool(server)
        with self.assertRaises(RuntimeError):
            pool.run_command("yes", 5.0)
        self.assertEqual(server.transport.open_channels, [])

        server.exec_handler = lambda _cmd: (0, b"")
        original_recv = _FakeChannel.recv

        def slow_recv(chan, size):
            time.sleep(0.3)
            return original_recv(chan, size) or b"."

        with patch.object(_FakeChannel, "recv", slow_recv):
            started = time.monotonic()
            with self.assertRaises(socket.timeout):
                pool.run_command("trickle", 0.5)
            self.assertLess(time.monotonic() - started, 2.0)
        pool.close()

    def test_exec_and_non_timeout_errors_do_not_count_as_stalls(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=2)
        original_recv = _FakeChannel.recv

        def slow_recv(chan, size):
            time.sleep(0.3)
            return original_recv(chan, size) or b"."

        with patch.object(_FakeChannel, "recv", slow_recv):
            for _ in range(2):
                with self.assertRaises(socket.timeout):
                    pool.run_command("xxh128sum big", 0.2)
        for _ in range(2):
            lease = pool.acquire_sftp(1.0)
            pool.release(lease, ssh_module.paramiko.SSHException("Channel closed."))
        self.assertTrue(pool.available())
        self.assertEqual(pool.snapshot()["stalls"], 0)
        pool.close()

    def test_a_burst_of_concurrent_timeouts_counts_as_one_stall(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=2)
        holders = [_Holder(pool) for _ in range(3)]
        for holder in holders:
            holder.release(socket.timeout("timed out"))
        self.assertEqual(pool.snapshot()["stalls"], 1)
        self.assertTrue(pool.available())
        pool.close()

    def test_a_stall_on_a_replaced_transport_is_not_counted(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=1)
        lease = pool.acquire_sftp(1.0)

        def replaced_meanwhile(_timeout):
            server.transport.open_hook = None
            with pool._cond:
                pool._generation += 1  # another thread installed a new transport

        server.transport.open_hook = replaced_meanwhile
        pool.release(lease, socket.timeout("timed out"))
        self.assertEqual(pool.snapshot()["stalls"], 0)
        self.assertTrue(pool.available())

    def test_stalls_reset_with_a_new_transport(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=2)
        lease = pool.acquire_sftp(1.0)
        pool.release(lease, socket.timeout("timed out"))
        self.assertEqual(pool.snapshot()["stalls"], 1)
        server.transport.close()
        with pool.sftp(1.0):
            pass
        self.assertEqual(pool.snapshot()["stalls"], 0)
        pool.close()

    def test_one_channel_left_says_once_that_the_interactive_reserve_is_gone(self):
        server = _FakeServer(max_sessions=2)
        pool = _pool(server)

        def work(_index):
            with pool.sftp(1.0) as sftp:
                sftp.stat("/data/x")
                time.sleep(0.05)

        with self.assertLogs(ssh_pool.__name__, level="WARNING") as logs:
            self.assertEqual(_run_threads(4, work), [])
            self.assertEqual(pool.snapshot()["sftp_cap"], 1)
        lost = [r for r in logs.records if "interactive" in r.getMessage()]
        self.assertEqual(len(lost), 1, [r.getMessage() for r in logs.records])
        pool.close()

    def test_a_pool_that_keeps_its_reserve_does_not_warn(self):
        server = _FakeServer(max_sessions=3)
        pool = _pool(server)
        with self.assertLogs(ssh_pool.__name__, level="WARNING") as logs:
            holders = [_Holder(pool) for _ in range(3)]
            # A fourth channel is refused by the server: the cap shrinks to 2,
            # one of them still kept for interactive requests.
            fourth = _InThread(lambda: pool.acquire_sftp(1.0), interactive=True)
            deadline = time.monotonic() + 10
            while pool.snapshot()["sftp_cap"] != 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            for holder in holders:
                holder.release()
            self.assertTrue(fourth.join())
        self.assertEqual(pool.snapshot()["sftp_cap"], 2)
        # The refusal is logged; the lost reserve is not.
        self.assertEqual(len(logs.records), 1)
        self.assertNotIn("interactive", logs.records[0].getMessage())
        pool.release(fourth.result)
        pool.close()

    def test_configuring_one_channel_says_so_when_the_pool_is_built(self):
        with self.assertLogs(ssh_pool.__name__, level="WARNING") as logs:
            pool = _pool(_FakeServer(), sftp_channels=1)
        self.assertEqual(len(logs.records), 1)
        self.assertIn("interactive", logs.records[0].getMessage())
        pool.close()

    def test_a_request_sent_after_the_last_counted_stall_counts_though_its_lease_is_older(self):
        server = _FakeServer()
        pool = _pool(server, stall_limit=5)
        # A long operation takes its lease first and keeps it.
        long_op = _Holder(pool)
        long_op.lease.client.get_channel().settimeout(0.2)
        # A request on another lease times out and is counted.
        quick = _Holder(pool)
        quick.release(socket.timeout("timed out"))
        self.assertEqual(pool.snapshot()["stalls"], 1)
        # Later the long operation's own request, sent after that, times out
        # too: a second stall, not part of the first burst.
        time.sleep(0.5)
        long_op.release(socket.timeout("timed out"))
        self.assertEqual(pool.snapshot()["stalls"], 2)
        pool.close()

    def test_nested_call_on_a_lost_transport_fails_plainly(self):
        server = _FakeServer()
        pool = _pool(server)
        with self.assertRaises(MemberUnavailable):
            with pool.sftp(1.0):
                server.transport.close()
                other = _InThread(lambda: pool.acquire_sftp(1.0))  # reconnects
                self.assertTrue(other.join())
                pool.release(other.result)
                with pool.sftp(1.0):
                    pass
        self.assertEqual(server.connect_calls, 2)
        pool.close()

    def test_subsystem_failure_that_finds_the_transport_dead_reconnects(self):
        server = _FakeServer()
        pool = _pool(server)
        with pool.sftp(1.0):
            pass
        held = _Holder(pool)  # takes the idle channel

        def die(chan):
            chan.transport.close()
            raise socket.timeout("no reply")

        server.transport.subsystem_hook = die
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertEqual(server.connect_calls, 2)
        held.release()
        pool.close()

    def test_path_errors_keep_the_channel(self):
        server = _FakeServer()
        pool = _pool(server)
        for exc in (FileNotFoundError("x"), PermissionError("x"), OSError(5, "I/O")):
            lease = pool.acquire_sftp(1.0)
            pool.release(lease, exc)
            self.assertFalse(lease.client.closed)
        self.assertEqual(len(server.clients), 1)
        self.assertEqual(server.connect_calls, 1)
        pool.close()

    def test_connect_failure_marks_down_once_and_fails_fast(self):
        server = _FakeServer()
        server.connect_error = socket.timeout("connect timed out")
        gate = threading.Event()
        server.connect_gate = gate
        pool = _pool(server, connect_timeout=5.0)
        availability = []
        pool._on_availability = availability.append

        first = _InThread(lambda: pool.acquire_sftp(1.0))
        while server.connect_calls == 0:
            time.sleep(0.01)
        waiters = [_InThread(lambda: pool.acquire_sftp(1.0)) for _ in range(4)]
        time.sleep(0.05)
        gate.set()
        for thread in [first, *waiters]:
            self.assertTrue(thread.join())
        self.assertIsInstance(first.error, socket.timeout)
        for waiter in waiters:
            self.assertIsInstance(waiter.error, ConnectionError)
        self.assertEqual(server.connect_calls, 1)
        self.assertEqual(availability, [False])
        self.assertFalse(pool.available())

        # Inside the retry window: no new connect.
        with self.assertRaises(ConnectionError):
            pool.acquire_sftp(1.0)
        self.assertEqual(server.connect_calls, 1)
        pool.close()

    def test_reconnect_probe_after_the_retry_window(self):
        server = _FakeServer()
        server.connect_error = socket.timeout("connect timed out")
        pool = _pool(server, retry_interval=0.1)
        with self.assertRaises(socket.timeout):
            pool.acquire_sftp(1.0)
        self.assertFalse(pool.available())
        time.sleep(0.15)
        self.assertTrue(pool.available())
        server.connect_error = None
        with pool.sftp(1.0) as sftp:
            sftp.stat("/data/x")
        self.assertTrue(pool.available())
        self.assertEqual(server.connect_calls, 2)
        pool.close()

    def test_reconnect_probe_in_progress_fails_other_callers_fast(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=30.0)
        pool.mark_down()
        pool.clear_down()
        pool.mark_down()
        pool._next_retry_at = 0.0  # the retry window has passed
        gate = threading.Event()
        server.connect_gate = gate
        prober = _InThread(lambda: pool.acquire_sftp(1.0))
        try:
            while server.connect_calls == 0:
                time.sleep(0.01)
            self.assertFalse(pool.available())
            started = time.monotonic()
            with self.assertRaises(ConnectionError):
                pool.acquire_sftp(1.0)
            self.assertLess(time.monotonic() - started, 1.0)
        finally:
            gate.set()
            self.assertTrue(prober.join())
        self.assertIsNone(prober.error)
        pool.release(prober.result)
        self.assertEqual(server.connect_calls, 1)
        pool.close()

    def test_callers_wait_for_the_connect_of_an_available_member(self):
        # A member believed up connects once; a second caller waits for that
        # connect instead of failing or opening its own (#117).
        server = _FakeServer()
        gate = threading.Event()
        server.connect_gate = gate
        pool = _pool(server, connect_timeout=5.0)
        first = _InThread(lambda: pool.acquire_sftp(1.0))
        while server.connect_calls == 0:
            time.sleep(0.01)
        self.assertTrue(pool.available())
        second = _InThread(lambda: pool.acquire_sftp(1.0))
        time.sleep(0.05)
        self.assertFalse(second.done.is_set())
        gate.set()
        self.assertTrue(first.join())
        self.assertTrue(second.join())
        self.assertIsNone(first.error)
        self.assertIsNone(second.error)
        self.assertEqual(server.connect_calls, 1)
        pool.release(first.result)
        pool.release(second.result)
        pool.close()

    def test_close_wakes_lease_waiters_and_connect_waiters(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=30.0, sftp_channels=1)
        holder = _Holder(pool)
        waiter = _InThread(lambda: pool.acquire_sftp(1.0))
        time.sleep(0.05)
        started = time.monotonic()
        pool.close()
        self.assertTrue(waiter.join(timeout=5))
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertIsInstance(waiter.error, ConnectionError)
        self.assertTrue(holder.lease.client.chan.closed)
        holder.release()
        self.assertFalse(pool.available())

        # A connect that close() raced is discarded.
        server2 = _FakeServer()
        gate = threading.Event()
        server2.connect_gate = gate
        pool2 = _pool(server2, connect_timeout=30.0)
        connecting = _InThread(lambda: pool2.acquire_sftp(1.0))
        while server2.connect_calls == 0:
            time.sleep(0.01)
        connect_waiter = _InThread(lambda: pool2.acquire_sftp(1.0))
        time.sleep(0.05)
        pool2.close()
        self.assertTrue(connect_waiter.join(timeout=5))
        self.assertIsInstance(connect_waiter.error, ConnectionError)
        gate.set()
        self.assertTrue(connecting.join())
        self.assertIsInstance(connecting.error, ConnectionError)
        self.assertTrue(server2.ssh_clients[0].closed)

    def test_exec_channels_are_bounded_and_always_closed(self):
        server = _FakeServer()
        release = threading.Event()
        in_flight = []

        def slow(cmd):
            in_flight.append(cmd)
            release.wait(timeout=5)
            return 0, b"ok\n"

        server.exec_handler = slow
        pool = _pool(server, connect_timeout=5.0)
        runners = [_InThread(lambda i=i: pool.run_command(f"cmd{i}", 5.0)) for i in range(3)]
        deadline = time.monotonic() + 5
        while len(in_flight) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        time.sleep(0.05)
        self.assertEqual(len(in_flight), 2)
        release.set()
        for runner in runners:
            self.assertTrue(runner.join())
            self.assertIsNone(runner.error)
            self.assertEqual(runner.result, (0, b"ok\n"))
        self.assertEqual(server.transport.open_channels, [])
        self.assertEqual(pool.snapshot()["exec_open"], 0)
        pool.close()

    def test_refused_exec_channel_raises_connection_error_and_member_stays_up(self):
        server = _FakeServer(max_sessions=1)
        pool = _pool(server)
        with pool.sftp(1.0):
            active_sftp, = server.transport.open_channels
            with self.assertRaisesRegex(MemberUnavailable, "server refused an exec channel"):
                pool.run_command("true", 1.0)
            self.assertFalse(active_sftp.closed)
            self.assertEqual(server.transport.refusals, 1)
        self.assertTrue(pool.available())
        self.assertEqual(pool.snapshot()["exec_open"], 0)
        pool.close()

    def test_exec_channel_retry_preserves_a_second_refusal(self):
        server = _FakeServer(max_sessions=1)
        pool = _pool(server)
        self.addCleanup(pool.close)
        with pool.sftp(1.0):
            pass
        transport = server.transport
        transport.max_sessions = 0

        with self.assertRaisesRegex(MemberUnavailable, "server refused an exec channel"):
            pool.run_command("true", 1.0)

        self.assertEqual(transport.refusals, 2)
        self.assertTrue(pool.available())
        self.assertEqual(server.connect_calls, 1)
        self.assertEqual(pool.snapshot()["sftp_open"], 0)
        self.assertEqual(pool.snapshot()["exec_open"], 0)

    def test_exec_channel_does_not_retry_after_the_deadline_during_idle_close(self):
        server = _FakeServer(max_sessions=1)
        pool = _pool(server)
        self.addCleanup(pool.close)
        with pool.sftp(1.0) as idle:
            pass
        clock = [10.0]
        close = idle.close

        def close_at_deadline():
            close()
            clock[0] += 1

        with patch.object(idle, "close", side_effect=close_at_deadline), \
                patch.object(ssh_pool.time, "monotonic", side_effect=lambda: clock[0]):
            with self.assertRaisesRegex(MemberUnavailable, "server refused an exec channel"):
                pool.run_command("true", 1.0)

        self.assertEqual(server.transport.refusals, 1)
        self.assertEqual(server.transport.sessions_opened, 1)
        self.assertEqual(server.transport.open_channels, [])
        self.assertEqual(pool.snapshot()["exec_open"], 0)

    def test_stalled_subsystem_start_probes_and_keeps_the_transport(self):
        server = _FakeServer()
        pool = _pool(server, connect_timeout=0.2)
        with pool.sftp(1.0):
            pass

        def hang(chan):
            # paramiko's wait for a reply ends when the channel is closed.
            while not chan.closed:
                time.sleep(0.01)
            raise ssh_module.paramiko.SSHException("Channel closed.")

        server.transport.subsystem_hook = hang
        held = _Holder(pool)  # the idle channel
        started = time.monotonic()
        # The channel opened, so the transport answered: the stalled
        # subsystem start fails this request, a probe keeps the transport.
        with self.assertRaises(socket.timeout):
            pool.acquire_sftp(1.0)
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertFalse(server.ssh_clients[0].closed)
        self.assertEqual(server.connect_calls, 1)
        self.assertEqual(server.transport.open_channels, [held.lease.client.chan])
        held.release()
        pool.close()

    def test_unanswered_channel_open_drops_the_transport_and_reconnects(self):
        server = _FakeServer()
        pool = _pool(server)
        held = _Holder(pool)

        def no_reply(_timeout):
            raise ssh_module.paramiko.SSHException("Timeout opening channel.")

        server.transport.open_hook = no_reply
        lease = pool.acquire_sftp(1.0)
        self.assertTrue(server.ssh_clients[0].closed)
        self.assertEqual(server.connect_calls, 2)
        pool.release(lease)
        held.release()
        pool.close()

    def test_one_members_stall_does_not_block_another(self):
        slow_server, fast_server = _FakeServer(), _FakeServer()
        gate = threading.Event()
        slow_server.connect_gate = gate
        slow_pool, fast_pool = _pool(slow_server, connect_timeout=10.0), _pool(fast_server)
        stalled = _InThread(lambda: slow_pool.acquire_sftp(1.0))
        try:
            while slow_server.connect_calls == 0:
                time.sleep(0.01)
            started = time.monotonic()
            with fast_pool.sftp(1.0) as sftp:
                sftp.stat("/data/x")
            self.assertLess(time.monotonic() - started, 1.0)
        finally:
            gate.set()
            stalled.join()
        slow_pool.release(stalled.result)
        slow_pool.close()
        fast_pool.close()

    def test_interactive_marker_follows_a_copied_context_into_an_executor(self):
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            with interactive_request():
                inside = executor.submit(
                    contextvars.copy_context().run, is_interactive_request).result()
            outside = executor.submit(is_interactive_request).result()
        finally:
            executor.shutdown()
        self.assertTrue(inside)
        self.assertFalse(outside)
        self.assertFalse(is_interactive_request())


# --------------------------------------------------------------------------- #
# The watchdog behind run_bounded
# --------------------------------------------------------------------------- #

class TestBoundedRequestWatchdog(unittest.TestCase):

    @staticmethod
    def _watchdog_threads():
        return [t for t in threading.enumerate() if t.name == "ssh-pool-watchdog"]

    def test_a_reply_that_never_comes_closes_the_channel_and_times_out(self):
        chan = _FakeChannel(_FakeTransport(_FakeServer()))
        started = time.monotonic()

        def wait_for_reply():
            while not chan.closed:
                time.sleep(0.01)
            raise EOFError("channel closed")

        with self.assertRaises(socket.timeout):
            ssh_pool.run_bounded(chan, 0.1, wait_for_reply)
        self.assertTrue(chan.closed)
        self.assertLess(time.monotonic() - started, 5)

    def test_a_reply_in_time_leaves_the_channel_open(self):
        chan = _FakeChannel(_FakeTransport(_FakeServer()))
        self.assertEqual(ssh_pool.run_bounded(chan, 5.0, lambda: "ok"), "ok")
        time.sleep(0.05)
        self.assertFalse(chan.closed)

    def test_many_requests_share_one_thread(self):
        chan = _FakeChannel(_FakeTransport(_FakeServer()))
        before = len(self._watchdog_threads())
        with patch.object(ssh_pool, "_watchdog", ssh_pool._Watchdog()):
            for _ in range(300):
                ssh_pool.run_bounded(chan, 5.0, lambda: None)
            self.assertEqual(len(self._watchdog_threads()), before + 1)
        self.assertFalse(chan.closed)

    def test_cancelled_deadlines_do_not_pile_up(self):
        watchdog = ssh_pool._Watchdog()
        for _ in range(1000):
            watchdog.cancel(watchdog.arm(3600.0, lambda: None))
        self.assertLess(len(watchdog._heap), 200)

    def test_a_close_that_blocks_does_not_delay_another_deadline(self):
        stuck, released = threading.Event(), threading.Event()
        fired_at = {}
        started = time.monotonic()
        watchdog = ssh_pool._Watchdog()

        def blocked_close():
            stuck.set()
            released.wait(10)

        def second():
            fired_at["second"] = time.monotonic() - started

        watchdog.arm(0.05, blocked_close)
        watchdog.arm(0.3, second)
        try:
            self.assertTrue(stuck.wait(5))
            deadline = time.monotonic() + 5
            while "second" not in fired_at and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertIn("second", fired_at)
            self.assertLess(fired_at["second"], 2.0)
        finally:
            released.set()

    class _SpyWatchdog:
        """Arms nothing; the test fires the deadline by hand, where it wants."""

        def __init__(self):
            self.fire = None

        def arm(self, timeout, fire):
            self.fire = fire
            return object()

        def cancel(self, entry):
            pass

    def test_a_deadline_due_after_the_call_returned_leaves_the_channel_alone(self):
        chan = _FakeChannel(_FakeTransport(_FakeServer()))
        spy = self._SpyWatchdog()
        with patch.object(ssh_pool, "_watchdog", spy), \
                patch.object(ssh_pool, "_current_watchdog", return_value=spy):
            self.assertEqual(ssh_pool.run_bounded(chan, 1.0, lambda: "ok"), "ok")
            spy.fire()  # the expiry thread getting there late
        self.assertFalse(chan.closed)

    def test_a_deadline_that_came_due_first_wins_even_if_the_call_returns(self):
        chan = _FakeChannel(_FakeTransport(_FakeServer()))
        spy = self._SpyWatchdog()

        def fire_then_return():
            spy.fire()
            return "ok"

        with patch.object(ssh_pool, "_current_watchdog", return_value=spy):
            with self.assertRaises(socket.timeout):
                ssh_pool.run_bounded(chan, 1.0, fire_then_return)
        self.assertTrue(chan.closed)

    def test_a_failed_thread_start_does_not_lose_the_deadline_or_the_watchdog(self):
        watchdog = ssh_pool._Watchdog()
        first, later = threading.Event(), threading.Event()
        real_thread = threading.Thread
        failures = []

        def flaky_thread(*args, **kwargs):
            thread = real_thread(*args, **kwargs)
            if kwargs.get("name") == "ssh-pool-expire" and not failures:
                failures.append(1)
                thread.start = lambda: (_ for _ in ()).throw(
                    RuntimeError("can't start new thread"))
            return thread

        with patch.object(ssh_pool.threading, "Thread", flaky_thread):
            watchdog.arm(0.05, first.set)
            self.assertTrue(first.wait(5), "the deadline was lost")
            watchdog.arm(0.05, later.set)
            self.assertTrue(later.wait(5), "the watchdog stopped working")

    def test_a_dead_watchdog_thread_is_replaced_on_the_next_arm(self):
        watchdog = ssh_pool._Watchdog()
        fired = threading.Event()
        # No live watchdog thread: only a finished one on record.
        watchdog._thread = threading.Thread(target=lambda: None)
        watchdog._thread.start()
        watchdog._thread.join()
        watchdog.arm(0.05, fired.set)
        self.assertTrue(fired.wait(5), "a dead watchdog thread was not replaced")

    def test_a_forked_child_gets_a_fresh_watchdog(self):
        before = ssh_pool._current_watchdog()
        try:
            self.assertIs(ssh_pool._current_watchdog(), before)
            with patch.object(ssh_pool.os, "getpid", return_value=before.pid + 1):
                after = ssh_pool._current_watchdog()
            self.assertIsNot(after, before)
            self.assertEqual(after.pid, before.pid + 1)
        finally:
            ssh_pool._watchdog = before  # the real process goes on with its own

    def test_a_cancelled_deadline_never_fires(self):
        fired = threading.Event()
        watchdog = ssh_pool._Watchdog()
        watchdog.cancel(watchdog.arm(0.05, fired.set))
        self.assertFalse(fired.wait(0.3))


# --------------------------------------------------------------------------- #
# SSHBackend on the pool
# --------------------------------------------------------------------------- #

class _BackendTestCase(unittest.TestCase):
    """SSHBackend with paramiko's SSHClient and SFTPClient replaced by fakes."""

    def setUp(self):
        self.server = _FakeServer()
        for target, replacement in (
            ("storage.backends.ssh.paramiko.SSHClient", self.server.new_ssh_client),
            ("storage.backends.ssh.paramiko.AutoAddPolicy", lambda: None),
            ("storage.backends.ssh_pool.paramiko.SFTPClient", self.server.sftp_factory),
        ):
            patcher = patch(target, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _new_backend(self, **kwargs):
        kwargs.setdefault("connect_timeout", 2.0)
        backend = SSHBackend(
            name="ssh0",
            host="example.local",
            remote_path="/data",
            username="test",
            key_filename="/tmp/id_test",
            **kwargs,
        )
        self.addCleanup(backend.close)
        return backend


class TestSharedSSHTransport(_BackendTestCase):
    def test_checksum_reclaims_idle_sftp_from_a_sibling_root(self):
        self.server.max_sessions = 1
        digest = "0" * 32
        self.server.exec_handler = lambda _command: (0, digest.encode())
        registry = SSHTransportRegistry()
        warmer = self._new_backend(transport_registry=registry)
        hasher = SSHBackend("sibling", warmer.host, "/sibling", warmer.username,
                            key_filename=warmer.key_filename,
                            connect_timeout=warmer.connect_timeout,
                            transport_registry=registry)
        self.addCleanup(hasher.close)
        pool = warmer._pool
        self.assertIs(hasher._pool, pool)

        warmer.stat("/movie.bin")
        transport = self.server.transport
        idle_sftp, = transport.open_channels
        before = pool.snapshot()
        self.assertEqual(before["idle"], 1)

        self.assertEqual(hasher.get_fast_checksum("/movie.bin", allow_download=False), digest)

        self.assertTrue(idle_sftp.closed)
        self.assertEqual(transport.refusals, 1)
        self.assertEqual(transport.max_open_seen, 1)
        self.assertEqual(transport.commands, ["xxh128sum /sibling/movie.bin 2>/dev/null"])
        self.assertEqual(transport.open_channels, [])
        after = pool.snapshot()
        self.assertEqual(after["generation"], before["generation"])
        self.assertEqual(after["connects"], 1)
        for key in ("sftp_open", "idle", "bulk_leased", "exec_open"):
            self.assertEqual(after[key], 0, key)
        warmer.stat("/movie.bin")
        self.assertIs(self.server.transport, transport)
        self.assertEqual(pool.snapshot()["idle"], 1)

    def test_waiting_root_keeps_its_bulk_turn_ahead_of_a_new_arrival(self):
        registry = SSHTransportRegistry()
        newcomer = self._new_backend(transport_registry=registry)
        older = SSHBackend("sibling", newcomer.host, "/sibling", newcomer.username,
                           key_filename=newcomer.key_filename,
                           connect_timeout=newcomer.connect_timeout,
                           transport_registry=registry)
        self.addCleanup(older.close)
        pool = newcomer._pool
        holders = [_Holder(pool) for _ in range(3)]
        older_waiting = threading.Event()
        allow_older = threading.Event()
        newcomer_attempted = threading.Event()
        order = []
        real_wait = pool._cond.wait

        def wait(timeout=None):
            if getattr(thread_state, "root", None) is older:
                older_waiting.set()
                result = real_wait(timeout)
                # The holder just freed capacity. Force a fresh request to
                # attempt acquisition before this older waiter resumes.
                pool._cond.release()
                try:
                    if not allow_older.wait(5):
                        raise AssertionError("older waiter was never released")
                finally:
                    pool._cond.acquire()
                return result
            if getattr(thread_state, "root", None) is newcomer:
                newcomer_attempted.set()
            return real_wait(timeout)

        thread_state = threading.local()

        def request(backend):
            thread_state.root = backend

            def use_channel(_sftp):
                order.append(backend)
                if backend is newcomer:
                    newcomer_attempted.set()

            backend._with_sftp("fifo", "/item", use_channel)

        with patch.object(pool._cond, "wait", side_effect=wait):
            first = _InThread(lambda: request(older))
            second = None
            try:
                self.assertTrue(older_waiting.wait(5))
                holders.pop().release()
                second = _InThread(lambda: request(newcomer))
                self.assertTrue(newcomer_attempted.wait(5))
                self.assertEqual(order, [])
            finally:
                allow_older.set()
                try:
                    self.assertTrue(first.join())
                    if second is not None:
                        self.assertTrue(second.join())
                finally:
                    for holder in holders:
                        holder.release()
        self.assertIsNone(first.error)
        self.assertIsNone(second.error)
        self.assertEqual(order, [older, newcomer])

    def test_root_stalls_back_off_only_that_root(self):
        registry = SSHTransportRegistry()
        slow = self._new_backend(transport_registry=registry)
        fast = SSHBackend("sibling", slow.host, "/fast", slow.username,
                          key_filename=slow.key_filename,
                          connect_timeout=slow.connect_timeout,
                          transport_registry=registry)
        self.addCleanup(fast.close)

        def stat(_sftp, path):
            if path == "/data/item":
                raise socket.timeout("synthetic root stalled")

        self.server.hooks["stat"] = stat
        for _ in range(2):
            with self.assertRaises(socket.timeout):
                slow.stat("/item")
            # Success on another root does not erase the slow root's stalls.
            fast.stat("/item")
        self.assertFalse(slow.is_available())
        self.assertTrue(fast.is_available())
        self.assertEqual(self.server.connect_calls, 1)
        with self.assertRaises(MemberUnavailable):
            slow.stat("/item")
        slow.set_available(True)
        self.assertTrue(slow.is_available())
        slow.set_available(False)
        self.assertFalse(slow.is_available())
        fast.stat("/item")
        self.assertEqual(self.server.connect_calls, 1)


class TestSSHBackendLinks(_BackendTestCase):
    """readlink and lstat answer for a member's link (ditz member-symlink-readlink)."""

    def test_readlink_returns_the_target(self):
        self.server.links["/data/dir/link"] = "../target.txt"
        backend = self._new_backend()
        self.assertEqual(backend.readlink("/dir/link"), "../target.txt")

    def test_readlink_of_a_non_link_is_einval(self):
        backend = self._new_backend()
        with self.assertRaises(OSError) as raised:
            backend.readlink("/plain.txt")
        self.assertEqual(raised.exception.errno, errno.EINVAL)
        self.assertNotIsInstance(raised.exception, FileNotFoundError)

    def test_readlink_failure_on_a_link_is_eio_not_einval(self):
        # An errno-less failure that is not "not a link" (the lstat says it
        # is one) stays a failure.
        self.server.links["/data/link"] = "t"

        def fail(_client, _path):
            raise OSError("Failure")

        self.server.hooks["readlink"] = fail
        backend = self._new_backend()
        with self.assertRaises(OSError) as raised:
            backend.readlink("/link")
        self.assertEqual(raised.exception.errno, errno.EIO)

    def test_readlink_connection_error_is_not_einval(self):
        def drop(_client, _path):
            raise OSError("Socket is closed")

        self.server.hooks["readlink"] = drop
        backend = self._new_backend()
        with self.assertRaises(OSError) as raised:
            backend.readlink("/plain.txt")
        self.assertNotEqual(raised.exception.errno, errno.EINVAL)
        self.assertTrue(is_connection_error(raised.exception))

    def test_readlink_of_a_missing_path_is_enoent(self):
        self.server.missing.add("/data/gone")
        backend = self._new_backend()
        with self.assertRaises(FileNotFoundError):
            backend.readlink("/gone")

    def test_lstat_reports_the_link_and_stat_still_follows(self):
        self.server.links["/data/link"] = "target.txt"
        backend = self._new_backend()
        self.assertTrue(stat.S_ISLNK(backend.lstat("/link").st_mode))
        self.assertTrue(stat.S_ISREG(backend.stat("/link").st_mode))

    def test_symlink_creates_the_link_after_its_parent(self):
        self.server.missing.update({"/data/d/link"})
        backend = self._new_backend()
        backend.symlink("../t", "/d/link")
        self.assertEqual(self.server.links["/data/d/link"], "../t")
        names = [r[0] for r in self.server.requests]
        self.assertLess(names.index("stat"), names.index("symlink"))

    def test_symlink_over_an_existing_name_is_file_exists(self):
        backend = self._new_backend()
        with self.assertRaises(FileExistsError):
            backend.symlink("t", "/taken")

    def test_lstat_of_the_root_follows_a_linked_root(self):
        backend = self._new_backend()
        backend.lstat("/")
        self.assertEqual([r[0] for r in self.server.requests if r[1] == "/data"], ["stat"])


class TestSSHBackendOnThePool(_BackendTestCase):
    def test_destroy_wakes_default_capacity_waiting_open(self):
        from storage.fs import StorageFS

        backend = self._new_backend(connect_timeout=0.15)
        root = Path(tempfile.mkdtemp(prefix="storage-channel-shutdown-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        fs = StorageFS(root / "cache", root / "state.db", {"ssh0": backend},
                       1024 * 1024, start_sync=False, bulk_cold_copies=True)
        self.addCleanup(fs.state_manager.close)
        self.addCleanup(fs.sync_manager.stop)
        holders = [_Holder(backend._pool) for _ in range(3)]
        denied = threading.Event()
        original_can_open = backend._pool._can_open_locked

        def observe(interactive):
            allowed = original_can_open(interactive)
            if not interactive and not allowed:
                denied.set()
            return allowed

        with patch.object(backend._pool, "_can_open_locked", side_effect=observe):
            opener = _InThread(lambda: fs("open", "/cold", os.O_RDONLY))
            shutdown = None
            try:
                self.assertTrue(denied.wait(3), "open did not enter capacity wait")
                shutdown = _InThread(lambda: fs.destroy("/"))
                self.assertTrue(shutdown.join(15), "destroy did not finish")
                self.assertIsNone(shutdown.error)
                self.assertTrue(opener.join(3), "open outlived member shutdown")
                self.assertIsInstance(opener.error, OSError)
                # Direct synthetic destroy closes the member, not a native
                # request: this path reports the member unavailable.
                self.assertEqual(errno.EHOSTUNREACH, opener.error.errno)
                self.assertFalse(fs.cache_manager.is_cached("/cold"))
            finally:
                backend.close()
                for holder in holders:
                    holder.release()
                opener.join(3)
                if shutdown is not None:
                    shutdown.join(3)

    def test_background_range_read_waits_for_bulk_and_reuses_its_lease(self):
        payload = b"background-range-bytes"
        self.server.payload = payload
        backend = self._new_backend()
        backend.stat("/movie.bin")
        capacity = backend.background_range_capacity()
        self.assertEqual(backend._pool.bulk_capacity(), capacity)
        # Every bulk lease is held elsewhere (sync, say).
        holders = [_Holder(backend._pool) for _ in range(capacity)]
        entered = threading.Event()

        def fetch():
            entered.set()
            # The nested read reuses the turn's lease: no further channel.
            return backend.read_file("/movie.bin", 0, 8)

        reader = _InThread(lambda: backend.run_background_range_read("/movie.bin", fetch))
        try:
            self.assertFalse(entered.wait(0.3), "fetch ran without a bulk lease")
            channels = self.server.transport.max_open_seen
            holders[0].release()
            self.assertTrue(reader.join(5))
            self.assertIsNone(reader.error)
            self.assertEqual(payload[:8], reader.result)
            self.assertEqual(channels, self.server.transport.max_open_seen)
            self.assertEqual(1, [name for name, *_ in self.server.requests].count("open"))
        finally:
            for holder in holders:
                holder.release()
            reader.join(3)

    def test_bounded_copy_distinguishes_unsupported_handle_stat_from_io_failure(self):
        backend = self._new_backend()
        payload = b"source bytes"
        self.server.payload = payload
        with tempfile.TemporaryDirectory() as directory:
            dest = Path(directory) / "download"
            for error in (OSError("Operation unsupported"),
                          OSError(errno.EOPNOTSUPP, "unsupported")):
                with self.subTest(error=error), bounded_copy(len(payload)) as bound, \
                        patch.object(_FakeRemoteFile, "stat", side_effect=error):
                    backend.copy_to_local("/file", dest)
                    self.assertEqual(bound.source_stats, [])
                    self.assertEqual(dest.read_bytes(), payload)

            with bounded_copy(len(payload)), \
                    patch.object(_FakeRemoteFile, "stat", side_effect=OSError(errno.EIO, "io")):
                with self.assertRaises(OSError) as raised:
                    backend.copy_to_local("/file", dest)
            self.assertEqual(raised.exception.errno, errno.EIO)

    def test_bulk_copy_and_eager_readdir_restore_context_on_error(self):
        from storage.fs import StorageFS

        backend = self._new_backend()
        root = Path(tempfile.mkdtemp(prefix="storage-channel-context-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        fs = StorageFS(root / "cache", root / "state.db", {"ssh0": backend},
                       1024 * 1024, start_sync=False, bulk_cold_copies=True)
        self.addCleanup(fs.state_manager.close)
        self.addCleanup(fs.sync_manager.stop)
        observed = []

        def copy_ok(_source, dest):
            observed.append(is_interactive_request())
            dest.write_bytes(b"exact bytes")

        def copy_error(_source, _dest):
            observed.append(is_interactive_request())
            raise RuntimeError("copy failed")

        # No probe here: a stat after the copy that carried a version token
        # would make the fill unconfirmed (sticky versioning), so the member
        # has no stat, as the copy context is what this test is about.
        no_stat = patch.object(backend, "stat", side_effect=NotImplementedError)
        no_stat.start()
        self.addCleanup(no_stat.stop)
        with interactive_request():
            with patch.object(backend, "copy_to_local", side_effect=copy_ok):
                self.assertTrue(fs.cache_manager.fetch_into_cache(
                    backend, "/a", root / "cache" / "a"))
            self.assertTrue(is_interactive_request())
            with patch.object(backend, "copy_to_local", side_effect=copy_error):
                with self.assertRaisesRegex(RuntimeError, "copy failed"):
                    fs.cache_manager.fetch_into_cache(
                        backend, "/b", root / "cache" / "b")
            self.assertTrue(is_interactive_request())
        with patch.object(fs.cache_manager, "bulk_cold_copies", False):
            with interactive_request():
                with patch.object(backend, "copy_to_local", side_effect=copy_ok):
                    self.assertTrue(fs.cache_manager.fetch_into_cache(
                        backend, "/c", root / "cache" / "c"))
            with patch.object(backend, "copy_to_local", side_effect=copy_ok):
                self.assertTrue(fs.cache_manager.fetch_into_cache(
                    backend, "/d", root / "cache" / "d"))
        self.assertEqual([False, False, True, False], observed)
        self.assertEqual(b"exact bytes", (root / "cache" / "a").read_bytes())
        self.assertFalse(is_interactive_request())

        def fail_listing(_path):
            observed.append(is_interactive_request())
            raise RuntimeError("listing failed")

        with patch.object(fs.namespace, "readdir", side_effect=fail_listing):
            with self.assertRaisesRegex(RuntimeError, "listing failed"):
                fs("readdir", "/", None)
        self.assertTrue(observed[-1])
        self.assertFalse(is_interactive_request())

    def test_default_single_thread_cold_open_keeps_interactive_reserve(self):
        """An opt-out cold open can use the spare channel while bulk is held."""
        from storage.fs import StorageFS

        payload = b"default-copy-bytes"
        self.server.payload = payload
        backend = self._new_backend(connect_timeout=0.3)
        root = Path(tempfile.mkdtemp(prefix="storage-channel-default-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        fs = StorageFS(root / "cache", root / "state.db", {"ssh0": backend},
                       1024 * 1024, start_sync=False)
        self.addCleanup(fs.state_manager.close)
        self.addCleanup(fs.sync_manager.stop)
        holders = [_Holder(backend._pool) for _ in range(3)]
        copy_entered = threading.Event()
        # A capped cold copy is one bounded sftp.open of the file (CTO-208-BOUNDED).
        self.server.hooks["open"] = lambda _client, _path: copy_entered.set()
        opener = None
        try:
            self.assertFalse(fs.cache_manager.bulk_cold_copies)

            def open_read():
                fd = fs("open", "/cold", os.O_RDONLY)
                try:
                    return fs("read", "/cold", 1024, 0, fd)
                finally:
                    fs("release", "/cold", fd)

            opener = _InThread(open_read)
            self.assertTrue(copy_entered.wait(3),
                            "default cold open did not use the spare channel")
            self.assertEqual(3, backend._pool.snapshot()["bulk_leased"])
            self.assertTrue(opener.join(3))
            self.assertIsNone(opener.error)
            self.assertEqual(payload, opener.result)
        finally:
            for holder in holders:
                holder.release()
            if opener is not None:
                opener.join(3)
        self.assertEqual(0, backend._pool.snapshot()["bulk_leased"])

    def test_cold_opens_leave_a_channel_for_fuse_directory_listing(self):
        """A fourth copy waits while a listing uses the reserved channel."""
        from storage.fs import StorageFS

        payload = b"cold-copy-bytes"
        self.server.payload = payload
        backend = self._new_backend(connect_timeout=0.3)
        listing_join_timeout = 2
        # The three get calls stay gated until this test releases them. The
        # listing must finish before that release; default bulk capacity has
        # no elapsed deadline that could free a channel first.
        root = Path(tempfile.mkdtemp(prefix="storage-channel-reserve-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        fs = StorageFS(root / "cache", root / "state.db", {"ssh0": backend},
                       1024 * 1024, start_sync=False, bulk_cold_copies=True)
        self.addCleanup(fs.state_manager.close)
        self.addCleanup(fs.sync_manager.stop)

        entered = threading.Event()
        release = threading.Event()
        listing = threading.Event()
        fourth_waiting_for_bulk = threading.Event()
        fourth_start = threading.Event()
        calls = []
        lock = threading.Lock()

        def hold_copy(_client, path):
            with lock:
                calls.append(path)
                if len(calls) >= 3:
                    entered.set()
            if not release.wait(30):
                raise AssertionError("copy gate was not released")

        self.server.hooks["open"] = hold_copy
        self.server.hooks["listdir_attr"] = lambda _client, _path: listing.set()
        workers = []
        browser = None
        joins = []
        # This in-repo test deliberately observes private pool decisions and
        # cap state; it never replaces the admission decision.
        original_can_open = backend._pool._can_open_locked

        def observe_real_pool_decision(interactive):
            allowed = original_can_open(interactive)
            if (len(workers) == 4
                    and threading.current_thread() is workers[3].thread
                    and not interactive and not allowed):
                fourth_waiting_for_bulk.set()
            return allowed

        def open_read(path):
            fd = fs("open", path, os.O_RDONLY)
            try:
                return fs("read", path, 1024, 0, fd)
            finally:
                fs("release", path, fd)

        def fourth_open():
            if not fourth_start.wait(5):
                raise AssertionError("fourth worker never started")
            return open_read("/f3")

        try:
            with patch.object(backend._pool, "_can_open_locked",
                              side_effect=observe_real_pool_decision):
                for i in range(3):
                    worker = _InThread(lambda path=f"/f{i}": open_read(path))
                    workers.append(worker)
                self.assertTrue(entered.wait(3), "three cold copies did not acquire")
                lease_state = backend._pool.snapshot()
                self.assertEqual(3, lease_state["bulk_leased"])
                self.assertLessEqual(lease_state["sftp_open"], backend._pool._sftp_cap)

                # The fourth reaches the real pool capacity check. A prior
                # metadata lease may have opened the reserved channel; its
                # total channel count need not equal the bulk lease count.
                workers.append(_InThread(fourth_open))
                fourth_start.set()
                self.assertTrue(fourth_waiting_for_bulk.wait(3),
                                "fourth copy never waited for bulk capacity")
                self.assertEqual(3, backend._pool.snapshot()["bulk_leased"])
                with lock:
                    self.assertEqual(3, len(calls), "fourth copy entered get")

                browser = _InThread(lambda: list(fs("readdir", "/", None)))
                self.assertTrue(browser.join(listing_join_timeout),
                                "listing waited for a cold copy")
                self.assertIsNone(browser.error)
                self.assertIn("a", browser.result)
                self.assertTrue(listing.is_set(), "listing did not reach the member")
                with lock:
                    self.assertEqual(3, len(calls), "a fourth copy used the reserve")
        finally:
            fourth_start.set()
            release.set()
            for worker in workers:
                joins.append(("cold-copy", worker.join(5)))
            if browser is not None:
                joins.append(("browser", browser.join(5)))
        self.assertTrue(all(finished for _, finished in joins),
                        f"workers leaked: {joins}")
        for worker in workers:
            self.assertIsNone(worker.error)
            self.assertEqual(payload, worker.result)
        self.assertEqual(0, backend._pool.snapshot()["bulk_leased"])
        self.assertFalse(is_interactive_request())

    def test_cold_open_opt_in_bulk_timeout_is_eagain_and_keeps_member_healthy(self):
        """Bulk contention can make a foreground cold open fail before copy."""
        from storage.fs import StorageFS

        payload = b"existing-cold-file"
        self.server.payload = payload
        backend = self._new_backend(connect_timeout=0.15,
                                    bulk_capacity_wait_timeout=0.2)
        root = Path(tempfile.mkdtemp(prefix="storage-channel-timeout-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        fs = StorageFS(root / "cache", root / "state.db", {"ssh0": backend},
                       1024 * 1024, start_sync=False, bulk_cold_copies=True)
        self.addCleanup(fs.state_manager.close)
        self.addCleanup(fs.sync_manager.stop)

        held = threading.Event()
        release = threading.Event()
        lock = threading.Lock()
        count = 0
        successful_stats = []
        denied_bulk = threading.Event()
        original_stat = backend.stat
        original_can_open = backend._pool._can_open_locked

        def record_successful_stat(path):
            result = original_stat(path)
            successful_stats.append((path, result.st_size))
            return result

        def observe_real_pool_decision(interactive):
            allowed = original_can_open(interactive)
            if not interactive and not allowed:
                denied_bulk.set()
            return allowed

        def hold_bulk():
            nonlocal count
            with bulk_request():
                with backend._pool.sftp(1.0):
                    with lock:
                        count += 1
                        if count == 3:
                            held.set()
                    if not release.wait(30):
                        raise AssertionError("bulk holder was not released")

        holders = [_InThread(hold_bulk) for _ in range(3)]
        joins = []
        failure = None
        try:
            self.assertTrue(held.wait(3), "three bulk leases did not start")
            lease_state = backend._pool.snapshot()
            self.assertEqual(3, lease_state["bulk_leased"])
            self.assertLessEqual(lease_state["sftp_open"], lease_state["sftp_cap"])
            self.assertNotIn("/data/cold", self.server.missing)
            with (patch.object(backend, "stat", side_effect=record_successful_stat),
                  patch.object(backend._pool, "_can_open_locked",
                               side_effect=observe_real_pool_decision)):
                with self.assertRaises(OSError) as raised:
                    fs("open", "/cold", os.O_RDONLY)
                # The stat returned a real size before the copy encountered
                # the unchanged pool decision; a missing file cannot pass.
                self.assertIn(("/cold", len(payload)), successful_stats)
                self.assertTrue(denied_bulk.is_set(), "copy did not reach the bulk cap")
                self.assertEqual(errno.EAGAIN, raised.exception.errno)
                self.assertTrue(backend.is_available())
                self.assertEqual(3, backend._pool.snapshot()["bulk_leased"])
                self.assertFalse(fs.cache_manager.is_cached("/cold"))
                self.assertIsNone(fs.state_manager.get_file_metadata("/cold"))
                self.assertFalse(any(name == "open" for name, *_ in self.server.requests))

                # The failed open installed no cache entry. With only the
                # copy's bulk scope disabled, the same file uses the spare
                # interactive channel while all three holders remain gated.
                with patch.object(fs.cache_manager, "bulk_cold_copies", False):
                    fd = fs("open", "/cold", os.O_RDONLY)
                    try:
                        self.assertEqual(payload, fs("read", "/cold", 1024, 0, fd))
                    finally:
                        fs("release", "/cold", fd)
                self.assertEqual(3, backend._pool.snapshot()["bulk_leased"])
                self.assertEqual(1, sum(name == "open" for name, *_ in self.server.requests))
                self.assertTrue(fs.cache_manager.is_cached("/cold"))
                self.assertIsNotNone(fs.state_manager.get_file_metadata("/cold"))
        except BaseException as exc:
            failure = exc
        finally:
            release.set()
            for holder in holders:
                joins.append(holder.join(5))
        self.assertTrue(all(joins), f"bulk holders leaked: {joins}")
        for holder in holders:
            self.assertIsNone(holder.error)
        lease_state = backend._pool.snapshot()
        self.assertEqual(0, lease_state["bulk_leased"])
        self.assertEqual(lease_state["sftp_open"], lease_state["idle"])
        if failure is not None:
            raise failure


    def test_parallel_operations_share_one_connection(self):
        self.server.delay = 0.002
        backend = self._new_backend()

        def work(index):
            for _ in range(10):
                backend.stat(f"/f{index}")
                backend.read_file("/movie.bin", 0, 4)
                backend.listdir("/")

        self.assertEqual(_run_threads(12, work), [])
        self.assertEqual(self.server.connect_calls, 1)
        self.assertLessEqual(self.server.transport.max_open_seen, 4)
        self.assertEqual(self.server.concurrent_use, [])

    def test_rename_uses_posix_rename(self):
        """posix-rename replaces an existing target (ditz rename-over-existing-file)."""
        self._new_backend().rename("/a", "/b")
        self.assertIn("posix_rename", [name for name, *_ in self.server.requests])
        self.assertNotIn("rename", [name for name, *_ in self.server.requests])

    def test_rename_falls_back_without_the_posix_rename_extension(self):
        def unsupported(client, path):
            raise IOError("Operation unsupported")
        self.server.hooks["posix_rename"] = unsupported
        self._new_backend().rename("/a", "/b")
        self.assertEqual(["posix_rename", "rename"],
                         [name for name, *_ in self.server.requests
                          if name in ("posix_rename", "rename")])

    def test_rename_does_not_fall_back_on_a_timeout(self):
        # socket.timeout is an OSError without an errno too; a retry on the
        # timed-out channel would hide the timeout from the pool.
        def slow(client, path):
            raise socket.timeout()
        self.server.hooks["posix_rename"] = slow
        with self.assertRaises(socket.timeout):
            self._new_backend().rename("/a", "/b")
        self.assertNotIn("rename", [name for name, *_ in self.server.requests])

    def test_rename_does_not_fall_back_on_an_errno_failure(self):
        def denied(client, path):
            raise PermissionError(errno.EACCES, "denied")
        self.server.hooks["posix_rename"] = denied
        with self.assertRaises(OSError) as raised:
            self._new_backend().rename("/a", "/b")
        self.assertEqual(errno.EACCES, raised.exception.errno)
        self.assertNotIn("rename", [name for name, *_ in self.server.requests])

    def test_rename_enoent_with_the_source_gone_is_a_missing_source(self):
        """posix-rename ENOENT, and the source lstat agrees: MemberSourceMissing."""
        def gone(client, path):
            raise FileNotFoundError(errno.ENOENT, "no such file")
        self.server.hooks["posix_rename"] = gone
        self.server.hooks["lstat"] = gone
        with self.assertRaises(MemberSourceMissing):
            self._new_backend().rename("/a", "/b")

    def test_rename_enoent_with_a_failed_source_check_keeps_its_own_error(self):
        """posix-rename ENOENT, but the source lstat itself fails (EACCES):
        no evidence the source is gone. The rename's own error is raised,
        not MemberSourceMissing, with the failed check noted (CTO-183-ERRNO)."""
        def enoent(client, path):
            raise FileNotFoundError(errno.ENOENT, "parent gone")
        def denied(client, path):
            raise PermissionError(errno.EACCES, "denied")
        self.server.hooks["posix_rename"] = enoent
        self.server.hooks["lstat"] = denied
        with self.assertRaises(FileNotFoundError) as raised:
            self._new_backend().rename("/a", "/b")
        self.assertNotIsInstance(raised.exception, MemberSourceMissing)
        self.assertTrue(any("source check failed" in note
                            for note in getattr(raised.exception, "__notes__", [])))

    def test_a_lost_connection_during_the_source_check_reaches_the_pool(self):
        """A timeout or a dropped connection in the diagnostic lstat is raised
        as it is, so the pool sees the stall, with the rename's error noted."""
        def enoent(client, path):
            raise FileNotFoundError(errno.ENOENT, "parent gone")
        for failure in (socket.timeout(), EOFError("connection dropped")):
            with self.subTest(failure=type(failure).__name__):
                def lost(client, path, failure=failure):
                    raise failure
                self.server.hooks["posix_rename"] = enoent
                self.server.hooks["lstat"] = lost
                with self.assertRaises(type(failure)) as raised:
                    self._new_backend().rename("/a", "/b")
                self.assertTrue(any("after the rename failed" in note
                                    for note in getattr(raised.exception, "__notes__", [])))

    def test_rename_enoent_with_the_source_present_keeps_its_own_error(self):
        def enoent(client, path):
            raise FileNotFoundError(errno.ENOENT, "parent gone")
        self.server.hooks["posix_rename"] = enoent
        with self.assertRaises(FileNotFoundError) as raised:
            self._new_backend().rename("/a", "/b")
        self.assertNotIsInstance(raised.exception, MemberSourceMissing)

    def test_no_socket_timeout_override(self):
        backend = self._new_backend()
        backend.stat("/x")
        self.assertEqual(self.server.transport.sock.settimeout_calls, [])

    def test_metadata_uses_connect_timeout_and_reads_the_operation_timeout(self):
        backend = self._new_backend(connect_timeout=3.0)
        backend.stat("/x")
        backend.read_file("/x", 0, 4)
        timeouts = {name: timeout for name, _path, timeout, _i in self.server.requests}
        self.assertEqual(timeouts["stat"], 3.0)
        self.assertEqual(timeouts["open"], backend.sftp_operation_timeout)

    def test_stat_in_an_interactive_request_keeps_the_connect_timeout(self):
        # What the revalidation stat on the FUSE thread runs as (every FUSE
        # op is an interactive request): interactivity picks the lease wait
        # and channel, the request timeout stays connect_timeout.
        from storage.backends.base import interactive_request
        backend = self._new_backend(connect_timeout=3.0)
        with interactive_request():
            backend.stat("/x")
        timeouts = [timeout for name, _p, timeout, _i in self.server.requests if name == "stat"]
        self.assertEqual([3.0], timeouts)
        self.assertLess(3.0, backend.sftp_operation_timeout)

    def test_read_retry_after_transport_loss_does_not_quarantine(self):
        backend = self._new_backend()

        def die(_sftp, _path):
            self.server.hooks.pop("open")
            self.server.transport.close()
            raise ssh_module.paramiko.SSHException("Server connection dropped: ")

        backend.stat("/x")
        self.server.hooks["open"] = die
        self.assertEqual(backend.read_file("/movie.bin", 0, 8), self.server.payload[:8])
        self.assertTrue(backend.is_available())
        self.assertEqual(self.server.connect_calls, 2)

    def test_read_and_stat_retry_a_dropped_channel_without_reconnecting(self):
        backend = self._new_backend()
        for op, work in (
            ("stat", lambda: backend.stat("/x").st_size),
            ("lstat", lambda: backend.lstat("/x").st_size),
            ("open", lambda: backend.read_file("/x", 2, 5)),
            ("open", lambda: backend.run_background_range_read(
                "/x", lambda: backend.read_file("/x", 2, 5))),
        ):
            requests_before = len(self.server.requests)
            dropped = []

            def drop_once(sftp, _path):
                self.server.hooks.pop(op)
                dropped.append(sftp)
                sftp.chan.close()
                raise ssh_module.paramiko.SSHException("Server connection dropped: synthetic EOF")

            with self.subTest(operation=work):
                self.server.hooks[op] = drop_once
                outcome = work()
                if op == "open":
                    self.assertEqual(outcome, self.server.payload[2:7])
                else:
                    self.assertGreater(outcome, 0)
                requests = self.server.requests[requests_before:]
                self.assertEqual(sum(name == op for name, *_ in requests), 2)
                self.assertEqual(len(dropped), 1)
                self.assertTrue(dropped[0].closed)
                self.assertIsNot(dropped[0], self.server.clients[-1])
                self.assertEqual(self.server.connect_calls, 1)
                self.assertTrue(backend.is_available())

    def test_range_retry_is_bounded_and_definitive_errors_get_one_attempt(self):
        backend = self._new_backend()
        for error, attempts in (
            (ssh_module.paramiko.SSHException("Server connection dropped: synthetic EOF"), 2),
            (PermissionError(errno.EACCES, "permission denied"), 1),
            (FileNotFoundError(errno.ENOENT, "absent"), 1),
        ):
            with self.subTest(error=error):
                requests_before = len(self.server.requests)

                def fail(_sftp, _path):
                    raise error

                self.server.hooks["open"] = fail
                with self.assertRaises(type(error)):
                    backend.run_background_range_read("/x", lambda: backend.read_file("/x", 0, 5))
                requests = self.server.requests[requests_before:]
                self.assertEqual(sum(name == "open" for name, *_ in requests), attempts)
                self.assertEqual(self.server.connect_calls, 1)

    def test_write_does_not_retry_a_dropped_channel_on_a_live_transport(self):
        backend = self._new_backend()

        def drop(_sftp, _path):
            raise ssh_module.paramiko.SSHException("Server connection dropped: synthetic EOF")

        self.server.hooks["open"] = drop
        with self.assertRaises(ssh_module.paramiko.SSHException):
            backend.write_file("/x", b"bytes", 0)
        self.assertEqual(sum(name == "open" for name, *_ in self.server.requests), 1)
        self.assertEqual(self.server.connect_calls, 1)

    def test_stat_missing_file_does_not_mark_backend_unavailable(self):
        backend = self._new_backend()
        self.server.missing.add("/data/missing.bin")
        with self.assertRaises(FileNotFoundError):
            backend.stat("/missing.bin")
        self.assertFalse(backend.exists("/missing.bin"))
        self.assertTrue(backend.is_available())
        self.assertEqual(self.server.connect_calls, 1)
        self.assertEqual(len(self.server.clients), 1)

    def test_exists_connect_failure_marks_unavailable_and_respects_retry_window(self):
        self.server.connect_error = socket.timeout("simulated connect timeout")
        backend = self._new_backend()
        self.assertFalse(backend.exists("/movie.bin"))
        self.assertFalse(backend.is_available())
        self.assertFalse(backend.exists("/movie.bin"))
        self.assertEqual(self.server.connect_calls, 1)

        # Retry window over: one probe connects and the member is back.
        self.server.connect_error = None
        backend._pool._next_retry_at = 0.0
        self.assertTrue(backend.exists("/movie.bin"))
        self.assertTrue(backend.is_available())
        self.assertEqual(self.server.connect_calls, 2)

    def test_exists_or_raise_raises_when_the_member_cannot_be_asked(self):
        backend = self._new_backend()
        self.server.missing.add("/data/missing.bin")
        self.assertTrue(backend.exists_or_raise("/movie.bin"))
        self.assertFalse(backend.exists_or_raise("/missing.bin"))
        backend.set_available(False)
        self.assertFalse(backend.exists("/movie.bin"))
        with self.assertRaises(ConnectionError):
            backend.exists_or_raise("/movie.bin")

    def test_paramiko_local_key_errors_have_no_remote_path_meaning(self):
        for local_error in (
            FileNotFoundError(errno.ENOENT, "local key missing"),
            PermissionError(errno.EACCES, "local key unreadable"),
        ):
            for operation in ("exists_or_raise", "listdir", "stat"):
                with self.subTest(local_error=type(local_error).__name__, operation=operation):
                    self.server.connect_error = local_error
                    backend = self._new_backend()
                    with self.assertRaises(MemberUnavailable) as unavailable:
                        getattr(backend, operation)("/movie.bin")
                    self.assertIs(unavailable.exception.__cause__, local_error)
                    self.assertFalse(backend.is_available())
                    self.assertEqual(self.server.requests, [])

    def test_conflict_check_does_not_read_an_unreachable_member_as_absent(self):
        from storage.conflicts import ConflictDetector

        backend = self._new_backend()
        backend.set_available(False)
        detector = ConflictDetector.__new__(ConflictDetector)
        with self.assertRaises(ConnectionError):
            detector.check_conflict("/movie.bin", backend, "0" * 32)

    def test_a_timeout_on_a_live_connection_is_not_retried(self):
        backend = self._new_backend()

        def hang(_sftp, _path):
            raise socket.timeout("timed out")

        self.server.hooks["stat"] = hang
        with self.assertRaises(socket.timeout):
            backend.stat("/x")
        self.assertEqual(sum(1 for name, *_ in self.server.requests if name == "stat"), 1)
        self.assertEqual(self.server.connect_calls, 1)

    def test_set_available_maps_onto_the_pool(self):
        backend = self._new_backend()
        backend.set_available(False)
        self.assertFalse(backend.is_available())
        self.assertFalse(backend.get_info().available)
        with self.assertRaises(ConnectionError):
            backend.stat("/x")
        backend.set_available(True)
        self.assertTrue(backend.is_available())
        backend.stat("/x")

    def test_write_file_updates_in_place_and_creates_only_exclusively(self):
        backend = self._new_backend()
        backend._pool._sftp_channels = backend._pool._sftp_cap = 1
        backend.write_file("/movie.bin", b"abc", 0)
        self.server.missing.add("/data/new.bin")
        backend.write_file("/new.bin", b"abc", 0)
        self.assertEqual(self.server.opens, [
            ("/data/movie.bin", "r+b"),
            ("/data/new.bin", "r+b"), ("/data/new.bin", "x+b"),
        ])
        self.assertEqual(len(self.server.clients), 1)

    def test_write_file_opens_a_file_created_in_between_without_truncating(self):
        backend = self._new_backend()
        self.server.missing.add("/data/raced.bin")

        def created_by_someone_else(_sftp, path):
            # The exclusive create finds the file another writer just made.
            if ("/data/raced.bin", "r+b") in self.server.opens:
                self.server.missing.discard(path)

        self.server.hooks["open"] = created_by_someone_else
        backend.write_file("/raced.bin", b"abc", 0)
        modes = [mode for path, mode in self.server.opens if path == "/data/raced.bin"]
        self.assertEqual(modes, ["r+b", "x+b", "r+b"])
        self.assertNotIn("wb", modes)

    def test_write_file_keeps_the_create_error_when_the_file_is_still_absent(self):
        backend = self._new_backend()
        self.server.missing.add("/data/locked.bin")
        self.server.create_errors["/data/locked.bin"] = PermissionError(errno.EACCES, "denied")
        with self.assertRaises(PermissionError):
            backend.write_file("/locked.bin", b"abc", 0)

    def test_write_file_never_truncates_after_a_connection_error(self):
        backend = self._new_backend()

        def fail(_sftp, _path):
            raise socket.timeout("timed out")

        self.server.hooks["open"] = fail
        with self.assertRaises(socket.timeout):
            backend.write_file("/movie.bin", b"abc", 0)
        # One open was attempted (for update) and nothing after it.
        self.assertEqual([name for name, *_ in self.server.requests].count("open"), 1)

    def test_pool_of_one_survives_the_checksum_download_fallback(self):
        self.server.exec_handler = lambda _cmd: (127, b"")
        backend = self._new_backend()
        backend._pool._sftp_channels = backend._pool._sftp_cap = 1
        digest = backend.get_fast_checksum("/movie.bin")
        self.assertEqual(len(digest), 32)
        self.assertEqual(self.server.transport.open_channels[0].subsystem, "sftp")
        self.assertEqual(len(self.server.transport.open_channels), 1)

        # And a nested call on a thread that already holds the one channel.
        with backend._pool.sftp(1.0):
            self.assertEqual(len(backend.get_fast_checksum("/movie.bin")), 32)

    def test_checksum_without_download_raises_instead_of_fetching(self):
        self.server.exec_handler = lambda _cmd: (127, b"")
        backend = self._new_backend()
        with patch.object(backend, "copy_to_local",
                          side_effect=AssertionError("downloaded")):
            with self.assertRaises(ChecksumUnavailable):
                backend.get_fast_checksum("/movie.bin", allow_download=False)
        self.assertEqual([name for name, *_ in self.server.requests if name == "open"], [])

    def test_checksum_without_download_classifies_what_stopped_the_hash(self):
        backend = self._new_backend()
        # The member could not be asked: raised as is, for a retry.
        with patch.object(backend._pool, "run_command",
                          side_effect=MemberUnavailable("no exec channel came free")), \
                patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
            with self.assertRaises(MemberUnavailable):
                backend.get_fast_checksum("/movie.bin", allow_download=False)
        # A connect that timed out (the hash worker may run the reconnect):
        # the member was never asked.
        with patch.object(backend._pool, "run_command", side_effect=socket.timeout("connect")), \
                patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
            with self.assertRaises(socket.timeout) as raised:
                backend.get_fast_checksum("/movie.bin", allow_download=False)
        self.assertNotIsInstance(raised.exception, ChecksumUnavailable)
        # The hash started and did not finish: it would not next time either.
        with patch.object(backend._pool, "run_command", side_effect=CommandTimeout("slow")), \
                patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
            with self.assertRaises(ChecksumUnavailable):
                backend.get_fast_checksum("/movie.bin", allow_download=False)

    def test_checksum_without_download_keeps_connect_failures_retryable(self):
        refused = ConnectionRefusedError(errno.ECONNREFUSED, "member refused connection")
        combined = ssh_module.paramiko.ssh_exception.NoValidConnectionsError(
            {("127.0.0.1", 22): refused},
        )
        unresolved = socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")
        for error in (refused, combined, unresolved):
            with self.subTest(error=type(error).__name__):
                backend = self._new_backend()
                with patch.object(backend._pool, "_connect", side_effect=error), \
                        patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
                    with self.assertRaises(MemberUnavailable) as unavailable:
                        backend.get_fast_checksum("/movie.bin", allow_download=False)
                self.assertIs(unavailable.exception.__cause__, error)

    def test_run_command_timeout_after_start_is_a_command_timeout(self):
        backend = self._new_backend()

        def stalled(chan, size):
            raise socket.timeout("timed out")

        with patch.object(_FakeChannel, "recv", stalled):
            with self.assertRaises(CommandTimeout):
                backend._pool.run_command("xxh128sum /data/movie.bin", 5.0)

        def transport_lost(chan, size):
            chan.transport.active = False
            raise socket.timeout("timed out")

        # The transport went away under the command: not the command's.
        with patch.object(_FakeChannel, "recv", transport_lost):
            with self.assertRaises(socket.timeout) as raised:
                backend._pool.run_command("xxh128sum /data/movie.bin", 5.0)
        self.assertNotIsInstance(raised.exception, CommandTimeout)

    def test_run_command_timeout_on_a_half_open_transport_is_not_the_commands(self):
        backend = self._new_backend()
        backend._pool.run_command("true", 5.0)  # connected

        def stalled(chan, size):
            # The transport still says active, but the probe that follows
            # gets no channel: the connection was half open.
            self.server.transport.open_hook = lambda _timeout: (_ for _ in ()).throw(
                socket.timeout("probe"))
            raise socket.timeout("timed out")

        with patch.object(_FakeChannel, "recv", stalled):
            with self.assertRaises(socket.timeout) as raised:
                backend._pool.run_command("xxh128sum /data/movie.bin", 5.0)
        self.assertNotIsInstance(raised.exception, CommandTimeout)

    def test_checksum_stays_retryable_when_joined_probe_is_inconclusive(self):
        backend = self._new_backend()
        pool = backend._pool
        pool.run_command("true", 5.0)  # connected
        sessions_opened = self.server.transport.sessions_opened

        def stalled(chan, size):
            raise socket.timeout("timed out")

        started = threading.Event()
        release = threading.Event()
        caller = threading.current_thread()

        def hold_sibling_probe(_timeout):
            if threading.current_thread() is not caller:
                started.set()
                if not release.wait(5):
                    raise AssertionError("test did not release sibling probe")

        self.server.transport.open_hook = hold_sibling_probe
        sibling = _InThread(lambda: pool.check(socket.timeout("sibling timed out")))
        try:
            self.assertTrue(started.wait(5))
            with patch.object(pool._cond, "wait_for", return_value=False) as wait, \
                    patch.object(_FakeChannel, "recv", stalled):
                with self.assertRaises(socket.timeout) as raised:
                    backend.get_fast_checksum("/movie.bin", allow_download=False)
            self.assertNotIsInstance(raised.exception, CommandTimeout)
            wait.assert_called_once()
            self.assertEqual(self.server.transport.sessions_opened, sessions_opened + 1)
        finally:
            release.set()
            self.assertTrue(sibling.join(5))
        self.assertIsNone(sibling.error)
        self.assertEqual(self.server.transport.sessions_opened, sessions_opened + 2)
        self.assertEqual(pool.snapshot()["connects"], 1)

    def test_checksum_probes_transport_when_exit_status_deadline_expires(self):
        backend = self._new_backend()
        backend._pool.run_command("true", 5.0)  # connected

        def eof_before_link_stalls(chan, size):
            # EOF arrived but the status deadline did not yield an answer.
            chan.eof_received = True
            chan.status_event = SimpleNamespace(wait=lambda _timeout: False)

            def half_open(_timeout):
                raise socket.timeout("probe")

            chan.transport.open_hook = half_open
            return b""

        with patch.object(_FakeChannel, "recv", eof_before_link_stalls):
            with self.assertRaises(socket.timeout) as raised:
                backend.get_fast_checksum("/movie.bin", allow_download=False)
        self.assertNotIsInstance(raised.exception, CommandTimeout)

    def test_run_command_on_a_transport_that_died_is_not_an_answer(self):
        backend = self._new_backend()

        def died(chan, size):
            chan.transport.active = False
            return b""

        with patch.object(_FakeChannel, "recv", died):
            with self.assertRaises(EOFError):
                backend._pool.run_command("xxh128sum /data/movie.bin", 5.0)
            with self.assertRaises(EOFError):
                backend.get_fast_checksum("/movie.bin", allow_download=False)

    def test_checksum_probes_after_command_channel_closes_without_status(self):
        self.server.exec_handler = lambda _cmd: (-1, b"")

        for answers in (True, False):
            with self.subTest(transport_answers=answers):
                backend = self._new_backend()
                pool = backend._pool
                holder = _Holder(pool)
                try:
                    transport = self.server.transport
                    generation = pool.snapshot()["generation"]
                    sibling = holder.lease.client.get_channel()
                    probes = []

                    def probe(timeout):
                        probes.append(timeout)
                        if not answers:
                            raise socket.timeout("probe received no reply")

                    def closed_without_eof(chan, size):
                        chan.eof_received = False
                        chan.close()
                        # Paramiko still reports active for both a channel
                        # close and the early phase of transport teardown.
                        transport.open_hook = probe
                        return b""

                    with patch.object(_FakeChannel, "recv", closed_without_eof):
                        with self.assertRaises(CommandChannelClosed):
                            backend.get_fast_checksum("/movie.bin", allow_download=False)
                    self.assertEqual(probes, [pool.connect_timeout])
                    self.assertEqual(transport.is_active(), answers)
                    self.assertEqual(sibling.closed, not answers)
                    if answers:
                        self.assertEqual(pool.snapshot()["generation"], generation)
                        self.assertEqual(transport.open_channels, [sibling])
                        sibling._check()
                finally:
                    holder.release()

    def test_remote_checksum_and_xattrs_close_their_exec_channels(self):
        digest = "0123456789abcdef0123456789abcdef"

        def handler(cmd):
            if cmd.startswith("xxh128sum"):
                return 0, f"{digest}  /data/movie.bin\n".encode()
            if cmd.startswith("getfattr"):
                return 0, b"value"
            return 0, b""

        self.server.exec_handler = handler
        backend = self._new_backend()
        self.assertEqual(backend.get_fast_checksum("/movie.bin"), digest)
        backend.set_xattr("/movie.bin", "user.x", b"v")
        self.assertEqual(backend.get_xattr("/movie.bin", "user.x"), b"value")
        self.assertEqual(self.server.transport.open_channels, [])
        self.assertEqual(len(self.server.transport.commands), 3)
        self.assertTrue(all(cmd.endswith("2>/dev/null") for cmd in self.server.transport.commands))

    def test_get_xattr_failure_is_none(self):
        self.server.exec_handler = lambda _cmd: (1, b"")
        backend = self._new_backend()
        self.assertIsNone(backend.get_xattr("/movie.bin", "user.x"))

    def test_close_wakes_waiters_and_marks_unavailable(self):
        backend = self._new_backend(connect_timeout=30.0)
        backend._pool._sftp_channels = backend._pool._sftp_cap = 1
        holder = _Holder(backend._pool)
        waiter = _InThread(lambda: backend.stat("/x"))
        time.sleep(0.05)
        backend.close()
        self.assertTrue(waiter.join(timeout=5))
        self.assertIsInstance(waiter.error, ConnectionError)
        holder.release()
        self.assertFalse(backend.is_available())

    def test_fuse_dispatch_marks_requests_interactive(self):
        from storage.fs import StorageFS

        class _Probe(StorageFS):
            def __init__(self):  # no filesystem state needed
                pass

            def getattr(self, path, fh=None):
                return is_interactive_request()

        self.assertTrue(_Probe()("getattr", "/"))
        self.assertFalse(is_interactive_request())

    def test_rsync_timeout_probes_the_transport_instead_of_dropping_it(self):
        from storage.backends.rsync import RsyncBackend

        backend = RsyncBackend(name="r0", host="example.local", remote_path="/data",
                               username="test", key_filename="/tmp/id_test",
                               connect_timeout=2.0)
        self.addCleanup(backend.close)
        timeout = subprocess.TimeoutExpired(cmd="rsync", timeout=300)
        with patch.object(backend, "_run_rsync", side_effect=timeout):
            with self.assertRaises(subprocess.TimeoutExpired):
                backend.copy_from_local(SimpleNamespace(), "/f.bin")
        self.assertTrue(backend.is_available())
        self.assertFalse(self.server.ssh_clients[0].closed)
        backend.stat("/f.bin")
        self.assertEqual(self.server.connect_calls, 1)

    def test_rsync_mkdir_goes_through_the_pool(self):
        from storage.backends.rsync import RsyncBackend

        backend = RsyncBackend(name="r0", host="example.local", remote_path="/data",
                               username="test", key_filename="/tmp/id_test",
                               connect_timeout=2.0)
        self.addCleanup(backend.close)
        self.server.missing.add("/data/dir")
        with patch.object(backend, "_run_rsync") as run_rsync:
            backend.copy_from_local(SimpleNamespace(), "/dir/f.bin")
        run_rsync.assert_called_once()
        self.assertIn(("mkdir", "/data/dir"),
                      [(name, path) for name, path, *_ in self.server.requests])
        self.assertEqual(self.server.connect_calls, 1)


_GETENT_AHOSTS = (
    "192.0.2.7       STREAM nas.local\n"
    "192.0.2.7       DGRAM  \n"
    "192.0.2.7       RAW    \n"
    "2001:db8::7     STREAM \n"
    "2001:db8::7     DGRAM  \n"
    "fe80::7%eth0    STREAM \n"
)


def _getent_result(stdout="", returncode=0):
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr="")


class TestHostResolverFallback(unittest.TestCase):
    """Lookups through the host's getent when this Python's glibc cannot resolve."""

    def setUp(self):
        # Only /usr/bin/getent "exists", so the tests do not depend on the host.
        access = patch("storage.backends.ssh.os.access",
                       side_effect=lambda path, _mode: path == "/usr/bin/getent")
        which = patch("storage.backends.ssh.shutil.which", return_value=None)
        access.start()
        which.start()
        self.addCleanup(access.stop)
        self.addCleanup(which.stop)

    @patch("storage.backends.ssh.subprocess.run")
    def test_addresses_are_stream_lines_in_order_without_duplicates(self, mock_run):
        mock_run.return_value = _getent_result(_GETENT_AHOSTS)
        self.assertEqual(
            ssh_module._host_resolver_addresses("nas.local", 5.0),
            ["192.0.2.7", "2001:db8::7", "fe80::7%eth0"],
        )
        args, kwargs = mock_run.call_args
        self.assertEqual(args[0], ["/usr/bin/getent", "ahosts", "--", "nas.local"])
        self.assertEqual(kwargs["timeout"], 5.0)

    @patch("storage.backends.ssh.subprocess.run")
    def test_unparseable_lines_are_skipped(self, mock_run):
        mock_run.return_value = _getent_result("not-an-ip STREAM x\n\n192.0.2.8 STREAM\n")
        self.assertEqual(ssh_module._host_resolver_addresses("nas.local", 5.0), ["192.0.2.8"])

    @patch("storage.backends.ssh.subprocess.run")
    def test_no_addresses_when_getent_fails_or_times_out(self, mock_run):
        for outcome in (
            _getent_result("", returncode=2),
            subprocess.TimeoutExpired(cmd="getent", timeout=5.0),
            FileNotFoundError("getent"),
        ):
            with self.subTest(outcome=outcome):
                if isinstance(outcome, BaseException):
                    mock_run.side_effect = outcome
                else:
                    mock_run.side_effect = None
                    mock_run.return_value = outcome
                self.assertEqual(ssh_module._host_resolver_addresses("nas.local", 5.0), [])

    @patch("storage.backends.ssh.subprocess.run")
    def test_no_getent_means_no_addresses(self, mock_run):
        with patch("storage.backends.ssh.os.access", return_value=False):
            self.assertEqual(ssh_module._host_resolver_addresses("nas.local", 5.0), [])
        mock_run.assert_not_called()

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_connect_tries_each_address_until_one_answers(self, mock_run, mock_create):
        mock_run.return_value = _getent_result(_GETENT_AHOSTS)
        sock = object()
        mock_create.side_effect = [OSError("unreachable"), sock]
        lookup_error = socket.gaierror(-3, "Temporary failure in name resolution")
        self.assertIs(ssh_module._connect_via_host_resolver("nas.local", 2222, 4.0, lookup_error), sock)
        self.assertEqual(
            [c.args[0] for c in mock_create.call_args_list],
            [("192.0.2.7", 2222), ("2001:db8::7", 2222)],
        )
        # The remainder of the shared 4s deadline.
        self.assertTrue(0 < mock_create.call_args.kwargs["timeout"] <= 4.0)

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_connect_raises_the_last_connect_error_when_none_answers(self, mock_run, mock_create):
        mock_run.return_value = _getent_result(_GETENT_AHOSTS)
        mock_create.side_effect = [
            OSError("first"), OSError("second"), ConnectionRefusedError("third")]
        with self.assertRaises(ConnectionRefusedError):
            ssh_module._connect_via_host_resolver(
                "nas.local", 22, 4.0, socket.gaierror(-3, "lookup"))

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_getent_and_connects_share_one_deadline(self, mock_run, mock_create):
        mock_run.return_value = _getent_result(_GETENT_AHOSTS)
        clock = SimpleNamespace(now=100.0)
        fake_time = SimpleNamespace(monotonic=lambda: clock.now)

        def _getent(*_args, **_kwargs):
            clock.now += 1.0
            return _getent_result(_GETENT_AHOSTS)

        def _timed_out(_address, timeout):
            clock.now += timeout
            raise socket.timeout("timed out")

        mock_run.side_effect = _getent
        mock_create.side_effect = _timed_out
        with patch.object(ssh_module, "time", fake_time):
            with self.assertRaises(socket.timeout):
                ssh_module._connect_via_host_resolver(
                    "nas.local", 22, 4.0, socket.gaierror(-3, "lookup"))
        # getent took 1s of 4; the first address timed out with the other 3;
        # nothing was left for the rest.
        self.assertEqual([c.kwargs["timeout"] for c in mock_create.call_args_list], [3.0])
        self.assertEqual(clock.now, 104.0)

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_deadline_with_addresses_untried_raises_timeout_not_the_last_error(self, mock_run, mock_create):
        mock_run.return_value = _getent_result(_GETENT_AHOSTS)
        clock = SimpleNamespace(now=0.0)

        def _refused_at_deadline(_address, timeout):
            clock.now += timeout
            raise ConnectionRefusedError("refused")

        mock_create.side_effect = _refused_at_deadline
        with patch.object(ssh_module, "time", SimpleNamespace(monotonic=lambda: clock.now)):
            with self.assertRaises(socket.timeout) as caught:
                ssh_module._connect_via_host_resolver(
                    "nas.local", 22, 4.0, socket.gaierror(-3, "lookup"))
        # A refusal from one address must not read as "every address refused".
        self.assertIsInstance(caught.exception.__cause__, ConnectionRefusedError)
        self.assertEqual(mock_create.call_count, 1)

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_getent_using_the_whole_deadline_raises_timeout(self, mock_run, mock_create):
        clock = SimpleNamespace(now=0.0)

        def _slow_getent(*_args, **_kwargs):
            clock.now += 4.0
            return _getent_result(_GETENT_AHOSTS)

        mock_run.side_effect = _slow_getent
        lookup_error = socket.gaierror(-3, "lookup")
        with patch.object(ssh_module, "time", SimpleNamespace(monotonic=lambda: clock.now)):
            with self.assertRaises(socket.timeout) as caught:
                ssh_module._connect_via_host_resolver("nas.local", 22, 4.0, lookup_error)
        mock_create.assert_not_called()
        self.assertIs(caught.exception.__cause__, lookup_error)

    @patch("storage.backends.ssh.subprocess.run")
    def test_undecodable_getent_output_still_parses_addresses(self, mock_run):
        # subprocess decodes with errors="replace"; a replaced name is harmless.
        mock_run.return_value = _getent_result("192.0.2.9 STREAM caf\ufffd.local\n")
        self.assertEqual(ssh_module._host_resolver_addresses("nas.local", 5.0), ["192.0.2.9"])
        self.assertEqual(mock_run.call_args.kwargs["errors"], "replace")

    @patch("storage.backends.ssh.socket.create_connection")
    @patch("storage.backends.ssh.subprocess.run")
    def test_connect_keeps_the_lookup_error_when_getent_finds_nothing(self, mock_run, mock_create):
        mock_run.return_value = _getent_result("", returncode=2)
        lookup_error = socket.gaierror(-2, "Name or service not known")
        with self.assertRaises(socket.gaierror) as caught:
            ssh_module._connect_via_host_resolver("typo.local", 22, 4.0, lookup_error)
        self.assertIs(caught.exception, lookup_error)
        mock_create.assert_not_called()




class _FakeTCPSocket:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class TestSSHBackendHostResolverConnect(_BackendTestCase):

    def _make(self):
        backend = SSHBackend(
            name="ssh0",
            host="nas.local",
            remote_path="/data",
            username="test",
            key_filename="/tmp/id_test",
            port=2222,
            connect_timeout=3.0,
        )
        self.addCleanup(backend.close)
        return backend

    def _fail_lookup_without_sock(self, fail_with_sock=None):
        def error(kwargs):
            if "sock" not in kwargs:
                return socket.gaierror(-3, "Temporary failure in name resolution")
            return fail_with_sock

        self.server.connect_error = error

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_lookup_failure_connects_over_host_resolver_socket(self, mock_fallback):
        self._fail_lookup_without_sock()
        sock = _FakeTCPSocket()
        mock_fallback.return_value = sock
        backend = self._make()

        backend.stat("/x")

        self.assertTrue(backend.is_available())
        self.assertEqual(len(self.server.ssh_clients), 1)
        host, port, timeout, lookup_error = mock_fallback.call_args.args
        self.assertEqual((host, port, timeout), ("nas.local", 2222, 3.0))
        self.assertIsInstance(lookup_error, socket.gaierror)
        calls = self.server.ssh_clients[0].connect_kwargs
        self.assertEqual(len(calls), 2)
        # Same hostname (it names the host key) and settings, plus the socket.
        self.assertIs(calls[1].pop("sock"), sock)
        self.assertEqual(calls[1], calls[0])
        self.assertEqual(calls[1]["hostname"], "nas.local")
        self.assertFalse(sock.closed)

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_getent_runs_once_per_connect_not_per_thread(self, mock_fallback):
        self._fail_lookup_without_sock()
        mock_fallback.side_effect = lambda *_args: _FakeTCPSocket()
        backend = self._make()

        def work(_index):
            for _ in range(5):
                backend.stat("/x")

        self.assertEqual(_run_threads(8, work), [])
        self.assertEqual(mock_fallback.call_count, 1)

        # A reconnect resolves again: addresses are not cached.
        self.server.transport.close()
        backend.stat("/x")
        self.assertEqual(mock_fallback.call_count, 2)

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_handshake_failure_over_fallback_socket_closes_it(self, mock_fallback):
        handshake_error = ssh_module.paramiko.SSHException("banner")
        self._fail_lookup_without_sock(fail_with_sock=handshake_error)
        sock = _FakeTCPSocket()
        mock_fallback.return_value = sock
        backend = self._make()

        with self.assertRaises(ssh_module.paramiko.SSHException):
            backend.stat("/x")
        self.assertTrue(sock.closed)
        self.assertTrue(self.server.ssh_clients[0].closed)
        self.assertFalse(backend.is_available())

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_client_close_error_does_not_hide_handshake_error_or_leak_socket(self, mock_fallback):
        handshake_error = ssh_module.paramiko.SSHException("banner")
        self._fail_lookup_without_sock(fail_with_sock=handshake_error)
        original = self.server.new_ssh_client

        def client_with_failing_close():
            client = original()

            def _close_fails():
                raise RuntimeError("close failed")

            client.close = _close_fails
            return client

        sock = _FakeTCPSocket()
        mock_fallback.return_value = sock
        backend = self._make()

        with patch("storage.backends.ssh.paramiko.SSHClient", client_with_failing_close):
            with self.assertRaises(ssh_module.paramiko.SSHException) as caught:
                backend.stat("/x")
        self.assertIs(caught.exception, handshake_error)
        self.assertTrue(sock.closed)

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_socket_close_error_does_not_hide_handshake_error(self, mock_fallback):
        handshake_error = ssh_module.paramiko.SSHException("banner")
        self._fail_lookup_without_sock(fail_with_sock=handshake_error)
        sock = _FakeTCPSocket()

        def _close_fails():
            raise OSError("close failed")

        sock.close = _close_fails
        mock_fallback.return_value = sock
        backend = self._make()

        with self.assertRaises(ssh_module.paramiko.SSHException) as caught:
            backend.stat("/x")
        self.assertIs(caught.exception, handshake_error)
        self.assertTrue(self.server.ssh_clients[0].closed)

    @patch("storage.backends.ssh._connect_via_host_resolver")
    def test_unresolvable_host_keeps_lookup_error_and_marks_unavailable(self, mock_fallback):
        self._fail_lookup_without_sock()

        def _no_address(_host, _port, _timeout, lookup_error):
            raise lookup_error

        mock_fallback.side_effect = _no_address
        backend = self._make()

        with self.assertRaises(socket.gaierror):
            backend.stat("/x")
        self.assertFalse(backend.is_available())
        self.assertEqual(len(self.server.ssh_clients[0].connect_kwargs), 1)


class TestOpenSSHLifecycle(unittest.TestCase):
    def _backend(self, name="member", registry=None):
        backend = SSHBackend(
            name, "synthetic.invalid", f"/{name}", "synthetic", ssh_transport="openssh",
            transport_registry=registry,
        )
        self.addCleanup(backend.close)
        return backend

    def _warm_session(self, pool, **generation_ops):
        server = _FakeServer()
        server.connect()
        client = server.sftp_factory(server.transport.open_session(timeout=1.0))
        generation = SimpleNamespace(is_active=lambda: True, **generation_ops)
        pool._budget = openssh_pool._Budget(generation, limit=2, idle=client)
        return generation, client

    def test_openssh_checksum_preserves_master_failures_without_downloading(self):
        backend = self._backend()
        with patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
            for failure in (openssh.MasterStartError("master failed to start"),
                            openssh.MasterLost("master went away")):
                with self.subTest(failure=type(failure).__name__), \
                        patch.object(backend._pool, "run_command", side_effect=failure):
                    with self.assertRaises(type(failure)) as caught:
                        backend.get_fast_checksum("/file", allow_download=False)
                    self.assertIs(caught.exception, failure)

    def test_openssh_checksum_preserves_session_disconnect_without_resetting_master(self):
        backend = self._backend()
        pool = backend._pool
        connection = Mock()
        connection.receive.return_value = None
        generation, _ = self._warm_session(pool)
        generation.open_command = lambda *_: openssh.MuxSession(connection, 1, generation)

        with patch.object(pool._master, "reset") as reset, \
                patch.object(backend, "copy_to_local", side_effect=AssertionError("downloaded")):
            with self.assertRaises(openssh.SessionClosed) as caught:
                backend.get_fast_checksum("/file", allow_download=False)

        self.assertTrue(is_connection_error(caught.exception))
        self.assertTrue(pool.is_current(generation))
        reset.assert_not_called()
        connection.close.assert_called_once_with()

    def test_openssh_checksum_keeps_protocol_and_path_failures_distinct(self):
        backend = self._backend()
        for failure in (openssh.MuxProtocolError("unsupported protocol reply"),
                        FileNotFoundError(errno.ENOENT, "path is absent")):
            with self.subTest(failure=type(failure).__name__), \
                    patch.object(backend._pool, "run_command", side_effect=failure):
                with self.assertRaises(ChecksumUnavailable) as caught:
                    backend.get_fast_checksum("/file", allow_download=False)
                self.assertIs(caught.exception.__cause__, failure)

    def test_openssh_master_loss_discards_leased_sftp_client(self):
        backend = self._backend()
        pool = backend._pool
        generation, client = self._warm_session(pool)
        lease = pool.acquire_sftp(1.0, root=backend._root_availability)
        self.assertIs(lease.client, client)
        failure = openssh.MasterLost("master lost while using SFTP")
        with patch.object(pool._master, "reset") as reset:
            pool.release(lease, failure, root=backend._root_availability)
        self.assertTrue(client.closed)
        self.assertIsNone(pool._budget.idle)
        reset.assert_called_once_with(generation)

    def test_openssh_last_root_retries_close_before_registry_can_replace_it(self):
        registry = SSHTransportRegistry()
        first = self._backend("first", registry)
        final = self._backend("final", registry)
        pool = final._pool
        self.assertIs(first._pool, pool)
        close_generation = Mock(side_effect=[openssh.MasterLost("bounded close failed"), None])
        generation, client = self._warm_session(pool, close=close_generation)
        pool._master._generation = generation

        first.close()
        self.assertTrue(final.is_available())
        self.assertFalse(client.closed)
        close_generation.assert_not_called()

        with self.assertRaises(openssh.MasterLost):
            final.close()
        self.assertFalse(final.is_available())
        self.assertTrue(client.closed)
        self.assertIs(pool._master._generation, generation)
        with self.assertRaises(MemberUnavailable):
            self._backend("replacement", registry)
        close_generation.assert_called_once_with()

        final.close()
        self.assertIsNone(pool._master._generation)
        self.assertEqual(close_generation.call_count, 2)
        replacement = self._backend("replacement", registry)
        self.assertIsNot(replacement._pool, pool)
        self.assertTrue(replacement.is_available())


class TestOpenSSHCapacityWait(unittest.TestCase):
    def setUp(self):
        config = SimpleNamespace(
            host="synthetic.invalid", port=22, username="synthetic", key_filename=None,
            connect_timeout=10.0, bulk_capacity_wait_timeout=1.0,
        )
        self.pool = openssh_pool.OpenSSHSessionPool(config)
        self.addCleanup(self.pool.close)
        self.active = True
        generation = SimpleNamespace(is_active=lambda: self.active, attach_options=lambda: [])
        self.budget = openssh_pool._Budget(generation, limit=1, bulk=1)
        self.pool._budget = self.budget
        self.now = 0.0

    def test_standalone_openssh_backend_owns_and_closes_its_pool(self):
        backend = SSHBackend(
            "member", "synthetic.invalid", "/test", "synthetic", ssh_transport="openssh",
        )
        try:
            pool = backend.io_capacity_scope()
            self.assertIsInstance(pool, openssh_pool.OpenSSHSessionPool)
            self.assertIs(backend.push_invalidation_spec().session_pool, pool)
            self.assertTrue(pool.available())
        finally:
            backend.close()
        self.assertFalse(pool.available())

    def test_waiting_interactive_sftp_uses_its_probe_not_bulk_cancellation(self):
        calls = []

        def probe(token, waited, granted=False):
            calls.append((token, waited, granted))
            return "yielded" if waited else None

        def advance_clock(_timeout):
            self.now += 0.25

        with interactive_request(), interactive_wait_cancellation(probe), \
                capacity_wait_cancellation(lambda: self.fail("bulk probe called by SFTP reader")), \
                patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=advance_clock) as wait:
            with self.assertRaisesRegex(BulkCapacityCancelled, "yielded"):
                self.pool.acquire_sftp(1.0)

        wait.assert_called_once()
        token = calls[0][0]
        self.assertEqual(calls, [(token, 0.0, False), (token, 0.25, False)])
        self.assertFalse(self.pool._waiters["interactive"])

    def test_interactive_sftp_reports_full_budget_at_capacity_deadline(self):
        calls = []

        def probe(token, waited, granted=False):
            calls.append((token, waited, granted))
            if waited >= self.pool.connect_timeout:
                return "budget spent"
            # Time outside Condition.wait must not count as channel waiting.
            self.now += 4.0
            return None

        def advance_clock(_timeout):
            self.now += 0.25

        with interactive_request(), interactive_wait_cancellation(probe), \
                patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=advance_clock):
            with self.assertRaisesRegex(BulkCapacityCancelled, "budget spent"):
                self.pool.acquire_sftp(1.0)

        token = calls[0][0]
        self.assertEqual(calls, [(token, 0.0, False), (token, 0.25, False),
                                 (token, 0.5, False), (token, 10.0, False)])
        self.assertFalse(self.pool._waiters["interactive"])

    def test_interactive_sftp_grant_reports_measured_wait_and_reuses_warm_session(self):
        server = _FakeServer()
        server.connect()
        client = server.sftp_factory(server.transport.open_session(timeout=1.0))
        self.budget.idle = client
        calls = []

        def probe(token, waited, granted=False):
            calls.append((token, waited, granted, self.budget.interactive))
            if granted:
                raise RuntimeError("grant report failed")

        def release_slot(_timeout):
            self.now += 0.25
            self.budget.bulk = 0

        with interactive_request(), interactive_wait_cancellation(probe), \
                patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=release_slot) as wait:
            lease = self.pool.acquire_sftp(1.0)
            self.assertIs(lease.client, client)
            self.pool.release(lease)
            # With the cached channel immediately available there is no wait callback.
            lease = self.pool.acquire_sftp(1.0)
            self.assertIs(lease.client, client)
            self.pool.release(lease)

        wait.assert_called_once()
        token = calls[0][0]
        self.assertEqual(calls, [(token, 0.0, False, 0), (token, 0.25, True, 1)])
        self.assertEqual(self.budget.interactive, 0)
        self.assertIs(self.budget.idle, client)
        self.assertFalse(client.closed)

    def _assert_admission_checks_after_open(self, *, command, replace_generation):
        root = RootAvailability("first")
        other = RootAvailability("second")
        self.budget.bulk = 0
        generation = self.budget.generation
        opening = threading.Event()
        resume = threading.Event()
        command_closed = threading.Event()

        if command:
            channel = SimpleNamespace(close=command_closed.set)
        else:
            server = _FakeServer()
            server.connect()
            channel = server.sftp_factory(server.transport.open_session(timeout=1.0))

        def open_session(*_args):
            opening.set()
            self.assertTrue(resume.wait(3), "test did not release the physical open")
            return channel

        def acquire():
            if command:
                with self.pool.command("synthetic", 0, 1, 2, root=root):
                    return
            lease = self.pool.acquire_sftp(1.0, root=root)
            self.pool.release(lease)

        generation.open_command = generation.open_sftp = open_session
        replacement = openssh_pool._Budget(SimpleNamespace(is_active=lambda: True), limit=1)
        with patch.object(self.pool._master, "reset") as reset:
            worker = _InThread(acquire)
            try:
                self.assertTrue(opening.wait(3), "physical open did not start")
                if replace_generation:
                    with self.pool._cond:
                        self.pool._budget = replacement
                else:
                    self.pool.close_root(root)
            finally:
                resume.set()
                self.assertTrue(worker.join(3), "physical open did not finish")
            if replace_generation:
                self.assertIsInstance(worker.error, openssh_pool.MasterLost)
                reset.assert_called_once_with(generation)
                self.assertIs(self.pool._budget, replacement)
            else:
                self.assertIsInstance(worker.error, MemberUnavailable)
                reset.assert_not_called()
                self.assertTrue(self.pool.available(other))

        self.assertTrue(command_closed.is_set() if command else channel.closed)
        self.assertEqual(self.budget.bulk, 0)
        self.assertFalse(self.pool._held)

    def test_closing_root_during_openssh_sftp_open_refuses_lease(self):
        self._assert_admission_checks_after_open(command=False, replace_generation=False)

    def test_replacing_generation_during_openssh_sftp_open_refuses_lease(self):
        self._assert_admission_checks_after_open(command=False, replace_generation=True)

    def test_closing_root_during_openssh_exec_open_refuses_session(self):
        self._assert_admission_checks_after_open(command=True, replace_generation=False)

    def test_replacing_generation_during_openssh_exec_open_refuses_session(self):
        self._assert_admission_checks_after_open(command=True, replace_generation=True)

    def test_bulk_exec_admission_has_a_finite_deadline_without_bulk_transfer_timeout(self):
        self.pool.capacity_wait = None

        def expire(_timeout):
            self.assertEqual(0.0, self.now, "exec waited past its admission deadline")
            self.now = 60.01

        with patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=expire) as wait:
            with self.assertRaises(MemberUnavailable):
                self.pool.run_command("synthetic", timeout=1.0)

        wait.assert_called_once()
        self.assertFalse(self.pool._waiters["bulk"])

    def test_bulk_exec_execution_deadline_is_separate_from_admission(self):
        self.budget.bulk = 0
        late_session_closed = threading.Event()

        def open_session(*_args):
            self.now += 10.0
            return SimpleNamespace(close=late_session_closed.set)

        def run_open_command(open_command, cmd, remaining):
            with open_command(cmd, 0, 1, 2):
                self.assertEqual(1.0, remaining())
                self.now += 1.01
                return remaining()

        self.budget.generation.open_command = open_session
        with patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(openssh_pool, "run_mux_command", side_effect=run_open_command):
            with self.assertRaises(CommandTimeout):
                self.pool.run_command("synthetic", timeout=1.0)

        self.assertTrue(late_session_closed.is_set())
        self.assertEqual(self.budget.bulk, 0)

    def test_expired_bulk_waiter_cannot_take_slot_released_after_deadline(self):
        def release_after_deadline(_timeout):
            self.now = 1.01
            self.budget.bulk = 0

        with patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=release_after_deadline) as wait:
            with self.assertRaises(BulkCapacityTimeout), self.pool.rsync_options():
                self.fail("an expired waiter took a newly released session")
        wait.assert_called_once()
        self.assertFalse(self.pool._waiters["bulk"])

    def test_old_capacity_waiter_does_not_start_a_new_generation(self):
        def lose_generation(_timeout):
            self.now = 0.5
            self.active = False

        with patch.object(openssh_pool, "time", SimpleNamespace(monotonic=lambda: self.now)), \
                patch.object(self.pool._cond, "wait", side_effect=lose_generation), \
                patch.object(self.pool, "_prepare", side_effect=AssertionError("unexpected reconnect")):
            with self.assertRaises(MemberUnavailable), self.pool.rsync_options():
                self.fail("an old waiter took a replacement session")
        self.assertFalse(self.pool._waiters["bulk"])


if __name__ == "__main__":
    unittest.main()

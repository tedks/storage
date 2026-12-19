"""
FUSE filesystem implementation for Storage

Main filesystem layer that provides:
- Read path: local cache → remote backends → recomputation
- Write path: local cache first → background sync to backends
- LRU cache management
- N-way replication
"""

import dataclasses
import os
import errno
import stat
import threading
import logging
import fcntl
import time
import hashlib
import math
import yaml
import json
import concurrent.futures
import contextlib
import ctypes
import resource
import secrets
import signal
from contextvars import ContextVar
from dataclasses import dataclass, field
import fuse as fusepy
from fuse import FUSE as _FusePyFUSE, FuseOSError, Operations
from pathlib import Path
from typing import Callable, Dict, Optional, Set, List, Tuple

from .backends.base import (
    Backend, ChecksumUnavailable, capacity_wait_cancellation,
    interactive_request, member_generation, member_read_handle_stats,
)
from .backends.local import rename_noreplace
from .backends.rsync import RsyncBackend
from .backends.ssh_mux import close_shared_control_sockets
from .backends.ssh_pool import (
    BulkCapacityCancelled, BulkCapacityTimeout, is_connection_error, member_failure_errno,
)
from .cache import PARTIAL_SUFFIX, RETIRED_REFRESH_PREFIX, CacheFetch, CacheManager
from .control import canonical_mountpoint
from .desktop_additions import DESKTOP_GENERATION_XATTR
from .foreground_admission import AdmissionClosed, ForegroundAdmission, validate_cap
from .locks import NamespaceLock, PathLocks, UploadLocks
from .cache_metadata import (
    MEMBER_ATTRS_XATTR, MEMBER_STAT_XATTR as CACHE_MEMBER_STAT_XATTR,
    PREFIX_XATTR, STALE_LAST_GOOD_XATTR, STALE_READ_DENIED, XATTR_CACHE_METADATA_NAME,
    _member_mtime_ns, cache_identity, forget_cached_member_fields,
    imported_mode_denies, imported_mode_denies_write, read_member_baselines,
    record_native_attributes, regular_file_stat,
    restrict_cached_member_write, scan_cache_entries, streaming_prefix_source,
)
from .file_config import FileConfig, get_inherited_config
from .models import FileLocation, FileMetadata, StreamingKeepAfterClose, SyncStatus
from .state import StateManager
from .replication import ReplicationManager
from .sync import SyncManager
from .sync_tasks import DirOperation
from .recompute import RecomputeEngine
from .checksum_queue import DEFAULT_CHECKSUM_REVERIFY_INTERVAL, MemberHashQueues
from .checksums import ChecksumBasis, ChecksumRecord
from .member_repairs import CARRIER_DIR, is_carrier_path
from .pathing import ResolvedPath, resolve_path
from .links import LinkRefused, intermediate_paths, link_checksum, resolve_link_target
from .namespace import DEFAULT_LISTING_MAX_STALE, NamespaceService
from .streaming import (
    LINK_UNSUPPORTED, PrefetchSession, StreamingOpen, StreamingReadManager, StreamSource,
    StreamSourceError,
)
from .streaming_settings import DEFAULT_STREAMING_READ_AHEAD_WINDOW


class _MemberProbeDenied(PermissionError):
    """A member-only discovery probe refused access to the source."""


def _full_fill_errno(exc: BaseException) -> int:
    """The errno an open gets when its full fill raises."""
    if isinstance(exc, BulkCapacityTimeout):
        return errno.EAGAIN
    if isinstance(exc, (FuseOSError, OSError)) and exc.errno:
        return exc.errno
    if isinstance(exc, ConnectionError):
        return errno.EHOSTUNREACH
    return errno.EIO


@dataclass
class FDEntry:
    """Bookkeeping record for an opened file descriptor."""

    virtual_path: str
    cache_path: Path
    real_fd: int
    flags: int
    backend_name: Optional[str]
    canonical_path: str
    prefetch_session: Optional[PrefetchSession] = None
    # A conflict view descriptor's cached inode: with cache_path, the key of
    # the view's pending content change (StorageFS._mark_view_changed).
    view_ino: Optional[int] = None
    # The pending generation of this descriptor's latest change to the view
    # (a write, ftruncate, an O_TRUNC open or a create), until a close sends
    # or keeps it: a refusal of that change is reported to this
    # descriptor's close (flush), not to another's.
    view_contributed: Optional[int] = None
    # Another descriptor's close kept this one's change off its member for
    # an open repair: this descriptor's flush reports EBUSY.
    view_refused: bool = False



@dataclass(frozen=True)
class ReadAuthority:
    backend: Backend
    path: str
    device: int
    observed_at: float
    generation: tuple


@dataclass
class MemberCheck:
    """What is known about a cached file's members, and since when.

    cache_identity is the cache file's (st_ino, st_size, st_mtime_ns) when the
    check was recorded; a check whose identity no longer matches the file
    describes some earlier copy. members maps a member name to its
    (st_size, st_mtime) when the cache file was known to match it: the
    baseline a later check compares against. verified_at is time.monotonic()
    of the last check (or fetch).
    """

    cache_identity: Tuple[int, int, int]
    verified_at: float
    members: Dict[str, Tuple[int, float]] = field(default_factory=dict)
    # A listing verifies from its observation time, which predates commit.
    # Record that publication separately so it satisfies the explicit refresh.
    verified_refresh_at: Optional[float] = None
    mtime_ns: Dict[str, int] = field(default_factory=dict)
    read_authority: Optional[ReadAuthority] = None


@dataclass
class StaleWitness:
    """An O_PATH reference to the inode being checked and its unwritten restrictions."""

    fd: int
    key: Tuple[int, int]
    checks: int = 0
    mark: Optional[bytes] = None
    write_denied: bool = False
    mark_revision: int = 0
    discarded_marks: tuple[bytes, ...] = ()


@dataclass
class PrefixRefill:
    source: str
    witness: StaleWitness
    read_denied: bool = False
    saved_path: Optional[Path] = None


@dataclass(frozen=True)
class StaleDiscard:
    witness: StaleWitness
    mark_revision: int
    marks: tuple[bytes, ...]


@dataclass
class PendingValidation:
    removal_only: bool
    refresh_at: Optional[float]
    cancelled: threading.Event = field(default_factory=threading.Event)
    follow_up: Optional[bool] = None  # True checks absence only, False includes content.


class StorageFS(Operations):
    """
    Storage FUSE filesystem

    Implements a filesystem that multiplexes over multiple backing filesystems
    with local caching, replication, and background sync.
    """

    CHECKSUM_XATTR = "user.storage.checksums"
    # On a directory: setting it hashes the directory's same-size names on
    # several members again; reading it reports how far that has got
    # (storage conflicts --verify). Not listed by listxattr.
    VERIFY_XATTR = "user.storage.verify"
    # How long destroy() waits for an in-flight post-crash sweep.
    SWEEP_JOIN_TIMEOUT = 60.0
    _STALE_WITNESS_LIMIT = 64
    CACHE_STATE_XATTR = "user.storage.cache"
    CACHE_METADATA_XATTR = XATTR_CACHE_METADATA_NAME
    _STUB_XATTR = "user.storage.stub"
    _PARTIAL_SUFFIX = PARTIAL_SUFFIX
    _STREAM_STATE_XATTR = "user.storage.stream"
    # Member baselines for revalidation on open (see _store_member_check).
    MEMBER_STAT_XATTR = CACHE_MEMBER_STAT_XATTR
    # Internal artifacts that should be hidden from readdir listings.
    # Entries matching these exactly are filtered, plus anything ending
    # with _PARTIAL_SUFFIX.
    _HIDDEN_NAMES = frozenset({
        ".storage.rsync-tmp",      # rsync --partial-dir scratch directory
        ".storage.control.sock",   # FUSE control socket
        CARRIER_DIR,               # member-rename repair records
    })
    _HIDDEN_PREFIXES = (
        ".storage.mount.",         # mount lock files (.storage.mount.*.lock)
    )

    @classmethod
    def _is_hidden_entry(cls, name: str) -> bool:
        """Return True if name is an internal artifact that should be hidden from listings."""
        if name in cls._HIDDEN_NAMES:
            return True
        if name.endswith(cls._PARTIAL_SUFFIX):
            return True
        for prefix in cls._HIDDEN_PREFIXES:
            if name.startswith(prefix):
                return True
        return False

    # Operations that never wait for foreground admission. init and destroy
    # bracket the loop. release and releasedir end a descriptor that an
    # admitted open made: they must run exactly once even after the gate
    # closes (a member-copy close uploads, a canonical close queues its
    # sync), so they are neither queued nor cancelled, and not counted.
    # flush does work (StorageFS.flush reports a conflict-view write that a
    # member repair now refuses), so it is admitted as demand, like fsync
    # (CTO STORAGE-QUEUE-0645): close(2), which sends it synchronously, can
    # wait for a demand slot. release still never waits.
    _ADMISSION_EXEMPT = frozenset({"init", "destroy", "release", "releasedir"})
    _METADATA_OPS = frozenset({
        "getattr", "opendir", "readdir", "access", "readlink",
        "getxattr", "listxattr", "statfs",
    })
    _DEMAND_OPS = frozenset({"read", "write", "fsync", "flush"})
    # Without hard_remove, libfuse 2 renames a file unlinked while open to
    # .fuse_hidden<16 hex> and, at its last close, unlinks that name from
    # inside the RELEASE request (fuse_do_release). Every unlink, that one
    # included, is admitted as ordinary and counted (CTO ruling
    # STORAGE-180-HIDDEN-B), so the last close of a file unlinked while
    # open can wait for an ordinary slot.

    def __call__(self, op, *args):
        # getattr: subclasses and test probes may skip __init__ (one in
        # test_ssh_backend does); with no gate they keep master's dispatch.
        gate = getattr(self, "_foreground_admission", None)
        if gate is None or op in self._ADMISSION_EXEMPT:
            # Every FUSE operation has a caller waiting on it: members with a
            # connection pool serve it from the channel kept for that.
            with interactive_request():
                return super().__call__(op, *args)
        try:
            # A queued callback waits for its slot even when its native
            # request was interrupted or the session exited (CTO ruling
            # STORAGE-180-ESC-I1-C). One libfuse request can make several
            # callbacks (a rename onto an open target hides the target
            # first; mkdir and create look the new entry up after it is
            # made), so cancelling a later one would report EINTR for a
            # request whose earlier step already happened. Uncapped, none
            # of them is cancelled either. Only an explicit close() (destroy,
            # or a direct caller) cancels waiters.
            with gate.admit(self._foreground_class(op, args)):
                with interactive_request():
                    return super().__call__(op, *args)
        except AdmissionClosed as exc:
            # Raised only while waiting to enter (no callback raises it):
            # the callback never ran, so nothing it would have done happened.
            raise FuseOSError(errno.EINTR) from exc

    def _foreground_class(self, op: str, args: tuple) -> str:
        """The admission class, fixed before the callback runs.

        A callback keeps this class to the end, even if it turns out to do
        other work (a cached open whose revalidation refetches keeps its
        demand slot and its path lock). Classification only schedules: it
        never changes what the callback does or returns.
        """
        if op in self._METADATA_OPS:
            return "metadata"
        if op == "read" and len(args) >= 4:
            # A read on a streaming descriptor may wait on member range
            # fetches; it is ordinary, so it cannot hold the demand reserve
            # that reads of cached bytes rely on. _fd_lock is held only over
            # the descriptor table and local cache-file calls, never member
            # I/O, so this lookup before admission stays short.
            with self._fd_lock:
                entry = self._fd_map.get(args[3])
            if entry is not None and entry.prefetch_session is not None:
                return "ordinary"
        if op in self._DEMAND_OPS:
            return "demand"
        # An open whose cache file exists serves a read from local bytes in
        # the common case; a cold open copies the whole file. This runs
        # before admission, unbounded: one local lstat, no member, no lock.
        # It uses the raw path, as _open's cache lookup does (get_cache_path
        # of the requested path); a member-copy name has no cache file of
        # its own and is ordinary.
        # Metadata writes (setxattr, removexattr, chmod, utimens) are
        # changes, not reads, and stay ordinary.
        if op == "open" and args:
            try:
                if self.cache_manager.is_cached(args[0]):
                    return "demand"
            except Exception:  # noqa: BLE001 - the callback reports its own error
                pass
        return "ordinary"

    def __init__(self, cache_root: Path, state_db: Path, backends: Dict[str, Backend],
                 cache_size: int, num_sync_workers: int = 2, start_sync: bool = True,
                 streaming_reads: bool = False, streaming_chunk_size: int = 1024 * 1024,
                 readdir_ttl: Optional[float] = None,
                 enable_watchers: bool = False,
                 streaming_keep_after_close: Optional[StreamingKeepAfterClose] = None,
                 revalidate_after: float = 60.0,
                 listing_max_stale: float = DEFAULT_LISTING_MAX_STALE,
                 checksum_reverify_interval: float = DEFAULT_CHECKSUM_REVERIFY_INTERVAL,
                 bulk_cold_copies: bool = False,
                 max_foreground_operations: Optional[int] = None,
                 max_sync_workers: Optional[int] = None,
                 max_download_workers: Optional[int] = None,
                 mountpoint: Optional[str] = None,
                 streaming_read_ahead_window: int = DEFAULT_STREAMING_READ_AHEAD_WINDOW,
                 progressive_listings: bool = False,
                 desktop_mountpoint: Optional[Path] = None):
        """
        Initialize Storage filesystem

        Args:
            cache_root: Root directory for local cache
            state_db: Path to SQLite state database
            backends: Dictionary of backend name -> Backend instance
            cache_size: Maximum cache size in bytes
            num_sync_workers: Number of background sync worker threads
            max_sync_workers: Optional upper limit for demand-driven sync workers
            streaming_reads: Enable uncached range streaming + background prefetch
            max_download_workers: Ceiling for adaptive streaming download workers
            mountpoint: Where this filesystem is mounted; reported by the
                control socket, as canonical_mountpoint gives it, so a client
                can refuse another mount's socket. None when not mounted
            streaming_chunk_size: Unit of background read-ahead (foreground
                reads fetch only what the reader asked for); read-ahead
                starts once readers have read one chunk
            streaming_keep_after_close: When read-ahead outlives the last
                close of a streaming session; None for the default
            streaming_read_ahead_window: Maximum bytes beyond a read span
                to prefetch before it qualifies for retention
            readdir_ttl: Seconds a directory listing is fresh: it answers
                         readdir, getattr of its entries and lookups of
                         names it lacks without asking a member. None
                         follows revalidate_after. Ignored when watchers
                         cover every member (listings then stay until
                         invalidated).
            enable_watchers: Use push-based cache invalidation via inotifywait
                             on SSH backends instead of TTL polling. When True,
                             readdir_ttl is ignored and directory listings are
                             only invalidated by remote change events. Requires
                             inotify-tools on the remote host.
            revalidate_after: Seconds after which opening a CLEAN cached
                file stats the member holding it, and refetches it if the
                member's copy changed (0: every open)
            listing_max_stale: Seconds after which a listing past its fresh
                window is no longer served while a background refresh
                runs, but replaced by listing every member at once
            checksum_reverify_interval: Seconds between re-verifications
                of persisted member hashes: each interval, every member
                whose hash worker is idle hashes again the one file whose
                persisted hash was checked longest ago (and over
                CHECKSUM_REVERIFY_MIN_AGE ago); 0 turns it off
            bulk_cold_copies: Use bulk member admission for whole-file copies
                when the mount runs threaded FUSE callbacks. Off for direct
                construction and the default single-threaded mount.
            max_foreground_operations: Cap on admitted FUSE callbacks
                (foreground_admission.py); None, the default, admits
                every callback at once as before.
        """
        # Validate first: a rejected cap has no side effects.
        self._foreground_admission = (
            ForegroundAdmission(max_foreground_operations)
            if max_foreground_operations is not None else None
        )
        self.state_manager = StateManager(str(state_db))
        # Eviction hints never outlive the process that set them (see
        # StateManager.reset_cache_absent). Clearing a mark is always safe:
        # it only costs a rescan of that row, whoever else uses the index.
        self.state_manager.reset_cache_absent()
        self.cache_manager = CacheManager(
            cache_root, self.state_manager, cache_size,
            bulk_cold_copies=bulk_cold_copies,
        )
        self.cache_manager.descriptor_guard = self._eviction_descriptor_guard
        self.cache_manager.eviction_descriptors = self._eviction_descriptors
        # Before any worker, eviction or FUSE request (docs/member-rename-repairs.md).
        self.cache_manager.recover_views(list(backends))
        self.replication_manager = ReplicationManager(self.state_manager, backends)
        self.backends = backends

        self.logger = logging.getLogger(__name__)

        # File descriptor tracking
        self._fd_counter = 0
        self._fd_map: Dict[int, FDEntry] = {}
        self._fd_lock = threading.Lock()
        # Popped descriptors still count for refresh until the real close.
        self._closing_refresh_inodes: Dict[int, Tuple[int, int]] = {}
        # Canonical paths whose named copy an open is refreshing in place
        # (under _fd_lock): pinned against eviction (_descriptor_guard).
        self._refreshing: Set[str] = set()

        # The outer locks for a multithreaded FUSE loop; storage/locks.py
        # has the full lock order. Under nothreads they are never contended.
        self._namespace_lock = NamespaceLock()
        self._path_locks = PathLocks()
        # Held by a sync upload; rename and unlink wait for it (locks.py).
        self._upload_locks = UploadLocks()

        # Revalidation on open, keyed by canonical path (see
        # _revalidate_cached_file). Check times are in memory only: after a
        # restart every cached file is checked at its first open; baselines
        # also live in a cache-file xattr. _member_checks_lock is a leaf:
        # nothing is taken under it, though it is held across local
        # getxattr/setxattr calls, and eviction takes it while holding the
        # cache, index and descriptor locks.
        self._revalidate_after = max(0.0, float(revalidate_after))
        self._member_checks: Dict[str, MemberCheck] = {}
        # (device, inode) is valid here only while the O_PATH fd is held.
        self._stale_witnesses: Dict[Tuple[int, int], StaleWitness] = {}
        self._member_checks_lock = threading.Lock()
        self._member_read_denial: ContextVar[Optional[Callable[[str], None]]] = ContextVar(
            "member_read_denial", default=None,
        )
        self._pending_validations: Dict[str, PendingValidation] = {}
        self._deferred_validations: Dict[str, bool] = {}  # path -> removal_only
        self._validation_commit_lock = threading.Lock()
        self._experimental_reader_direct_io = False
        self._validation_executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="cache-validate",
        )
        # Members whose failed revalidation has been logged; cleared by the
        # member's next successful stat, so an outage is logged once.
        # Deliberately unlocked: with fuse_threads a race costs at most a
        # duplicate or missed log line.
        self._revalidate_outages: Set[str] = set()
        # A check that found a change pins the refetch to the member it
        # checked (read by _select_backend_for_read, dropped when open()
        # ends). If that member is gone by then and another supplies the
        # bytes, its name is kept in _recheck so its next check refetches
        # again instead of adopting the change as a baseline. Both under
        # _member_checks_lock.
        self._refetch_pins: Dict[str, Backend] = {}
        self._recheck: Dict[str, Set[str]] = {}
        # Cached copies a revalidation found changed and left named while
        # the open refetches them in place: canonical path -> the copy's
        # cache identity and restriction witness. Under the path's lock.
        self._refresh_pending: Dict[str, Tuple[tuple, StaleWitness]] = {}
        # Conflict views whose cached copy has content not yet sent to its
        # member: (cache path, st_ino) -> generation, under _fd_lock. See
        # _mark_view_changed.
        self._view_pending: Dict[Tuple[str, int], int] = {}
        # Paths whose holders were all unavailable at the last open past the
        # age: (monotonic time, holder names). Later opens skip the index
        # queries until one of those holders answers again or the age
        # passes. Under _member_checks_lock.
        self._revalidate_unreachable: Dict[str, Tuple[float, Tuple[str, ...]]] = {}
        # The stat and observation time that found the change. Keep them
        # with the pin so the refetch needn't stat the member again.
        # Same lifetime as the pin (dropped when open() ends).
        self._pinned_stats: Dict[str, Tuple[Backend, os.stat_result, float]] = {}

        # Background sync manager
        self.sync_manager = SyncManager(
            self.state_manager,
            self.cache_manager,
            self.replication_manager,
            num_workers=num_sync_workers,
            max_workers=max_sync_workers,
            should_sync_path_cb=self._should_sync_path,
            member_written_cb=self._record_member_written,
            upload_guard=self._upload_locks.hold_for_upload,
            path_guard=self._path_locked,
        )
        self._sync_started = False
        if start_sync:
            self.sync_manager.start()
            self._sync_started = True
        # Set by mount_storage. A clean unmount blanks the pid in it; a pid
        # still there at the next mount means this session did not finish.
        self.mount_lock_file = None
        # True from mount until sweep_stale_cache_metadata has completed
        # after an unclean shutdown. While True the pid stays in the lock
        # file, so an interrupted sweep is rerun by the next mount.
        self._sweep_pending = False
        self._sweep_thread: Optional[threading.Thread] = None

        # Recomputation engine
        self.recompute_engine = RecomputeEngine(self.state_manager)

        # Directory listing cache (per directory, per backend) for fallback when backend unavailable
        self._dir_cache: Dict[str, Dict[str, Set[str]]] = {}
        self._dir_cache_lock = threading.Lock()
        self._readdir_snapshot: Dict[str, Tuple[float, List[str]]] = {}

        # Invalidation strategy: push-based (watchers) or pull-based (TTL).
        # When watchers are enabled AND all storage members expose push
        # invalidation, TTL is infinite — only watcher callbacks invalidate
        # snapshots. If any member lacks that capability, TTL stays as fallback.
        self._enable_watchers = enable_watchers
        self._watchers = []
        all_watchable = backends and all(
            not b.requires_pull_revalidation() for b in backends.values()
        )
        if enable_watchers and all_watchable:
            self._readdir_snapshot_ttl = float('inf')
        else:
            # Watchers off, or a mixed mount (push invalidation for capable
            # members, the fresh window for the rest).
            self._readdir_snapshot_ttl = listing_fresh_window(readdir_ttl, revalidate_after)

        # Per-backend checksum index used for conflict surfacing
        self._checksum_lock = threading.RLock()
        self._checksum_records: Dict[tuple, ChecksumRecord] = {}
        self._checksum_tasks: Dict[tuple, concurrent.futures.Future] = {}
        # One low-priority worker per member, newest first, bounded (see
        # checksum_queue); threads start on first use, after the fork.
        self._checksum_queues = MemberHashQueues(logger=self.logger)
        # Re-verification of persisted hashes (_reverify_tick), on a thread
        # started by init(), after the daemonizing fork.
        # Clamped to what Event.wait accepts.
        self._checksum_reverify_interval = min(max(0.0, float(checksum_reverify_interval)),
                                               threading.TIMEOUT_MAX)
        # {member: {path: monotonic time}}: rows a re-verification could not
        # settle, skipped until then (_settle_reverify). Under _checksum_lock.
        self._reverify_skipped: Dict[str, Dict[str, float]] = {}
        # (path, member or None, subtree): persisted rows a failed write may
        # have left describing an older file; never loaded this mount.
        # Under _checksum_lock.
        self._persisted_refused: Set[Tuple[str, Optional[str], bool]] = set()
        # {dir: {name: members}} queued by the dir's last forced
        # verification (_force_verify). Under _checksum_lock.
        self._verify_results: Dict[str, Dict[str, List[str]]] = {}
        self._reverify_stop = threading.Event()
        # Set first thing in destroy(): a hash that ends because the unmount
        # cancelled or closed its member says nothing about the persisted row.
        self._destroying = threading.Event()
        self._reverify_thread: Optional[threading.Thread] = None

        self.namespace = NamespaceService(
            backends=self.backends,
            cache_manager=self.cache_manager,
            state_manager=self.state_manager,
            sync_manager=self.sync_manager,
            logger=self.logger,
            resolve_path=lambda path: self._resolve_path(path),
            schedule_checksum_task=lambda backend, path, basis=None, **kw: self._schedule_checksum_task(
                backend, path, basis, **kw
            ),
            partial_suffix=self._PARTIAL_SUFFIX,
            is_hidden_entry=self._is_hidden_entry,
            dir_cache=self._dir_cache,
            dir_cache_lock=self._dir_cache_lock,
            readdir_snapshot=self._readdir_snapshot,
            readdir_snapshot_ttl=self._readdir_snapshot_ttl,
            checksum_records=self._checksum_records,
            checksum_lock=self._checksum_lock,
            listing_max_stale=max(0.0, float(listing_max_stale)),
            progressive_listings=progressive_listings,
            desktop_mountpoint=desktop_mountpoint,
            # Finite even with watchers (an infinite fresh window): see
            # NamespaceService.negative_window.
            negative_window=listing_fresh_window(readdir_ttl, revalidate_after),
        )
        self.cache_manager.forget_listed_attrs = self._forget_cached_copy_attrs
        self.cache_manager.unlinked_inode = self._reap_stale_inode
        self.cache_manager.refresh_descriptor_guard = self._refresh_descriptor_guard
        self.cache_manager.replace_checksum_guard = self._replace_checksum_guard
        self.cache_manager.path_guard = self._try_path_locked

        self._streaming_manager = StreamingReadManager(
            cache_manager=self.cache_manager,
            state_manager=self.state_manager,
            logger=self.logger,
            get_config=self._get_config,
            select_stream_source=self._select_stream_source,
            is_unindexed_prefix=self._is_unindexed_prefix,
            streaming_reads=streaming_reads,
            streaming_chunk_size=streaming_chunk_size,
            max_download_workers=max_download_workers,
            mountpoint=mountpoint,
            keep_after_close=streaming_keep_after_close,
            read_ahead_window=streaming_read_ahead_window,
            on_finalized=lambda session: self._record_fetched(
                session.canonical_path, session.final_cache_path, session.backend,
                session.confirmed_stat if session.confirmed_stat is not None
                else session.member_stat, session.member_observed_at,
                read_verified=session.file_size > 0 and session.confirmed_stat is not None,
            ),
            partial_suffix=self._PARTIAL_SUFFIX,
            stream_state_xattr=self._STREAM_STATE_XATTR,
            poll_desktop_additions=(self.namespace.poll_desktop_additions
                                    if desktop_mountpoint is not None else None),
            refresh_desktop_directory=(self.namespace.refresh_desktop_directory
                                       if desktop_mountpoint is not None else None),
        )
        self._streaming_reads = self._streaming_manager.streaming_reads
        self._streaming_chunk_size = self._streaming_manager.chunk_size
        self._prefetch_sessions = self._streaming_manager.prefetch_sessions
        self._prefetch_sessions_lock = self._streaming_manager.prefetch_sessions_lock

        self._cleanup_stale_partials()

    def init(self, path):
        """
        FUSE init hook (runs after mount, post-fork in background mode).

        Args:
            path: Mount path provided by FUSE (unused in this implementation).
        """
        if self.namespace.desktop_additions is not None:
            # Stamp the active generation after FUSE's mount/fork, before
            # making it visible through the control socket.
            self.namespace.desktop_additions.started_us = time.monotonic_ns() // 1000
        self._streaming_manager.init()

        if not self._sync_started:
            self.sync_manager.start()
            self._sync_started = True

        # Threads started before FUSE() do not survive the daemonizing fork
        # in background mode, so the sweep starts here, like the workers.
        if self._sweep_pending and self._sweep_thread is None:
            self._sweep_thread = threading.Thread(
                target=self._run_stale_sweep, name="stale-cache-sweep", daemon=True,
            )
            self._sweep_thread.start()

        if self._enable_watchers and not self._watchers:
            self._start_watchers()

        if self._checksum_reverify_interval > 0 and self._reverify_thread is None:
            self._reverify_thread = threading.Thread(
                target=self._run_reverify, name="checksum-reverify", daemon=True,
            )
            self._reverify_thread.start()

    def _get_config(self, virtual_path: str) -> FileConfig:
        """Get configuration for a file"""
        cache_path = self.cache_manager.get_cache_path(virtual_path)
        return get_inherited_config(cache_path)

    @contextlib.contextmanager
    def _path_locked(self, *paths: str):
        """Hold the namespace lock shared and the given canonical paths' locks."""
        with self._namespace_lock.shared(), self._path_locks.hold(*paths):
            yield

    @contextlib.contextmanager
    def _try_path_locked(self, canonical_path: str):
        """Yield whether both outer locks were taken for the path without waiting.

        For eviction, which runs under the cache lock (inside the outer
        locks' order) and so must skip a busy path rather than wait.
        """
        with self._namespace_lock.try_shared() as shared:
            if not shared:
                yield False
                return
            with self._path_locks.try_hold(canonical_path) as held:
                yield held

    @contextlib.contextmanager
    def _descriptor_guard(self, virtual_path: str, *, include_prefetch: bool = False):
        """Hold _fd_lock and yield whether a descriptor is open on the path.

        Eviction stats and unlinks the cache file inside this, so no open()
        can slip a descriptor onto the file in between: open() takes
        _fd_lock across its os.open and registration. Nothing under
        _fd_lock takes the index or cache lock: every other _fd_lock section
        touches only the descriptor table and raw fd calls, and
        _invalidate_file_cache nests its _fd_lock section inside the index
        lock and takes the cache lock only after releasing both. So the
        order cache lock, index lock, _fd_lock has no inversion.
        """
        with self._fd_lock:
            # A copy being refreshed in place is the fallback until the
            # refresh decides; the refresh's own reservation must not evict
            # it (eviction treats it as open).
            yield virtual_path in self.__dict__.get("_refreshing", ()) or any(
                entry.canonical_path == virtual_path and (include_prefetch or entry.prefetch_session is None)
                for entry in self._fd_map.values()
            )

    def _eviction_descriptor_guard(self, virtual_path: str):
        """The descriptor guard eviction uses: prefetch descriptors pin the path too.

        Differs on purpose from _has_open_descriptor and this guard's
        default, which do not count a prefetch session's descriptor as
        open (_invalidate_file_cache skips them too: a member change
        unlinks the copy, and the reader keeps its inode). Eviction must
        count them: a streaming descriptor can still be open after its
        inode is installed in the cache, and its reads are demand
        accesses, so the path stays pinned until release.
        """
        return self._descriptor_guard(virtual_path, include_prefetch=True)

    @contextlib.contextmanager
    def _eviction_descriptors(self):
        """Keep all victims unpinned from batch revalidation through unlink."""
        with self._fd_lock:
            yield self._refreshing | {entry.canonical_path for entry in self._fd_map.values()}

    def _has_open_descriptor(self, virtual_path: str) -> bool:
        """Whether any descriptor other than a prefetch session is open on the path."""
        with self._descriptor_guard(virtual_path) as is_open:
            return is_open

    def _should_sync_path(self, virtual_path: str) -> bool:
        """Defer sync while a writer still owns the named inode or a conflict view."""
        named = None
        with self._fd_lock:
            for entry in self._fd_map.values():
                if entry.canonical_path != virtual_path:
                    continue
                if entry.prefetch_session is not None:
                    continue
                if (entry.flags & os.O_ACCMODE) == os.O_RDONLY:
                    continue
                if entry.backend_name is not None:
                    return False

                # A replaced target still has its old writer entries. The
                # upload guard orders the worker's check with rename and
                # unlink, and _fd_lock keeps each real fd from being closed
                # or reused while we check it. The monitor's check is advisory.
                if named is None:
                    named = regular_file_stat(self.cache_manager.get_cache_path(virtual_path))
                    if named is None:
                        return False
                try:
                    opened = os.fstat(entry.real_fd)
                except OSError:
                    return False
                if (opened.st_dev, opened.st_ino) == (named.st_dev, named.st_ino):
                    return False
        return True

    def _backend_availability(self) -> Tuple[List[str], List[str]]:
        """Return backend names split by current availability."""
        return self.namespace.backend_availability()

    def _cache_state_payload(self, resolved: ResolvedPath) -> Dict[str, object]:
        """Build synthetic cache-state xattr payload for a virtual path."""
        return self.namespace.cache_state_payload(resolved)

    # ------------------------------------------------------------------ #
    # Conflict / checksum helpers
    # ------------------------------------------------------------------ #
    def _resolve_path(self, path: str) -> ResolvedPath:
        """Resolve a FUSE path into canonical and cache targets.

        The member-repair carriers are not part of the namespace: a path to
        them is ENOENT, so no caller (another user of an allow_other mount
        included) can read, forge or remove a repair through the mount.
        The cache root's retired refresh links are also private.
        """
        resolved = resolve_path(path, self.backends.keys(), self.cache_manager.get_cache_path)
        for candidate in (path, resolved.canonical_path):
            root_name = candidate.lstrip("/").partition("/")[0]
            if is_carrier_path(candidate) or (
                root_name.startswith(RETIRED_REFRESH_PREFIX) and root_name.endswith(self._PARTIAL_SUFFIX)
            ):
                raise FuseOSError(errno.ENOENT)
        return resolved

    def _invalidate_dir_cache_entry(self, path: str):
        """Remove a directory entry from the cached listing."""
        self.namespace.invalidate_dir_cache_entry(path)

    def _invalidate_file_cache(self, virtual_path: str, *,
                               expected_inode: Optional[Tuple[int, int]] = None) -> Optional[OSError]:
        """
        Invalidate a cached file, forcing the next access to re-fetch
        from the backend.  Used by the remote watcher on push events.

        Handles both canonical paths (/foo) and backend-suffixed conflict
        paths (/foo.remote0).  For suffixed paths, metadata is stored under
        the canonical path, so we resolve it for the metadata lookup while
        still unlinking the cache at the suffixed path.

        The same critical section as eviction (CacheManager._evict_if_still_clean):
        the index lock is held from the row read through the index writes, so
        no write can be recorded in between, and inside it _fd_lock is held
        across the open-writer check, the stat and the unlink, so no writer
        can get a descriptor in between either (open() takes _fd_lock across
        its os.open and registration). The path's listing attributes are
        forgotten before the unlink. A verified refresh repairs its row
        before unlink, and a lost local write is marked dirty and kept. The
        cache lock is taken only after the index lock is released, keeping the
        order cache lock, index lock, _fd_lock.

        The checksum records for the path go whether or not it is cached, is
        dirty or has a writer open: they describe the members, which changed.
        Return repair or removal errors so revalidation can refuse stale
        write admission while the inode is still recoverable. When a check
        targeted a particular inode, retire only that inode.
        """
        # Resolve canonical path for metadata lookup.  Suffixed conflict
        # paths (e.g. /foo.remote0) store metadata under the canonical
        # path (/foo), so we need to resolve it.
        resolved = self._resolve_path(virtual_path)
        canonical_path = resolved.canonical_path
        # Records are keyed (canonical_path, backend), so clear both the
        # virtual_path (which may be suffixed) and the canonical_path to
        # cover conflict-view caches like /foo.remote0 whose checksums
        # are stored under /foo.
        self._forget_checksums({virtual_path, canonical_path})

        cache_path = self.cache_manager.get_cache_path(virtual_path)
        if regular_file_stat(cache_path) is None:
            return

        with self.state_manager.metadata_lock:
            # For canonical paths, check metadata directly.
            # For suffixed paths, check the canonical metadata.
            meta = self.state_manager.get_file_metadata(canonical_path)
            if meta and meta.sync_status != SyncStatus.CLEAN:
                return

            stale = False
            with self._fd_lock:
                for entry in self._fd_map.values():
                    # Check both the suffixed virtual_path and canonical_path
                    # since open() may use either.
                    if entry.virtual_path != virtual_path and entry.canonical_path != canonical_path:
                        continue
                    if entry.prefetch_session is not None:
                        continue
                    if (entry.flags & os.O_ACCMODE) != os.O_RDONLY:
                        return
                try:
                    st = os.lstat(str(cache_path))
                    if expected_inode is not None and (st.st_dev, st.st_ino) != expected_inode:
                        return
                    if resolved.backend_name and (str(cache_path), st.st_ino) in self._view_pending:
                        # Content not yet sent to its member: kept, as for a writer.
                        return
                    if not resolved.backend_name and meta is None:
                        # A watcher event isn't evidence that a prefix can be
                        # refilled. Keep it for offline reads or recovery.
                        if self._is_unindexed_prefix(canonical_path, cache_path):
                            return
                    if meta and not resolved.backend_name:
                        try:
                            stale = self.cache_manager.clean_row_has_local_change(
                                meta, cache_path, st.st_size, st.st_mtime)
                        except OSError as repair_error:
                            return repair_error
                    if not stale:
                        # Before the unlink: no getattr may find the copy
                        # gone and its name still in the parent's listing.
                        self._forget_cached_copy_attrs(virtual_path)
                        cache_path.unlink()
                        self._reap_stale_inode(st)
                except FileNotFoundError:
                    return
                except OSError as error:
                    return error

            if stale:
                # A write whose row update was lost: keep the file and record
                # it.
                self.cache_manager.mark_file_dirty(canonical_path, cache_path)
            else:
                self.state_manager.remove_file_location(virtual_path, "cache")
                # The canonical row describes the canonical cache file, not a
                # suffixed conflict copy; zeroing it for /foo.remote0 would
                # make a still-cached /foo look like a lost write.
                if meta and not resolved.backend_name:
                    meta.checksum = None
                    meta.size = 0
                    meta.last_modified = 0.0
                    self.state_manager.set_file_metadata(meta)
        if not stale:
            self.cache_manager.mark_cache_size_dirty()

    def _forget_checksums(self, paths: Set[str], subtree: bool = False,
                          *, require_persisted: bool = False):
        """Drop the checksum records and tasks for paths (and, with subtree,
        everything under them), persisted records included.

        A task that is already running cannot be cancelled; dropping it from
        _checksum_tasks is what keeps its result from being recorded. The
        rows go under _checksum_lock, which every record write holds, so no
        result recorded before the forget lands after it.
        """
        prefixes = tuple(p.rstrip("/") + "/" for p in paths) if subtree else ()

        def matches(path: str) -> bool:
            return path in paths or (bool(prefixes) and path.startswith(prefixes))

        with self._checksum_lock:
            for k in [k for k in self._checksum_records if matches(k[0])]:
                del self._checksum_records[k]
            for k in [k for k in self._checksum_tasks if matches(k[0])]:
                self._checksum_tasks.pop(k).cancel()
            if require_persisted:
                self.state_manager.delete_member_checksums(paths, subtree=subtree)
            else:
                self._drop_persisted_checksums(paths, subtree=subtree)

    @contextlib.contextmanager
    def _replace_checksum_guard(self, path: str):
        # A verified replacement can have the old copy's stat. Hold off new
        # checksum tasks, and let the publisher remove old digests only after
        # the replacing inode and its generation pass admission.
        def clear_checksums():
            self._forget_checksums({path}, require_persisted=True)

        with self._checksum_lock:
            yield clear_checksums

    def _drop_persisted_checksums(self, paths, *, subtree: bool = False, backend_name: Optional[str] = None):
        """Delete persisted hashes; the caller holds _checksum_lock.

        A row that could not be deleted describes a member that changed,
        possibly without a change to its basis (a watcher event, an
        upload), so it is refused for the rest of this mount
        (_persisted_refused) rather than trusted on its basis.
        """
        paths = list(paths)
        try:
            self.state_manager.delete_member_checksums(paths, subtree=subtree, backend_name=backend_name)
        except Exception as exc:
            self.logger.warning("could not drop persisted checksums: %r", exc)
            for path in paths:
                self._persisted_refused.add((path, backend_name, subtree))
            return
        if self._persisted_refused:
            self._retry_refused_deletes()

    def _retry_refused_deletes(self):
        """Delete the rows failed writes left, so a refusal outlives the
        mount; the caller holds _checksum_lock. Called once the index
        answers again (a delete succeeded, or before a write) and at
        destroy. One statement batch per (member, subtree) group. A write
        still covered by a refusal is skipped (_persist_checksum), so a
        retry removes only rows from before the failure."""
        groups: Dict[Tuple[Optional[str], bool], List[str]] = {}
        for path, backend_name, subtree in self._persisted_refused:
            groups.setdefault((backend_name, subtree), []).append(path)
        for (backend_name, subtree), paths in groups.items():
            try:
                self.state_manager.delete_member_checksums(paths, subtree=subtree,
                                                           backend_name=backend_name)
            except Exception as exc:
                self.logger.debug("retrying refused checksum deletes failed: %r", exc)
                return
            for path in paths:
                self._persisted_refused.discard((path, backend_name, subtree))

    def _persisted_row_refused(self, key: tuple, ignore=None) -> bool:
        """Whether a failed write covered key (not counting the refusal
        entry ignore); the caller holds _checksum_lock."""
        path, backend_name = key
        for entry in self._persisted_refused:
            if entry == ignore:
                continue
            refused_path, refused_backend, subtree = entry
            if refused_backend not in (None, backend_name):
                continue
            if path == refused_path or (
                    subtree and path.startswith(refused_path.rstrip("/") + "/")):
                return True
        return False

    def _on_remote_change(self, virtual_path: str):
        """
        Callback from RemoteWatcher when inotifywait detects a change.

        Marks the complete canonical copy for validation and invalidates
        backend-suffixed conflict variants. The canonical bytes remain
        available while a background absence check runs.

        Runs on the watcher's thread holding nothing; it waits for the
        path's lock, so an open's fetch, a rename or an upload of the path
        finishes before the invalidation looks at the cache file.
        """
        with self._path_locked(self._resolve_path(virtual_path).canonical_path):
            self._on_remote_change_locked(virtual_path)

    def _on_remote_change_locked(self, virtual_path: str):
        self._invalidate_dir_cache_entry(virtual_path)
        resolved = self._resolve_path(virtual_path)
        self.namespace.expire_parent_observation(resolved.parent_dir)
        self._streaming_manager.mark_generation_stale(resolved.canonical_path)
        if (resolved.backend_name is None and regular_file_stat(resolved.cache_path) is not None
                and not self._is_unindexed_prefix(resolved.canonical_path, resolved.cache_path)):
            self._forget_checksums({resolved.canonical_path})
            self._forget_member_check(resolved.canonical_path)
            with self._member_checks_lock:
                self._recheck.setdefault(resolved.canonical_path, set()).update(self.backends)
            self._schedule_cached_validation(resolved, removal_only=True)
        else:
            self._invalidate_file_cache(virtual_path)
        # Also invalidate backend-suffixed conflict caches.
        # When /foo exists on multiple backends with different content,
        # the FUSE layer exposes /foo.remote0, /foo.remote1 etc.
        # These are cached under the suffixed path, so a remote change
        # to /foo must also invalidate /foo.<backend> for each backend.
        for backend_name in self.backends:
            suffixed = f"{virtual_path}.{backend_name}"
            self._invalidate_file_cache(suffixed)

    def _on_watcher_resync(self):
        """A watcher's watches were (re)established: events before that
        moment were never seen, so every listing and remembered stat that
        predates it is dropped. Cached files are revalidated on open."""
        self.logger.info("watcher watches established; expiring directory observations")
        self.namespace.expire_listing_observations()

    def _start_watchers(self):
        """Start push-invalidation watchers, coalescing members by watch scope."""
        from .watcher import RemoteWatcher
        from .backends.ssh_mux import shared_control_sockets

        # Group watch-capable members by connection identity so members on the
        # same host share a single SSH+inotifywait process.
        host_groups: dict[tuple, list[tuple[str, str]]] = {}
        host_meta: dict[tuple, dict] = {}
        for name, backend in self.backends.items():
            watcher_spec = backend.push_invalidation_spec()
            if watcher_spec is None:
                continue
            key = watcher_spec.group_key
            host_groups.setdefault(key, []).append((name, watcher_spec.remote_path))
            host_meta[key] = {
                "ssh_host": watcher_spec.ssh_host,
                "ssh_port": watcher_spec.ssh_port,
                "username": watcher_spec.username,
                "key_filename": watcher_spec.key_filename,
                "session_pool": watcher_spec.session_pool,
            }

        for key, backends_on_host in host_groups.items():
            names = [b[0] for b in backends_on_host]
            paths = [b[1] for b in backends_on_host]
            meta = host_meta[key]
            label = ",".join(self.backends[name].label for name in names)

            watcher = RemoteWatcher(
                backend_name=label,
                ssh_host=meta["ssh_host"],
                ssh_port=meta["ssh_port"],
                remote_paths=paths,
                on_change=self._on_remote_change,
                on_resync=self._on_watcher_resync,
                username=meta["username"],
                key_filename=meta["key_filename"],
                control_sockets=(shared_control_sockets() if meta["session_pool"] is None else None),
                session_pool=meta["session_pool"],
            )
            watcher.start()
            self._watchers.append(watcher)
            self.logger.info(
                "Started watcher for %s (%d paths on %s)",
                label, len(paths), meta["ssh_host"],
            )

    def _stop_watchers(self):
        """Stop all remote watchers."""
        for watcher in self._watchers:
            watcher.stop()
        self._watchers.clear()

    def _get_target_backends(self, backend_hint: Optional[str],
                             backend_names: Optional[Set[str]] = None) -> List[Backend]:
        """Return the backend instances affected by an operation."""
        return self.namespace._get_target_backends(backend_hint, backend_names=backend_names)

    def _propagate_dir_operation(self, operation: DirOperation, path: str,
                                 backend_hint: Optional[str] = None,
                                 new_path: Optional[str] = None,
                                 backend_names: Optional[Set[str]] = None) -> List[str]:
        """Best-effort synchronous propagation; returns backend names that failed."""
        return self.namespace._propagate_dir_operation(
            operation,
            path,
            backend_hint=backend_hint,
            new_path=new_path,
            backend_names=backend_names,
        )

    def _record_checksum(self, canonical_path: str, backend_name: str, checksum: Optional[str], timestamp: float,
                         basis: Optional[ChecksumBasis] = None):
        """Record a checksum for (path, backend) and keep only the latest.

        A task still hashing the same key started before this result, so its
        result is dropped rather than allowed to replace this one. A digest
        with a basis is persisted too, so the next mount does not hash the
        file again while the member reports the same basis; any other
        result replaces the persisted one by none.
        """
        key = (canonical_path, backend_name)
        record = ChecksumRecord(checksum=checksum, timestamp=timestamp, basis=basis)
        with self._checksum_lock:
            superseded = self._checksum_tasks.pop(key, None)
            if superseded is not None:
                superseded.cancel()
            self._checksum_records[key] = record
            self._persist_checksum(canonical_path, backend_name, record)

    def _persist_checksum(self, canonical_path: str, backend_name: str, record: Optional[ChecksumRecord]):
        """Write (or, for None or a record not worth keeping, delete) the
        persisted hash; the caller holds _checksum_lock."""
        if record is None or record.checksum is None or record.basis is None:
            self._drop_persisted_checksums({canonical_path}, backend_name=backend_name)
            return
        own = (canonical_path, backend_name, False)
        if self._persisted_refused:
            # Before the write, so a refused subtree or member-wide delete
            # does not remove the row written now.
            self._retry_refused_deletes()
            if self._persisted_row_refused((canonical_path, backend_name), ignore=own):
                # Still refused: the index is not answering, a row written
                # now would be deleted by a later retry and is not loaded
                # meanwhile, so it is not written; the old row stays refused.
                self._persisted_refused.add(own)
                return
        try:
            self.state_manager.put_member_checksum(canonical_path, backend_name, record)
        except Exception as exc:
            # The row left behind, if any, predates this record.
            self.logger.warning("could not persist a checksum: %r", exc)
            self._persisted_refused.add((canonical_path, backend_name, False))
            return
        self._persisted_refused.discard(own)

    def _load_persisted_checksum(self, key: tuple, basis: ChecksumBasis) -> bool:
        """Install the persisted record for key if it was taken from basis;
        the caller holds _checksum_lock. Returns whether it did."""
        if self._persisted_refused and self._persisted_row_refused(key):
            return False
        try:
            record = self.state_manager.get_member_checksum(*key)
        except Exception as exc:
            self.logger.debug("could not read a persisted checksum: %r", exc)
            return False
        if record is None or record.basis != basis:
            return False
        self._checksum_records[key] = record
        return True

    def _aggregate_checksums_yaml(self, canonical_path: str) -> bytes:
        """Return a YAML list of '<backend>:<value>:<timestamp>' entries.

        value is the member's hash, or 'unverified' when the member ran its
        hash and gave no digest (the view never downloads to hash). A name
        the published listing split by size lists 'size=<bytes>' for every
        copy instead, timestamped with that listing, as the view does: a
        hash recorded before the sizes diverged describes an older file.
        """
        sizes, listed_at = self.namespace.size_split_markers(canonical_path)
        if sizes:
            entries = [f"{backend}:size={size}:{listed_at}"
                       for backend, size in sorted(sizes.items())]
            return yaml.dump(entries, default_flow_style=False).encode()
        with self._checksum_lock:
            entries = [
                f"{backend}:{record.checksum or 'unverified'}:{record.timestamp}"
                for (path, backend), record in self._checksum_records.items()
                if path == canonical_path
            ]
        return yaml.dump(entries, default_flow_style=False).encode()

    def _schedule_directory_checksums(self, dir_path: str, backend_entries: Dict[str, Set[str]]):
        """Queue checksum computations for backend collisions in the directory."""
        self.namespace._schedule_directory_checksums(dir_path, backend_entries)

    def _schedule_checksum_task(self, backend: Backend, canonical_path: str,
                                basis: Optional[ChecksumBasis] = None, *,
                                check_dir: bool = False, replace: bool = False):
        """Hash canonical_path on backend in the background.

        basis is the member's (st_size, st_mtime, st_ctime) from the listing,
        st_ctime None where the member does not report it (SFTP). A record
        made from the same basis is still current (an unverified one too:
        a hash that gave no digest or timed out is not run again until the
        file changes or its records are forgotten), so nothing is
        scheduled;
        without a basis (no listed attributes, or a symlink) the file is
        always hashed again. A record persisted by an earlier mount (or
        by sync, for what it uploaded) counts as made from its basis: one
        that matches is loaded instead of hashing. check_dir: the worker first asks the member
        whether the path is a directory and records nothing if so.
        replace: the member's copy just changed (a release uploaded it), so
        a task already queued or running for it is superseded rather than
        reused; the old record stays until the new hash replaces it.

        Only queues, under _checksum_lock; the member is called on its own
        hash worker, never on the calling (FUSE) thread.
        """
        key = (canonical_path, backend.name)
        with self._checksum_lock:
            previous = self._checksum_tasks.get(key)
            if previous is not None:
                if not replace:
                    return
                # Popped first: its done callback then finds itself gone
                # and records nothing.
                del self._checksum_tasks[key]
                previous.cancel()
            elif not replace and basis is not None:
                record = self._checksum_records.get(key)
                if record is not None and record.basis == basis:
                    return
                # Sync may have persisted a hash of what it uploaded.
                if self._load_persisted_checksum(key, basis):
                    return

            try:
                # A replacing hash (an upload, conflicts --verify) is never
                # dropped from a full queue: nothing would schedule it again.
                future = self._checksum_queues.submit(
                    backend.name,
                    lambda: self._compute_checksum(backend, canonical_path, check_dir),
                    pinned=replace,
                )
            except RuntimeError:
                return  # destroy() shut the queues down
            self._checksum_tasks[key] = future

            def _record(done):
                with self._checksum_lock:
                    # Gone or replaced: the path was invalidated while this
                    # ran, so its result may describe the old file.
                    if self._checksum_tasks.get(key) is not done:
                        return
                    del self._checksum_tasks[key]
                    if done.cancelled():
                        # Still registered, so dropped by the member's
                        # full queue, not superseded or invalidated: a
                        # record left from before would outlive the change
                        # that scheduled this hash (an upload, a new basis).
                        self._checksum_records.pop(key, None)
                        # Not while the unmount ends the hash: the row it
                        # leaves is keyed by the basis it was made from, so
                        # a changed file (an upload, a new basis) never
                        # loads it, and an unchanged one keeps a valid row.
                        if not self._destroying.is_set():
                            self._persist_checksum(canonical_path, backend.name, None)
                        return
                    result = done.result()
                    if result is None:
                        # Could not be asked: whatever was recorded before
                        # predates the change that scheduled this hash.
                        self._checksum_records.pop(key, None)
                        if not self._destroying.is_set():
                            self._persist_checksum(canonical_path, backend.name, None)
                    elif result is not self._IS_DIRECTORY:
                        checksum, ts = result
                        self._record_checksum(canonical_path, backend.name, checksum, ts, basis)

            future.add_done_callback(_record)

    def _force_verify(self, dir_path: str):
        """List the directory and hash again every copy of its names on
        several members that the listing does not split by size, whatever
        is recorded (storage conflicts --verify). The hashes are queued;
        the listing itself calls the members, as a readdir would. Which
        names it queued is kept for _verify_status, for the last
        VERIFY_RESULTS_KEPT directories, never dropping one still pending."""
        queued = self.namespace.verify_listing(dir_path)
        with self._checksum_lock:
            self._verify_results.pop(dir_path, None)
            self._verify_results[dir_path] = queued
            # Pending directories are never dropped, so with many verified
            # at once this holds more; each is bounded by its directory.
            for old in list(self._verify_results):
                if len(self._verify_results) <= self.VERIFY_RESULTS_KEPT:
                    break
                if old != dir_path and not self._verify_counts(old)["pending"]:
                    del self._verify_results[old]

    # Directories whose last forced verification _verify_status reports.
    VERIFY_RESULTS_KEPT = 64

    def _verify_status(self, dir_path: str) -> Dict[str, int]:
        """Of the names the directory's last forced verification hashed
        again (regular files of one size on several members): how many
        have a hash still pending, how many are verified on every member,
        and how many are not (a member could not hash its copy, or the
        copy changed and its record was forgotten). known is 0 when no
        verification of the directory is on record (none yet, or one
        settled and since dropped), and the counts are then zero."""
        with self._checksum_lock:
            if dir_path not in self._verify_results:
                return {"known": 0, "pending": 0, "verified": 0, "unverified": 0}
            return dict(self._verify_counts(dir_path), known=1)

    def _verify_counts(self, dir_path: str) -> Dict[str, int]:
        """_verify_status's counts; the caller holds _checksum_lock."""
        status = {"pending": 0, "verified": 0, "unverified": 0}
        for name, members in self._verify_results.get(dir_path, {}).items():
            keys = [(str(Path(dir_path) / name), m) for m in members]
            if any(key in self._checksum_tasks for key in keys):
                status["pending"] += 1
            elif all(getattr(self._checksum_records.get(key), "checksum", None) for key in keys):
                status["verified"] += 1
            else:
                status["unverified"] += 1
        return status

    _IS_DIRECTORY = object()
    _GONE = object()

    # A persisted hash checked more recently than this is not re-verified:
    # with few rows, the pass would otherwise hash the same files over and
    # over.
    CHECKSUM_REVERIFY_MIN_AGE = 3600.0

    def _run_reverify(self):
        while not self._reverify_stop.wait(self._checksum_reverify_interval):
            try:
                self._reverify_tick()
            except Exception:
                self.logger.exception("checksum re-verification pass failed")

    def _reverify_tick(self):
        """Queue one re-verification per member that is idle and reachable.

        Persisted hashes are trusted while the member reports the same
        basis, which a same-size rewrite within the member's mtime
        resolution (or one that kept the mtime, on a member that reports
        no ctime) does not change. Hashing the oldest-checked row again,
        one file per member per interval, finds such a rewrite eventually,
        off the browse path: only an idle hash worker takes one, so a
        listing's hashes always go first. Only names recorded on several
        members are taken: they are the ones the view compares. A row the
        pass could not settle (not asked, no digest, changed while hashed)
        is skipped for CHECKSUM_REVERIFY_MIN_AGE, so one file cannot hold
        up the rest.
        """
        verified_before = time.time() - self.CHECKSUM_REVERIFY_MIN_AGE
        now = time.monotonic()
        for name, backend in self.backends.items():
            if not self._checksum_queues.idle(name):
                continue
            with self._checksum_lock:
                skipped = self._reverify_skipped.get(name, {})
                for path in [p for p, until in skipped.items() if until <= now]:
                    del skipped[path]
                exclude = set(skipped)
            try:
                if not backend.is_available():
                    continue
                row = self.state_manager.oldest_member_checksum(name, verified_before, exclude)
            except Exception as exc:
                self.logger.debug("re-verification on %s skipped: %r", name, exc)
                continue
            if row is not None:
                self._schedule_reverify(backend, row[0], row[1])

    def _schedule_reverify(self, backend: Backend, canonical_path: str, persisted: ChecksumRecord):
        """Hash canonical_path on backend again and settle its persisted row.

        Registered like a listing's hash, so a forget, an upload or a
        replacing hash supersedes it, and a listing meanwhile waits for it.
        Settled under _checksum_lock (_settle_reverify).
        """
        key = (canonical_path, backend.name)
        with self._checksum_lock:
            if key in self._checksum_tasks:
                return
            # Read again under the lock: a record written since the pass
            # read the row replaced it, and this re-verification would
            # judge the new row by the old one.
            try:
                if self.state_manager.get_member_checksum(*key) != persisted:
                    return
            except Exception:
                return
            try:
                future = self._checksum_queues.submit(
                    backend.name,
                    lambda: self._reverify_member_copy(backend, canonical_path, persisted.basis),
                )
            except RuntimeError:
                return
            self._checksum_tasks[key] = future

            def _settle(done):
                with self._checksum_lock:
                    if self._checksum_tasks.get(key) is not done:
                        return
                    del self._checksum_tasks[key]
                    if not done.cancelled():
                        self._settle_reverify(key, persisted, done.result())

            future.add_done_callback(_settle)

    def _reverify_member_copy(self, backend: Backend, canonical_path: str,
                              persisted_basis: ChecksumBasis):
        """On the member's hash worker: stat, hash, stat again.

        Returns (checksum or None, timestamp); _GONE when the member no
        longer has the file (or it is not a regular file) or reports
        another basis than persisted_basis (the row describes an older
        file; nothing is hashed); None when the member could not be asked
        or the file changed while it was hashed.
        """
        def basis_of():
            st = backend.stat(canonical_path)
            mode = getattr(st, "st_mode", None)
            if mode is None or not stat.S_ISREG(mode):
                return None
            return (st.st_size, st.st_mtime, getattr(st, "st_ctime", None))

        try:
            before = basis_of()
        except FileNotFoundError:
            return self._GONE
        except Exception as exc:
            self.logger.debug("re-verification stat on %s failed: %r", backend.name, exc)
            return None
        if before is None or before != persisted_basis:
            return self._GONE
        result = self._compute_checksum(backend, canonical_path)
        if result is None:
            return None
        try:
            after = basis_of()
        except Exception as exc:
            self.logger.debug("re-verification stat on %s failed: %r", backend.name, exc)
            return None
        if after != before:
            return None  # changed while hashed
        return result

    def _settle_reverify(self, key: tuple, persisted: ChecksumRecord, result):
        """Apply a re-verification; the caller holds _checksum_lock.

        Gone, or another basis: the row goes, and the in-memory record if
        it was made from the same basis. Not asked, changed while hashed,
        or no digest (the member cannot hash it now; the row is still what
        it last reported): the row stays as it is, and is skipped by the
        pass for CHECKSUM_REVERIFY_MIN_AGE. The same digest: checked. Another
        digest from the same basis: a rewrite the basis could not show; the
        new hash replaces the row and, where the view tracks the name, its
        record.
        """
        canonical_path, backend_name = key
        if result is self._GONE:
            record = self._checksum_records.get(key)
            if record is not None and record.basis == persisted.basis:
                del self._checksum_records[key]
            self._persist_checksum(canonical_path, backend_name, None)
            return
        if result is None or result[0] is None:
            self._reverify_skipped.setdefault(backend_name, {})[canonical_path] = (
                time.monotonic() + self.CHECKSUM_REVERIFY_MIN_AGE)
            return
        checksum, ts = result
        if checksum == persisted.checksum:
            try:
                self.state_manager.mark_member_checksum_verified(
                    canonical_path, backend_name, persisted.checksum, ts)
            except Exception as exc:
                self.logger.debug("could not mark a checksum verified: %r", exc)
            return
        self.logger.info(
            "re-verification found a copy on %s rewritten without a change "
            "to its size or timestamps", backend_name,
        )
        record = ChecksumRecord(checksum=checksum, timestamp=ts, basis=persisted.basis)
        if key in self._checksum_records:
            self._checksum_records[key] = record
        self._persist_checksum(canonical_path, backend_name, record)

    def _compute_checksum(self, backend: Backend, canonical_path: str, check_dir: bool = False):
        """Compute a checksum on the member side, on its hash worker.

        Returns (checksum, timestamp), with checksum None when the member's
        hash gave no digest or did not finish (ChecksumUnavailable:
        unverified, no download fallback here); None when the member could
        not be asked (connection lost, no channel) or a local read failed,
        which drops any older record and lets the next listing retry; or
        _IS_DIRECTORY when check_dir found a directory. The caller records
        it in memory. Nothing is written to the member: an xattr write
        raises the watcher's ATTRIB event, whose invalidation would drop the
        record this hash made, and nothing reads it back (getxattr answers
        user.storage.checksums from memory).
        """
        if check_dir:
            # A copy listed as a link compares by its target string, never
            # by what it points at (ditz symlink-replication); a copy listed
            # without a mode may be a directory, which is not hashed.
            try:
                if stat.S_ISLNK(backend.lstat(canonical_path).st_mode):
                    return link_checksum(backend.readlink(canonical_path)), time.time()
            except Exception as exc:
                self.logger.debug("link check for %s on %s failed: %s",
                                  canonical_path, backend.name, exc)
                return None
            try:
                if backend.isdir(canonical_path):
                    return self._IS_DIRECTORY
            except Exception as exc:
                self.logger.debug("isdir for %s on %s failed: %s", canonical_path, backend.name, exc)
        try:
            checksum = backend.get_fast_checksum(canonical_path, allow_download=False)
            return checksum, time.time()
        except ChecksumUnavailable as exc:
            self.logger.debug("checksum for %s on %s unavailable: %s", canonical_path, backend.name, exc)
            return None, time.time()
        except Exception as exc:
            self.logger.debug("checksum for %s on %s failed: %s", canonical_path, backend.name, exc)
            return None

    def _apply_conflict_view(self, dir_path: str, base_entries: Set[str]) -> Set[str]:
        """
        Convert raw directory entries into conflict-aware view.

        If multiple backends contain the same name with differing checksums,
        present them as <name>.<backend>. Otherwise present the plain name.
        """
        return self.namespace._apply_conflict_view(dir_path, base_entries)

    def _cleanup_stale_partials(self):
        self._streaming_manager.cleanup_stale_partials()

    @staticmethod
    def _is_read_only_open(flags: int) -> bool:
        write_bits = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC
        return (flags & write_bits) == 0

    def _partial_cache_path(self, cache_path: Path) -> Path:
        return self._streaming_manager._partial_cache_path(cache_path)

    def _select_backend_for_read(self, canonical_path: str) -> Optional[Backend]:
        """Pick a readable backend, preferring existing replication metadata.

        Revalidation pins the member whose change was checked until the
        open ends. Streaming uses the same pin in _select_stream_source.
        """
        with self._member_checks_lock:
            pinned = self._refetch_pins.get(canonical_path)
        if pinned is not None and pinned.is_available():
            # The recheck mark stays until the bytes arrive (_record_fetched,
            # for a full fetch or a finished stream); a transfer that fails
            # after this leaves it owed.
            return pinned
        backend = self._select_unpinned_backend_for_read(canonical_path)
        if pinned is not None and backend is not pinned:
            with self._member_checks_lock:
                self._recheck.setdefault(canonical_path, set()).add(pinned.name)
        return backend

    @contextlib.contextmanager
    def _observe_member_read_denials(self, observer: Callable[[str], None]):
        """Report each candidate's denial during this request's source selection."""
        token = self._member_read_denial.set(observer)
        try:
            yield
        finally:
            self._member_read_denial.reset(token)

    def _report_member_read_denial(self, backend: Backend, error: OSError) -> None:
        observer = self._member_read_denial.get()
        if observer is not None and error.errno in (errno.EACCES, errno.EPERM):
            observer(backend.name)

    def _select_stream_source(self, canonical_path: str) -> Optional[StreamSource]:
        """Find a streaming source with one stat per candidate, preserving why it failed.

        None means no member has the file. A revalidation-pinned member is
        the only one asked while it is available, so a missing file there
        is None too: another member's copy is not adopted unchecked.
        """
        def read_source(backend):
            if not backend.supports_range_reads():
                # Its open takes the whole-file path, which needs no size;
                # only whether this member has the file, as there.
                if not backend.exists_or_raise(canonical_path):
                    raise FileNotFoundError(errno.ENOENT, "not on member", canonical_path)
                return StreamSource(backend, None, None)
            try:
                member_stat = backend.stat(canonical_path)
            except NotImplementedError:
                member_stat = None
            mode = getattr(member_stat, "st_mode", None)
            if os.geteuid() != 0 and type(mode) is int and not mode & stat.S_IRUSR:
                raise _MemberProbeDenied(errno.EACCES, "source mode denies reads", canonical_path)
            size = getattr(member_stat, "st_size", None)
            if size is None:
                size = backend.get_size(canonical_path)
            return StreamSource(backend, member_stat, size)

        def probe(backend):
            try:
                return read_source(backend)
            except OSError as exc:
                self._report_member_read_denial(backend, exc)
                raise

        with self._member_checks_lock:
            pinned = self._refetch_pins.get(canonical_path)
        if pinned is not None:
            if pinned.is_available():
                try:
                    return probe(pinned)
                except FileNotFoundError:
                    return None
            with self._member_checks_lock:
                self._recheck.setdefault(canonical_path, set()).add(pinned.name)

        known = {location.backend_name for location in self.state_manager.get_file_locations(canonical_path)}
        resolved = self._resolve_path(canonical_path)
        present, missing = self.namespace.read_source_hints(resolved)
        if missing:
            marker = self._unindexed_prefix_marker(canonical_path, resolved.cache_path)
            if marker is not None:
                source = self._prefix_source(resolved.cache_path, marker)
                if source in missing:
                    # An online reopen must probe the actual prefix holder.
                    # A saved directory miss can predate its return.
                    missing.discard(source)
        # An indexed holder is more authoritative than a listing miss. A
        # unique observed holder is a hint for names absent from the index;
        # multiple published copies retain the original ordering.
        unchecked = [backend for backend in self.backends.values()
                     if backend.name in known or backend.name not in missing]
        available = [backend for backend in unchecked if backend.is_available()]
        candidates = available or [backend for backend in unchecked if backend.supports_reconnect_probe()]
        preferred = next(iter(present)) if len(present) == 1 else None
        mode = present.get(preferred)
        if mode is None or not stat.S_ISREG(mode):
            preferred = None
        errors = []
        for backend in sorted(candidates, key=lambda b: (b.name not in known, b.name != preferred,
                                                         b.speed_priority)):
            try:
                return probe(backend)
            except _MemberProbeDenied:
                raise
            except FileNotFoundError:
                continue
            except Exception as exc:
                errors.append(exc)
        if errors:
            # Prefer a concrete error from a member over a failed connection
            # to another candidate. An alternate working member wins above.
            raise next((exc for exc in errors
                        if not isinstance(exc, ConnectionError) and not is_connection_error(exc)), errors[0])
        if any(backend not in candidates for backend in unchecked):
            raise OSError(errno.EHOSTUNREACH, "streaming source may be unavailable")
        return None

    def _pinned_stat(self, canonical_path: str, backend: Backend) -> Optional[Tuple[os.stat_result, float]]:
        """The member stat and its observation time, for a pinned refetch."""
        with self._member_checks_lock:
            held = self._pinned_stats.get(canonical_path)
        if held is not None and held[0] is backend:
            return held[1], held[2]
        return None

    def _clear_recheck(self, canonical_path: str, backend_name: str):
        """backend_name is supplying the file's bytes now: no forced refetch is owed to it."""
        with self._member_checks_lock:
            marks = self._recheck.get(canonical_path)
            if marks is not None:
                marks.discard(backend_name)
                if not marks:
                    del self._recheck[canonical_path]

    def _select_unpinned_backend_for_read(self, canonical_path: str) -> Optional[Backend]:
        holders = self.state_manager.get_location_backends(canonical_path)
        available = [b for b in self.backends.values() if b.is_available()]
        if available:
            candidates = available
        else:
            # Opportunistic reprobe when all backends are marked unavailable.
            # Member cooldown logic prevents tight reconnect loops.
            candidates = [b for b in self.backends.values() if b.supports_reconnect_probe()]

        candidates.sort(key=lambda b: (b.name not in holders, b.speed_priority))
        failures = []
        denial = None
        for candidate in candidates:
            try:
                if candidate.exists_or_raise(canonical_path):
                    return candidate
            except FileNotFoundError:
                continue
            except (BulkCapacityCancelled, BulkCapacityTimeout):
                raise
            except Exception as exc:
                if isinstance(exc, OSError):
                    self._report_member_read_denial(candidate, exc)
                    if exc.errno in (errno.EACCES, errno.EPERM):
                        if denial is None:
                            denial = exc
                        continue
                failures.append(exc)
        if denial is not None:
            raise _MemberProbeDenied(denial.errno, denial.strerror, denial.filename) from denial
        if failures:
            error = next((exc for exc in failures if member_failure_errno(exc) != errno.EHOSTUNREACH),
                         failures[0])
            raise FuseOSError(member_failure_errno(error)) from error
        return None

    # ------------------------------------------------------------------ #
    # Revalidation of cached files on open
    # ------------------------------------------------------------------ #
    _cache_identity = staticmethod(cache_identity)

    def _forget_member_check(self, virtual_path: str, subtree: bool = False,
                             path_gone: bool = False):
        """Drop the in-memory check (a persisted baseline dies with its file,
        or is ignored once the file's identity no longer matches).

        With path_gone (unlink, a failed rename) the refetch pin and recheck
        marks go too; a cached copy that is only being dropped or rewritten
        keeps them, since they are about the members, not the copy.
        """
        prefix = virtual_path.rstrip("/") + "/"
        tables = [self._member_checks, self._revalidate_unreachable]
        if path_gone:
            tables += [self._refetch_pins, self._pinned_stats, self._recheck]
        with self._member_checks_lock:
            for path in list(self._deferred_validations):
                if path == virtual_path or (subtree and path.startswith(prefix)):
                    del self._deferred_validations[path]
            for path, pending in self._pending_validations.items():
                if path == virtual_path or (subtree and path.startswith(prefix)):
                    pending.cancelled.set()
                    pending.follow_up = None
            for table in tables:
                table.pop(virtual_path, None)
                if subtree:
                    for key in [k for k in table if k.startswith(prefix)]:
                        del table[key]

    def _drop_persisted_baselines(self, virtual_path: str):
        """Remove the member-baseline xattr from a cached file or every file under a directory.

        For a rename that failed part way: the cache files may have moved
        while the members did not, and a baseline matched on identity alone
        would then describe a member file at another path.
        """
        root = self.cache_manager.get_cache_path(virtual_path)
        if root.is_dir() and not root.is_symlink():
            files = (Path(d) / name for d, _dirs, names in os.walk(root) for name in names)
        else:
            files = iter([root])
        for path in files:
            try:
                os.removexattr(str(path), self.MEMBER_STAT_XATTR, follow_symlinks=False)
            except OSError:
                pass

    def _move_member_checks(self, old: str, new: str):
        """A rename succeeded: the checks (and recheck marks) follow the files.

        The cache files keep their identity across a rename, and the members
        are renamed too, so the baselines still hold. Whatever was recorded
        under the new name (a file replaced by the rename) goes.
        """
        if old == new:
            return
        old_prefix = old.rstrip("/") + "/"
        new_prefix = new.rstrip("/") + "/"
        with self._member_checks_lock:
            def affected(path):
                return path in (old, new) or path.startswith((old_prefix, new_prefix))

            self._deferred_validations = {
                path: removal_only for path, removal_only in self._deferred_validations.items()
                if not affected(path)
            }
            for path, pending in self._pending_validations.items():
                if affected(path):
                    pending.cancelled.set()
                    pending.follow_up = None
            for table in (self._member_checks, self._refetch_pins, self._pinned_stats,
                          self._recheck, self._revalidate_unreachable):
                for key in [k for k in table if k == new or k.startswith(new_prefix)]:
                    del table[key]
                moved = {}
                for key in [k for k in table if k == old or k.startswith(old_prefix)]:
                    target = new if key == old else new_prefix + key[len(old_prefix):]
                    moved[target] = table.pop(key)
                table.update(moved)

    def _forget_cached_copy_attrs(self, virtual_path: str, *, removing: bool = True):
        """Forget what was known about a cached copy that is going or changing.

        Installed as CacheManager.forget_listed_attrs, which eviction calls
        before an unlink and mark_file_dirty before recording a write: in both
        the member check no longer describes the cache file.
        """
        self.namespace.forget_listed_attrs(virtual_path, removing=removing)
        self._forget_member_check(virtual_path)

    _load_persisted_members = staticmethod(read_member_baselines)

    def _store_member_check(self, canonical_path: str, cache_path: Path,
                            identity: Tuple[int, int, int],
                            updates: Dict[str, Tuple[int, float]], *, replace: bool = False,
                            exact_mtimes: Optional[Dict[str, int]] = None,
                            drop: Tuple[str, ...] = (),
                            drop_unless_checked_since: Optional[MemberCheck] = None,
                            verified_at: Optional[float] = None,
                            verified_refresh_at: Optional[float] = None,
                            read_authority: Optional[ReadAuthority] = None):
        """Record a check, merging member baselines, in memory and on the cache file.

        The check is dated now, or verified_at (a time.monotonic() value).

        The baselines already known for this cache file (in memory, else from
        its xattr) are kept and updates applied on top; replace=True starts
        from nothing (a fetch: the old copy's baselines describe other bytes),
        and the members in drop lose theirs unless that member's baseline was
        recorded since drop_unless_checked_since (the MemberCheck the caller
        read before, or None). Compared by object: a record merges the
        other members' baseline tuples unchanged and stores a new tuple for
        each member it observed, so a baseline recorded meanwhile, even with
        the same values, is newer and stays, while a record for another
        member does not hold the drop back. A baseline that came from the
        xattr has no object to compare once a record is made, and stays.
        Updates and drops name different members.
        The read, merge and both writes are one critical section under
        _member_checks_lock (a leaf: getxattr and setxattr take no other
        lock), so a sync worker and the FUSE thread cannot drop each other's
        baselines. The xattr carries the cache file's identity, so a
        rewritten or refetched file ignores it; it lets the first check after
        a restart compare against a baseline instead of guessing.
        """
        with self._member_checks_lock:
            previous = self._member_checks.get(canonical_path)
            mtimes = {}
            if replace:
                members = {}
            elif previous is not None and previous.cache_identity == identity:
                members = dict(previous.members)
                mtimes.update(previous.mtime_ns)
            else:
                members = self._load_persisted_members(cache_path, identity, exact_mtimes=mtimes)
            members.update(updates)
            for name in updates:
                mtimes.pop(name, None)
            if exact_mtimes:
                mtimes.update(exact_mtimes)
            dropped = []
            token = drop_unless_checked_since
            for name in drop:
                if name not in members:
                    continue
                if previous is not token:
                    # Compared by object: the merge above must carry each
                    # member's tuple unchanged, and every observation must
                    # store a fresh one (never rebuilt, cached or reused).
                    read = token.members.get(name) if token is not None else None
                    recorded_since = (read is None or previous is None
                                      or previous.members.get(name) is not read)
                    if recorded_since:
                        continue
                del members[name]
                mtimes.pop(name, None)
                dropped.append(name)
            if (read_authority is None and not replace and previous is not None
                    and previous.cache_identity == identity and previous.read_authority is not None
                    and previous.read_authority.backend.name not in dropped):
                read_authority = previous.read_authority
            check = MemberCheck(
                cache_identity=identity,
                verified_at=time.monotonic() if verified_at is None else verified_at,
                members=members, mtime_ns=mtimes,
                verified_refresh_at=verified_refresh_at, read_authority=read_authority)
            self._member_checks[canonical_path] = check
            if (members or dropped) and (previous is None or previous.cache_identity != identity
                                         or previous.members != members or previous.mtime_ns != mtimes):
                payload = {"cache": list(identity),
                           "members": {name: list(stat) for name, stat in members.items()}}
                if mtimes:
                    payload["mtime_ns"] = mtimes
                try:
                    os.setxattr(str(cache_path), self.MEMBER_STAT_XATTR,
                                json.dumps(payload, sort_keys=True).encode("utf-8"),
                                follow_symlinks=False)
                except OSError as exc:
                    self.logger.debug("could not persist member baseline: %r", exc)

    @staticmethod
    def _member_baseline(name, member_stat):
        """The historical seconds pair and, when reported, its exact mtime."""
        size = getattr(member_stat, "st_size", None)
        mtime_ns = _member_mtime_ns(member_stat)
        if size is None or mtime_ns is None:
            return {}, {}
        mtime = getattr(member_stat, "st_mtime", None)
        exact = getattr(member_stat, "st_mtime_ns", None)
        return ({name: (size, mtime if mtime is not None else mtime_ns / 1e9)},
                {name: exact} if type(exact) is int else {})

    def _record_fetched(self, canonical_path: str, cache_path: Path, backend: Backend,
                        member_stat: Optional[os.stat_result], observed_at: float, *,
                        read_verified: bool = False):
        """A full fetch from backend just finished; member_stat is its baseline.

        Normally the member's stat after the transfer that agreed with the
        one taken before it (cache_metadata.confirm_member_stat): agreement
        makes their size and mtime identical, so it describes the bytes
        fetched. Otherwise the stat taken before the transfer: a change
        landing in between then leaves a baseline older than the copy, which
        costs one refetch at the next check; a baseline taken after the copy
        alone could pair a new baseline with old bytes and never see the
        change.

        With no stat before the transfer (the probe failed or the member has
        none), the verdict is NEVER_VERSIONED (or CHANGED), the baseline is
        None and no member baseline is recorded: the next check uses the
        rule for a member without one.

        Date the evidence from before the member probe. A refresh can publish
        while this copy is in progress, and completion says nothing about
        whether the bytes reflect the newer listing.

        Also called off the FUSE thread, from a stream's on_finalized. It can
        then land after the FUSE thread's own refetch of the same path and
        install the older stream-start baseline over the newer one. That is
        conservative: the next check sees a difference and refetches once.
        """
        try:
            cached = os.lstat(cache_path)
        except OSError:
            self._forget_member_check(canonical_path)
            return
        identity = self._cache_identity(cached)
        generation = member_generation(member_stat) if read_verified else None
        authority = (ReadAuthority(backend, canonical_path, cached.st_dev, observed_at, generation)
                     if generation is not None else None)
        members, mtimes = self._member_baseline(backend.name, member_stat)
        self._store_member_check(canonical_path, cache_path, identity, members,
                                 exact_mtimes=mtimes, replace=True, verified_at=observed_at,
                                 read_authority=authority)
        self._clear_recheck(canonical_path, backend.name)
        with self._member_checks_lock:
            self._revalidate_unreachable.pop(canonical_path, None)

    def _record_member_written(self, virtual_path: str, backend: Backend, cache_path: Path,
                               checksum: Optional[str] = None):
        """Sync callback: backend now holds the cache file's content.

        checksum is the hash of what was uploaded (None: not known, a write
        may have overlapped the upload). With the member's stat after the
        upload as its basis it becomes the member's conflict-view record,
        so the mount's own writes never wait on, or hide from, a member
        hash: a same-size rewrite within the member's mtime resolution
        (or one that kept the mtime) is recorded as what it is.

        Runs in a sync worker, so the stat costs the FUSE loop nothing. The
        member's stat after an upload is its baseline for later checks:
        without it, an upload that does not keep the mtime (SFTP) would look
        like a change on the member at the next stale open. Baselines for
        the other members are kept while the cache file is the same one. If
        the member cannot be stat'd, its old baseline no longer describes
        it (the upload replaced the file) and is dropped: its next check
        uses the rule for a member without one.
        """
        try:
            identity = self._cache_identity(os.lstat(str(cache_path)))
        except OSError as exc:
            self.logger.debug("post-sync stat of the cache file failed: %r", exc)
            self._record_uploaded_checksum(virtual_path, backend.name, None, None)
            return
        with self._member_checks_lock:
            check = self._member_checks.get(virtual_path)
            if check is not None and check.cache_identity == identity:
                had_baseline = backend.name in check.members
            else:
                had_baseline = backend.name in self._load_persisted_members(cache_path, identity)
        checked_at = time.monotonic()
        try:
            member_stat = backend.stat(virtual_path)
        except Exception as exc:
            self.logger.debug("post-sync stat on %s failed: %r", backend.name, exc)
            self._record_uploaded_checksum(virtual_path, backend.name, None, None)
            if had_baseline:
                self._store_member_check(virtual_path, cache_path, identity, {},
                                         drop=(backend.name,), drop_unless_checked_since=check,
                                         verified_at=checked_at)
            return
        self._record_uploaded_checksum(virtual_path, backend.name, checksum, member_stat)
        members, mtimes = self._member_baseline(backend.name, member_stat)
        self._store_member_check(virtual_path, cache_path, identity, members, exact_mtimes=mtimes,
                                 drop=() if members else (backend.name,),
                                 drop_unless_checked_since=check, verified_at=checked_at)

    def _record_uploaded_checksum(self, virtual_path: str, backend_name: str,
                                  checksum: Optional[str], member_stat):
        """The member now holds content hashing to checksum, with
        member_stat as its basis; None for either: its content is not
        known, and whatever was recorded for it predates the upload.

        Persisted always, so a listing that reports this basis loads it;
        installed in memory only where the name is already tracked (a
        record or a hash in flight, which the upload supersedes), so
        uploads of names on one member do not grow the in-memory table.
        A conflict copy (name.member) uploads through release(), which
        schedules its own hash.
        """
        resolved = self._resolve_path(virtual_path)
        if resolved.backend_name is not None:
            return
        key = (resolved.canonical_path, backend_name)
        record = None
        if checksum is not None and member_stat is not None:
            mode, size = getattr(member_stat, "st_mode", None), getattr(member_stat, "st_size", None)
            mtime = getattr(member_stat, "st_mtime", None)
            if mode is not None and stat.S_ISREG(mode) and size is not None and mtime is not None:
                # The listing's basis: st_ctime is absent where the member
                # does not report it (SFTP), as in its listings.
                basis = (size, mtime, getattr(member_stat, "st_ctime", None))
                record = ChecksumRecord(checksum=checksum, timestamp=time.time(), basis=basis)
        with self._checksum_lock:
            superseded = self._checksum_tasks.pop(key, None)
            if superseded is not None:
                superseded.cancel()
            if record is None:
                self._checksum_records.pop(key, None)
            elif superseded is not None or key in self._checksum_records:
                self._checksum_records[key] = record
            self._persist_checksum(key[0], backend_name, record)

    def _member_for_revalidation(self, canonical_path: str) -> Tuple[Optional[Backend], List[str]]:
        """Pick the member to stat, from the index alone (no remote call).

        The fastest available holder, the member a refetch would read from
        (ReplicationManager.get_backend_for_read orders the same way), so a
        change found there is what the refetch brings in. Returns it and the
        names of the holders that are unavailable.
        """
        holders = []
        for location in self.state_manager.get_file_locations(canonical_path):
            backend = self.backends.get(location.backend_name)
            if backend is not None and backend not in holders:
                holders.append(backend)
        available = sorted((b for b in holders if b.is_available()), key=lambda b: b.speed_priority)
        unavailable = [b.name for b in holders if not b.is_available()]
        return (available[0] if available else None), unavailable

    def _note_revalidation_outage(self, backend_name: str, reason: str):
        if backend_name in self._revalidate_outages:
            return
        self._revalidate_outages.add(backend_name)
        backend = self.backends.get(backend_name)
        self.logger.warning(
            "Cannot revalidate cached files against %s (%s); serving cached copies",
            backend.label if backend is not None else backend_name, reason,
        )

    def _holders_still_unreachable(self, canonical_path: str) -> bool:
        """True while the last revalidation found every holder unavailable.

        Ends (and forgets the entry) when any of those holders is available
        again, or revalidate_after has passed since it was recorded: the
        holder set can change meanwhile (a sync reaching another member),
        and the cached copy is no staler than the age allows anyway.
        is_available() must stay a local flag read (every member's is): this
        runs at every open of the path.
        """
        with self._member_checks_lock:
            entry = self._revalidate_unreachable.get(canonical_path)
        if entry is None:
            return False
        since, names = entry
        if time.monotonic() - since < self._revalidate_after:
            backends = [self.backends.get(name) for name in names]
            if not any(b is None or b.is_available() for b in backends):
                return True
        with self._member_checks_lock:
            if self._revalidate_unreachable.get(canonical_path) is entry:
                del self._revalidate_unreachable[canonical_path]
        return False

    def _listing_confirms_baseline(self, resolved: ResolvedPath, backend: Backend,
                                   members: Dict[str, Tuple[int, float]],
                                   exact_mtime: Optional[int], refresh=None) -> Optional[float]:
        """The start time of a recent listing of the parent that shows backend's copy at its baseline.

        Saves a stat per file when a tree is walked: the listing (a member
        read the directory listing already paid for) carries each entry's
        size and mtime. It counts only as evidence of "unchanged", and only
        when all of these hold; anything else leaves the decision to a real
        stat, so a listing can never cause a refetch:

        - the member has a baseline (recorded when the cache file was known
          to match it) and no forced recheck is owed to it;
        - the listing began within revalidate_after, so it is no older than
          what a fresh check allows to go unverified; the caller is past
          the age of the last check or fetch, so such a listing also
          postdates the baseline;
        - the name is still in the listing (not dropped by an invalidation)
          and the member listed it with exactly the baseline's size and
          mtime. (SFTP listings carry lstat-style attributes and
          SSHBackend.stat follows symlinks, so a symlinked file simply
          never matches and is stat-ed.)
        """
        baseline = members.get(backend.name)
        if baseline is None:
            return None
        with self._member_checks_lock:
            if backend.name in self._recheck.get(resolved.canonical_path, ()):
                return None
        listed = self.namespace.listed_member_attrs(
            resolved, backend.name, time.monotonic() - self._revalidate_after)
        if listed is None:
            return None
        listed_at, attrs = listed
        # Each member read in the explicit scan starts within its publication window.
        if refresh is not None and listed_at < refresh.listed_at:
            return None
        if (attrs.get("st_size"), attrs.get("st_mtime")) != baseline:
            return None
        if exact_mtime is not None and attrs.get("st_mtime_ns") != exact_mtime:
            return None
        mode = attrs.get("st_mode")
        owner_access = stat.S_IRUSR | stat.S_IWUSR
        if type(mode) is int and mode & owner_access != owner_access:
            return None
        return listed_at

    def _member_check_is_fresh(self, check: Optional[MemberCheck], refresh) -> bool:
        return (check is not None and time.monotonic() - check.verified_at < self._revalidate_after
                and (refresh is None or check.verified_at >= refresh.published_at
                     or check.verified_refresh_at == refresh.published_at))

    def _bound_read_authority(self, resolved: ResolvedPath, check: Optional[MemberCheck],
                              cached) -> Optional[ReadAuthority]:
        authority = check.read_authority if check is not None else None
        if (authority is not None and authority.path == resolved.canonical_path
                and self.backends.get(authority.backend.name) is authority.backend
                and cached is not None and cached.st_dev == authority.device
                and self._cache_identity(cached) == check.cache_identity):
            return authority
        return None

    def _current_read_authority(self, resolved: ResolvedPath) -> bool:
        with self._member_checks_lock:
            check = self._member_checks.get(resolved.canonical_path)
        if check is None or check.read_authority is None:
            return False
        authority = self._bound_read_authority(resolved, check, regular_file_stat(resolved.cache_path))
        return (authority is not None
                and time.monotonic() - authority.observed_at < self._revalidate_after
                and self._last_good_mark(resolved.cache_path) is None)

    def _check_listed_read_denial(self, resolved: ResolvedPath, witnesses: contextlib.ExitStack):
        if os.geteuid() == 0:
            return
        with self._member_checks_lock:
            check = self._member_checks.get(resolved.canonical_path)
        cached = regular_file_stat(resolved.cache_path)
        if cached is None:
            return
        authority = self._bound_read_authority(resolved, check, cached)
        if authority is not None:
            member, observed_after = authority.backend.name, authority.observed_at
        else:
            # An authenticated grant is in-memory only. A fresh denial can
            # still apply to a verified clean copy after a restart.
            row = self.state_manager.get_file_metadata(resolved.canonical_path)
            if (row is None or row.sync_status != SyncStatus.CLEAN
                    or (row.size, row.last_modified) != (cached.st_size, cached.st_mtime)):
                return
            members = self._load_persisted_members(resolved.cache_path, self._cache_identity(cached))
            if len(members) != 1:
                members = self.state_manager.get_location_backends(resolved.canonical_path)
            if len(members) != 1:
                return
            member = next(iter(members))
            if member not in self.backends:
                return
            observed_after = time.monotonic() - self._revalidate_after
        listed = self.namespace.listed_member_attrs(resolved, member, observed_after)
        mode = listed[1].get("st_mode") if listed is not None else None
        if type(mode) is not int or mode & stat.S_IRUSR:
            return
        try:
            witness = witnesses.enter_context(self._reserve_stale_witness(resolved.cache_path, cached))
            self._mark_last_good_stale(resolved.cache_path, witness, read_denied=True)
        except OSError as exc:
            self.logger.warning("could not retain listed read denial for %s: %s", resolved.cache_path, exc)
        raise FuseOSError(errno.EACCES)

    def _confirm_read_authority(self, resolved, backend, previous, witness, *, verified_stat=None):
        checked_at = time.monotonic()
        # If we are about to reuse the cached source's bytes, only that
        # root can reauthorize them. A verified fill may choose another root.
        if previous is not None and previous.backend.is_available():
            backend = previous.backend
        failure = None
        with member_read_handle_stats() as samples:
            try:
                backend.read_file(resolved.canonical_path, 0, 1)
            except Exception as exc:
                failure = exc
        modes = (getattr(sample, "st_mode", None) for sample in samples)
        denied_mode = (
            os.geteuid() != 0 and any(type(mode) is int and not mode & stat.S_IRUSR for mode in modes)
        )
        if denied_mode or isinstance(failure, PermissionError):
            if previous is None or backend is previous.backend:
                self._invalidate_read_denied(resolved, witness)
            if isinstance(failure, PermissionError):
                raise failure
            raise FuseOSError(errno.EACCES)
        if isinstance(failure, (BulkCapacityCancelled, BulkCapacityTimeout)):
            raise failure
        if failure is not None:
            self._note_revalidation_outage(backend.name, f"read authority probe failed: {failure!r}")
            return None
        if previous is not None:
            # A live handle can authorize the preserved bytes of its own
            # inode after a failed refresh. Only exact source and version
            # agreement extends the grant used by future asynchronous opens.
            expected = previous.generation
            source_inode_fields = tuple((field, value) for field, value in expected
                                        if field in ("st_dev", "st_ino"))
            different_inode = any(
                getattr(sample, field, value) != value
                for sample in samples for field, value in source_inode_fields
            )
            if backend is not previous.backend or different_inode:
                path = resolved.canonical_path
                with self._member_checks_lock:
                    self._recheck.setdefault(path, set()).add(backend.name)
                    check = self._member_checks.get(path)
                    if check is not None:
                        self._member_checks[path] = dataclasses.replace(check, verified_at=0)
                raise FuseOSError(errno.EAGAIN)
        else:
            # After a restart, the synchronous unchanged comparison with
            # the same member baseline can date new authority. A listing
            # or metadata stat alone cannot establish it.
            expected = member_generation(verified_stat)
        if (expected is not None and len(samples) == 2
                and all(getattr(sample, field, None) == value
                        for sample in samples for field, value in expected)):
            local = regular_file_stat(resolved.cache_path)
            if local is not None and (local.st_dev, local.st_ino) == witness.key:
                return ReadAuthority(backend, resolved.canonical_path, local.st_dev, checked_at, expected)
        return None

    def _schedule_cached_validation(self, resolved: ResolvedPath, *, removal_only=False, resume=False):
        path = resolved.canonical_path
        refresh = self.namespace.last_explicit_refresh(resolved.parent_dir)
        refresh_at = refresh.published_at if refresh is not None else None
        with self._member_checks_lock:
            pending = self._pending_validations.get(path)
            if pending is not None:
                if (pending.cancelled.is_set()
                        or (pending.removal_only and not removal_only)
                        or (refresh_at is not None and pending.refresh_at != refresh_at)):
                    pending.follow_up = removal_only and pending.follow_up is not False
                return
            if path in self._deferred_validations and not resume:
                self._deferred_validations[path] &= removal_only
                return
            check = self._member_checks.get(path)
            if self._member_check_is_fresh(check, refresh):
                if resume:
                    self._deferred_validations.pop(path, None)
                return
            if len(self._pending_validations) >= 64 or (path in self._deferred_validations) != resume:
                return
            removal_only = self._deferred_validations.pop(path, removal_only)
            pending = PendingValidation(removal_only, refresh_at)
            self._pending_validations[path] = pending

        def finished(future=None):
            with self._member_checks_lock:
                del self._pending_validations[path]
                follow_up = pending.follow_up
                if follow_up is not None and path in self._deferred_validations:
                    # A demand open can join a pending absence check before
                    # that check discovers it has to wait for old readers.
                    self._deferred_validations[path] &= follow_up
                    follow_up = None
            if future is not None and not future.cancelled() and not self._destroying.is_set():
                self._resume_cached_validation(path)
                if follow_up is not None:
                    self._schedule_cached_validation(resolved, removal_only=follow_up)

        try:
            future = self._validation_executor.submit(
                self._validate_complete_copy, resolved, pending.cancelled, removal_only, refresh,
            )
        except RuntimeError:  # shutdown raced the request
            finished()
        else:
            future.add_done_callback(finished)

    def _resume_cached_validation(self, path):
        """After release or a worker finishing, give a reader-free path a slot."""
        if self._destroying.is_set():
            return
        with self._fd_lock, self._member_checks_lock:
            if not self._deferred_validations or len(self._pending_validations) >= 64:
                return
            readers = {entry.canonical_path for entry in self._fd_map.values()}
            eligible = self._deferred_validations.keys() - readers - self._pending_validations.keys()
            if path not in eligible:
                path = next(iter(eligible), None)
        if path is not None:
            self._schedule_cached_validation(self._resolve_path(path), resume=True)

    def _defer_for_buffered_reader_locked(self, path, *, removal_only=False, read_only=False):
        if self._experimental_reader_direct_io:
            return False
        if not any(entry.canonical_path == path and
                   (not read_only or self._is_read_only_open(entry.flags))
                   for entry in self._fd_map.values()):
            return False
        with self._member_checks_lock:
            # There can only be one deferred name per open path here.
            self._deferred_validations[path] = removal_only and self._deferred_validations.get(path, True)
        return True

    def _validate_complete_copy(self, resolved: ResolvedPath, cancelled: threading.Event,
                                removal_only: bool, refresh):
        """Validate off the path lock, then publish against the same local generation."""
        path, cache_path = resolved.canonical_path, resolved.cache_path
        self.cache_manager.take_fill_errno()
        try:
            with contextlib.ExitStack() as witnesses:
                with self._path_locked(path):
                    old = regular_file_stat(cache_path)
                    row = self.state_manager.get_file_metadata(path)
                    if cancelled.is_set() or self._destroying.is_set() or old is None or row is None:
                        return
                    if (row.sync_status != SyncStatus.CLEAN or row.link_target is not None
                            or old.st_nlink != 1 or (row.size, row.last_modified) != (old.st_size, old.st_mtime)
                            or self.cache_manager.member_repairs.covers(path)):
                        return
                    identity = self._cache_identity(old)
                    exact_mtimes = {}
                    members = self._load_persisted_members(cache_path, identity, exact_mtimes=exact_mtimes)
                    witness = witnesses.enter_context(self._reserve_stale_witness(cache_path, old))

                backend, unavailable = self._member_for_revalidation(path)
                if backend is None:
                    for name in unavailable:
                        self._note_revalidation_outage(name, "unavailable")
                    return
                with self._member_checks_lock:
                    check = self._member_checks.get(path)
                    if check is not None and check.cache_identity == identity:
                        members = dict(check.members)
                        exact_mtimes = dict(check.mtime_ns)
                    forced = backend.name in self._recheck.get(path, ())
                listed_at = self._listing_confirms_baseline(resolved, backend, members,
                                                           exact_mtimes.get(backend.name), refresh)
                if listed_at is not None:
                    self._finish_cached_validation(
                        resolved, old, row, cancelled, listed_at,
                        verified_refresh_at=refresh.published_at if refresh is not None else None,
                    )
                    return

                checked_at = time.monotonic()
                try:
                    observed = backend.stat(path)
                except FileNotFoundError:
                    if forced and self._absent_on_every_member(path):
                        self._finish_cached_validation(resolved, old, row, cancelled, checked_at,
                                                       remove=True, removal_only=removal_only)
                    return
                except PermissionError:
                    self._apply_validation_denial(resolved, backend, witness, cancelled, read_denied=True)
                    return
                mode = getattr(observed, "st_mode", None)
                if os.geteuid() != 0 and type(mode) is int:
                    read_denied, write_denied = not mode & stat.S_IRUSR, not mode & stat.S_IWUSR
                    if read_denied or write_denied:
                        self._apply_validation_denial(
                            resolved, backend, witness, cancelled,
                            read_denied=read_denied, write_denied=write_denied,
                        )
                    if read_denied:
                        return
                if removal_only or type(mode) is not int or not stat.S_ISREG(mode):
                    return
                if member_generation(observed) is None:
                    return
                self._revalidate_outages.discard(backend.name)
                updates, mtimes = self._member_baseline(backend.name, observed)
                stamp = updates.get(backend.name)
                if stamp is None:
                    return
                baseline = members.get(backend.name)
                if backend.name in mtimes and backend.name in exact_mtimes and baseline is not None:
                    changed = (stamp[0], mtimes[backend.name]) != (baseline[0], exact_mtimes[backend.name])
                else:
                    changed = stamp != baseline if baseline is not None else (
                        observed.st_size != old.st_size or observed.st_mtime > old.st_mtime)
                if not forced and not changed:
                    self._finish_cached_validation(resolved, old, row, cancelled, checked_at,
                                                   baselines=updates, exact_mtimes=mtimes)
                    return

                if cancelled.is_set() or self._destroying.is_set() or not backend.is_available():
                    return
                with self._fd_lock:
                    if self._defer_for_buffered_reader_locked(path):
                        return
                try:
                    with self.cache_manager.stage_cache_copy(
                        backend, path, cache_path, observed,
                        expected_size=observed.st_size, replace_identity=identity, evict=False,
                    ) as staged:
                        if staged is not None:
                            self._finish_cached_validation(resolved, old, row, cancelled, checked_at,
                                                           staged=staged, backend=backend)
                except Exception:
                    if self.cache_manager.fill_read_denied():
                        self._apply_validation_denial(resolved, backend, witness, cancelled, read_denied=True)
                    raise
        except Exception as exc:
            self.logger.debug("Cached file validation did not publish for %s: %r", path, exc)
        finally:
            self.cache_manager.take_fill_errno()

    def _apply_validation_denial(self, resolved: ResolvedPath, backend: Backend,
                                 witness: StaleWitness, cancelled: threading.Event, *,
                                 read_denied: bool = False, write_denied: bool = False) -> None:
        path, cache_path = resolved.canonical_path, resolved.cache_path
        # Admission may hold the path lock while a denial arrives. Record
        # the observed denial first on its live inode witness. Descriptor
        # admission checks the same witness under this lock.
        with self._member_checks_lock:
            if (cancelled.is_set() or self._destroying.is_set()
                    or self.backends.get(backend.name) is not backend
                    or self._stale_witnesses.get(witness.key) is not witness
                    or self._stale_inode_key(cache_path) != witness.key):
                return
            if read_denied:
                witness.mark_revision += 1
                witness.discarded_marks = ()
                witness.mark = STALE_READ_DENIED
            if write_denied:
                witness.write_denied = True
            revision = witness.mark_revision

        with self._path_locked(path), self._validation_commit_lock, self._member_checks_lock:
            if (self._destroying.is_set()
                    or self._stale_witnesses.get(witness.key) is not witness
                    or self._stale_inode_key(cache_path) != witness.key):
                return
            if read_denied and witness.mark_revision == revision and witness.mark == STALE_READ_DENIED:
                with self._verified_cache_metadata(cache_path, witness.key) as (fd, _):
                    self._persist_stale_witness(fd, cache_path, witness)
            if write_denied and witness.write_denied:
                self._persist_member_write_denial(cache_path, witness)

    def _validation_commit_row(self, resolved, old, row, checked_at, verified_refresh_at):
        path, cache_path = resolved.canonical_path, resolved.cache_path
        refresh = self.namespace.last_explicit_refresh(resolved.parent_dir)
        if (refresh is not None and checked_at < refresh.published_at
                and verified_refresh_at != refresh.published_at):
            return None
        current = regular_file_stat(cache_path)
        metadata = self.state_manager.get_file_metadata(path)
        repairs = self.cache_manager.member_repairs
        if (current is None or metadata is None or current.st_dev != old.st_dev
                or self._cache_identity(current) != self._cache_identity(old)
                or current.st_ctime_ns != old.st_ctime_ns
                or metadata.dirty_generation != row.dirty_generation
                or metadata.sync_status != SyncStatus.CLEAN
                or repairs.covers(path) or repairs.kept_inode(cache_path) is not None
                or any(entry.canonical_path == path and not self._is_read_only_open(entry.flags)
                       for entry in self._fd_map.values())):
            return None
        return metadata

    def _finish_cached_validation(self, resolved, old, row, cancelled, checked_at, *,
                                  baselines=None, exact_mtimes=None, staged=None, backend=None,
                                  remove=False, removal_only=False, verified_refresh_at=None):
        path, cache_path = resolved.canonical_path, resolved.cache_path
        with self._path_locked(path), self._validation_commit_lock:
            if cancelled.is_set() or self._destroying.is_set():
                return
            if staged is not None:
                self._publish_cached_validation(resolved, old, row, checked_at, staged, backend)
                return
            with self.cache_manager.cache_size_change(), self.state_manager.metadata_lock, self._fd_lock:
                if self._validation_commit_row(resolved, old, row, checked_at, verified_refresh_at) is None:
                    return
                if not remove:
                    self._store_member_check(path, cache_path, self._cache_identity(old),
                                             baselines or {}, exact_mtimes=exact_mtimes,
                                             verified_at=checked_at, verified_refresh_at=verified_refresh_at)
                    return
                if self._defer_for_buffered_reader_locked(path, removal_only=removal_only):
                    return
                cache_path.unlink()
                self.state_manager.delete_file(path)
                self._forget_member_check(path, path_gone=True)
            self.namespace.record_local_child(self._resolve_path(path))

    def _publish_cached_validation(self, resolved, old, row, checked_at, staged, backend):
        path, cache_path = resolved.canonical_path, resolved.cache_path

        def before_replace(held):
            if (self._validation_commit_row(resolved, old, row, checked_at, None) is None
                    or self._last_good_mark(cache_path) == STALE_READ_DENIED):
                return False
            if held and self._defer_for_buffered_reader_locked(path):
                return False
            derived = {self.MEMBER_STAT_XATTR, MEMBER_ATTRS_XATTR, STALE_LAST_GOOD_XATTR,
                       self.CACHE_METADATA_XATTR, PREFIX_XATTR, self.CHECKSUM_XATTR}
            for name in os.listxattr(cache_path, follow_symlinks=False):
                if name.startswith("user.") and name not in derived:
                    value = os.getxattr(cache_path, name, follow_symlinks=False)
                    os.setxattr(staged.path, name, value, follow_symlinks=False)
            return True

        if not self.cache_manager.publish_staged_cache_copy(staged, before_replace=before_replace):
            return
        with self.state_manager.metadata_lock:
            current = regular_file_stat(cache_path)
            metadata = self.state_manager.get_file_metadata(path)
            if (current is None or metadata is None
                    or (current.st_dev, current.st_ino) != (staged.stat.st_dev, staged.stat.st_ino)):
                return
            metadata.size = current.st_size
            metadata.last_modified = current.st_mtime
            metadata.checksum = None
            self.state_manager.set_file_metadata(metadata)
            self._record_fetched(path, cache_path, backend, staged.member_stat, checked_at,
                                 read_verified=True)

    def _revalidate_cached_file(self, resolved: ResolvedPath, witnesses: contextlib.ExitStack,
                                keep_named: bool = False, *, reads_bytes: bool = True,
                                read_only: bool = False) -> Optional[OSError]:
        """Refetch a CLEAN cached file whose member copy changed.

        A write-capable open checks fresh content synchronously. A reader
        with no current grant also resolves permission before returning a
        descriptor. Fresh content needs only the read permission probe when
        its grant has expired. Older content is checked against the fastest
        available holder in the index. The member's copy changed when:

        - with a baseline for that member (its stat when the cache file was
          last known to match it: at a full or streamed fetch, after a sync, or at the last
          check; kept in memory and in the cache file's xattr): size or
          mtime differ from it;
        - without one (a member never checked, a stat that failed before a
          fetch, an xattr that could not be written): the size differs from the cache
          file's, or the member's mtime is later than the cache file's. A
          fetch keeps the member mtime (local, rsync) or stamps the fetch
          time (SFTP), so an unchanged member is not later unless its clock
          is ahead; the refetch then records a baseline, so that costs one
          refetch, not one per check.

        Before the stat, a listing of the parent no older than
        revalidate_after that shows the member's baseline unchanged stands in
        for it (_listing_confirms_baseline); a listing is never used to
        decide that something changed.

        A changed copy goes through _invalidate_file_cache, which keeps a
        file that became DIRTY or has a writer open; whatever is no longer
        cached is then fetched by the caller as usual, pinned to the member
        that was checked (_select_backend_for_read). If that member is gone
        by then, another supplies the bytes and the checked member is marked
        for a forced refetch at its next check (_recheck), so the change is
        never adopted as a baseline unseen. An unavailable member,
        an inconclusive stat or a member that no longer has the file keeps
        the cached copy. A read denial is applied before attempting a fill.

        A buffered reader can defer publication until its last release.
        """
        canonical_path = resolved.canonical_path
        cache_path = resolved.cache_path
        with self._member_checks_lock:
            check = self._member_checks.get(canonical_path)
        refresh = self.namespace.last_explicit_refresh(resolved.parent_dir)
        authority_current = self._current_read_authority(resolved) if reads_bytes else False
        content_current = self._member_check_is_fresh(check, refresh)
        if content_current and (not reads_bytes or authority_current):
            return
        if self._holders_still_unreachable(canonical_path):
            return

        metadata = self.state_manager.get_file_metadata(canonical_path)
        if metadata is None or metadata.sync_status != SyncStatus.CLEAN:
            return
        try:
            cache_stat = os.lstat(str(cache_path))
        except OSError:
            return
        identity = self._cache_identity(cache_stat)
        if check is not None and check.cache_identity == identity:
            members, exact_mtimes = check.members, check.mtime_ns
        else:
            exact_mtimes = {}
            members = self._load_persisted_members(cache_path, identity, exact_mtimes=exact_mtimes)

        backend, unavailable = self._member_for_revalidation(canonical_path)
        previous = self._bound_read_authority(resolved, check, cache_stat) if reads_bytes else None
        if backend is None:
            # Not recorded as checked: the first open after a holder
            # answers again must revalidate. Until then (or until the age
            # passes) opens skip the index queries too.
            for name in unavailable:
                self._note_revalidation_outage(name, "unavailable")
            if unavailable:
                with self._member_checks_lock:
                    self._revalidate_unreachable[canonical_path] = (
                        time.monotonic(), tuple(unavailable))
            return

        exact_mtime = exact_mtimes.get(backend.name)
        stale_mark = self._last_good_mark(cache_path)
        marked_stale = stale_mark is not None
        if content_current and marked_stale:
            return
        listed_at = (None if marked_stale or content_current else
                     self._listing_confirms_baseline(resolved, backend, members, exact_mtime, refresh))
        witness = None
        if listed_at is None or (reads_bytes and not authority_current):
            # Reserve before the probe can learn a denial. Keep the reservation
            # through any in-place fill, whose confirmation can also deny access.
            try:
                witness = witnesses.enter_context(self._reserve_stale_witness(cache_path, cache_stat))
            except FuseOSError as exc:
                if (stale_mark == STALE_READ_DENIED
                        and exc.errno in (errno.EAGAIN, errno.EMFILE, errno.ENFILE)
                        and self._last_good_mark(cache_path) == STALE_READ_DENIED):
                    # No safe new probe, but the existing denial still decides
                    # admission. No member or descriptor is needed to enforce it.
                    return
                raise
        if content_current:
            authority = self._confirm_read_authority(resolved, backend, previous, witness)
            if authority is not None:
                with self._member_checks_lock:
                    current = self._member_checks.get(canonical_path)
                    if current is not None and current.cache_identity == identity:
                        self._member_checks[canonical_path] = dataclasses.replace(
                            current, read_authority=authority,
                        )
            return
        if listed_at is not None:
            authority = (self._confirm_read_authority(resolved, backend, previous, witness)
                         if reads_bytes and not authority_current else None)
            # Dated from the member read behind the listing, not from now:
            # a stat at that moment would have expired at listed_at + age,
            # so this check must too. The baseline tuple is carried over
            # deliberately (not rebuilt as a fresh observation): a
            # concurrent post-sync drop of it then goes through, which at
            # worst costs one refetch.
            self._store_member_check(canonical_path, cache_path, identity, {},
                                     verified_at=listed_at, read_authority=authority,
                                     verified_refresh_at=refresh.published_at if refresh is not None else None)
            return

        checked_at = time.monotonic()
        try:
            member_stat = backend.stat(canonical_path)
        except FileNotFoundError:
            if read_only:
                with self._member_checks_lock:
                    pending = self._pending_validations.get(canonical_path)
                    if pending is not None and pending.removal_only:
                        pending.follow_up = False
                        return
                    if canonical_path in self._deferred_validations:
                        self._deferred_validations[canonical_path] = False
                        return
            # The member may have lost the file or its disk; the cached copy
            # may be the only one left, so it stays.
            self.logger.info("revalidate: %s no longer has %s; keeping the cached copy",
                             backend.label, canonical_path)
            # No newer version can replace it: a stale mark would only wedge
            # writers on the one copy left.
            self._clear_stale_last_good(cache_path, witness.key)
            self._store_member_check(canonical_path, cache_path, identity, {}, verified_at=checked_at)
            return
        except PermissionError:
            self._invalidate_read_denied(resolved, witness)
            raise
        except Exception as exc:
            # Counts as a check, so a member that fails without being marked
            # unavailable is not stat'd at every open.
            self._note_revalidation_outage(backend.name, f"stat failed: {exc!r}")
            self._store_member_check(canonical_path, cache_path, identity, {}, verified_at=checked_at)
            return
        if backend.name in self._revalidate_outages:
            self._revalidate_outages.discard(backend.name)
            self.logger.info("Revalidating cached files against %s again", backend.label)

        size = getattr(member_stat, "st_size", None)
        updates, observed_mtimes = self._member_baseline(backend.name, member_stat)
        observed = updates.get(backend.name)
        observed_exact = observed_mtimes.get(backend.name)
        with self._member_checks_lock:
            must_refetch = (stale_mark == STALE_READ_DENIED
                            or backend.name in self._recheck.get(canonical_path, ()))
        mode = getattr(member_stat, "st_mode", None)
        if os.geteuid() != 0 and type(mode) is int:
            if not mode & stat.S_IWUSR:
                with self._member_checks_lock:
                    self._persist_member_write_denial(cache_path, witness)
            if not mode & stat.S_IRUSR:
                # The denial is already known. No capacity check or failed
                # refresh may make the old copy readable again.
                self._invalidate_read_denied(resolved, witness)
                raise FuseOSError(errno.EACCES)
        baseline = members.get(backend.name)
        if observed is None and not must_refetch:
            # No mtime: only a known size that differs from the cached copy's
            # is evidence of a change (refetched below); otherwise a member
            # that supplies no version token cannot tell one, so the copy is
            # kept and the check counted, and the next opens within the age
            # are free.
            if size is None or size == cache_stat.st_size:
                if size is not None and baseline is None and not members:
                    # A size is sufficient for a member that has never
                    # supplied a version. It cannot confirm a known token.
                    self._clear_stale_last_good(cache_path, witness.key)
                authority = (self._confirm_read_authority(resolved, backend, previous, witness)
                             if reads_bytes and not authority_current else None)
                self._store_member_check(canonical_path, cache_path, identity, {},
                                         verified_at=checked_at, read_authority=authority)
                return
            must_refetch = True
        if baseline is not None:
            # Prefer precise observations when both are available. A legacy
            # baseline retains the resolution of its recorded float.
            exact_pair = exact_mtime is not None and observed_exact is not None
            if exact_pair:
                matches = (size, observed_exact) == (baseline[0], exact_mtime)
            else:
                matches = observed == baseline
            changed = must_refetch or not matches
            if marked_stale and exact_mtime is not None and not exact_pair:
                matches = False  # a float observation cannot confirm an exact baseline
        else:
            matches = (size == cache_stat.st_size
                       and _member_mtime_ns(member_stat) == cache_stat.st_mtime_ns)
            changed = (must_refetch or size != cache_stat.st_size
                       or observed[1] > cache_stat.st_mtime)
        if not changed:
            authority = (self._confirm_read_authority(
                resolved, backend, previous, witness, verified_stat=member_stat if matches else None,
            ) if reads_bytes and not authority_current else None)
            if matches:
                self._clear_stale_last_good(cache_path, witness.key)
            # Do not let a partial check replace stronger evidence or an
            # older observation become the baseline on a marked copy.
            if ((marked_stale and not matches)
                    or (exact_mtime is not None and observed_exact is None)):
                updates, observed_mtimes = {}, {}
            self._store_member_check(canonical_path, cache_path, identity, updates,
                                     exact_mtimes=observed_mtimes, verified_at=checked_at,
                                     read_authority=authority)
            return

        with self._fd_lock:
            deferred = self._defer_for_buffered_reader_locked(canonical_path, read_only=True)
        if deferred:
            # Leave the buffered generation in place. A writer cannot edit
            # those stale bytes. A reader still needs current permission.
            if not read_only:
                raise FuseOSError(errno.EAGAIN)
            if reads_bytes and not authority_current:
                authority = self._confirm_read_authority(resolved, backend, previous, witness)
                self._store_member_check(canonical_path, cache_path, identity, {},
                                         verified_at=0, read_authority=authority)
            return

        self.logger.info("revalidate: %s changed on %s; refetching", canonical_path, backend.label)
        with self._member_checks_lock:
            # A recheck mark stays until this member supplies the bytes
            # (_clear_recheck): the invalidation below may be refused.
            self._refetch_pins[canonical_path] = backend
            self._pinned_stats[canonical_path] = (backend, member_stat, checked_at)
        if keep_named and self._may_refresh_in_place(resolved, cache_stat):
            # Hold the eviction pin from the stale mark through registration
            # of the replacement or fallback descriptor, even if filling fails.
            with self._fd_lock:
                self._refreshing.add(canonical_path)
            marked = self._mark_last_good_stale(cache_path, witness)
        else:
            marked = False
        if marked:
            # The copy stays named (the last good one) while the open stages
            # the refetch beside it; only a verified copy (a new inode, never
            # marked) replaces it (_ensure_file_in_cache, replace_identity).
            # It is marked stale first, so a crash mid-refresh restarts with
            # the copy marked; if the mark cannot be written, the copy takes
            # the invalidation below instead (no writer is ever admitted on
            # unmarked bytes known to be old).
            self._refresh_pending[canonical_path] = (identity, witness)
            return
        repair_error = self._invalidate_file_cache(resolved.requested_path)
        if repair_error is not None:
            # The member has another version. Keep the retained inode
            # stale and leave the check due after failed repair or removal.
            self._mark_last_good_stale(cache_path, witness)
            return repair_error
        if self.cache_manager.is_cached(resolved.requested_path):
            # Kept (a writer is open, or it turned out to be a lost write):
            # do not stat again before the age passes; the baselines stay,
            # so the next check still sees the change.
            try:
                kept_identity = self._cache_identity(os.lstat(str(cache_path)))
            except OSError:
                return
            with self._member_checks_lock:
                self._refetch_pins.pop(canonical_path, None)
                self._pinned_stats.pop(canonical_path, None)
            if kept_identity == identity:
                self._store_member_check(canonical_path, cache_path, identity, {}, verified_at=checked_at)
        else:
            with self._member_checks_lock:
                self._member_checks.pop(canonical_path, None)

    def _may_refresh_in_place(self, resolved: ResolvedPath, cache_stat: os.stat_result) -> bool:
        """Whether a changed copy can stay named while its refetch stages:
        only a CLEAN copy whose row describes it (no lost write) with no
        writable descriptor open; anything dirty, unsynced or sole
        authoritative goes the ordinary invalidation way, which keeps it."""
        row = self.state_manager.get_file_metadata(resolved.canonical_path)
        if (row is None or row.sync_status != SyncStatus.CLEAN
                or row.size != cache_stat.st_size or row.last_modified != cache_stat.st_mtime):
            return False
        with self._fd_lock:
            return not any(
                (entry.virtual_path == resolved.requested_path
                 or entry.canonical_path == resolved.canonical_path)
                and entry.prefetch_session is None
                and not self._is_read_only_open(entry.flags)
                for entry in self._fd_map.values())

    def _invalidate_read_denied(self, resolved: ResolvedPath, witness: StaleWitness) -> None:
        # A refused invalidation can retain the bytes, so record the read
        # denial before trying to unlink them.
        try:
            self._mark_last_good_stale(resolved.cache_path, witness, read_denied=True)
            error = self._invalidate_file_cache(resolved.requested_path, expected_inode=witness.key)
            if error is not None:
                raise error
        except Exception as exc:
            self.logger.warning("could not invalidate read-denied copy %s: %s",
                                resolved.cache_path, exc)

    @contextlib.contextmanager
    def _reserve_stale_witness(self, cache_path: Path, expected: os.stat_result):
        """Make room to remember a live check even if writing its marker fails."""
        with self._member_checks_lock:
            witness = self._acquire_stale_witness(cache_path, expected)
        try:
            yield witness
        finally:
            self._finish_stale_check(witness)

    def _acquire_stale_witness(self, cache_path: Path, expected: os.stat_result) -> StaleWitness:
        """Reserve one active use under the member-check lock."""
        key = expected.st_dev, expected.st_ino
        witness = self._stale_witnesses.get(key)
        if witness is None:
            if len(self._stale_witnesses) >= self._STALE_WITNESS_LIMIT:
                self._reap_stale_witnesses()
            if len(self._stale_witnesses) >= self._STALE_WITNESS_LIMIT:
                raise FuseOSError(errno.EAGAIN)
            try:
                fd = os.open(cache_path, os.O_PATH | os.O_NOFOLLOW)
                try:
                    actual = os.fstat(fd)
                    if (actual.st_dev, actual.st_ino) != key:
                        raise FuseOSError(errno.EAGAIN)
                except BaseException:
                    os.close(fd)
                    raise
            except OSError as exc:
                raise FuseOSError(exc.errno or errno.EIO) from exc
            witness = self._stale_witnesses[key] = StaleWitness(fd, key)
        witness.checks += 1
        return witness

    def _finish_stale_check(self, witness: StaleWitness) -> None:
        with self._member_checks_lock:
            witness.checks -= 1
            self._release_stale_witness(witness)

    def _release_stale_witness(self, witness: StaleWitness) -> None:
        """Under the member-check lock, close references that protect no name."""
        if self._stale_witnesses.get(witness.key) is not witness:
            return  # publication may have already closed it
        try:
            idle = (not witness.checks and witness.mark is None
                    and not witness.write_denied and not witness.discarded_marks)
            if idle or os.fstat(witness.fd).st_nlink == 0:
                del self._stale_witnesses[witness.key]
                os.close(witness.fd)
        except OSError as exc:
            # A cleanup failure cannot undo an already committed replacement.
            self.logger.warning("could not reap cache access witness %s: %s", witness.key, exc)

    def _reap_stale_witnesses(self) -> None:
        # Also covers eviction or replacement outside the foreground
        # open/rename/unlink paths. Keep aliases until the last link goes.
        for witness in list(self._stale_witnesses.values()):
            self._release_stale_witness(witness)

    @contextlib.contextmanager
    def _refresh_descriptor_guard(self, identity):
        """Order replacement and retirement against registration and close."""
        with self._fd_lock:
            if identity in self._closing_refresh_inodes.values():
                yield True
                return
            for entry in self._fd_map.values():
                try:
                    st = os.fstat(entry.real_fd)
                except OSError:
                    continue
                if (st.st_dev, st.st_ino) == identity:
                    yield True
                    return
            yield False

    def _reap_stale_inode(self, st: os.stat_result) -> None:
        with self._member_checks_lock:
            witness = self._stale_witnesses.get((st.st_dev, st.st_ino))
            if witness is not None:
                self._release_stale_witness(witness)

    def _close_stale_witnesses(self) -> None:
        with self._member_checks_lock:
            for witness in self._stale_witnesses.values():
                os.close(witness.fd)
            self._stale_witnesses.clear()

    @staticmethod
    @contextlib.contextmanager
    def _verified_cache_metadata(cache_path: Path, key: Tuple[int, int]):
        """Bind a short metadata operation to the inode it is intended for."""
        fd = os.open(cache_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            local = os.fstat(fd)
            if (local.st_dev, local.st_ino) != key:
                raise FuseOSError(errno.EAGAIN)
            yield fd, local
        finally:
            os.close(fd)

    def _mark_last_good_stale(self, cache_path: Path, witness: StaleWitness,
                              *, read_denied: bool = False) -> bool:
        """Remember this inode's admission restriction. Return whether it persisted."""
        with self._member_checks_lock:
            if self._stale_witnesses.get(witness.key) is not witness:
                raise FuseOSError(errno.EAGAIN)
            witness.mark_revision += 1
            witness.discarded_marks = ()
            if read_denied or witness.mark == STALE_READ_DENIED:
                witness.mark = STALE_READ_DENIED
            else:
                witness.mark = b"1"
            with self._verified_cache_metadata(cache_path, witness.key) as (fd, _):
                # Keep a durable denial and never overwrite unknown evidence.
                durable = self._read_stale_mark(fd)
                if durable == STALE_READ_DENIED or durable == witness.mark:
                    self._forget_stale_witness(witness)
                    return True
                return self._persist_stale_witness(fd, cache_path, witness)

    def _persist_stale_witness(self, fd: int, cache_path: Path, witness: StaleWitness) -> bool:
        """Persist the effective mark under the member-check lock."""
        try:
            os.setxattr(fd, STALE_LAST_GOOD_XATTR, witness.mark)
        except OSError as exc:
            self.logger.warning("could not mark %s stale: %s", cache_path, exc)
            return False
        self._forget_stale_witness(witness)
        return True

    def _forget_stale_witness(self, witness: StaleWitness) -> None:
        witness.mark = None
        self._release_stale_witness(witness)

    @staticmethod
    def _stale_inode_key(cache_path: Path) -> Optional[Tuple[int, int]]:
        try:
            st = os.lstat(cache_path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise FuseOSError(exc.errno or errno.EIO) from exc
        return (st.st_dev, st.st_ino) if stat.S_ISREG(st.st_mode) else None

    def _last_good_mark(self, cache_path: Path) -> Optional[bytes]:
        """Read the persisted or remembered restriction for the named inode."""
        with self._member_checks_lock:
            key = self._stale_inode_key(cache_path)
            if key is None:
                return None
            witness = self._stale_witnesses.get(key)
            if witness is None or (witness.mark is None and not witness.discarded_marks):
                return self._read_stale_mark(cache_path)
            with self._verified_cache_metadata(cache_path, key) as (fd, _):
                return self._bound_stale_mark(cache_path, fd, witness)

    def _bound_stale_mark(self, cache_path: Path, fd: int, witness: Optional[StaleWitness]) -> Optional[bytes]:
        """Read and, if needed, repair admission evidence for the pinned inode."""
        if witness is not None and witness.discarded_marks:
            return self._retry_discarded_marks(fd, witness)
        durable = self._read_stale_mark(fd)
        if witness is None or witness.mark is None:
            return durable
        mark = witness.mark
        if durable == STALE_READ_DENIED or durable == mark:
            self._forget_stale_witness(witness)
            return durable
        # Retry even offline or when a DIRTY row prevents revalidation.
        self._persist_stale_witness(fd, cache_path, witness)
        return mark

    @staticmethod
    def _read_stale_mark(target: Path | int) -> Optional[bytes]:
        try:
            if isinstance(target, int):
                return os.getxattr(target, STALE_LAST_GOOD_XATTR)
            return os.getxattr(str(target), STALE_LAST_GOOD_XATTR, follow_symlinks=False)
        except OSError as exc:
            if exc.errno not in (errno.ENODATA, getattr(errno, "ENOATTR", errno.ENODATA)):
                raise FuseOSError(exc.errno or errno.EIO) from exc
            return None

    def _is_stale_last_good(self, cache_path: Path) -> bool:
        return self._last_good_mark(cache_path) is not None

    @contextlib.contextmanager
    def _reserve_stale_discard(self, cache_path: Path, fd: int, local: os.stat_result, *,
                               reads_bytes: bool = False):
        # The ordinary descriptor pins identity before any marker lookup.
        # Caller holds the member-check lock; the pending cleanup needs
        # its own bounded witness only if marked.
        key = local.st_dev, local.st_ino
        discard = None
        witness = self._stale_witnesses.get(key)
        durable = self._read_stale_mark(fd)
        if witness is not None and witness.discarded_marks:
            durable = self._retry_discarded_marks(fd, witness)
            witness = self._stale_witnesses.get(key)
        remembered = witness.mark if witness is not None else None
        if (witness is not None and witness.write_denied
                or reads_bytes and STALE_READ_DENIED in (durable, remembered)):
            raise FuseOSError(errno.EACCES)
        if os.geteuid() != 0 and local.st_uid == os.geteuid():
            if (imported_mode_denies(fd, local, stat.S_IWUSR)
                    or reads_bytes and imported_mode_denies(fd, local, stat.S_IRUSR)):
                raise FuseOSError(errno.EACCES)
        if self._stale_inode_key(cache_path) != key:
            raise FuseOSError(errno.EAGAIN)
        marks = tuple(mark for mark in (durable, remembered) if mark is not None)
        if marks:
            witness = self._acquire_stale_witness(cache_path, local)
            discard = StaleDiscard(witness, witness.mark_revision, marks)
        try:
            yield discard
        finally:
            if discard is not None:
                discard.witness.checks -= 1
                self._release_stale_witness(discard.witness)

    @staticmethod
    def _cache_descriptor_flags(flags: int) -> int:
        if not flags & os.O_TRUNC:
            return flags
        # Linux permits O_RDONLY | O_TRUNC on a writable file. Its
        # descriptor needs write access internally for ftruncate.
        if flags & os.O_ACCMODE == os.O_RDONLY:
            flags |= os.O_RDWR
        return flags & ~os.O_TRUNC

    def _check_cached_descriptor(self, cache_path: Path, fd: int, *, reads_bytes: bool,
                                 writes_bytes: bool) -> None:
        # Called with the member-check lock held through admission or mutation.
        local = os.fstat(fd)
        witness = self._stale_witnesses.get((local.st_dev, local.st_ino))
        mark = self._bound_stale_mark(cache_path, fd, witness)
        if reads_bytes and mark == STALE_READ_DENIED:
            raise FuseOSError(errno.EACCES)
        if writes_bytes and witness is not None and witness.write_denied:
            try:
                self._persist_bound_write_denial(fd, local, witness)
            except OSError:
                pass  # The inode's witness retains the write denial.
            raise FuseOSError(errno.EACCES)
        if os.geteuid() != 0 and local.st_uid == os.geteuid():
            if (writes_bytes and imported_mode_denies(fd, local, stat.S_IWUSR)
                    or reads_bytes and imported_mode_denies(fd, local, stat.S_IRUSR)):
                raise FuseOSError(errno.EACCES)
        if writes_bytes and mark is not None:
            raise FuseOSError(errno.EAGAIN)

    def _truncate_cache_descriptor(self, cache_path: Path, fd: int, *, reads_bytes: bool) -> None:
        # The caller holds the member-check lock through mutation and, for
        # open, fd registration. Subsequent denial only governs later opens.
        with self._reserve_stale_discard(
                cache_path, fd, os.fstat(fd), reads_bytes=reads_bytes) as discard:
            os.ftruncate(fd, 0)
            self._complete_stale_discard(fd, discard)

    def _open_cache_descriptor(self, cache_path: Path, flags: int, mode: int = 0o777) -> int:
        fd = os.open(cache_path, self._cache_descriptor_flags(flags), mode)
        reads_bytes = flags & os.O_ACCMODE != os.O_WRONLY
        try:
            with self._member_checks_lock:
                if flags & os.O_TRUNC:
                    self._truncate_cache_descriptor(cache_path, fd, reads_bytes=reads_bytes)
                else:
                    self._check_cached_descriptor(cache_path, fd, reads_bytes=reads_bytes,
                                                  writes_bytes=not self._is_read_only_open(flags))
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _complete_stale_discard(self, fd: int, discard: Optional[StaleDiscard]):
        if discard is None or not discard.marks:
            return
        witness = discard.witness
        if (self._stale_witnesses.get(witness.key) is not witness
                or witness.mark_revision != discard.mark_revision):
            return
        witness.discarded_marks = discard.marks
        try:
            self._retry_discarded_marks(fd, witness)
        except OSError as exc:
            self.logger.warning("could not retire discarded marker on %s: %s", witness.key, exc)

    def _retry_discarded_marks(self, fd: int, witness: StaleWitness) -> Optional[bytes]:
        """Under the member-check lock, retire only superseded marks."""
        durable = self._read_stale_mark(fd)
        if durable in witness.discarded_marks:
            try:
                os.removexattr(fd, STALE_LAST_GOOD_XATTR)
            except OSError as exc:
                if exc.errno not in (errno.ENODATA, getattr(errno, "ENOATTR", errno.ENODATA)):
                    raise FuseOSError(exc.errno or errno.EIO) from exc
            durable = None
        witness.discarded_marks = ()
        self._forget_stale_witness(witness)
        return durable

    def _clear_stale_last_good(self, cache_path: Path, key: Tuple[int, int]) -> None:
        with self._member_checks_lock:
            witness = self._stale_witnesses.get(key)
            remembered = witness.mark if witness is not None else None
            # No mutation is needed in the common case. If the name now
            # belongs to a marked inode, the final descriptor gate sees it.
            if remembered is None and self._read_stale_mark(cache_path) is None:
                return
            with self._verified_cache_metadata(cache_path, key) as (fd, _):
                durable = self._read_stale_mark(fd)
                if STALE_READ_DENIED in (durable, remembered):
                    return
                if durable is not None:
                    try:
                        os.removexattr(fd, STALE_LAST_GOOD_XATTR)
                    except OSError as exc:
                        if exc.errno not in (errno.ENODATA, getattr(errno, "ENOATTR", errno.ENODATA)):
                            self.logger.warning("could not clear the stale mark of %s: %s", cache_path, exc)
                            return
                if witness is not None:
                    self._forget_stale_witness(witness)

    @staticmethod
    def _is_range_available(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
        return StreamingReadManager._is_range_available(ranges, start, end)

    @staticmethod
    def _first_missing_range(ranges: List[Tuple[int, int]], start: int, end: int) -> Optional[Tuple[int, int]]:
        return StreamingReadManager._first_missing_range(ranges, start, end)

    @staticmethod
    def _add_available_range(ranges: List[Tuple[int, int]], start: int, end: int):
        StreamingReadManager._add_available_range(ranges, start, end)

    @staticmethod
    def _contiguous_available_prefix(ranges: List[Tuple[int, int]], file_size: int) -> int:
        return StreamingReadManager._contiguous_available_prefix(ranges, file_size)

    def _snapshot_streaming_state(self, session: PrefetchSession, status: str) -> Dict[str, object]:
        return self._streaming_manager._snapshot_streaming_state(session, status)

    def _log_streaming_state_change(self, session: PrefetchSession, payload: Dict[str, object]):
        self._streaming_manager._log_streaming_state_change(session, payload)

    def _update_streaming_state_xattr(self, session: PrefetchSession, status: str):
        self._streaming_manager._update_streaming_state_xattr(session, status)

    def _streaming_stats_snapshot(self) -> Dict[str, object]:
        return self._streaming_manager._streaming_stats_snapshot()

    def _record_streaming_stat(self, key: str, value: int = 1):
        self._streaming_manager._record_streaming_stat(key, value)

    def _write_session_bytes(self, session: PrefetchSession, offset: int, data: bytes) -> bool:
        return self._streaming_manager._write_session_bytes(session, offset, data)

    def _fetch_range_into_session(self, session: PrefetchSession, start: int, end: int, source: str):
        return self._streaming_manager._fetch_range_into_session(session, start, end, source)

    def _ensure_streaming_range(self, session: PrefetchSession, start: int, end: int):
        return self._streaming_manager._ensure_streaming_range(session, start, end)

    def _close_streaming_session_resources(self, session: PrefetchSession):
        self._streaming_manager._close_streaming_session_resources(session)

    def _discard_unregistered_prefetch_session(self, session: PrefetchSession):
        self._streaming_manager._discard_unregistered_prefetch_session(session)

    def _cleanup_prefetch_session(self, session: PrefetchSession, status: str):
        self._streaming_manager._cleanup_prefetch_session(session, status)

    def _promote_failed_session_cache_prefix(self, session: PrefetchSession) -> bool:
        return self._streaming_manager._promote_failed_session_cache_prefix(session)

    def _cleanup_failed_session(self, session: PrefetchSession):
        self._streaming_manager._cleanup_failed_session(session)

    def _cleanup_cancelled_session(self, session: PrefetchSession):
        self._streaming_manager._cleanup_cancelled_session(session)

    def _finalize_streaming_session(self, session: PrefetchSession):
        self._streaming_manager._finalize_streaming_session(session)

    def _create_or_attach_prefetch_session(
        self, virtual_path: str, canonical_path: str, *,
        prepare_prefix_probe: Optional[Callable[[], bool]] = None,
    ) -> PrefetchSession | StreamingOpen:
        return self._streaming_manager._create_or_attach_prefetch_session(
            virtual_path, canonical_path, prepare_prefix_probe=prepare_prefix_probe,
        )

    def _release_prefetch_session(self, session: PrefetchSession):
        self._streaming_manager._release_prefetch_session(session)

    def _unindexed_prefix_marker(self, canonical_path: str, cache_path: Path) -> Optional[bytes]:
        # The usual cached open only needs the local marker check.
        try:
            marker = os.getxattr(cache_path, PREFIX_XATTR, follow_symlinks=False)
        except OSError as exc:
            if exc.errno in (errno.ENOENT, errno.ENODATA, errno.ENOTSUP, errno.EOPNOTSUPP):
                return None
            # An unreadable marker cannot clear the mutation or refill fence.
            raise FuseOSError(exc.errno or errno.EIO) from exc
        return marker if self.state_manager.get_file_metadata(canonical_path) is None else None

    def _is_unindexed_prefix(self, canonical_path: str, cache_path: Path) -> bool:
        """Whether the cached file is a failed stream's prefix the index does not describe."""
        return self._unindexed_prefix_marker(canonical_path, cache_path) is not None

    @staticmethod
    def _prefix_source(cache_path: Path, marker: bytes) -> Optional[str]:
        local = regular_file_stat(cache_path)
        return streaming_prefix_source(marker, local) if local is not None else None

    def _check_prefix_refetchable(self, canonical_path: str, cache_path: Path, marker: bytes):
        if self._prefix_source(cache_path, marker) is None:
            self.logger.warning("kept streaming prefix with unknown provenance: %s", canonical_path)
            raise FuseOSError(errno.EIO)

    def _prefix_needs_refetch(self, resolved: ResolvedPath) -> bool:
        marker = self._unindexed_prefix_marker(resolved.canonical_path, resolved.cache_path)
        if marker is None:
            return False
        source = self._prefix_source(resolved.cache_path, marker)
        backend = self.backends.get(source) if source is not None else None
        if backend is not None:
            return backend.is_available()
        if not self._backend_availability()[0]:
            return False
        self.logger.warning("kept streaming prefix without a known source: %s", resolved.canonical_path)
        raise FuseOSError(errno.EIO)

    def _has_known_offline_prefix(self, canonical_path: str, cache_path: Path) -> bool:
        marker = self._unindexed_prefix_marker(canonical_path, cache_path)
        if marker is None:
            return False
        source = self._prefix_source(cache_path, marker)
        backend = self.backends.get(source) if source is not None else None
        return backend is not None and not backend.is_available()

    def _reserve_prefix_refill(
        self, resolved: ResolvedPath, witnesses: contextlib.ExitStack,
    ) -> Optional[PrefixRefill]:
        cache_path = resolved.cache_path
        marker = self._unindexed_prefix_marker(resolved.canonical_path, cache_path)
        if marker is None:
            return None
        local = regular_file_stat(cache_path)
        source = streaming_prefix_source(marker, local) if local is not None else None
        if source is None:
            return None
        try:
            witness = witnesses.enter_context(self._reserve_stale_witness(cache_path, local))
        except FuseOSError as exc:
            if (exc.errno in (errno.EAGAIN, errno.EMFILE, errno.ENFILE)
                    and self._stale_inode_key(cache_path) == (local.st_dev, local.st_ino)
                    and self._read_stale_mark(cache_path) == STALE_READ_DENIED):
                # Without room for a probe, the existing marker decides.
                raise FuseOSError(errno.EACCES) from exc
            raise
        return PrefixRefill(source, witness)

    def _note_prefix_read_denial(self, path: Path, refill: Optional[PrefixRefill], source: str) -> None:
        if refill is not None and refill.source == source:
            refill.read_denied = True
            try:
                self._mark_last_good_stale(path, refill.witness, read_denied=True)
            except OSError as exc:
                # Keep the refill's source errno. The witness still protects
                # this inode if its original name no longer identifies it.
                self.logger.warning("could not persist prefix read denial for %s: %s", path, exc)

    def _set_aside_unindexed_prefix(self, canonical_path: str, cache_path: Path) -> Optional[Path]:
        """Set a known-clean prefix aside under the promotion and descriptor locks.

        Keep it beside the path under the partial suffix, which startup
        sweeps if the refetch is interrupted. Return None when there is no
        prefix to move or an open descriptor holds it.
        """
        aside = cache_path.parent / f".storage-prefix-{secrets.token_hex(8)}{self._PARTIAL_SUFFIX}"
        with self.state_manager.metadata_lock:
            marker = self._unindexed_prefix_marker(canonical_path, cache_path)
            if marker is None:
                return None
            self._check_prefix_refetchable(canonical_path, cache_path, marker)
            with self._descriptor_guard(canonical_path) as is_open:
                if is_open:
                    return None
                try:
                    self._forget_cached_copy_attrs(canonical_path)
                    os.rename(cache_path, aside)
                except OSError:
                    return None
        return aside

    def _restore_set_aside_prefix(
        self, canonical_path: str, aside: Path, cache_path: Path, restore: bool, *,
        replace_failed_output: bool = True,
    ):
        """Put a set-aside prefix back or discard it after a replacement.

        The saved copy is removed only once it is back at the cache path or
        a refetch took ownership. A failed command's unmarked output can be
        removed for the prefix while the path has neither an index row nor
        an open descriptor. If the prefix cannot go back
        (the guards, or a cache filesystem with neither hard links nor
        RENAME_NOREPLACE), it stays beside the path under the partial
        suffix, which the restart sweep removes, and a warning is logged.
        """
        if not restore:
            try:
                aside.unlink()
            except OSError:
                pass
            self.cache_manager.mark_cache_size_dirty()
            return
        restored = False
        with self.state_manager.metadata_lock:
            if self.state_manager.get_file_metadata(canonical_path) is None:
                with self._descriptor_guard(canonical_path) as is_open:
                    if not is_open:
                        restored = self._put_back_prefix(
                            canonical_path, aside, cache_path, replace_failed_output,
                        )
        if not restored:
            self.logger.warning(
                "a cached prefix could not be restored after a failed replacement; kept beside its path",
            )
        self.cache_manager.mark_cache_size_dirty()

    def _put_back_prefix(
        self, canonical_path: str, aside: Path, cache_path: Path, replace_failed_output: bool,
    ) -> bool:
        """Move aside back onto cache_path without replacing; caller holds the guards."""
        try:
            if replace_failed_output and os.path.lexists(cache_path):
                if self._is_unindexed_prefix(canonical_path, cache_path):
                    return False
                os.unlink(cache_path)  # a failed command's output
        except OSError:
            return False
        try:
            os.link(aside, cache_path)
        except FileExistsError:
            return False
        except OSError as exc:
            if exc.errno not in LINK_UNSUPPORTED:
                return False
            try:
                return rename_noreplace(aside, cache_path)
            except OSError:
                return False
        try:
            aside.unlink()
        except OSError:
            pass  # a second name for the restored prefix; the restart sweep removes it
        return True

    def _finish_saved_prefix(self, resolved: ResolvedPath, refill: Optional[PrefixRefill], *, restore: bool):
        if refill is not None and refill.saved_path is not None:
            aside = refill.saved_path
            refill.saved_path = None
            self._restore_set_aside_prefix(
                resolved.canonical_path, aside, resolved.cache_path,
                restore=restore, replace_failed_output=False,
            )

    def _fetch_canonical_file(
        self, resolved: ResolvedPath, backend: Backend, member_stat, confirmed: list, *,
        preserve_prefix: bool, replace_identity: Optional[tuple], reads_bytes: bool,
        witnesses: contextlib.ExitStack, prefix_refill: Optional[PrefixRefill],
    ) -> CacheFetch:
        """Use the ordinary confirmed copy, keeping a known-clean prefix through failure."""
        canonical_path, cache_path = resolved.canonical_path, resolved.cache_path
        aside = prefix_refill.saved_path if prefix_refill is not None else None
        if aside is not None:
            prefix_refill.saved_path = None  # This transfer now owns the saved inode.
        elif (preserve_prefix and replace_identity is None
                and self._is_unindexed_prefix(canonical_path, cache_path)):
            if prefix_refill is None:
                prefix_refill = self._reserve_prefix_refill(resolved, witnesses)
            self._record_streaming_stat("streaming_prefix_refetches", 1)
            aside = self._set_aside_unindexed_prefix(canonical_path, cache_path)
            if aside is None and self._is_unindexed_prefix(canonical_path, cache_path):
                raise FuseOSError(errno.EAGAIN)
        replaced = False
        try:
            outcome = self.cache_manager.cache_file_result(
                resolved.requested_path, backend, canonical_path, member_stat=member_stat,
                confirmed=confirmed, replace_identity=replace_identity, reads_bytes=reads_bytes,
            )
            if outcome == CacheFetch.FAILED and not self.cache_manager.fill_errno_noted():
                # A bookkeeping failure after publication counts as an install
                # only while this fill's inode remains named. Settle that before
                # deciding whether to restore the saved prefix.
                installed = self.cache_manager.fill_installed_identity()
                after = regular_file_stat(cache_path) if installed is not None else None
                if after is not None and cache_identity(after) == installed:
                    outcome = CacheFetch.INSTALLED
            replaced = outcome == CacheFetch.INSTALLED or (
                outcome == CacheFetch.ALREADY_CACHED and self._whole_file_cached(resolved)
            )
            return outcome
        finally:
            if not replaced and self.cache_manager.fill_read_denied():
                self._note_prefix_read_denial(aside or cache_path, prefix_refill, backend.name)
            if aside is not None:
                self._restore_set_aside_prefix(
                    canonical_path, aside, cache_path, restore=not replaced, replace_failed_output=False,
                )

    def _ensure_file_in_cache(self, resolved: ResolvedPath, *,
                              replace_identity: Optional[tuple] = None,
                              require_whole: bool = False,
                              reads_bytes: bool = False,
                              prefix_refill: Optional[PrefixRefill] = None) -> bool:
        """
        Ensure a file is in the cache, downloading or recomputing if necessary

        An online read-only reopen of a promoted prefix requires a whole
        file. Keep the prefix until a member has been selected for the copy.

        Returns:
            True if file is available in cache, False otherwise
        """
        canonical_path = resolved.canonical_path
        cache_path = resolved.cache_path

        # Check if already cached (a refresh in place fetches over it)
        if (
            replace_identity is None
            and self.cache_manager.is_cached(resolved.requested_path)
            and (not require_whole or not self._is_unindexed_prefix(canonical_path, cache_path))
        ):
            self._finish_saved_prefix(resolved, prefix_refill, restore=False)
            if not resolved.backend_name:
                # A CLEAN row older than the file means a write's row update
                # was lost; the file is dirty whatever the row says.
                self.cache_manager.heal_stale_clean(canonical_path, cache_path)
            return True

        # If a backend is explicitly requested (conflict suffix), bypass replication manager.
        if resolved.backend_name:
            backend = self.backends.get(resolved.backend_name)

            # The probe stays outside the try: its errors propagate, as
            # they always have; only a failed transfer falls back below.
            with self.cache_manager.fill_member_probe():
                exists = backend and backend.exists_or_raise(canonical_path)
            if exists:
                try:
                    if self.cache_manager.cache_file_result(
                        resolved.requested_path, backend, source_virtual_path=canonical_path,
                        reads_bytes=reads_bytes,
                    ) != CacheFetch.FAILED:
                        return True
                except (BulkCapacityCancelled, BulkCapacityTimeout):
                    raise
                except Exception as exc:
                    self.cache_manager.note_fill_errno(_full_fill_errno(exc))
            elif backend:
                self.cache_manager.note_fill_errno(errno.ENOENT)

            if self.cache_manager.fill_read_denied():
                return False
            # Graceful fallback when a cached copy already exists locally.
            if regular_file_stat(cache_path) is not None:
                return True

            if backend and not backend.is_available():
                raise FuseOSError(errno.EHOSTUNREACH)

            return False

        with contextlib.ExitStack() as witnesses:
            if require_whole and prefix_refill is None:
                prefix_refill = self._reserve_prefix_refill(resolved, witnesses)
            return self._fill_canonical_cache(
                resolved, require_whole=require_whole, replace_identity=replace_identity,
                reads_bytes=reads_bytes, witnesses=witnesses, prefix_refill=prefix_refill,
            )

    def _fill_canonical_cache(
        self, resolved: ResolvedPath, *, require_whole: bool, replace_identity: Optional[tuple],
        reads_bytes: bool, witnesses: contextlib.ExitStack, prefix_refill: Optional[PrefixRefill],
    ) -> bool:
        canonical_path, cache_path = resolved.canonical_path, resolved.cache_path
        saved_path = prefix_refill.saved_path if prefix_refill is not None else None
        denial_path = saved_path or cache_path
        probe_error = None
        try:
            with self._observe_member_read_denials(
                lambda source: self._note_prefix_read_denial(denial_path, prefix_refill, source),
            ):
                backend = self._select_backend_for_read(canonical_path)
        except (_MemberProbeDenied, BulkCapacityCancelled, BulkCapacityTimeout):
            raise
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM):
                raise
            probe_error = exc
            backend = None

        if backend:
            # The member's stat before the copy is the baseline for
            # revalidation (see _record_fetched); without it the fetch
            # still works, and the first check falls back to comparing the
            # member against the cache file.
            pinned_observation = self._pinned_stat(canonical_path, backend)
            if pinned_observation is None:
                observed_at = time.monotonic()
                try:
                    with self.cache_manager.fill_member_probe():
                        member_stat = backend.stat(canonical_path)
                except (BulkCapacityCancelled, BulkCapacityTimeout):
                    raise
                except OSError as exc:
                    if self.cache_manager.fill_read_denied():
                        self._note_prefix_read_denial(denial_path, prefix_refill, backend.name)
                    if exc.errno not in (errno.EIO, errno.ENOSYS, errno.ENOTSUP):
                        raise
                    member_stat = None
                except NotImplementedError:
                    member_stat = None
            else:
                member_stat, observed_at = pinned_observation
            # Carry the post-copy confirmation into the baseline.
            confirmed: list = []
            with self._member_checks_lock:
                pinned = self._refetch_pins.get(canonical_path)
            try:
                outcome = self._fetch_canonical_file(
                    resolved, backend, member_stat, confirmed, preserve_prefix=require_whole,
                    replace_identity=replace_identity, reads_bytes=reads_bytes,
                    witnesses=witnesses, prefix_refill=prefix_refill,
                )
                if (outcome == CacheFetch.ALREADY_CACHED and replace_identity is None
                        and self._is_unindexed_prefix(canonical_path, cache_path)):
                    # A stream promoted its prefix before the whole copy
                    # could take the name. Save it while trying once more.
                    outcome = self._fetch_canonical_file(
                        resolved, backend, member_stat, confirmed, preserve_prefix=True,
                        replace_identity=replace_identity, reads_bytes=reads_bytes,
                        witnesses=witnesses, prefix_refill=prefix_refill,
                    )
            except FuseOSError:
                raise
            except OSError as exc:
                if exc.errno in (errno.ENOSPC, errno.EDQUOT):
                    raise FuseOSError(exc.errno) from exc
                raise
            if outcome == CacheFetch.ALREADY_CACHED:
                # A stream or a writer won. Their inode, source baseline
                # and state rows belong to them.
                if require_whole and self._is_unindexed_prefix(canonical_path, cache_path):
                    raise FuseOSError(errno.EAGAIN)
                return True
            if outcome == CacheFetch.FAILED and pinned is not None and backend is not pinned:
                self.cache_manager.clear_fill_absence()
            if outcome == CacheFetch.INSTALLED:
                self._record_fetched(canonical_path, cache_path, backend,
                                     confirmed[-1] if confirmed else member_stat, observed_at,
                                     read_verified=reads_bytes and bool(confirmed))
                # Populate state metadata and locations if missing
                try:
                    st = os.lstat(str(cache_path))
                except OSError:
                    return True

                # Read before the lock (xattrs up the parents), and only
                # for a path without a row, as before.
                config = None
                if self.state_manager.get_file_metadata(canonical_path) is None:
                    config = self._get_config(canonical_path)
                with self.state_manager.metadata_lock:
                    # The check and the new row are one step under the lock
                    # the promotion takes: a prefix installed meanwhile is
                    # never indexed.
                    if self._is_unindexed_prefix(canonical_path, cache_path):
                        if require_whole:
                            raise FuseOSError(errno.EAGAIN)
                        return True
                    metadata = self.state_manager.get_file_metadata(canonical_path)
                    if not metadata:
                        if config is None:  # the row went meanwhile
                            config = self._get_config(canonical_path)
                        # A fill alone does not count. _open records access
                        # once it actually has a descriptor.
                        metadata = FileMetadata(
                            virtual_path=canonical_path,
                            size=st.st_size,
                            checksum=None,
                            last_access=0.0,
                            last_modified=st.st_mtime,
                            sync_status=SyncStatus.CLEAN,
                            replica_count=config.replica_count,
                            recomputable=config.recomputable,
                            recompute_cmd=config.recompute_cmd,
                            encrypted=config.encrypted,
                            encryption_key_id=None,
                        )
                        # Writes the row and mirrors it.
                        self.cache_manager.store_file_metadata(metadata, cache_path=cache_path)
                        created = True
                    else:
                        created = False
                if not created:
                    # A refetch after eviction: the member's copy is what the
                    # row already calls synced. Its stat must follow the new file or
                    # heal_stale_clean would resync unchanged content. Only
                    # the stat columns move, and only at the generation read
                    # above; a write recorded since keeps its own stat. The
                    # mirror rewrites the xattr the evicted file lost.
                    with self.state_manager.metadata_lock:
                        # A refresh in place installed another version: the
                        # old one's checksum goes (rows and locations below).
                        self.state_manager.record_cached_stat(
                            canonical_path,
                            metadata.dirty_generation,
                            size=st.st_size,
                            last_modified=st.st_mtime,
                             clear_checksum=replace_identity is not None,
                        )
                        metadata = self.state_manager.get_file_metadata(canonical_path) or metadata
                        self.cache_manager.sync_cache_metadata(
                            canonical_path, metadata, cache_path=cache_path,
                        )
                # Record locations
                try:
                    self.state_manager.add_file_location(
                        FileLocation(
                            virtual_path=canonical_path,
                            backend_name=backend.name,
                            checksum=metadata.checksum or '',
                            last_synced=time.time(),
                            is_cached=False,
                        )
                    )
                except Exception:
                    pass
                try:
                    self.state_manager.add_file_location(
                        FileLocation(
                            virtual_path=canonical_path,
                            backend_name="cache",
                            checksum=metadata.checksum or '',
                            last_synced=time.time(),
                            is_cached=True,
                        )
                    )
                except Exception:
                    pass

                return True

            if self.cache_manager.fill_errno_noted() and not self.cache_manager.fill_absent():
                return False

        self._finish_saved_prefix(resolved, prefix_refill, restore=True)
        if (prefix_refill is None or not prefix_refill.read_denied) and self._try_recompute(resolved):
            return True
        if probe_error is not None:
            raise probe_error

        _, unavailable = self._backend_availability()
        if unavailable:
            _, known_missing = self.namespace.read_source_hints(resolved)
            known_holders = self.state_manager.get_location_backends(canonical_path)
            if any(member in known_holders or member not in known_missing for member in unavailable):
                raise FuseOSError(errno.EHOSTUNREACH)

        # File not available: no member holds it (unless a fill said why).
        self.cache_manager.note_fill_errno(errno.ENOENT)
        return False

    def _open_stream(
        self, resolved: ResolvedPath, *, check_late_prefix: bool, witnesses: contextlib.ExitStack,
    ) -> tuple[PrefetchSession | StreamingOpen | None, Optional[Path], Optional[PrefixRefill]]:
        """Attach to or start the file's streaming session; FuseOSError on failure.

        A promoted prefix can serve an offline open when its source has
        become unavailable. A new session hands its saved prefix to the
        caller until descriptor admission succeeds. A cached whole copy wins
        immediately. If another descriptor holds the prefix, return EAGAIN.
        A None outcome means recompute installed the file.
        """
        canonical_path, cache_path = resolved.canonical_path, resolved.cache_path
        prefix_refill = None
        if not check_late_prefix:
            prefix_refill = self._reserve_prefix_refill(resolved, witnesses)
        late_prefix_offline = False
        aside = None

        def prepare_prefix_probe() -> bool:
            nonlocal prefix_refill, late_prefix_offline
            if prefix_refill is None:
                if check_late_prefix and self._has_known_offline_prefix(canonical_path, cache_path):
                    late_prefix_offline = True
                    return False
                prefix_refill = self._reserve_prefix_refill(resolved, witnesses)
            return prefix_refill is not None

        def start_stream(prepare=None):
            with self._observe_member_read_denials(
                lambda source: self._note_prefix_read_denial(aside or cache_path, prefix_refill, source),
            ):
                return self._create_or_attach_prefetch_session(
                    resolved.requested_path, canonical_path, prepare_prefix_probe=prepare,
                )

        try:
            stream = start_stream(prepare_prefix_probe)
            if late_prefix_offline:
                return StreamingOpen.PREFIX_CACHED, None, None
            if (isinstance(stream, StreamingOpen) and stream != StreamingOpen.CACHED
                    and (check_late_prefix or stream != StreamingOpen.RANGE_UNSUPPORTED)
                    and self._has_known_offline_prefix(canonical_path, cache_path)):
                if check_late_prefix and not (prefix_refill is not None and prefix_refill.read_denied):
                    return StreamingOpen.PREFIX_CACHED, None, None
                # This open already committed to a full refill. If the
                # source became unavailable, keep its cached prefix and
                # return the outage before switching to a new range session.
                raise FuseOSError(errno.EHOSTUNREACH)
            if stream != StreamingOpen.PREFIX_CACHED:
                return stream, None, prefix_refill
            check_late_prefix = False  # A failed online refill returns its error after restore.
            if prefix_refill is None:
                prefix_refill = self._reserve_prefix_refill(resolved, witnesses)
            self._record_streaming_stat("streaming_prefix_refetches", 1)
            aside = self._set_aside_unindexed_prefix(canonical_path, cache_path)
            if aside is None and self._is_unindexed_prefix(canonical_path, cache_path):
                raise FuseOSError(errno.EAGAIN)
            handed_off = False
            stream = None
            try:
                stream = start_stream()
                if (aside is not None and stream not in (StreamingOpen.CACHED, StreamingOpen.RANGE_UNSUPPORTED)
                        and self._has_known_offline_prefix(canonical_path, aside)):
                    raise FuseOSError(errno.EHOSTUNREACH)
                if stream == StreamingOpen.PREFIX_CACHED:
                    raise FuseOSError(errno.EAGAIN)
                if stream == StreamingOpen.RANGE_UNSUPPORTED and aside is not None and prefix_refill is not None:
                    # Whole-copy selection and transfer still need this recovery copy.
                    prefix_refill.saved_path = aside
                    handed_off = True
                    return stream, None, prefix_refill
                handed_off = isinstance(stream, PrefetchSession)
                return stream, aside if handed_off else None, prefix_refill
            finally:
                if not handed_off:
                    try:
                        if aside is not None:
                            self._restore_set_aside_prefix(
                                canonical_path, aside, cache_path,
                                restore=stream != StreamingOpen.CACHED, replace_failed_output=False,
                            )
                    finally:
                        if isinstance(stream, PrefetchSession):
                            self._release_prefetch_session(stream)
        except StreamSourceError as exc:
            if (prefix_refill is not None
                    and (prefix_refill.read_denied or exc.errno in (errno.EACCES, errno.EPERM))):
                self._streaming_manager.report_open_error("source_probe", exc)
                raise FuseOSError(exc.errno) from exc
            if check_late_prefix and self._has_known_offline_prefix(canonical_path, cache_path):
                return StreamingOpen.PREFIX_CACHED, None, None
            # Restore the prefix before trying recompute so it observes the
            # same protection as recompute after a failed whole-file copy.
            if not isinstance(exc.__cause__, _MemberProbeDenied) and self._try_recompute(resolved):
                return None, None, None
            self._streaming_manager.report_open_error("source_probe", exc)
            raise FuseOSError(exc.errno or errno.EIO) from exc
        except FuseOSError:
            raise
        except OSError as exc:
            raise FuseOSError(exc.errno or errno.EIO) from exc
        except Exception as exc:
            self.logger.exception("streaming open failed unexpectedly")
            raise FuseOSError(errno.EIO) from exc

    def _whole_file_cached(self, resolved: ResolvedPath) -> bool:
        return (self.cache_manager.is_cached(resolved.requested_path)
                and not self._is_unindexed_prefix(resolved.canonical_path, resolved.cache_path))

    def _try_recompute(self, resolved: ResolvedPath) -> bool:
        if not self.recompute_engine.can_recompute(resolved.requested_path, resolved.cache_path):
            return False
        # A promoted prefix at the path is not the file, and the command's
        # success is judged by the path existing: move the prefix aside for
        # the run and put it back if no file replaced it, so a failed
        # recompute does not lose the bytes offline opens read. Refused
        # while a descriptor holds the prefix.
        aside = None
        if self._is_unindexed_prefix(resolved.canonical_path, resolved.cache_path):
            aside = self._set_aside_unindexed_prefix(resolved.canonical_path, resolved.cache_path)
            if aside is None:
                return False
        recomputed = False
        try:
            recomputed = self.recompute_engine.recompute_file(
                resolved.requested_path, resolved.cache_path, timeout=30.0,
            ).success and self._whole_file_cached(resolved)
            # A later cached open heals any mismatching CLEAN row.
            return recomputed
        finally:
            if aside is not None:
                self._restore_set_aside_prefix(
                    resolved.canonical_path, aside, resolved.cache_path, restore=not recomputed,
                )

    # Filesystem methods

    def getattr(self, path, fh=None):
        """Get path attributes or the attributes of an open generation."""
        if fh is not None and self._experimental_reader_direct_io:
            with self._fd_lock:
                entry = self._fd_map.get(fh)
                if entry is not None and self._is_read_only_open(entry.flags):
                    st = os.fstat(entry.real_fd)
                    return {key: getattr(st, key) for key in (
                        "st_atime", "st_ctime", "st_gid", "st_mode", "st_mtime",
                        "st_nlink", "st_size", "st_uid",
                    )}
        return self.namespace.getattr(path, kernel_lookup=True)

    def readdir(self, path, fh):
        """Read directory contents"""
        # NamespaceService returns a concrete list. Resolve it before the
        # enclosing FUSE dispatch leaves its interactive request context.
        return self.namespace.readdir(path)

    def mkdir(self, path, mode):
        """Create a directory"""
        with self._path_locked(self._resolve_path(path).canonical_path):
            return self._mkdir(path, mode)

    def _mkdir(self, path, mode):
        """Create a directory"""
        self.namespace.mkdir(path, mode)

    def rmdir(self, path):
        """Remove a directory

        Exclusive: every path under it is affected at once.
        """
        with self._namespace_lock.exclusive():
            self._rmdir(path)

    def _rmdir(self, path):
        try:
            self.namespace.rmdir(path)
        finally:
            self._forget_checksums({self._resolve_path(path).canonical_path}, subtree=True)

    def unlink(self, path):
        """Remove a file

        Waits for an upload of the path in flight, so its location row is
        not recorded after the file's row is gone.
        """
        canonical_path = self._resolve_path(path).canonical_path
        with self._path_locked(canonical_path), self._upload_locks.hold(canonical_path):
            return self._unlink(path)

    def _unlink(self, path):
        """Remove a file"""
        # The inode the name holds now, under the path's lock: its pending
        # change (if a view's) goes with it, exactly that key, so a later
        # copy at the name never inherits it even if it reuses the number.
        cache_path = self._resolve_path(path).cache_path
        before = regular_file_stat(cache_path)
        try:
            self.namespace.unlink(path)
            self._retire_view_inode(cache_path, before)
        finally:
            if before is not None:
                self._reap_stale_inode(before)
            canonical_path = self._resolve_path(path).canonical_path
            self._forget_checksums({canonical_path})
            self._forget_member_check(canonical_path, path_gone=True)

    def rename(self, old, new):
        """Rename a file or directory

        A file rename holds both paths' locks (sorted) across the cache move
        and the member renames, so an open of either name waits for the
        members to agree with the cache and cannot fetch a stale copy under
        the old name. A directory rename changes every path under it, so it
        holds the namespace lock exclusive, which waits for every in-flight
        path-locked handler (ditz threading-hierarchical-namespace-lock).
        A name the cache does not hold is classified by getattr (served
        from the listing when it is fresh); one that does not exist is
        renamed as a file, which fails as before. A directory appearing in
        the cache meanwhile (a fetch beneath it) is caught by the recheck
        under the path locks.

        Either kind waits for sync uploads of the paths it moves (ditz
        sync-namespace-orphans): an upload finishing after the rename would
        put the file back on its member under the old name, a name the
        member rename skipped because the upload had not recorded its
        location yet. A file rename takes both upload locks under its path
        locks; a directory rename drains both subtrees before it takes the
        namespace lock, so it does not stall other paths while it waits.
        """
        old_resolved = self._resolve_path(old)
        new_canonical = self._resolve_path(new).canonical_path
        cache_path = old_resolved.canonical_cache_path
        while True:
            # A cached link (even to a directory) is renamed as a file.
            if os.path.isdir(cache_path) and not os.path.islink(cache_path):
                is_dir = True
            elif os.path.lexists(cache_path):
                is_dir = False
            else:
                try:
                    is_dir = stat.S_ISDIR(self.namespace.getattr(old)["st_mode"])
                except FuseOSError:
                    is_dir = False
            if is_dir:
                with self._upload_locks.drain(old_resolved.canonical_path, new_canonical):
                    with self._namespace_lock.exclusive():
                        return self._rename(old, new)
            with self._path_locked(old_resolved.canonical_path, new_canonical):
                with self._upload_locks.hold(old_resolved.canonical_path, new_canonical):
                    if not os.path.isdir(cache_path) or os.path.islink(cache_path):
                        return self._rename(old, new)

    def _rename(self, old, new):
        old_canonical = self._resolve_path(old).canonical_path
        new_canonical = self._resolve_path(new).canonical_path
        # A source the cache never held cannot have moved into the target:
        # the target's baselines are about the copy that was already there.
        old_was_cached = os.path.lexists(self.cache_manager.get_cache_path(old_canonical))
        # The target's own copy, which a successful rename replaces: its
        # pending change (a view's) goes with exactly that inode.
        target_cache = self.cache_manager.get_cache_path(new)
        target_before = regular_file_stat(target_cache)
        try:
            self.namespace.rename(old, new, on_local_moved=lambda: self._repoint_descriptors(old, new))
        except BaseException:
            # If the cached copy moved but the rename failed after (or
            # before) the members', its baselines, matched on identity alone,
            # may describe a member file at the other path: drop them. If it
            # did not move, they still describe this path and stay.
            old_cache = self.cache_manager.get_cache_path(old_canonical)
            new_cache = self.cache_manager.get_cache_path(new_canonical)
            if old_was_cached and not os.path.lexists(old_cache) and os.path.lexists(new_cache):
                self._forget_member_check(old_canonical, subtree=True, path_gone=True)
                self._forget_member_check(new_canonical, subtree=True, path_gone=True)
                self._drop_persisted_baselines(new_canonical)
            raise
        finally:
            # Whether the rename succeeded or failed after the local move,
            # the target's old copy is gone once its name holds another
            # inode (or none): retire exactly that inode's pending change.
            # A rename moves canonical cache files, so it replaces a view's
            # copy only if new names one; the moved file is another live
            # inode, so a changed number at the name means replaced.
            if target_before is not None:
                target_after = regular_file_stat(target_cache)
                if target_after is None or target_after.st_ino != target_before.st_ino:
                    self._retire_view_inode(target_cache, target_before)
                    self._reap_stale_inode(target_before)
            # Records are keyed by path, so neither name's records (nor, for a
            # directory, its children's) describe what is there now. Dropping
            # them is always safe, so a failed rename drops them too.
            self._forget_checksums({old_canonical, new_canonical}, subtree=True)
        self._move_member_checks(old_canonical, new_canonical)

    def _repoint_descriptors(self, old, new):
        """Open descriptors follow the file (or everything under a renamed directory).

        write() records against, and eviction and sync look up, the path
        they carry. Called by NamespaceService.rename under the index lock,
        right after the cache move and the index rewrite.
        """
        prefix = old.rstrip("/") + "/"
        old_cache = str(self.cache_manager.get_cache_path(old))
        new_cache = str(self.cache_manager.get_cache_path(new))
        with self._fd_lock:
            # A pending view change follows its copy (_mark_view_changed).
            for (path, ino) in [k for k in self._view_pending
                                if k[0] == old_cache or k[0].startswith(old_cache.rstrip("/") + "/")]:
                self._view_pending[(new_cache + path[len(old_cache):], ino)] = (
                    self._view_pending.pop((path, ino)))
            for entry in self._fd_map.values():
                if entry.virtual_path == old:
                    moved = new
                elif entry.virtual_path.startswith(prefix):
                    moved = new.rstrip("/") + "/" + entry.virtual_path[len(prefix):]
                else:
                    continue
                target = self._resolve_path(moved)
                entry.virtual_path = moved
                entry.canonical_path = target.canonical_path
                entry.cache_path = target.cache_path

    def chmod(self, path, mode):
        """Change file mode"""
        resolved = self._resolve_path(path)
        with self._path_locked(resolved.canonical_path), \
                self.state_manager.metadata_lock, self._member_checks_lock:
            try:
                before = os.lstat(resolved.cache_path)
                if stat.S_ISREG(before.st_mode):
                    self._refuse_prefix_write(resolved)
                os.chmod(resolved.cache_path, mode)
            except OSError as e:
                raise FuseOSError(e.errno)
            self._forget_member_fields(resolved.cache_path, before, "st_mode", "st_ctime")
            witness = self._stale_witnesses.get((before.st_dev, before.st_ino))
            if witness is not None and witness.write_denied:
                witness.write_denied = False
                self._release_stale_witness(witness)

    def chown(self, path, uid, gid):
        """Change file owner"""
        resolved = self._resolve_path(path)
        # lchown: the kernel sends chown -h for a link, which must change
        # the link, never its target. (chmod is never sent for a link.)
        with self._path_locked(resolved.canonical_path):
            try:
                with self.state_manager.metadata_lock:
                    before = os.lstat(resolved.cache_path)
                    if stat.S_ISREG(before.st_mode):
                        self._refuse_prefix_write(resolved)
                    os.chown(resolved.cache_path, uid, gid, follow_symlinks=False)
            except OSError as e:
                raise FuseOSError(e.errno)
            fields = ["st_ctime"]
            if uid != -1:
                fields.append("st_uid")
            if gid != -1:
                fields.append("st_gid")
            self._forget_member_fields(resolved.cache_path, before, *fields)

    def _forget_member_fields(self, cache_path: Path, before: os.stat_result, *fields: str):
        """Retire reported member fields after chmod, chown or utimens.

        The change itself has happened, so a failure to update the record
        is logged, not reported to the caller: the field it leaves is still
        masked while the backing stat differs from the record's basis.
        """
        try:
            forget_cached_member_fields(cache_path, before, *fields)
        except OSError as exc:
            self.logger.warning("could not retire member fields %s of %s: %s",
                                ",".join(fields), cache_path, exc)

    def _persist_member_write_denial(self, cache_path: Path, witness: StaleWitness) -> None:
        """Under the member-check lock, retain a revocation if its xattr write fails."""
        newly_denied = not witness.write_denied
        witness.write_denied = True
        if self._stale_witnesses.get(witness.key) is not witness:
            raise FuseOSError(errno.EAGAIN)
        try:
            with self._verified_cache_metadata(cache_path, witness.key) as (fd, local):
                self._persist_bound_write_denial(fd, local, witness)
        except FuseOSError:
            raise
        except OSError as exc:
            if newly_denied:
                self.logger.warning("kept member write denial in memory for %s: %s",
                                    cache_path, exc)

    def _persist_bound_write_denial(self, fd: int, local: os.stat_result, witness: StaleWitness) -> None:
        restrict_cached_member_write(fd, local)
        witness.write_denied = False
        self._release_stale_witness(witness)

    def _require_imported_write_permission(self, cache_path: Path):
        if os.geteuid() == 0:
            return
        with self._member_checks_lock:
            if self._stale_witnesses:
                witness = self._stale_witnesses.get(self._stale_inode_key(cache_path))
                if witness is not None and witness.write_denied:
                    try:
                        self._persist_member_write_denial(cache_path, witness)
                    except OSError:
                        pass  # still denied even if the mode has to stay in memory
                    raise FuseOSError(errno.EACCES)
        self._require_imported_permission(cache_path, stat.S_IWUSR)

    @staticmethod
    def _require_imported_permission(cache_path: Path, bit: int):
        # Without default_permissions, native opens enforce the daemon's
        # file permissions. The imported backing mode has owner read and
        # write bits for Storage to read the copy and keep its xattrs;
        # neither is granted through the mount when the member's mode, as
        # recorded and reported, withholds it. (Who may reach the mount at
        # all, allow_other and a root daemon, is the mount's identity model,
        # not this check's.)
        if os.geteuid() == 0:
            return
        local = regular_file_stat(cache_path)
        if local is not None and local.st_uid == os.geteuid():
            try:
                denied = imported_mode_denies(cache_path, local, bit)
            except OSError as exc:
                raise FuseOSError(exc.errno or errno.EIO) from exc
            if denied:
                raise FuseOSError(errno.EACCES)

    def _mark_cache_file_dirty(self, canonical_path: str, cache_path: Path) -> None:
        """Record a modification of a cached file (see CacheManager.mark_file_dirty)."""
        self.cache_manager.mark_file_dirty(canonical_path, cache_path)

    def _refuse_prefix_write(self, resolved: ResolvedPath):
        if (resolved.backend_name is None
                and self._is_unindexed_prefix(resolved.canonical_path, resolved.cache_path)):
            raise FuseOSError(errno.EROFS)

    def truncate(self, path, length, fh=None):
        """Truncate a file"""
        with self._path_locked(self._resolve_path(path).canonical_path):
            return self._truncate(path, length, fh)

    def _truncate(self, path, length, fh=None):
        """Truncate a file"""
        resolved = self._resolve_path(path)
        cache_path = resolved.cache_path
        # As _write_view (truncate holds the same path lock): a cache name
        # whose file is kept view-write bytes is never truncated in place,
        # whatever the name reads as, and a view whose member is fenced is
        # not changed.
        repairs = self.cache_manager.member_repairs
        if repairs.kept_inode(cache_path) is not None or (
                resolved.backend_name
                and resolved.backend_name in repairs.backends_for([resolved.canonical_path])):
            raise FuseOSError(errno.EBUSY)

        stale = self._is_stale_last_good(cache_path)
        if stale and length:
            # A known stale last good copy is no baseline to edit.
            raise FuseOSError(errno.EAGAIN)
        try:
            self._require_imported_write_permission(cache_path)
            # Promotion takes the index lock; settle the block charge after
            # releasing both the index and descriptor locks.
            with self.cache_manager.cache_size_change(cache_path), \
                    self.state_manager.metadata_lock, self._fd_lock:
                self._refuse_prefix_write(resolved)
                with open(cache_path, 'r+b') as f:
                    fd = f.fileno()
                    truncated = os.fstat(fd)
                    resized = truncated.st_size != length
                    with self._member_checks_lock:
                        if length:
                            self._check_cached_descriptor(cache_path, fd, reads_bytes=False,
                                                          writes_bytes=True)
                        reservation = (self._reserve_stale_discard(cache_path, fd, truncated)
                                       if length == 0 else contextlib.nullcontext())
                        with reservation as discard:
                            # A no-op truncate of a view changes no content.
                            if resized or not resolved.backend_name:
                                f.truncate(length)
                            self._complete_stale_discard(fd, discard)

            # Mark as dirty
            if not resolved.backend_name:
                self._mark_cache_file_dirty(resolved.canonical_path, cache_path)
            elif resized:
                # Sent by the next close of any descriptor on this view, by
                # path or ftruncate alike (_mark_view_changed). An ftruncate's
                # descriptor made the change (its refusal is reported to it);
                # a truncate by path has no descriptor of its own.
                with self._fd_lock:
                    changer = self._fd_map.get(fh) if fh is not None else None
                if changer is not None and not changer.backend_name:
                    changer = None
                self._mark_view_changed(cache_path, truncated.st_ino, changer)

        except OSError as e:
            raise FuseOSError(e.errno)

    # File operations

    def open(self, path, flags):
        """Open a file"""
        canonical_path = self._resolve_path(path).canonical_path
        with self._path_locked(canonical_path):
            try:
                return self._open(path, flags)
            except BulkCapacityCancelled as exc:
                raise FuseOSError(errno.EINTR) from exc
            except BulkCapacityTimeout as exc:
                raise FuseOSError(errno.EAGAIN) from exc
            except _MemberProbeDenied as exc:
                raise FuseOSError(exc.errno) from exc
            except (FuseOSError, PermissionError):
                raise
            except Exception as exc:
                if isinstance(exc, OSError) or is_connection_error(exc):
                    raise FuseOSError(member_failure_errno(exc)) from exc
                raise
            finally:
                # A refresh this open did not perform stays undone: the copy
                # was never dropped, and the next check finds the change.
                self.__dict__.get("_refresh_pending", {}).pop(canonical_path, None)
                # The refresh pin (_refreshing) lasts until here: past the
                # fallback descriptor's registration, which protects the
                # copy itself from then on.
                if "_refreshing" in self.__dict__:
                    with self._fd_lock:
                        self._refreshing.discard(canonical_path)
                # The pin belongs to this open (_select_backend_for_read):
                # one no fetch used (the open attached to a running stream,
                # or the file was kept) must not steer a later fetch.
                with self._member_checks_lock:
                    self._refetch_pins.pop(canonical_path, None)
                    self._pinned_stats.pop(canonical_path, None)

    def _refuse_fenced_view_write(self, resolved: ResolvedPath):
        """A write through a conflict view goes to that member on release,
        replacing its object; under an open member repair that object may
        hold the only copy of renamed bytes, so the write is refused up
        front (EBUSY), as an unlink of the view is."""
        repairs = self.cache_manager.member_repairs
        # Any name whose file is bytes a repair keeps, whatever the name now
        # reads as (an alias left in place may read as an ordinary file).
        if repairs.kept_inode(resolved.cache_path) is not None:
            raise FuseOSError(errno.EBUSY)
        if resolved.backend_name and (
            resolved.backend_name in repairs.backends_for([resolved.canonical_path])
        ):
            raise FuseOSError(errno.EBUSY)

    def _open(self, path, flags):
        with contextlib.ExitStack() as witnesses:
            return self._open_file(path, flags, witnesses)

    def _open_file(self, path, flags, witnesses: contextlib.ExitStack):
        resolved = self._resolve_path(path)
        read_only = self._is_read_only_open(flags)
        if not read_only:
            self._refuse_fenced_view_write(resolved)
            self._refuse_prefix_write(resolved)
        cache_path = resolved.cache_path
        prefetch_session: Optional[PrefetchSession] = None
        reads_bytes = flags & os.O_ACCMODE != os.O_WRONLY
        if reads_bytes and resolved.backend_name is None:
            self._check_listed_read_denial(resolved, witnesses)
        cache_first = (read_only and resolved.backend_name is None
                       and self._current_read_authority(resolved))

        # Before the streaming decision: a copy dropped here is refetched
        # like any uncached file, streamed if streaming is on.
        # An O_TRUNC open discards the bytes, so their freshness does not matter.
        if (
            resolved.backend_name is None
            and not cache_first
            and not flags & os.O_TRUNC
            and self.cache_manager.is_cached(resolved.requested_path)
        ):
            # A read-only open with streaming on takes the ordinary path: a
            # changed copy is dropped and streamed again (as before #208; a
            # discarded stream leaves the file to fetch again). Otherwise the
            # copy stays named until a verified refetch replaces it.
            streams = self._streaming_reads and read_only
            repair_error = self._revalidate_cached_file(
                resolved, witnesses, keep_named=not streams, reads_bytes=reads_bytes, read_only=read_only,
            )
            if repair_error is not None and not read_only:
                raise FuseOSError(_full_fill_errno(repair_error)) from repair_error
        stale_mark = self._last_good_mark(cache_path)
        refresh_due = resolved.canonical_path in self._refresh_pending

        # A known-clean prefix is a best-effort read while its source is
        # offline. Online, refill it through the normal path.
        canonical_reader = read_only and resolved.backend_name is None
        cached_read = canonical_reader and self.cache_manager.is_cached(resolved.requested_path)
        require_whole = canonical_reader and (not cached_read or self._prefix_needs_refetch(resolved))
        if (stale_mark == STALE_READ_DENIED and reads_bytes and not refresh_due
                and not (cached_read and require_whole)):
            raise FuseOSError(errno.EACCES)
        if not read_only and stale_mark is not None and not flags & os.O_TRUNC and not refresh_due:
            # Known stale and no refresh due yet (within the age): no
            # baseline to edit. A due refresh runs first and decides.
            raise FuseOSError(errno.EAGAIN)

        saved_prefix = None
        prefix_refill = None
        if self._streaming_reads and require_whole:
            stream, saved_prefix, prefix_refill = self._open_stream(
                resolved, check_late_prefix=not cached_read, witnesses=witnesses,
            )
            if isinstance(stream, PrefetchSession):
                prefetch_session = stream
                cache_path = stream.partial_cache_path
            elif stream == StreamingOpen.CACHED:
                self.cache_manager.heal_stale_clean(resolved.canonical_path, cache_path)
            elif stream == StreamingOpen.PREFIX_CACHED:
                require_whole = False  # The prefix's own member is now offline.
            elif stream == StreamingOpen.SOURCE_MISSING:
                if not self._whole_file_cached(resolved) and not self._try_recompute(resolved):
                    raise FuseOSError(errno.ENOENT)
            elif stream == StreamingOpen.RANGE_UNSUPPORTED:
                self._record_streaming_stat("streaming_fallback_opens", 1)
                self.logger.info("streaming whole-file copy reason=range_unsupported")
                require_whole = True

        # Fallback path: preserve existing full-file cache semantics.
        if prefetch_session is None:
            self.cache_manager.take_fill_errno()
            pending_refresh = self._refresh_pending.pop(resolved.canonical_path, None)
            refresh, witness = pending_refresh if pending_refresh is not None else (None, None)
            def preserve_refresh_write_denial():
                if refresh is not None and self.cache_manager.fill_write_denied(refresh):
                    with self._member_checks_lock:
                        try:
                            self._persist_member_write_denial(cache_path, witness)
                        except OSError:
                            # The witness keeps its inode's denial if its
                            # pathname cannot be used. Preserve the fill error.
                            pass

            try:
                installed = self._ensure_file_in_cache(
                    resolved, replace_identity=refresh,
                    require_whole=require_whole, reads_bytes=reads_bytes, prefix_refill=prefix_refill)
            except BulkCapacityCancelled:
                preserve_refresh_write_denial()
                # A cancelled transfer may already have observed a read
                # denial. Preserve it if the older inode stayed named.
                if refresh is not None and self.cache_manager.fill_read_denied():
                    self._invalidate_read_denied(resolved, witness)
                raise
            except Exception as exc:
                if refresh is None or not self.cache_manager.is_cached(resolved.requested_path):
                    preserve_refresh_write_denial()
                    if isinstance(exc, OSError) and exc.errno:
                        raise
                    raise FuseOSError(_full_fill_errno(exc)) from exc
                # A refresh that raised (no capacity in time, a member gone,
                # a transfer error) fails as one that returned: the last
                # good copy stays, marked, for readers.
                installed = False
                if isinstance(exc, _MemberProbeDenied):
                    self.cache_manager.note_fill_read_denial(exc.errno)
                else:
                    self.cache_manager.note_fill_errno(_full_fill_errno(exc))
            finally:
                self._finish_saved_prefix(resolved, prefix_refill, restore=True)
            if installed:
                cache_path = resolved.cache_path
            else:
                # Not installed (fill_action): an unverified version gives
                # EAGAIN, read-only or writable (CTO-208-MMAP-FALLBACK);
                # otherwise the fill's own errno. A refresh leaves the last
                # good copy named: a read-only opener keeps reading it, and
                # it is marked stale for writers.
                preserve_refresh_write_denial()
                absent = self.cache_manager.fill_absent()
                read_denied = self.cache_manager.fill_read_denied()
                code = self.cache_manager.take_fill_errno() or errno.EIO
                kept = refresh is not None and self.cache_manager.is_cached(
                    resolved.requested_path)
                if read_denied:
                    if kept:
                        self._invalidate_read_denied(resolved, witness)
                    raise FuseOSError(code)
                if kept:
                    if code == errno.ENOENT and absent:
                        # The member it was pinned to no longer has the file:
                        # no newer version can replace the copy, the one left
                        # (as a revalidation that finds it gone keeps it).
                        self._clear_stale_last_good(resolved.cache_path, witness.key)
                    else:
                        self._mark_last_good_stale(resolved.cache_path, witness)
                    self._store_member_check(resolved.canonical_path, resolved.cache_path,
                                             refresh, {})
                if kept and code == errno.ENOENT and absent:
                    cache_path = resolved.cache_path
                elif read_only and kept:
                    cache_path = resolved.cache_path
                else:
                    raise FuseOSError(code)
        real_fd = -1
        vfd = None
        registered = False
        try:
            if prefetch_session is not None:
                mode = getattr(prefetch_session.member_stat, "st_mode", None)
                if os.geteuid() != 0 and type(mode) is int and not mode & stat.S_IRUSR:
                    self._note_prefix_read_denial(
                        saved_prefix or resolved.cache_path, prefix_refill, prefetch_session.backend.name,
                    )
                    raise FuseOSError(errno.EACCES)
                # The session's own inode, whatever its path names now. Not
                # under _fd_lock: it waits for the session's io_lock, and a
                # descriptor reopened on an inode needs no protection from
                # an unlink of its path. -1 means the session is finalized
                # and its descriptor closed: its file is opened by name below.
                real_fd = self._streaming_manager.open_session_inode(prefetch_session, flags)
                if prefetch_session.finalized:
                    cache_path = prefetch_session.final_cache_path
            # Hold _fd_lock across a by-name os.open AND _fd_map registration
            # so that _invalidate_file_cache (which also holds _fd_lock)
            # cannot unlink the cache file between os.open and registration.
            # An O_TRUNC open frees blocks: it is a cache size change.
            allocation = (self.cache_manager.cache_size_change(cache_path) if flags & os.O_TRUNC
                          else contextlib.nullcontext())
            # Couple prefix checks with descriptor acquisition against a
            # promotion that won after the fetch or the first write check.
            check_prefix = not read_only or (require_whole and real_fd < 0)
            index_guard = self.state_manager.metadata_lock if check_prefix else contextlib.nullcontext()
            accounting = (self.cache_manager.descriptor_accounting_lock if prefetch_session is None
                          else contextlib.nullcontext())
            with allocation, accounting:
                with index_guard, self._fd_lock:
                    if real_fd < 0:
                        if not read_only:
                            self._refuse_prefix_write(resolved)
                        elif require_whole and self._is_unindexed_prefix(resolved.canonical_path, cache_path):
                            raise FuseOSError(errno.EAGAIN)
                        real_fd = os.open(cache_path, self._cache_descriptor_flags(flags))
                    if prefetch_session is not None and os.geteuid() != 0:
                        local = os.fstat(real_fd)
                        if local.st_uid == os.geteuid() and imported_mode_denies(
                                real_fd, local, stat.S_IRUSR):
                            self._note_prefix_read_denial(
                                saved_prefix or resolved.cache_path, prefix_refill, prefetch_session.backend.name,
                            )
                            raise FuseOSError(errno.EACCES)

                    vfd = self._fd_counter
                    self._fd_counter += 1
                    entry = FDEntry(
                        virtual_path=resolved.requested_path,
                        cache_path=cache_path,
                        real_fd=real_fd,
                        flags=flags,
                        backend_name=resolved.backend_name,
                        canonical_path=resolved.canonical_path,
                        prefetch_session=prefetch_session,
                        view_ino=os.fstat(real_fd).st_ino if resolved.backend_name else None,
                    )
                    admission = (self._member_checks_lock if prefetch_session is None
                                 else contextlib.nullcontext())
                    with admission:
                        if prefetch_session is None:
                            if flags & os.O_TRUNC:
                                self._truncate_cache_descriptor(cache_path, real_fd, reads_bytes=reads_bytes)
                            else:
                                self._check_cached_descriptor(cache_path, real_fd, reads_bytes=reads_bytes,
                                                              writes_bytes=not read_only)
                        self._fd_map[vfd] = entry
                if prefetch_session is None:
                    self.cache_manager.track_cached_descriptor(real_fd)
            registered = True
        except BaseException as e:
            # Until admission completes, the descriptor and session ref
            # still belong to this open even if the table entry exists.
            if real_fd >= 0:
                try:
                    self._close_file_descriptor(vfd, real_fd)
                except OSError:
                    pass
            if prefetch_session is not None:
                if isinstance(e, OSError):
                    self._streaming_manager.report_open_error("cache_open", e)
                self._release_prefetch_session(prefetch_session)
            if isinstance(e, OSError):
                raise FuseOSError(e.errno or errno.EIO) from e
            raise
        finally:
            if saved_prefix is not None:
                self._restore_set_aside_prefix(
                    resolved.canonical_path, saved_prefix, resolved.cache_path,
                    restore=not registered, replace_failed_output=False,
                )

        if resolved.backend_name and flags & os.O_TRUNC:
            self._mark_view_changed(cache_path, entry.view_ino, entry)

        if resolved.backend_name is None:
            # Bookkeeping only: the open has succeeded and owns its entry.
            try:
                self._mark_demand_access(entry)
            except Exception:
                self.logger.exception("recording demand access failed")
            if read_only and prefetch_session is None:
                with self._member_checks_lock:
                    path = resolved.canonical_path
                    joining = path in self._pending_validations or path in self._deferred_validations
                if cache_first or joining:
                    self._schedule_cached_validation(resolved)
        return vfd

    def create(self, path, mode, fi=None):
        """Create a file"""
        with self._path_locked(self._resolve_path(path).canonical_path):
            return self._create(path, mode, fi)

    def _create(self, path, mode, fi=None):
        """Create a file"""
        resolved = self._resolve_path(path)
        self._refuse_fenced_view_write(resolved)
        self._refuse_prefix_write(resolved)
        # O_CREAT on an existing read-only member file is refused natively.
        self._require_imported_write_permission(resolved.cache_path)

        real_fd = -1
        vfd = None
        try:
            cache_path = self.cache_manager.create_cached_file(resolved.requested_path)
            with self.cache_manager.cache_size_change(cache_path), \
                    self.cache_manager.descriptor_accounting_lock:
                with self.state_manager.metadata_lock, self._fd_lock:
                    self._refuse_prefix_write(resolved)
                    real_fd = self._open_cache_descriptor(
                        cache_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
                    vfd = self._fd_counter
                    self._fd_counter += 1
                    self._fd_map[vfd] = FDEntry(
                        virtual_path=resolved.requested_path,
                        cache_path=cache_path,
                        real_fd=real_fd,
                        flags=os.O_WRONLY,
                        backend_name=resolved.backend_name,
                        canonical_path=resolved.canonical_path,
                        prefetch_session=None,
                        view_ino=os.fstat(real_fd).st_ino if resolved.backend_name else None,
                    )
                self.cache_manager.track_cached_descriptor(real_fd)
            if resolved.backend_name:
                # A create truncates or makes the view's copy: content to send.
                created = self._fd_map[vfd]
                self._mark_view_changed(cache_path, created.view_ino, created)
            try:
                # No member fields: stat skips legacy recovery and its index read.
                record_native_attributes(real_fd)
            except OSError as exc:
                self.logger.debug("no attribute record for %s: %s", cache_path, exc)

            config = self._get_config(resolved.canonical_path)
            metadata = FileMetadata(
                virtual_path=resolved.canonical_path,
                size=0,
                checksum=None,
                last_access=self.state_manager.access_stamp(),
                last_modified=time.time(),
                sync_status=SyncStatus.DIRTY,
                replica_count=config.replica_count,
                recomputable=config.recomputable,
                recompute_cmd=config.recompute_cmd,
                encrypted=config.encrypted,
                encryption_key_id=None
            )
            self.state_manager.set_file_metadata(metadata)
            self._mark_cache_file_dirty(resolved.canonical_path, cache_path)

            self._invalidate_dir_cache_entry(resolved.requested_path)
            self.namespace.record_local_child(resolved)

            return vfd

        except BaseException as exc:
            if real_fd >= 0:
                try:
                    self._close_file_descriptor(vfd, real_fd)
                except OSError:
                    pass
            if isinstance(exc, OSError):
                raise FuseOSError(exc.errno or errno.EIO) from exc
            raise

    def _mark_demand_access(self, entry: FDEntry):
        accessed_at = self.state_manager.access_stamp()
        session = entry.prefetch_session
        if session is not None:
            with session.lock:
                session.last_access = max(session.last_access, accessed_at)
        # Finalize can take session.lock under the index lock, so release
        # it before entering the access batch. Rename excludes that batch
        # from the flush through descriptor repointing.
        with self.state_manager.access_lock:
            with self._fd_lock:
                canonical_path = entry.canonical_path
            self.cache_manager.mark_accessed(canonical_path, accessed_at=accessed_at)

    def read(self, path, size, offset, fh):
        """Read from a file"""
        with self._fd_lock:
            entry = self._fd_map.get(fh)
            if entry is None:
                raise FuseOSError(errno.EBADF)

        transient = []
        session = entry.prefetch_session
        if session is not None:
            read_start = max(0, offset)
            read_end = min(session.file_size, offset + size)

            if read_start >= read_end:
                return b""

            transient = self._ensure_streaming_range(session, read_start, read_end)

        try:
            if hasattr(os, "pread"):
                data = os.pread(entry.real_fd, size, offset)
            else:
                os.lseek(entry.real_fd, offset, os.SEEK_SET)
                data = os.read(entry.real_fd, size)

            if transient:
                # Use the open descriptor for cached spans and overlay only
                # bytes fetched directly for this request. Sparse holes
                # alone never stand in for an uncached backend range.
                merged = bytearray(data)
                for start, chunk in transient:
                    first = max(offset, start)
                    end = min(offset + len(data), start + len(chunk))
                    if first < end:
                        merged[first - offset:end - offset] = chunk[first - start:end - start]
                data = bytes(merged)

            if entry.backend_name is None:
                self._mark_demand_access(entry)

            return data

        except OSError as e:
            raise FuseOSError(e.errno)

    def write(self, path, data, offset, fh):
        """Write to a file"""
        with self._fd_lock:
            entry = self._fd_map.get(fh)
            if entry is None:
                raise FuseOSError(errno.EBADF)

        if entry.prefetch_session is not None:
            raise FuseOSError(errno.EROFS)
        if entry.flags & os.O_ACCMODE == os.O_RDONLY:
            raise FuseOSError(errno.EBADF)

        if entry.backend_name is not None:
            return self._write_view(entry, data, offset)

        try:
            # Positional: a descriptor's offset is shared state, and
            # concurrent writes through one fh must not move each other's.
            with self.cache_manager.cache_size_change(
                fd=entry.real_fd, span=self._write_span(entry, offset, data),
                growth=len(data),
            ):
                written = os.pwrite(entry.real_fd, data, offset)

            if entry.backend_name is None:
                # Keep the write's row update and access mark at the same
                # name. Rename takes these locks before it moves either.
                with self.state_manager.access_lock:
                    with self.state_manager.metadata_lock:
                        with self._fd_lock:
                            canonical_path, cache_path = entry.canonical_path, entry.cache_path
                        self._mark_cache_file_dirty(canonical_path, cache_path)
                    self.cache_manager.mark_accessed(canonical_path)

            return written

        except OSError as e:
            raise FuseOSError(e.errno)

    def _write_view(self, entry: FDEntry, data, offset):
        """A write through a conflict view, under its canonical path's lock.

        release holds the same lock while it keeps a view's bytes for a
        repair (MemberRepairs.preserve_view_write), so a write either lands
        before that, and is kept with the rest, or finds the member fenced
        and fails with EBUSY: nothing reaches a kept carrier through a
        descriptor that is still open.
        """
        while True:
            with self._fd_lock:
                canonical = entry.canonical_path
            with self._path_locked(canonical):
                with self._fd_lock:
                    if entry.canonical_path != canonical:
                        continue  # re-pointed by a rename meanwhile
                repairs = self.cache_manager.member_repairs
                if (entry.backend_name in repairs.backends_for([canonical])
                        or repairs.kept_fd(entry.real_fd) is not None):
                    # Fenced, or the descriptor's file is bytes a repair keeps
                    # (an alias that survived, then moved out of the fence).
                    raise FuseOSError(errno.EBUSY)
                try:
                    with self.cache_manager.cache_size_change(
                        fd=entry.real_fd, span=self._write_span(entry, offset, data),
                        growth=len(data),
                    ):
                        written = os.pwrite(entry.real_fd, data, offset)
                except OSError as e:
                    raise FuseOSError(e.errno)
                self._mark_view_changed(entry.cache_path, entry.view_ino, entry)
                return written

    @staticmethod
    def _write_span(entry: "FDEntry", offset: int, data: bytes):
        """The byte span a pwrite through entry changes, for cache charging.

        None (measure the whole file) for an O_APPEND descriptor: Linux
        pwrite on one writes at end of file whatever offset it is given.
        """
        if entry.flags & os.O_APPEND:
            return None
        return (offset, offset + len(data))

    def release(self, path, fh):
        """Release (close) a file

        Holds the path's lock (the descriptor's current path, read again
        once the lock is held, since a rename re-points it): closing a
        member copy (a conflict-suffixed path) with a pending content change
        (_mark_view_changed) uploads it, and no rename,
        unlink, refetch or watcher invalidation may run under the upload; a
        canonical close reads the path's row and queues its sync, which a
        rename must not move in between. A streaming descriptor takes no
        lock: its close only releases the session.
        """
        while True:
            with self._fd_lock:
                entry = self._fd_map.get(fh)
            if entry is None:
                return self._release(path, fh)
            if entry.prefetch_session is not None:
                try:
                    return self._release(path, fh)
                finally:
                    self._resume_cached_validation(entry.canonical_path)
            locked_path = entry.canonical_path
            with self._path_locked(locked_path):
                with self._fd_lock:
                    current = self._fd_map.get(fh)
                    moved = current is not None and current.canonical_path != locked_path
                if not moved:
                    try:
                        return self._release(path, fh)
                    finally:
                        self._resume_cached_validation(locked_path)

    def _close_file_descriptor(self, fh: Optional[int], fd: int, *, require_registered=False) -> bool:
        """Close through the allocator while keeping the inode visible to refresh."""
        with self._fd_lock:
            entry = self._fd_map.pop(fh, None) if fh is not None else None
            if entry is None and require_registered:
                return False
            st = None
            if entry is not None:
                try:
                    st = os.fstat(fd)
                except OSError:
                    pass
                if st is not None:
                    self._closing_refresh_inodes[fh] = st.st_dev, st.st_ino
        try:
            # A tracked descriptor can acquire the allocator lock here.
            self.cache_manager.close_cached_descriptor(fd)
        finally:
            if st is not None:
                with self._fd_lock:
                    self._closing_refresh_inodes.pop(fh)
                self.cache_manager.release_replaced_inode(st)
        return True

    def _release(self, path, fh):
        with self._fd_lock:
            entry = self._fd_map.get(fh)

        if entry is None:
            return 0

        close_error: Optional[OSError] = None
        inode: Optional[str] = None
        pending: Optional[int] = None
        if entry.backend_name:
            pending = self._view_pending_generation(entry)
            if pending is not None:
                # Send only the inode the view's name still holds (under the
                # path's lock, release holds it): bytes of a copy unlinked or
                # replaced since the change was recorded are not that view's.
                try:
                    st = os.fstat(entry.real_fd)
                    inode = f"{st.st_dev}:{st.st_ino}"
                except OSError:
                    pass
                if not self._names_descriptor_inode(entry):
                    self.logger.warning(
                        "conflict view %s no longer names the closed descriptor's file; "
                        "its pending change is not sent to %s",
                        entry.virtual_path, entry.backend_name)
                    self._clear_view_pending(entry, None, force=True)
                    pending = None
        view_write = pending is not None
        try:
            if not self._close_file_descriptor(fh, entry.real_fd, require_registered=True):
                return 0
        except OSError as exc:
            close_error = exc
        # The copy may be an eviction victim now that this descriptor is gone.
        self.cache_manager.note_evictable_change()

        if entry.prefetch_session is not None:
            self._release_prefetch_session(entry.prefetch_session)
            if close_error is not None:
                raise FuseOSError(close_error.errno)
            return 0

        if close_error is not None:
            raise FuseOSError(close_error.errno)

        if entry.backend_name and not view_write:
            return 0

        try:
            self.cache_manager.flush_file(entry.virtual_path)

            if view_write:
                # The view's member copy is a member mutation: registered,
                # so a queued rename's fence publication is ordered with it.
                mutation, _fenced = self.cache_manager.member_repairs.start_mutation(
                    [entry.backend_name], [entry.canonical_path])
                try:
                    self._release_view(entry, inode, pending)
                finally:
                    self.cache_manager.member_repairs.end_mutation(mutation)
            else:
                metadata = self.state_manager.get_file_metadata(entry.canonical_path)
                if metadata and metadata.sync_status == SyncStatus.DIRTY:
                    self.sync_manager.queue_sync(entry.canonical_path, priority=100)

            return 0

        except OSError as e:
            raise FuseOSError(e.errno)

    def _mark_view_changed(self, cache_path: Path, ino: Optional[int],
                           changer: Optional[FDEntry] = None) -> None:
        """Record a content change of a conflict view's cached inode.

        One pending flag per (view cache path, inode), set only by content
        changes made through the mount: a write through any descriptor on
        the view, an O_TRUNC open or a create, a truncate that changes its
        size (by path or ftruncate). Metadata changes (utimens, chmod,
        chown, xattrs) stay local and set nothing. The next close of any
        descriptor on the view, read-only or writable, sends the copy;
        a successful send clears only the generation it started with, so
        a change recorded meanwhile stays pending. A failed send leaves it
        pending for a later close. The flag lives in memory: a restart
        loses a pending change, as before (MemberRepairs keeps durably only
        a view write that an open repair refused, preserve_view_write).
        A truncate with no descriptor opened on the view afterwards is
        never sent (as on master).
        """
        if ino is None:
            return
        with self._fd_lock:
            key = (str(cache_path), ino)
            generation = self._view_pending.get(key, 0) + 1
            self._view_pending[key] = generation
            if changer is not None:
                changer.view_contributed = generation

    def _view_pending_generation(self, entry: FDEntry) -> Optional[int]:
        with self._fd_lock:
            return self._view_pending.get((str(entry.cache_path), entry.view_ino))

    def _clear_view_pending(self, entry: FDEntry, generation: Optional[int],
                            force: bool = False, kept: bool = False) -> None:
        """Acknowledge the pending change sent (or, with kept, kept for a
        repair) at generation, or with force drop the descriptor's claim.

        The open descriptors whose changes that generation covers are done
        contributing: a later refusal of someone else's change is not
        theirs. When the bytes were kept off the member instead of sent,
        each of them is marked refused, so its own close (flush) reports
        it, whichever descriptor's close kept them.
        """
        with self._fd_lock:
            key = (str(entry.cache_path), entry.view_ino)
            if force or (generation is not None and self._view_pending.get(key) == generation):
                self._view_pending.pop(key, None)
                if generation is None:
                    return
                for other in self._fd_map.values():
                    if (other.backend_name and other.view_contributed is not None
                            and other.view_contributed <= generation
                            and (str(other.cache_path), other.view_ino) == key):
                        other.view_contributed = None
                        if kept:
                            other.view_refused = True

    @staticmethod
    def _names_descriptor_inode(entry: FDEntry) -> bool:
        """Whether the view's name still holds the descriptor's inode (dev, ino)."""
        try:
            st = os.fstat(entry.real_fd)
        except OSError:
            return False
        current = regular_file_stat(entry.cache_path)
        return current is not None and (current.st_dev, current.st_ino) == (st.st_dev, st.st_ino)

    def _retire_view_inode(self, cache_path: Path, removed: Optional[os.stat_result]) -> None:
        """Drop the pending change of the inode a successful unlink or
        rename took from cache_path (its stat taken before, under the same
        path lock), and only that key: a later inode at the name, even one
        that reuses the number, starts with nothing pending."""
        if removed is None:
            return
        with self._fd_lock:
            self._view_pending.pop((str(cache_path), removed.st_ino), None)

    def _release_view(self, entry: FDEntry, inode: Optional[str], pending: Optional[int]):
        """Send a closed conflict view to its member, or keep it for a repair.

        The pending change (generation pending) is acknowledged as soon as
        the member has the copy (copy and sync returned) or a repair keeps
        it durably, before any bookkeeping, whose failure is only logged:
        it cannot make a completed upload be sent again. A failed send
        stays pending for a later close.
        """
        backend = self.backends.get(entry.backend_name)
        if backend is None:
            # The view names a member this mount no longer has: nothing can
            # ever take the change.
            self.logger.error(
                "conflict view %s names no configured member %s; its change is not sent",
                entry.virtual_path, entry.backend_name)
            self._clear_view_pending(entry, pending)
            return
        if entry.backend_name in (
            self.cache_manager.member_repairs.backends_for([entry.canonical_path])
        ):
            # A write through a conflict view would replace that
            # member's object, which an open repair protects. Open
            # and create refuse it and flush reports it to close();
            # this covers a repair recorded after that flush, when
            # close() has already succeeded: the view's bytes are
            # kept durably as a repair of their own, listed until
            # resolved (MemberRepairs.preserve_view_write).
            # Whichever descriptor's close gets here, the refusal belongs to
            # the descriptors that made the change: once the bytes are kept,
            # those still open report it at their own close (flush), never
            # this one if it changed nothing (_clear_view_pending, kept).
            try:
                kept = inode is not None and self.cache_manager.member_repairs.preserve_view_write(
                    entry.canonical_path, entry.backend_name, entry.cache_path, inode,
                    "write through a conflict view after close(), kept off "
                    "the member by an open repair",
                )
                if kept:
                    self._clear_view_pending(entry, pending, kept=True)
                    self.cache_manager.mark_cache_size_dirty()
                else:
                    self.logger.error(
                        "direct sync of %s to %s refused by an open member repair; its "
                        "bytes were not kept: %s no longer holds the descriptor's file, "
                        "or matches a repair whose kept bytes are missing (left in "
                        "place; see storage debug member-repairs)",
                        entry.canonical_path, entry.backend_name, entry.cache_path,
                    )
            except Exception as exc:  # noqa: BLE001 - release cannot fail usefully
                # A narrow durability limit (CTO-182-J-LENGTH-C3):
                # the cache refused the metadata write itself. The
                # view's inode and name stay as they were, and the
                # member gets nothing.
                self.logger.error(
                    "Conflict-view write to %s on member %s was refused by an "
                    "open member repair and could not be kept (errno %s: %s). "
                    "Recover the bytes from %s before anything evicts or "
                    "refetches it; they are not on the member.",
                    entry.canonical_path, entry.backend_name,
                    errno.errorcode.get(getattr(exc, "errno", None), "?"), exc,
                    entry.cache_path,
                )
            backend = None
        if backend:
            try:
                backend.copy_from_local(entry.cache_path, entry.canonical_path)
                backend.sync()
            except Exception as exc:
                self.logger.error(
                    "direct sync failed for %s on %s: %s",
                    entry.canonical_path,
                    entry.backend_name,
                    exc,
                )
                return
            self._clear_view_pending(entry, pending)
            try:
                # Hashed on the member's worker, not this thread.
                self._schedule_checksum_task(backend, entry.canonical_path, replace=True)
                # The member's listed size and mtime are now old;
                # a size split on the name drops the parent's
                # listing (see NamespaceService.forget_listed_attrs).
                self.namespace.forget_listed_attrs(entry.virtual_path)
            except Exception as exc:  # noqa: BLE001 - the upload itself completed
                self.logger.error(
                    "after sending %s to %s, its checksum or listing bookkeeping failed: %s",
                    entry.canonical_path, entry.backend_name, exc)

    def flush(self, path, fh):
        """Report, to close(), a conflict-view write that will not be sent.

        Open and create refuse a write through a conflict view to a member
        with an open repair (_refuse_fenced_view_write); a repair recorded
        after the open is caught here, so the writer's close() fails with
        EBUSY instead of succeeding while release skips the copy. A repair
        recorded between this flush and the release is left to release,
        which keeps the bytes durably as a view-write repair, since close()
        has then already succeeded. Admitted as demand under the cap
        (_DEMAND_OPS).
        """
        with self._fd_lock:
            entry = self._fd_map.get(fh)
        if entry is None or not entry.backend_name:
            return 0
        if (self._is_read_only_open(entry.flags) and entry.view_contributed is None
                and not entry.view_refused):
            # A read-only descriptor never contributes a change, so it is
            # never refused: nothing to report, and no need for the lock.
            return 0
        # Under the path's lock, which release holds while it keeps or sends
        # the view (re-read once held: a rename re-points it): the refusal
        # check below and that transition cannot interleave.
        while True:
            with self._fd_lock:
                locked_path = entry.canonical_path
            with self._path_locked(locked_path):
                with self._fd_lock:
                    if entry.canonical_path != locked_path:
                        continue
                return self._flush_view(entry)

    def _flush_view(self, entry: FDEntry) -> int:
        if entry.view_refused:
            # Another descriptor's close kept this one's change for the
            # repair (_clear_view_pending, kept).
            raise FuseOSError(errno.EBUSY)
        # Only a descriptor whose change is still pending is told of the
        # refusal; a reader of the same changed inode closes normally.
        if (entry.view_contributed is not None
                and entry.backend_name in self.cache_manager.member_repairs.backends_for(
                    [entry.canonical_path])
                and self._view_pending_generation(entry) is not None
                and self._names_descriptor_inode(entry)):
            raise FuseOSError(errno.EBUSY)
        return 0

    def fsync(self, path, datasync, fh):
        """Sync file to disk"""
        with self._fd_lock:
            entry = self._fd_map.get(fh)
            if entry is None:
                return 0

        try:
            if datasync:
                os.fdatasync(entry.real_fd)
            else:
                os.fsync(entry.real_fd)
            return 0

        except OSError as e:
            raise FuseOSError(e.errno)

    # Extended attributes

    def getxattr(self, path, name, position=0):
        """Get extended attribute"""
        if name == DESKTOP_GENERATION_XATTR:
            desktop = self.namespace.desktop_additions
            if path == "/" and desktop is not None:
                return desktop.generation.encode("ascii")
            raise FuseOSError(errno.ENODATA)
        resolved = self._resolve_path(path)

        if name == self.CHECKSUM_XATTR:
            return self._aggregate_checksums_yaml(resolved.canonical_path)

        if name == self.VERIFY_XATTR:
            return json.dumps(self._verify_status(resolved.canonical_path), sort_keys=True).encode()

        if name == self.CACHE_STATE_XATTR:
            payload = self._cache_state_payload(resolved)
            return json.dumps(payload, sort_keys=True).encode("utf-8")

        # follow_symlinks=False here and below: a name in the cache that is a
        # link carries its own xattrs (none, for user.* on Linux), never its
        # target's (ditz cache-scans-follow-symlinks).
        try:
            return os.getxattr(str(resolved.cache_path), name, follow_symlinks=False)
        except OSError as e:
            raise FuseOSError(e.errno)

    def setxattr(self, path, name, value, options, position=0):
        """Set extended attribute"""
        if name == DESKTOP_GENERATION_XATTR:
            raise FuseOSError(errno.EPERM)
        if name in {self.CHECKSUM_XATTR, self.CACHE_STATE_XATTR, self.CACHE_METADATA_XATTR,
                    self.MEMBER_STAT_XATTR, MEMBER_ATTRS_XATTR, STALE_LAST_GOOD_XATTR, PREFIX_XATTR}:
            # Ignore manual writes for derived attrs.
            return
        if name == self.VERIFY_XATTR:
            if not stat.S_ISDIR(self.namespace.getattr(path)["st_mode"]):
                raise FuseOSError(errno.ENOTDIR)
            self._force_verify(self._resolve_path(path).canonical_path)
            return
        resolved = self._resolve_path(path)
        # A user xattr needs write permission on a file, as natively. The
        # path's lock spans the check and the change, so no refetch can
        # install a read-only import between them.
        with self._path_locked(resolved.canonical_path):
            self._require_imported_write_permission(resolved.cache_path)
            try:
                os.setxattr(str(resolved.cache_path), name, value, follow_symlinks=False)
            except OSError as e:
                raise FuseOSError(e.errno)

    def listxattr(self, path):
        """List extended attributes"""
        resolved = self._resolve_path(path)

        try:
            attrs = set(os.listxattr(str(resolved.cache_path), follow_symlinks=False))
        except OSError:
            attrs = set()

        # Expose checksum key if we have data
        with self._checksum_lock:
            has_checksum = any(
                key[0] == resolved.canonical_path for key in self._checksum_records.keys()
            )
        if has_checksum or self.namespace.size_split_markers(resolved.canonical_path)[0]:
            attrs.add(self.CHECKSUM_XATTR)

        attrs.discard(DESKTOP_GENERATION_XATTR)
        if path == "/" and self.namespace.desktop_additions is not None:
            attrs.add(DESKTOP_GENERATION_XATTR)
        attrs.add(self.CACHE_STATE_XATTR)
        return list(attrs)

    def removexattr(self, path, name):
        """Remove extended attribute"""
        if name == DESKTOP_GENERATION_XATTR:
            raise FuseOSError(errno.EPERM)
        if name in {self.CHECKSUM_XATTR, self.CACHE_STATE_XATTR, self.CACHE_METADATA_XATTR,
                    self.MEMBER_STAT_XATTR, MEMBER_ATTRS_XATTR, STALE_LAST_GOOD_XATTR, PREFIX_XATTR}:
            # Derived; ignore removals.
            return
        resolved = self._resolve_path(path)
        with self._path_locked(resolved.canonical_path):  # as setxattr
            self._require_imported_write_permission(resolved.cache_path)
            try:
                os.removexattr(str(resolved.cache_path), name, follow_symlinks=False)
            except OSError as e:
                raise FuseOSError(e.errno)

    # Symbolic links

    def readlink(self, path):
        """Read symbolic link: the cached link's target, else a member's.

        A link that exists only on a member (getattr reports it from the
        member's listing or lstat) is answered from the members in the
        order getattr asks them, so readlink describes the copy getattr
        did: the first available member holding the name decides, and a
        name there that is not a link is EINVAL. A member whose readlink
        fails otherwise is asked for an lstat: only a member that
        definitely does not hold the name (ENOENT) or cannot be reached is
        passed over; otherwise its failure is the answer (EIO when it
        carries no errno), never another member's copy, which getattr may
        not have reported (it can answer from a listing taken earlier). A
        conflict view (`name.<member>`) asks only that member.

        Only a missing cache path falls back to the members; any other
        error from the cache (EINVAL for a cached file, ENOTDIR under one)
        describes the cached copy, which getattr reports first.
        """
        resolved = self._resolve_path(path)
        try:
            return os.readlink(str(resolved.cache_path))
        except FileNotFoundError:
            pass
        except OSError as e:
            raise FuseOSError(e.errno)
        return self._member_readlink(resolved)

    def _member_readlink(self, resolved: ResolvedPath) -> str:
        if resolved.backend_name:
            members = [(resolved.backend_name, self.backends.get(resolved.backend_name))]
        else:
            members = list(self.backends.items())
        unreachable = False
        for name, backend in members:
            if backend is None:
                continue
            if not backend.is_available():
                unreachable = True
                continue
            try:
                return backend.readlink(resolved.canonical_path)
            except Exception as e:
                if isinstance(e, OSError) and e.errno == errno.EINVAL:
                    # The member holds the name and it is not a link: it
                    # decides, as the copy getattr reported.
                    raise FuseOSError(errno.EINVAL)
                if is_connection_error(e):
                    unreachable = True
                    continue
                if isinstance(e, FileNotFoundError):
                    continue
                failure = e
            # EACCES, EIO, ENOSYS, or a bug: pass over only a member that
            # definitely does not hold the name.
            try:
                backend.lstat(resolved.canonical_path)
            except FileNotFoundError:
                self.logger.debug("readlink on member %s failed: %r", name, failure)
                continue
            except Exception as e:
                if is_connection_error(e):
                    unreachable = True
                    continue
            self.logger.warning("readlink on member %s failed: %r", name, failure)
            errno_value = getattr(failure, "errno", None)
            raise FuseOSError(errno_value if isinstance(failure, OSError) and errno_value
                              else errno.EIO)
        raise FuseOSError(errno.EHOSTUNREACH if unreachable else errno.ENOENT)

    def symlink(self, target, source):
        """Create symbolic link: `ln -s source target` (ditz symlink-replication).

        fusepy passes the new link's path first and its contents second.
        The link is made in the cache with an index row carrying its target,
        and sync creates it on the members that hold the target. Refused
        with EPERM (symlink(2): the filesystem does not support this link),
        the reason logged: an absolute target or one climbing above the
        mount root (it cannot mean the same thing on a member and through
        the mount), a dangling target (a link that becomes valid later
        could not be placed), and a conflict view's name.
        """
        resolved = self._resolve_path(target)
        with self._path_locked(resolved.canonical_path):
            return self._symlink(resolved, source)

    def _symlink(self, resolved: ResolvedPath, source):
        link_path = resolved.canonical_path
        if resolved.backend_name:
            self.logger.warning("symlink refused: a conflict view's name cannot be a link")
            raise FuseOSError(errno.EPERM)
        try:
            target_path = resolve_link_target(link_path, source)
        except LinkRefused as refused:
            self.logger.warning("symlink refused: %s", refused)
            raise FuseOSError(errno.EPERM)
        # As for create, a name held only on an unreachable member is not
        # seen. The link's sync records a conflict if that member also holds
        # the target; otherwise the listing's conflict view shows the clash.
        if self._name_exists(link_path, unreachable_is_missing=True):
            raise FuseOSError(errno.EEXIST)
        stale_row = self.state_manager.get_file_metadata(link_path) is not None
        # The resolution above is lexical: right only if the kernel walks no
        # link on the way (one from a member may point anywhere, and a '..'
        # after it would climb from there).
        for directory in intermediate_paths(link_path, source):
            mode = self._existing_mode(directory)
            if mode is None:
                self.logger.warning("symlink refused: dangling target")
                raise FuseOSError(errno.EPERM)
            if stat.S_ISLNK(mode):
                self.logger.warning("symlink refused: target passes through a link")
                raise FuseOSError(errno.EPERM)
            if not stat.S_ISDIR(mode):
                # file/.. resolves lexically, but the kernel says ENOTDIR.
                self.logger.warning("symlink refused: target passes through a non-directory")
                raise FuseOSError(errno.EPERM)
        if self._resolve_path(target_path).backend_name:
            # A conflict view's name is on no member; it could not be placed.
            self.logger.warning("symlink refused: target is a conflict view")
            raise FuseOSError(errno.EPERM)
        if not self._name_exists(target_path):
            self.logger.warning("symlink refused: dangling target")
            raise FuseOSError(errno.EPERM)

        if stale_row:
            # A row at a name nobody holds (a synced file removed on its
            # member outside the mount) would absorb the link's row, which
            # then never syncs as a link. Dropped only when every member
            # says the name is absent; any other answer keeps it.
            if not self._absent_on_every_member(link_path):
                raise FuseOSError(errno.EEXIST)
            self.state_manager.delete_file(link_path)

        cache_path = resolved.cache_path
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            os.symlink(source, str(cache_path))
        except OSError as e:
            raise FuseOSError(e.errno)
        try:
            st = os.lstat(str(cache_path))
            config = self._get_config(link_path)
            self.state_manager.set_file_metadata(FileMetadata(
                virtual_path=link_path,
                size=st.st_size,
                checksum=None,
                last_access=self.state_manager.access_stamp(),
                last_modified=st.st_mtime,
                sync_status=SyncStatus.DIRTY,
                replica_count=config.replica_count,
                recomputable=False,
                recompute_cmd=None,
                encrypted=False,
                encryption_key_id=None,
                link_target=source,
            ))
            self._mark_cache_file_dirty(link_path, cache_path)
        except BaseException:
            # No row, no link: a link the index does not describe would
            # never sync.
            self.state_manager.delete_file(link_path)
            try:
                os.unlink(str(cache_path))
            except OSError:
                pass
            raise

        # Like create: a listing taken before the link would miss it, and
        # any listing kept under the new path itself is now wrong.
        self._invalidate_dir_cache_entry(link_path)
        self.namespace.record_local_child(resolved)
        self.sync_manager.queue_sync(link_path, priority=100)

    def _existing_mode(self, canonical_path: str) -> Optional[int]:
        """The name's st_mode, None when absent (EHOSTUNREACH as _name_exists)."""
        try:
            return self.namespace.getattr(canonical_path)["st_mode"]
        except FuseOSError as exc:
            if exc.errno != errno.ENOENT:
                raise
        if any(not backend.is_available() for backend in self.backends.values()):
            raise FuseOSError(errno.EHOSTUNREACH)
        return None

    def _absent_on_every_member(self, canonical_path: str) -> bool:
        """Every member answers that it has nothing at the path.

        getattr passes over a member whose lstat fails, so its miss is not
        enough to drop a row; here only ENOENT counts as an answer.
        """
        for backend in self.backends.values():
            if not backend.is_available():
                return False
            try:
                backend.lstat(canonical_path)
            except FileNotFoundError:
                continue
            except Exception:
                return False
            return False
        return True

    def _name_exists(self, canonical_path: str, *, unreachable_is_missing: bool = False) -> bool:
        """Whether the name is in the cache or on a member.

        getattr passes over an unavailable member, so a miss with one down
        proves nothing: EHOSTUNREACH then (a target cannot be called
        dangling), unless the caller accepts the miss.
        """
        try:
            self.namespace.getattr(canonical_path)
        except FuseOSError as exc:
            if exc.errno != errno.ENOENT:
                raise
            if not unreachable_is_missing and any(
                    not backend.is_available() for backend in self.backends.values()):
                raise FuseOSError(errno.EHOSTUNREACH)
            return False
        return True

    # Time operations

    def utimens(self, path, times=None):
        """Update file timestamps"""
        with self._path_locked(self._resolve_path(path).canonical_path):
            return self._utimens(path, times)

    def _utimens(self, path, times=None):
        """Update file timestamps"""
        resolved = self._resolve_path(path)
        cache_path = resolved.cache_path
        if self._is_stale_last_good(cache_path):
            # A known stale copy is no baseline for a change (a touch would
            # record a modification of old bytes).
            raise FuseOSError(errno.EAGAIN)

        try:
            with self.state_manager.metadata_lock:
                before = os.lstat(str(cache_path))
                if stat.S_ISREG(before.st_mode):
                    self._refuse_prefix_write(resolved)
                # touch -h on a link must not move its target's times.
                os.utime(str(cache_path), times, follow_symlinks=False)
                after = os.lstat(str(cache_path))
        except OSError as e:
            raise FuseOSError(e.errno)

        # The index row and the xattr both record a cached file's mtime; a
        # touch that moves it must be recorded as a modification, or the file
        # looks like a lost write to heal_stale_clean at the next open. Only
        # regular files are tracked, and an atime-only change is not a
        # modification.
        if (
            not resolved.backend_name
            and stat.S_ISREG(after.st_mode)
            and after.st_mtime != before.st_mtime
        ):
            self._mark_cache_file_dirty(resolved.canonical_path, cache_path)
        self._forget_member_fields(cache_path, before, "st_mtime", "st_ctime")

    def sweep_stale_cache_metadata(self) -> int:
        """Mark DIRTY every cached file written after its row last said CLEAN.

        Run after an unclean shutdown: a write whose bytes landed but whose
        row update was lost leaves a CLEAN row with an older size or mtime
        than the file. A verified replacement can also leave an older row
        and be recovered as CLEAN. The scan's stat is only a hint for
        heal_stale_clean, which rechecks a suspect row under the index lock.
        Returns the number of files marked DIRTY.
        """
        marked = 0
        for entry in scan_cache_entries(self.cache_manager.cache_root):
            try:
                if self.cache_manager.heal_stale_clean(
                    entry.virtual_path,
                    entry.cache_path,
                    stat_size=entry.stat_size,
                    stat_mtime=entry.stat_mtime,
                ):
                    marked += 1
            except OSError as exc:
                self.logger.warning("could not inspect recovery evidence for %s: %s",
                                    entry.virtual_path, exc)
        if marked:
            self.logger.warning("Marked %d cached files dirty after an unclean shutdown", marked)
        return marked

    def request_stale_sweep(self) -> None:
        """Arrange for sweep_stale_cache_metadata to run once FUSE is up."""
        self._sweep_pending = True

    def _run_stale_sweep(self) -> None:
        try:
            self.sweep_stale_cache_metadata()
        except Exception:
            self.logger.exception("Stale cache sweep failed; the next mount will rerun it")
            return
        self._sweep_pending = False

    def destroy(self, path):
        """Cleanup on unmount"""
        # libfuse joins its handlers before destroy, and a queued native
        # callback is never cancelled by the session exit: it runs once a
        # slot frees, so in a mount nothing is queued here. For direct
        # callers this cancels any waiter, which fails with EINTR unrun,
        # and a closed gate rejects any later call.
        if self._foreground_admission is not None:
            self._foreground_admission.close()
        self._destroying.set()
        self._validation_executor.shutdown(wait=False, cancel_futures=True)
        # A worker already in local publication must finish its index
        # update before destroy can close SQLite. Other workers observe
        # _destroying before publication and may still be in member I/O.
        with self._validation_commit_lock:
            pass
        self._close_stale_witnesses()
        self._streaming_manager.destroy()
        self.cache_manager.clear_retired_refreshes()
        self._stop_watchers()

        self._reverify_stop.set()
        with self._checksum_lock:
            if self._persisted_refused:
                self._retry_refused_deletes()
        try:
            self._checksum_queues.shutdown()
        except Exception:
            pass
        self.namespace.shutdown()
        if self._reverify_thread is not None:
            self._reverify_thread.join(timeout=5)

        # The sweep uses the index; give it a bounded chance to finish before
        # the index closes. If it has not, _sweep_pending stays True, the pid
        # stays in the lock file, and the next mount sweeps again.
        if self._sweep_thread is not None and self._sweep_thread.is_alive():
            self._sweep_thread.join(timeout=self.SWEEP_JOIN_TIMEOUT)

        try:
            # Each step on its own: a failing one must not skip the index
            # close, which is what lets the lock go (see the finally).
            clean = self._best_effort("stop the sync workers", self.sync_manager.stop)
            # After the last rsync upload and the watchers: they share the
            # masters (rsync members have no close() of their own; this ends
            # their connections).
            clean &= self._best_effort(
                "close the shared ssh connections", close_shared_control_sockets,
            )
            # Close the members' transports once nothing of ours should still
            # use them. Hash and listing workers blocked in member I/O (the
            # queues and executors cancel only what has not started) then
            # fail at once instead of running to their own end, which kept
            # the process alive, and the mount lock held, long after the
            # unmount.
            clean &= self._close_backends()
            clean &= self._best_effort("close the index", self.state_manager.close)
            # A step that failed is not a clean shutdown: the pid stays, and
            # the next mount sweeps.
            if clean and not self._sweep_pending:
                _clear_mount_lock_pid(self.mount_lock_file)
        finally:
            # Release the lock here, not at process exit: the mountpoint is
            # free as soon as the unmount returns, even if a straggler thread
            # (a worker in a call that ignores the close, or past its join
            # timeout) delays the exit. A straggler cannot touch the cache
            # next to a new mount: its cache and index writes go through the
            # index, which is closed. Keep it that way: a cache mutation not
            # gated on the index would race the next mount.
            _release_mount_lock(self.mount_lock_file)

    def _best_effort(self, what: str, step) -> bool:
        """Run a destroy step; log and report False if it raised."""
        try:
            step()
        except Exception:
            self.logger.exception("destroy: could not %s", what)
            return False
        return True

    def _close_backends(self) -> bool:
        """Close the members that can be closed; False if any close raised."""
        clean = True
        for backend in self.backends.values():
            close = getattr(backend, "close", None)
            if close is None:
                continue
            try:
                close()
            except Exception:
                clean = False
                self.logger.exception("Could not close member %s", backend.name)
        return clean


def _release_mount_lock(lock_file) -> None:
    """Close the mount lock file, which releases the flock; idempotent."""
    if lock_file is None or lock_file.closed:
        return
    try:
        lock_file.close()
    except (OSError, ValueError):
        logging.getLogger(__name__).exception("Could not release the mount lock")


def _clear_mount_lock_pid(lock_file) -> None:
    """Blank the pid in a held lock file to record a clean shutdown."""
    if lock_file is None or lock_file.closed:
        return
    try:
        lock_file.seek(0)
        lock_file.truncate()
        lock_file.flush()
    except (OSError, ValueError):
        logging.getLogger(__name__).exception("Could not clear the mount lock pid")


def _acquire_mount_lock(lock_path: Path, mountpoint: str):
    """Take an exclusive, non-blocking lock to prevent duplicate mounts."""
    return _acquire_mount_lock_ex(lock_path, mountpoint)[0]


def _acquire_mount_lock_ex(lock_path: Path, mountpoint: str):
    """Take the mount lock; also report whether the previous session left its pid.

    A clean unmount blanks the pid (_clear_mount_lock_pid). A pid still there
    once we hold the lock means the last session did not get that far: its
    in-flight row updates may be lost and the cache needs
    sweep_stale_cache_metadata. Read under the lock, so a session that takes
    the lock and crashes between our read and our acquisition is not missed.
    The first mount after upgrading from a version that never blanked the
    pid sweeps once. Returns (lock_file, previous_pid_left).
    """
    lock_file = None
    try:
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        lock_file = os.fdopen(fd, 'r+')
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            try:
                existing = lock_file.read().strip()
            finally:
                lock_file.close()
            raise RuntimeError(
                f"Mount already active for {mountpoint}" + (f" (pid {existing})" if existing else "")
            )

        lock_file.seek(0)
        previous_pid_left = lock_file.read().strip() != ""
        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(str(os.getpid()))
        lock_file.flush()
        os.fsync(lock_file.fileno())
        return lock_file, previous_pid_left
    except Exception:
        if lock_file:
            lock_file.close()
        raise


def fuse_subtype_options(backends: Dict[str, Backend]) -> Dict[str, str]:
    """Extra FUSE() keyword arguments that mark a mount with remote members.

    GLib decides whether a mount is remote from the mount-table type, and
    lists only nfs4, cifs, smb2, ncpfs, fuse.sshfs and fuse.portal as remote.
    A plain "fuse" mount reads as a local disk, so Nautilus counts items and
    makes thumbnails, and LocalSearch crawls, through it as if reads were
    cheap. A mount with any SSH or rsync-over-SSH member therefore asks for
    subtype "sshfs"; a mount of only local members keeps the plain type.
    The fsname is unchanged. Typing the mount as sshfs is deliberate: other
    tools that key on fuse.sshfs (systemd network ordering, updatedb's
    PRUNEFS) will see this mount the same way, which suits a mount that is
    backed by remote hosts. Any remote member makes the whole mount remote;
    there is no opt-out (ditz open-questions).
    """
    if any(backend.transport_is_remote for backend in backends.values()):
        return {"subtype": "sshfs"}
    return {}


def listing_fresh_window(readdir_ttl: Optional[float], revalidate_after: float) -> float:
    """Seconds a listing is fresh with watchers off: readdir_ttl when set,
    else revalidate_after, so directories follow the content policy."""
    return max(0.0, float(revalidate_after if readdir_ttl is None else readdir_ttl))


# Kernel entry timeout while watchers run (libfuse's default). The mount
# cannot evict kernel entries (see fuse_mount_options), so a watcher event
# reaches lookups only once the kernel asks again.
WATCHER_KERNEL_TIMEOUT = 1.0
# Kernel attribute timeout: the kernel asks getattr at every stat (see
# fuse_mount_options for why it is never longer).
KERNEL_ATTR_TIMEOUT = 0.0
# How long the kernel remembers that a name does not exist. Short, because a
# remembered miss hides a name that appears behind the mount's back (a file
# added on a member, or a conflict copy such as name.member0 after a split).
DEFAULT_NEGATIVE_TIMEOUT = 10.0


def _kernel_timeout(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number of seconds (got {value!r})")
    value = float(value)
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite number of seconds, 0 or more (got {value})")
    return value


def fuse_mount_options(backends: Dict[str, Backend], *, enable_watchers: bool,
                       fresh_window: float,
                       entry_timeout: Optional[float] = None,
                       negative_timeout: Optional[float] = None) -> Dict[str, object]:
    """Every FUSE() keyword argument beyond nothreads, foreground and allow_other.

    The mount and every mounted test pass these, so tests run under the
    kernel cache the mount really has.

    entry_timeout: how long the kernel trusts a name without a lookup.
    fresh_window is how long the mount trusts a directory listing with
    watchers off (listing_fresh_window: readdir_ttl, else revalidate_after);
    names are kept as long, so a path walk asks nothing for a minute. With watchers on, entries stay at 1 s: a
    watcher invalidates the mount's own listings, but fusepy runs libfuse
    2's high-level fuse_main, which owns the inode table and exposes no
    handle for fuse_lowlevel_notify_inval_entry, so nothing can evict the
    kernel's.

    attr_timeout is 0, so every stat reaches getattr, which answers from
    the cache file or the parent's listing while it is fresh or stale, and
    otherwise stats a member (see NamespaceService.getattr). The kernel refreshes a file's size
    only from expired attributes, even for a read past the size it holds:
    with any attribute timeout, a stat answered from the old cache copy
    just before an open that refetches a file grown on its member makes
    the reads stop at the old size until the attributes expire (a copy out
    of the mount comes out truncated). Not even libfuse's 1 s default is
    safe; tests/test_sync_system.py TestKernelCacheRefetch shows it. So
    it has no override.

    negative_timeout: a missing name is remembered for 10 s. Short, because
    a remembered miss hides a name added behind the mount's back (on a
    member, or a conflict copy such as name.member0 after a split).

    Use libfuse's default buffered I/O without retaining pages across
    opens. A member refetch can replace bytes while preserving size and
    mtime, so auto_cache's comparison can keep old pages after a refetch.
    Warm opens still use Storage's local backing file. Repeated reads
    across opens can require FUSE callbacks again. kernel_cache would
    avoid that cost but keeps pages across opens with no check at all,
    stale ones included; direct_io gives up readahead and shared mmap and
    makes the cost worse. Do not add either.

    Writes through the mount stay visible at once: create, mkdir, unlink,
    rmdir and rename update the kernel's entries themselves. (symlink is
    refused for now and creates nothing.)

    The override arguments replace the defaults (per profile); each, and
    fresh_window, must be finite and 0 or more.
    """
    window = _kernel_timeout("fresh_window", fresh_window)
    if enable_watchers:
        window = WATCHER_KERNEL_TIMEOUT
    options: Dict[str, object] = dict(fuse_subtype_options(backends))
    options["attr_timeout"] = KERNEL_ATTR_TIMEOUT
    options["entry_timeout"] = window if entry_timeout is None else _kernel_timeout("entry_timeout", entry_timeout)
    options["negative_timeout"] = (
        DEFAULT_NEGATIVE_TIMEOUT if negative_timeout is None
        else _kernel_timeout("negative_timeout", negative_timeout)
    )
    return options


def _discard_sigpipe(signum, frame) -> None:
    """A SIGPIPE handler that does nothing: the failed write raises EPIPE."""


_FUSE_INTERRUPTED = ctypes.CFUNCTYPE(ctypes.c_int)(
    ("fuse_interrupted", fusepy._libfuse)
)
_FUSE_EXITED = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p)(
    ("fuse_exited", fusepy._libfuse)
)


def _native_capacity_cancel_reason():
    """Read libfuse2 state only on the thread of a live native callback."""
    context = fusepy._libfuse.fuse_get_context().contents
    if not context.fuse:
        return None
    if _FUSE_INTERRUPTED():
        return "request"
    if _FUSE_EXITED(ctypes.c_void_p(context.fuse)):
        return "session"
    return None


class FUSE(_FusePyFUSE):
    """Give pool waits a same-thread cancellation probe during callbacks."""

    def open(self, path, fip):
        result = super().open(path, fip)
        if (getattr(self.operations, "_experimental_reader_direct_io", False)
                and StorageFS._is_read_only_open(fip.contents.flags)):
            # Buffered FUSE pages belong to the virtual inode. Two readers
            # of different backing inodes must not share that page cache.
            fip.contents.direct_io = 1
        return result

    @staticmethod
    def _wrapper(func, *args, **kwargs):
        # fusepy enters here directly from libfuse. A thread-local scope keeps
        # the probe out of copied contextvars and direct StorageFS calls.
        # init/destroy are not request callbacks and may lack a request
        # pointer; neither acquires a cold-copy lease during teardown.
        if getattr(func, "__name__", None) in ("init", "destroy"):
            return _FusePyFUSE._wrapper(func, *args, **kwargs)
        with capacity_wait_cancellation(_native_capacity_cancel_reason):
            return _FusePyFUSE._wrapper(func, *args, **kwargs)


@contextlib.contextmanager
def _sigpipe_survives_fuse():
    """Keep a write to a dead socket an EPIPE error through FUSE()'s teardown.

    Python starts with SIGPIPE ignored. libfuse 2's teardown
    (fuse_remove_signal_handlers) resets a SIGPIPE disposition it finds
    ignored to the default, behind Python's back (signal.getsignal() still
    says SIG_IGN), and it does so before it runs the filesystem's destroy():
    closing an SSH transport or streaming socket whose peer is gone, there
    or afterwards, would end the process with exit 141 instead of raising
    BrokenPipeError. libfuse leaves a handler alone, so install a no-op one
    for the duration of the mount and ignore it again afterwards.

    Only an ignored SIGPIPE is at risk; a handler or the default the caller
    chose is left in place for the whole mount. signal.signal() works only
    on the main thread (the CLI's); a mount run from another thread cannot
    be guarded and leaves SIGPIPE to the caller.
    """
    if (threading.current_thread() is not threading.main_thread()
            or signal.getsignal(signal.SIGPIPE) != signal.SIG_IGN):
        yield
        return
    signal.signal(signal.SIGPIPE, _discard_sigpipe)
    try:
        yield
    finally:
        signal.signal(signal.SIGPIPE, signal.SIG_IGN)


def raise_descriptor_limit(logger: logging.Logger) -> Optional[int]:
    """Raise the soft RLIMIT_NOFILE to the hard limit; return the soft limit in force afterwards.

    Streaming holds a descriptor per file being filled, retained fills
    included, bounded by cache_size rather than a count, so the common
    default soft limit of 1024 can be reached long before the hard one.
    Never fails the mount: an error is logged and the limit left as it was
    (None if it could not be read). An infinite limit is left alone (Linux
    caps the hard limit at fs.nr_open, so this is not expected there).
    """
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    except (OSError, ValueError) as exc:
        logger.warning("could not read the descriptor limit: %r", exc)
        return None
    if resource.RLIM_INFINITY in (soft, hard) or soft >= hard:
        logger.info("descriptor limit soft=%d hard=%d", soft, hard)
        return soft
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    except (OSError, ValueError) as exc:
        logger.warning("could not raise the descriptor limit from %d to %d: %r", soft, hard, exc)
        return soft
    logger.info("raised the descriptor limit from %d to %d", soft, hard)
    return hard


def mount_storage(mountpoint: str, cache_root: Path, state_db: Path,
                 backends: Dict[str, Backend], cache_size: int,
                 foreground: bool = False, num_sync_workers: int = 2,
                 allow_other: Optional[bool] = None,
                 debug: bool = False,
                 streaming_reads: bool = False,
                 streaming_chunk_size: int = 1024 * 1024,
                 readdir_ttl: Optional[float] = None,
                 enable_watchers: bool = False,
                 streaming_keep_after_close: Optional[StreamingKeepAfterClose] = None,
                 revalidate_after: float = 60.0,
                 listing_max_stale: float = DEFAULT_LISTING_MAX_STALE,
                 entry_timeout: Optional[float] = None,
                 negative_timeout: Optional[float] = None,
                 fuse_threads: bool = False,
                 checksum_reverify_interval: float = DEFAULT_CHECKSUM_REVERIFY_INTERVAL,
                 max_foreground_operations: Optional[int] = None,
                 max_sync_workers: Optional[int] = None,
                 max_download_workers: Optional[int] = None,
                 reported_mountpoint: Optional[str] = None,
                 streaming_read_ahead_window: int = DEFAULT_STREAMING_READ_AHEAD_WINDOW,
                 progressive_listings: bool = False):
    """
    Mount a Storage filesystem

    Args:
        mountpoint: Where to mount the filesystem
        reported_mountpoint: The mountpoint as the user spelled it (the
            profile string), canonicalized and reported by the control
            socket so it matches what 'storage control --profile' computes
            from the same string; defaults to mountpoint
        cache_root: Root directory for cache
        state_db: Path to state database
        backends: Dictionary of backends
        cache_size: Maximum cache size in bytes
        foreground: Run in foreground (default: False)
        num_sync_workers: Number of background sync workers
        max_sync_workers: Optional upper limit for demand-driven sync workers
        allow_other: Allow other users to access the mount (requires root or fuse.conf setting).
                     If None, auto-detects based on whether running as root.
        debug: Enable verbose debug logging
        streaming_reads: Enable uncached range streaming + background prefetch
        streaming_chunk_size: Chunk size used for remote range reads
        max_download_workers: Ceiling for adaptive streaming download workers
        streaming_keep_after_close: When read-ahead outlives the last close;
            None for the default
        streaming_read_ahead_window: Pre-qualification read-ahead in bytes
        revalidate_after: Seconds after which opening a CLEAN cached file
            stats its member (see StorageFS._revalidate_cached_file)
        readdir_ttl, listing_max_stale: listing freshness (see StorageFS)
        checksum_reverify_interval: seconds between re-verifications of
            persisted member hashes; 0 turns them off (see StorageFS)
        entry_timeout, negative_timeout: kernel cache timeouts in seconds;
            None derives them (see fuse_mount_options)
        fuse_threads: Run libfuse's multithreaded loop instead of nothreads.
            The handlers lock as storage/locks.py describes. libfuse 2 has no
            thread cap (a worker is started whenever none is idle, and idle
            workers above 10 exit), so a burst of requests can start as many
            threads, each waiting on a path lock or a member channel; the
            member transport pools bound only what reaches the members
            (ditz threading-fuse-worker-cap). On unmount libfuse joins every
            worker before destroy, so an unmount waits for the slowest member
            call in flight.
        max_foreground_operations: Cap on admitted FUSE callbacks, 4-128,
            with two demand, one metadata and one ordinary slot reserved
            (storage/foreground_admission.py). Requires fuse_threads. It
            does not cap libfuse's native threads. None admits every
            callback at once, as before.

    Raises:
        PermissionError: If allow_other=True but not running as root and user_allow_other not set
    """
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logger = logging.getLogger(__name__)

    # Before the mount lock, so a bad cap fails without side effects.
    if max_foreground_operations is not None:
        if not fuse_threads:
            raise ValueError("max_foreground_operations requires fuse_threads")
        validate_cap(max_foreground_operations)

    # Before the mount lock, so a bad timeout fails without side effects.
    fuse_options = fuse_mount_options(
        backends,
        enable_watchers=enable_watchers,
        fresh_window=listing_fresh_window(readdir_ttl, revalidate_after),
        entry_timeout=entry_timeout,
        negative_timeout=negative_timeout,
    )

    control_mountpoint = str(mountpoint if reported_mountpoint is None else reported_mountpoint)
    desktop_mountpoint = None
    if os.environ.get("STORAGE_EXPERIMENTAL_DESKTOP_ADDITIONS") == "1":
        if not progressive_listings or fuse_options["negative_timeout"] != 0:
            raise ValueError("Desktop listing delivery requires progressive listings and negative_timeout=0")
        desktop_mountpoint = Path(canonical_mountpoint(control_mountpoint))
        if len(os.fsencode(desktop_mountpoint)) > 768:
            raise ValueError("Desktop listing mount path exceeds 768 bytes")

    is_root = os.geteuid() == 0

    # Auto-detect allow_other if not specified
    if allow_other is None:
        allow_other = is_root
        if not is_root:
            logger.warning("Not running as root - mounting with allow_other=False (only you can access)")

    # Validate allow_other setting
    if allow_other and not is_root:
        # Check if user_allow_other is set in /etc/fuse.conf
        try:
            with open('/etc/fuse.conf', 'r') as f:
                fuse_conf = f.read()
                if 'user_allow_other' not in fuse_conf:
                    raise PermissionError(
                        "allow_other=True requires either root privileges or 'user_allow_other' "
                        "to be set in /etc/fuse.conf"
                    )
        except FileNotFoundError:
            raise PermissionError(
                "allow_other=True requires either root privileges or 'user_allow_other' "
                "to be set in /etc/fuse.conf (file not found)"
            )

    # A successful rsync exit can skip a Storage-selected upload when caller
    # options change selection. Reject that configuration before the mount
    # lock, state DB, workers, or FUSE loop can serve a false CLEAN.
    for backend in backends.values():
        if isinstance(backend, RsyncBackend):
            backend.validate_upload_contract()

    # Prevent duplicate mounts on the same cache/mountpoint
    mount_hash = hashlib.sha256(str(mountpoint).encode('utf-8')).hexdigest()[:12]
    lock_path = cache_root / f'.storage.mount.{mount_hash}.lock'
    try:
        lock_file, unclean_shutdown = _acquire_mount_lock_ex(lock_path, mountpoint)
        logger.info("Acquired mount lock at %s for %s", lock_path, mountpoint)
    except RuntimeError as e:
        logger.error(str(e))
        raise

    raise_descriptor_limit(logger)

    fs = StorageFS(
        cache_root,
        state_db,
        backends,
        cache_size,
        num_sync_workers,
        start_sync=False,
        streaming_reads=streaming_reads,
        streaming_chunk_size=streaming_chunk_size,
        max_download_workers=max_download_workers,
        readdir_ttl=readdir_ttl,
        enable_watchers=enable_watchers,
        streaming_keep_after_close=streaming_keep_after_close,
        streaming_read_ahead_window=streaming_read_ahead_window,
        revalidate_after=revalidate_after,
        listing_max_stale=listing_max_stale,
        progressive_listings=progressive_listings,
        desktop_mountpoint=desktop_mountpoint,
        checksum_reverify_interval=checksum_reverify_interval,
        bulk_cold_copies=fuse_threads,
        max_foreground_operations=max_foreground_operations,
        max_sync_workers=max_sync_workers,
        mountpoint=control_mountpoint,
    )
    fs.mount_lock_file = lock_file
    if unclean_shutdown:
        logger.warning(
            "Previous session of %s did not shut down cleanly; the cache will be swept", mountpoint,
        )
        fs.request_stale_sweep()  # started by init(), after FUSE's fork
    try:
        with _sigpipe_survives_fuse():
            FUSE(fs, mountpoint, nothreads=not fuse_threads, foreground=foreground, allow_other=allow_other,
                 **fuse_options)
    finally:
        try:
            if not fs._sweep_pending:
                _clear_mount_lock_pid(lock_file)
            lock_file.close()
        except Exception:
            logger.exception("Exception occurred while closing mount lock file")

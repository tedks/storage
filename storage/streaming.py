import errno
import json
import os
import re
import resource
import secrets
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from enum import Enum, auto
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from fuse import FuseOSError

from .backends.base import (
    Backend, capacity_wait_cancellation, current_interactive_cancel_probe, interactive_request,
    interactive_wait_cancellation,
)
from .backends.local import NOREPLACE_UNSUPPORTED
from .backends.local import rename_noreplace as _rename_noreplace
from .backends.ssh_pool import BulkCapacityCancelled, BulkCapacityTimeout, is_connection_error
from .cache_metadata import (
    PREFIX_XATTR, confirm_member_stat, copy_member_attributes, streaming_prefix_marker,
)
from .control import STAGE_PREFIX, STOPPING_MESSAGE, ControlError, ControlServer, canonical_mountpoint
from .models import FileLocation, FileMetadata, StreamingKeepAfterClose, SyncStatus
from .streaming_settings import (
    DEFAULT_STREAMING_KEEP_AFTER_CLOSE, DEFAULT_STREAMING_READ_AHEAD_WINDOW,
    MAX_READ_AHEAD_WINDOW, parse_keep_after_close, parse_read_ahead_window,
)

# A foreground read fetches only the bytes the reader asked for that are not
# already there or being fetched; streaming_chunk_size is the unit of the
# background worker's read-ahead. The worker starts only once the readers have
# shown they are consuming the file: a contiguous span of this many chunks,
# or the keep-after-close threshold below if that is smaller (so a file the
# threshold calls consumed always gets read-ahead). A content-type sniff
# reads a few KiB (the kernel turns that into at most its readahead, 128K by
# default) and so costs about what it reads, as on a plain sftp mount, with
# nothing speculative; a copy or a player crosses one chunk in its first
# second. Read-ahead, once started, follows the readers for the rest of the
# session.
STREAMING_READ_AHEAD_START_CHUNKS = 1
# Past this many disjoint ranges in a session, foreground reads go back to
# fetching the whole chunk around them. A sniff or a thumbnailer makes a
# handful of reads; a reader making this many scattered ones (a database, an
# archive index) gets chunk locality again, and the range list, which every
# read walks under the session lock, stays near this plus one per chunk
# instead of growing with every read.
STREAMING_MAX_FOREGROUND_FRAGMENTS = 1024

# Bound on the spans tracked per session before the threshold is reached;
# past it the shortest span is dropped. Only a reader making that many
# scattered reads gets here, and losing a short span can only delay the
# threshold, never fake it.
STREAMING_MAX_TRACKED_READ_SPANS = 64
DOWNLOAD_WORKER_IDLE_SECONDS = 30.0
# Yield a turn to a queued closed file after this many active-reader turns.
ACTIVE_DOWNLOAD_BURST = 4
# A turn waiting this long for its member's bulk capacity gives its worker
# back while another member has runnable work and no free worker (see
# StreamingReadManager._bulk_wait_probe).
DOWNLOAD_TURN_YIELD_SECONDS = 0.5
# In _DownloadPool.contended, paired with the member's name, for a queued
# publication-only turn: (LOCAL_PUBLICATION, member). It needs no bulk
# channel, so a range turn waiting for bulk on any member yields to it; a
# confirmation yields only to one on another member (it needs the same
# interactive channel; see _publication_wait_probe).
LOCAL_PUBLICATION = object()
# Automatic worker mode: ranged turns at once on a member that reports no
# background_range_capacity of its own (local directories). SSH and rsync
# members are bounded by their bulk SFTP capacity instead.
AUTOMATIC_UNLIMITED_MEMBER_WORKERS = 4
# Retained fills stop being kept once registered sessions (one partial
# descriptor each) reach 1/this of the soft RLIMIT_NOFILE.
STREAMING_DESCRIPTOR_SHARE = 2
# How long an open waits for a claimed failed-session cleanup (a local
# truncate, fsync and link of the prefix) before it returns EAGAIN.
STREAMING_CLEANUP_WAIT_SECONDS = 30.0

# link() errors after which _install_partial (and StorageFS's prefix
# restore) tries RENAME_NOREPLACE: no hard links on the cache filesystem (EMLINK cannot happen on a fresh
# partial, but the rename would work there too); renameat2 errors meaning
# it has no RENAME_NOREPLACE either.
LINK_UNSUPPORTED = (errno.EPERM, errno.EOPNOTSUPP, errno.ENOTSUP, errno.ENOSYS, errno.EMLINK)
_NOREPLACE_UNSUPPORTED = NOREPLACE_UNSUPPORTED


OBSOLETE_STREAMING_LIMITS = ("max_streaming_sessions", "max_retained_streaming_sessions")


class _PublicationYielded(Exception):
    """A worker's confirming stat gave up its wait for a member channel.

    Raised by _finalize_streaming_session; _run_download_turn ends the
    turn and queues the session to publish again (see
    _publication_wait_probe).
    """


def validate_download_limits(limits):
    for name, value in limits.items():
        if name in OBSOLETE_STREAMING_LIMITS:
            raise ValueError(f"obsolete streaming setting: {name}")
        if name != "max_download_workers":
            raise ValueError(f"unknown download limit: {name}")
        if value is not None and (type(value) is not int or value < 1):
            raise ValueError(f"{name} must be a positive integer or automatic")


class StreamingOpen(Enum):
    CACHED = auto()
    # The cache path holds a failed stream's promoted prefix that the index
    # does not describe: not the file. The opener drops it and tries again.
    PREFIX_CACHED = auto()
    RANGE_UNSUPPORTED = auto()
    SOURCE_MISSING = auto()


# The largest file size a partial can be truncated to (off_t is signed 64-bit).
_MAX_PARTIAL_SIZE = (1 << 63) - 1


@dataclass(frozen=True)
class StreamSource:
    backend: Backend
    # None when the member has no stat. Both are None for a member without
    # range reads: it is never probed for a size it does not need.
    member_stat: Optional[os.stat_result]
    file_size: Optional[int]


class StreamSourceError(OSError):
    """No streaming source could be probed: the cause's errno, raised at open.

    Distinct from the other open errors so StorageFS can still recompute a
    recomputable file, as the whole-file path does when no member serves it.
    """


class _CleanupPending(Exception):
    """The registered session's failed cleanup is claimed; wait for it to leave the registry."""

    def __init__(self, session):
        super().__init__("streaming cleanup in progress")
        self.session = session


def streaming_read_errno(exc: Exception) -> int:
    """The errno read(2) returns for exc: a file gone from the member mid-read is stale, not absent.

    ENOENT from read(2) would tell the caller its open file does not exist.
    """
    if isinstance(exc, FileNotFoundError):
        return errno.ESTALE
    error = streaming_errno(exc)
    return errno.ESTALE if error == errno.ENOENT else error


def streaming_errno(exc: Exception) -> int:
    if isinstance(exc, BulkCapacityCancelled):
        return errno.EINTR
    if isinstance(exc, BulkCapacityTimeout):
        return errno.EAGAIN
    if isinstance(exc, OSError) and exc.errno:
        return exc.errno
    if isinstance(exc, TimeoutError):
        return errno.ETIMEDOUT
    if isinstance(exc, ConnectionError) or is_connection_error(exc):
        return errno.EHOSTUNREACH
    if isinstance(exc, MemoryError):
        return errno.ENOMEM
    return errno.EIO


def _unique_control_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ControlError("Duplicate field in control request")
    return fields


@dataclass(frozen=True)
class _ReadAheadSettings:
    keep_after_close: StreamingKeepAfterClose
    window_bytes: int
    window_shrink_revision: int = 0


@dataclass(eq=False)
class PrefetchSession:
    """Tracks streaming state for an uncached file."""

    canonical_path: str
    virtual_path: str
    backend: Backend
    file_size: int
    final_cache_path: Path
    partial_cache_path: Path
    chunk_size: int
    io_fd: int
    session_id: str = field(default_factory=lambda: secrets.token_hex(16))
    available_ranges: List[Tuple[int, int]] = field(default_factory=list)
    # Byte ranges claimed by a fetch in progress, foreground or background.
    # A range is claimed only where it is missing and not already claimed,
    # so no byte is requested from the member twice.
    in_flight_ranges: List[Tuple[int, int]] = field(default_factory=list)
    refcount: int = 0
    prefetch_complete: bool = False
    finalized: bool = False
    stop_requested: bool = False
    error: Optional[Exception] = None
    background_cursor: int = 0
    background_wrapped: bool = False
    has_foreground_read: bool = False
    # Set (claimed under session.lock, inside prefetch_sessions_lock; see
    # _claim_detach) when the session leaves the registry
    # for good: stopped by the last reader's close, or cleaned up after a
    # failure or cancel. Its partial file is already unlinked or promoted, so
    # it no longer owns the partial path: a new session for the same file may
    # be using it. Cleanup, promotion and finalize skip the path once this is
    # set, and its worker only closes its own descriptor. State-xattr writes
    # check it too, but not atomically with the write (see
    # _update_streaming_state_xattr).
    detached: bool = False
    # Set by the worker's tail once it no longer writes the partial, in the
    # same session.lock section where it reads refcount to decide whether it
    # cleans up a failed session. A release decides in the section where it
    # drops its ref: it cleans up a failed session only if this is already
    # set, and otherwise leaves it to the tail, which will then see no
    # readers. Exactly one of the two sees both conditions.
    worker_done: bool = False
    # Claimed (see _claim_failed_cleanup) in the session.lock section that
    # decides a failed session has no readers left, by the worker's tail or
    # the last release; the claimer alone promotes and removes the session.
    # Opens refuse to attach once it is set, so no reader joins a session
    # whose partial is about to be truncated and renamed.
    failed_cleanup_claimed: bool = False
    # Merged spans the readers asked for, until readers_consumed is set.
    foreground_read_spans: List[Tuple[int, int]] = field(default_factory=list)
    # Set once a span reaches the read-ahead start (see
    # STREAMING_READ_AHEAD_START_CHUNKS); the worker fetches nothing before.
    read_ahead_started: bool = False
    readers_consumed: bool = False
    last_logged_status: str = ""
    last_logged_downloaded_bytes: int = 0
    last_foreground_offset: int = 0
    # The member's stat at session start (None when the member has no
    # stat).
    member_stat: Optional[object] = None
    # The member's stat after the stream, when it agreed with member_stat
    # (cache_metadata.confirm_member_stat): on_finalized's baseline.
    confirmed_stat: Optional[object] = None
    # Set for an inline publication (on release with no worker, or at
    # destroy): finalize makes no member stat, and the unconfirmed result
    # is discarded as master's rule discards any result not agreed.
    unconfirmed_publication: bool = False
    # Seconds a worker's confirming stat has already spent waiting for a
    # channel in attempts that yielded; a requeued attempt gets only the
    # rest of the member's wait budget (see _publication_wait_probe).
    confirmation_waited: float = 0.0
    # Set when that budget ran out: finalize discards, as unconfirmed.
    confirmation_timed_out: bool = False
    # Demand access can arrive before the index row exists. Carry the last
    # timestamp into the new row even if the pending index batch has flushed.
    last_access: float = 0.0
    # Bytes charged to the cache (CacheManager.hold_unlinked_bytes) while
    # this session is replaced with readers still on its unlinked partial;
    # released when its descriptor closes.
    unlinked_charge: int = 0

    def __post_init__(self):
        self.lock = threading.RLock()
        self.io_lock = threading.Lock()
        self.condition = threading.Condition(self.lock)
        self.background_finished = threading.Event()


class _DownloadPool:
    """One turn per session, with priority reconsidered between chunks.

    Callers update a session's readiness under its lock. Workers release
    the pool condition before touching a session, so parked sessions hold
    neither a worker nor a network channel. FIFO within each priority gives
    separate readers turns even if one is far ahead.

    A session offered as local has every byte or has stopped: its turn only
    publishes (finalize, or the cleanup of a failed session). That is local
    I/O plus, for a worker's finalize, one member stat confirming the
    version, made as an interactive request (the member's reserve channel,
    bounded by its connect deadline), never on a bulk channel. Local turns are taken first
    (at most ACTIVE_DOWNLOAD_BURST in a row while a range read is runnable)
    and neither count against nor wait for the member's bulk ceiling.
    In automatic mode the member's range ceiling plus one bounds the
    combined worker demand. Even a member with no bulk capacity can
    publish, and releasing a range slot for publication cannot grow the
    pool once per completed file.
    """

    def __init__(self, limit, run_turn, logger, on_turn_failure=None):
        self.limit = limit
        self.run_turn = run_turn
        # Called, without this pool's lock, for a session whose turn raised.
        self.on_turn_failure = on_turn_failure
        self.logger = logger
        self.idle_seconds = DOWNLOAD_WORKER_IDLE_SECONDS
        self.condition = threading.Condition()
        # Queued sessions -> (has a reader, local); FIFO by insertion.
        self.ready: dict[PrefetchSession, Tuple[bool, bool]] = {}
        # Sessions in a turn -> whether it was taken as local.
        self.running: dict[PrefetchSession, bool] = {}
        self.threads: set[threading.Thread] = set()
        self.active_turns = 0
        # Publication turns taken in a row while a range read was runnable.
        self.local_turns = 0
        self.closing = False
        # Members with runnable sessions and no free worker; see
        # _refresh_contention.
        self.contended: frozenset = frozenset()

    def _member_loads(self):
        """Count all turns and ranged turns separately by member."""
        turns = Counter()
        ranged = Counter()
        for session, local in self.running.items():
            member = session.backend.name
            turns[member] += 1
            if not local:
                ranged[member] += 1
        return turns, ranged

    def _member_capacity(self, session):
        """Concurrent turns allowed on the session's member; None for no member bound.

        A member that sets no limit of its own (a local directory) gets
        AUTOMATIC_UNLIMITED_MEMBER_WORKERS while the pool is automatic, so
        demand alone (one ready file each) cannot start a thread per
        retained fill. Under an explicit max_download_workers that limit is
        such a member's only bound, as before.
        """
        capacity = session.backend.background_range_capacity()
        if capacity is None and self.limit is None:
            return AUTOMATIC_UNLIMITED_MEMBER_WORKERS
        return capacity

    def _turn_fits(self, session, local, turns, ranged):
        if local and self.limit is not None:
            return True
        member = session.backend.name
        capacity = self._member_capacity(session)
        if self.limit is None:
            # A drop in bulk capacity can leave old range turns running.
            # Keep a publication slot available even during that drain.
            worker_capacity = max(capacity, ranged[member]) + 1
            if turns[member] >= worker_capacity:
                return False
        return local or capacity is None or ranged[member] < capacity

    def _eligible(self, *, reserve=False):
        # Growth reserves a slot for each counted session. Contention
        # reports every kind of turn that could take the next slot.
        turns, ranged = self._member_loads()
        for session, (_, local) in self.ready.items():
            if not self._turn_fits(session, local, turns, ranged):
                continue
            yield session
            if reserve:
                member = session.backend.name
                turns[member] += 1
                if not local:
                    ranged[member] += 1

    def _grow(self):
        demand = len(self.running) + sum(1 for _ in self._eligible(reserve=True))
        retried = False
        target = demand if self.limit is None else min(self.limit, demand)
        while len(self.threads) < target:
            worker = None
            try:
                worker = threading.Thread(target=self._run, name="storage-prefetch-worker", daemon=True)
                self.threads.add(worker)
                worker.start()
            except (RuntimeError, OSError, MemoryError) as exc:
                self.threads.discard(worker)
                # Thread.start may report resource exhaustion as RuntimeError without an errno.
                error = errno.ENOMEM if isinstance(exc, MemoryError) else getattr(exc, "errno", None)
                self.logger.warning("streaming worker start failed errno=%s", error or "unknown")
                # There may never be another offer to retry the first
                # worker, e.g. when a complete file is queued to publish.
                if self.threads or retried:
                    break
                retried = True

    def offer(self, session, ready, finished_turn=False, local=False, yielded=False):
        """Queue or withdraw a session after its readiness may have changed.

        Every FUSE read offers its session, so an offer that changes
        nothing (the session already queued at the same priority, running,
        or neither queued nor ready) recomputes no demand and wakes at most
        one worker. It still retries a worker start when the pool has no
        thread at all, which is how a failed start is retried while readers
        keep reading.

        local marks a publication-only turn (see the class docstring).
        yielded (with finished_turn) marks a publication that gave up its
        channel wait to other work: it spends the publication burst, so a
        runnable range read is taken before it again.
        """
        with self.condition:
            if yielded:
                self.local_turns = ACTIVE_DOWNLOAD_BURST
            if finished_turn:
                del self.running[session]
            elif session in self.running:
                # Its turn offers it again when it ends.
                return
            else:
                queued = self.ready.get(session)
                wanted = (session.refcount > 0, local) if ready and not self.closing else None
                if queued == wanted:
                    if wanted is not None:
                        if self.threads:
                            # One worker rechecks member headroom, which can
                            # come back without any offer (a channel refusal
                            # ends); not a wake of every idle worker.
                            self.condition.notify()
                        else:
                            self._grow()
                    return
            if ready and not self.closing:
                self.ready[session] = (session.refcount > 0, local)
                self._grow()
            else:
                self.ready.pop(session, None)
                if finished_turn and not self.threads and self.ready and not self.closing:
                    # The end of an inline turn (take_unstaffed): retry a
                    # worker for what queued meanwhile.
                    self._grow()
            self._refresh_contention()
            self.condition.notify_all()

    def _refresh_contention(self):
        """Publish the members whose runnable work is waiting for a worker.

        Caller holds self.condition. Read without the lock by a turn's
        bulk-capacity probe (see StreamingReadManager._bulk_wait_probe),
        which runs under the member pool's lock: this pool already takes
        that lock (background_range_capacity) under its own, so the probe
        must not take this one. A frozenset is replaced, never mutated, so
        a reader sees one whole snapshot. Queued publication-only work is
        published as (LOCAL_PUBLICATION, member).

        Saturation is measured against the live threads as well as the
        limit: a pool whose growth failed (a thread could not start) has no
        more workers than it has threads, and its queued work waits just
        the same.
        """
        workers = len(self.threads) if self.limit is None else min(self.limit, len(self.threads))
        if len(self.running) < workers:
            self.contended = frozenset()
        else:
            self.contended = frozenset(
                (LOCAL_PUBLICATION, session.backend.name) if self.ready[session][1]
                else session.backend.name
                for session in self._eligible()
            )

    def unstaffed(self, session):
        """Whether the session is queued while the pool has no worker thread.

        True only after a start has failed for every attempt so far (each
        offer of a queued session retries one); a pool with any thread
        reaches every queued session in turn.
        """
        with self.condition:
            return not self.threads and session in self.ready

    def set_limit(self, limit):
        with self.condition:
            self.limit = limit
            self._grow()
            self._refresh_contention()
            self.condition.notify_all()

    def cancel(self, session):
        """Withdraw queued work; return True if no worker owns the session."""
        with self.condition:
            self.ready.pop(session, None)
            self._refresh_contention()
            return session not in self.running

    def take_unstaffed(self, session=None):
        """Let a caller run a local-only publication when no thread starts.

        Takes session's turn, or with None the first eligible queued local
        turn, and returns the session taken, or None. The caller has checked that
        session needs only local work; queued local ones do by definition
        (being terminal is permanent).
        """
        with self.condition:
            if self.threads or (self.limit is not None and len(self.running) >= self.limit):
                return None
            turns, ranged = self._member_loads()
            if session is None:
                session = next((queued for queued, (_, local) in self.ready.items()
                                if local and self._turn_fits(queued, True, turns, ranged)), None)
                if session is None:
                    return None
            elif session not in self.ready or not self._turn_fits(session, True, turns, ranged):
                return None
            del self.ready[session]
            self.running[session] = True
            self._refresh_contention()
            return session

    def move_to_local(self, session):
        """Count a running turn as local from here on: it has moved to publication."""
        with self.condition:
            if self.running.get(session) is False:
                self.running[session] = True
                # A member slot came free: a queued range read may now run.
                self._grow()
                self._refresh_contention()
                self.condition.notify_all()

    def snapshot(self):
        with self.condition:
            return len(self.threads), len(self.running), len(self.ready)

    def _take(self):
        if self.limit is not None and len(self.running) >= self.limit:
            return None
        local = active = closed = None
        # Member headroom is based on in-flight work. Each priority gets
        # its first choice of that headroom before either is selected.
        turns, ranged = self._member_loads()
        for session, (has_reader, is_local) in self.ready.items():
            if local is not None and active is not None and closed is not None:
                break
            if is_local:
                if local is None and self._turn_fits(session, True, turns, ranged):
                    local = session
                continue
            chosen = active if has_reader else closed
            if chosen is not None:
                # Its priority's choice is made; no capacity check for it.
                continue
            if not self._turn_fits(session, False, turns, ranged):
                continue
            if has_reader and active is None:
                active = session
            if not has_reader and closed is None:
                closed = session
        ranged = active is not None or closed is not None
        # A publication first: it is short, needs no member, and frees a
        # registry slot and a descriptor. But no more than
        # ACTIVE_DOWNLOAD_BURST in a row while a range read is runnable,
        # so a stream of publications cannot starve range reads.
        if local is not None and (not ranged or self.local_turns < ACTIVE_DOWNLOAD_BURST):
            self.local_turns = self.local_turns + 1 if ranged else 0
            del self.ready[local]
            self.running[local] = True
            self._refresh_contention()
            return local
        self.local_turns = 0
        if closed is not None and (active is None or self.active_turns >= ACTIVE_DOWNLOAD_BURST):
            session = closed
            self.active_turns = 0
        else:
            session = active
            self.active_turns = self.active_turns + 1 if closed is not None else 0
        if session is not None:
            del self.ready[session]
            self.running[session] = False
            self._refresh_contention()
        return session

    def _run(self):
        while True:
            with self.condition:
                idle_until = time.monotonic() + self.idle_seconds
                while (session := self._take()) is None:
                    remaining = idle_until - time.monotonic()
                    if self.closing or remaining <= 0:
                        self.threads.remove(threading.current_thread())
                        self._refresh_contention()
                        return
                    self.condition.wait(remaining)
            try:
                self.run_turn(session)
            except Exception:
                self.logger.exception("Streaming download turn failed for %s", session.canonical_path)
                if self.on_turn_failure is not None:
                    # Nothing else would offer the session again: a
                    # readerless fill would keep its partial and
                    # descriptor forever. Run while the session is still
                    # in running (without this pool's lock), so an offer
                    # meanwhile (a reader's read) starts no second turn
                    # that races the recovery.
                    try:
                        self.on_turn_failure(session)
                    except Exception:
                        self.logger.exception(
                            "Streaming download turn cleanup failed for %s", session.canonical_path)
                with self.condition:
                    self.running.pop(session, None)
                    self._refresh_contention()
                    self.condition.notify_all()

    def shutdown(self, timeout):
        with self.condition:
            self.closing = True
            self.condition.notify_all()
            workers = list(self.threads)
        deadline = time.monotonic() + timeout
        for worker in workers:
            worker.join(timeout=max(0.0, deadline - time.monotonic()))


class StreamingReadManager:
    """Owns streaming read sessions, range fetches, and control socket state."""

    def __init__(
        self,
        *,
        cache_manager,
        state_manager,
        logger,
        get_config,
        select_stream_source: Callable[[str], Optional[StreamSource]],
        streaming_reads: bool,
        streaming_chunk_size: int,
        partial_suffix: str,
        stream_state_xattr: str,
        keep_after_close: Optional[StreamingKeepAfterClose] = None,
        on_finalized: Optional[Callable[["PrefetchSession"], None]] = None,
        max_download_workers: Optional[int] = None,
        mountpoint: Optional[str] = None,
        read_ahead_window: int = DEFAULT_STREAMING_READ_AHEAD_WINDOW,
        is_unindexed_prefix: Optional[Callable[[str, Path], bool]] = None,
    ):
        self.cache_manager = cache_manager
        # Reported to control clients, which refuse a socket that answers
        # for another mount sharing this cache. None when not mounted, or
        # when the spelling cannot be matched (_mountpoint_unavailable says
        # why): the socket still serves requests that name only the cache.
        self.mountpoint = None
        self._mountpoint_unavailable = None
        if mountpoint is not None:
            try:
                self.mountpoint = canonical_mountpoint(mountpoint)
            except ControlError as exc:
                self._mountpoint_unavailable = str(exc)
        # Called once the complete file is in the cache (StorageFS records
        # the member baseline for revalidation on open).
        self.on_finalized = on_finalized
        self.state_manager = state_manager
        self.logger = logger
        self.get_config = get_config
        # Probes the members for a source: None when no member has the
        # file; raises when none could be probed.
        self.select_stream_source = select_stream_source
        # Whether the file at a cache path is a promoted prefix the index
        # does not describe (StorageFS._is_unindexed_prefix).
        self.is_unindexed_prefix = is_unindexed_prefix or (lambda canonical_path, cache_path: False)
        # Descriptors held by streaming sessions and their staging files,
        # registered or not (a replaced session's readers keep one open).
        self._session_descriptors = 0
        self._session_descriptors_lock = threading.Lock()
        self.streaming_reads = streaming_reads
        self.chunk_size = max(4096, int(streaming_chunk_size))
        limits = {"max_download_workers": max_download_workers}
        validate_download_limits(limits)
        if (type(read_ahead_window) is not int or read_ahead_window < 0
                or read_ahead_window > MAX_READ_AHEAD_WINDOW):
            # The same bound as parse_read_ahead_window, so the window
            # streaming.get reports can always be sent back to streaming.set.
            raise ValueError("read-ahead window must be a byte count from 0 to 2**63 - 1")
        self._download_limits = limits
        self._download_pool = _DownloadPool(
            max_download_workers,
            self._run_download_turn,
            logger,
            on_turn_failure=self._fail_raised_turn,
        )
        if keep_after_close is None:
            keep_after_close = parse_keep_after_close(DEFAULT_STREAMING_KEEP_AFTER_CLOSE)
        self._read_ahead_settings = _ReadAheadSettings(keep_after_close, read_ahead_window)
        self.partial_suffix = partial_suffix
        self.stream_state_xattr = stream_state_xattr

        self.prefetch_sessions: Dict[str, PrefetchSession] = {}
        self.prefetch_sessions_lock = threading.RLock()
        # Set under prefetch_sessions_lock when destroy() starts; no session
        # registers or is attached to after that.
        self._destroying = False
        self._warned_no_noreplace = False
        self._warned_no_noreplace_lock = threading.Lock()
        self._streaming_stats_lock = threading.Lock()
        self._streaming_stats = {
            "streaming_sessions_started": 0,
            "streaming_fallback_opens": 0,
            "streaming_open_error_source_probe": 0,
            "streaming_open_error_descriptors": 0,
            "streaming_open_error_cache_space": 0,
            "foreground_remote_bytes": 0,
            "background_remote_bytes": 0,
            "foreground_fetches": 0,
            "background_fetches": 0,
        }
        self._control_server = ControlServer(
            self.cache_manager.cache_root, self._handle_control_request, self.logger,
        )
        # Whole-file fills (CacheManager.cache_file_result) can make room by
        # stopping readerless retained fills, which the cache's own eviction
        # cannot touch: they have no index row.
        self.cache_manager.reclaim_space = self._reclaim_retained_space_for_cache

    def init(self):
        if self._mountpoint_unavailable is not None:
            self.logger.warning(
                "control socket will report no mountpoint, so --profile cannot reach this mount: %s",
                self._mountpoint_unavailable,
            )
        self._control_server.start()

    def _download_limits_snapshot(self):
        """Serialize the current settings. Caller holds prefetch_sessions_lock."""
        settings = self._read_ahead_settings
        qualification = settings.keep_after_close
        return {
            **self._download_limits,
            "streaming_keep_after_close": {
                "mode": "all" if qualification.match_all else "any",
                "bytes": list(qualification.byte_thresholds),
                "percent": [str(value) for value in qualification.percent_thresholds],
            },
            "streaming_read_ahead_window": settings.window_bytes,
        }

    def download_limits(self):
        with self.prefetch_sessions_lock:
            return self._download_limits_snapshot()

    def update_download_limits(self, limits=None, /, **changes):
        """Apply live limits from a dict (as the control socket sends them)
        and/or keywords. Both parameters are positional-only, so a limit
        named 'self' or 'limits' is just an unknown limit, not a TypeError.
        """
        changes = {**(limits or {}), **changes}
        read_ahead_changes = {}
        for key, parse in (
            ("streaming_keep_after_close", parse_keep_after_close),
            ("streaming_read_ahead_window", parse_read_ahead_window),
        ):
            if key in changes:
                try:
                    read_ahead_changes[key] = parse(changes.pop(key))
                except ValueError as exc:
                    raise ValueError(f"{key}: {exc}") from exc
        validate_download_limits(changes)

        with self.prefetch_sessions_lock:
            if self._destroying:
                raise ValueError("mount is shutting down")
            previous = self._read_ahead_settings
            window = read_ahead_changes.get("streaming_read_ahead_window", previous.window_bytes)
            settings = _ReadAheadSettings(
                read_ahead_changes.get("streaming_keep_after_close", previous.keep_after_close),
                window,
                previous.window_shrink_revision + (window < previous.window_bytes),
            )
            settings_changed = settings != previous
            self._download_limits.update(changes)
            if settings_changed:
                self._read_ahead_settings = settings
            if "max_download_workers" in changes:
                self._download_pool.set_limit(changes["max_download_workers"])
            if settings_changed:
                for session in self.prefetch_sessions.values():
                    with session.lock:
                        if session.readers_consumed or self._download_terminal(session):
                            continue
                        self._refresh_read_ahead_qualification(session, settings.keep_after_close)
                        self._schedule_background(session)
            return self._download_limits_snapshot()

    def list_download_sessions(self):
        with self.prefetch_sessions_lock:
            sessions = []
            for session in self.prefetch_sessions.values():
                with session.lock:
                    sessions.append({
                        "id": session.session_id,
                        "path": session.virtual_path,
                        "backend": session.backend.name,
                        "readers": session.refcount,
                        "size_bytes": session.file_size,
                        "downloaded_bytes": sum(end - start for start, end in session.available_ranges),
                        "status": self._download_status(session),
                    })
            return sessions

    @staticmethod
    def _download_status(session):
        if session.finalized:
            return "complete"
        if session.error is not None:
            return "error"
        if session.prefetch_complete:
            return "finalizing"
        if not session.has_foreground_read:
            return "awaiting-read"
        return "reading" if session.refcount > 0 else "retained"

    def cancel_download_session(self, selector: str):
        return self.cancel_download_session_with_reason(selector)[0]

    def cancel_download_session_with_reason(self, selector: str) -> tuple[str, str | None]:
        """Return the outcome and, for busy or cleanup-failed, the reason."""
        with self.prefetch_sessions_lock:
            for session in self.prefetch_sessions.values():
                if session.session_id != selector:
                    continue
                with session.lock:
                    if session.refcount > 0:
                        return "busy", "readers"
                    if self._download_terminal(session):
                        stopping = session.stop_requested or session.error is not None
                        return "busy", "stopping" if stopping else "finalizing"
                    idle, cleanup_error = self._stop_background_locked(session)
                break
            else:
                return "not-found", None
        self._complete_cancellation(session, idle)
        if cleanup_error is not None:
            detail = cleanup_error.strerror or str(cleanup_error)
            return "cleanup-failed", (
                f"could not remove partial cache file {str(session.partial_cache_path)!r}: {detail}"
            )
        return "cancelled", None

    def destroy(self):
        """Stop every session and reject subsequent streaming opens.

        The refusal is set in the same prefetch_sessions_lock section that
        takes the sessions, so an open racing destroy either registered
        before it (and is stopped here) or registers nothing. Each session
        is detached by claim, as on any other way out of the registry, so
        its partial is unlinked once and a cleanup still running elsewhere
        skips the path. A session whose bytes have all arrived is left to
        finish its finalize while destroy drains the worker pool (see
        _claim_detach for why a complete session is never stopped). One
        whose worker outlives the wait is claimed anyway, against that
        rule, and that is safe only because no successor can register now:
        an unlink before finalize's link makes the link fail (the session
        errors), one after it removes the partial's second name only.

        An open that registered before destroy but has not yet opened the
        partial finds it unlinked and fails with ENOENT, a clean error.
        libfuse runs destroy after its loop has stopped serving requests,
        so the multithreaded loop does not reach this either.
        """
        self._control_server.stop()

        with self.prefetch_sessions_lock:
            self._destroying = True
            sessions = list(self.prefetch_sessions.values())
            for session in sessions:
                self._detach_for_destroy(session)

        self._download_pool.shutdown(timeout=2.0)
        # If thread creation failed, provide the same local publication for
        # fully fetched files. In-flight turns still own their descriptors.
        for session in sessions:
            self._finish_unstaffed_download(session)
        with self.prefetch_sessions_lock:
            for session in sessions:
                self._detach_for_destroy(session, complete_too=True)
        if sessions:
            self.cache_manager.mark_cache_size_dirty()

    def _detach_for_destroy(self, session: PrefetchSession, complete_too: bool = False):
        """Stop the session and, unless it is finishing, claim it and unlink its partial.

        Caller holds prefetch_sessions_lock. Without complete_too a session
        whose bytes have all arrived can still finalize.
        """
        with session.lock:
            if session.prefetch_complete and not complete_too:
                return
            session.stop_requested = True
            session.condition.notify_all()
            if not session.finalized and self._claim_detach(session):
                self._unregister_and_unlink(session)
            idle = self._download_pool.cancel(session)
        if idle:
            self._close_cancelled_download(session)

    def cleanup_stale_partials(self):
        """Delete stale partial-cache files left by prior crashes.

        Startup only (StorageFS.__init__, before the mount serves anything):
        it removes partials and staging files. Control stages can hold
        displaced entries for manual recovery, so skip those subtrees.
        """
        removed = 0
        for root, dirs, files in os.walk(self.cache_manager.cache_root):
            dirs[:] = [name for name in dirs if not name.startswith(STAGE_PREFIX)]
            for name in (*files, *dirs):
                if name.endswith(self.partial_suffix):
                    try:
                        os.unlink(os.path.join(root, name))
                        removed += 1
                    except OSError:
                        continue
        if removed:
            self.cache_manager.mark_cache_size_dirty()
            self.logger.info("Removed %d stale partial cache files", removed)

    def _partial_cache_path(self, cache_path: Path) -> Path:
        return Path(f"{cache_path}{self.partial_suffix}")

    @staticmethod
    def _is_range_available(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
        if start >= end:
            return True

        cursor = start
        for range_start, range_end in ranges:
            if range_end <= cursor:
                continue
            if range_start > cursor:
                return False
            cursor = max(cursor, range_end)
            if cursor >= end:
                return True

        return cursor >= end

    @staticmethod
    def _first_missing_range(
        ranges: List[Tuple[int, int]],
        start: int,
        end: int,
    ) -> Optional[Tuple[int, int]]:
        if start >= end:
            return None

        cursor = start
        for range_start, range_end in ranges:
            if range_end <= cursor:
                continue
            if range_start > cursor:
                return (cursor, min(end, range_start))
            cursor = max(cursor, range_end)
            if cursor >= end:
                return None

        if cursor < end:
            return (cursor, end)
        return None

    @staticmethod
    def _add_available_range(ranges: List[Tuple[int, int]], start: int, end: int):
        if start >= end:
            return

        merged: List[Tuple[int, int]] = []
        inserted = False

        for range_start, range_end in ranges:
            if range_end < start:
                merged.append((range_start, range_end))
                continue
            if end < range_start:
                if not inserted:
                    merged.append((start, end))
                    inserted = True
                merged.append((range_start, range_end))
                continue

            start = min(start, range_start)
            end = max(end, range_end)

        if not inserted:
            merged.append((start, end))

        ranges[:] = merged

    @staticmethod
    def _contiguous_available_prefix(ranges: List[Tuple[int, int]], file_size: int) -> int:
        cursor = 0
        for range_start, range_end in ranges:
            if range_end <= cursor:
                continue
            if range_start > cursor:
                break
            cursor = max(cursor, range_end)
            if cursor >= file_size:
                return file_size
        return min(cursor, file_size)

    def _snapshot_streaming_state(self, session: PrefetchSession, status: str) -> Dict[str, object]:
        with session.lock:
            ranges = list(session.available_ranges)
            downloaded_bytes = sum(max(0, end - start) for start, end in ranges)
            contiguous_bytes = self._contiguous_available_prefix(ranges, session.file_size)
            payload = {
                "status": status,
                "path": session.canonical_path,
                "backend": session.backend.name,
                "file_size": session.file_size,
                "downloaded_bytes": downloaded_bytes,
                "contiguous_bytes": contiguous_bytes,
                "prefetch_complete": bool(session.prefetch_complete),
                "finalized": bool(session.finalized),
                "active_readers": session.refcount,
                "has_foreground_read": bool(session.has_foreground_read),
                "readers_consumed": bool(session.readers_consumed),
                "updated_at": time.time(),
            }
            if session.error is not None:
                error_text = str(session.error).strip()
                if not error_text:
                    error_text = repr(session.error)
                payload["error"] = error_text
                payload["error_type"] = type(session.error).__name__
        return payload

    def _log_streaming_state_change(self, session: PrefetchSession, payload: Dict[str, object]):
        status = str(payload.get("status", "unknown"))
        downloaded = int(payload.get("downloaded_bytes", 0))
        contiguous = int(payload.get("contiguous_bytes", 0))
        file_size = int(payload.get("file_size", 0))
        readers = int(payload.get("active_readers", 0))

        should_log = False
        with session.lock:
            if status != session.last_logged_status:
                should_log = True
                session.last_logged_status = status
                session.last_logged_downloaded_bytes = downloaded
            elif downloaded >= file_size and downloaded != session.last_logged_downloaded_bytes:
                should_log = True
                session.last_logged_downloaded_bytes = downloaded
            elif downloaded - session.last_logged_downloaded_bytes >= max(1, session.chunk_size * 4):
                should_log = True
                session.last_logged_downloaded_bytes = downloaded

        if not should_log:
            return

        error_text = payload.get("error")
        error_type = payload.get("error_type")
        if error_text:
            self.logger.info(
                "streaming %s path=%s backend=%s downloaded=%d/%d contiguous=%d readers=%d error_type=%s error=%s",
                status,
                session.canonical_path,
                session.backend.name,
                downloaded,
                file_size,
                contiguous,
                readers,
                error_type,
                error_text,
            )
        else:
            self.logger.info(
                "streaming %s path=%s backend=%s downloaded=%d/%d contiguous=%d readers=%d",
                status,
                session.canonical_path,
                session.backend.name,
                downloaded,
                file_size,
                contiguous,
                readers,
            )

    def _update_streaming_state_xattr(self, session: PrefetchSession, status: str):
        payload = self._snapshot_streaming_state(session, status)
        self._log_streaming_state_change(session, payload)

        # Written through the session's own descriptor, under io_lock so
        # it stays open: a successor's partial at the same path (after a
        # replacement, _attach) is never written, whatever the timing. Once
        # the descriptor is closed only a finalized session writes, to its
        # final path. A detached session writes nothing; its state is no
        # longer anyone's.
        value = json.dumps(payload, sort_keys=True).encode("utf-8")
        with session.io_lock:
            with session.lock:
                if session.detached:
                    return
                io_fd = session.io_fd
                target_path = session.final_cache_path if session.finalized else None
            try:
                if io_fd >= 0:
                    # The session's own inode: a successor's partial at the
                    # same path is never written, detached or not.
                    os.setxattr(io_fd, self.stream_state_xattr, value)
                elif target_path is not None:
                    os.setxattr(str(target_path), self.stream_state_xattr, value)
            except OSError:
                pass

    def _streaming_stats_snapshot(self) -> Dict[str, object]:
        with self._streaming_stats_lock:
            stats = dict(self._streaming_stats)

        with self.prefetch_sessions_lock:
            active_reader_sessions, retained_sessions = self._download_session_counts()
            active_streaming_sessions = len(self.prefetch_sessions)
        workers, running, queued = self._download_pool.snapshot()

        stats.update({
            "active_streaming_sessions": active_streaming_sessions,
            "streaming_session_descriptors": self.session_descriptor_count(),
            "active_reader_sessions": active_reader_sessions,
            "retained_streaming_sessions": retained_sessions,
            "download_workers": workers,
            "download_workers_running": running,
            "download_sessions_queued": queued,
            "pid": os.getpid(),
            "timestamp": time.time(),
            "streaming_enabled": bool(self.streaming_reads),
        })
        return stats

    def _control_parameters(self, limits: dict) -> dict:
        return {
            "limits": limits,
            "restart_only": {
                "streaming_reads": bool(self.streaming_reads),
                "streaming_chunk_size": self.chunk_size,
            },
        }

    def _handle_control_request(self, request: str) -> dict:
        if request.strip() == "streaming-stats":  # Backward-compatible request.
            return self._streaming_stats_snapshot()
        try:
            arguments = json.loads(request, object_pairs_hook=_unique_control_fields)
        except ControlError:
            raise
        except (ValueError, RecursionError) as exc:
            raise ControlError("Expected a JSON control request object") from exc
        if not isinstance(arguments, dict):
            raise ControlError("Expected a JSON control request object")

        command = arguments.pop("command", None)
        if "cache" in arguments:
            # The client names the cache directory it reached the socket
            # through; a socket moved there from another cache refuses.
            expected = arguments.pop("cache")
            if (not isinstance(expected, list) or len(expected) != 2
                    or any(type(value) is not int for value in expected)):
                raise ControlError("Expected the target cache identity as [device, inode]")
            published = self._control_server.cache_identity
            if published is None:
                # Cleared by stop(): a request still in flight at unmount.
                raise ControlError(STOPPING_MESSAGE)
            if tuple(expected) != published:
                raise ControlError("This control socket was published in a different cache directory")
        if "mountpoint" in arguments:
            # The client names the mount it means; refuse before acting
            # rather than answer for another mount sharing the cache.
            expected = arguments.pop("mountpoint")
            if not isinstance(expected, str):
                raise ControlError("Expected the target mountpoint as a string")
            if self._mountpoint_unavailable is not None:
                raise ControlError(
                    f"This mount reports no mountpoint ({self._mountpoint_unavailable}); "
                    "use --cache to reach it"
                )
            if expected != self.mountpoint:
                raise ControlError(
                    f"This control socket belongs to the mount at {self.mountpoint!r}, not {expected!r}"
                )
        if command in ("status", "streaming.get", "downloads.list") and arguments:
            raise ControlError("Unexpected arguments for control command")
        if command == "status":
            identity = self._control_server.cache_identity
            published = list(identity) if identity is not None else None
            return {
                "mount": {"mountpoint": self.mountpoint, "pid": os.getpid(), "cache": published},
                "stats": self._streaming_stats_snapshot(),
                **self._control_parameters(self.download_limits()),
            }
        if command == "streaming.get":
            return self._control_parameters(self.download_limits())
        if command == "streaming.set":
            changes = arguments.get("limits")
            if set(arguments) != {"limits"} or not isinstance(changes, dict) or not changes:
                raise ControlError("Provide at least one live streaming limit to set")
            try:
                return self._control_parameters(self.update_download_limits(changes))
            except ValueError as exc:
                raise ControlError(str(exc)) from exc
        if command == "downloads.list":
            return {"downloads": self.list_download_sessions()}
        if command == "downloads.cancel":
            session_id = arguments.get("id")
            if (set(arguments) != {"id"} or not isinstance(session_id, str)
                    or re.fullmatch(r"[0-9a-f]{32}", session_id) is None):
                raise ControlError("Provide a complete download ID from 'storage control ... downloads'")
            outcome, reason = self.cancel_download_session_with_reason(session_id)
            response = {"id": session_id, "result": outcome}
            if reason is not None:
                response["reason"] = reason
            return response
        raise ControlError("Unknown mount control command")

    def _record_streaming_stat(self, key: str, value: int = 1):
        with self._streaming_stats_lock:
            self._streaming_stats[key] = self._streaming_stats.get(key, 0) + value

    def _write_session_bytes(self, session: PrefetchSession, offset: int, data: bytes):
        if not data:
            return

        with session.io_lock:
            remaining = memoryview(data)
            if hasattr(os, "pwrite"):
                while remaining:
                    written = os.pwrite(session.io_fd, remaining, offset)
                    if written <= 0:
                        raise OSError(errno.EIO, "partial cache write made no progress")
                    remaining = remaining[written:]
                    offset += written
            else:
                os.lseek(session.io_fd, offset, os.SEEK_SET)
                while remaining:
                    written = os.write(session.io_fd, remaining)
                    if written <= 0:
                        raise OSError(errno.EIO, "partial cache write made no progress")
                    remaining = remaining[written:]

    def _read_member_range(self, session: PrefetchSession, start: int, end: int):
        """The member's bytes for [start, end): (chunks, fetched end), or None if stopped.

        Member reads only; _store_member_range writes them. The caller holds
        the range's claim across both. Raises if the member returns nothing
        at start.
        """
        target_end = min(end, session.file_size)
        if start >= target_end:
            return [], start

        cursor = start
        chunks: List[Tuple[int, bytes]] = []
        while cursor < target_end:
            if session.stop_requested:
                return None
            remaining = target_end - cursor
            chunk = session.backend.read_file(session.canonical_path, cursor, remaining)
            if not chunk:
                break
            chunk = chunk[:remaining]
            chunks.append((cursor, chunk))
            cursor += len(chunk)

        if session.stop_requested:
            return None
        if start < session.file_size and cursor == start:
            raise IOError(
                f"range fetch returned no data for {session.canonical_path} at offset {start}"
            )
        return chunks, cursor

    def _store_member_range(self, session: PrefetchSession, start: int, chunks, fetched_end: int,
                            source: str) -> int:
        """Write bytes read by _read_member_range to the partial; return their end.

        Returns start, writing nothing, for an empty read or a session
        stopped since the read.
        """
        if fetched_end == start or session.stop_requested:
            return start
        for chunk_offset, chunk_data in chunks:
            self._write_session_bytes(session, chunk_offset, chunk_data)

        with session.lock:
            self._add_available_range(session.available_ranges, start, fetched_end)
            if self._is_range_available(session.available_ranges, 0, session.file_size):
                session.prefetch_complete = True
            session.condition.notify_all()

        self._record_streaming_stat(f"{source}_fetches", 1)
        self._record_streaming_stat(f"{source}_remote_bytes", fetched_end - start)
        self._update_streaming_state_xattr(session, "prefetching")
        return fetched_end

    def _fetch_range_into_session(
        self,
        session: PrefetchSession,
        start: int,
        end: int,
        source: str,
    ) -> int:
        read = self._read_member_range(session, start, end)
        if read is None:
            return start
        chunks, fetched_end = read
        return self._store_member_range(session, start, chunks, fetched_end, source)

    @staticmethod
    def _refresh_read_ahead_qualification(session: PrefetchSession, policy: StreamingKeepAfterClose):
        """Evaluate observed reads using one policy. Caller holds session.lock."""
        spans = session.foreground_read_spans
        if session.readers_consumed or not spans:
            return
        longest = max(end - start for start, end in spans)
        threshold = policy.threshold(session.file_size)
        if longest >= threshold:
            session.read_ahead_started = True
            session.readers_consumed = True
            spans.clear()
        elif longest >= STREAMING_READ_AHEAD_START_CHUNKS * session.chunk_size:
            session.read_ahead_started = True

    def _record_foreground_read(self, session: PrefetchSession, start: int, end: int):
        """Track the spans readers asked for. Caller holds session.lock."""
        if session.readers_consumed:
            return
        spans = session.foreground_read_spans
        self._add_available_range(spans, start, end)
        self._refresh_read_ahead_qualification(session, self._read_ahead_settings.keep_after_close)
        if len(spans) > STREAMING_MAX_TRACKED_READ_SPANS:
            # Never the span this read just joined: the read-ahead bound is
            # measured from it, and short sequential reads must be able to
            # grow it to the threshold.
            spans.remove(min(
                (span for span in spans if not span[0] <= start < span[1]),
                key=lambda span: span[1] - span[0],
            ))

    def _unbounded_read_ahead_chunk(
        self,
        session: PrefetchSession,
        cursor: int,
        wrapped: bool,
    ) -> Tuple[Optional[int], bool]:
        """The next chunk to fetch once the readers consumed the file.

        Caller holds session.lock. Runs forward from the readers' latest
        offset to the end of the file, then wraps once to fill what is
        missing before it. Returns (chunk start, wrapped); the start is None
        when nothing is missing.
        """
        if not wrapped:
            desired_start = (session.last_foreground_offset // session.chunk_size) * session.chunk_size
            cursor = max(cursor, desired_start)
        # The chunk-sized steps from cursor (which a short fetch can leave
        # unaligned) to the first one holding a missing byte, found from the
        # range list rather than by testing each chunk under the lock.
        if cursor < session.file_size:
            missing = self._first_missing_range(session.available_ranges, cursor, session.file_size)
            if missing is not None:
                steps = (missing[0] - cursor) // session.chunk_size
                return cursor + steps * session.chunk_size, wrapped
        missing = self._first_missing_range(session.available_ranges, 0, session.file_size)
        if missing is None:
            return None, wrapped
        return (missing[0] // session.chunk_size) * session.chunk_size, True

    def _bounded_read_ahead_range(self, session: PrefetchSession) -> Optional[Tuple[int, int]]:
        """The next unclaimed bytes within the speculative window, or None.

        Caller holds session.lock. Start after the span containing the latest
        read and clip both the window and the fetch to their byte boundaries.
        """
        offset = session.last_foreground_offset
        for span_start, span_end in session.foreground_read_spans:
            if span_start <= offset < span_end:
                limit = min(session.file_size, span_end + self._read_ahead_settings.window_bytes)
                fetch = self._first_unclaimed_missing_range(session, span_end, limit)
                if fetch is not None:
                    start, end = fetch
                    return start, min(end, start + session.chunk_size)
                break
        return None

    @staticmethod
    def _covered_ranges(session: PrefetchSession) -> List[Tuple[int, int]]:
        """The session's available and in-flight ranges, sorted. Caller holds session.lock."""
        return sorted(session.available_ranges + session.in_flight_ranges)

    @staticmethod
    def _missing_run_start(covered: List[Tuple[int, int]], offset: int) -> int:
        """Where the run of unfetched, unclaimed bytes holding offset begins.

        covered is _covered_ranges(session), taken under session.lock.
        """
        run_start = 0
        for range_start, range_end in covered:
            if range_start > offset:
                break
            run_start = max(run_start, range_end)
        return run_start

    @staticmethod
    def _first_unclaimed_missing_range(
        session: PrefetchSession,
        start: int,
        end: int,
        covered: Optional[List[Tuple[int, int]]] = None,
    ) -> Optional[Tuple[int, int]]:
        """The first range in [start, end) neither available nor in flight.

        Caller holds session.lock. covered, if given, is _covered_ranges(session)
        taken in the same locked section (a caller asking twice sorts once).
        """
        if covered is None:
            covered = StreamingReadManager._covered_ranges(session)
        return StreamingReadManager._first_missing_range(covered, start, end)

    def _ensure_streaming_range(self, session: PrefetchSession, start: int, end: int):
        if start >= end:
            return

        recorded = False
        while True:
            with session.lock:
                if not recorded:
                    # In the section that claims the reader's range below,
                    # so a worker woken here cannot claim it first.
                    self._record_foreground_read(session, start, end)
                    session.last_foreground_offset = start
                    recorded = True
                session.has_foreground_read = True

                if self._is_range_available(session.available_ranges, start, end):
                    self._schedule_background(session)
                    return

                if session.stop_requested:
                    raise FuseOSError(errno.EINTR)
                if session.error is not None:
                    raise FuseOSError(streaming_read_errno(session.error))

                # Only what the reader asked for: not rounded up to a chunk,
                # which is what made a 4 KiB sniff cost a whole chunk.
                covered = self._covered_ranges(session)
                fetch = self._first_unclaimed_missing_range(session, start, end, covered)
                if fetch is None:
                    # The rest is in flight; its fetch notifies when done.
                    self._schedule_background(session)
                    session.condition.wait(timeout=0.05)
                    continue
                if len(session.available_ranges) > STREAMING_MAX_FOREGROUND_FRAGMENTS:
                    # The missing run around the read, out to its chunk.
                    chunk_start = (fetch[0] // session.chunk_size) * session.chunk_size
                    chunk_end = min(chunk_start + session.chunk_size, session.file_size)
                    fetch = self._first_unclaimed_missing_range(
                        session, max(chunk_start, self._missing_run_start(covered, fetch[0])), chunk_end,
                        covered,
                    )

                session.in_flight_ranges.append(fetch)
                self._schedule_background(session)

            try:
                _ = self._fetch_range_into_session(
                    session,
                    fetch[0],
                    fetch[1],
                    source="foreground",
                )
            except Exception as exc:
                self.logger.warning("streaming foreground range failed errno=%d", streaming_errno(exc))
                with session.lock:
                    if session.error is None:
                        session.error = exc
                    session.condition.notify_all()
                self._update_streaming_state_xattr(session, "error")
                raise FuseOSError(streaming_read_errno(exc)) from exc
            finally:
                with session.lock:
                    session.in_flight_ranges.remove(fetch)
                    self._schedule_background(session)
                    session.condition.notify_all()

    def _count_session_descriptor(self, delta: int):
        with self._session_descriptors_lock:
            self._session_descriptors += delta

    def session_descriptor_count(self) -> int:
        with self._session_descriptors_lock:
            return self._session_descriptors

    def _close_streaming_session_resources(self, session: PrefetchSession):
        with session.io_lock:
            with session.lock:
                io_fd = session.io_fd
                session.io_fd = -1
                charge = session.unlinked_charge
                session.unlinked_charge = 0

        if io_fd >= 0:
            try:
                os.close(io_fd)
            except OSError:
                pass
            self._count_session_descriptor(-1)
        if charge:
            self.cache_manager.release_unlinked_bytes(charge)

    def open_session_inode(self, session: PrefetchSession, flags: int) -> int:
        """Open the session's own file for a reader that holds a ref on it.

        Never by its path: once a session fails and a later open replaces
        it, its partial path names the successor's file, whose range map is
        not this session's (ranges this session has would read as the
        successor's holes). /proc/self/fd reopens the inode the session
        writes, linked, renamed into the cache or unlinked. io_lock keeps
        the descriptor from closing meanwhile; it closes at the last
        release, at destroy (the open gets ENOENT), or when finalize saw no
        readers: then -1, and the caller opens the installed cache file by
        name. Without procfs the open is EIO, logged.
        """
        with session.io_lock:
            io_fd = session.io_fd
            if io_fd >= 0:
                try:
                    return os.open(f"/proc/self/fd/{io_fd}", flags & ~os.O_NOFOLLOW)
                except FileNotFoundError:
                    if os.path.isdir("/proc/self/fd"):
                        raise
                    self.logger.error("streaming needs /proc/self/fd to open a session's file")
                    raise OSError(errno.EIO, "procfs unavailable") from None
            with session.lock:
                finalized = session.finalized
        if finalized:
            # Finalize closes the descriptor when it saw no readers, which a
            # reader attaching after that decision does not change; the
            # session's inode is then the cache file it installed, which the
            # caller opens by name under its descriptor-table lock (-1).
            return -1
        raise FileNotFoundError(errno.ENOENT, "streaming session closed")

    def _remove_prefetch_session(self, session: PrefetchSession):
        with self.prefetch_sessions_lock:
            current = self.prefetch_sessions.get(session.canonical_path)
            if current is session:
                self.prefetch_sessions.pop(session.canonical_path, None)

    def _discard_staging_file(self, io_fd: int, path: Path):
        # Best effort cleanup must preserve the failure which brought us here.
        try:
            os.close(io_fd)
        except OSError:
            pass
        self._count_session_descriptor(-1)
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
        self.cache_manager.mark_cache_size_dirty()

    def _discard_unregistered_prefetch_session(self, session: PrefetchSession):
        self._close_streaming_session_resources(session)
        with session.lock:
            if session.detached:
                return
        try:
            session.partial_cache_path.unlink(missing_ok=True)
        except OSError:
            pass
        self.cache_manager.mark_cache_size_dirty()

    @staticmethod
    def _claim_detach(session: PrefetchSession) -> bool:
        """Mark the session detached; False if it already was. Caller holds session.lock.

        Callers that also decide something about the session (the stop on
        last close) claim in the same session.lock section as the decision.
        Finalize checks detached and range completeness under session.lock
        and installs the partial after dropping it, so the stop alone does
        not exclude an install already past that check. What does is that the stop also
        requires prefetch_complete to be unset, and _fetch_range_into_session
        sets it in the same section that completes the ranges: a finalize
        past its check implies prefetch_complete, so no stop. Keep both, the
        predicate and where prefetch_complete is set, or this breaks.
        """
        if session.detached:
            return False
        session.detached = True
        return True

    def _unregister_and_unlink(self, session: PrefetchSession) -> OSError | None:
        """Drop a claimed session and return any error removing its partial.

        Caller holds prefetch_sessions_lock, which is what keeps a fresh
        session from installing its partial at the same path (the rename at
        registration) until the unlink is done. A session no longer in the
        registry here is one destroy() claims after its worker stopped
        short of finalizing; destroy refuses every open from its start, so
        no successor owns the path and the unlink is still ours.

        The cache size is marked stale here too, not only by the callers
        after the lock: space reclaim (_reclaim_retained_space) measures the
        deficit after a scan under this lock, and must see a partial
        unlinked before it as freed. The mark takes no cache lock (see
        CacheManager.mark_cache_size_dirty), so this lock never waits on a
        rescan or an eviction.

        For a replaced session, the old reader pins the unlinked inode
        and its bytes are already reserved. A fresh scan avoids charging
        both the old name and the reservation on the replacement's open.
        """
        if self.prefetch_sessions.get(session.canonical_path) is session:
            self.prefetch_sessions.pop(session.canonical_path, None)
        cleanup_error = None
        try:
            session.partial_cache_path.unlink(missing_ok=True)
        except OSError as exc:
            cleanup_error = exc
            # The next session for this path renames its own file over it
            # at registration; a mount restart sweeps it otherwise.
            self.logger.warning(
                "streaming could not remove partial %s: %r", session.partial_cache_path, exc,
            )
        self.cache_manager.mark_cache_size_dirty()
        return cleanup_error

    def _cleanup_prefetch_session(self, session: PrefetchSession, status: str):
        # Single-shot: release and the worker's tail can both reach cleanup
        # for one failed session, and only the first may touch the path.
        self._update_streaming_state_xattr(session, status)
        with self.prefetch_sessions_lock:
            with session.lock:
                claimed = self._claim_detach(session)
                # An open waiting for this cleanup (_wait_for_cleanup) retries.
                session.condition.notify_all()
            if claimed:
                self._unregister_and_unlink(session)
        self._close_streaming_session_resources(session)
        self.cache_manager.mark_cache_size_dirty()

    def _install_partial(self, session: PrefetchSession) -> str:
        """Move the session's partial to the final cache path unless that path is taken.

        Returns "installed"; or "taken", leaving the partial where it is, if
        the final path already exists. A session starts only for a file that is not cached,
        so anything at the final path now was put there since: a full-file
        fetch (a write-open, or an open that found no streaming slot),
        create(), or a rename onto the path. That file is at least as new as
        the member bytes the session fetched, and a writer may hold it open,
        so the session's bytes never replace it. The no-replace is atomic:
        link() fails if the name exists. Where the cache filesystem has no
        hard links, renameat2(RENAME_NOREPLACE) does the same; where it has
        neither, the partial is not installed at all ("unsupported"): a
        check followed by a rename would lose a fill in between. The
        readers keep their bytes, and the file is not cached by this
        session (warned once per mount). Raises OSError otherwise.
        """
        partial_path = session.partial_cache_path
        final_path = session.final_cache_path
        try:
            os.link(partial_path, final_path)
        except FileExistsError:
            return "taken"
        except OSError as exc:
            if exc.errno not in LINK_UNSUPPORTED:
                raise
            try:
                return "installed" if _rename_noreplace(partial_path, final_path) else "taken"
            except OSError as rename_exc:
                if rename_exc.errno not in _NOREPLACE_UNSUPPORTED:
                    raise
            with self._warned_no_noreplace_lock:
                first_warning = not self._warned_no_noreplace
                self._warned_no_noreplace = True
            if first_warning:
                self.logger.warning(
                    "streaming cannot install files in the cache without replacing: its filesystem "
                    "has neither hard links nor RENAME_NOREPLACE; streamed files are not cached",
                )
            return "unsupported"
        try:
            os.unlink(partial_path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            # A second name for the cached file; the next session for the
            # path renames its own partial over it, a restart sweeps it.
            self.logger.warning(
                "streaming could not remove partial %s after install: %r", partial_path, exc,
            )
        return "installed"

    @staticmethod
    def _not_installed_reason(outcome: str) -> str:
        """The log reason for an _install_partial outcome other than "installed"."""
        return "cache-path-filled" if outcome == "taken" else outcome

    def _discard_superseded_session(self, session: PrefetchSession, outcome: str):
        """Finish a complete session whose partial was not installed (outcome, see _install_partial).

        Mostly "taken": the final path was filled by something else.

        The partial is dropped (see _install_partial) and the session leaves
        the registry, so later opens use the cached file. Readers still
        attached keep reading their descriptors on the partial's inode, which
        holds every byte. finalized is set so their last release closes the
        session's descriptor; no metadata is recorded and on_finalized does
        not run, since the cache holds the other file.
        """
        self.logger.info(
            "streaming not installed path=%s backend=%s reason=%s; partial discarded",
            session.canonical_path,
            session.backend.name,
            self._not_installed_reason(outcome),
        )
        with self.prefetch_sessions_lock:
            with session.lock:
                claimed = self._claim_detach(session)
            if claimed:
                self._unregister_and_unlink(session)
        with session.lock:
            session.prefetch_complete = True
            session.finalized = True
            should_close = session.refcount == 0
            session.condition.notify_all()
        self._log_streaming_state_change(session, self._snapshot_streaming_state(
            session, "superseded" if outcome == "taken" else outcome))
        self.cache_manager.mark_cache_size_dirty()
        if should_close:
            self._close_streaming_session_resources(session)

    def _promote_failed_session_cache_prefix(self, session: PrefetchSession) -> bool:
        with session.lock:
            if session.detached:
                return False
            ranges = list(session.available_ranges)
            contiguous_bytes = self._contiguous_available_prefix(ranges, session.file_size)
            final_path = session.final_cache_path
            io_fd = session.io_fd

        if contiguous_bytes <= 0:
            return False

        try:
            if io_fd >= 0:
                with session.io_lock:
                    os.ftruncate(io_fd, contiguous_bytes)
                    # A full fetch that loses the install race to this
                    # prefix must not index it (StorageFS._ensure_file_in_cache);
                    # an unmarked prefix is not kept.
                    marker = streaming_prefix_marker(session.backend.name, os.fstat(io_fd))
                    os.setxattr(io_fd, PREFIX_XATTR, marker)
                    os.fsync(io_fd)
            else:
                marker = streaming_prefix_marker(session.backend.name, session.partial_cache_path.stat())
                os.setxattr(str(session.partial_cache_path), PREFIX_XATTR, marker)

            final_path.parent.mkdir(parents=True, exist_ok=True)
            # A prefix is kept only for a file the index does not describe
            # (never cached): served offline, never synced, never evicted.
            # A path with a row (evicted, or invalidated by a member change)
            # would take the prefix for the file: the next open would see a
            # lost write and mark it DIRTY, and the sync would upload the
            # prefix over the member, or report a false CONFLICT after an
            # invalidation (ditz streaming-promoted-prefix-false-conflict).
            # The check and the install are one step under the index lock.
            # A create makes its file before its row, which the no-replace
            # install refuses; a full fetch that loses the race to this
            # install finds the marker and fetches again instead of indexing
            # the prefix.
            with self.state_manager.metadata_lock:
                if self.state_manager.get_file_metadata(session.canonical_path) is not None:
                    outcome = "indexed"
                else:
                    outcome = self._install_partial(session)
            if outcome != "installed":
                self.logger.info(
                    "streaming partial-cache skipped path=%s backend=%s reason=%s",
                    session.canonical_path,
                    session.backend.name,
                    self._not_installed_reason(outcome),
                )
                return False
            self.logger.info(
                "streaming partial-cache path=%s backend=%s bytes=%d",
                session.canonical_path,
                session.backend.name,
                contiguous_bytes,
            )
            return True
        except OSError as exc:
            self.logger.warning(
                "streaming partial-cache promotion failed path=%s backend=%s bytes=%d: %r",
                session.canonical_path,
                session.backend.name,
                contiguous_bytes,
                exc,
            )
            return False

    @staticmethod
    def _claim_failed_cleanup(session: PrefetchSession) -> bool:
        """Claim the cleanup of a failed session; False if it was claimed already.

        Caller holds session.lock, in the same section where it saw the
        error and no readers. The claim has to be made there, not later in
        _cleanup_failed_session: an open attaching in between would hold a
        ref to a session whose partial is then truncated to its contiguous
        prefix (short reads), and _create_or_attach_prefetch_session checks
        the claim under session.lock to refuse exactly that. Promotion
        checks detached and then renames outside session.lock, so the claim
        also keeps a second cleanup out entirely.
        """
        if session.failed_cleanup_claimed:
            return False
        session.failed_cleanup_claimed = True
        return True

    def _cleanup_failed_session(self, session: PrefetchSession):
        """Promote a failed session's prefix, or drop it; caller claimed the cleanup.

        The claim is taken before promote and cleanup run, so if either
        raised something other than OSError (promotion catches those) no
        later release could retry, and the session would stay registered.
        That cannot happen today; do not add a raising step here without
        handling it.
        """
        assert session.failed_cleanup_claimed, "claim with _claim_failed_cleanup first"
        if self._promote_failed_session_cache_prefix(session):
            self._cleanup_prefetch_session(session, "partial-cache")
            return
        self._cleanup_prefetch_session(session, "failed")

    def _cleanup_cancelled_session(self, session: PrefetchSession):
        self._cleanup_prefetch_session(session, "cancelled")

    def _finalize_streaming_session(self, session: PrefetchSession):
        with session.lock:
            if session.finalized or session.error is not None or session.detached:
                return
            if not self._is_range_available(session.available_ranges, 0, session.file_size):
                return
            io_fd = session.io_fd

        if io_fd < 0:
            return

        # From the install until the rows are stored, under the index lock:
        # once the file is at its final path a write-open finds it cached
        # and creates no row, so a write's mark_dirty (which takes this
        # lock) must find the row this stores, not none. Otherwise finalize
        # stores CLEAN from a stat taken before the write and the release
        # queues no sync (ditz streaming-finalize-row-window). The location
        # rows go in the same section, so an eviction or rename cannot run
        # between the row and them. Only local file calls run under it (no
        # fsync); the cache lock is taken after. Only the install and the
        # calls before it raise OSError here: the row and location stores
        # catch their own.
        metadata = None
        try:
            # The member's stat once more. A version other than the one the
            # session probed is not installed: the readers keep their bytes,
            # the partial is dropped, and the next open fetches the file
            # again, so no stat pairs the newer version's attributes with
            # these bytes.
            #
            # Only a worker's publication confirms. An inline one (a release
            # with no worker, or destroy) makes no member stat: its result
            # counts as not agreed and is discarded, and the next open
            # fetches again, so unverified bytes are never published.
            if session.unconfirmed_publication:
                self._discard_superseded_session(session, "unconfirmed")
                self._record_streaming_stat("streaming_unconfirmed_discards", 1)
                return
            # A worker's stat is an interactive request: the member's
            # interactive reserve and its connect deadline, never a bulk
            # lease. It can still wait behind a bulk lease when SSH
            # negotiated a single shared channel, or behind other
            # confirmations on the reserve; that wait yields under
            # contention and is bounded across yields
            # (_publication_wait_probe).
            # A deadline failure is retried once, then the probe stands in
            # when the size matches (confirm_member_stat); what an
            # unconfirmed result means beyond that is the decision below,
            # unchanged from master.
            try:
                with interactive_request():
                    confirmed, agreed = confirm_member_stat(
                        session.backend, session.canonical_path, session.member_stat,
                        os.fstat(io_fd).st_size)
            except BulkCapacityCancelled as exc:
                if session.stop_requested:
                    # Stopped (destroy) during the channel wait, not
                    # contention: nothing is published, and the finish
                    # takes the cancelled-session cleanup.
                    return
                if session.confirmation_timed_out:
                    # The member's wait budget ran out across attempts:
                    # unconfirmed, so discarded like any result not agreed.
                    self._discard_superseded_session(session, "unconfirmed")
                    self._record_streaming_stat("streaming_unconfirmed_discards", 1)
                    return
                if current_interactive_cancel_probe() is not None:
                    # The turn's channel-wait probe gave up under contention.
                    raise _PublicationYielded() from exc
                # Otherwise (and a BulkCapacityTimeout, never raised for an
                # interactive request today) nothing was confirmed or
                # disagreed, so it is not member-changed: the session fails
                # and its readers are woken, as for any failed finalize.
                raise OSError(errno.EINTR, str(exc)) from exc
            except BulkCapacityTimeout as exc:
                raise OSError(errno.EAGAIN, str(exc)) from exc
            if not agreed:
                self._discard_superseded_session(session, "member-changed")
                # Counted once the partial is gone and the session finished.
                self._record_streaming_stat("streaming_member_changed_discards", 1)
                return
            session.confirmed_stat = confirmed
            copy_member_attributes(io_fd, confirmed)
            os.fsync(io_fd)
            session.final_cache_path.parent.mkdir(parents=True, exist_ok=True)
            with self.state_manager.metadata_lock:
                outcome = self._install_partial(session)
                if outcome == "installed":
                    metadata = self._store_finalized_row(session)
                    if metadata is not None:
                        self._add_finalized_locations(session, metadata)
        except OSError as exc:
            with session.lock:
                session.error = exc
                session.condition.notify_all()
            return

        if outcome != "installed":
            self._discard_superseded_session(session, outcome)
            return

        if metadata is not None:
            self._replay_session_access(session)
        self.cache_manager.mark_cache_size_dirty()

        with session.lock:
            session.prefetch_complete = True
            session.finalized = True
            should_close = session.refcount == 0
            session.condition.notify_all()

        if self.on_finalized is not None:
            try:
                self.on_finalized(session)
            except Exception:
                self.logger.exception("on_finalized failed for %s", session.canonical_path)

        self._update_streaming_state_xattr(session, "complete")
        self._remove_prefetch_session(session)

        if should_close:
            self._close_streaming_session_resources(session)

    def _store_finalized_row(self, session: PrefetchSession) -> Optional[FileMetadata]:
        """Store the row for a just-installed file; caller holds the index lock.

        Returns the stored row, or None when the file is already gone.
        """
        try:
            st = os.lstat(str(session.final_cache_path))
        except OSError:
            return None
        with session.lock:
            last_access = session.last_access
        metadata = self.state_manager.get_file_metadata(session.canonical_path)
        if not metadata:
            config = self.get_config(session.canonical_path)
            metadata = FileMetadata(
                virtual_path=session.canonical_path,
                size=st.st_size,
                checksum=None,
                last_access=last_access,
                last_modified=st.st_mtime,
                sync_status=SyncStatus.CLEAN,
                replica_count=config.replica_count,
                recomputable=config.recomputable,
                recompute_cmd=config.recompute_cmd,
                encrypted=config.encrypted,
                encryption_key_id=None,
            )
        else:
            metadata.size = st.st_size
            metadata.last_access = last_access
            metadata.last_modified = st.st_mtime
            if metadata.sync_status != SyncStatus.DIRTY:
                metadata.sync_status = SyncStatus.CLEAN
        # Mirrors the row as stored: a write during the fill keeps its
        # DIRTY in SQLite, and the xattr must say the same.
        return self.cache_manager.store_file_metadata(metadata, cache_path=session.final_cache_path)

    def _replay_session_access(self, session: PrefetchSession):
        """Carry a read that raced the row store into the stored row.

        A read between _store_finalized_row's snapshot and its store
        advanced session.last_access, and its batched update may have
        flushed before the row existed and matched nothing. Called once the
        row is stored, and outside the index lock: the access batch takes
        its own lock and then the index lock, so taking them the other way
        round could deadlock with a flush. The access path keeps the
        larger timestamp, so replaying one already recorded changes
        nothing. A read whose session update this misses queues its own
        update after the store, and that one finds the row.
        """
        with session.lock:
            latest = session.last_access
        if latest > 0:
            self.state_manager.update_access_time(session.canonical_path, accessed_at=latest)

    def _add_finalized_locations(self, session: PrefetchSession, metadata: FileMetadata):
        """Record the member and the cache as holding the file; caller holds the index lock."""
        for backend_name, is_cached in ((session.backend.name, False), ("cache", True)):
            try:
                self.state_manager.add_file_location(
                    FileLocation(
                        virtual_path=session.canonical_path,
                        backend_name=backend_name,
                        checksum=metadata.checksum or "",
                        last_synced=time.time(),
                        is_cached=is_cached,
                    )
                )
            except Exception:
                pass

    @staticmethod
    def _download_terminal(session: PrefetchSession) -> bool:
        return session.stop_requested or session.error is not None or session.prefetch_complete

    def _next_background_fetch(self, session: PrefetchSession):
        """Return a missing span and its wrap flag. Caller holds session.lock."""
        if self._download_terminal(session) or not session.read_ahead_started:
            return None
        wrapped = session.background_wrapped
        if not session.readers_consumed:
            fetch = self._bounded_read_ahead_range(session)
            return (fetch, wrapped) if fetch is not None else None
        chunk_start, wrapped = self._unbounded_read_ahead_chunk(
            session, session.background_cursor, wrapped,
        )
        if chunk_start is None:
            return None
        chunk_end = min(chunk_start + session.chunk_size, session.file_size)
        fetch = self._first_unclaimed_missing_range(session, chunk_start, chunk_end)
        return (fetch, wrapped) if fetch is not None else None

    def _schedule_background(self, session: PrefetchSession, finished_turn=False):
        """Reconsider work after a read, close, reattach or registration.

        Caller holds session.lock and has already claimed any foreground
        range it plans to fetch. A file waiting for a read or for a range
        already claimed by a reader takes no pool slot. A terminal session
        is offered as local: its turn only publishes.
        """
        terminal = self._download_terminal(session)
        ready = not session.worker_done and (
            terminal or self._next_background_fetch(session) is not None
        )
        self._download_pool.offer(session, ready, finished_turn=finished_turn, local=terminal)

    def _claim_background_chunk(self, session: PrefetchSession):
        """Claim the next background range: (range, wrapped), or None if none is due."""
        with session.lock:
            next_fetch = self._next_background_fetch(session)
            if next_fetch is not None:
                session.in_flight_ranges.append(next_fetch[0])
            return next_fetch

    @staticmethod
    def _release_claim(session: PrefetchSession, fetch: Tuple[int, int]):
        with session.lock:
            session.in_flight_ranges.remove(fetch)
            session.condition.notify_all()

    def _store_background_chunk(self, session: PrefetchSession, fetch, wrapped: bool, read):
        """Write a background read to the partial; the caller still holds its claim."""
        if read is None:
            return
        fetched_end = self._store_member_range(session, fetch[0], *read, source="background")
        with session.lock:
            session.background_cursor = max(fetched_end, fetch[0] + 1)
            session.background_wrapped = wrapped

    def _run_download_turn(self, session: PrefetchSession, inline: bool = False):
        """One turn: a chunk, or the publication of a terminal session.

        inline: run by a caller with no worker (a release, or destroy; see
        _finish_unstaffed_download). Its publication makes no member stat
        and discards the file (see _finalize_streaming_session).
        """
        with session.lock:
            settings = self._read_ahead_settings
            speculative = not session.readers_consumed
            fetch_due = self._next_background_fetch(session) is not None

        if fetch_due:
            def window_shrank():
                # The member polls under its own lock. A shrink still
                # invalidates this wait if a later update restored the window.
                current = self._read_ahead_settings
                return (speculative and not session.readers_consumed
                        and current.window_shrink_revision != settings.window_shrink_revision)

            probe, restart_wait = self._bulk_wait_probe(session)

            def cancel_wait():
                if window_shrank():
                    return "streaming read-ahead window shrank"
                return probe()

            # (range, wrapped, read) for a range claimed and read under the
            # lease: written after the lease is back, still claimed.
            done = []
            read_failure = None

            def fetch():
                nonlocal read_failure
                # A lease is held now. A retry after a lost connection
                # acquires again, and waits its own yield interval.
                restart_wait()
                claim = self._claim_background_chunk(session)
                if claim is None:
                    return
                try:
                    read = self._read_member_range(session, *claim[0])
                except BaseException as exc:
                    read_failure = exc
                    self._release_claim(session, claim[0])
                    raise
                done.append((claim[0], claim[1], read))

            try:
                # Do not own a range while waiting for a bulk lease. A
                # reader can claim the bytes and use the interactive reserve.
                with capacity_wait_cancellation(cancel_wait):
                    session.backend.run_background_range_read(session.canonical_path, fetch)
                # The member channel is returned; the local write to the
                # partial holds only the range's claim.
                for fetch_range, wrapped, read in done:
                    self._store_background_chunk(session, fetch_range, wrapped, read)
            except BulkCapacityCancelled:
                # This session's stop request, its readers having fetched
                # every byte, a smaller speculative window, or a yield to
                # other work. Replan below or publish a complete session.
                pass
            except Exception as exc:
                with session.lock:
                    # A failure that lost the race to a reader completing the
                    # file (a bulk timeout, say, as the last foreground read
                    # lands) fetched nothing the file still needs: it is not
                    # the session's error, and the file is published.
                    # A capacity timeout can also race with a live update
                    # after the pool's last cancellation poll. A failed read
                    # (or local write) still fails the session.
                    obsolete_wait = (isinstance(exc, BulkCapacityTimeout)
                                     and exc is not read_failure and not done and window_shrank())
                    failed = (not session.stop_requested and not session.prefetch_complete
                              and not obsolete_wait)
                    if failed and session.error is None:
                        session.error = exc
                    session.condition.notify_all()
                if failed:
                    self.logger.warning(
                        "streaming background fetch failed path=%s backend=%s: %r",
                        session.canonical_path, session.backend.name, exc,
                    )
                    self._update_streaming_state_xattr(session, "error")
            finally:
                for fetch_range, _, _ in done:
                    self._release_claim(session, fetch_range)

        with session.lock:
            if not self._download_terminal(session):
                # Release this turn even if another chunk is due, so queue
                # priority and the member ceiling apply anew.
                self._schedule_background(session, finished_turn=True)
                return

        # Its lease is released: publication is local I/O and, for a
        # worker, one interactive member stat (see
        # _finalize_streaming_session), and must not hold the member's bulk
        # slot (a stalled fsync would block other files on the member).
        self._download_pool.move_to_local(session)
        yielded = False
        try:
            if inline:
                session.unconfirmed_publication = True
                self._finish_background_session(session)
            else:
                with interactive_wait_cancellation(self._publication_wait_probe(session)):
                    try:
                        self._finish_background_session(session)
                    except _PublicationYielded:
                        yielded = True
        finally:
            stopped_after_yield = False
            with session.lock:
                # Decided under session.lock, where destroy sets
                # stop_requested and asks the pool whether a turn owns the
                # session: a stop that landed after the yield found this
                # turn running, so destroy closes nothing and this turn
                # must clean up.
                if yielded and session.stop_requested:
                    yielded = False
                    stopped_after_yield = True
                    session.worker_done = True
                if yielded:
                    # Queued again as a publication: it waits for an
                    # interactive channel, which the member's bulk ceiling
                    # does not measure. The yield spends the publication
                    # burst, so runnable range work gets the next turn.
                    self._download_pool.offer(session, True, finished_turn=True, local=True,
                                              yielded=True)
                else:
                    self._download_pool.offer(session, False, finished_turn=True)
                    if not stopped_after_yield:
                        session.background_finished.set()
            if stopped_after_yield:
                # The cancelled-session cleanup, as _finish_background_session
                # takes for a stop; after session.lock (it takes the
                # registry lock first). Its detach claim is single-shot.
                try:
                    self._cleanup_cancelled_session(session)
                finally:
                    session.background_finished.set()

    def _publication_wait_probe(self, session: PrefetchSession):
        """The channel-wait probe for a worker's confirming stat.

        Called (lock-free, as _bulk_wait_probe's, under the member pool's
        lock) as probe(token, waited) while the stat waits for an
        interactive channel: a member that negotiated one channel, held by
        a bulk transfer, or a reserve taken by other confirmations. token
        is the pool's acquisition and waited its own measured time in
        channel waits (see interactive_wait_cancellation), so the time the
        stat itself takes, or a retry's, is never counted; the turn's wait
        is the sum over its acquisitions.

        After DOWNLOAD_TURN_YIELD_SECONDS of the turn's wait with other
        work waiting for a worker, the stat gives up and the turn queues
        the publication again behind that work. Other work means another
        member's session or publication: a publication on the same member
        needs the same channel, so it is no reason to yield (two of them
        would trade the worker forever).

        The wait is bounded across yields by the member's
        interactive_wait_budget (its connect deadline): a yielded turn's
        wait is kept on the session, and once the session's total reaches
        the budget the stat gives up for good and finalize discards the
        file as unconfirmed. The pool polls once more at its own deadline,
        reporting at least the whole deadline span, so a spent budget always
        ends that way; and it reports a granted acquisition's last interval,
        so a retry after a failed stat has only what is left. Without a budget,
        each attempt waits out the member's own deadline.
        """
        pool = self._download_pool
        member = session.backend.name
        own_publications = (LOCAL_PUBLICATION, member)
        budget = session.backend.interactive_wait_budget()
        # Acquisition token -> its measured wait, for this turn. Touched
        # only by the turn's own thread (the acquiring one).
        seen = {}

        def probe(token, waited, granted=False):
            if granted:
                # The acquisition got its channel: record its whole wait,
                # decide nothing.
                seen[token] = waited
                return None
            if session.stop_requested:
                return "streaming session"
            seen[token] = waited
            turn_waited = sum(seen.values())
            if budget is not None and session.confirmation_waited + turn_waited >= budget:
                session.confirmation_timed_out = True
                return "streaming publication's channel wait budget"
            if (turn_waited >= DOWNLOAD_TURN_YIELD_SECONDS
                    and pool.contended - {member, own_publications}):
                session.confirmation_waited += turn_waited
                return "streaming publication yielded to other work"
            return None

        return probe

    def _bulk_wait_probe(self, session: PrefetchSession):
        """The cancellation probe for one turn's wait for member bulk capacity.

        Returns (probe, restart). The member pool polls probe while the
        turn waits for a bulk lease (and once before each attempt), under
        the member pool's lock, so it reads only state that needs no lock:
        the session's terminal flags and the download pool's published
        contention (_DownloadPool.contended). Taking the download pool's
        lock (or the session's: offers take the member's lock under it)
        here would invert the order in which the pool asks a member for its
        capacity. A stale read only delays the end of the wait by one poll.

        It ends the wait when the session stops, fails, or has every byte:
        readers on the interactive reserve can fetch the rest while the
        turn waits, and a complete file needs no bulk channel, only
        publication (whose confirming stat is an interactive request).
        Otherwise it ends a wait that has lasted DOWNLOAD_TURN_YIELD_SECONDS
        while other work has no worker: another member's runnable session,
        or a queued publication on any member. Without that, every worker
        can sit behind one member's bulk leases (held by sync, say) while
        files on other members get no turn. The yielded session claimed no
        range and is queued again behind the work it yielded to. Two
        members that are both out of leases trade the worker once per
        interval.

        restart starts the interval again; the turn calls it once it holds
        a lease, so an acquisition retried after a lost connection is not
        charged for the earlier wait.
        """
        pool = self._download_pool
        member = session.backend.name
        waiting_since = None

        def probe():
            nonlocal waiting_since
            if session.stop_requested:
                return "streaming session"
            if session.prefetch_complete or session.error is not None:
                return "streaming session needing no transfer"
            now = time.monotonic()
            if waiting_since is None:
                waiting_since = now
            elif now - waiting_since >= DOWNLOAD_TURN_YIELD_SECONDS and pool.contended - {member}:
                return "streaming turn yielded to other work"
            return None

        def restart():
            nonlocal waiting_since
            waiting_since = None

        return probe, restart

    def _fail_raised_turn(self, session: PrefetchSession):
        """A turn raised out of _run_download_turn: fail the session and finish it.

        The pool still holds the turn (the session is in running), so no
        offer starts another until this returns. Unless the turn's own tail
        ran (background_finished), a session still missing bytes is errored
        and finished like any failed one: without readers its prefix is
        promoted or dropped and it leaves the registry; with readers their
        release cleans it up. An errored session is never offered again. A
        complete one is published here instead.
        """
        with session.lock:
            if session.background_finished.is_set():
                return
            if session.error is None and not session.prefetch_complete:
                session.error = RuntimeError("streaming download turn failed")
            session.condition.notify_all()
        try:
            self._finish_background_session(session)
        finally:
            session.background_finished.set()

    def _finish_background_session(self, session: PrefetchSession):
        try:
            self._finalize_streaming_session(session)
        except _PublicationYielded:
            # Nothing finished: the caller queues the publication again.
            raise
        except Exception as exc:
            self.logger.exception("Streaming download finalize failed for %s", session.canonical_path)
            with session.lock:
                if session.error is None:
                    session.error = exc
                session.condition.notify_all()

        with session.lock:
            session.worker_done = True
            has_error = session.error is not None
            no_readers = session.refcount == 0
            stopped = session.stop_requested
            finalized = session.finalized
            clean_up_failed = has_error and no_readers and self._claim_failed_cleanup(session)

        if clean_up_failed:
            self._cleanup_failed_session(session)
        elif stopped and not finalized and (no_readers or self._destroying):
            self._cleanup_cancelled_session(session)

    def _close_cancelled_download(self, session: PrefetchSession):
        """Complete a cancelled session that has no pool turn in progress."""
        with session.lock:
            session.worker_done = True
        self._close_streaming_session_resources(session)
        session.background_finished.set()

    def _finish_unstaffed_download(self, session: PrefetchSession):
        """Finish a terminal session inline when the pool has no thread.

        Inline, a complete file is discarded, not published: no member stat
        confirms it (see _finalize_streaming_session).

        A caller denied a turn leaves its complete file queued. After each
        turn this caller takes the next eligible queued publication, until
        none can run or a worker has started (the end of the turn retries one).
        """
        with session.lock:
            claimed = self._download_pool.take_unstaffed(session) if self._download_terminal(session) else None
        while claimed is not None:
            self._run_download_turn(claimed, inline=True)
            claimed = self._download_pool.take_unstaffed()

    def _attach(self, session: PrefetchSession) -> Optional[PrefetchSession]:
        """Add a reader to the registered session; None if it was failed and is now replaced.

        Caller holds prefetch_sessions_lock. A failed session lacks bytes it
        will never fetch, so a new open does not join it: it leaves the
        registry here (claimed, its partial unlinked, as a stop does) and
        the caller starts a fresh session. Readers still attached keep
        their descriptors on its inode and its error; the last release, or
        the worker's tail, closes its descriptor (see _stop_and_detach_session).
        Without this, one transient member failure seen by a reader that
        stays open would fail every later open of the file until it closed.
        A failed session that has every byte is still joined: only its
        finalize failed.

        Raises _CleanupPending once the failed cleanup is claimed: the
        claimer is promoting the prefix by the partial's path, so the
        session must not be detached from under it (a successor's partial
        at that path could be installed in its place).
        """
        with session.lock:
            if session.failed_cleanup_claimed:
                raise _CleanupPending(session)
            if session.error is not None and not session.prefetch_complete:
                if self._claim_detach(session):
                    if session.io_fd >= 0 and session.unlinked_charge == 0:
                        # Its readers keep the partial's blocks once it is
                        # unlinked. Charged first: a cache scan after the
                        # unlink no longer sees the file.
                        session.unlinked_charge = session.file_size
                        self.cache_manager.hold_unlinked_bytes(session.file_size)
                    self._unregister_and_unlink(session)
                self._record_streaming_stat("streaming_failed_sessions_replaced")
                self.logger.info(
                    "streaming replacing failed session errno=%d", streaming_errno(session.error),
                )
                return None
            session.refcount += 1
            self._schedule_background(session)
        return session

    def _wait_for_cleanup(self, session: PrefetchSession) -> bool:
        """Wait, holding no registry lock, until a claimed cleanup leaves the registry."""
        deadline = time.monotonic() + STREAMING_CLEANUP_WAIT_SECONDS
        with session.lock:
            while not session.detached:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                session.condition.wait(remaining)
        return True

    def report_open_error(self, reason: str, exc: Exception):
        error = streaming_errno(exc)
        if error in (errno.EMFILE, errno.ENFILE):
            reason = "descriptors"
        elif error == errno.ENOSPC and reason in ("cache_prepare", "cache_register", "cache_open"):
            # The local cache filesystem is full, whichever stage saw it.
            reason = "cache_space"
        self._record_streaming_stat(f"streaming_open_error_{reason}")
        self.logger.warning("streaming open failed reason=%s errno=%d", reason, error)


    def _download_session_counts(self):
        """Counts of files with readers and retained fills. Caller holds the registry lock."""
        active = retained = 0
        for session in self.prefetch_sessions.values():
            with session.lock:
                if session.refcount > 0:
                    active += 1
                elif not self._download_terminal(session):
                    retained += 1
        return active, retained

    @staticmethod
    def _downloaded_bytes(session: PrefetchSession) -> int:
        """Bytes the session holds. Caller holds session.lock."""
        return sum(end - start for start, end in session.available_ranges)

    @staticmethod
    def _retained(session: PrefetchSession) -> bool:
        """A readerless fill still fetching. Caller holds session.lock."""
        return session.refcount == 0 and not StreamingReadManager._download_terminal(session)

    def _reclaim_retained_space_for_cache(self, file_size: int) -> bool:
        """CacheManager.reclaim_space: room for a whole-file fill.

        Called by cache_file_result without the cache lock held, after its
        eviction fell short. It takes the registry and session locks, then
        (cancelling) the cache lock briefly, the order every streaming path
        uses. True means it stopped enough fills, or space was already
        there: the caller asks the cache again.
        """
        return self._reclaim_retained_space(file_size)

    def _reclaim_retained_space(self, file_size: int) -> bool:
        """Make space for a reader or a whole-file fill by stopping retained fills.

        Fills are stopped fewest bytes first. The deficit is measured before the registry
        lock, so space can come free while the candidates are chosen (a
        cancellation, a finalize, an eviction). A selection whose fills fall
        short measures again: True if the space is there now, another
        selection against the new deficit if it shrank, False if it did
        not (see the loop for why this ends). A stop unlinks its partial
        under the registry lock and marks the cache size stale
        there (_unregister_and_unlink), so that measurement counts it. The
        measurement is not taken under the registry lock because a stale
        size means a scan of the whole cache. A deficit that shrank this
        way can still stop more fills than needed.
        """
        missing = self.cache_manager.get_free_space_needed(file_size)
        if missing == 0:
            return True

        # Bounded by progress, not by a count: every pass that goes round
        # again found the deficit strictly smaller than the pass before, and
        # a deficit is a whole number of bytes, at least 1 while short, so
        # there are finitely many passes. In practice far fewer: space comes
        # free from a finite set of sources (the finitely many retained
        # fills and other cache files), and a pass that sees no new space
        # returns False.
        while True:
            cancelled = []
            with self.prefetch_sessions_lock:
                if self._destroying:
                    return False
                candidates = []
                for session in self.prefetch_sessions.values():
                    with session.lock:
                        if self._retained(session):
                            candidates.append((self._downloaded_bytes(session), session))
                candidates = [session for _, session in sorted(candidates, key=lambda entry: entry[0])]
                short = sum(session.file_size for session in candidates) < missing
                if not short:
                    for session in candidates:
                        with session.lock:
                            if self._retained(session):
                                idle, _ = self._stop_background_locked(session)
                                cancelled.append((session, idle))
                                missing -= session.file_size
                                if missing <= 0:
                                    break
            if not short:
                break
            # After the lock: a stale size means a scan of the cache.
            now = self.cache_manager.get_free_space_needed(file_size)
            if now == 0:
                return True
            if now >= missing or not candidates:
                # With no retained fill left to stop, another pass could
                # only rescan the cache while unrelated activity (a dirty
                # file truncated in steps) shrinks the deficit: one
                # remeasurement catches space freed meanwhile, then stop.
                return False
            # Space came free meanwhile but not enough: the fills that
            # could not cover the old deficit may cover this one.
            missing = now
        for session, idle in cancelled:
            self._record_streaming_stat("streaming_retained_space_cancellations")
            self._complete_cancellation(session, idle)
        # A candidate may have finished while we chose what to cancel.
        # Retry the cache admission, which accounts for the new final file.
        return True

    def _create_or_attach_prefetch_session(
        self,
        virtual_path: str,
        canonical_path: str,
    ) -> PrefetchSession | StreamingOpen:
        """Attach to the file's session or start one; see StreamingOpen for the other outcomes.

        A failed session whose cleanup is claimed is waited out (the
        cleanup does local I/O only), then the open starts over: by then the
        cleanup has promoted its prefix or removed it. A promoted prefix is
        reported as PREFIX_CACHED, never CACHED: it is not the file.
        """
        while True:
            try:
                return self._create_or_attach_once(virtual_path, canonical_path)
            except _CleanupPending as pending:
                if not self._wait_for_cleanup(pending.session):
                    exc = OSError(errno.EAGAIN, "streaming cleanup in progress")
                    self.report_open_error("existing_session", exc)
                    raise exc from None
                self._record_streaming_stat("streaming_open_cleanup_waits")
                # Start over: a promoted prefix is then PREFIX_CACHED, never CACHED.

    def _cached_outcome(self, virtual_path: str, canonical_path: str) -> Optional[StreamingOpen]:
        """CACHED for a whole cached file, PREFIX_CACHED for a promoted prefix, None for none."""
        if not self.cache_manager.is_cached(virtual_path):
            return None
        return self._final_path_outcome(canonical_path, self.cache_manager.get_cache_path(virtual_path))

    def _final_path_outcome(self, canonical_path: str, final_cache_path: Path) -> StreamingOpen:
        if self.is_unindexed_prefix(canonical_path, final_cache_path):
            return StreamingOpen.PREFIX_CACHED
        return StreamingOpen.CACHED

    def _create_or_attach_once(
        self,
        virtual_path: str,
        canonical_path: str,
    ) -> PrefetchSession | StreamingOpen:
        """One attempt of _create_or_attach_prefetch_session.

        Same-path concurrency: StorageFS.open, the only caller, holds the
        file's path lock (_path_locked) for the whole open, so two opens of
        one file never race through staging and registration here. The
        staging-name and admission-join handling below are defence for any
        other caller; the rejection of council finding R3-I1 (#190) relies
        on that lock, so a second caller, or a narrower lock, reopens it.
        Other files' opens, workers and releases do run concurrently.
        """
        with self.prefetch_sessions_lock:
            if self._destroying:
                raise OSError(errno.EINTR, "streaming manager is shutting down")
            existing = self.prefetch_sessions.get(canonical_path)
            if existing:
                attached = self._attach(existing)
                if attached is not None:
                    return attached

        try:
            source = self.select_stream_source(canonical_path)
        except Exception as exc:
            # A whole file cached meanwhile serves the open; a promoted
            # prefix does not. The caller reports the error (it may still
            # recompute the file).
            if self._cached_outcome(virtual_path, canonical_path) == StreamingOpen.CACHED:
                return StreamingOpen.CACHED
            raise StreamSourceError(streaming_errno(exc), "streaming source probe failed") from exc
        if source is None:
            if self._cached_outcome(virtual_path, canonical_path) == StreamingOpen.CACHED:
                return StreamingOpen.CACHED
            self._record_streaming_stat("streaming_source_not_found")
            self.logger.debug("streaming source unavailable reason=not_found")
            return StreamingOpen.SOURCE_MISSING

        backend, member_stat, file_size = source.backend, source.member_stat, source.file_size
        if not backend.supports_range_reads():
            return StreamingOpen.RANGE_UNSUPPORTED
        if type(file_size) is not int or file_size < 0:
            exc = OSError(errno.EIO, "streaming source returned an invalid size")
            self.report_open_error("source_size", exc)
            raise exc
        if file_size > _MAX_PARTIAL_SIZE:
            exc = OSError(errno.EFBIG, "streaming source size exceeds the largest local file")
            self.report_open_error("source_size", exc)
            raise exc

        final_cache_path = self.cache_manager.get_cache_path(virtual_path)
        cached = self._cached_outcome(virtual_path, canonical_path)
        if cached is not None:
            return cached
        partial_cache_path = self._partial_cache_path(final_cache_path)
        # Prepared under a name of its own and renamed onto the partial path
        # at registration, inside prefetch_sessions_lock: another open that
        # also missed the registry prepares its own file meanwhile, and only
        # the one that registers takes the shared path. The name is short
        # (a file name near the length limit must not fail here) and keeps
        # the partial suffix so listings hide it and a restart sweeps it. The
        # prefix is not a bare token, so a virtual file named like one has
        # no partial that can match a staging file (O_EXCL covers the rest).
        staging_path = (
            final_cache_path.parent / f".storage-staging-{secrets.token_hex(8)}{self.partial_suffix}"
        )

        io_fd = -1
        try:
            final_cache_path.parent.mkdir(parents=True, exist_ok=True)
            for attempt in range(2):
                with self.cache_manager.admit_streaming_partial(file_size) as admitted:
                    if admitted:
                        io_fd = os.open(str(staging_path), os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
                        self._count_session_descriptor(1)
                        os.ftruncate(io_fd, file_size)
                        # Charged by reservation, not by name, until it is
                        # registered or discarded (released below).
                        reservation = self.cache_manager.reserve_new_file(file_size, os.fstat(io_fd))
                        break
                # No room for a partial of our own. A concurrent open of the
                # same file may have registered one since the lookup above
                # (its partial is what filled the budget): join it. Not
                # reachable through StorageFS.open (see the docstring).
                with self.prefetch_sessions_lock:
                    existing = None if self._destroying else self.prefetch_sessions.get(canonical_path)
                    attached = self._attach(existing) if existing is not None else None
                if attached is not None:
                    return attached
                if attempt or not self._reclaim_retained_space(file_size):
                    # A concurrent cache winner needs no additional space.
                    if os.path.lexists(final_cache_path):
                        return self._final_path_outcome(canonical_path, final_cache_path)
                    raise OSError(errno.ENOSPC, "streaming cache budget exhausted")
        except BaseException as exc:
            # Until the session owns it, the staging file is ours to remove,
            # whatever was raised (OverflowError from ftruncate, say).
            if io_fd >= 0:
                self._discard_staging_file(io_fd, staging_path)
            if isinstance(exc, OSError):
                self.report_open_error("cache_space" if exc.errno == errno.ENOSPC else "cache_prepare", exc)
            raise

        try:
            session = PrefetchSession(
                canonical_path=canonical_path,
                virtual_path=virtual_path,
                backend=backend,
                file_size=file_size,
                final_cache_path=final_cache_path,
                partial_cache_path=staging_path,
                chunk_size=self.chunk_size,
                io_fd=io_fd,
                refcount=1,
                member_stat=member_stat,
            )
        except BaseException as exc:
            try:
                self._discard_staging_file(io_fd, staging_path)
            finally:
                self.cache_manager.release_new_file(reservation)
            if isinstance(exc, MemoryError):
                self.report_open_error("cache_prepare", exc)
                raise OSError(errno.ENOMEM, "streaming session allocation failed") from exc
            raise

        # Until it is registered, the staging session (its descriptor and
        # file) is this open's: every way out below that does not register
        # it discards it, whatever was raised.
        registered = False
        try:
            with self.prefetch_sessions_lock:
                if self._destroying:
                    raise OSError(errno.EINTR, "streaming manager is shutting down")
                existing = self.prefetch_sessions.get(canonical_path)
                if existing:
                    attached = self._attach(existing)
                    if attached is not None:
                        return attached
                    # A failed session left the registry: register this one.
                if os.path.lexists(final_cache_path):
                    # A concurrent fill or local writer already owns the final path.
                    return self._final_path_outcome(canonical_path, final_cache_path)
                # No registered session owns the name. An orphan left by an
                # earlier unlink failure can be replaced safely here.
                try:
                    os.replace(staging_path, partial_cache_path)
                except OSError as exc:
                    self.report_open_error("cache_register", exc)
                    raise
                session.partial_cache_path = partial_cache_path
                self.prefetch_sessions[canonical_path] = session
                registered = True
        finally:
            # Keep the reservation through discard or rename, then let
            # scans count the named partial. The registry lock is released.
            try:
                if not registered:
                    self._discard_unregistered_prefetch_session(session)
            finally:
                self.cache_manager.release_new_file(reservation)

        # Registered: the caller owns the ref, and bookkeeping does not fail the open.
        try:
            self.cache_manager.mark_cache_size_dirty()
            self._record_streaming_stat("streaming_sessions_started", 1)
            self.logger.info(
                "streaming session started for %s via backend %s (size=%d, chunk=%d)",
                canonical_path,
                backend.name,
                file_size,
                session.chunk_size,
            )
            self._update_streaming_state_xattr(session, "awaiting-read")
        except Exception:
            self.logger.exception("streaming session start bookkeeping failed")
        return session

    def _should_stop_on_last_close(self, session: PrefetchSession) -> bool:
        """Whether the last reader's close stops an unfinished session.

        Caller holds session.lock. The session keeps prefetching only if the
        readers consumed it (see StreamingKeepAfterClose). A session whose bytes have all arrived is
        never stopped, even if the worker has not renamed it yet: the stop
        and finalize decisions are both made under session.lock, so either
        this sees prefetch_complete and the session finalizes, or the stop
        lands first and finalize sees detached.
        """
        return (
            session.refcount == 0
            and not session.finalized
            and not session.prefetch_complete
            and session.error is None
            and (not session.readers_consumed or self._retained_descriptors_low(session))
        )

    def _retained_descriptors_low(self, session: PrefetchSession) -> bool:
        """Whether retaining this fill would leave too few descriptors for the mount.

        Caller holds prefetch_sessions_lock. Every session holds one
        descriptor on its partial whether or not it has readers, and so does
        a replaced session while its readers keep it, out of the registry;
        session_descriptor_count counts them all, staging files included.
        Retained fills are refused once those reach
        1 / STREAMING_DESCRIPTOR_SHARE of the soft RLIMIT_NOFILE: the rest
        stays for readers' descriptors, the database, member connections
        and whole-file copies. The fill is discarded as an unqualified one
        is; nothing else changes.
        """
        try:
            soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        except (OSError, ValueError):
            return False
        if soft == resource.RLIM_INFINITY or soft <= 0:
            return False
        held = self.session_descriptor_count()
        if held * STREAMING_DESCRIPTOR_SHARE < soft:
            return False
        self._record_streaming_stat("streaming_retained_descriptor_cancellations")
        self.logger.warning(
            "streaming not retaining an unfinished fill: sessions hold %d descriptors (soft limit %d)",
            held, soft,
        )
        return True

    def _stop_background_locked(self, session: PrefetchSession) -> tuple[bool, OSError | None]:
        """Unregister a stopped session. Return whether its worker is idle and any unlink error.

        Caller holds the registry and session locks.
        """
        session.stop_requested = True
        session.condition.notify_all()
        cleanup_error = None
        if self._claim_detach(session):
            cleanup_error = self._unregister_and_unlink(session)
        return self._download_pool.cancel(session), cleanup_error

    def _complete_cancellation(self, session: PrefetchSession, idle: bool):
        self._log_streaming_state_change(session, self._snapshot_streaming_state(session, "cancelled"))
        self.cache_manager.mark_cache_size_dirty()
        if idle:
            self._cleanup_cancelled_session(session)
            self._close_cancelled_download(session)

    def _stop_and_detach_session(self, session: PrefetchSession) -> str:
        """Drop a reader's ref and decide what its release does.

        Returns "stopped" or "stopped-in-flight" for a session now detached;
        "cleanup-failed" if it was the last ref of
        a failed session whose worker is done (see worker_done); "close" if
        it was the last ref of a finalized session; otherwise "".

        Runs under prefetch_sessions_lock so the decision, the removal from the
        registry and the unlink of the partial file are one step against
        _create_or_attach_prefetch_session: an open either attached before
        this (refcount is then above zero and nothing stops) or finds no
        session and creates a fresh one, never the stopped one. The unlink is
        inside the lock because a fresh session prepares its partial file at
        the same path once the registry no longer holds this one.
        """
        with self.prefetch_sessions_lock:
            with session.lock:
                if session.refcount > 0:
                    session.refcount -= 1
                if session.refcount > 0:
                    return ""
                if session.finalized:
                    return "close"
                # Decided with the decrement, not after it: see worker_done.
                # Before the detached check: a failed session that a new
                # open replaced (_attach) is detached with readers still on
                # it, and its last release closes its descriptor here
                # (cleanup skips the path of a detached session).
                if (session.error is not None and session.worker_done
                        and self._claim_failed_cleanup(session)):
                    return "cleanup-failed"
                if session.detached:
                    return ""

                if self._should_stop_on_last_close(session):
                    idle, _ = self._stop_background_locked(session)
                    return "stopped" if idle else "stopped-in-flight"
                self._schedule_background(session)
                if not self._download_terminal(session) and self._download_pool.unstaffed(session):
                    # No worker thread could start, and that offer retried
                    # once more. Nothing would offer a readerless fill again,
                    # so it would keep its partial and descriptor forever;
                    # it is dropped like any fill that is not retained. (A
                    # terminal session is published by the caller instead,
                    # see _finish_unstaffed_download.)
                    self.logger.warning(
                        "streaming fill not retained path=%s backend=%s: no download worker could start",
                        session.canonical_path, session.backend.name,
                    )
                    self._record_streaming_stat("streaming_unstaffed_cancellations")
                    idle, _ = self._stop_background_locked(session)
                    return "stopped" if idle else "stopped-in-flight"
                return ""

    def _release_prefetch_session(self, session: PrefetchSession):
        action = self._stop_and_detach_session(session)

        if action in ("stopped", "stopped-in-flight"):
            # No join: waiting here on a worker mid-chunk would hold this
            # release (and, with the FUSE loop single-threaded, every other
            # operation on the mount) for the length of a remote fetch. The
            # worker writes only to its own descriptor, now on an unlinked
            # inode, and closes it on exit (its cancelled cleanup).
            self._complete_cancellation(session, idle=action == "stopped")
        elif action == "cleanup-failed":
            # No join here either: a failed session whose worker is not done
            # yet is cleaned up by the worker's tail.
            self._cleanup_failed_session(session)
        elif action == "close":
            self._close_streaming_session_resources(session)
        else:
            self._finish_unstaffed_download(session)

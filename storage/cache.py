"""
Local cache manager with LRU eviction

Manages the local cache of files from remote backing filesystems.
Files are cached on first access and evicted using LRU when space is needed.
"""

import bisect
import dataclasses
import errno
import logging
import os
import stat as stat_module
import secrets
import sqlite3
import time
import threading
from pathlib import Path
from contextlib import ExitStack, contextmanager, nullcontext
from enum import Enum
from typing import Callable, ContextManager, NamedTuple, Optional, List, Set, Tuple

from .backends.base import Backend, bounded_copy, bulk_request
from .backends.ssh_pool import BulkCapacityCancelled, BulkCapacityTimeout
from .cache_metadata import (
    PARTIAL_SUFFIX, PREFIX_XATTR, StatBudget, _member_mtime_ns, FillAction, MemberVersion, confirm_member_stat,
    cache_identity, copy_member_attributes, fill_action, has_version_token, regular_file_stat,
    read_cache_metadata, write_cache_metadata,
)
from .member_repairs import VIEW_WRITE, MemberRepairs, is_at_or_under
from .pathing import resolve_path

from .models import FileMetadata, SyncStatus
from .state import StateManager

logger = logging.getLogger(__name__)

RETIRED_REFRESH_PREFIX = ".storage-retired-"


def _remove_prefix_marker(path: Path):
    """Remove the streaming-prefix marker from a whole-file copy.

    Reading a user xattr needs read permission on the file and changing one
    needs write permission, owner or not, and the copy keeps the member
    file's mode. So the marker is looked for as the file is; only if that
    is refused does the copy get owner read and write for the check and the
    removal, its mode restored after. Most copies have no marker, which
    costs one getxattr. No xattrs on this filesystem: nothing to do. Any
    other failure raises: a copy that keeps the marker would be served
    unindexed for good.
    """
    absent = (errno.ENODATA, errno.ENOTSUP, errno.EOPNOTSUPP)
    try:
        os.getxattr(path, PREFIX_XATTR)
        refused = False
    except OSError as exc:
        if exc.errno in absent:
            return
        if exc.errno not in (errno.EACCES, errno.EPERM):
            raise
        refused = True
    mode = stat_module.S_IMODE(os.stat(path).st_mode)
    usable = mode | stat_module.S_IRUSR | stat_module.S_IWUSR
    if usable != mode:
        os.chmod(path, usable)
    try:
        if refused:
            try:
                os.getxattr(path, PREFIX_XATTR)
            except OSError as exc:
                if exc.errno in absent:
                    return
                raise
        os.removexattr(path, PREFIX_XATTR)
    finally:
        if usable != mode:
            os.chmod(path, mode)


class _PartialCharge:
    """The data blocks one streaming descriptor has written, as sorted,
    disjoint, block-aligned [start, end) ranges, and their total.

    The ranges are what this cache wrote (plus the extents the inode had
    when its first grant measured them), so each later grant knows which
    of its blocks are new without asking the filesystem. Bounded by the
    number of disjoint spans the session fetched. identity is the inode's
    (st_dev, st_ino): while the descriptor is open, eviction leaves any
    name for that inode alone (see CacheManager._held_identities).

    bytes is the inode's only charge while the descriptor is open. A
    direct change to the inode (a write, truncate or O_TRUNC through any
    name or descriptor for it) replaces bytes with the inode's measured
    data, read through this descriptor, and sets direct: the ranges then
    no longer describe the inode, so no grant is made from them
    (unreachable today: a session writes nothing more once its inode is
    named). unmeasured marks a charge that could not even be bounded
    after such a change; allocations are withheld while one stands.
    """

    __slots__ = ("ranges", "bytes", "identity", "direct", "unmeasured")

    def __init__(self, ranges, identity):
        self.identity = identity
        self.direct = False
        self.unmeasured = False
        self.ranges = list(ranges)
        self.bytes = sum(end - start for start, end in self.ranges)

    def overlap(self, start: int, end: int) -> int:
        ranges = self.ranges
        i = bisect.bisect_left(ranges, (start, -1))
        if i and ranges[i - 1][1] > start:
            i -= 1
        covered = 0
        while i < len(ranges) and ranges[i][0] < end:
            covered += min(end, ranges[i][1]) - max(start, ranges[i][0])
            i += 1
        return covered

    def add(self, start: int, end: int) -> int:
        """Record [start, end) as written; return the bytes it added."""
        if start >= end:
            return 0
        added = end - start - self.overlap(start, end)
        ranges = self.ranges
        i = bisect.bisect_left(ranges, (start, -1))
        if i and ranges[i - 1][1] >= start:
            i -= 1
        j = bisect.bisect_right(ranges, (end, float("inf")))
        if i < j:
            start = min(start, ranges[i][0])
            end = max(end, ranges[j - 1][1])
        ranges[i:j] = [(start, end)]
        self.bytes += added
        return added

    def trim(self, end: int) -> int:
        """Drop everything at or past end; return the bytes dropped."""
        kept = [(s, min(e, end)) for s, e in self.ranges if s < end]
        dropped = self.bytes - sum(e - s for s, e in kept)
        self.ranges = kept
        self.bytes -= dropped
        return dropped


class _InFlight:
    """A direct change between its two measurements (cache_size_change).

    before is its charge measurement (None: unknown, settles to a rescan),
    whole_before its whole-inode extents when the allocation cap may bind,
    epoch the scan epoch it measured in, and held whether a streaming
    descriptor held its inode then. allowance bounds the charge it can add
    before it settles; withhold means no bound is known, so admits wait.
    identity is the inode it measured; scan_base what the latest rescan
    counted for that inode, when it could (see _scan_total_cache_size).
    """

    __slots__ = ("before", "whole_before", "epoch", "held", "allowance", "withhold",
                 "identity", "scan_base")

    def __init__(self, before, whole_before, epoch, held, allowance, withhold, identity=None):
        self.identity = identity
        self.scan_base = None
        self.before = before
        self.whole_before = whole_before
        self.epoch = epoch
        self.held = held
        self.allowance = allowance
        self.withhold = withhold


class _EvictionVictim(NamedTuple):
    path: str
    access: Optional[float]
    identity: Tuple[int, int]
    allocated_bytes: int


def _denies_read(st) -> bool:
    """Whether a stat reports a mode without owner read (a root daemon aside)."""
    mode = getattr(st, "st_mode", None)
    return os.geteuid() != 0 and type(mode) is int and not mode & stat_module.S_IRUSR


def _token_contradicts(fd_st, path_st) -> bool:
    """Whether two versioned stats disagree on size, time or known identity."""
    if not (has_version_token(fd_st) and has_version_token(path_st)):
        return False
    for field in ("st_dev", "st_ino"):
        fd_value, path_value = getattr(fd_st, field, None), getattr(path_st, field, None)
        if fd_value is not None and path_value is not None and fd_value != path_value:
            return True
    fd_ctime_ns = getattr(fd_st, "st_ctime_ns", None)
    path_ctime_ns = getattr(path_st, "st_ctime_ns", None)
    return (fd_st.st_size != path_st.st_size
            or _member_mtime_ns(fd_st) != _member_mtime_ns(path_st)
            or (type(fd_ctime_ns) is int and type(path_ctime_ns) is int
                and fd_ctime_ns != path_ctime_ns))


def _without_owner_read(st):
    """A copy of the verified member stat (or None) whose mode lacks owner
    read: only the denial is applied, the stat's own grants otherwise, and
    mode_unconfirmed is kept. Without a verified mode it is a mode that
    grants nothing (unconfirmed, so no write either): an earlier stat's
    grants are never imported."""
    from types import SimpleNamespace
    fields = {key: getattr(st, key, None) for key in (
        "st_uid", "st_gid", "st_nlink", "st_ctime", "st_size", "st_mtime", "st_mtime_ns",
        "st_atime", "st_atime_ns")}
    mode = getattr(st, "st_mode", None)
    fields["mode_unconfirmed"] = bool(getattr(st, "mode_unconfirmed", False))
    if type(mode) is not int:
        mode, fields["mode_unconfirmed"] = stat_module.S_IFREG, True
    fields["st_mode"] = mode & ~stat_module.S_IRUSR
    return SimpleNamespace(**fields)


class CacheFetch(Enum):
    FAILED = 0
    INSTALLED = 1
    ALREADY_CACHED = 2


@dataclasses.dataclass(frozen=True)
class StagedCacheCopy:
    """A verified whole copy whose reservation is owned by its stage context."""

    path: Path
    cache_path: Path
    source: str
    replace_identity: Optional[tuple]
    stat: os.stat_result
    member_stat: Optional[os.stat_result]
    version: MemberVersion
    evict: bool


_STAT_NOT_PROBED = object()


class CacheManager:
    """
    Manages local cache with LRU eviction

    The cache stores complete files downloaded from remote backends.
    Access (read or write) updates the LRU timestamp.
    """

    def __init__(self, cache_root: Path, state_manager: StateManager,
                 max_size_bytes: int, bulk_cold_copies: bool = False):
        """
        Initialize cache manager

        Args:
            cache_root: Root directory for cache storage
            state_manager: State manager instance
            max_size_bytes: Maximum cache size in bytes
            bulk_cold_copies: Reclassify whole-file copies on a threaded mount
        """
        self.cache_root = cache_root
        # The renames members missed, read from the cache's own carriers
        # before anything can sync, sweep or evict: every component that
        # fences a member or pins a file asks this (storage/member_repairs.py).
        # An unreadable carrier raises CorruptRepairRecord: no open.
        self.member_repairs = MemberRepairs(Path(cache_root), sweep_new=True)
        # Set by StorageFS: a context manager that holds the descriptor
        # table lock and yields whether the path has an open descriptor.
        # Eviction stats and unlinks inside it, so no descriptor can be
        # opened on the file in between, and none open can be missed: bytes
        # written through one after the stat would die with the inode.
        # None (no StorageFS attached: tests, CLI tools) means no descriptors.
        self.descriptor_guard: Optional[Callable[[str], ContextManager[bool]]] = None
        self.eviction_descriptors: Optional[Callable[[], ContextManager[Set[str]]]] = None
        # Set by StorageFS: NamespaceService.forget_listed_attrs, which
        # StorageFS._invalidate_file_cache also calls. Called before a cached
        # file is evicted and when one is recorded dirty, so getattr never
        # answers for a vanished copy from a directory listing that may
        # predate its last write. It takes only a leaf lock and is safe
        # under every lock here. None (no StorageFS) means no listings.
        self.forget_listed_attrs: Optional[Callable[..., None]] = None
        # After eviction or replacement unlinks a name, release any access witness
        # whose inode no longer has a name. Standalone caches hold none.
        self.unlinked_inode: Optional[Callable[[os.stat_result], None]] = None
        # Keeps old checksum tasks and records from crossing an in-place
        # replacement or its recovery. The standalone cache has no such tasks.
        self.replace_checksum_guard: Optional[Callable[[str], ContextManager[Callable[[], None]]]] = None
        # Set by StorageFS: a context manager that try-acquires the outer
        # locks of a canonical path (storage/locks.py) and yields whether it
        # got them. Eviction runs under self._lock, inside those locks'
        # order, so it never waits for one: a path another thread's open,
        # rename or upload holds is skipped (the locks are reentrant, so a
        # path the evicting thread holds itself is not). None (no
        # StorageFS) means no contention.
        self.path_guard: Optional[Callable[[str], ContextManager[bool]]] = None
        self.state_manager = state_manager
        self.bulk_cold_copies = bulk_cold_copies
        self.max_size_bytes = max_size_bytes
        self._lock = threading.RLock()
        # Per thread: why the last fill this thread ran was not installed,
        # when it was not a plain failure (take_fill_errno).
        self._fill_errno = threading.local()
        self.cache_root.mkdir(parents=True, exist_ok=True)
        filesystem = os.statvfs(self.cache_root)
        self.block_size = filesystem.f_frsize or filesystem.f_bsize
        # Keep whole-copy reservations separate from the normal tree scan.
        # Streaming data is charged immediately, including an unlinked
        # partial until its last session descriptor closes.
        self._whole_file_temps: dict[Path, int] = {}
        self._streaming_fds: dict[int, _PartialCharge] = {}
        self._cached_streaming_descriptors: dict[int, _PartialCharge] = {}
        self._ungranted_streaming_fds: dict[int, Tuple[int, int]] = {}
        self._scanned_untracked_partials: dict[Tuple[int, int], int] = {}
        # Serialize opening an ordinary handle with settling its session's
        # charge. Allocation itself does not wait for this lock.
        self.descriptor_accounting_lock = threading.Lock()
        # Retired copies with FUSE readers stay named for the normal tree
        # scan. Standalone caches have no such readers.
        self._retired_refresh_links: dict[tuple, Path] = {}
        self.refresh_descriptor_guard: Optional[Callable[[tuple], ContextManager[bool]]] = None
        # Direct changes between their measurements: token -> _InFlight.
        # Their allowances hold back admits until they settle
        # (_admit_pending). Before the first scan, which reads it.
        self._in_flight: dict = {}
        self._current_size_bytes = self._scan_total_cache_size()
        # Notified whenever a direct change settles; set when an admit was
        # refused only for pending allowances.
        self._settled = threading.Condition(self._lock)
        self._refused_for_allowance = False
        self._size_dirty = False
        # The last eviction dry run that found too few victims: (epoch,
        # index change count, monotonic time, bytes it could free). Until
        # one of those moves, or SHORTFALL_TTL passes, a request for more
        # than that fails without walking the index again (see
        # _known_shortfall). Only a request it would fail anyway is refused.
        self._shortfall: Optional[Tuple[int, int, float, int]] = None
        # Direct changes in flight, by inode identity (or by path for a
        # target that does not exist yet): [lock, users]. See
        # cache_size_change. The mutex guards only the table.
        self._inode_locks: dict = {}
        self._inode_locks_mutex = threading.Lock()
        # New blocks granted to streaming writes not yet settled.
        self._stream_reserved = 0
        # Moves at every tree rescan: a change that measured before a
        # rescan settles to another rescan instead of adding its delta.
        self._scan_epoch = 0
        self._evictable_epoch = 0
        self._grant_warning_logged = False

    # How long a dry run's "too few victims" stands without any change the
    # cache or the index can see (a path lock released, a member repair
    # resolved). A stale answer only keeps a stream transient for this long.
    SHORTFALL_TTL_SECONDS = 1.0

    # How long a whole copy refused only because direct writes in flight
    # hold back their allowances waits for them to settle before it
    # reports ENOSPC (_admit_whole_copy). A stream does not wait: it
    # serves transient bytes instead.
    ALLOWANCE_WAIT_SECONDS = 1.0

    def _round_up(self, size: int) -> int:
        return (size + self.block_size - 1) // self.block_size * self.block_size

    def _extent_ranges(self, fd: int, start: int, end: int) -> List[Tuple[int, int]]:
        """Allocated data extents within a block-aligned interval, as
        sorted, disjoint, block-aligned ranges (SEEK_DATA/SEEK_HOLE)."""
        ranges = []
        while start < end:
            try:
                data = os.lseek(fd, start, os.SEEK_DATA)
            except OSError as exc:
                if exc.errno == errno.ENXIO:  # no data before EOF
                    break
                raise
            start = data // self.block_size * self.block_size
            if start >= end:
                break
            hole = os.lseek(fd, data, os.SEEK_HOLE)
            next_block = min(end, self._round_up(hole))
            if ranges and ranges[-1][1] == start:
                ranges[-1] = (ranges[-1][0], next_block)
            else:
                ranges.append((start, next_block))
            start = next_block
        return ranges

    def _data_bytes(self, fd: int, start: int, end: int) -> int:
        """Count allocated data blocks intersecting a block-aligned interval."""
        return sum(stop - begin for begin, stop in self._extent_ranges(fd, start, end))

    def _path_data_bytes(self, path: Path, st: os.stat_result) -> int:
        return self._path_measure(path, st)[0]

    def _path_measure(self, path: Path, st: os.stat_result) -> Tuple[int, bool]:
        """(_path_data_bytes, whether it is the exact measure: False for the
        allocation fallback or a name that no longer holds the inode)."""
        if st.st_size == 0 or st.st_blocks == 0:
            return 0, True
        rounded = self._round_up(st.st_size)
        # No shortcut on st_blocks alone: it counts metadata (an external
        # xattr block) as well as data, and a sparse inode charged by its
        # data extents while streaming must be counted the same once it is
        # a named file.
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                opened = os.fstat(fd)
                if (opened.st_dev, opened.st_ino) != (st.st_dev, st.st_ino):
                    return 0, False
                return min(self._data_bytes(fd, 0, rounded), opened.st_blocks * 512), True
            finally:
                os.close(fd)
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                return 0, False
            # Use allocated sectors when the file cannot be opened for an
            # extent query or the filesystem does not support extent seeks.
            return min(rounded, st.st_blocks * 512), False

    def _held_identities(self):
        """Inodes held by a streaming session or an ordinary successor.

        Such an inode is charged through its descriptor until
        close_streaming_fd, even once it has a name in the tree (an
        installed fill, a promoted prefix): unlinking that name frees no
        blocks while the descriptor is open, so eviction skips it, and a
        direct change to it is charged to the descriptor (cache_size_change).
        Caller holds the lock.
        """
        return {charge.identity for charge in self._streaming_fds.values()}

    def _recharge_held(self, identity):
        """Charge a held inode, after a direct change, what it now holds.

        Absolute, not a delta: the descriptor's charge is the blocks the
        download wrote, a different measure from a named file's, so adding
        a change measured on the name could leave phantom bytes. The inode
        is measured through the session's own descriptor, whatever name or
        descriptor the change went through (a hard-link alias included),
        and the total moves by the new charge minus the old. When the
        extents cannot be read the charge rises to a bound (rounded size or
        allocation, whichever is larger); when the descriptor cannot even
        be stat'd it stays and is marked unmeasured, which withholds every
        allocation until a measurement succeeds (_withheld).
        Caller holds the lock.
        """
        for fd, charge in self._streaming_fds.items():
            if charge.identity != identity:
                continue
            charge.direct = True
            try:
                st = os.fstat(fd)
            except OSError as exc:
                if not charge.unmeasured:
                    # Once per transition, not per withheld grant.
                    logger.warning(
                        "Cache allocations are withheld: a streaming download's "
                        "file changed and its descriptor cannot be measured (%s). "
                        "Downloads are served uncached until it can.", exc.strerror)
                charge.unmeasured = True
                continue
            if charge.unmeasured:
                logger.info("Cache allocations resumed: the download's descriptor can be measured again.")
            charge.unmeasured = False
            try:
                new = self._fd_data_bytes(fd, st)
            except OSError:
                new = max(charge.bytes, self._round_up(st.st_size), st.st_blocks * 512)
            self._current_size_bytes = max(0, self._current_size_bytes + new - charge.bytes)
            charge.bytes = new

    def _withheld(self) -> bool:
        """Whether a held inode's charge is still unknown after a direct
        change; retried at every allocation. Caller holds the lock."""
        stale = [charge.identity for charge in self._streaming_fds.values() if charge.unmeasured]
        for identity in stale:
            self._recharge_held(identity)
        return any(charge.unmeasured for charge in self._streaming_fds.values())

    def _scan_total_cache_size(self) -> int:
        """Reconcile data blocks, counting named and held inodes only once.

        A held inode is counted at its descriptor's charge and recognized
        by the identity recorded at its first grant, which cannot change
        while the descriptor is open: the scan makes no call on a session
        descriptor, so one that fails (see _recharge_held) cannot fail an
        unrelated allocation.

        An inode a keyed direct change has in flight (measured at entry,
        one name, not held) is measured once like any other, and that one
        measurement is both what the scan counts and the change's baseline
        (scan_base): its settlement charges what it holds then minus that,
        so the write is counted once whenever its bytes landed, and a scan
        that overlaps writes does not make each of them rescan again."""
        total = sum(charge.bytes for charge in self._streaming_fds.values())
        seen = self._held_identities()
        # Ungranted descriptors can hold a positive fallback measurement.
        # If a name disappears during a scan, keep that last measurement
        # until the descriptor closes or takes a tracked grant.
        ungranted = {
            identity: self._scanned_untracked_partials.get(identity, 0)
            for identity in self._ungranted_streaming_fds.values()
        }
        keyed = {}
        for record in self._in_flight.values():
            record.scan_base = None
            if record.before is not None and not record.held and record.identity is not None:
                keyed[record.identity] = record
        for root, dirs, files in os.walk(self.cache_root):
            for name in files:
                path = Path(root) / name
                if path in self._whole_file_temps:
                    continue
                st = regular_file_stat(path)
                if st is None:
                    continue
                identity = (st.st_dev, st.st_ino)
                if identity in seen:
                    continue
                if st.st_nlink > 1:
                    seen.add(identity)
                record = keyed.get(identity)
                if record is None and identity not in ungranted:
                    total += self._path_data_bytes(path, st)
                    continue
                measured, exact = self._path_measure(path, st)
                if record is not None and exact and st.st_nlink == 1:
                    record.scan_base = measured
                if identity in ungranted:
                    if exact or measured:
                        ungranted[identity] = measured
                else:
                    total += measured
        self._scanned_untracked_partials = {identity: charge for identity, charge in ungranted.items() if charge}
        return total + sum(self._scanned_untracked_partials.values())

    def _ensure_size_current_locked(self):
        """Refresh tracked size if it has been marked dirty by direct writes.

        The flag is cleared before the scan, not after: mark_cache_size_dirty
        sets it without the lock, so a mark landing during the scan (whose
        change the scan may have missed) stays set for the next caller.
        """
        if self._size_dirty:
            self._size_dirty = False
            try:
                self._current_size_bytes = self._scan_total_cache_size()
            except BaseException:
                self._size_dirty = True
                raise
            self._scan_epoch += 1

    def recover_views(self, member_names: List[str]):
        """At mount start, before any worker, eviction or FUSE request: drop
        surviving aliases of kept view bytes, then keep the cached conflict
        views of fenced members (see the two methods). member_names are the
        configured members in their order, which decides what a cache name
        means, as in resolve_path."""
        self._break_kept_aliases(member_names)
        self._keep_fenced_views(member_names)
        # Names it unlinked no longer count in the cache.
        self.mark_cache_size_dirty()

    def _inside_cache(self, path: Path) -> bool:
        """Whether path's directory is inside the cache with no symlinked
        component: a name the sweep may read, link or unlink."""
        try:
            relative = path.parent.relative_to(self.cache_root)
        except ValueError:
            return False
        root = Path(os.path.realpath(self.cache_root))
        return Path(os.path.realpath(path.parent)) == root / relative

    def _view_identity(self, cache_file: Path, member_names: List[str]):
        """(member, canonical path) a cache file is a conflict view of, as
        resolve_path reads its name with the configured members, or None
        (an ordinary file, or a member no longer configured)."""
        requested = "/" + str(cache_file.relative_to(self.cache_root))
        resolved = resolve_path(requested, member_names, self.get_cache_path)
        if resolved.backend_name is None:
            return None
        return resolved.backend_name, resolved.canonical_path

    def _break_kept_aliases(self, member_names: List[str]):
        """Unlink every conflict-view cache name that is still a second name
        for bytes a view-write repair keeps: release unlinks it after the
        record is durable, but a crash or a failed unlink can leave it, and
        a cache name may later be written in place. Only a name whose inode
        is the live payload's, inside the cache, and read as that member's
        view of that path, is removed; anything else stays."""
        for record in self.member_repairs.list():
            if record.kind != VIEW_WRITE:
                continue
            for member in record.members:
                alias = self.get_cache_path(f"{record.new_path}.{member}")
                if (not self._inside_cache(alias)
                        or self._view_identity(alias, member_names) != (member, record.new_path)):
                    continue
                try:
                    if self.member_repairs.break_alias(alias):
                        logger.warning("Removed a cache alias of the bytes kept by repair %s",
                                       record.id)
                except OSError as exc:
                    logger.error("Could not remove the cache alias %s of repair %s: %s",
                                 alias, record.id, exc)

    def _keep_fenced_views(self, member_names: List[str]):
        """Keep, as view-write repairs, the cached conflict views of members
        that a repair fences at those names.

        A write through a view goes to its member at release, after a
        successful flush. If a repair appeared in between and the process
        died before the release, nothing recorded it. Any such view is kept
        here, before anything can evict or refetch it: conservatively, since
        an unwritten view is indistinguishable (CTO RRS-CTO-FLUSH-RELEASE).
        A candidate is kept only with positive identity: resolve_path, with
        the configured members in order, must read its name as that
        member's view of a path at or under the repair's names. A file it
        reads otherwise (an ordinary file, another member's view, a member
        no longer configured) is left in place, untouched, with a warning
        if its name ends like the fenced member's view. Nothing outside the
        cache, or under a symlinked component, is walked, linked or
        unlinked.
        """
        repairs = self.member_repairs
        for record in repairs.list():
            for member in record.members:
                suffix = f".{member}"
                for root in {record.old_path, record.new_path}:
                    candidates = [self.get_cache_path(root + suffix)]
                    tree = self.get_cache_path(root)
                    if (tree.is_dir() and not tree.is_symlink()
                            and self._inside_cache(tree / "x")):
                        for dirpath, _dirs, files in os.walk(tree):
                            candidates.extend(Path(dirpath) / name for name in files
                                              if name.endswith(suffix))
                    for view in candidates:
                        self._keep_one_view(record, member, view, member_names)

    def _keep_one_view(self, record, member: str, view: Path, member_names: List[str]):
        repairs = self.member_repairs
        try:
            st = os.lstat(view)
        except FileNotFoundError:
            return
        if not stat_module.S_ISREG(st.st_mode) or not self._inside_cache(view):
            return
        identity = self._view_identity(view, member_names)
        if (identity is None or identity[0] != member
                or not any(is_at_or_under(identity[1], name)
                           for name in (record.old_path, record.new_path))):
            logger.warning("Left %s in place: it is not %s's conflict view under repair %s",
                           view, member, record.id)
            return
        if repairs.kept_inode(view):
            return
        missing = repairs.matches_missing_payload(view)
        if missing is not None:
            logger.warning("Left %s in place: repair %s's bytes are missing and this file "
                           "cannot be proven to be them", view, missing)
            return
        try:
            repairs.preserve_view_write(
                identity[1], member, view, f"{st.st_dev}:{st.st_ino}",
                "conflict view of a fenced member found when the cache "
                "opened; it may hold a write never sent")
        except OSError as exc:
            logger.error("Could not keep the conflict view %s of fenced member %s: %s",
                         view, member, exc)

    def get_cache_path(self, virtual_path: str) -> Path:
        """Get the local cache path for a virtual file"""
        # Remove leading slash and resolve within cache
        relative_path = virtual_path.lstrip('/')
        return self.cache_root / relative_path

    def is_cached(self, virtual_path: str) -> bool:
        """Check if a file is in the cache"""
        return regular_file_stat(self.get_cache_path(virtual_path)) is not None

    def get_cached_size(self, virtual_path: str) -> int:
        """Get size of cached file"""
        st = regular_file_stat(self.get_cache_path(virtual_path))
        return st.st_size if st is not None else 0

    def get_total_cache_size(self) -> int:
        """Return materialized data bytes, including in-flight whole copies."""
        with self._lock:
            self._ensure_size_current_locked()
            return self._current_size_bytes + sum(
                self._temp_data_bytes(path) for path in self._whole_file_temps
            )

    def _temp_data_bytes(self, path: Path) -> int:
        st = regular_file_stat(path)
        return self._path_data_bytes(path, st) if st is not None else 0

    def mark_cache_size_dirty(self):
        """Mark cache size accounting as stale after direct external file mutations.

        Without the cache lock, so callers holding other locks (the
        streaming registry) never wait on a rescan or an eviction. Safe
        because _ensure_size_current_locked, the flag's only reader,
        clears it before it scans: a mark after the mutation either lands
        before that clear (and the scan, which starts after it, sees the
        mutation) or after it (and stays set). An attribute store is
        atomic under the GIL.
        """
        self._size_dirty = True

    def replace_streaming_orphan(self, staging_path: Path, partial_path: Path):
        """Replace an orphan with a sparse staging file and invalidate its tree charge.

        The caller holds the streaming registry lock before the cache lock.
        Grants hold the cache lock so
        they see either the old inode's charge or the need to reconcile it.
        A descriptor that still holds the old inode keeps its charge.
        """
        with self._lock:
            try:
                os.replace(staging_path, partial_path)
            finally:
                self._size_dirty = True

    def note_evictable_change(self):
        """Forget a remembered victim shortfall: a copy may be evictable now
        (a descriptor closed, a copy was installed).

        Takes no lock, so a release never waits behind an eviction pass. A
        lost race between two notes still moves the epoch.
        """
        self._evictable_epoch += 1

    def _direct_charge(self, path: Optional[Path], fd: Optional[int],
                       span: Optional[Tuple[int, int]], st: Optional[os.stat_result]):
        """(inode identity or None, data bytes, stat or None) for
        cache_size_change, given the target's stat (None: the path names
        no regular file), or None when the change cannot be charged
        incrementally.

        Only a regular file with exactly one name qualifies: the tree scan
        counts such an inode once, at that name. A hard-linked or unlinked
        inode, or a measurement error, makes the caller rescan instead.
        (An inode a streaming descriptor holds never gets here; see
        _recharge_held.) With a span only the data blocks it touches are
        measured, and the stat is returned for _span_delta.
        """
        if st is None:
            return (None, 0, None)
        try:
            if not stat_module.S_ISREG(st.st_mode) or st.st_nlink != 1:
                return None
            identity = (st.st_dev, st.st_ino)
            if fd is None:
                return identity, self._path_data_bytes(path, st), None
            if span is None:
                return identity, self._fd_data_bytes(fd, st), None
            start = span[0] // self.block_size * self.block_size
            return identity, self._data_bytes(fd, start, self._round_up(span[1])), st
        except OSError:
            return None

    @staticmethod
    def _target_stat(path: Optional[Path], fd: Optional[int]):
        """(stat or None, whether the stat failed) for a change's target."""
        try:
            return (os.fstat(fd) if fd is not None else regular_file_stat(path)), False
        except OSError:
            return None, True

    def _fd_data_bytes(self, fd: int, st: os.stat_result) -> int:
        """What the tree scan charges a named inode (_path_data_bytes): its
        data extents, at most its allocated blocks."""
        return min(self._data_bytes(fd, 0, self._round_up(st.st_size)), st.st_blocks * 512)

    def _span_delta(self, fd: int, before, after,
                    whole_before: Optional[int] = None) -> Optional[int]:
        """The change in a named inode's charge across a pwrite of a span,
        from the span's data blocks measured before and after it.

        The charge is min(data extents, allocated blocks). While the
        rounded size is within the allocation on both sides, the extents
        are below the cap, and the change is the span's. Otherwise (a
        compressed or sparse inode with metadata blocks) the cap may bind,
        and the whole inode is measured once, after: the extents outside
        the span did not change (every write to a named cache inode runs
        under the cache lock), so the extents before are those after minus
        the span's growth. When the whole extents before are known
        (measured at entry because the cap could bind then), those after
        are derived from them instead, with no walk. None when the
        measurement fails.
        """
        _, span_before, st_before = before
        _, span_after, st_after = after
        cap_before = st_before.st_blocks * 512
        cap_after = st_after.st_blocks * 512
        if (self._round_up(st_before.st_size) <= cap_before
                and self._round_up(st_after.st_size) <= cap_after):
            return span_after - span_before
        if whole_before is not None:
            whole_after = whole_before + span_after - span_before
        else:
            try:
                whole_after = self._data_bytes(fd, 0, self._round_up(st_after.st_size))
            except OSError:
                return None
            whole_before = max(0, whole_after - span_after + span_before)
        return min(whole_after, cap_after) - min(whole_before, cap_before)

    @contextmanager
    def cache_size_change(self, path: Optional[Path] = None, *, fd: Optional[int] = None,
                          span: Optional[Tuple[int, int]] = None,
                          growth: Optional[int] = None):
        """Serialize a direct write or truncate with grants, charging its blocks.

        Give the cache file it changes: a path (a truncate, an O_TRUNC open,
        a create) or an open descriptor, and for a pwrite the byte span
        [start, end) it covers, or for an O_APPEND write (no span) the
        bytes it writes as growth. The data blocks are measured before and
        after the change under the cache lock and the difference charged,
        so the next grant needs no rescan. The change itself runs without
        the cache lock, so a slow write to one file does not stall grants
        or writes to others: changes to one inode (through any name or
        descriptor) are serialized by a per-inode lock instead, and
        eviction skips an inode with a change in flight.

        Until it settles, a change holds back admits by an allowance fixed
        at entry, an upper bound on the charge it can add (_entry_allowance):
        a direct write is never refused or made to evict, but no stream or
        whole copy is admitted into blocks it may already have used.

        The change settles to a rescan, never to a guessed delta, when a
        rescan ran in between, when a streaming descriptor held its inode
        at entry or at settlement but not both (a last close mid-change),
        when a measurement failed, or when a path's name moved to another
        inode. An inode a streaming descriptor holds at both ends is
        charged only through that descriptor: recognized by a stat alone,
        measured nowhere before the change, and recharged absolutely after
        it (_recharge_held), never charged a second time for the name. A
        change's own error propagates unchanged.
        """
        if path is None and fd is None:
            try:
                yield
            finally:
                with self._lock:
                    self._size_dirty = True
            return
        st_key, _ = self._target_stat(path, fd)
        key = (st_key.st_dev, st_key.st_ino) if st_key is not None else ("path", str(path))
        with self._inode_lock(key):
            with self._lock:
                held = self._held_identities() if self._streaming_fds else set()
                st_before, failed_before = self._target_stat(path, fd)
                id_before = (st_before.st_dev, st_before.st_ino) if st_before is not None else None
                if st_key is not None and id_before != key:
                    failed_before = True  # the name moved to another inode: unknown
                allowance, withhold, whole_before = self._entry_allowance(
                    path, fd, span, growth, st_before, failed_before)
                before = None
                if id_before not in held and not failed_before:
                    before = self._direct_charge(path, fd, span, st_before)
                if before is not None and before[2] is not None:
                    # A pwrite can add no data where its span already has
                    # some: the span's data blocks were just measured.
                    allowance = max(0, allowance - before[1])
                token = object()
                record = _InFlight(before, whole_before, self._scan_epoch, id_before in held,
                                   allowance, withhold,
                                   before[0] if before is not None else None)
                self._in_flight[token] = record
            try:
                yield
            finally:
                with self._lock:
                    del self._in_flight[token]
                    self._settle_direct_change(path, fd, span, record, id_before, failed_before)
                    self._settled.notify_all()

    def _entry_allowance(self, path, fd, span, growth, st, failed):
        """(allowance, withhold, whole extents or None) for a change about to
        run; caller holds the lock and the inode's lock.

        The charge is min(data extents, allocation), so a change adds at
        most the data it writes plus any existing data the allocation cap
        hides now: an overwrite that stops compressing lifts it. With the
        rounded size within the allocation nothing is hidden and the bound
        is the block-aligned span (less the data already in it, which the
        caller subtracts once it has measured the span for a named inode;
        unknown or held targets keep the whole span), an append's bytes
        plus a block, or 0
        for a path change (a truncate, O_TRUNC or create shrinks or extends
        sparsely). When the cap may bind the inode's extents are measured
        once (the settlement reuses them) and the hidden part added. A
        failed stat or measurement, or a descriptor change with neither a
        span nor growth, has no bound: withhold. A path that names nothing
        yet (a create) adds nothing.
        """
        if failed:
            return 0, True, None
        if st is None:
            return 0, False, None
        if span is not None:
            start = span[0] // self.block_size * self.block_size
            allowance = self._round_up(span[1]) - start
        elif growth is not None:
            allowance = self._round_up(growth) + self.block_size
        elif fd is not None:
            return 0, True, None
        else:
            allowance = 0
        allocated = st.st_blocks * 512
        if self._round_up(st.st_size) <= allocated:
            return allowance, False, None
        try:
            extents = self._whole_extents(path, fd, st)
        except OSError:
            return allowance, True, None
        if extents is None:
            return allowance, True, None
        return allowance + max(0, extents - allocated), False, extents

    def _whole_extents(self, path, fd, st) -> Optional[int]:
        """The inode's data extents in bytes, through fd or by path (None if
        the path no longer names that inode)."""
        rounded = self._round_up(st.st_size)
        if fd is not None:
            return self._data_bytes(fd, 0, rounded)
        opened_fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            opened = os.fstat(opened_fd)
            if (opened.st_dev, opened.st_ino) != (st.st_dev, st.st_ino):
                return None
            return self._data_bytes(opened_fd, 0, rounded)
        finally:
            os.close(opened_fd)

    def _admit_pending(self) -> Optional[int]:
        """The allowances of every direct change in flight, summed, or None
        when one has no bound. Caller holds the lock."""
        total = 0
        for record in self._in_flight.values():
            if record.withhold:
                return None
            total += record.allowance
        return total

    @contextmanager
    def _inode_lock(self, key):
        """Serialize direct changes to one inode, never holding the cache lock.

        Lock order: an inode lock, then the cache lock. Nothing holding the
        cache lock waits for an inode lock; eviction only checks the table
        (_inode_busy) and skips a busy inode.
        """
        with self._inode_locks_mutex:
            entry = self._inode_locks.setdefault(key, [threading.RLock(), 0])
            entry[1] += 1
        try:
            with entry[0]:
                yield
        finally:
            with self._inode_locks_mutex:
                entry[1] -= 1
                if entry[1] == 0:
                    del self._inode_locks[key]

    def _inode_busy(self, identity) -> bool:
        """Whether a direct change to the inode is in flight or waiting.

        Caller holds the cache lock. A change that registers after this
        check measures before it changes anything, under the cache lock, so
        it measures after whatever the caller does now.
        """
        with self._inode_locks_mutex:
            return identity in self._inode_locks

    def _settle_direct_change(self, path, fd, span, record, id_before, failed_before):
        """The second half of cache_size_change; never raises, so the
        change's own error is the one the caller sees."""
        st_after, failed_after = self._target_stat(path, fd)
        id_after = (st_after.st_dev, st_after.st_ino) if st_after is not None else None
        # Held-ness is decided now, from the live descriptors.
        held = self._held_identities() if self._streaming_fds else set()
        if failed_before and failed_after:
            if held:
                for identity in held:  # the target is unknown: any of them
                    self._recharge_held(identity)
            self._size_dirty = True
            return
        holders = {identity for identity in (id_before, id_after) if identity in held}
        for identity in holders:
            self._recharge_held(identity)
        if record.held or holders:
            if not (record.held and holders == {id_before} and id_before == id_after
                    and not failed_before and not failed_after):
                # Held at one end only (a last close mid-change), or the
                # name moved: the tree total is left to a rescan, which
                # counts held inodes at the charges set above.
                self._size_dirty = True
            return
        before = record.before
        if record.epoch != self._scan_epoch:
            # A rescan counted this inode as far as the change had got. If
            # it measured it (scan_base), charge the rest from there;
            # otherwise leave the total to another rescan.
            if record.scan_base is not None and not failed_after:
                whole = self._whole_after(path, fd, st_after, record.identity)
                if whole is not None:
                    self._current_size_bytes = max(
                        0, self._current_size_bytes + whole - record.scan_base)
                    return
            before = None
        delta = None
        if before is not None and not failed_after:
            after = self._direct_charge(path, fd, span, st_after)
            if (after is not None and after[0] is not None
                    and (before[0] is None or before[0] == after[0])):
                delta = after[1] - before[1]
                if after[2] is not None and before[2] is not None:
                    delta = self._span_delta(fd, before, after, record.whole_before)
        if delta is None:
            self._size_dirty = True
        else:
            self._current_size_bytes = max(0, self._current_size_bytes + delta)

    def _whole_after(self, path, fd, st, identity) -> Optional[int]:
        """The scan's measure of the changed inode now, or None when it is
        not still that inode with one name or cannot be measured exactly."""
        if (st is None or (st.st_dev, st.st_ino) != identity or st.st_nlink != 1
                or not stat_module.S_ISREG(st.st_mode)):
            return None
        if fd is None:
            measured, exact = self._path_measure(path, st)
            return measured if exact else None
        try:
            return self._fd_data_bytes(fd, st)
        except OSError:
            return None

    def get_free_space_needed(self, required_bytes: int, *,
                              finishing: Optional[Tuple[Path, int]] = None) -> int:
        """
        Calculate how much space needs to be freed

        An in-flight whole copy counts at least its reservation, or its
        apparent allocation if larger. finishing, (temp path, data bytes),
        counts a finished copy by the data bytes measured for it instead:
        what the total charges it once installed.

        Returns:
            Bytes to free (0 if enough space available)
        """
        with self._lock:
            self._ensure_size_current_locked()
            reserved = 0
            for path, size in self._whole_file_temps.items():
                if finishing is not None and path == finishing[0]:
                    reserved += finishing[1]
                    continue
                st = regular_file_stat(path)
                apparent_growth = min(self._round_up(st.st_size), st.st_blocks * 512) if st else 0
                reserved += max(size, apparent_growth)
            available = (self.max_size_bytes - self._current_size_bytes - reserved
                         - self._stream_reserved)

        if available >= required_bytes:
            return 0

        return required_bytes - available

    def _path_guard(self, virtual_path: str) -> ContextManager[bool]:
        return self.path_guard(virtual_path) if self.path_guard else nullcontext(True)

    def evict_lru_files(self, bytes_needed: int) -> bool:
        """Evict CLEAN, non-recomputable cache entries in access order."""
        return self._evict_by_access(bytes_needed, recomputable=False)

    def evict_recomputable_files(self, bytes_needed: int) -> bool:
        """Reclaim CLEAN, recomputable cache entries in access order."""
        return self._evict_by_access(bytes_needed, recomputable=True)

    def _evict_by_access(
        self, bytes_needed: int, *, recomputable: Optional[bool], dry_run: bool = False,
        count: bool = False, victims: Optional[List[_EvictionVictim]] = None,
    ):
        """Whether bytes_needed were freed (or, dry, could be); with count,
        the bytes found instead, stopping once they reach bytes_needed.
        A count that fell short and still needs a retry returns None."""
        if bytes_needed <= 0:
            return 0 if count else True
        with self._lock:
            freed, deferred = self._evict_access_pass(
                bytes_needed, recomputable=recomputable, dry_run=dry_run, victims=victims,
            )
            if deferred and freed < bytes_needed:
                # Refresh the ordering once before giving up on this tier.
                # The dry run left its candidates in place, so start its
                # measurement over instead of counting their blocks twice.
                if dry_run:
                    freed = 0
                    if victims is not None:
                        victims.clear()
                more_freed, deferred = self._evict_access_pass(
                    bytes_needed - freed, recomputable=recomputable, dry_run=dry_run, victims=victims,
                )
                freed += more_freed
            if count:
                return None if deferred and freed < bytes_needed else freed
            return freed >= bytes_needed

    def _evict_access_pass(
        self, bytes_needed: int, *, recomputable: Optional[bool], dry_run: bool,
        victims: Optional[List[_EvictionVictim]],
    ) -> Tuple[int, bool]:
        """Return the bytes reclaimed and whether recency calls for a fresh pass."""
        freed = 0
        deferred = False
        # Paths found missing, marked a page at a time: the first scan
        # after an upgrade finds every row ever evicted.
        absent: List[Tuple[str, Path]] = []
        try:
            candidates = self.state_manager.iter_lru_candidates(
                recomputable=recomputable, stop_on_reorder=dry_run,
            )
            for candidate in candidates:
                if candidate is None:
                    # A row moved outside this walk, or continuing a dry
                    # run could count a row that it already measured.
                    deferred = True
                    break
                virtual_path, selected_access = candidate
                cache_path = self.get_cache_path(virtual_path)
                with self._path_guard(virtual_path) as free:
                    if not free:
                        if victims is not None:
                            # A busy older path may become eligible again
                            # without changing any index or access stamp.
                            deferred = True
                            break
                        continue
                    if regular_file_stat(cache_path) is None:
                        absent.append((virtual_path, cache_path))
                        if len(absent) >= self.state_manager.WRITE_BATCH_SIZE:
                            self._note_cache_absent(absent)
                            absent.clear()
                        continue
                    try:
                        reclaimed = self._evict_if_still_clean(
                            virtual_path, cache_path, recomputable=recomputable,
                            selected_access=selected_access, dry_run=dry_run, victims=victims,
                        )
                    except OSError as e:
                        print(f"Warning: Failed to evict {virtual_path}: {e}")
                        continue
                if reclaimed is None:
                    deferred = True
                    if victims is not None:
                        # A newer stamp may still belong in this prefix.
                        # Refresh its position before counting substitutes.
                        break
                else:
                    freed += reclaimed
                if freed >= bytes_needed:
                    break
        finally:
            if absent:
                self._note_cache_absent(absent)
        return freed, deferred

    def ensure_space(self, bytes_needed: int) -> bool:
        """Free the minimum whole-file LRU victims for a cache allocation."""
        if bytes_needed <= 0:
            return True
        with self._lock:
            if bytes_needed > self.max_size_bytes or self._withheld():
                return False
            pending = self._admit_pending() if self._in_flight else 0
            if pending is None:
                self._refused_for_allowance = True  # settles with the write
                return False
            if not pending:
                return self._free_space(self.get_free_space_needed(bytes_needed))
            return self._admit_beside_pending(
                pending, lambda: self.get_free_space_needed(bytes_needed + pending),
            )

    def _admit_beside_pending(
        self, pending: int, needed_with_pending: Callable[[], int], *,
        eviction_limit: Optional[int] = None,
    ) -> bool:
        """Admit an allocation while direct changes hold back `pending` bytes.

        Measure total shortfall with `needed_with_pending`, subtract the
        allowance to derive actual need, and cap that need at `eviction_limit`
        for a whole copy's own excess. Caller holds the allocation lock.

        Victims are chosen for actual need alone, never for an allowance (bytes
        a write may not have put on disk). The exact victims that eviction
        would take for it (the dry run's prefix in access order) must also
        cover the allowance: otherwise the allocation is refused with
        nothing evicted, since evicting would only lose a recoverable copy
        and refuse anyway, and the refusal is not remembered as a victim
        shortfall (the allowance goes when the write settles). An
        allocation that fits only without the allowance evicts nothing.
        """
        def needs():
            cover = needed_with_pending()
            needed = max(0, cover - pending)
            if eviction_limit is not None:
                needed = min(eviction_limit, needed)
            return needed, cover

        # Derive both shortfalls from one measurement. Temp files can
        # grow during a transfer, so recheck the live need before applying.
        for _ in range(2):
            needed, cover = needs()
            if cover == 0:
                return True
            if needed == 0:
                self._refused_for_allowance = True
                return False
            if self._known_shortfall(needed):
                return False
            stamp = self._eviction_stamp()
            victims: List[_EvictionVictim] = []
            freeable = self._measure_eviction(needed, victims)
            if needs() != (needed, cover):
                self._shortfall = None
                continue
            if freeable is None:
                return False
            if freeable < cover:
                self._refused_for_allowance = True
                return False
            applied = self._apply_eviction_plan(victims, stamp, needed, needs)
            if applied is None:
                continue
            if applied and needed_with_pending() > 0:
                self._refused_for_allowance = True
                return False
            return applied

        # A whole copy may retry when the writer settles within its deadline.
        self._refused_for_allowance = True
        return False

    _WINNER = "winner"

    def _admit_whole_copy(self, admit, cache_path: Path, *, winner=None):
        """Run a whole copy's admit: True (admitted), False (refused), or
        _WINNER. If it is refused only for pending allowances, wait for
        direct changes to settle, at most ALLOWANCE_WAIT_SECONDS in all,
        and try again. A copy has no transient fallback, and a write in
        flight is normally brief; a stuck one costs the copy this bound,
        then ENOSPC as before. Before each retry the cache path is checked
        again: if anything was installed there while the copy waited, the
        copy cannot win, so _WINNER is returned with nothing evicted or
        admitted for it. Caller holds the lock (released while waiting)."""
        deadline = time.monotonic() + self.ALLOWANCE_WAIT_SECONDS
        while True:
            self._refused_for_allowance = False
            if admit():
                return True
            remaining = deadline - time.monotonic()
            if not self._refused_for_allowance or remaining <= 0:
                return False
            self._settled.wait(remaining)
            if (winner() if winner is not None else os.path.lexists(cache_path)):
                return self._WINNER

    def _free_space(self, needed: int) -> bool:
        """Evict CLEAN copies in access order until `needed` bytes are freed.

        A dry run first keeps useful copies when even every eligible victim
        would leave the allocation over budget. It is best effort, not a
        guarantee: opens, closes and index changes do not take the cache
        lock, so the real pass can find fewer victims than the dry run did,
        evict some copies, and still fail. A dry run that falls short is
        remembered (see _known_shortfall), so a stream asking chunk after
        chunk does not walk the whole index each time. Caller holds the lock.
        """
        if needed <= 0:
            return True
        if self._known_shortfall(needed):
            return False
        if self._measure_eviction(needed) is None:
            return False
        return self._evict_by_access(needed, recomputable=None)

    def _eviction_stamp(self) -> Tuple[int, int]:
        return self._evictable_epoch, self.state_manager.content_change_count()

    def _measure_eviction(
        self, needed: int, victims: Optional[List[_EvictionVictim]] = None,
    ) -> Optional[int]:
        # A close or content change may have made a passed row eligible.
        # Ordinary demand order alone does not invalidate an exhaustive walk.
        epoch, changes = self._eviction_stamp()
        freeable = (self._freeable_bytes(needed) if victims is None
                    else self._freeable_bytes(needed, victims=victims))
        self._shortfall = None
        if freeable is None:
            if victims is not None:
                self._refused_for_allowance = True  # a whole copy can wait within its deadline
            return None
        if freeable < needed:
            if changes == self.state_manager.content_change_count():
                self._shortfall = (epoch, changes, time.monotonic(), freeable)
            return None
        return freeable

    def _apply_eviction_plan(
        self, victims: List[_EvictionVictim], stamp: Tuple[int, int],
        needed: int, needs: Callable[[], Tuple[int, int]],
    ) -> Optional[bool]:
        """Revalidate the selected prefix as one batch before removing any inode."""
        with ExitStack() as guards:
            for victim in victims:
                if not guards.enter_context(self._path_guard(victim.path)):
                    return None
            guards.enter_context(self.state_manager.eviction_index_guard())
            if self.eviction_descriptors is not None:
                pinned = guards.enter_context(self.eviction_descriptors())
                if any(victim.path in pinned for victim in victims):
                    return None
            elif self.descriptor_guard is not None:
                for victim in victims:
                    if guards.enter_context(self.descriptor_guard(victim.path)):
                        return None
            if stamp != self._eviction_stamp():
                return None
            for victim in victims:
                checked: List[_EvictionVictim] = []
                try:
                    self._evict_if_still_clean(
                        victim.path, self.get_cache_path(victim.path), recomputable=None,
                        dry_run=True, selected_access=victim.access, victims=checked,
                        descriptors_guarded=True,
                    )
                except OSError:
                    return None
                if checked != [victim]:
                    return None
            live_needed, live_cover = needs()
            if live_needed != needed:
                return None
            if sum(victim.allocated_bytes for victim in victims) < live_cover:
                self._refused_for_allowance = True
                return False
            for victim in victims:
                path = self.get_cache_path(victim.path)
                try:
                    self._unlink_eviction_victim(victim.path, path)
                    self._record_eviction(victim.path, path, victim.allocated_bytes)
                except OSError as exc:
                    logger.warning("Failed to evict %s: %s", victim.path, exc)
                    return False
        return True

    def _known_shortfall(self, needed: int) -> bool:
        shortfall = self._shortfall
        if shortfall is None:
            return False
        epoch, changes, at, freeable = shortfall
        if (epoch != self._evictable_epoch
                or changes != self.state_manager.content_change_count()
                or time.monotonic() - at >= self.SHORTFALL_TTL_SECONDS):
            self._shortfall = None
            return False
        return needed > freeable

    def _freeable_bytes(
        self, needed: int, *, victims: Optional[List[_EvictionVictim]] = None,
    ) -> Optional[int]:
        """Bytes an eviction pass could free, or None after an incomplete retry."""
        return self._evict_by_access(needed, recomputable=None, dry_run=True, count=True, victims=victims)

    def _grants_unavailable(self, reason: str) -> bool:
        """Refuse a streaming grant the filesystem cannot measure; log it once."""
        if not self._grant_warning_logged:
            self._grant_warning_logged = True
            logger.warning(
                "Some streaming reads are not being cached in %s: %s. Those "
                "reads are served from the member without keeping their bytes. "
                "Use a cache filesystem with exact SEEK_DATA/SEEK_HOLE (ext4, "
                "xfs, btrfs, tmpfs). Logged once.",
                self.cache_root, reason,
            )
        return False

    def register_ungranted_streaming_fd(self, fd: int):
        """Remember a session inode before its first tracked grant."""
        with self._lock:
            st = os.fstat(fd)
            self._ungranted_streaming_fds[fd] = (st.st_dev, st.st_ino)

    def write_streaming_chunk(self, fd: int, offset: int, data: bytes) -> bool:
        """Keep a chunk when its new data blocks fit, else leave the inode alone.

        The caller serializes writes on this sparse inode and keeps the
        descriptor open across the call: it holds the session's io_lock
        from reading session.io_fd to the end of the write, and the session
        gives its descriptor up only by swapping session.io_fd to -1 under
        that lock (_close_streaming_session_resources) before closing it,
        so a close waits for a write in progress and no write starts on a
        closed descriptor. It fetches the network bytes before entering. The grant is made under the cache lock and
        its new blocks reserved there (_stream_reserved, counted by every
        other allocation); the local write runs without the lock, so a slow
        write to the partial stalls no write or grant for another file.
        The settlement, under the lock again, charges the blocks the bytes
        reached and releases the reservation, whether the write completed,
        was short or failed.

        The first grant on a descriptor measures the inode's extents once
        (SEEK_DATA/SEEK_HOLE) and refuses, logging once, when they exceed
        the blocks it has allocated (st_blocks): a filesystem that reports
        holes as data cannot be charged. From then on the charge is the
        blocks this descriptor has written (_PartialCharge), so a grant
        costs a lookup in that range list, not an extent walk, and an
        extent report that goes wrong later cannot hide a block the budget
        has not paid for. On a filesystem that allocates less than it is
        given (compression), that only overstates the charge.
        """
        if not data:
            return True
        start = offset // self.block_size * self.block_size
        end = self._round_up(offset + len(data))
        with self._lock:
            st = os.fstat(fd)
            if st.st_nlink == 0:
                return False
            charge = self._streaming_fds.get(fd)
            if charge is None:
                try:
                    extents = self._extent_ranges(fd, 0, self._round_up(st.st_size))
                except OSError as exc:
                    if exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.ENOSYS):
                        return self._grants_unavailable(f"extent seeks failed ({exc.strerror})")
                    raise
                charge = _PartialCharge(extents, (st.st_dev, st.st_ino))
                if charge.bytes > st.st_blocks * 512:
                    return self._grants_unavailable("the filesystem reports sparse holes as data")
                # The tree scan counted this inode at its path; from here it
                # is counted through the descriptor. A prior conservative
                # count of an untracked partial may include other sectors.
                self._streaming_fds[fd] = charge
                self._ungranted_streaming_fds.pop(fd, None)
                if charge.identity in self._scanned_untracked_partials:
                    self._size_dirty = True
            if charge.direct:
                return False
            self._ensure_size_current_locked()
            required = end - start - charge.overlap(start, end)
            if required and not self.ensure_space(required):
                return False
            self._stream_reserved += required
        cursor = offset
        try:
            remaining = memoryview(data)
            while remaining:
                written = os.pwrite(fd, remaining, cursor)
                if written <= 0:
                    raise OSError(errno.EIO, "partial cache write made no progress")
                remaining = remaining[written:]
                cursor += written
        finally:
            # Only the blocks bytes reached; nothing here can raise and
            # replace the write's own error.
            with self._lock:
                self._stream_reserved -= required
                if cursor > offset:
                    self._current_size_bytes += charge.add(start, self._round_up(cursor))
        return True

    def track_cached_descriptor(self, fd: int):
        """Remember an ordinary open of an inode still charged to streaming.

        Caller holds descriptor_accounting_lock across local open and this
        registration. A visible streaming inode already has its charge.
        Other sessions can add charges while we copy the table. Close and
        transfer wait for registration.
        """
        if not self._streaming_fds:
            return
        st = os.fstat(fd)
        identity = st.st_dev, st.st_ino
        for charge in self._streaming_fds.copy().values():
            if charge.identity == identity:
                self._cached_streaming_descriptors[fd] = charge
                break

    def close_cached_descriptor(self, fd: int):
        # Registration is complete before this descriptor is returned to a
        # caller. The close itself is the only removal from this table.
        if fd in self._cached_streaming_descriptors:
            self.close_streaming_fd(fd)
        else:
            os.close(fd)

    def close_streaming_fd(self, fd: int):
        """Close a charged descriptor, transferring or settling its inode's charge.

        The charge stays with the descriptor until it closes, which is after
        every reader's: a FUSE reader of the partial holds a session
        reference, StorageFS._release closes the reader's descriptor before
        it drops that reference, and the session closes this descriptor only
        once no references remain (or at unmount). Ordinary opens of the
        same published inode can outlive the session. Transfer its one charge
        to a remaining ordinary descriptor until the last one closes.

        An unlinked inode's charge is released. A named inode, including an
        orphan left by a failed unlink, moves into tree accounting. With one
        name and no direct change in flight, use the tree scan's measure for
        that inode. If the total is already stale or that measure is unsafe,
        the next allocation rescans. A copy may be evictable now, so forget
        a remembered shortfall.
        """
        with self.descriptor_accounting_lock, self._lock:
            self._cached_streaming_descriptors.pop(fd, None)
            ungranted = self._ungranted_streaming_fds.pop(fd, None)
            charge = self._streaming_fds.pop(fd, None)
            try:
                if charge is None:
                    measured = self._scanned_untracked_partials.pop(ungranted, 0)
                    if measured and os.fstat(fd).st_nlink == 0:
                        self._current_size_bytes = max(0, self._current_size_bytes - measured)
                    return
                successor = next((other for other, held in self._cached_streaming_descriptors.items()
                                  if held is charge), None)
                if successor is not None:
                    self._streaming_fds[successor] = charge
                    return
                st = os.fstat(fd)
                if st.st_nlink == 0:
                    self._current_size_bytes = max(0, self._current_size_bytes - charge.bytes)
                elif (st.st_nlink == 1 and not self._size_dirty
                      and not self._inode_busy((st.st_dev, st.st_ino))):
                    self._current_size_bytes = max(
                        0, self._current_size_bytes + self._fd_data_bytes(fd, st) - charge.bytes)
                else:
                    self._size_dirty = True
            except OSError:
                self._size_dirty = True
            finally:
                self.note_evictable_change()
                os.close(fd)

    def truncate_streaming_fd(self, fd: int, size: int):
        """Keep accounting in step when a failed fill preserves only a prefix.

        The caller holds the session's io_lock, keeping the descriptor live
        and serializing writes to this partial. While ftruncate runs, a
        cache scan still counts the held inode at its previous charge.
        Settle that charge only after a successful truncate, without an
        extent query that could fail before the caller sets the prefix marker.
        """
        os.ftruncate(fd, size)
        with self._lock:
            charge = self._streaming_fds.get(fd)
            if charge is not None and charge.direct:
                # The ranges no longer describe the inode: drop only what
                # cannot be left, an upper bound.
                dropped = max(0, charge.bytes - self._round_up(size))
                charge.bytes -= dropped
                self._current_size_bytes = max(0, self._current_size_bytes - dropped)
            elif charge is not None:
                self._current_size_bytes = max(
                    0, self._current_size_bytes - charge.trim(self._round_up(size)))

    def cache_file(self, virtual_path: str, backend: Backend, source_virtual_path: str = None) -> bool:
        """Ensure a member file is cached, including when another fill won."""
        return self.cache_file_result(virtual_path, backend, source_virtual_path) != CacheFetch.FAILED

    def cache_file_result(
        self, virtual_path: str, backend: Backend, source_virtual_path: str = None,
        *, member_stat=_STAT_NOT_PROBED, confirmed: Optional[list] = None,
        replace_identity: Optional[tuple] = None, reads_bytes: bool = True,
    ) -> CacheFetch:
        """
        Download a file from backend into cache

        The cache lock is not held across member I/O: space is reserved
        under it, the bytes land in a temp file beside the cache path and
        are installed only if the cache path is still absent
        (fetch_into_cache), so nothing sees a half-fetched file as cached
        and a file that appeared meanwhile, possibly written, is kept.

        Args:
            virtual_path: Virtual path of file
            backend: Backend to download from
            source_virtual_path: Virtual path to read from backend (defaults to virtual_path)
            member_stat: Pre-transfer probe, or None for a failed probe. If omitted, probe here.
            confirmed: A list that gets the member stat an installed copy was
                confirmed against (see fetch_into_cache), for the caller's baseline.
            reads_bytes: Enforce a known read denial for an open that would
                expose bytes. A refresh also enforces read denials because a
                failed replacement can leave the older inode available.

        Returns:
            Whether this copy was installed, another copy won, or the fetch failed.

        Raises:
            OSError with ENOSPC or EDQUOT when the cache has no room for the
            copy (its budget or the filesystem), and what the member probes
            raise.
        """
        source_virtual_path = source_virtual_path or virtual_path
        enforce_read_denial = reads_bytes or replace_identity is not None
        # Member probes: no lock, and their errors propagate as before.
        with self.fill_member_probe():
            if not backend.exists_or_raise(source_virtual_path):
                self.note_fill_errno(errno.ENOENT)
                self.note_fill_absent()
                return CacheFetch.FAILED
            if member_stat is _STAT_NOT_PROBED:
                try:
                    member_stat = backend.stat(source_virtual_path)
                except OSError as exc:
                    if exc.errno not in (errno.EIO, errno.ENOSYS, errno.ENOTSUP):
                        raise
                    member_stat = None
                except NotImplementedError:
                    member_stat = None
            self._note_fill_write_denial(replace_identity, member_stat)
            if enforce_read_denial and _denies_read(member_stat):
                self.note_fill_read_denial(errno.EACCES)
                return CacheFetch.FAILED
            file_size = getattr(member_stat, "st_size", None)
            if file_size is None:
                file_size = backend.get_size(source_virtual_path)

        try:
            installed = self.fetch_into_cache(
                backend, source_virtual_path, self.get_cache_path(virtual_path), member_stat,
                expected_size=file_size, confirmed=confirmed, bound_size=file_size,
                replace_identity=replace_identity, reads_bytes=enforce_read_denial,
            )
            return CacheFetch.INSTALLED if installed else CacheFetch.ALREADY_CACHED
        except (BulkCapacityCancelled, BulkCapacityTimeout):
            raise
        except OSError as e:
            if e.errno in (errno.ENOSPC, errno.EDQUOT):
                # No room in the cache is not a failed member: another
                # member or a retry would only download the file again to
                # hit the same limit. The open reports it as it is.
                raise
            print(f"Error caching {virtual_path} from {backend.name}: {e}")
            return CacheFetch.FAILED
        except Exception as e:
            print(f"Error caching {virtual_path} from {backend.name}: {e}")
            return CacheFetch.FAILED

    def fill_errno_noted(self) -> bool:
        return getattr(self._fill_errno, "code", None) is not None

    def note_fill_errno(self, code: int) -> None:
        """Record why this thread's fill failed, unless the fill already did."""
        if getattr(self._fill_errno, "code", None) is None:
            self._fill_errno.code = code

    @contextmanager
    def fill_member_probe(self):
        """Preserve permission provenance for a member-only lookup."""
        try:
            yield
        except PermissionError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM):
                self.note_fill_read_denial(exc.errno)
            raise

    def note_fill_read_denial(self, code: int) -> None:
        self._fill_errno.read_denied = True
        self._fill_errno.code = code

    def fill_read_denied(self) -> bool:
        return bool(getattr(self._fill_errno, "read_denied", False))

    def _note_fill_write_denial(self, replace_identity, *stats) -> None:
        """A failed refresh can revoke writes on the inode it leaves named."""
        if replace_identity is None or os.geteuid() == 0:
            return
        for st in stats:
            mode = getattr(st, "st_mode", None)
            if type(mode) is int and not mode & stat_module.S_IWUSR:
                self._fill_errno.write_denied_identity = replace_identity
                return

    def fill_write_denied(self, replace_identity: tuple) -> bool:
        return getattr(self._fill_errno, "write_denied_identity", None) == replace_identity

    def take_fill_errno(self) -> Optional[int]:
        """The errno this thread's last failed fill reported, once (cleared,
        with the associated provenance and installation notes)."""
        code = getattr(self._fill_errno, "code", None)
        self._fill_errno.code = None
        self._fill_errno.absent = False
        self._fill_errno.read_denied = False
        self._fill_errno.write_denied_identity = None
        self._fill_errno.installed = None
        return code

    def note_fill_absent(self) -> None:
        """Record that the member the fill was pinned to confirmed absence."""
        self._fill_errno.absent = True

    def clear_fill_absence(self) -> None:
        """A different member's answer cannot confirm the pinned holder's absence."""
        self._fill_errno.absent = False

    def fill_absent(self) -> bool:
        return bool(getattr(self._fill_errno, "absent", False))

    def fill_installed_identity(self) -> Optional[tuple]:
        """The cache identity of the inode this thread's fill last named, if any."""
        return getattr(self._fill_errno, "installed", None)

    def fetch_into_cache(self, backend: Backend, source_virtual_path: str, cache_path: Path,
                         member_stat=None, *, expected_size: int = 0,
                         confirmed: Optional[list] = None,
                         replace_identity: Optional[tuple] = None,
                         bound_size: Optional[int] = None, reads_bytes: bool = True) -> bool:
        """Copy a member file to cache_path through a temp file beside it.

        The copy runs without the cache lock into a fresh name that ends in
        PARTIAL_SUFFIX, so listings hide it and the startup sweep removes
        it after a crash. It is then hard-linked to cache_path, which fails
        if anything is there already: a concurrent fetch that installed
        first, a create, or a copy a writer has since changed is never
        replaced, and the existing inode keeps its bytes and xattrs. The
        link and the size accounting run under the lock. The cache
        filesystem must support hard links (it must support xattrs anyway).
        The reservation covers this temp file until publication or cleanup.
        Publication needs room only for data beyond the reservation (a
        member file that grew during the copy): an unbudgeted local write
        that took the cache over its limit meanwhile does not undo a copy
        whose space was already promised to it.
        A member fill caps the transfer at its unrounded logical size.

        Returns True when this copy was installed, False when a file was
        already there and this copy was discarded. When installed, a given
        confirmed list gets the stat the transfer was confirmed against
        (cache_metadata.confirm_member_stat), if it was. Raises what the copy or
        the link raised (FileExistsError when something other than a
        regular file is there), with the temp file removed.
        """
        with self.stage_cache_copy(
            backend, source_virtual_path, cache_path, member_stat,
            expected_size=expected_size, replace_identity=replace_identity, bound_size=bound_size,
            reads_bytes=reads_bytes,
        ) as staged:
            return staged is not None and self.publish_staged_cache_copy(staged, confirmed=confirmed)

    @staticmethod
    def _whole_copy_has_winner(cache_path, replace_identity):
        current = regular_file_stat(cache_path)
        return (os.path.lexists(cache_path)
                and (current is None or cache_identity(current) != replace_identity))

    def _fits_speculative_copy(self, required, *, finishing=None):
        """Test spare capacity with the allocator locked, including live direct writes."""
        if self._withheld():
            return False
        pending = self._admit_pending()
        if pending is None:
            return False
        return not self.get_free_space_needed(required + pending, finishing=finishing)

    @contextmanager
    def stage_cache_copy(self, backend: Backend, source_virtual_path: str, cache_path: Path,
                         member_stat, *, expected_size: int,
                         bound_size: Optional[int] = None, replace_identity: Optional[tuple] = None,
                         evict: bool = True, reads_bytes: bool = True):
        """Hold a verified stage and its reservation without changing the final name.

        A speculative refresh uses bounded reads and spare space only, and
        requires an agreed version with no source read denial. It stages in
        the cache root so a concurrent rename cannot recreate a directory.
        A synchronous fill can yield None if another copy won admission.
        """
        if not evict:
            if replace_identity is None:
                raise ValueError("a speculative replacement requires the prior cache identity")
            if _denies_read(member_stat):
                self.note_fill_read_denial(errno.EACCES)
                raise PermissionError(errno.EACCES, "member withheld read", source_virtual_path)
            if bound_size is None:
                bound_size = expected_size
        directory = cache_path.parent if evict else self.cache_root
        temp_path = directory / f".{secrets.token_hex(8)}{PARTIAL_SUFFIX}"

        def other_winner():
            return self._whole_copy_has_winner(cache_path, replace_identity)

        self._note_fill_write_denial(replace_identity, member_stat)
        with self._lock:
            reserved = self._round_up(expected_size)
            admitted = (self._admit_whole_copy(lambda: self.ensure_space(reserved),
                                              cache_path, winner=other_winner)
                        if evict else self._fits_speculative_copy(reserved))
            if admitted == self._WINNER and regular_file_stat(cache_path) is None:
                raise FileExistsError(errno.EEXIST, "cache path is not a regular file", str(cache_path))
            if not admitted:
                raise OSError(errno.ENOSPC, "insufficient cache space")
            if admitted != self._WINNER:
                self._whole_file_temps[temp_path] = reserved
        if admitted == self._WINNER:
            yield None
            return
        bound = None
        read_denied = _denies_read(member_stat)
        try:
            if evict:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
            cap = bound_size
            token_seen = has_version_token(member_stat)
            for attempt in range(2):
                # Any stat of this attempt (the one whose bytes may be
                # installed) that withheld owner read: the denial stands,
                # whatever a later stat of the attempt (or none) reports.
                bound = None
                read_denied = _denies_read(member_stat)
                if attempt:
                    # Clearing apparent growth changes another admission's
                    # underlying shortfall. Order it with eviction apply.
                    with self._lock:
                        temp_path.unlink(missing_ok=True)
                # The reservation is the copy's bound (CTO-208-BOUNDED): one
                # open of the source, at most that many bytes, one probe read
                # for growth. A member that cannot bound its copy gives no
                # capped fill at all.
                if cap is not None and not getattr(backend, "supports_bounded_copy", False):
                    self._fill_errno.code = errno.EAGAIN
                    raise OSError(errno.EAGAIN, f"{backend.name} cannot bound a copy of "
                                  f"{source_virtual_path}", source_virtual_path)
                with bulk_request() if self.bulk_cold_copies or not evict else nullcontext(), \
                        (bounded_copy(cap) if cap is not None else nullcontext()) as bound:
                    backend.copy_to_local(source_virtual_path, temp_path)
                st = os.lstat(temp_path)
                if not stat_module.S_ISREG(st.st_mode):
                    raise OSError(errno.EINVAL, "download did not produce a regular file", temp_path)
                # A whole file is never a streaming prefix, whatever xattrs the
                # member's copy came with.
                _remove_prefix_marker(temp_path)
                if not st.st_mode & stat_module.S_IRUSR:
                    os.chmod(temp_path, stat_module.S_IMODE(st.st_mode) | stat_module.S_IRUSR,
                             follow_symlinks=False)
                # The member's stat after the transfer (MemberVersion): an
                # unconfirmed version gets one more confirmation. Only AGREED
                # and NEVER_VERSIONED are installed (sticky versioning: once
                # any stat of this fill carried a token, never NEVER_VERSIONED).
                # At most two confirming stats per transfer, across the
                # retry inside confirm_member_stat and the second call.
                budget = StatBudget(2)
                fd_stats = bound.source_stats if bound is not None else ()
                self._note_fill_write_denial(replace_identity, *fd_stats)
                read_denied = read_denied or any(_denies_read(fd_st) for fd_st in fd_stats)
                try:
                    newest, version = confirm_member_stat(
                        backend, source_virtual_path, member_stat, st.st_size, budget,
                        full_fill=True)
                    token_seen = token_seen or has_version_token(newest)
                    self._note_fill_write_denial(replace_identity, newest)
                    read_denied = read_denied or _denies_read(newest)
                    if version == MemberVersion.UNCONFIRMED and budget.remaining:
                        newest, version = confirm_member_stat(
                            backend, source_virtual_path, member_stat, st.st_size, budget,
                            full_fill=True)
                        token_seen = token_seen or has_version_token(newest)
                        self._note_fill_write_denial(replace_identity, newest)
                        read_denied = read_denied or _denies_read(newest)
                except OSError as exc:
                    if reads_bytes and read_denied:
                        self.note_fill_read_denial(errno.EACCES)
                    elif isinstance(exc, PermissionError) and exc.errno in (errno.EACCES, errno.EPERM):
                        self.note_fill_read_denial(exc.errno)
                    # A stat of the member's name confirmed absence. An
                    # ENOENT from the transfer or staging file is still EIO.
                    elif isinstance(exc, FileNotFoundError):
                        self.note_fill_errno(errno.ENOENT)
                        self.note_fill_absent()
                    raise
                # Descriptor tokens are evidence about the bytes, but even
                # two stable fstats cannot confirm the pathname's version.
                token_seen = token_seen or any(has_version_token(fd_st) for fd_st in fd_stats)
                fd_changed = any(_token_contradicts(a, b)
                                 for a, b in zip(fd_stats, fd_stats[1:]))
                # A stat that showed another version with a token: the only
                # one a retry may be confirmed against.
                newer = newest if version == MemberVersion.CHANGED else None
                if version == MemberVersion.NEVER_VERSIONED and token_seen:
                    version = MemberVersion.UNCONFIRMED
                if bound is not None and bound.grew:
                    # The source outran the bounded copy: another version.
                    version = MemberVersion.CHANGED
                if fd_changed or any(
                        getattr(fd_st, "st_size", None) not in (None, st.st_size)
                        for fd_st in fd_stats) or any(
                        _token_contradicts(fd_st, other)
                        for fd_st in fd_stats for other in (member_stat, newest)):
                    # The descriptor actually copied was at another version
                    # than the pathname stats (renamed away and back, or
                    # written during the copy): whatever they agree on, these
                    # bytes are not theirs.
                    version = MemberVersion.CHANGED
                if fill_action(version) == FillAction.INSTALL:
                    break
                # A CHANGED version is fetched once more, only against a
                # probe and a newer stat that carries a token (it becomes the
                # retry's probe and its bound). A denied attempt fails below
                # before retry admission can mask the denial with ENOSPC.
                if (read_denied or attempt or version != MemberVersion.CHANGED or member_stat is None
                        or not has_version_token(newer)):
                    break
                member_stat = newest
                target = max(expected_size if cap is None else cap, newest.st_size)
                if cap is not None:
                    cap = target
                enlarged = self._round_up(target)
                if enlarged > reserved:
                    with self._lock:
                        temp_path.unlink(missing_ok=True)
                        if evict:
                            admitted = (self._WINNER if other_winner() else self._admit_whole_copy(
                                lambda: self.ensure_space(enlarged - reserved), cache_path,
                                winner=other_winner))
                        else:
                            admitted = self._fits_speculative_copy(enlarged - reserved)
                        if admitted == self._WINNER and regular_file_stat(cache_path) is None:
                            raise FileExistsError(errno.EEXIST, "cache path is not a regular file",
                                                  str(cache_path))
                        if not admitted:
                            raise OSError(errno.ENOSPC, "insufficient cache space for the "
                                          "member's larger version", source_virtual_path)
                        if admitted != self._WINNER:
                            self._whole_file_temps[temp_path] = reserved = enlarged
                    if admitted == self._WINNER:
                        yield None
                        return
            if not evict and read_denied:
                self.note_fill_read_denial(errno.EACCES)
                raise PermissionError(errno.EACCES, "member withheld read", source_virtual_path)
            if fill_action(version) != FillAction.INSTALL or (not evict and version != MemberVersion.AGREED):
                # Not a verified generation: nothing is installed or served,
                # and a copy already cached (the last good one) stays as it
                # is. The open reports EAGAIN, retryable, for read-only and
                # writable opens alike (CTO-208-MMAP-FALLBACK).
                if reads_bytes and read_denied:
                    # A read denial seen in this attempt wins over any copy,
                    # the last good one included (the open reports EACCES).
                    self.note_fill_read_denial(errno.EACCES)
                    raise OSError(errno.EACCES, f"the member withheld read of {source_virtual_path}",
                                  source_virtual_path)
                self._fill_errno.code = errno.EAGAIN
                raise OSError(errno.EAGAIN, f"the member's version of {source_virtual_path} "
                              f"could not be confirmed ({version})", source_virtual_path)
            if read_denied:
                # Installed although a stat of this attempt withheld owner
                # read (say, a confirmation without a mode after one with
                # 0o200): the recorded mode keeps that denial, and only it.
                newest = _without_owner_read(newest)
            fd = os.open(temp_path, os.O_RDONLY | os.O_NOFOLLOW)
            try:
                copy_member_attributes(fd, newest)
                staged = os.fstat(fd)
            finally:
                os.close(fd)
            yield StagedCacheCopy(temp_path, cache_path, source_virtual_path, replace_identity,
                                  staged, newest, version, evict)
        except BaseException as exc:
            # Whatever the copy wrote may have been counted by a rescan,
            # and a failure after the link leaves the sum unknown.
            with self._lock:
                self._size_dirty = True
            if bound is not None:
                # A transfer can fail before returning its descriptor evidence.
                self._note_fill_write_denial(replace_identity, *bound.source_stats)
            # A byte-reading open must retain a read denial observed in
            # source attributes even if a later step failed locally.
            if reads_bytes and (read_denied or (bound is not None and any(
                    _denies_read(fd_st) for fd_st in bound.source_stats))):
                self.note_fill_read_denial(errno.EACCES)
            elif bound is not None and bound.source_read_denial is not None:
                self.note_fill_read_denial(bound.source_read_denial)
            elif isinstance(exc, BulkCapacityTimeout):
                self.note_fill_errno(errno.EAGAIN)
            else:
                # The transfer's own errno, with ENOENT from a transfer
                # or a staging failure treated as I/O, never absence.
                self.note_fill_errno(
                    errno.EIO if isinstance(exc, FileNotFoundError)
                    else exc.errno if isinstance(exc, OSError) and exc.errno
                    else errno.EHOSTUNREACH if isinstance(exc, ConnectionError)
                    else errno.EIO)
            raise
        finally:
            with self._lock:
                if temp_path in self._whole_file_temps:
                    self._drop_whole_temp(temp_path)

    def publish_staged_cache_copy(self, copy: StagedCacheCopy, *, confirmed: Optional[list] = None,
                                 before_replace: Optional[Callable[[bool], bool]] = None) -> bool:
        """Publish from a live stage under the allocator and descriptor guards.

        The caller owns higher-level generation and repair checks. The optional
        callback runs inside the replacing inode's descriptor guard, before
        any checksum or location changes. A speculative caller must supply
        this guard so it can defer publication while buffered readers hold it.
        """
        if not copy.evict and before_replace is None:
            raise ValueError("a speculative replacement requires a publication guard")
        with self._lock:
            reserved = self._whole_file_temps.get(copy.path)
            staged = regular_file_stat(copy.path)
            if (reserved is None or staged is None or staged.st_dev != copy.stat.st_dev
                    or cache_identity(staged) != cache_identity(copy.stat)):
                raise OSError(errno.EAGAIN, "whole-copy stage changed before publication", copy.path)
            size = self._temp_data_bytes(copy.path)
            if copy.evict:
                def other_winner():
                    return self._whole_copy_has_winner(copy.cache_path, copy.replace_identity)

                if (size > reserved and not other_winner()
                        and self._admit_whole_copy(
                            lambda: self._fits_beyond_reservation(copy.path, size - reserved, size),
                            copy.cache_path, winner=other_winner) is False):
                    raise OSError(errno.ENOSPC, "insufficient cache space")
            elif not self._fits_speculative_copy(0, finishing=(copy.path, size)):
                raise OSError(errno.ENOSPC, "insufficient space for cache validation")
            try:
                return self._publish_whole_copy(copy, size, confirmed, before_replace)
            finally:
                self._drop_whole_temp(copy.path)

    def _publish_whole_copy(self, copy, size, confirmed, before_replace):
        """Install a measured, verified copy under the allocator lock."""
        cache_path, temp_path, source_virtual_path = copy.cache_path, copy.path, copy.source
        replace_identity = copy.replace_identity
        staged, newest, version = copy.stat, copy.member_stat, copy.version
        current = regular_file_stat(cache_path) if replace_identity is not None else None
        if current is not None and cache_identity(current) == replace_identity:
            # A refresh in place: the last good copy stayed named
            # until now and is replaced atomically by this verified
            # one (open descriptors keep the old inode). The new inode
            # carries its own CLEAN record (its size and mtime, no
            # checksum: the old version's never describes it) before
            # it is named, so a crash before the index row follows is
            # healed from it as CLEAN (heal_stale_clean), never read
            # as a lost local write.
            identity = (current.st_dev, current.st_ino)
            if self._inode_busy(identity):
                raise OSError(errno.EAGAIN, "cache inode is changing during refresh", cache_path)
            holders = self.refresh_descriptor_guard
            guard = self.replace_checksum_guard
            # A checksum writer can need the index lock, notably when the
            # in-memory index shares its checksum connection.
            with (guard(source_virtual_path) if guard else nullcontext()) as clear_checksums, \
                    self.state_manager.metadata_lock, \
                    (holders(identity) if holders else nullcontext(False)) as held:
                actual = regular_file_stat(cache_path)
                if (actual is None or actual.st_dev != current.st_dev
                        or cache_identity(actual) != cache_identity(current)):
                    raise OSError(errno.EAGAIN, "cache file changed during refresh", cache_path)
                if before_replace is not None and not before_replace(held):
                    return False
                row = self.state_manager.get_file_metadata(source_virtual_path)
                if row is not None:
                    # The record takes the staged file's own size and mtime.
                    write_cache_metadata(temp_path, dataclasses.replace(
                        row, checksum=None, sync_status=SyncStatus.CLEAN,
                    ), virtual_path=source_virtual_path)
                # Clear location evidence before naming the replacement.
                # An interruption can require rechecking the old copy,
                # but cannot pair its checksums with a same-stat new one.
                if clear_checksums is None:
                    self.state_manager.delete_member_checksums([source_virtual_path])
                else:
                    clear_checksums()
                self.state_manager.clear_location_checksums(source_virtual_path)
                pin = None
                if held and identity not in self._retired_refresh_links:
                    # The cache root keeps the link outside movable virtual
                    # directories. Startup removes it with the other partials.
                    pin = self.cache_root / (
                        f"{RETIRED_REFRESH_PREFIX}{secrets.token_hex(8)}{PARTIAL_SUFFIX}")
                    os.link(cache_path, pin, follow_symlinks=False)
                try:
                    os.replace(temp_path, cache_path)
                except BaseException:
                    if pin is not None:
                        self._unlink_retired_refresh(pin, current)
                    raise
                if pin is not None:
                    self._retired_refresh_links[identity] = pin
            self._fill_errno.installed = cache_identity(staged)
            if self.unlinked_inode:
                self.unlinked_inode(current)
            # The replaced inode might still be named, held by a stream,
            # or gone. Reconcile with the existing inode-deduplicating scan.
            self._size_dirty = True
            self.note_evictable_change()
            if version == MemberVersion.AGREED and newest is not None and confirmed is not None:
                confirmed.append(newest)
            return True
        if replace_identity is not None:
            if current is not None:
                return False  # changed since the check: that copy stays
            raise OSError(errno.EAGAIN, "cache file no longer matches refresh", cache_path)
        try:
            os.link(temp_path, cache_path)
        except FileExistsError:
            if not (cache_path.is_file() and not cache_path.is_symlink()):
                raise
            return False
        self._fill_errno.installed = cache_identity(staged)
        self._current_size_bytes += size
        self.note_evictable_change()
        if version == MemberVersion.AGREED and newest is not None and confirmed is not None:
            confirmed.append(newest)
        return True

    def _unlink_retired_refresh(self, pin: Path, st: os.stat_result) -> None:
        """Unlink under the allocator lock and retire any now-nameless witness."""
        try:
            pin.unlink(missing_ok=True)
        except OSError:
            logger.exception("could not remove retired cache link %s", pin)
            return  # The tree still charges the link; startup can retry.
        if self.unlinked_inode:
            self.unlinked_inode(st)
        self._size_dirty = True

    def release_replaced_inode(self, st: os.stat_result) -> None:
        """Settle the retired name after the closing reader releases its fd."""
        identity = (st.st_dev, st.st_ino)
        if identity not in self._retired_refresh_links:
            return
        guard = self.refresh_descriptor_guard
        assert guard is not None
        with self._lock, guard(identity) as held:
            if not held:
                pin = self._retired_refresh_links.pop(identity, None)
                if pin is not None:
                    self._unlink_retired_refresh(pin, st)
                    self.note_evictable_change()

    def clear_retired_refreshes(self) -> None:
        """Drop retired names after the FUSE handlers and readers are gone."""
        with self._lock:
            for pin in self._retired_refresh_links.values():
                st = regular_file_stat(pin)
                if st is not None:
                    self._unlink_retired_refresh(pin, st)
            self._retired_refresh_links.clear()

    def _fits_beyond_reservation(self, temp_path: Path, excess: int, size: int) -> bool:
        """Make room for a finished copy's `excess` bytes past its reservation.

        Caller holds the lock with the temp file still reserved, and the
        shortfall counts the copy at `size`, its measured data bytes (what
        the total will charge), not its allocation. Only the part of that
        shortfall the excess accounts for is evicted for: what other writers
        overspent is not this copy's to free.
        """
        if size > self.max_size_bytes or self._withheld():
            return False
        pending = self._admit_pending() if self._in_flight else 0
        if pending is None:
            self._refused_for_allowance = True  # settles with the write
            return False
        finishing = (temp_path, size)
        if not pending:
            return self._free_space(min(excess, self.get_free_space_needed(0, finishing=finishing)))
        return self._admit_beside_pending(
            pending, lambda: self.get_free_space_needed(pending, finishing=finishing),
            eviction_limit=excess,
        )

    def _drop_whole_temp(self, path: Path):
        """Release the temp reservation under the cache lock."""
        try:
            path.unlink(missing_ok=True)
        except OSError:
            self._size_dirty = True
        finally:
            del self._whole_file_temps[path]

    def mark_accessed(self, virtual_path: str, *, accessed_at: Optional[float] = None):
        """Mark a file as accessed (update LRU)"""
        self.state_manager.update_access_time(virtual_path, accessed_at=accessed_at)

    def mark_file_dirty(self, virtual_path: str, cache_path: Path) -> Optional[int]:
        """Record a modification of a cached file: DIRTY, its size and mtime, a new generation.

        One UPDATE on the index row, so a sync in flight for the old content
        sees the generation move and does not report it as synced. The stat,
        the update and the mirror of the row into the cache file's metadata
        xattr run under the index lock, so concurrent writers record their
        stats in update order and mirror their rows in the same order.
        The path's listing attributes are forgotten first: they describe the
        member copy, which no longer matches. A listing in flight is still
        published (removing=False; see NamespaceService.forget_listed_attrs).
        Returns the new generation, or
        None when the path has no row.
        """
        with self.state_manager.metadata_lock:
            if self.forget_listed_attrs:
                self.forget_listed_attrs(virtual_path, removing=False)
            generation = self.state_manager.mark_dirty_from_cache_file(virtual_path, cache_path)
            if generation is None:
                return None
            metadata = self.state_manager.get_file_metadata(virtual_path)
            if metadata:
                self.sync_cache_metadata(virtual_path, metadata, cache_path=cache_path)
        return generation

    def _evict_if_still_clean(
        self, virtual_path: str, cache_path: Path, *, recomputable: Optional[bool] = False,
        dry_run: bool = False, selected_access: Optional[float] = None,
        victims: Optional[List[_EvictionVictim]] = None, descriptors_guarded: bool = False,
    ) -> Optional[int]:
        """Reclaim cache bytes if the row is still CLEAN and describes the file.

        Recheck after selection under the index lock, which mark_file_dirty
        also takes. A stale CLEAN is marked and kept: a file is stale when
        its live size or mtime differs from the stat in its row or in its
        metadata xattr (CacheMetadataRecord.is_stale_for), whatever status
        either records. A file whose xattr cannot be read or parsed is kept
        unmarked: nothing vouches for it. One without the xattr (a mirror
        that was never possible, such as on a read-only copy) has only its
        row to go by.
        Hold descriptor_guard across the stat and the unlink or truncation
        so a descriptor cannot be registered in between. Forget listing
        attributes before changing the cache inode. Lock order is cache,
        access, index, then descriptor. Return the bytes freed, or None
        when recency alone deferred reclamation.
        """
        with self.state_manager.eviction_metadata(virtual_path) as candidate:
            if candidate is None:
                return 0
            row, last_access = candidate
            if row.sync_status != SyncStatus.CLEAN or row.link_target is not None:
                return 0
            if recomputable is not None and row.recomputable != recomputable:
                return 0
            truncate = recomputable is True
            if truncate and not row.recompute_cmd:
                return 0
            if recomputable is None and not any(
                not location.is_cached for location in self.state_manager.get_file_locations(virtual_path)
            ):
                # Pressure eviction reclaims only a copy a member is recorded
                # to hold, so the next open can fetch it again. A CLEAN row
                # alone is not that evidence (a status published without a
                # location, a rebuilt index), and the cache cannot recreate
                # a recompute-only placeholder on demand yet.
                return 0
            # A member that missed a rename may hold these bytes only under
            # the old name: the cached copy stays until the repair is resolved.
            if self.member_repairs.covers(virtual_path) or self.member_repairs.kept_inode(cache_path):
                return 0
            guard = (self.descriptor_guard(virtual_path)
                     if self.descriptor_guard and not descriptors_guarded else nullcontext(False))
            with guard as is_open:
                if is_open:
                    return 0
                st = regular_file_stat(cache_path)
                if st is None:
                    return 0
                identity = (st.st_dev, st.st_ino)
                if identity in self._held_identities() or self._inode_busy(identity):
                    # A streaming descriptor holds the inode (a readerless
                    # fill installed before its session closed, which no
                    # FUSE descriptor pins): unlinking the name would
                    # reclaim nothing yet. close_streaming_fd notes the
                    # change, so the next allocation can take it. Or a
                    # direct change is in flight: it measured the inode
                    # before and charges its delta after.
                    return 0
                try:
                    stale = self.clean_row_has_local_change(
                        row, cache_path, st.st_size, st.st_mtime, repair=not descriptors_guarded,
                    )
                    record = read_cache_metadata(cache_path)
                    stale = stale or (record is not None and record.is_stale_for(st.st_size, st.st_mtime))
                except (OSError, ValueError, TypeError, KeyError):
                    return 0
                if not stale:
                    if st.st_size == 0:
                        return 0
                    if st.st_nlink > 1 and not truncate:
                        return 0  # unlinking one alias cannot reclaim its blocks
                    if st.st_blocks == 0:
                        return 0
                    if selected_access is not None and last_access > selected_access:
                        return None
                    freed = self._path_data_bytes(cache_path, st)
                    if dry_run:
                        if victims is not None and freed:
                            victims.append(_EvictionVictim(virtual_path, selected_access, identity, freed))
                        return freed
                    if freed == 0:
                        return 0
                    if truncate:
                        if self.forget_listed_attrs:
                            self.forget_listed_attrs(virtual_path)
                        truncated = self._truncate_recomputable(cache_path, st)
                        if truncated is None:
                            return 0
                    else:
                        self._unlink_eviction_victim(virtual_path, cache_path, st=st)
            if stale:
                # Batch revalidation only rejects the plan. A normal scan
                # publishes the verified dirty transition, even in a dry run.
                if not descriptors_guarded:
                    self.mark_file_dirty(virtual_path, cache_path)
                return 0
            if truncate:
                self._current_size_bytes = max(0, self._current_size_bytes - freed)
                row.size = 0
                row.checksum = None
                row.last_modified = truncated.st_mtime
                self.store_file_metadata(row, cache_path=cache_path)
            else:
                self._record_eviction(virtual_path, cache_path, freed)
            return freed

    def _unlink_eviction_victim(
        self, virtual_path: str, cache_path: Path, *, st: Optional[os.stat_result] = None,
    ):
        if self.unlinked_inode is not None and st is None:
            st = os.lstat(cache_path)
        if self.forget_listed_attrs:
            self.forget_listed_attrs(virtual_path)
        cache_path.unlink()
        if self.unlinked_inode is not None:
            self.unlinked_inode(st)

    def _record_eviction(self, virtual_path: str, cache_path: Path, freed: int):
        self._current_size_bytes = max(0, self._current_size_bytes - freed)
        self.state_manager.remove_file_location(virtual_path, "cache")
        self._note_cache_absent([(virtual_path, cache_path)])

    def _note_cache_absent(self, entries: List[Tuple[str, Path]]):
        """Drop paths with no cache file from later eviction scans until their rows are written.

        Each path was stat'ed missing before this. The marks go in before
        a second stat: bytes placed after that stat are followed by a row
        write, whose trigger clears the mark (state.py, _init_db), and
        bytes placed before it are seen here and the mark withdrawn. No
        path writes the row before it places the bytes, and the access
        batch's UPDATE counts as a row write: that is what re-admits a
        recompute, which writes no row itself. So a mark can only hide a
        file the cache does not hold.
        """
        self.state_manager.mark_cache_absent(path for path, _ in entries)
        present = [path for path, cache_path in entries if regular_file_stat(cache_path) is not None]
        if present:
            self.state_manager.clear_cache_absent(present)

    @staticmethod
    def _truncate_recomputable(cache_path: Path, st: os.stat_result) -> Optional[os.stat_result]:
        """Keep reconstruction xattrs on the inode selected for eviction."""
        fd = os.open(cache_path, os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns) != (
                st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns,
            ):
                return None
            os.ftruncate(fd, 0)
            return os.fstat(fd)
        finally:
            os.close(fd)

    @staticmethod
    def clean_record_for(cache_path: Path, stat_size: int, stat_mtime: float):
        """The file's own metadata record, if it says CLEAN for exactly this stat.

        A refresh in place names a verified copy carrying such a record
        (fetch_into_cache); a write records DIRTY, and a change behind the
        mount leaves a record for another stat.
        """
        try:
            record = read_cache_metadata(cache_path)
        except ValueError as exc:
            raise OSError(errno.EIO, "could not read cache recovery evidence", cache_path) from exc
        if (record is None or record.sync_status != SyncStatus.CLEAN
                or record.is_stale_for(stat_size, stat_mtime)):
            return None
        return record

    def clean_row_has_local_change(self, row: FileMetadata, cache_path: Path,
                                   size: int, mtime: float, *, repair: bool = True) -> bool:
        """Check a CLEAN row against the inode, repairing a verified replacement.

        The caller holds the row lock from reading the row through repair,
        and protects the stat and pathname through unlink if discarding it.
        A repair error leaves the inode available as recovery evidence.
        Return conservatively true if a guarded eviction check cannot repair.
        """
        stale = size != row.size or mtime != row.last_modified
        if not stale and not row.checksum:
            return False
        record = self.clean_record_for(cache_path, size, mtime)
        # An equal-stat replacement has its own CLEAN record without the
        # old row's checksum.
        if record is None or (not stale and record.checksum is not None):
            return stale

        if not repair:
            return True

        virtual_path = row.virtual_path
        try:
            # The publication already fenced in-process checksum writers
            # before it named this inode. Recovery may run under the DB and
            # access locks, so it clears persisted evidence without taking
            # the checksum lock (whose writers acquire the DB lock).
            self.state_manager.delete_member_checksums([virtual_path])
            self.state_manager.clear_location_checksums(virtual_path)
            # The old row checksum is what makes equal-stat repair detectable.
            repaired = self.state_manager.record_cached_stat(
                virtual_path, row.dirty_generation, size=size, last_modified=mtime,
                clear_checksum=True)
        except sqlite3.Error as exc:
            raise OSError(errno.EIO, "could not repair refreshed cache row", cache_path) from exc
        if not repaired:
            raise OSError(errno.EIO, "refreshed cache row changed before repair", cache_path)
        return False

    def heal_stale_clean(
        self,
        virtual_path: str,
        cache_path: Path,
        *,
        stat_size: Optional[int] = None,
        stat_mtime: Optional[float] = None,
    ) -> bool:
        """Repair a CLEAN row that may describe a previous cache version.

        The row's size and mtime are the stat recorded by the last
        mark_file_dirty (or the last fetch). A CLEAN row whose stat differs
        from the file means a write landed and its row update was lost (a
        crash between the two), or something wrote to the cache directory
        behind the mount; in that second case a sync may publish CLEAN for
        a half-written file and the next open heals it again. One row read
        and one lstat, unless the caller passes a stat it already has; the
        common case, no difference, takes no lock.

        A difference is confirmed under the index lock with a fresh row
        and a fresh lstat before anything is marked. Without that, a row
        read before a recomputable eviction and a stat taken after it would
        look like a lost write: the eviction truncates the file and then
        stores size 0, and mark_file_dirty would record the truncated
        placeholder as DIRTY and sync an empty file over the members. The
        eviction truncates and stores in one section under the index lock,
        so the recheck sees both or neither. Returns True when the file was
        marked.
        """
        with self.state_manager.metadata_lock:
            row = self.state_manager.get_file_metadata(virtual_path)
            if row is None or row.sync_status != SyncStatus.CLEAN:
                return False
            if stat_size != row.size or stat_mtime != row.last_modified or row.checksum:
                st = regular_file_stat(cache_path)
                if st is None:
                    return False
                stat_size, stat_mtime = st.st_size, st.st_mtime
            if self.clean_row_has_local_change(row, cache_path, stat_size, stat_mtime):
                return self.mark_file_dirty(virtual_path, cache_path) is not None
            return False

    def store_file_metadata(
        self,
        metadata: FileMetadata,
        *,
        cache_path: Optional[Path] = None,
    ) -> Optional[FileMetadata]:
        """Store a metadata snapshot and mirror the row as stored into the xattr.

        set_file_metadata keeps content columns a write recorded after the
        snapshot was read, so the xattr is written from a re-read of the row,
        never from the caller's object, and the write, re-read and mirror are
        one critical section under the index lock so no other writer's
        mirror can land between them. Returns the stored row.
        """
        with self.state_manager.metadata_lock:
            self.state_manager.set_file_metadata(metadata)
            stored = self.state_manager.get_file_metadata(metadata.virtual_path)
            if stored is not None:
                self.sync_cache_metadata(metadata.virtual_path, stored, cache_path=cache_path)
        return stored

    def sync_cache_metadata(
        self,
        virtual_path: str,
        metadata: FileMetadata,
        *,
        cache_path: Optional[Path] = None,
    ) -> bool:
        """Mirror file metadata into the cache file xattr when the cache entry exists."""
        target_path = cache_path or self.get_cache_path(virtual_path)
        if regular_file_stat(target_path) is None:
            return False

        try:
            write_cache_metadata(target_path, metadata, virtual_path=virtual_path)
            return True
        except OSError:
            return False

    def flush_file(self, virtual_path: str):
        """Flush a cached file to ensure writes are synced"""
        cache_path = self.get_cache_path(virtual_path)
        if regular_file_stat(cache_path) is not None:
            try:
                # Open and sync file
                with open(cache_path, 'rb') as f:
                    os.fsync(f.fileno())
            except OSError:
                pass

    def create_cached_file(self, virtual_path: str) -> Path:
        """
        Create a new file in cache

        Args:
            virtual_path: Virtual path of file

        Returns:
            Path to created cache file
        """
        with self._lock:
            cache_path = self.get_cache_path(virtual_path)
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                cache_path.touch(exist_ok=False)
            except FileExistsError:
                # A stream may have promoted a prefix just now. Leave its
                # stat intact until the caller can check under the index lock.
                pass

            # Mark as accessed
            self.mark_accessed(virtual_path)

            return cache_path

    def delete_cached_file(self, virtual_path: str):
        """Delete a file from cache"""
        with self._lock:
            cache_path = self.get_cache_path(virtual_path)
            if os.path.lexists(cache_path):
                try:
                    # A link is removed, not followed; it was never counted.
                    st = regular_file_stat(cache_path)
                    # An inode a streaming descriptor holds is charged
                    # through it; close_streaming_fd refunds it.
                    held = st is not None and (st.st_dev, st.st_ino) in self._held_identities()
                    file_size = 0
                    if st is not None and not held:
                        file_size = self._path_data_bytes(cache_path, st)
                    cache_path.unlink()
                    if st is not None and st.st_nlink > 1 and not held:
                        self._size_dirty = True
                    else:
                        self._current_size_bytes = max(0, self._current_size_bytes - file_size)
                except OSError as e:
                    self._size_dirty = True
                    print(f"Warning: Failed to delete cache file {virtual_path}: {e}")

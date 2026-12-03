"""
Local cache manager with LRU eviction

Manages the local cache of files from remote backing filesystems.
Files are cached on first access and evicted using LRU when space is needed.
"""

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
from contextlib import contextmanager, nullcontext
from enum import Enum
from typing import Callable, ContextManager, Optional, List, Set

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


class NewFileReservation:
    """A new file's charge: its size, and the inode a scan must not count."""

    __slots__ = ("size", "inode")

    def __init__(self, size: int, inode):
        self.size = size
        self.inode = inode  # (st_dev, st_ino)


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
        self.replace_checksum_guard: Optional[Callable[[str], ContextManager]] = None
        # Set by StorageFS: a context manager that try-acquires the outer
        # locks of a canonical path (storage/locks.py) and yields whether it
        # got them. Eviction runs under self._lock, inside those locks'
        # order, so it never waits for one: a path another thread's open,
        # rename or upload holds is skipped (the locks are reentrant, so a
        # path the evicting thread holds itself is not). None (no
        # StorageFS) means no contention.
        self.path_guard: Optional[Callable[[str], ContextManager[bool]]] = None
        # Set by StreamingReadManager: frees cache space held by readerless
        # streaming fills (sparse partials with no index row, so eviction
        # cannot see them) for a whole-file fill whose eviction fell short.
        # Takes a byte count; True means the caller should ask again.
        # cache_file_result calls it without self._lock: it takes the
        # streaming registry and session locks, and the streaming paths
        # take self._lock inside those, never the other way.
        # None (no streaming manager: tests, CLI tools) means nothing to free.
        self.reclaim_space: Optional[Callable[[int], bool]] = None
        self.state_manager = state_manager
        self.bulk_cold_copies = bulk_cold_copies
        self.max_size_bytes = max_size_bytes
        self._lock = threading.RLock()
        # Per thread: why the last fill this thread ran was not installed,
        # when it was not a plain failure (take_fill_errno).
        self._fill_errno = threading.local()
        # Bytes promised to fetches in flight (cache_file): counted against
        # max_size_bytes so concurrent fetches cannot each see the same free
        # space. Under _lock.
        self._reserved_bytes = 0
        # Reservations for new files (reserve_new_file), each charging one
        # inode; the scan skips that inode under any name, so each new file
        # is charged once. Added and removed under _lock.
        self._new_file_reservations: Set["NewFileReservation"] = set()
        # Bumped by every rescan; a fetch that sees it move knows the scan
        # may have counted its temp file (see _replace_into_cache).
        self._scan_count = 0

        # Ensure cache root exists
        self.cache_root.mkdir(parents=True, exist_ok=True)
        self._current_size_bytes = self._scan_total_cache_size()
        self._size_dirty = False

    def _scan_total_cache_size(self) -> int:
        """Calculate total size of cache in bytes by scanning the filesystem.

        Counts regular files only, by lstat: a symlink in the cache tree is
        not a cached copy, and following it would charge its target's size
        (anything on the host) against a cache that can never evict it.
        """
        total = 0
        # Stable during the scan: the caller holds _lock.
        reserved = {reservation.inode for reservation in self._new_file_reservations}
        for root, dirs, files in os.walk(self.cache_root):
            for name in files:
                st = regular_file_stat(Path(root) / name)
                if st is not None and (st.st_dev, st.st_ino) in reserved:
                    continue
                if st is not None:
                    total += st.st_size
        return total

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
            self._scan_count += 1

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
        """Calculate total size of cache in bytes"""
        with self._lock:
            self._ensure_size_current_locked()
            return self._current_size_bytes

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

    def get_free_space_needed(self, required_bytes: int) -> int:
        """
        Calculate how much space needs to be freed

        Returns:
            Bytes to free (0 if enough space available)
        """
        with self._lock:
            self._ensure_size_current_locked()
            available = self.max_size_bytes - self._current_size_bytes - self._reserved_bytes

        if available >= required_bytes:
            return 0

        return required_bytes - available

    def _path_guard(self, virtual_path: str) -> ContextManager[bool]:
        return self.path_guard(virtual_path) if self.path_guard else nullcontext(True)

    def evict_lru_files(self, bytes_needed: int) -> bool:
        """
        Evict least recently used files to free space

        Only evicts files that are:
        - Clean (fully synced)
        - Not recomputable (those handled separately)

        Args:
            bytes_needed: Amount of space to free in bytes

        Returns:
            True if enough space was freed, False otherwise
        """
        with self._lock:
            freed = 0
            lru_files = self.state_manager.get_lru_files(limit=1000)

            for metadata in lru_files:
                if freed >= bytes_needed:
                    break

                # Skip files that aren't clean
                if metadata.sync_status != SyncStatus.CLEAN:
                    continue

                # Skip recomputable files (handled separately)
                if metadata.recomputable:
                    continue

                # Evict this file
                cache_path = self.get_cache_path(metadata.virtual_path)
                with self._path_guard(metadata.virtual_path) as free:
                    if not free or regular_file_stat(cache_path) is None:
                        continue
                    try:
                        freed += self._evict_if_still_clean(metadata.virtual_path, cache_path)
                    except OSError as e:
                        print(f"Warning: Failed to evict {metadata.virtual_path}: {e}")

            return freed >= bytes_needed

    def evict_recomputable_files(self, bytes_needed: int) -> bool:
        """
        Evict recomputable files to free space

        Args:
            bytes_needed: Amount of space to free in bytes

        Returns:
            True if enough space was freed, False otherwise
        """
        with self._lock:
            freed = 0
            recomputable = self.state_manager.get_recomputable_files()

            for metadata in recomputable:
                if freed >= bytes_needed:
                    break

                cache_path = self.get_cache_path(metadata.virtual_path)
                with self._path_guard(metadata.virtual_path) as free:
                    st = regular_file_stat(cache_path) if free else None
                    if st is None:
                        # Gone, or not a regular file: never truncate
                        # through a link.
                        continue
                    try:
                        # Truncate in place to preserve xattrs; O_NOFOLLOW
                        # and the fstat refuse a link, or any other file,
                        # swapped in after the lstat.
                        fd = os.open(cache_path, os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                        try:
                            opened = os.fstat(fd)
                            if (opened.st_dev, opened.st_ino) != (st.st_dev, st.st_ino):
                                continue
                            st = opened
                            os.ftruncate(fd, 0)
                        finally:
                            os.close(fd)
                        file_size = st.st_size
                        freed += file_size
                        self._current_size_bytes = max(0, self._current_size_bytes - file_size)

                        # Update metadata to show file needs recomputation
                        metadata.size = 0
                        metadata.checksum = None
                        self.store_file_metadata(metadata, cache_path=cache_path)

                    except OSError as e:
                        print(f"Warning: Failed to evict recomputable {metadata.virtual_path}: {e}")

            return freed >= bytes_needed

    def ensure_space(self, bytes_needed: int) -> bool:
        """
        Ensure enough cache space is available

        Attempts eviction in this order:
        1. LRU non-recomputable files
        2. Recomputable files (smallest first)

        Args:
            bytes_needed: Amount of space needed in bytes

        Returns:
            True if space was made available, False if insufficient space
        """
        space_needed = self.get_free_space_needed(bytes_needed)

        if space_needed <= 0:
            return True  # Already have enough space

        # Try evicting LRU files first
        if self.evict_lru_files(space_needed):
            return True

        # Try evicting recomputable files
        if self.evict_recomputable_files(space_needed):
            return True

        # Could not free enough space
        return False

    @contextmanager
    def admit_streaming_partial(self, file_size: int):
        """Charge the new sparse file's apparent size before another open can allocate.

        Yields whether it fits. The caller creates the file inside the block
        and, once it exists, charges it with reserve_new_file until it is at
        its final name (see there).
        """
        with self._lock:
            admitted = self.ensure_space(file_size)
            try:
                yield admitted
            finally:
                if admitted:
                    self._size_dirty = True

    def reserve_new_file(self, size: int, st: os.stat_result) -> "NewFileReservation":
        """Charge a new file (st: its stat) as a reservation instead of by name.

        For a file renamed outside this lock (a streaming partial at
        registration): a scan in between could see the old name, the new
        one, or neither. While reserved, the scan skips the file's inode
        under whatever name it finds it, so it is charged exactly once, by
        the reservation. Another file at the rename target is a different
        inode and stays charged until the rename replaces it.
        release_new_file ends the reservation.
        """
        reservation = NewFileReservation(size, (st.st_dev, st.st_ino))
        with self._lock:
            self._reserved_bytes += size
            self._new_file_reservations.add(reservation)
        return reservation

    def release_new_file(self, reservation: "NewFileReservation"):
        """End a reserve_new_file: the scan counts the file by name again."""
        with self._lock:
            self._new_file_reservations.discard(reservation)
            self._reserved_bytes -= reservation.size
            self._size_dirty = True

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
            if enforce_read_denial and _denies_read(member_stat):
                self.note_fill_read_denial(errno.EACCES)
                return CacheFetch.FAILED
            file_size = getattr(member_stat, "st_size", None)
            if file_size is None:
                file_size = backend.get_size(source_virtual_path)

        for attempt in range(2):
            with self._lock:
                if self.ensure_space(file_size):
                    self._reserved_bytes += file_size
                    break
            # Outside self._lock (see reclaim_space), and once: what it
            # frees can be taken by another fill before the retry.
            reclaim = self.reclaim_space
            if attempt or reclaim is None or not reclaim(file_size):
                print(f"Warning: Insufficient cache space for {virtual_path}")
                self.note_fill_errno(errno.ENOSPC)
                return CacheFetch.FAILED
        try:
            installed = self.fetch_into_cache(
                backend, source_virtual_path, self.get_cache_path(virtual_path), member_stat,
                confirmed=confirmed, reserved=file_size,
                replace_identity=replace_identity, reads_bytes=enforce_read_denial,
            )
            self.state_manager.update_access_time(virtual_path)
            return CacheFetch.INSTALLED if installed else CacheFetch.ALREADY_CACHED
        except (BulkCapacityCancelled, BulkCapacityTimeout):
            raise
        except Exception as e:
            print(f"Error caching {virtual_path} from {backend.name}: {e}")
            return CacheFetch.FAILED
        finally:
            with self._lock:
                self._reserved_bytes -= file_size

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

    def take_fill_errno(self) -> Optional[int]:
        """The errno this thread's last failed fill reported, once (cleared,
        with the associated provenance and installation notes)."""
        code = getattr(self._fill_errno, "code", None)
        self._fill_errno.code = None
        self._fill_errno.absent = False
        self._fill_errno.read_denied = False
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

    def _reserve_more(self, nbytes: int) -> bool:
        """Reserve nbytes more for a fill in progress, if there is room."""
        with self._lock:
            if not self.ensure_space(nbytes):
                return False
            self._reserved_bytes += nbytes
            return True

    def fetch_into_cache(self, backend: Backend, source_virtual_path: str, cache_path: Path,
                         member_stat=None, *, confirmed: Optional[list] = None,
                         reserved: Optional[int] = None,
                         replace_identity: Optional[tuple] = None,
                         reads_bytes: bool = True) -> bool:
        """Copy a member file to cache_path through a temp file beside it.

        The copy runs without the cache lock into a fresh name that ends in
        PARTIAL_SUFFIX, so listings hide it and the startup sweep removes
        it after a crash. It is then hard-linked to cache_path, which fails
        if anything is there already: a concurrent fetch that installed
        first, a create, or a copy a writer has since changed is never
        replaced, and the existing inode keeps its bytes and xattrs. The
        link and the size accounting run under the lock. The cache
        filesystem must support hard links (it must support xattrs anyway).
        Space is reserved by the caller (cache_file_result: reserved bytes);
        a retry for a confirmed larger version reserves the difference
        first (_reserve_more) and fails the fill if it cannot.

        Returns True when this copy was installed, False when a file was
        already there and this copy was discarded. When installed, a given
        confirmed list gets the stat the transfer was confirmed against
        (cache_metadata.confirm_member_stat), if it was. Raises what the copy or
        the link raised (FileExistsError when something other than a
        regular file is there), with the temp file removed.
        """
        temp_path = cache_path.parent / f".{secrets.token_hex(8)}{PARTIAL_SUFFIX}"
        with self._lock:
            scans = self._scan_count
        extra_reserved = 0
        bound = None
        read_denied = _denies_read(member_stat)
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            token_seen = has_version_token(member_stat)
            for attempt in range(2):
                # Any stat of this attempt (the one whose bytes may be
                # installed) that withheld owner read: the denial stands,
                # whatever a later stat of the attempt (or none) reports.
                bound = None
                read_denied = _denies_read(member_stat)
                if attempt:
                    temp_path.unlink(missing_ok=True)
                # The reservation is the copy's bound (CTO-208-BOUNDED): one
                # open of the source, at most that many bytes, one probe read
                # for growth. A member that cannot bound its copy gives no
                # capped fill at all.
                cap = None if reserved is None else reserved + extra_reserved
                if cap is not None and not getattr(backend, "supports_bounded_copy", False):
                    self._fill_errno.code = errno.EAGAIN
                    raise OSError(errno.EAGAIN, f"{backend.name} cannot bound a copy of "
                                  f"{source_virtual_path}", source_virtual_path)
                with bulk_request() if self.bulk_cold_copies else nullcontext(), \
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
                read_denied = read_denied or any(_denies_read(fd_st) for fd_st in fd_stats)
                try:
                    newest, version = confirm_member_stat(
                        backend, source_virtual_path, member_stat, st.st_size, budget,
                        full_fill=True)
                    token_seen = token_seen or has_version_token(newest)
                    read_denied = read_denied or _denies_read(newest)
                    if version == MemberVersion.UNCONFIRMED and budget.remaining:
                        newest, version = confirm_member_stat(
                            backend, source_virtual_path, member_stat, st.st_size, budget,
                            full_fill=True)
                        token_seen = token_seen or has_version_token(newest)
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
                # The retry's cap: the larger of this fill's cap and the
                # newer stat's size; only the difference is reserved more.
                more = (max(0, newest.st_size - (reserved + extra_reserved))
                        if reserved is not None else 0)
                if more:
                    if not self._reserve_more(more):
                        print(f"Warning: Insufficient cache space for {source_virtual_path}")
                        self._fill_errno.code = errno.ENOSPC
                        raise OSError(errno.ENOSPC, "insufficient cache space for the "
                                      "member's larger version", source_virtual_path)
                    extra_reserved += more
            if fill_action(version) != FillAction.INSTALL:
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
            with self._lock:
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
                    row = self.state_manager.get_file_metadata(source_virtual_path)
                    if row is not None:
                        # The record takes the staged file's own size and mtime.
                        write_cache_metadata(temp_path, dataclasses.replace(
                            row, checksum=None, sync_status=SyncStatus.CLEAN,
                        ), virtual_path=source_virtual_path)
                    # Clear location evidence before naming the replacement.
                    # An interruption can require rechecking the old copy,
                    # but cannot pair its checksums with a same-stat new one.
                    self.state_manager.clear_location_checksums(source_virtual_path)
                    guard = self.replace_checksum_guard
                    with guard(source_virtual_path) if guard else nullcontext():
                        if guard is None:
                            self.state_manager.delete_member_checksums([source_virtual_path])
                        os.replace(temp_path, cache_path)
                    self._fill_errno.installed = cache_identity(staged)
                    if self.unlinked_inode:
                        self.unlinked_inode(current)
                    self._current_size_bytes += staged.st_size - current.st_size
                    if version == MemberVersion.AGREED and newest is not None and confirmed is not None:
                        confirmed.append(newest)
                    return True
                if current is not None:
                    return False  # changed since the check: that copy stays
                try:
                    os.link(temp_path, cache_path)
                except FileExistsError:
                    if not (cache_path.is_file() and not cache_path.is_symlink()):
                        raise
                    return False
                self._fill_errno.installed = cache_identity(staged)
                self._current_size_bytes += staged.st_size
            if version == MemberVersion.AGREED and newest is not None and confirmed is not None:
                confirmed.append(newest)
            return True
        except BaseException as exc:
            # Whatever the copy wrote may have been counted by a rescan,
            # and a failure after the link leaves the sum unknown.
            with self._lock:
                self._size_dirty = True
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
            if extra_reserved:
                with self._lock:
                    self._reserved_bytes -= extra_reserved
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                with self._lock:
                    self._size_dirty = True
            with self._lock:
                if self._scan_count != scans:
                    # A rescan during the copy may have counted the temp
                    # file as well as the linked copy.
                    self._size_dirty = True

    def mark_accessed(self, virtual_path: str):
        """Mark a file as accessed (update LRU)"""
        self.state_manager.update_access_time(virtual_path)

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

    def _evict_if_still_clean(self, virtual_path: str, cache_path: Path) -> int:
        """Unlink a cached file if its row is still CLEAN and describes the file.

        The LRU list was read earlier; by now a write or the post-crash
        sweep may have made the row DIRTY, or a write's row update may have
        been lost (a CLEAN row older than the file). Both mean the file is
        the only copy of something. The re-check and the unlink are one
        critical section under the index lock, which every mark_file_dirty
        also takes, so no write can be recorded between them. The stat and
        the unlink also sit inside descriptor_guard, which holds the
        descriptor table lock: a path with an open descriptor is skipped,
        and none can be opened on the file before the unlink (open() takes
        the same lock across its os.open and registration), since bytes
        written through one after the stat would die with the unlinked
        inode. A stale CLEAN is marked and kept unless the inode carries
        a verified replacement's CLEAN record. Repair the row and checksums
        under both guards before unlinking that evidence. Forget the path's
        listing attributes before unlinking (forget_listed_attrs). Lock
        order: the caller's
        self._lock, the index lock, then the descriptor lock; nothing under
        the descriptor lock takes the other two. Returns the bytes freed.
        """
        with self.state_manager.metadata_lock:
            row = self.state_manager.get_file_metadata(virtual_path)
            if row is None or row.sync_status != SyncStatus.CLEAN:
                return 0
            # A member that missed a rename may hold these bytes only under
            # the old name: the cached copy stays until the repair is resolved.
            if self.member_repairs.covers(virtual_path):
                return 0
            guard = self.descriptor_guard(virtual_path) if self.descriptor_guard else nullcontext(False)
            with guard as is_open:
                if is_open:
                    return 0
                st = os.lstat(str(cache_path))
                local_change = self.clean_row_has_local_change(
                    row, cache_path, st.st_size, st.st_mtime)
                if not local_change:
                    if self.forget_listed_attrs:
                        self.forget_listed_attrs(virtual_path)
                    cache_path.unlink()
                    if self.unlinked_inode:
                        self.unlinked_inode(st)
            if local_change:
                self.mark_file_dirty(virtual_path, cache_path)
                return 0
            self._current_size_bytes = max(0, self._current_size_bytes - st.st_size)
            self.state_manager.remove_file_location(virtual_path, "cache")
            return st.st_size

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
                                   size: int, mtime: float) -> bool:
        """Check a CLEAN row against the inode, repairing a verified replacement.

        The caller holds the row lock from reading the row through repair,
        and protects the stat and pathname through unlink if discarding it.
        A repair error leaves the inode available as recovery evidence.
        """
        stale = size != row.size or mtime != row.last_modified
        if not stale and not row.checksum:
            return False
        record = self.clean_record_for(cache_path, size, mtime)
        # An equal-stat replacement has its own CLEAN record without the
        # old row's checksum.
        if record is None or (not stale and record.checksum is not None):
            return stale

        virtual_path = row.virtual_path
        guard = self.replace_checksum_guard
        try:
            with guard(virtual_path) if guard else nullcontext():
                if guard is None:
                    self.state_manager.delete_member_checksums([virtual_path])
                self.state_manager.clear_location_checksums(virtual_path)
                # Reset the old row checksum last: it is what makes an
                # interrupted equal-stat repair detectable on the next try.
                repaired = self.state_manager.record_cached_stat(
                    virtual_path, row.dirty_generation, size=size, last_modified=mtime,
                    last_access=time.time(), clear_checksum=True)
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

        A verified refresh puts a matching CLEAN record on the new inode
        before naming it. A local write leaves a DIRTY or outdated record.
        Check the live stat under the row lock before acting on a scan's
        snapshot. Return True when a local modification was marked DIRTY.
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
        Prepare a cache file while leaving any existing inode untouched.

        Args:
            virtual_path: Virtual path of file

        Returns:
            Path to created cache file
        """
        with self._lock:
            cache_path = self.get_cache_path(virtual_path)
            existing_size = cache_path.stat().st_size if cache_path.exists() else 0
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                cache_path.touch(exist_ok=False)
            except FileExistsError:
                # The existing inode has not yet passed discard admission.
                pass
            new_size = cache_path.stat().st_size if cache_path.exists() else 0
            self._current_size_bytes += (new_size - existing_size)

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
                    file_size = st.st_size if st is not None else 0
                    cache_path.unlink()
                    self._current_size_bytes = max(0, self._current_size_bytes - file_size)
                except OSError as e:
                    self._size_dirty = True
                    print(f"Warning: Failed to delete cache file {virtual_path}: {e}")

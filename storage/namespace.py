import bisect
import concurrent.futures
import contextvars
import errno
import functools
import json
import sqlite3
import os
import stat
import time
from pathlib import Path
from threading import Lock
from typing import Callable, Dict, List, NamedTuple, Optional, Set, Tuple
from uuid import uuid4

from fuse import FuseOSError

from .backends.base import Backend, MemberSourceMissing
from .backends.ssh_pool import member_failure_errno
from .cache_metadata import (
    cached_member_attributes, legacy_member_mtime, regular_file_stat,
)
from .checksums import ChecksumBasis, ChecksumRecord
from .control import ControlError
from .desktop_additions import DesktopAdditions
from .models import SyncStatus
from .pathing import ResolvedPath, canonicalize_virtual_path
from .member_repairs import fsync_directories
from .sync_tasks import DirOperation


# _listed_attrs: the name is absent from a fresh listing of every available
# member, so it does not exist (ruling oq-listing-negative-lookup A).
LISTED_MISSING = object()

DEFAULT_LISTING_MAX_STALE = 3600.0

# A background refresh stops waiting for a member that has not answered in
# this long (seconds) and publishes without it, as for a member that failed.
DEFAULT_REFRESH_MEMBER_TIMEOUT = 60.0

# Directories whose listing state is kept. With watchers a listing never
# expires, so without a bound the state grows with every directory browsed.
DEFAULT_LISTING_LIMIT = 4096

# Member stat answers kept for the fresh window (paths). A path reached
# without its parent ever being listed has no listing to answer from.
DEFAULT_STAT_MEMO_LIMIT = 8192

# Child names remembered per directory while a listing of it is in flight
# (see _note_child_race_locked); past this the listing is dropped instead.
_MAX_CHILD_RACES = 1024
_SUPERSEDED_REFRESH_DELAY = 1.0
_MAX_EXPLICIT_REFRESHES = 8
_MAX_REFRESH_RECEIPTS = 32


# rename(2) errors that mean it refused and changed nothing.
_RENAME_REFUSALS = frozenset({
    errno.ENOENT, errno.ENOTDIR, errno.EISDIR, errno.ENOTEMPTY, errno.EEXIST,
    errno.EXDEV, errno.EINVAL, errno.EACCES, errno.EPERM, errno.EBUSY,
    errno.EROFS, errno.ENAMETOOLONG, errno.ELOOP, errno.EMLINK,
})


def _cache_ancestors(cache_root: Path, directory: Path) -> List[Path]:
    """The cache root, then each directory down to and including directory."""
    root = Path(os.path.realpath(cache_root))
    directory = Path(os.path.realpath(directory))
    try:
        parts = directory.relative_to(root).parts
    except ValueError:
        # Not spelled under the root (a different form of the same path):
        # every ancestor, which costs more and skips none.
        return list(reversed([directory, *directory.parents]))
    chain = [root]
    for part in parts:
        chain.append(chain[-1] / part)
    return chain


class _SupersededListing(FuseOSError):
    def __init__(self):
        super().__init__(errno.EAGAIN)


class _ListingTicket(NamedTuple):
    """What a listing must match to be published (see _begin_listing)."""

    generation: int
    child_seq: int


class _ExplicitRefresh(NamedTuple):
    path: str
    id: str
    done: concurrent.futures.Future


class _ExplicitPublication(NamedTuple):
    listed_at: float
    published_at: float


def _member_mutation(path_args: int):
    """Register the method's call as a member mutation at its first
    path_args paths (MemberRepairs.start_mutation), so a queued rename's
    fence publication is ordered against it: every fence lookup the method
    makes, and every member call, happens inside the registration."""
    def decorate(method):
        @functools.wraps(method)
        def wrapper(self, *args, **kwargs):
            paths = [self.resolve_path(arg).canonical_path for arg in args[:path_args]]
            with self.cache_manager.member_repairs.mutating(self.backends.keys(), paths):
                return method(self, *args, **kwargs)
        return wrapper
    return decorate

class NamespaceService:
    """Namespace and directory-view operations extracted from StorageFS."""

    def __init__(
        self,
        *,
        backends: Dict[str, Backend],
        cache_manager,
        state_manager,
        sync_manager,
        logger,
        resolve_path: Callable[[str], ResolvedPath],
        schedule_checksum_task: Callable[..., None],
        partial_suffix: str,
        is_hidden_entry: Callable[[str], bool],
        dir_cache: Dict[str, Dict[str, Set[str]]],
        dir_cache_lock: Lock,
        readdir_snapshot: Dict[str, Tuple[float, List[str]]],
        readdir_snapshot_ttl: float,
        checksum_records: Dict[tuple, ChecksumRecord],
        checksum_lock,
        listing_max_stale: float = DEFAULT_LISTING_MAX_STALE,
        negative_window: Optional[float] = None,
        refresh_member_timeout: float = DEFAULT_REFRESH_MEMBER_TIMEOUT,
        listing_limit: int = DEFAULT_LISTING_LIMIT,
        stat_memo_limit: int = DEFAULT_STAT_MEMO_LIMIT,
        progressive_listings: bool = False,
        desktop_mountpoint: Optional[Path] = None,
    ):
        self.backends = backends
        self.cache_manager = cache_manager
        self.state_manager = state_manager
        self.sync_manager = sync_manager
        self.logger = logger
        self.resolve_path = resolve_path
        self.schedule_checksum_task = schedule_checksum_task
        self.partial_suffix = partial_suffix
        self.is_hidden_entry = is_hidden_entry
        self.dir_cache = dir_cache
        self.dir_cache_lock = dir_cache_lock
        self.readdir_snapshot = readdir_snapshot
        # A listing is fresh for readdir_snapshot_ttl (infinite with
        # watchers on every member) and is then served stale, while one
        # background refresh per directory runs, until listing_max_stale.
        self.readdir_snapshot_ttl = readdir_snapshot_ttl
        self.listing_max_stale = listing_max_stale
        # A listing answers ENOENT for a name it lacks only while it is
        # fresh and at most this old (None: the fresh window). Finite even
        # when watchers make the fresh window infinite: a watcher that
        # drops events (a reconnect, an overflow) must not hide a file for
        # the life of the listing.
        self.negative_window = negative_window
        self.refresh_member_timeout = refresh_member_timeout
        self.listing_limit = max(1, listing_limit)
        self.stat_memo_limit = max(1, stat_memo_limit)
        # Each published snapshot's merge inputs, (cache and member names,
        # member names by member, size splits, wall time of the listing), so
        # serving it recomputes the conflict view from the checksums
        # recorded since; dropped with it. Size splits are the listing's
        # (see _size_splits): they change only with the next listing.
        self._view_inputs: Dict[
            str, Tuple[Set[str], Dict[str, Set[str]], Dict[str, Dict[str, int]], float]
        ] = {}
        self.checksum_records = checksum_records
        self.checksum_lock = checksum_lock
        # The listing state below (entry_attrs, readdir_snapshot and the
        # listings in flight) is guarded by listing_lock, not dir_cache_lock,
        # and where both are taken listing_lock nests inside dir_cache_lock:
        # forget_listed_attrs runs under the cache, index and descriptor
        # locks (eviction and invalidation) or the index lock (a write).
        # listing_lock is a leaf: it is held only for dictionary
        # updates, never across I/O or while taking another lock.
        self.listing_lock = Lock()
        # Per-directory member attributes from the last listing:
        # {dir: (monotonic time, {backend: {name: attrs}}, unknown names)}.
        # getattr answers from it while the listing is fresh or stale (see
        # listing_state), so `ls -l` and path walks cost no member round
        # trip per entry, and while it is fresh a name no available member
        # listed is ENOENT without a stat. A cached copy that is evicted,
        # invalidated or written drops its name at once and adds it to the
        # unknown names, which getattr stats again (forget_listed_attrs):
        # a dropped name is not known to be absent, and a file synced after
        # the listing was taken is on a member the listing did not see.
        # With watchers, a change that reaches no invalidation (a dropped
        # watcher event) stays unseen until the directory is invalidated.
        self.entry_attrs: Dict[str, Tuple[float, Dict[str, Dict[str, dict]], Set[str]]] = {}
        # Member stat answers for paths no listing answers (the parent was
        # never listed, or lists the name as a symlink): {canonical path:
        # {backend hint or None: (monotonic time, attributes)}}, kept while
        # the answer is within the negative window, like a listing's. The
        # epoch counts drops: a stat that began before one is not stored,
        # so it cannot reinstate what the drop removed. Guarded by
        # listing_lock; dropped by the same writes as the listing's names.
        # Drops are numbered: a stat is refused only if its own path was
        # dropped after it began (_stat_dropped, bounded), or everything was
        # (_stat_floor: a subtree drop, a resync, or a trimmed record), so
        # writes elsewhere do not keep stat answers from being stored.
        self._stat_memo: Dict[str, Dict[Optional[str], Tuple[float, dict, str]]] = {}
        self._stat_epoch = 0
        self._stat_dropped: Dict[str, int] = {}
        self._stat_floor = 0
        # Directories being listed, and a generation per such directory that
        # an invalidation of the directory itself (or too many of its
        # children, or one of a name split by size) bumps. A listing that
        # raced one is not published, so it cannot reinstate what the
        # invalidation removed; invalidations elsewhere do not affect it.
        # An invalidation of one child is recorded in _child_races instead.
        # Both hold only directories with a listing in flight, foreground
        # or background, from the moment a background refresh is queued
        # until it ends or is cancelled.
        self.progressive_listings = progressive_listings
        self.desktop_additions = (DesktopAdditions(desktop_mountpoint)
                                  if desktop_mountpoint is not None else None)
        # First publication shared by foreground callers in the same generation.
        self._first_publications: Dict[str, Tuple[int, concurrent.futures.Future]] = {}
        self._listings_in_flight: Dict[str, int] = {}
        self._listing_generation: Dict[str, int] = {}
        # Children invalidated while a listing of their directory is in
        # flight: {dir: {name: sequence number}}. Such an invalidation does
        # not stop the listing from being published (a directory with a
        # steady stream of them would never publish one); the names it
        # touched are published as unknown instead. Held only for
        # directories with a listing in flight, like the generations.
        self._child_seq = 0
        self._child_races: Dict[str, Dict[str, int]] = {}
        # Directories with a background refresh queued or running: one each.
        self._background_refreshes: Set[str] = set()
        self._background_retry_at: Dict[str, float] = {}
        # Explicit requests are bounded and leave small pollable receipts.
        # Publication times age only the direct children's open checks.
        self._explicit_pending: Dict[str, _ExplicitRefresh] = {}
        self._explicit_receipts: Dict[str, _ExplicitRefresh] = {}
        self._explicit_at: Dict[str, _ExplicitPublication] = {}
        # When the member reads behind each directory's published listing
        # began (monotonic). A background refresh and a foreground listing
        # of one directory share a generation, so a listing that began
        # before the published one is not published over it: the slower,
        # older read must not replace the newer. Dropped with the
        # directory's dir_cache entry on invalidation.
        self._listing_as_of: Dict[str, float] = {}
        # Foreground directory reads can use different leases on the same member.
        # Background scans retain a serial executor per member so an abandoned
        # refresh cannot monopolize the workers needed by a newly opened tab.
        self._listing_executors: Dict[
            Tuple[str, bool], concurrent.futures.ThreadPoolExecutor
        ] = {}
        # Two directories may coordinate refreshes at once. Each member's
        # background executor stays serial, and the refresh queue is capped.
        self._refresh_executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._listing_executors_lock = Lock()
        self._listing_shut_down = False
        # Members whose listing a background refresh gave up waiting for and
        # that is still running: {member: its future}. Refreshes skip such a
        # member (counting it failed) until the listing ends, so one hung
        # member costs the refresh queue one timeout, not one per directory.
        # Guarded by _listing_executors_lock.
        self._hung_listings: Dict[str, concurrent.futures.Future] = {}
        self._fresh_members: Dict[str, Set[str]] = {}
        self._observation_lock = Lock()
        self._observation_identity = {
            backend.name: [str(getattr(backend, field, "")) for field in
                           ("backend_type", "root_path", "host", "port", "username", "remote_path")]
            for backend in backends.values()
        }
        self._restore_observations()

    def _restore_observations(self):
        """Restore positive member observations. Every restored entry is due."""
        try:
            rows = self.state_manager.load_directory_observations(self.listing_limit)
        except sqlite3.Error as exc:
            self.logger.debug("Could not load directory observations: %r", exc)
            return
        for path, payload, invalidated in rows:
            try:
                identities, raw_names, raw_attrs, unknown = json.loads(payload)
                members = {name for name, identity in identities.items()
                           if self._observation_identity.get(name) == identity}
                member_names = {name: set(raw_names[name]) - invalidated for name in members if name in raw_names}
                if not member_names:
                    continue
                attrs = {name: {child: attr for child, attr in raw_attrs[name].items()
                                if child not in invalidated}
                         for name in member_names if name in raw_attrs}
                local = self._local_listing(path)
                for names in member_names.values():
                    local.update(names)
                splits = self._size_splits(member_names, attrs)
                entries = sorted(self._apply_conflict_view(path, local, member_names, splits))
            except (AttributeError, KeyError, OSError, TypeError, ValueError) as exc:
                self.logger.debug("Could not restore a directory observation: %r", exc)
                continue
            self.dir_cache[path] = member_names
            self._view_inputs[path] = (local, member_names, splits, 0.0)
            self.readdir_snapshot[path] = (float("-inf"), entries)
            self.entry_attrs[path] = (float("-inf"), attrs, set(unknown) | invalidated)
            self._fresh_members[path] = set()

    def _persist_observation(self, path, names):
        """Write a published base while child invalidations are excluded."""
        if not names or self._listing_shut_down:
            return
        try:
            with self.listing_lock:
                listing = self.entry_attrs.get(path)
                if listing is None:
                    return
                _, attrs, unknown = listing
                attrs = {member: dict(entries) for member, entries in attrs.items()}
                unknown = set(unknown)
            # A mutation can leave an unconfirmed name in the memory
            # view. Only usable positives should survive a restart.
            names = {member: sorted(entries - unknown) for member, entries in names.items()}
            record = json.dumps([self._observation_identity, names, attrs, sorted(unknown)])
            self.state_manager.store_directory_observation(path, record, self.listing_limit)
        except (OSError, sqlite3.Error, TypeError) as exc:
            self.logger.debug("Could not save directory observation: %r", exc)

    def _drop_observations(self, *paths, subtree=None, all_paths=False):
        """Drop durable views with the observation lock held."""
        try:
            self.state_manager.delete_directory_observations(
                paths, subtree=subtree, all_paths=all_paths,
            )
        except (OSError, sqlite3.Error) as exc:
            self.logger.debug("Could not discard directory observation: %r", exc)

    @property
    def listing_stale_limit(self) -> float:
        """Age past which a listing is neither served nor refreshed, only replaced.

        A fresh window of 0 asks for a listing at every access, so it has
        no stale phase either.
        """
        if self.readdir_snapshot_ttl <= 0:
            return 0.0
        return max(self.readdir_snapshot_ttl, self.listing_max_stale)

    def _answers_missing(self, listed_at: float, now: float) -> bool:
        window = self.readdir_snapshot_ttl if self.negative_window is None else self.negative_window
        age = now - listed_at
        return age <= self.readdir_snapshot_ttl and age <= window

    def listing_state(self, listed_at: float, now: float) -> str:
        """'fresh', 'stale' (serve it and refresh in the background) or 'expired'."""
        if listed_at == float("-inf"):
            return "expired"
        age = now - listed_at
        if age <= self.readdir_snapshot_ttl:
            return "fresh"
        if age <= self.listing_stale_limit:
            return "stale"
        return "expired"

    def backend_availability(self) -> Tuple[List[str], List[str]]:
        """Return backend names split by current availability."""
        available: List[str] = []
        unavailable: List[str] = []
        for name, backend in self.backends.items():
            if backend.is_available():
                available.append(name)
            else:
                unavailable.append(name)
        return available, unavailable

    def cache_state_payload(self, resolved: ResolvedPath) -> Dict[str, object]:
        """Build synthetic cache-state xattr payload for a virtual path."""
        cache_path = resolved.cache_path
        partial_path = Path(f"{cache_path}{self.partial_suffix}")
        available_backends, unavailable_backends = self.backend_availability()

        # lstat: a link at either path is not a cached copy.
        cache_stat = regular_file_stat(cache_path)
        partial_stat = regular_file_stat(partial_path)
        cache_present = cache_stat is not None
        partial_present = partial_stat is not None

        payload: Dict[str, object] = {
            "path": resolved.canonical_path,
            "cache_path": str(cache_path),
            "cache_present": cache_present,
            "partial_present": partial_present,
            "backend_available": available_backends,
            "backend_unavailable": unavailable_backends,
            "updated_at": time.time(),
        }

        payload["cache_size"] = cache_stat.st_size if cache_present else 0

        payload["partial_size"] = partial_stat.st_size if partial_present else 0

        return payload

    def invalidate_dir_cache_entry(self, path: str):
        """Remove a directory entry from the cached listing."""
        if not path:
            path = "/"
        if not path.startswith("/"):
            path = "/" + path
        # A conflict view's path (/foo.member) is listed under its
        # canonical name (foo).
        canonical = self.resolve_path(path).canonical_path
        parent = canonicalize_virtual_path(str(Path(canonical).parent))
        names = {Path(path).name, Path(canonical).name}
        with self._observation_lock:
            with self.dir_cache_lock, self.listing_lock:
                self.dir_cache.pop(path, None)
                self._drop_stat_memo_locked({path, canonical})
                self._listing_as_of.pop(path, None)
                if path in self._listings_in_flight:
                    self._listing_generation[path] += 1
                self.readdir_snapshot.pop(path, None)
                self._view_inputs.pop(path, None)
                self.entry_attrs.pop(path, None)
                self._fresh_members.pop(path, None)
                if parent != path:
                    self._forget_listed_name_locked(path, canonical, parent)
            self._persist_child_invalidation(path, parent, names)

    def record_local_child(self, resolved: ResolvedPath):
        """Keep observed siblings while replacing a locally changed child's contribution."""
        parent = resolved.parent_dir
        canonical = Path(resolved.canonical_path).name
        name = Path(resolved.requested_path).name
        present = not self.is_hidden_entry(name) and os.path.lexists(resolved.cache_path)
        with self._observation_lock:
            with self.dir_cache_lock, self.listing_lock:
                self._record_local_child_locked(resolved, parent, canonical, name, present)
            self._persist_child_invalidation(resolved.requested_path, parent, {name, canonical})

    def _persist_child_invalidation(self, path, parent, names):
        """Persist a small child delta with the observation lock held."""
        try:
            self.state_manager.delete_directory_observations((path,), parent=parent, names=names)
        except (OSError, sqlite3.Error) as exc:
            self.logger.debug("Could not discard a child observation: %r", exc)

    def _record_local_child_locked(self, resolved, parent, canonical, name, present):
        if parent in self._listings_in_flight:
            self._listing_generation[parent] += 1
        snapshot = self.readdir_snapshot.get(parent)
        inputs = self._view_inputs.get(parent)
        if snapshot is None or inputs is None:
            return
        previous, member_names, splits, wall = inputs
        changed_names = {name, canonical}
        members = {
            member: children - {canonical, name}
            if resolved.backend_name in (None, member) else children
            for member, children in member_names.items()
        }
        # Drop generated conflict aliases, keeping literal children
        # with the same spelling that were part of the raw listing.
        aliases = {f"{canonical}.{member}" for member in self.backends}
        synthetic = aliases - previous
        if resolved.backend_name is not None:
            synthetic.intersection_update({name})
        retained = {child for child in changed_names if any(child in names for names in members.values())}
        entries = (previous - changed_names) | retained
        visible = (set(snapshot[1]) - changed_names - synthetic) | retained
        if present:
            entries.add(name)
            visible.add(name)
        self.dir_cache[parent] = members
        self._view_inputs[parent] = (
            entries, members, {key: value for key, value in splits.items() if key != canonical},
            wall,
        )
        snapshot = (float("-inf"), sorted(visible))
        self.readdir_snapshot[parent] = snapshot
        if parent in self.entry_attrs:
            _, attrs, unknown = self.entry_attrs[parent]
            for member_attrs in attrs.values():
                for changed in changed_names:
                    member_attrs.pop(changed, None)
            self.entry_attrs[parent] = (float("-inf"), attrs, unknown | changed_names)
        self._fresh_members[parent] = set()
        if self.desktop_additions is not None:
            self.desktop_additions.published(parent, self.listing_limit)

    def invalidate_listing_subtree(self, path: str):
        """Drop every listing at or below a directory (rename, rmdir).

        invalidate_dir_cache_entry drops one directory's listing; a renamed
        or removed directory's subdirectories have listings too, which
        would otherwise answer under the old name (or ENOENT under the new
        one) for their whole window. Listings in flight there are kept
        from being published.
        """
        canonical = self.resolve_path(path).canonical_path
        prefix = canonical.rstrip("/") + "/"

        def under(key: str) -> bool:
            return key == canonical or key.startswith(prefix)

        with self._observation_lock:
            with self.dir_cache_lock, self.listing_lock:
                for key in [k for k in self.dir_cache if under(k)]:
                    del self.dir_cache[key]
                for key in self._listings_in_flight:
                    if under(key):
                        self._listing_generation[key] += 1
                for table in (self.readdir_snapshot, self._view_inputs,
                              self.entry_attrs, self._listing_as_of, self._fresh_members):
                    for key in [k for k in table if under(k)]:
                        del table[key]
                self._drop_stat_memo_locked(
                    {k for k in self._stat_memo if under(k)} | {canonical},
                    everything_below=True)
            self._drop_observations(subtree=canonical)

    def invalidate_all_listings(self):
        """Drop every listing and remembered stat (a watcher's events may
        have been lost: it was down, or its watches were being set up).

        A listing in flight began before now, so it is not published.
        """
        with self._observation_lock:
            with self.dir_cache_lock, self.listing_lock:
                self.dir_cache.clear()
                for key in self._listings_in_flight:
                    self._listing_generation[key] += 1
                for table in (self.readdir_snapshot, self._view_inputs,
                              self.entry_attrs, self._listing_as_of,
                              self._child_races, self._fresh_members):
                    table.clear()
                self._stat_memo.clear()
                self._stat_dropped.clear()
                self._stat_epoch += 1
                self._stat_floor = self._stat_epoch
            self._drop_observations(all_paths=True)

    def expire_parent_observation(self, parent):
        with self.listing_lock:
            if parent in self.entry_attrs and parent in self.readdir_snapshot:
                _, members, unknown = self.entry_attrs[parent]
                self.entry_attrs[parent] = (float("-inf"), members, unknown)
                self._fresh_members[parent] = set()
                _, names = self.readdir_snapshot[parent]
                self.readdir_snapshot[parent] = (float("-inf"), names)

    def expire_listing_observations(self):
        """Retain positive entries when a watcher reconnects or loses events."""
        with self.listing_lock:
            for path in self._listings_in_flight:
                self._listing_generation[path] += 1
            for path, (_, members, unknown) in self.entry_attrs.items():
                self.entry_attrs[path] = (float("-inf"), members, unknown)
                self._fresh_members[path] = set()
            for path, (_, names) in self.readdir_snapshot.items():
                self.readdir_snapshot[path] = (float("-inf"), names)
            self._drop_stat_memo_locked(set(self._stat_memo), everything_below=True)

    _MAX_STAT_DROPS = 1024

    def _drop_stat_memo_locked(self, paths: Set[str], *, everything_below: bool = False):
        """Forget the stat answers for paths; listing_lock held.

        everything_below: a subtree drop, which also refuses every stat
        that began earlier (it names too many paths to record).
        Descendants of a path dropped without it are not dropped (a remote
        rename of a directory leaves them until the window ends).
        """
        self._stat_epoch += 1
        for path in paths:
            self._stat_memo.pop(path, None)
            self._stat_dropped.pop(path, None)
            self._stat_dropped[path] = self._stat_epoch
        if everything_below:
            self._stat_floor = self._stat_epoch
        while len(self._stat_dropped) > self._MAX_STAT_DROPS:
            oldest = next(iter(self._stat_dropped))
            self._stat_floor = max(self._stat_floor, self._stat_dropped.pop(oldest))

    def _stat_memo_get(self, path: str, hint: Optional[str]) -> Tuple[Optional[dict], int]:
        """(a remembered stat answer, or None) and the epoch to store a new one under."""
        with self.listing_lock:
            epoch = self._stat_epoch
            if self.readdir_snapshot_ttl <= 0:
                return None, epoch
            entry = self._stat_memo.get(path, {}).get(hint)
            if entry is None:
                return None, epoch
            if not self._answers_missing(entry[0], time.monotonic()):
                self._drop_stat_memo_entry_locked(path, hint)
                return None, epoch
            return {**entry[1], "_answered_by": entry[2]}, epoch

    def _stat_memo_put(self, path: str, hint: Optional[str], attrs: dict, epoch: int, at: float,
                       answered_by: str):
        with self.listing_lock:
            parent, _, name = path.rpartition("/")
            refresh = self._explicit_at.get(parent or "/") if name else None
            if (
                self.readdir_snapshot_ttl <= 0
                or self._stat_floor > epoch
                or self._stat_dropped.get(path, 0) > epoch
                or (refresh is not None and at < refresh.published_at)
            ):
                return
            by_hint = self._stat_memo.get(path, {})
            existing = by_hint.get(hint)
            if existing is not None and existing[0] > at:
                return  # a stat that began later was stored first
            by_hint = self._stat_memo.pop(path, {})
            by_hint[hint] = (at, dict(attrs), answered_by)
            self._stat_memo[path] = by_hint  # most recently stored last
            while len(self._stat_memo) > self.stat_memo_limit:
                del self._stat_memo[next(iter(self._stat_memo))]

    def _drop_stat_memo_entry_locked(self, path: str, hint: Optional[str]):
        by_hint = self._stat_memo.get(path)
        if by_hint is not None:
            by_hint.pop(hint, None)
            if not by_hint:
                del self._stat_memo[path]

    def forget_listed_attrs(self, path: str, *, removing: bool = True):
        """Stop answering getattr for a path from its parent's listing.

        For a cached copy about to be removed (eviction, watcher
        invalidation; removing=True) or just recorded dirty (removing=False):
        the listing's attributes may predate a local write, and once the
        copy is gone getattr would serve them. Drops the canonical name for
        every member: a conflict copy's invalidation also forgets the plain
        name and the other members' copies, which costs them a probe and is
        never wrong.

        When removing, a listing of the parent in flight is published
        without the name's attributes and with the name unknown, so a
        listing read before the write was synced cannot put the name's old
        attributes back.
        A write does not do that: while the file is dirty its copy exists
        and getattr never reads the listing; a listing published meanwhile
        is cleaned up by the removal's forget.

        Takes only listing_lock, so it is safe under the cache, index and
        descriptor locks. Callers that remove the copy call it before the
        unlink, so a getattr whose lstat finds the copy gone finds the name
        gone too (one already past its lstat may still answer from either).
        """
        if not path:
            path = "/"
        if not path.startswith("/"):
            path = "/" + path
        canonical = self.resolve_path(path).canonical_path
        parent = canonicalize_virtual_path(str(Path(canonical).parent))
        if parent == path:
            return
        with self.listing_lock:
            self._forget_listed_name_locked(path, canonical, parent, bump=removing)

    def _forget_listed_name_locked(self, path: str, canonical: str, parent: str, *, bump: bool = True):
        """Drop a path's names from its parent's listing; listing_lock held.

        With bump, a listing of the parent in flight is published without
        the name's attributes (see _note_child_race_locked).

        With bump, invalidate the changed child's size split and age the
        parent for refresh while keeping the siblings' observations. A
        local write (no bump) changes no member's size and leaves its split
        until member publication.
        """
        names_to_drop = {Path(path).name, Path(canonical).name}
        self._drop_stat_memo_locked({path, canonical})
        inputs = self._view_inputs.get(parent)
        if bump and inputs is not None and names_to_drop.intersection(inputs[2]):
            if parent in self._listings_in_flight:
                self._listing_generation[parent] += 1
            entries, member_names, splits, wall = inputs
            _, visible = self.readdir_snapshot[parent]
            retired = {f"{name}.{member}" for name in names_to_drop for member in splits.get(name, {})}
            visible = (set(visible) - (retired - entries)) | names_to_drop.intersection(entries)
            self.readdir_snapshot[parent] = (float("-inf"), sorted(visible))
            self._view_inputs[parent] = (
                entries, member_names, {name: sizes for name, sizes in splits.items() if name not in names_to_drop}, wall,
            )
            _, attrs, unknown = self.entry_attrs[parent]
            self.entry_attrs[parent] = (float("-inf"), attrs, unknown)
            self._fresh_members[parent] = set()
            if self.desktop_additions is not None:
                self.desktop_additions.published(parent, self.listing_limit)
        if bump:
            self._note_child_race_locked(parent, names_to_drop)
        # The path's own attributes live in its parent's listing, under the
        # canonical name (a conflict view's /foo.member is listed as foo).
        listing = self.entry_attrs.get(parent)
        if listing:
            # A real name that itself ends in ".<member>" also drops its
            # stripped name from the listing. That costs extra member stats
            # on getattr until the listing refreshes: conservative, not a
            # bug. The names become unknown, not absent: getattr stats them
            # rather than answering ENOENT (the name may be on a member the
            # listing never saw it on, e.g. a file synced after it).
            for names in listing[1].values():
                for name in names_to_drop:
                    names.pop(name, None)
            listing[2].update(names_to_drop)

    def _note_child_race_locked(self, parent: str, names: Set[str]):
        """A child of parent changed: listings of it in flight publish the
        names as unknown rather than not at all. listing_lock held."""
        if parent not in self._listings_in_flight:
            return
        races = self._child_races.setdefault(parent, {})
        if len(races.keys() | names) > _MAX_CHILD_RACES:
            # Too many to list: none of the listings in flight is published.
            self._listing_generation[parent] += 1
            races.clear()
            return
        self._child_seq += 1
        for name in names:
            races[name] = self._child_seq

    def _get_target_backends(
        self,
        backend_hint: Optional[str],
        backend_names: Optional[Set[str]] = None,
    ) -> List[Backend]:
        """Return the backend instances affected by an operation."""
        if backend_hint:
            backend = self.backends.get(backend_hint)
            return [backend] if backend else []
        if backend_names is not None:
            return [
                backend
                for name, backend in self.backends.items()
                if name in backend_names
            ]
        return list(self.backends.values())

    @staticmethod
    def _miss_reason(exc, error: str, replacing: bool) -> str:
        """Why a member's rename was not made, by what the member reported."""
        if isinstance(exc, MemberSourceMissing):
            # Said apart: nothing to move. Still a repair, since the member
            # may hold an unrelated object, or the replaced one, at the new
            # name, which must stay fenced.
            return "not renamed: the member has no source at the old name"
        if replacing:
            return f"member rename failed: {error}"
        return f"not renamed, as nothing recorded this member's copy at the new name: {error}"

    def _propagate_dir_operation(
        self,
        operation: DirOperation,
        path: str,
        backend_hint: Optional[str] = None,
        new_path: Optional[str] = None,
        backend_names: Optional[Set[str]] = None,
        exclude: Optional[Set[str]] = None,
        errors: Optional[Dict[str, str]] = None,
        noreplace: Optional[Set[str]] = None,
        raised: Optional[Dict[str, BaseException]] = None,
    ) -> List[str]:
        """Best-effort synchronous propagation; returns backend names that failed.

        Members named in exclude are not called and are not reported. With
        errors, each failed member's exception is recorded there by name. A
        rename on a member named in noreplace uses Backend.rename_noreplace,
        which refuses rather than replace an object at the new name.
        """
        failures: List[str] = []
        for backend in self._get_target_backends(backend_hint, backend_names=backend_names):
            if not backend or (exclude and backend.name in exclude):
                continue
            try:
                if operation == DirOperation.MKDIR:
                    backend.mkdir(path)
                elif operation == DirOperation.RMDIR:
                    backend.rmdir(path)
                elif operation == DirOperation.RENAME:
                    if not new_path:
                        raise ValueError("rename requires new_path")
                    if noreplace and backend.name in noreplace:
                        backend.rename_noreplace(path, new_path)
                    else:
                        backend.rename(path, new_path)
            except Exception as exc:
                failures.append(backend.name)
                if errors is not None:
                    # Notes (a failed source check, say) reach the repair.
                    notes = "; ".join(getattr(exc, "__notes__", ()))
                    errors[backend.name] = (f"{type(exc).__name__}: {exc}"
                                            + (f" ({notes})" if notes else ""))
                if raised is not None:
                    raised[backend.name] = exc
                self.logger.debug(
                    "dir op %s failed for %s on %s: %s",
                    operation.value,
                    path,
                    backend.name,
                    exc,
                )
        return failures

    @staticmethod
    def _size_splits(
        backend_entries: Dict[str, Set[str]],
        backend_attrs: Optional[Dict[str, Dict[str, dict]]],
    ) -> Dict[str, Dict[str, int]]:
        """Names on several members whose copies differ in size: {name: {member: size}}.

        Only names whose every copy was listed as a regular file with a size
        qualify; copies of different sizes cannot hold the same bytes, so
        the name is a conflict without hashing anything. A directory,
        symlink or copy listed without attributes leaves the name to the
        hashes. Equal sizes prove nothing, and neither do equal mtimes: an
        SSH upload stamps the upload time, while rsync and local copies keep
        the source's, which is where a divergence would hide.
        """
        owners: Dict[str, List[str]] = {}
        for backend_name, names in backend_entries.items():
            for name in names:
                owners.setdefault(name, []).append(backend_name)
        splits: Dict[str, Dict[str, int]] = {}
        for name, members in owners.items():
            if len(members) <= 1:
                continue
            sizes: Dict[str, int] = {}
            for backend_name in members:
                attrs = (backend_attrs or {}).get(backend_name, {}).get(name) or {}
                mode, size = attrs.get("st_mode"), attrs.get("st_size")
                if mode is None or not stat.S_ISREG(mode) or size is None:
                    break
                sizes[backend_name] = size
            else:
                if len(set(sizes.values())) > 1:
                    splits[name] = sizes
        return splits

    def _schedule_directory_checksums(
        self,
        dir_path: str,
        backend_entries: Dict[str, Set[str]],
        backend_attrs: Optional[Dict[str, Dict[str, dict]]] = None,
        size_splits: Optional[Dict[str, Dict[str, int]]] = None,
        *,
        replace: bool = False,
    ) -> Dict[str, List[str]]:
        """Queue checksum computations for backend collisions in the directory.

        Names in size_splits (computed from the listing when not given) are
        already known to conflict and are not hashed. A directory is skipped
        by the mode its listing reported. A copy listed without a mode, or
        as a symlink, is queued with check_dir: the worker asks the member
        whether it is a directory before hashing, so the FUSE thread never
        does. A regular file's listed size, mtime and ctime (None where the
        member does not report it) go with the task as its basis, so a
        checksum already recorded from the same basis is not recomputed,
        unless replace (storage conflicts --verify), which hashes every one
        again. Only queues; never calls a member. Returns {name: members}
        for the regular files it queued with a basis.
        """
        if size_splits is None:
            size_splits = self._size_splits(backend_entries, backend_attrs)
        queued: Dict[str, List[str]] = {}
        owners: Dict[str, Set[str]] = {}
        for backend_name, names in backend_entries.items():
            for name in names:
                owners.setdefault(name, set()).add(backend_name)

        for backend_name, names in backend_entries.items():
            backend = self.backends.get(backend_name)
            if not backend:
                continue
            for name in names:
                if len(owners.get(name, set())) <= 1 or name in size_splits:
                    continue
                virtual_child = str(Path(dir_path) / name)
                attrs = (backend_attrs or {}).get(backend_name, {}).get(name) or {}
                mode = attrs.get("st_mode")
                basis = None
                check_dir = False
                if mode is not None and not stat.S_ISLNK(mode):
                    if stat.S_ISDIR(mode):
                        continue
                    size, mtime = attrs.get("st_size"), attrs.get("st_mtime")
                    if stat.S_ISREG(mode) and size is not None and mtime is not None:
                        basis = (size, mtime, attrs.get("st_ctime"))
                else:
                    # No listed mode, or a symlink, which isdir follows. A
                    # symlink's listed attributes are the link's, which do not
                    # change with its target, so it gets no basis.
                    check_dir = True
                self.schedule_checksum_task(backend, virtual_child, basis,
                                            check_dir=check_dir, replace=replace)
                if basis is not None:
                    queued.setdefault(name, []).append(backend_name)
        return queued

    def _apply_conflict_view(
        self,
        dir_path: str,
        base_entries: Set[str],
        backend_entries: Optional[Dict[str, Set[str]]] = None,
        size_splits: Optional[Dict[str, Dict[str, int]]] = None,
    ) -> Set[str]:
        """
        Convert raw directory entries into conflict-aware view.

        If multiple backends contain the same name with differing sizes
        (size_splits) or, every copy hashed and verified, differing
        checksums, present them as <name>.<backend>. Otherwise, including
        while a hash is pending or a copy is unverified, present the plain
        name. backend_entries defaults to the directory's cached member
        names, size_splits to none.
        """
        if backend_entries is None:
            with self.dir_cache_lock:
                backend_entries = dict(self.dir_cache.get(dir_path, {}))
        size_splits = size_splits or {}

        aggregated: Dict[str, Set[str]] = {}
        for backend_name, names in backend_entries.items():
            for name in names:
                aggregated.setdefault(name, set()).add(backend_name)

        visible: Set[str] = set()
        for name, backend_names in aggregated.items():
            if len(backend_names) <= 1:
                visible.add(name)
                continue

            if name in size_splits:
                for backend in backend_names:
                    visible.add(f"{name}.{backend}")
                continue

            canonical = str(Path(dir_path) / name)
            with self.checksum_lock:
                checks = [
                    self.checksum_records.get((canonical, backend))
                    for backend in backend_names
                ]
            if (
                all(c is not None and c.checksum is not None for c in checks)
                and len({c.checksum for c in checks}) > 1
            ):
                for backend in backend_names:
                    visible.add(f"{name}.{backend}")
            else:
                visible.add(name)

        for entry in base_entries:
            if entry in aggregated:
                continue

            suppressed = False
            for backend_name in self.backends.keys():
                suffix = f".{backend_name}"
                if entry.endswith(suffix):
                    base_candidate = entry[: -len(suffix)]
                    if base_candidate in aggregated:
                        suppressed = True
                        break
            if suppressed:
                continue

            visible.add(entry)

        return visible

    def getattr(self, path: str, *, read_lookup: bool = False):
        """Get attributes. A read lookup needs definite absence before returning ENOENT."""
        resolved = self.resolve_path(path)

        try:
            st = os.lstat(str(resolved.cache_path))
            attrs = {
                key: getattr(st, key)
                for key in (
                    "st_atime",
                    "st_ctime",
                    "st_gid",
                    "st_mode",
                    "st_mtime",
                    "st_nlink",
                    "st_size",
                    "st_uid",
                )
            }
            if stat.S_ISREG(st.st_mode):
                source = cached_member_attributes(resolved.cache_path, st)
                if source is not None:
                    attrs.update(source)
                elif resolved.backend_name is None:
                    recovered = legacy_member_mtime(
                        resolved.cache_path, st,
                        self.state_manager.get_file_metadata(resolved.canonical_path),
                    )
                    if recovered is not None:
                        attrs["st_mtime"] = recovered
            return attrs
        except OSError as exc:
            if resolved.backend_name:
                backend_iter = [(resolved.backend_name, self.backends.get(resolved.backend_name))]
            else:
                backend_iter = list(self.backends.items())

            listed = self._listed_attrs(resolved, backend_iter, read_lookup=read_lookup)
            if listed is LISTED_MISSING:
                if not read_lookup or not self.read_source_hints(resolved)[0]:
                    raise FuseOSError(errno.ENOENT)
                listed = None  # a newer stat saw a copy after the listing
            if listed is not None:
                def field(key, default):
                    value = listed.get(key)
                    return default if value is None else value

                return {
                    "st_atime": field("st_atime", listed["st_mtime"]),
                    "st_ctime": field("st_ctime", listed["st_mtime"]),
                    "st_gid": field("st_gid", os.getgid()),
                    "st_mode": listed["st_mode"],
                    "st_mtime": listed["st_mtime"],
                    "st_nlink": field("st_nlink", 1),
                    "st_size": listed["st_size"],
                    "st_uid": field("st_uid", os.getuid()),
                }

            # A member's answer is remembered for the fresh window (see
            # _stat_memo): a directory reached by path, whose parent was never
            # listed, would otherwise cost a member stat at every getattr.
            remembered, epoch = self._stat_memo_get(resolved.canonical_path, resolved.backend_name)
            if remembered is not None:
                # Not for a member that is down, as a listing's attributes
                # are not (see _listed_attrs): the answer is the answering
                # member's.
                answered_by = self.backends.get(remembered.pop("_answered_by"))
                if answered_by is not None and answered_by.is_available():
                    return remembered

            missing = set()
            if read_lookup:
                present, missing = self.read_source_hints(resolved)
                if len(present) == 1:
                    (known, mode), = present.items()
                    if mode is not None and stat.S_ISREG(mode):
                        # Try a known regular file before a member that has
                        # not listed. Multiple visible copies still use the
                        # configured member order. Links keep readlink's order.
                        backend_iter.sort(key=lambda item: item[0] != known)
            failures = []
            unavailable = False
            for backend_name, backend in backend_iter:
                if backend_name in missing or not backend:
                    continue
                if not backend.is_available():
                    if resolved.backend_name and not read_lookup:
                        raise FuseOSError(errno.EHOSTUNREACH)
                    unavailable = True
                    continue
                try:
                    began = time.monotonic()
                    # lstat: a member's link is reported as a link, as its
                    # listing reports it (readlink answers its target).
                    st = backend.lstat(resolved.canonical_path)
                    def field(key, default):
                        value = getattr(st, key, None)
                        return default if value is None else value

                    mtime = field("st_mtime", time.time())
                    answer = {
                        "st_atime": field("st_atime", mtime),
                        "st_ctime": field("st_ctime", mtime),
                        "st_gid": field("st_gid", os.getgid()),
                        "st_mode": field("st_mode", stat.S_IFREG | 0o644),
                        "st_mtime": mtime,
                        "st_nlink": field("st_nlink", 1),
                        "st_size": field("st_size", 0),
                        "st_uid": field("st_uid", os.getuid()),
                    }
                    self._stat_memo_put(
                        resolved.canonical_path, resolved.backend_name, answer, epoch, began,
                        backend_name)
                    return answer
                except Exception as backend_error:
                    if read_lookup and not isinstance(backend_error, FileNotFoundError):
                        failures.append(member_failure_errno(backend_error))
                    self.logger.debug(
                        "getattr backend fallback failed for %s on %s: %s",
                        resolved.canonical_path,
                        backend_name,
                        backend_error,
                    )

            if read_lookup and exc.errno == errno.ENOENT:
                if failures:
                    error = next((error for error in failures if error != errno.EHOSTUNREACH), failures[0])
                    raise FuseOSError(error)
                if unavailable:
                    raise FuseOSError(errno.EHOSTUNREACH)
                raise FuseOSError(errno.ENOENT)

            available_backends, _ = self.backend_availability()
            if not available_backends and self.backends:
                raise FuseOSError(errno.EHOSTUNREACH)

            raise FuseOSError(exc.errno)

    def _listed_attrs(self, resolved: ResolvedPath, backend_iter, *, read_lookup):
        """Serve known attributes locally and refresh the parent when due.

        A negative answer requires a fresh observation from every candidate
        member. Pending members and unknown children leave absence undecided.
        """
        parent = resolved.parent_dir
        name = Path(resolved.canonical_path).name
        members = [member for member, backend in backend_iter if backend]
        online = [member for member, backend in backend_iter if backend and backend.is_available()]
        now = time.monotonic()
        result = None
        with self.listing_lock:
            listing = self.entry_attrs.get(parent)
            self._touch_listing_locked(parent)
            if listing is None or self.readdir_snapshot_ttl <= 0:
                return None
            if not read_lookup and self.listing_state(listing[0], now) == "expired":
                return None
            if name not in listing[2]:
                inputs = self._view_inputs.get(parent)
                names = inputs[1] if inputs else {}
                fresh = [member for member in online if member in self._fresh_members.get(parent, ())]
                result = self._walk_listing_locked(listing, name, fresh, names)
                if result in (None, LISTED_MISSING) and fresh != online:
                    result = self._walk_listing_locked(listing, name, online, names)
                if result in (None, LISTED_MISSING) and online != members:
                    result = self._walk_listing_locked(listing, name, members, names)
                if result is LISTED_MISSING and (
                    not self._answers_missing(listing[0], now)
                    or not all(member in self._fresh_members.get(parent, ()) for member in members)
                ):
                    result = None
        if listing[0] == float("-inf") or now - listing[0] > self.readdir_snapshot_ttl:
            self._schedule_refresh(parent)
        return result

    def _touch_listing_locked(self, path: str):
        """Mark a directory's listing as the most recently used (the dict's
        order is the recency order; see listing_limit). listing_lock held."""
        listing = self.entry_attrs.pop(path, None)
        if listing is not None:
            self.entry_attrs[path] = listing

    def read_source_hints(self, resolved: ResolvedPath) -> Tuple[Dict[str, Optional[int]], Set[str]]:
        """Recent positive and negative evidence for a read-only lookup.

        A failed or pending member listing supplies no absence proof. A stat
        memo can supplement a listing if it is at least as recent. A hint
        can order member probes but does not supply a stream's fresh stat.
        """
        now = time.monotonic()
        name = Path(resolved.canonical_path).name
        present = {}
        missing = set()
        with self.listing_lock:
            listing = self.entry_attrs.get(resolved.parent_dir)
            if listing and self._answers_missing(listing[0], now) and name not in listing[2]:
                for member, attrs in listing[1].items():
                    if name in attrs:
                        present[member] = attrs[name].get("st_mode")
                    elif member in self._fresh_members.get(resolved.parent_dir, ()):
                        missing.add(member)
                # A names-only listing, or names carried over when a member
                # failed, can still make the source ambiguous. They cannot
                # prove absence or justify prioritizing a regular file.
                inputs = self._view_inputs.get(resolved.parent_dir)
                if inputs is not None:
                    for member, names in inputs[1].items():
                        if member not in missing and name in names:
                            present.setdefault(member, None)
            memo = self._stat_memo.get(resolved.canonical_path, {}).get(resolved.backend_name)
            if memo and self._answers_missing(memo[0], now):
                at, attrs, member = memo
                if member not in missing or at >= listing[0]:
                    present[member] = attrs.get("st_mode")
                    missing.discard(member)
        if resolved.backend_name is not None:
            target = resolved.backend_name
            present = {target: present[target]} if target in present else {}
            missing.intersection_update({target})
        return present, missing

    def listed_member_attrs(self, resolved: ResolvedPath, backend_name: str,
                            newer_than: float) -> Optional[Tuple[float, dict]]:
        """What one member's listing of the parent says about a file, if recent enough.

        (listing start, attributes) for backend_name's entry, when the
        parent's listing began after newer_than (a time.monotonic()
        value), the name is not among the unknown names (see entry_attrs),
        and that member listed it. None otherwise: no listing, an older one, a name
        dropped from it since, or a member that did not list it. Never
        probes a member and never schedules a refresh; it is evidence for
        revalidation, not an answer to getattr.
        """
        name = Path(resolved.canonical_path).name
        with self.listing_lock:
            listing = self.entry_attrs.get(resolved.parent_dir)
            if (listing is None or listing[0] <= newer_than or name in listing[2]
                    or backend_name not in self._fresh_members.get(resolved.parent_dir, ())):
                return None
            attrs = listing[1].get(backend_name, {}).get(name)
            return (listing[0], dict(attrs)) if attrs is not None else None

    @staticmethod
    def _walk_listing_locked(listing, name: str, members: List[str], names):
        complete_miss = bool(members)
        for backend_name in members:
            member_attrs = listing[1].get(backend_name)
            if member_attrs is None:
                if name in names.get(backend_name, ()):
                    return None  # Known first copy, but its attributes need a stat.
                complete_miss = False
                continue
            attrs = member_attrs.get(name)
            if attrs is None:
                continue
            if all(attrs.get(key) is not None for key in ("st_mode", "st_size", "st_mtime")):
                return attrs
            complete_miss = False
        return LISTED_MISSING if complete_miss else None

    def readdir(self, path: str):
        """Serve a committed view or retry one superseded cold scan."""
        try:
            return self._readdir(path)
        except _SupersededListing:
            # A concurrent local producer may have created the first useful
            # cache view. Serve it before asking the same members again.
            return self._readdir(path, prefer_local=True)

    def _readdir(self, path: str, *, prefer_local=False):
        with self.listing_lock:
            snapshot = self.readdir_snapshot.get(path)
            listing = self.entry_attrs.get(path)
            explicit = self._explicit_pending.get(path)
            due = snapshot is not None and self._refresh_due_locked(path, snapshot[0])
            self._touch_listing_locked(path)
        if snapshot and listing and (self.readdir_snapshot_ttl > 0 or explicit is not None):
            if explicit is None and due:
                self._schedule_refresh(path)
            return self._served_snapshot(path, snapshot)

        if prefer_local or (self.progressive_listings and self.readdir_snapshot_ttl > 0):
            local = self._local_listing(path)
            if len(local) > 2:
                self._schedule_refresh(path)
                return sorted(self._apply_conflict_view(path, local))
        if self.progressive_listings and len(self.backends) > 1:
            return self._progressive_readdir(path)

        with self.listing_lock:
            explicit = self._explicit_pending.get(path)
            ticket = self._begin_listing_locked(path) if explicit is None else None
        if explicit is not None:
            return self._await_explicit_listing(explicit)
        try:
            return self._list_members(path, ticket)
        finally:
            self._end_listing(path)

    def _refresh_due_locked(self, path, listed_at):
        """Ordinary listing TTL and retry deadline for an incomplete view."""
        published = self._explicit_at.get(path)
        # Give a completed partial scan time to settle before its desktop
        # reload can trigger the next ordinary retry.
        retry_from = (published.published_at
                      if published is not None and published.listed_at == listed_at
                      else listed_at)
        age = time.monotonic() - retry_from
        incomplete = len(self._fresh_members.get(path, ())) < len(self.backends)
        return age > self.readdir_snapshot_ttl or (incomplete and age >= self.refresh_member_timeout)

    def _progressive_readdir(self, path: str):
        """Return after a successful member listing. Publish later unions on completion."""
        with self.listing_lock:
            explicit = self._explicit_pending.get(path)
            current = self._first_publications.get(path)
            generation = self._listing_generation.get(path, 0)
            if explicit is not None:
                ticket = None
            elif current is not None and current[0] == generation and not current[1].done():
                first = current[1]
                ticket = None
            else:
                ticket = self._begin_listing_locked(path)
                first = concurrent.futures.Future()
                self._first_publications[path] = (ticket.generation, first)
        if explicit is not None:
            return self._await_explicit_listing(explicit)
        if ticket is None:
            return first.result()

        started_at = time.monotonic()
        listed_wall = time.time()
        try:
            cache_names = self._local_listing(path)
            pending = self._submit_member_listings(path)
        except BaseException as exc:
            self._finish_progressive(path, first)
            first.set_exception(exc)
            raise

        # Callbacks run on different member workers, or here if already done.
        # Serialize only the publication for this directory, never member I/O.
        publish_lock = Lock()
        member_count = len(pending)
        outcomes = {}

        def completed(member, future):
            try:
                result = future.result()
            except Exception as exc:
                result = exc
            with publish_lock:
                outcomes[member] = result
                finished = len(outcomes) == member_count
                try:
                    if self._listing_shut_down:
                        if not first.done():
                            first.set_exception(FuseOSError(errno.EINTR))
                    elif finished or not isinstance(result, Exception):
                        entries = self._publish_listing(
                            path, ticket, started_at, listed_wall, cache_names,
                            outcomes, complete=finished,
                            late_member_names=(result[0]
                                               if first.done() and not isinstance(result, Exception)
                                               else ()),
                        )
                        if not first.done():
                            first.set_result(entries)
                except Exception as exc:
                    if not first.done():
                        first.set_exception(exc)
                    else:
                        self.logger.exception("could not publish a later directory listing")
                finally:
                    if finished:
                        self._finish_progressive(path, first)

        for member, future in pending.items():
            if future is None:
                future = concurrent.futures.Future()
                future.set_exception(RuntimeError("member listing executor unavailable"))
            future.add_done_callback(lambda done, member=member: completed(member, done))
        return first.result()

    def poll_desktop_additions(self, arguments):
        if "revision" not in arguments:
            with self.listing_lock:
                return self.desktop_additions.poll(arguments, self._current_desktop_addition)

        path, after = self.desktop_additions.snapshot_request(arguments)
        with self.listing_lock:
            snapshot = self.readdir_snapshot.get(path)
            listing = self.entry_attrs.get(path)
            response = self.desktop_additions.snapshot(
                path, after, arguments.get("generation"),
                snapshot[1] if snapshot else None, listing[1] if listing else {},
            )
            due = (snapshot is not None and self._refresh_due_locked(path, snapshot[0])
                   or snapshot is None and (
                       path in self.desktop_additions.revisions or (
                           after > 0 and arguments.get("generation") == self.desktop_additions.generation
                       )
                   ))
        if due and response["status"] != "generation-changed":
            self._schedule_refresh(path)
        return response

    def refresh_desktop_directory(self, arguments):
        """Start or poll an explicit refresh without blocking the control server."""
        scope = {"mount_hex", "directory_hex"}
        if set(arguments) not in (scope | {"since_us"}, scope | {"id"}):
            raise ControlError("Invalid desktop refresh request")
        path = self.desktop_additions.directory_for_mount(arguments)
        with self.listing_lock:
            if "id" in arguments:
                job_id = arguments["id"]
                if not isinstance(job_id, str):
                    raise ControlError("Invalid desktop refresh ID")
                job = self._explicit_receipts.get(job_id)
                if job is None or job.path != path:
                    return {"status": "expired"}
                return {"status": job.done.result() if job.done.done() else "queued", "id": job.id}
            since = arguments["since_us"]
            if type(since) is not int or not 0 <= since <= time.monotonic_ns() // 1000:
                raise ControlError("Invalid desktop refresh gesture time")
            if since < self.desktop_additions.started_us:
                return {"status": "expired"}
            active = self._explicit_pending.get(path)
            if active is not None:
                return {"status": "queued", "id": active.id}
            if path in self._listings_in_flight or len(self._explicit_pending) >= _MAX_EXPLICIT_REFRESHES:
                return {"status": "busy"}
            if self._listing_shut_down:
                return {"status": "unavailable"}
            if len(self._explicit_receipts) >= _MAX_REFRESH_RECEIPTS:
                oldest = next(key for key, job in self._explicit_receipts.items() if job.done.done())
                del self._explicit_receipts[oldest]
            job = _ExplicitRefresh(path, uuid4().hex, concurrent.futures.Future())
            self._explicit_receipts[job.id] = self._explicit_pending[path] = job
            ticket = self._begin_listing_locked(path)

        executor = self._background_executor()
        try:
            future = executor.submit(self._run_explicit_refresh, job, ticket) if executor else None
        except RuntimeError:
            future = None  # shutdown raced submit
        if future is None:
            self._finish_explicit_refresh(job, "unavailable")
        else:
            future.add_done_callback(
                lambda f: self._finish_explicit_refresh(job, "unavailable") if f.cancelled() else None
            )
        return {"status": "queued", "id": job.id}

    def _run_explicit_refresh(self, job, ticket):
        result = {"status": "unavailable"}
        try:
            self._list_members(job.path, ticket, background=True, explicit_result=result)
        except Exception as exc:
            self.logger.debug("explicit refresh failed for %s: %s", job.path, exc)
        finally:
            self._finish_explicit_refresh(job, result["status"])

    def _finish_explicit_refresh(self, job, status):
        self._end_listing(job.path)
        with self.listing_lock:
            job.done.set_result(status)
            del self._explicit_pending[job.path]

    def _await_explicit_listing(self, job):
        try:
            job.done.result(timeout=self.refresh_member_timeout)
        except concurrent.futures.TimeoutError:
            # A cold readdir waits at most one member deadline even if
            # this job is still queued behind other background work.
            pass
        with self.listing_lock:
            snapshot = self.readdir_snapshot.get(job.path)
        if snapshot is not None:
            return self._served_snapshot(job.path, snapshot)
        # A failed scan does not publish, but readdir can still use its
        # usual cache and last-known member-name fallback.
        with self.dir_cache_lock:
            previous = dict(self.dir_cache.get(job.path, {}))
        entries = self._local_listing(job.path).union(*previous.values())
        return sorted(self._apply_conflict_view(job.path, entries, previous))

    def last_explicit_refresh(self, path):
        """Observation and publication times of this directory's last explicit scan."""
        if self.desktop_additions is None:
            return None
        with self.listing_lock:
            return self._explicit_at.get(path)

    def _current_desktop_addition(self, path, revision, name):
        snapshot = self.readdir_snapshot.get(path)
        listing = self.entry_attrs.get(path)
        if (
            snapshot is None or listing is None or snapshot[0] != revision
            or name in listing[2] or self.listing_state(revision, time.monotonic()) == "expired"
        ):
            return False
        names = snapshot[1]
        index = bisect.bisect_left(names, name)
        return index < len(names) and names[index] == name

    def _finish_progressive(self, path, first):
        with self.listing_lock:
            current = self._first_publications.get(path)
            if current is not None and current[1] is first:
                del self._first_publications[path]
        self._end_listing(path)

    def _served_snapshot(self, path: str, snapshot) -> List[str]:
        """A snapshot's entries, with the conflict view recomputed.

        Checksums finish after the listing that scheduled them; a name whose
        copies turned out to differ splits into name.member at the next
        readdir rather than at the next listing. In memory only, linear in
        the directory's size per readdir.
        """
        with self.listing_lock:
            inputs = self._view_inputs.get(path)
        if inputs is None:
            return list(snapshot[1])
        entries, member_entries, size_splits, _ = inputs
        return sorted(self._apply_conflict_view(path, entries, member_entries, size_splits))

    def size_split_markers(self, canonical_path: str) -> Tuple[Dict[str, int], float]:
        """({member: listed size}, wall time of that listing) when the
        published listing of canonical_path's parent split it by size, else
        ({}, 0.0). For user.storage.checksums: such a name was never hashed."""
        parent = str(Path(canonical_path).parent)
        with self.listing_lock:
            inputs = self._view_inputs.get(parent)
        if inputs is None:
            return {}, 0.0
        sizes = inputs[2].get(Path(canonical_path).name)
        return (dict(sizes), inputs[3]) if sizes else ({}, 0.0)

    def _begin_listing(self, path: str) -> _ListingTicket:
        """Mark a listing of path in flight; return the ticket it must match."""
        with self.listing_lock:
            return self._begin_listing_locked(path)

    def _begin_listing_locked(self, path: str) -> _ListingTicket:
        self._listings_in_flight[path] = self._listings_in_flight.get(path, 0) + 1
        return _ListingTicket(self._listing_generation.setdefault(path, 0), self._child_seq)

    def _end_listing(self, path: str, *, background: bool = False):
        with self.listing_lock:
            remaining = self._listings_in_flight[path] - 1
            if remaining:
                self._listings_in_flight[path] = remaining
            else:
                del self._listings_in_flight[path]
                del self._listing_generation[path]
                self._child_races.pop(path, None)
            if background:
                self._background_refreshes.discard(path)

    def _schedule_refresh(self, path: str):
        """Queue one background refresh of path unless one is queued or running.

        The refresh counts as a listing in flight from now, so an
        invalidation while it waits or runs keeps its result unpublished.
        Takes listing_lock and then _listing_executors_lock, never nested.
        """
        with self.listing_lock:
            first = self._first_publications.get(path)
            current_first = first is not None and first[0] == self._listing_generation.get(path)
            if (path in self._background_refreshes or current_first
                    or path in self._explicit_pending
                    or time.monotonic() < self._background_retry_at.get(path, 0)
                    or len(self._background_refreshes) >= 64):
                return
            self._background_retry_at.pop(path, None)
            self._background_refreshes.add(path)
            ticket = self._begin_listing_locked(path)
        executor = self._background_executor()
        future = None
        if executor is not None:
            try:
                future = executor.submit(contextvars.Context().run, self._run_refresh, path, ticket)
            except RuntimeError:
                # shutdown() raced the submit.
                future = None
        if future is None:
            self._end_listing(path, background=True)
            return
        # A refresh cancelled by shutdown() never runs, so its bookkeeping
        # is released here instead.
        future.add_done_callback(
            lambda f: self._end_listing(path, background=True) if f.cancelled() else None
        )

    def _run_refresh(self, path: str, ticket: _ListingTicket):
        began = time.monotonic()
        try:
            if not self._listing_shut_down:
                self._list_members(path, ticket, background=True)
        except Exception as exc:
            # The stale listing stays in place; the next access past it
            # schedules another refresh, or lists in the foreground once
            # it expires.
            self.logger.debug("background refresh of %s failed: %s", path, exc)
        finally:
            with self.listing_lock:
                if self._listing_generation.get(path) != ticket.generation:
                    # Give sustained local mutations a chance to finish
                    # before trying another full member listing.
                    now = time.monotonic()
                    delay = max(_SUPERSEDED_REFRESH_DELAY, now - began)
                    self._background_retry_at[path] = now + delay
                    if len(self._background_retry_at) > self.listing_limit:
                        del self._background_retry_at[next(iter(self._background_retry_at))]
            self._end_listing(path, background=True)

    def _background_executor(self) -> Optional[concurrent.futures.ThreadPoolExecutor]:
        with self._listing_executors_lock:
            if self._listing_shut_down:
                return None
            if self._refresh_executor is None:
                self._refresh_executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=2, thread_name_prefix="readdir-refresh",
                )
            return self._refresh_executor

    def shutdown(self):
        """Stop the listing threads; later foreground listings run inline.

        Called from StorageFS.destroy. libfuse runs destroy only after its
        loop has returned (the multithreaded loop joins every worker first),
        so no foreground listing is in flight then. A background refresh
        may be: queued ones are cancelled (their bookkeeping released by
        the done callback). One already running finds its queued member
        listings cancelled and lists no member inline, so it falls back to
        the names it had; it may still publish that into the in-memory
        maps, which nothing reads after destroy. A worker
        still blocked in member I/O (a hung member) is not interrupted and
        ends when destroy closes the member or at its SFTP timeout.
        """
        with self._listing_executors_lock:
            self._listing_shut_down = True
            executors = list(self._listing_executors.values())
            self._listing_executors.clear()
            if self._refresh_executor is not None:
                executors.append(self._refresh_executor)
                self._refresh_executor = None
        for executor in executors:
            executor.shutdown(wait=False, cancel_futures=True)

    def _listing_executor(
        self, backend_name: str, *, foreground: bool = False,
    ) -> Optional[concurrent.futures.ThreadPoolExecutor]:
        with self._listing_executors_lock:
            if self._listing_shut_down:
                return None
            key = (backend_name, foreground)
            executor = self._listing_executors.get(key)
            if executor is None:
                executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self.backends[backend_name].listing_concurrency() if foreground else 1,
                    thread_name_prefix=f"readdir-{backend_name}",
                )
                self._listing_executors[key] = executor
            return executor

    def _list_member(self, backend: Backend, path: str):
        """(names, attrs by name or None) for one member, or the exception it raised."""
        try:
            attrs = backend.listdir_attrs(path)
            listed = None
            if attrs is None:
                names = set(backend.listdir(path))
            else:
                listed = {
                    name: attr for name, attr in attrs
                    if not self.is_hidden_entry(name)
                }
                names = set(listed)
            return {e for e in names if not self.is_hidden_entry(e)}, listed
        except Exception as exc:
            return exc

    def _submit_member_listings(
        self, path: str, background: bool = False,
    ) -> Dict[str, Optional[concurrent.futures.Future]]:
        """Start listing every member; None means list it inline.

        A background refresh does not queue behind a listing it already gave
        up waiting for: that member's future is a failed one. It lists even
        a lone member on the member's executor, so that it can stop waiting.
        """
        futures: Dict[str, Optional[concurrent.futures.Future]] = {}
        if len(self.backends) <= 1 and not background:
            return {name: None for name in self.backends}
        for backend_name, backend in self.backends.items():
            if background:
                with self._listing_executors_lock:
                    hung = backend_name in self._hung_listings
                if hung:
                    skipped: concurrent.futures.Future = concurrent.futures.Future()
                    skipped.set_exception(RuntimeError("member listing still hung"))
                    futures[backend_name] = skipped
                    continue
            executor = self._listing_executor(backend_name, foreground=not background)
            future = None
            if executor is not None:
                try:
                    # In the caller's context, so a listing for a FUSE
                    # request stays interactive on the member's pool.
                    future = executor.submit(
                        contextvars.copy_context().run, self._list_member, backend, path)
                except RuntimeError:
                    # shutdown() raced the submit.
                    future = None
            futures[backend_name] = future
        return futures

    def _abandon_listing(self, backend_name: str, future: concurrent.futures.Future):
        """A background refresh stops waiting for a member's listing.

        One still queued is cancelled; one already running cannot be
        stopped and ends at the member's own timeout. Either way the
        member's worker is busy with something this refresh cannot wait
        for (a hung listing, or a foreground one), so a probe is queued
        behind it: refreshes skip the member (see _submit_member_listings)
        until the probe runs, i.e. until the worker is free. A refresh's
        member listings are never interactive (see _schedule_refresh), so
        an abandoned one holds no reserved channel.
        """
        future.cancel()
        executor = self._listing_executor(backend_name)
        if executor is None:
            return
        try:
            probe = executor.submit(lambda: None)
        except RuntimeError:
            return  # shutdown() raced the submit.
        self.logger.warning(
            "background refresh gave up waiting for %s after %.0fs; "
            "refreshes skip it until its listing worker is free",
            backend_name, self.refresh_member_timeout)
        with self._listing_executors_lock:
            self._hung_listings[backend_name] = probe

        def release(done: concurrent.futures.Future, name: str = backend_name):
            with self._listing_executors_lock:
                if self._hung_listings.get(name) is done:
                    del self._hung_listings[name]

        probe.add_done_callback(release)

    def verify_listing(self, path: str) -> Dict[str, List[str]]:
        """List path, hashing every copy of its names on several members
        again (storage conflicts --verify); return {name: members} for the
        names that queued on more than one member. Calls the members, like
        a readdir that finds no fresh listing."""
        queued: Dict[str, List[str]] = {}
        ticket = self._begin_listing(path)
        try:
            self._list_members(path, ticket, verify_out=queued)
        finally:
            self._end_listing(path)
        return queued

    def _list_members(self, path: str, ticket: _ListingTicket, *, background: bool = False,
                      verify_out: Optional[Dict[str, List[str]]] = None, explicit_result=None) -> List[str]:
        """List the cache and every member, and publish the result unless an
        invalidation of the directory raced it, or a listing that began
        later was published first. Children invalidated meanwhile are
        published as unknown names. verify_out: see verify_listing.

        The members are listed concurrently and outside dir_cache_lock; their
        results are merged under it. The listing's time is when its reads
        began, so its freshness never outlasts what it read. A background
        refresh does no member I/O after shutdown(): a member it would list
        inline counts as failed.
        """

        started_at = time.monotonic()
        listed_wall = time.time()
        futures = self._submit_member_listings(path, background)
        deadline = started_at + self.refresh_member_timeout if background else None

        cache_names = set()
        if explicit_result is None:
            try:
                cache_names = self._local_listing(path)
            except BaseException:
                # No member listing outlives the readdir that started it, so
                # nothing is in flight once FUSE moves on (shutdown() relies on it).
                concurrent.futures.wait([f for f in futures.values() if f is not None])
                raise

        if background and self.progressive_listings and explicit_result is None:
            return self._publish_refresh_as_members_answer(
                path, ticket, started_at, listed_wall, cache_names, futures, deadline,
            )

        outcomes = {}
        for backend_name, future in futures.items():
            if future is None:
                if background and self._listing_shut_down:
                    outcomes[backend_name] = RuntimeError("listing shut down")
                    continue
                outcomes[backend_name] = self._list_member(self.backends[backend_name], path)
                continue
            try:
                if deadline is None:
                    outcomes[backend_name] = future.result()
                else:
                    outcomes[backend_name] = future.result(
                        timeout=max(0.0, deadline - time.monotonic()))
            except concurrent.futures.TimeoutError:
                if future.done() and not future.cancelled():
                    try:
                        outcomes[backend_name] = future.result()  # it just finished
                    except Exception as exc:
                        outcomes[backend_name] = exc
                    continue
                self._abandon_listing(backend_name, future)
                outcomes[backend_name] = TimeoutError(
                    f"{backend_name} did not list {path} in {self.refresh_member_timeout:g}s")
            except Exception as exc:
                # Cancelled by shutdown().
                outcomes[backend_name] = exc

        if explicit_result is not None:
            if self._listing_shut_down or all(isinstance(outcome, Exception) for outcome in outcomes.values()):
                return []
            # Read the local overlay just before publication. Listing
            # generations fence concurrent namespace mutations.
            cache_names = self._local_listing(path)
            explicit_result["status"] = "superseded"
        return self._publish_listing(
            path, ticket, started_at, listed_wall, cache_names, outcomes,
            verify_out=verify_out, explicit_result=explicit_result,
        )

    def _publish_refresh_as_members_answer(self, path, ticket, started_at, listed_wall,
                                           cache_names, futures, deadline):
        pending = {future: member for member, future in futures.items() if future is not None}
        outcomes = {member: RuntimeError("member listing executor unavailable")
                    for member, future in futures.items() if future is None}
        try:
            while pending and not self._listing_shut_down:
                done, _ = concurrent.futures.wait(
                    pending, timeout=max(0.0, deadline - time.monotonic()),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                if not done:
                    break
                for future in done:
                    member = pending.pop(future)
                    try:
                        outcomes[member] = future.result()
                    except Exception as exc:
                        outcomes[member] = exc
                if pending and any(not isinstance(value, Exception) for value in outcomes.values()):
                    self._publish_listing(path, ticket, started_at, listed_wall, cache_names,
                                          outcomes, complete=False)
        finally:
            for future, member in pending.items():
                self._abandon_listing(member, future)
                outcomes[member] = TimeoutError("member did not finish the directory refresh")
        return self._publish_listing(path, ticket, started_at, listed_wall, cache_names, outcomes)

    def _local_listing(self, path: str) -> Set[str]:
        entries = {".", ".."}
        cache_path = self.cache_manager.get_cache_path(path)
        if (cache_path.is_dir() and cache_path.resolve() ==
                self.cache_manager.cache_root.resolve() / path.lstrip("/")):
            entries.update(name for name in os.listdir(cache_path) if not self.is_hidden_entry(name))
        return entries

    def _publish_listing(self, path, ticket, started_at, listed_wall, cache_names, outcomes,
                         *, complete=True, verify_out=None, late_member_names=(), explicit_result=None):
        entries = set(cache_names)
        backend_attrs: Dict[str, Dict[str, dict]] = {}
        member_entries: Dict[str, Set[str]] = {}
        failed: Set[str] = set()
        published_snapshot = None
        with self.dir_cache_lock:
            previous = self.dir_cache.get(path, {})
            for backend_name in self.backends:
                if backend_name not in outcomes:
                    cached = previous.get(backend_name)
                    if cached is not None:
                        member_entries[backend_name] = cached
                    continue
                outcome = outcomes[backend_name]
                if isinstance(outcome, Exception):
                    failed.add(backend_name)
                    cached = previous.get(backend_name)
                    if cached is not None:
                        # Shared with the previous map: these sets are only
                        # ever replaced, never mutated in place.
                        member_entries[backend_name] = cached
                    self.logger.debug(
                        "readdir fallback for %s on backend %s due to %s",
                        path,
                        backend_name,
                        outcome,
                    )
                    continue
                names, listed = outcome
                member_entries[backend_name] = names
                if listed is not None:
                    backend_attrs[backend_name] = listed
        if (self.progressive_listings and complete and self.backends and not member_entries
                and len(cache_names) == 2 and len(failed) == len(self.backends)):
            errors = [member_failure_errno(exc) for exc in outcomes.values()]
            error = next((err for err in errors if err != errno.EHOSTUNREACH), errno.EHOSTUNREACH)
            raise FuseOSError(error)
        for names in member_entries.values():
            entries.update(names)

        # Pending and failed members keep their previous positives. Their
        # attributes remain usable but cannot prove freshness or absence.
        fresh_members = {member for member in member_entries if member in outcomes and member not in failed}
        split_attrs = dict(backend_attrs)
        with self.listing_lock:
            published = self.entry_attrs.get(path)
            if published is not None:
                for member in member_entries.keys() - outcomes.keys() | failed:
                    if member in published[1]:
                        split_attrs[member] = dict(published[1][member])
        size_splits = self._size_splits(member_entries, split_attrs)
        if complete and explicit_result is None:
            queued = self._schedule_directory_checksums(
                path,
                {name: names for name, names in member_entries.items()
                 if name in outcomes and name not in failed},
                backend_attrs,
                size_splits,
                replace=verify_out is not None,
            )
            if verify_out is not None:
                verify_out.update({n: m for n, m in queued.items() if len(m) > 1})
        visible_entries = self._apply_conflict_view(path, entries, member_entries, size_splits)
        ordered_entries = sorted(visible_entries)

        # Published in one step: member names, time, snapshot, view inputs
        # and attributes, under dir_cache_lock and then listing_lock (their
        # order), so no other listing ever sees half of one published.
        # Not published when an invalidation of the directory raced it (the
        # result may predate the change), or when a listing that began
        # later was published first. A child's invalidation costs only that
        # name's attributes (unknown, so stat'd); its listed name stays
        # until the next listing, as after the same invalidation of a
        # published listing. Checked and stored under listing_lock, so
        # forget_listed_attrs (which takes only listing_lock) cannot bump
        # in between.
        # Hold the observation lock from publication through writing the
        # base. A later child mutation must edit that base via its delta.
        with self._observation_lock:
            with self.dir_cache_lock, self.listing_lock:
                if (
                    self._listing_generation[path] == ticket.generation
                    # Manual checksum verification may scan concurrently,
                    # but its older observation cannot settle this view.
                    and (explicit_result is not None or path not in self._explicit_pending)
                    and started_at >= self._listing_as_of.get(path, float("-inf"))
                    # A name split by size was split from sizes read before a
                    # change to it: the listing would show the conflict view
                    # for the whole window (a published listing drops in the
                    # same case, see _forget_listed_name_locked). Equal sizes
                    # read before one copy changed are not caught here or
                    # there (ditz listing-equal-size-duplicate-changed); not
                    # refusing every raced replicated name keeps evictions
                    # and uploads of replicas from starving the listing.
                    and not any(
                        seq > ticket.child_seq and name in size_splits
                        for name, seq in self._child_races.get(path, {}).items())
                ):
                    # Children invalidated since the listing began may have
                    # changed after it read them: their attributes are not
                    # published, and the names are unknown (stat'd).
                    raced = {
                        name for name, seq in self._child_races.get(path, {}).items()
                        if seq > ticket.child_seq
                    }
                    previous_attrs = self.entry_attrs.get(path)
                    if previous_attrs is not None:
                        # A failed member's old, invalidated name remains
                        # unknown until a member observes it again.
                        unobserved = member_entries.keys() - fresh_members
                        unresolved = previous_attrs[2].intersection(
                            set().union(*(member_entries[member] for member in unobserved)))
                        confirmed = set().union(*(member_entries[member] for member in fresh_members))
                        raced.update(unresolved - confirmed)
                    for attrs_by_name in split_attrs.values():
                        for name in raced:
                            attrs_by_name.pop(name, None)
                    self.dir_cache.pop(path, None)  # re-inserted: most recently used
                    self.dir_cache[path] = member_entries
                    self._listing_as_of[path] = started_at
                    previous_snapshot = self.readdir_snapshot.get(path)
                    published_snapshot = (started_at, ordered_entries)
                    self.readdir_snapshot[path] = published_snapshot
                    self._view_inputs[path] = (entries, member_entries, size_splits, listed_wall)
                    # Re-inserted, so it is the most recently used.
                    self.entry_attrs.pop(path, None)
                    self.entry_attrs[path] = (started_at, split_attrs, raced)
                    self._fresh_members[path] = fresh_members
                    if self.desktop_additions is not None:
                        self.desktop_additions.published(path, self.listing_limit)
                    if explicit_result is not None:
                        # Any verifier already in flight keeps its hash work
                        # but cannot publish a listing over this refresh.
                        self._listing_generation[path] += 1
                        # Discard only this directory's child stats. The
                        # publication time also fences stats still in flight.
                        for key in list(self._stat_memo):
                            if key != "/" and (key.rpartition("/")[0] or "/") == path:
                                del self._stat_memo[key]
                        self._explicit_at.pop(path, None)
                        self._explicit_at[path] = _ExplicitPublication(started_at, time.monotonic())
                        if len(self._explicit_at) > self.listing_limit:
                            del self._explicit_at[next(iter(self._explicit_at))]
                        explicit_result["status"] = "partial" if failed else "ok"
                    if (
                        self.desktop_additions is not None and late_member_names
                        and previous_snapshot is not None and previous_snapshot[0] == started_at
                    ):
                        additions = visible_entries.intersection(late_member_names)
                        additions.difference_update(previous_snapshot[1], raced, (".", ".."))
                        self.desktop_additions.record(path, started_at, additions)
                # If this scan lost a race, answer from the committed
                # view. A cold scan with no surviving view must retry.
                current_snapshot = self.readdir_snapshot.get(path)
                # Over the limit, the least recently used go, dir_cache
                # included (watchers never expire a listing). A listing
                # in flight for such a directory is published again.
                while len(self.entry_attrs) > self.listing_limit:
                    dir_path = next(iter(self.entry_attrs))
                    at = self.entry_attrs.pop(dir_path)[0]
                    self.readdir_snapshot.pop(dir_path, None)
                    self._view_inputs.pop(dir_path, None)
                    self._fresh_members.pop(dir_path, None)
                    self.dir_cache.pop(dir_path, None)
                    if self._listing_as_of.get(dir_path) == at:
                        del self._listing_as_of[dir_path]
                # Names of directories whose listing was dropped (expired,
                # size-split) stay as the member-error fallback; past the
                # limit the oldest of those go (directories being listed are spared, so
                # the cache can exceed the limit by that many).
                excess = len(self.dir_cache) - self.listing_limit
                if excess > 0:
                    unlisted = [
                        k for k in self.dir_cache
                        if k not in self.entry_attrs and k not in self._listings_in_flight
                    ]
                    for dir_path in unlisted[:excess]:
                        del self.dir_cache[dir_path]

            if published_snapshot is not None:
                self._persist_observation(path, member_entries)
                return ordered_entries
        if current_snapshot is not None:
            return self._served_snapshot(path, current_snapshot)
        raise _SupersededListing()

    @_member_mutation(1)
    def mkdir(self, path: str, mode: int):
        """Create a directory."""
        resolved = self.resolve_path(path)
        cache_path = resolved.canonical_cache_path

        try:
            cache_path.mkdir(parents=True, exist_ok=False)
            os.chmod(cache_path, mode)

            failures = self._propagate_dir_operation(
                DirOperation.MKDIR,
                resolved.canonical_path,
                backend_hint=resolved.backend_name,
                exclude=self.cache_manager.member_repairs.backends_for([resolved.canonical_path]),
            )

            self.invalidate_dir_cache_entry(resolved.requested_path)
            self.record_local_child(resolved)

            for failed_backend in failures:
                self.sync_manager.queue_dir_sync(
                    resolved.canonical_path,
                    DirOperation.MKDIR,
                    mode=mode,
                    backend_hint=failed_backend,
                    priority=80,
                    force=True,
                )
        except OSError as exc:
            raise FuseOSError(exc.errno)

    @_member_mutation(1)
    def rmdir(self, path: str):
        """Remove a directory."""
        resolved = self.resolve_path(path)
        cache_path = resolved.canonical_cache_path

        try:
            cache_path.rmdir()

            # A member with an open repair at or around this name keeps what
            # it has there: its directory may be the one a missed rename left
            # behind, or another writer's.
            failures = self._propagate_dir_operation(
                DirOperation.RMDIR,
                resolved.canonical_path,
                backend_hint=resolved.backend_name,
                exclude=self.cache_manager.member_repairs.backends_for([resolved.canonical_path]),
            )

            self.invalidate_dir_cache_entry(resolved.requested_path)
            self.record_local_child(resolved)
            self.invalidate_listing_subtree(resolved.canonical_path)

            for failed_backend in failures:
                self.sync_manager.queue_dir_sync(
                    resolved.canonical_path,
                    DirOperation.RMDIR,
                    backend_hint=failed_backend,
                    priority=80,
                    force=True,
                )
        except OSError as exc:
            raise FuseOSError(exc.errno)

    @_member_mutation(1)
    def unlink(self, path: str):
        """Remove a file."""
        resolved = self.resolve_path(path)
        if resolved.backend_name and resolved.backend_name in (
            self.cache_manager.member_repairs.backends_for([resolved.canonical_path])
        ):
            # A conflict view's unlink deletes that member's object, which
            # under an open repair may be the only copy of renamed bytes.
            self.logger.warning("Refusing to delete %s on %s: it has an open member repair",
                           resolved.canonical_path, resolved.backend_name)
            raise FuseOSError(errno.EBUSY)

        try:
            resolved.cache_path.unlink()
            self.cache_manager.mark_cache_size_dirty()

            self.invalidate_dir_cache_entry(resolved.requested_path)
            self.record_local_child(resolved)

            if not resolved.backend_name:
                self.state_manager.delete_file(resolved.canonical_path)
            backend = self.backends.get(resolved.backend_name) if resolved.backend_name else None
            if backend:
                try:
                    backend.delete_file(resolved.canonical_path)
                except Exception:
                    pass
                # Again, now the member has changed: a getattr that stat'd
                # it before the delete must not leave its answer behind.
                self.invalidate_dir_cache_entry(resolved.canonical_path)
        except OSError as exc:
            raise FuseOSError(exc.errno)

    @_member_mutation(2)
    def rename(self, old: str, new: str, on_local_moved: Optional[Callable[[], None]] = None):
        """Rename a file or directory.

        The local move (the cache rename, the index rewrite and the metadata
        xattrs) is one critical section under the index lock, and
        on_local_moved runs at its end, before the members are renamed:
        StorageFS re-points open descriptors there, so a write recording
        itself (under the same lock) sees either the old row at the old path
        or the moved row at the new one, never a path whose row is gone.
        """
        old_resolved = self.resolve_path(old)
        new_resolved = self.resolve_path(new)

        if old_resolved.backend_name != new_resolved.backend_name:
            raise FuseOSError(errno.EXDEV)

        old_cache = old_resolved.canonical_cache_path
        new_cache = new_resolved.canonical_cache_path

        repairs = self.cache_manager.member_repairs
        try:
            # The members the move will be sent to, known before any effect.
            # A link (even to a directory) moves on its own members.
            if old_resolved.backend_name:
                targets = {old_resolved.backend_name} & set(self.backends)
            elif old_cache.is_dir() and not old_cache.is_symlink():
                targets = set(self.backends)
            else:
                targets = set(self.state_manager.get_location_backends(old_resolved.canonical_path))
            # The members where replacing the new name is the requested
            # operation, decided before any effect, on member-specific
            # evidence only (docs/first-member-rename-target.md): the
            # namespace holds a file at the new name and its copy on that
            # member is recorded (a location row). A directory has no such
            # record per member, so a namespace directory at the new name is
            # no evidence of what each member holds there. Every other target
            # gets a rename that refuses rather than replace, or none: no
            # listing, missing or stale, can tell when an object appeared at
            # the new name on a member.
            if (not new_cache.is_dir() or new_cache.is_symlink()) and (
                    os.path.lexists(new_cache) or self.state_manager.get_file_metadata(
                        new_resolved.canonical_path) is not None):
                replace_ok = targets & set(
                    self.state_manager.get_location_backends(new_resolved.canonical_path))
            else:
                replace_ok = set()
            # A member with an open repair at either name holds names the
            # namespace does not describe there: renaming on it could move
            # the object it never moved, or replace it. It is not called.
            fenced = repairs.backends_for(
                [old_resolved.canonical_path, new_resolved.canonical_path]
            ) & targets
            # Durable before any effect (docs/member-rename-repairs.md): a
            # crash from here on leaves this intent, open for every target.
            # If it cannot be written, the rename fails and nothing changed.
            intent = repairs.begin(old_resolved.canonical_path, new_resolved.canonical_path, targets)
            # attempted: the cache rename may have taken effect. It is cleared
            # only when rename(2) itself fails, which has no effect; any other
            # interruption from here on (even an asynchronous one before
            # moved is set) keeps the intent.
            attempted = moved = False
            try:
                with self.state_manager.metadata_lock:
                    # A directory whose files were all evicted is empty in the
                    # cache, so the cache rename of a directory would replace
                    # it; its rows are the only record of those files. (A file
                    # onto a directory fails in the cache rename, EISDIR.)
                    if (old_cache.is_dir() and not old_cache.is_symlink()
                            and self.state_manager.has_rows_below(
                                new_resolved.canonical_path, excluding=old_resolved.canonical_path
                            )):
                        raise OSError(errno.ENOTEMPTY, os.strerror(errno.ENOTEMPTY), new)
                    new_cache.parent.mkdir(parents=True, exist_ok=True)
                    attempted = True
                    try:
                        old_cache.rename(new_cache)
                    except OSError as exc:
                        # Only a refusal is known to have changed nothing;
                        # an I/O error (EIO, say) leaves the outcome unknown.
                        if exc.errno in _RENAME_REFUSALS:
                            attempted = False
                        raise
                    moved = True

                    renamed_entries = self.state_manager.rename_path(
                        old_resolved.canonical_path,
                        new_resolved.canonical_path,
                    )
                    for _, updated in renamed_entries:
                        metadata = self.state_manager.get_file_metadata(updated)
                        if metadata:
                            self.cache_manager.sync_cache_metadata(updated, metadata)
                    if on_local_moved is not None:
                        on_local_moved()
            except BaseException:
                if intent is not None:
                    if moved or attempted:
                        repairs.abandon(intent)
                    else:
                        # Nothing moved and no member was called. A settle
                        # failure leaves the intent (over-fencing) and must
                        # not hide the error that stopped the rename.
                        try:
                            repairs.settle(intent, old_resolved.canonical_path,
                                           new_resolved.canonical_path, {})
                        except Exception:
                            self.logger.exception("Could not settle the intent %s", intent)
                raise
            if intent is not None:
                # The local move is durable before any member is called, so
                # no power loss can undo it after a member took the move and
                # its intent was dropped. A failure here leaves the intent,
                # with no member called.
                # Every directory from the cache root down to both parents,
                # so an entry made earlier and never synced (by this move's
                # mkdir, an earlier mkdir or a fetch) cannot be lost with it.
                try:
                    fsync_directories(
                        *_cache_ancestors(self.cache_manager.cache_root, old_cache.parent),
                        *_cache_ancestors(self.cache_manager.cache_root, new_cache.parent))
                except BaseException:
                    repairs.abandon(intent)
                    raise

            errors: Dict[str, str] = {}
            raised: Dict[str, BaseException] = {}
            failures = self._propagate_dir_operation(
                DirOperation.RENAME,
                old_resolved.canonical_path,
                backend_hint=old_resolved.backend_name,
                new_path=new_resolved.canonical_path,
                backend_names=targets if not old_resolved.backend_name else None,
                exclude=fenced,
                errors=errors,
                noreplace=targets - replace_ok,
                raised=raised,
            )

            # A member that missed the move is never sent it later: by then
            # nothing on it proves the object at the old name is still the
            # one moved here, or that the new name is free there (members
            # change behind the mount), and an intended replacement's member
            # rename replaces its target. The member keeps both names as they are; the
            # intent becomes an open repair for exactly those members.
            missed = {name: self._miss_reason(raised.get(name), errors.get(name, "unknown error"),
                                              name in replace_ok)
                      for name in failures}
            missed.update({
                name: "not renamed: the member has an open repair at these names"
                for name in fenced
            })
            if intent is not None:
                repairs.settle(intent, old_resolved.canonical_path,
                               new_resolved.canonical_path, missed)

            self.invalidate_dir_cache_entry(old_resolved.requested_path)
            self.invalidate_dir_cache_entry(new_resolved.requested_path)
            self.record_local_child(old_resolved)
            self.record_local_child(new_resolved)
            self.invalidate_listing_subtree(old_resolved.canonical_path)
            self.invalidate_listing_subtree(new_resolved.canonical_path)

            if renamed_entries:
                for _, updated in renamed_entries:
                    metadata = self.state_manager.get_file_metadata(updated)
                    # A SYNCING row can only be one whose attempt ended
                    # without settling it (the rename waits for uploads in
                    # flight); nothing else would queue it again.
                    if metadata and metadata.sync_status in (SyncStatus.DIRTY, SyncStatus.SYNCING):
                        self.sync_manager.queue_sync(updated, priority=80, force=True)
        except OSError as exc:
            raise FuseOSError(exc.errno)

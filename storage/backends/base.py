"""
Base storage member abstraction.

Defines the interface and capability surface all storage transports must follow.
"""

import contextvars
import threading
from abc import ABC, abstractmethod
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import Optional, List, Tuple
import errno
import os
from dataclasses import dataclass, replace


# Set while serving a request someone is waiting on: a FUSE operation, or a
# directory listing started by one. Members with a connection pool keep a
# channel for these, so background transfers cannot starve them.
_INTERACTIVE_REQUEST = contextvars.ContextVar("storage_interactive_request", default=False)
# Unlike the interactive class, native FUSE request state must never be
# copied into a listing/background executor's context or another thread.
_CAPACITY_CANCEL_PROBE = threading.local()


@contextmanager
def interactive_request():
    """Mark the calls made inside the with block as interactive."""
    token = _INTERACTIVE_REQUEST.set(True)
    try:
        yield
    finally:
        _INTERACTIVE_REQUEST.reset(token)


@contextmanager
def bulk_request():
    """Use bulk channel admission for a transfer, restoring the caller on exit."""
    token = _INTERACTIVE_REQUEST.set(False)
    try:
        yield
    finally:
        _INTERACTIVE_REQUEST.reset(token)


def is_interactive_request() -> bool:
    return _INTERACTIVE_REQUEST.get()


class CopyBound:
    """A byte cap for the copy_to_local running under bounded_copy.

    A backend whose class sets supports_bounded_copy reads the source
    through one open, writes at most cap bytes, then reads once more: a
    byte past the cap sets grew (it is never written). A copy is then
    finite however fast a writer appends to the source (CTO-208-BOUNDED).
    """

    def __init__(self, cap: int):
        self.cap = cap
        self.grew = False
        self.written = 0
        self.read = 0
        # Stats of the open source itself (fstat), when the backend has them:
        # the version actually copied, whatever its pathname says later.
        self.source_stats: list = []
        self.source_read_denial: Optional[int] = None

    def source_call(self, operation, *args):
        """Record permission errors from calls that act only on the member."""
        try:
            return operation(*args)
        except PermissionError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM):
                self.source_read_denial = exc.errno
            raise


_COPY_BOUND: contextvars.ContextVar = contextvars.ContextVar("copy_bound", default=None)


@contextmanager
def bounded_copy(cap: int):
    """Cap the copy_to_local calls inside to cap bytes (see CopyBound)."""
    bound = CopyBound(cap)
    token = _COPY_BOUND.set(bound)
    try:
        yield bound
    finally:
        _COPY_BOUND.reset(token)


def current_copy_bound() -> Optional[CopyBound]:
    return _COPY_BOUND.get()


COPY_CHUNK = 1 << 20


def copy_bounded_stream(read, write, bound: CopyBound) -> None:
    """Copy from read(n) to write(data) through one open source: at most
    bound.cap bytes written, then one probe read for growth."""
    remaining = bound.cap
    while remaining > 0:
        chunk = bound.source_call(read, min(COPY_CHUNK, remaining))
        if not chunk:
            return
        bound.read += len(chunk)
        write(chunk)
        bound.written += len(chunk)
        remaining -= len(chunk)
    extra = bound.source_call(read, 1)
    if extra:
        bound.read += len(extra)
        bound.grew = True


@contextmanager
def capacity_wait_cancellation(probe):
    """Expose a cancellation probe only for this native callback's lifetime."""
    previous = getattr(_CAPACITY_CANCEL_PROBE, "probe", None)
    _CAPACITY_CANCEL_PROBE.probe = probe
    try:
        yield
    finally:
        _CAPACITY_CANCEL_PROBE.probe = previous


def current_capacity_cancel_probe():
    return getattr(_CAPACITY_CANCEL_PROBE, "probe", None)


@contextmanager
def interactive_wait_cancellation(probe):
    """Let probe end an interactive request's wait for a channel, for this block.

    Separate from capacity_wait_cancellation, which bulk waits poll: an
    interactive request is never cancelled by it. A pool calls
    probe(token, waited) only while an interactive acquisition has to wait
    (never when a channel is free), and once more before it gives up at its
    deadline, then reporting at least the deadline's whole span. token
    identifies the acquisition (a retry is a new one) and waited is the
    time this acquisition has measured in its channel waits. A reason
    returned makes the pool raise BulkCapacityCancelled with it. An
    acquisition that waited and then got a channel calls
    probe(token, waited, granted=True) once, after the channel is held, so
    the last interval is recorded. That call is record-only: it cannot
    refuse the channel, its answer is ignored, and so is anything it
    raises.
    """
    previous = getattr(_CAPACITY_CANCEL_PROBE, "interactive_probe", None)
    _CAPACITY_CANCEL_PROBE.interactive_probe = probe
    try:
        yield
    finally:
        _CAPACITY_CANCEL_PROBE.interactive_probe = previous


def current_interactive_cancel_probe():
    return getattr(_CAPACITY_CANCEL_PROBE, "interactive_probe", None)


def member_generation(st):
    """Best identity observable through the member's stat protocol.

    Remember the observed fields and their resolution. A range handle may
    report fields that the initial stat omitted.
    """
    def timestamp_field(name):
        precise = f"{name}_ns"
        return precise if getattr(st, precise, None) is not None else name

    mtime = timestamp_field("st_mtime")
    if getattr(st, "st_size", None) is None or getattr(st, mtime, None) is None:
        return None
    fields = ("st_size", mtime, timestamp_field("st_ctime"), "st_mode", "st_dev", "st_ino")
    return tuple((field, value) for field in fields if (value := getattr(st, field, None)) is not None)


_EXPECTED_RANGE_GENERATION = contextvars.ContextVar("storage_range_generation", default=None)
_READ_HANDLE_STATS = contextvars.ContextVar("storage_read_handle_stats", default=None)


@contextmanager
def member_read_handle_stats():
    """Collect the attributes of the handle used for this authenticated read."""
    stats = []
    token = _READ_HANDLE_STATS.set(stats)
    try:
        yield stats
    finally:
        _READ_HANDLE_STATS.reset(token)


@contextmanager
def member_range_generation(generation):
    """Pin a range read to the generation observed when its stream opened."""
    if generation is None:
        raise OSError(errno.ESTALE, "member does not report a range generation")
    token = _EXPECTED_RANGE_GENERATION.set(generation)
    try:
        yield
    finally:
        _EXPECTED_RANGE_GENERATION.reset(token)


def read_member_range(handle, offset, size, fstat):
    """Check the actual open file around the read, including reconnect retries."""
    expected = _EXPECTED_RANGE_GENERATION.get()
    samples = _READ_HANDLE_STATS.get()

    def observe(message):
        if expected is None and samples is None:
            return
        observed = fstat()
        if expected is not None and any(getattr(observed, field, None) != value
                                        for field, value in expected):
            raise OSError(errno.ESTALE, message)
        if samples is not None:
            samples.append(observed)

    observe("member generation changed")
    handle.seek(offset)
    data = handle.read(size)
    observe("member generation changed during read")
    return data


class MemberSourceMissing(FileNotFoundError):
    """A member rename found nothing at the old name on the member: nothing
    moved. Raised only on positive evidence (the member's own check of the
    source); any other ENOENT keeps its own cause."""


class ChecksumUnavailable(OSError):
    """The member could not hash the file itself and downloading was not allowed."""


class BackendType(Enum):
    """Type of backend filesystem"""
    LOCAL = "local"
    SSH = "ssh"
    RSYNC = "rsync"
    S3 = "s3"


@dataclass(frozen=True)
class StorageMemberCapabilities:
    """Capabilities exposed by a storage member regardless of transport."""

    range_reads: bool = False
    push_invalidation: bool = False
    transient_connectivity: bool = False


@dataclass(frozen=True)
class WatcherSpec:
    """Transport-specific watcher metadata exposed through a stable interface."""

    group_key: Tuple[object, ...]
    ssh_host: str
    ssh_port: int
    username: Optional[str]
    key_filename: Optional[str]
    remote_path: str
    session_pool: Optional[object] = None


@dataclass
class BackendInfo:
    """Information about a backend filesystem"""
    name: str
    backend_type: BackendType
    transport_is_remote: bool
    capabilities: StorageMemberCapabilities
    speed_priority: int  # Lower is faster (0=fastest local, 100=slowest remote)
    encrypt_all: bool  # Encrypt all files written to this backend
    available: bool  # Is backend currently available/connected
    display_name: Optional[str] = None

    @property
    def is_remote(self) -> bool:
        """Compatibility alias for older reporting code."""
        return self.transport_is_remote


class Backend(ABC):
    """Base class for all backend implementations"""

    # Whether copy_to_local honours bounded_copy (one open, a byte cap). A
    # member without it cannot give a capped fill: that fill fails with
    # EAGAIN rather than copy without a bound (CTO-208-BOUNDED).
    supports_bounded_copy = False

    def __init__(
        self,
        name: str,
        backend_type: BackendType,
        is_remote: bool,
        speed_priority: int,
        capabilities: Optional[StorageMemberCapabilities] = None,
    ):
        self.name = name
        self.display_name: Optional[str] = None
        self.backend_type = backend_type
        self._transport_is_remote = bool(is_remote)
        self._capabilities = capabilities or StorageMemberCapabilities(
            transient_connectivity=is_remote
        )
        self.speed_priority = speed_priority
        self.encrypt_all = False
        self._available = True

    def io_capacity_scope(self) -> object:
        """Identity shared by members drawing on the same channel capacity."""
        return self.name

    def listing_concurrency(self) -> Optional[int]:
        """Configured foreground listing concurrency, or the executor default."""
        return None

    def sync_upload_capacity(self) -> Optional[int]:
        """How many sync uploads this member can carry at once by its own
        configuration, or None when it sets no such limit. Nominal, from
        configuration: never a live probe."""
        return None

    def background_range_capacity(self) -> Optional[int]:
        """The member's limit on concurrent background range reads, if any."""
        return None

    def interactive_wait_budget(self) -> Optional[float]:
        """Seconds an interactive request may wait for a channel, if bounded.

        None for a member whose requests never wait for one.
        """
        return None

    def run_background_range_read(self, virtual_path, fetch):
        """Hold member capacity before claiming a speculative byte range.

        fetch claims and reads the range; local work on the bytes belongs
        after this returns, once the capacity is released.
        """
        return fetch()

    @property
    def label(self) -> str:
        """Human-facing member label with its stable backend identity."""
        return f"{self.display_name} ({self.name})" if self.display_name else self.name

    @property
    def capabilities(self) -> StorageMemberCapabilities:
        return replace(
            self._capabilities,
            push_invalidation=self.supports_push_invalidation(),
        )

    @property
    def transport_is_remote(self) -> bool:
        """Return whether the transport itself is remote, independent of reconnect semantics."""
        return self._transport_is_remote

    def update_capabilities(self, **changes):
        self._capabilities = replace(self._capabilities, **changes)

    @property
    def is_remote(self) -> bool:
        """Compatibility shim for older call sites and tests."""
        return self._capabilities.transient_connectivity

    @is_remote.setter
    def is_remote(self, value: bool):
        self.update_capabilities(transient_connectivity=bool(value))

    def get_info(self) -> BackendInfo:
        """Get backend information"""
        return BackendInfo(
            name=self.name,
            backend_type=self.backend_type,
            transport_is_remote=self.transport_is_remote,
            capabilities=self.capabilities,
            speed_priority=self.speed_priority,
            encrypt_all=self.encrypt_all,
            available=self.is_available(),
            display_name=self.display_name,
        )

    @abstractmethod
    def exists(self, virtual_path: str) -> bool:
        """Check if a file exists on this backend"""
        pass

    def exists_or_raise(self, virtual_path: str) -> bool:
        """Whether the file exists, raising when the member cannot be asked.

        exists() answers False for an unreachable member; a caller that must
        not mistake "unknown" for "absent" (a conflict check before an
        overwrite) uses this instead.
        """
        return self.exists(virtual_path)

    @abstractmethod
    def read_file(self, virtual_path: str, offset: int, size: int) -> bytes:
        """Read data from a file"""
        pass

    @abstractmethod
    def write_file(self, virtual_path: str, data: bytes, offset: int):
        """Write data to a file"""
        pass

    @abstractmethod
    def create_file(self, virtual_path: str):
        """Create a new empty file"""
        pass

    @abstractmethod
    def delete_file(self, virtual_path: str):
        """Delete a file"""
        pass

    @abstractmethod
    def truncate_file(self, virtual_path: str):
        """Truncate a file to zero length (preserve config)"""
        pass

    @abstractmethod
    def get_size(self, virtual_path: str) -> int:
        """Get file size"""
        pass

    @abstractmethod
    def mkdir(self, virtual_path: str):
        """Create a directory"""
        pass

    @abstractmethod
    def rmdir(self, virtual_path: str):
        """Remove a directory"""
        pass

    @abstractmethod
    def listdir(self, virtual_path: str) -> List[str]:
        """List directory contents"""
        pass

    def listdir_attrs(self, virtual_path: str):
        """
        List directory contents with stat-like attributes in one call.

        Returns an iterable of (name, attr_dict) where attr_dict contains
        st_mode, st_size, st_mtime, st_gid, st_uid, st_nlink, and st_atime
        and st_ctime where the member reports them. getattr answers from
        these while the listing is within the readdir TTL.

        Returns None to fall back to listdir + per-entry stat calls.
        Backends should override this to avoid N+1 round trips.
        """
        return None

    @abstractmethod
    def isdir(self, virtual_path: str) -> bool:
        """Check if path is a directory"""
        pass

    @abstractmethod
    def copy_to_local(self, virtual_path: str, local_path: Path):
        """Copy a file from backend to local path (for caching)"""
        pass

    @abstractmethod
    def copy_from_local(self, local_path: Path, virtual_path: str):
        """Copy a local file to backend (for syncing)"""
        pass

    @abstractmethod
    def rename(self, old_virtual_path: str, new_virtual_path: str):
        """Rename or move a path on this backend, replacing the new name.

        Raises MemberSourceMissing when the member has no source: a rename
        that moved nothing is never reported as done.
        """
        pass

    def rename_noreplace(self, old_virtual_path: str, new_virtual_path: str):
        """Rename a path only if nothing is at the new name, atomically.

        For a rename onto a name the namespace did not hold, where an object
        at the new name on this member would be one the mount never knew
        (docs/first-member-rename-target.md). It must be a single operation
        that the member itself refuses when the new name is taken: never a
        check followed by a rename, nor a link followed by an unlink, both
        of which a concurrent writer can slip between. Raises
        FileExistsError when the new name is taken, and MemberSourceMissing
        when the member has no source (nothing was moved). A member with no such
        operation raises OSError(ENOTSUP), and the namespace then leaves it
        alone and records a repair.
        """
        raise OSError(errno.ENOTSUP, "no verified no-replace rename on this member")

    def filesystem_identity(self) -> Optional[Tuple[str, int, int]]:
        """(host, port, device id) of the filesystem holding this member's root.

        Two members with equal identities store on one filesystem. The host is
        the literal string the member was configured with ("" for a local
        member), never resolved. None when unknown or the probe failed;
        callers treat that as "no information", not an error.
        """
        return None

    @abstractmethod
    def get_free_space(self) -> Optional[int]:
        """Get free space in bytes, None if unknown"""
        pass

    def stat(self, virtual_path: str) -> os.stat_result:
        """Get full stat info for a path"""
        raise NotImplementedError

    def lstat(self, virtual_path: str) -> os.stat_result:
        """Stat a path without following a symlink at its last component.

        getattr reports a member's link as a link, as a listing (lstat on
        every member) does. This default delegates to stat, which is right
        only for a backend whose stat does not follow links; one whose stat
        follows them (SSH) must override it.
        """
        return self.stat(virtual_path)

    def readlink(self, virtual_path: str) -> str:
        """The target of the symlink at virtual_path, as stored.

        Raises FileNotFoundError when nothing is there and OSError(EINVAL)
        when it is not a link.
        """
        raise OSError(errno.ENOSYS, "readlink is not supported", virtual_path)

    def symlink(self, target: str, virtual_path: str):
        """Create a symlink at virtual_path whose contents are target.

        Creates the link's parent directories. Raises FileExistsError when
        something is already at virtual_path (a link is never replaced).
        """
        raise OSError(errno.ENOSYS, "symlink is not supported", virtual_path)

    @abstractmethod
    def sync(self):
        """Sync any buffered writes to storage"""
        pass

    def get_dir_mtime(self, virtual_path: str) -> Optional[float]:
        """
        Return directory modification time if available.

        Used for cache validation - if remote mtime is newer than cached,
        a refresh is needed. Default implementation uses stat(); backends
        may override for efficiency.
        """
        try:
            st = self.stat(virtual_path)
            return getattr(st, 'st_mtime', None)
        except Exception:
            return None

    def is_available(self) -> bool:
        """Check if backend is currently available"""
        return self._available

    def set_available(self, available: bool):
        """Set backend availability status"""
        self._available = available

    def supports_range_reads(self) -> bool:
        """Return whether this backend supports offset+size reads."""
        return self.capabilities.range_reads

    def supports_push_invalidation(self) -> bool:
        """Return whether this member can drive push-based invalidation.

        Override ``push_invalidation_spec()`` in subclasses rather than this
        method so watcher eligibility and watcher metadata cannot drift apart.
        """
        return self.push_invalidation_spec() is not None

    def requires_pull_revalidation(self) -> bool:
        """Whether listings need a finite TTL with push invalidation enabled."""
        spec = self.push_invalidation_spec()
        return spec is None or spec.session_pool is not None

    def supports_reconnect_probe(self) -> bool:
        """Return whether this member should be opportunistically reprobed after failure."""
        return self.capabilities.transient_connectivity

    def push_invalidation_spec(self) -> Optional[WatcherSpec]:
        """Return watcher metadata when the transport supports push invalidation."""
        return None

    def watcher_spec(self) -> Optional[WatcherSpec]:
        """Compatibility alias for older call sites."""
        return self.push_invalidation_spec()

    # Optional capabilities -------------------------------------------------
    def get_fast_checksum(self, virtual_path: str, allow_download: bool = True) -> str:
        """
        Compute a checksum on the backend side without routing through the cache.
        Implementations should avoid downloading the full file to the caller.
        With allow_download False, an implementation that would otherwise
        fall back to downloading the file and hashing it locally raises
        ChecksumUnavailable instead when the member's hash gave no digest
        or did not finish, and the original error when the member could not
        be asked at all (connection lost, no channel).
        """
        raise NotImplementedError

    def set_xattr(self, virtual_path: str, name: str, value: bytes):
        """Set an extended attribute on the backend file (best-effort)."""
        raise NotImplementedError

    def get_xattr(self, virtual_path: str, name: str):
        """Get an extended attribute from the backend file (best-effort)."""
        raise NotImplementedError

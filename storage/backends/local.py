"""Local filesystem storage-member implementation."""

import ctypes
import errno
import logging
import os
import shutil
import stat
from pathlib import Path
from typing import List, Optional

from .base import (
    Backend, BackendType, MemberSourceMissing, StorageMemberCapabilities, copy_bounded_stream,
    current_copy_bound, read_member_range,
)
from ..checksums import fast_checksum_file
from ..file_config import XATTR_CONFIG_NAME

# The mount's own state on a cache file (metadata, member baselines, stream
# state): never copied to a member, nor back from one. The config policy
# is the user's and travels with the file.
_INTERNAL_XATTR_PREFIX = "user.storage."


_AT_FDCWD = -100
RENAME_NOREPLACE = 1
# Swap two existing names atomically; both must exist.
RENAME_EXCHANGE = 2


def _load_renameat2():
    try:
        renameat2 = ctypes.CDLL(None, use_errno=True).renameat2
    except (AttributeError, OSError):
        return None
    renameat2.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    return renameat2


_RENAMEAT2 = _load_renameat2()
# A filesystem or kernel without RENAME_NOREPLACE.
NOREPLACE_UNSUPPORTED = frozenset({errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOTSUP})


# Seams for the member's own calls (tests patch these, not os.*).
_lstat = os.lstat
_replace = os.replace


def _source_present(path) -> bool:
    """Whether the member holds something at path: True when lstat succeeds
    (a dangling link counts as present), False only when it fails with
    ENOENT. Any other lookup error (EACCES, EIO) is raised as it is, never
    taken for a missing source."""
    try:
        _lstat(path)
    except FileNotFoundError:
        return False
    return True


def renameat2(src, dst, flags: int) -> bool:
    """One renameat2(src, dst, flags) call, atomic in the kernel.

    True on success, False when dst exists (RENAME_NOREPLACE). Raises
    OSError otherwise, with ENOSYS where libc has no renameat2 and EINVAL
    (among NOREPLACE_UNSUPPORTED) where the filesystem lacks the flag.
    """
    call = _RENAMEAT2
    if call is None:
        raise OSError(errno.ENOSYS, "renameat2 unavailable")
    if call(_AT_FDCWD, os.fsencode(src), _AT_FDCWD, os.fsencode(dst), flags) == 0:
        return True
    err = ctypes.get_errno()
    if flags == RENAME_NOREPLACE and err == errno.EEXIST:
        return False
    raise OSError(err, os.strerror(err), str(src))


def rename_noreplace(src, dst) -> bool:
    """rename(src, dst) unless dst exists: True if renamed, False if dst exists.

    One renameat2(RENAME_NOREPLACE) call, atomic in the kernel. Raises
    OSError, with ENOSYS where libc has no renameat2.
    """
    return renameat2(src, dst, RENAME_NOREPLACE)


def _is_internal_xattr(name: str) -> bool:
    return name.startswith(_INTERNAL_XATTR_PREFIX) and name != XATTR_CONFIG_NAME


# Errors copy2 ignores per xattr: the name cannot be read or written here.
_XATTR_SKIP_ERRNOS = (errno.EPERM, errno.ENOTSUP, errno.ENODATA, errno.EINVAL)


def _listxattr(path) -> List[str]:
    try:
        return os.listxattr(path)
    except OSError as exc:
        if exc.errno in (errno.ENOTSUP, errno.ENODATA, errno.EINVAL):
            return []
        raise


def _copy_file(src: Path, dst: Path, *, download: bool = False):
    """shutil.copy2 without the mount's internal xattrs.

    Bytes, xattrs, mode and times, in copy2's order: the xattrs go before
    the chmod, since changing a user xattr on a file needs write permission
    on it. Internal user.storage.* names are never copied. An existing
    destination keeps its inode, and so its xattrs: its user.storage.*
    names are made to match the source's (internal ones an older copy2
    left, and a config policy since removed). Every other name is only
    copied over, as copy2 does: xattrs other software set on a member file
    stay, and so do ACL entries the source no longer has. Errors copy2
    ignores per name are ignored; others raise, leaving the new bytes with
    partly updated metadata, as copy2 would.

    download (copy_to_local) copies neither security.capability nor the
    set-ID and sticky bits: a member file never becomes privileged on this
    host. That holds for every copy_to_local caller, so a file relayed
    through a download (ReplicationManager.replicate_file, which nothing
    outside the tests calls) reaches its target without them too. Other
    xattrs, POSIX ACLs included, are copied as above.
    """
    bound = current_copy_bound() if download else None
    if bound is None:
        shutil.copyfile(src, dst)
        _copy_file_metadata(src, dst, os.stat(src), download=download)
        return

    # Bound the read using one source open. O_NONBLOCK avoids hanging on a
    # substituted FIFO before fstat verifies the descriptor is regular.
    fd = bound.source_call(os.open, src, os.O_RDONLY | os.O_NONBLOCK)
    try:
        st = bound.source_call(os.fstat, fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, "not a regular file", str(src))
        os.set_blocking(fd, True)
        bound.source_stats.append(st)
        # Unbuffered reads keep the descriptor within cap + 1 bytes.
        fin = os.fdopen(fd, "rb", buffering=0)
    except BaseException:
        os.close(fd)
        raise
    with fin:
        with open(dst, "wb") as fout:
            copy_bounded_stream(fin.read, fout.write, bound)
            # Keep the closing evidence even if the receiver subsequently
            # fails to flush or apply metadata.
            bound.source_stats.append(bound.source_call(os.fstat, fin.fileno()))
        _copy_file_metadata(fin.fileno(), dst, st, download=download)


def _copy_file_metadata(src: Path | int, dst: Path, st: os.stat_result, *, download: bool):
    """Copy supported attributes from the path or still-open source fd."""
    keep = {name for name in _listxattr(src) if not _is_internal_xattr(name)}
    for name in _listxattr(dst):
        if name.startswith(_INTERNAL_XATTR_PREFIX) and name not in keep:
            try:
                os.removexattr(dst, name)
            except OSError as exc:
                if exc.errno not in _XATTR_SKIP_ERRNOS:
                    raise
    if download:
        keep.discard("security.capability")
    for name in sorted(keep):
        try:
            os.setxattr(dst, name, os.getxattr(src, name))
        except OSError as exc:
            if exc.errno not in _XATTR_SKIP_ERRNOS:
                raise
    mode = stat.S_IMODE(st.st_mode)
    if download:
        mode &= 0o777
    os.chmod(dst, mode)
    os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))


class LocalBackend(Backend):
    """Backend for local filesystems"""

    supports_bounded_copy = True

    def __init__(self, name: str, root_path: str, speed_priority: int = 0):
        """
        Initialize local backend

        Args:
            name: Backend identifier
            root_path: Root directory for this backend
            speed_priority: Speed priority (default 0 for local)
        """
        super().__init__(
            name,
            BackendType.LOCAL,
            is_remote=False,
            speed_priority=speed_priority,
            capabilities=StorageMemberCapabilities(range_reads=True),
        )
        self.root_path = Path(root_path).resolve()

        if not self.root_path.exists():
            raise ValueError(f"Root path does not exist: {root_path}")
        if not self.root_path.is_dir():
            raise ValueError(f"Root path is not a directory: {root_path}")

    def _resolve_path(self, virtual_path: str) -> Path:
        """Convert virtual path to real path on this backend"""
        # Remove leading slash for path joining
        relative_path = virtual_path.lstrip('/')
        return self.root_path / relative_path

    def exists(self, virtual_path: str) -> bool:
        """Check if a file exists on this backend"""
        return self._resolve_path(virtual_path).exists()

    def read_file(self, virtual_path: str, offset: int, size: int) -> bytes:
        """Read data from a file"""
        real_path = self._resolve_path(virtual_path)
        with open(real_path, 'rb') as handle:
            return read_member_range(handle, offset, size, lambda: os.fstat(handle.fileno()))

    def write_file(self, virtual_path: str, data: bytes, offset: int):
        """Write data to a file"""
        real_path = self._resolve_path(virtual_path)

        # Ensure parent directory exists
        real_path.parent.mkdir(parents=True, exist_ok=True)

        # Create file if it doesn't exist
        if not real_path.exists():
            real_path.touch()

        with open(real_path, 'r+b') as f:
            f.seek(offset)
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

    def create_file(self, virtual_path: str):
        """Create a new empty file"""
        real_path = self._resolve_path(virtual_path)
        real_path.parent.mkdir(parents=True, exist_ok=True)
        real_path.touch()

    def delete_file(self, virtual_path: str):
        """Delete a file"""
        real_path = self._resolve_path(virtual_path)
        if real_path.exists():
            real_path.unlink()

    def truncate_file(self, virtual_path: str):
        """Truncate a file to zero length (preserve extended attributes)"""
        real_path = self._resolve_path(virtual_path)
        if real_path.exists():
            with open(real_path, 'wb') as f:
                f.truncate(0)

    def get_size(self, virtual_path: str) -> int:
        """Get file size"""
        real_path = self._resolve_path(virtual_path)
        return real_path.stat().st_size

    def mkdir(self, virtual_path: str):
        """Create a directory"""
        real_path = self._resolve_path(virtual_path)
        real_path.mkdir(parents=True, exist_ok=True)

    def rmdir(self, virtual_path: str):
        """Remove a directory"""
        real_path = self._resolve_path(virtual_path)
        if real_path.exists() and real_path.is_dir():
            real_path.rmdir()

    def listdir(self, virtual_path: str) -> List[str]:
        """List directory contents"""
        real_path = self._resolve_path(virtual_path)
        if not real_path.exists() or not real_path.is_dir():
            return []
        return os.listdir(real_path)

    def listdir_attrs(self, virtual_path: str):
        """List directory with attributes using scandir for efficiency."""
        real_path = self._resolve_path(virtual_path)
        if not real_path.exists() or not real_path.is_dir():
            return []
        result = []
        with os.scandir(real_path) as it:
            for entry in it:
                try:
                    st = entry.stat(follow_symlinks=False)
                    result.append((entry.name, {
                        'st_mode': st.st_mode,
                        'st_size': st.st_size,
                        'st_mtime': st.st_mtime,
                        'st_mtime_ns': st.st_mtime_ns,
                        'st_atime': st.st_atime,
                        'st_ctime': st.st_ctime,
                        'st_gid': st.st_gid,
                        'st_uid': st.st_uid,
                        'st_nlink': st.st_nlink,
                    }))
                except FileNotFoundError:
                    # Entry disappeared between scandir and stat
                    continue
        return result

    def isdir(self, virtual_path: str) -> bool:
        """Check if path is a directory"""
        real_path = self._resolve_path(virtual_path)
        return real_path.exists() and real_path.is_dir()

    def copy_to_local(self, virtual_path: str, local_path: Path):
        """Copy a file from backend to local path"""
        real_path = self._resolve_path(virtual_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        _copy_file(real_path, local_path, download=True)

    def copy_from_local(self, local_path: Path, virtual_path: str):
        """Copy a local file to backend"""
        real_path = self._resolve_path(virtual_path)
        real_path.parent.mkdir(parents=True, exist_ok=True)
        _copy_file(local_path, real_path)

    def rename(self, old_virtual_path: str, new_virtual_path: str):
        """Rename a file or directory on the backend."""
        old_path = self._resolve_path(old_virtual_path)
        new_path = self._resolve_path(new_virtual_path)
        # lstat, not exists: a link whose target is elsewhere is still renamed.
        if not _source_present(old_path):
            # Nothing moved: never reported as a move.
            raise MemberSourceMissing(errno.ENOENT, "no source on this member", str(old_path))
        new_path.parent.mkdir(parents=True, exist_ok=True)
        _replace(old_path, new_path)

    def rename_noreplace(self, old_virtual_path: str, new_virtual_path: str):
        """renameat2(RENAME_NOREPLACE): the kernel refuses atomically when
        the new name is taken (FileExistsError). Where the filesystem has no
        such operation it raises OSError(ENOTSUP): no stat-then-rename or
        link-then-unlink fallback, which a concurrent writer could defeat.
        A missing source raises MemberSourceMissing, never a silent success."""
        old_path = self._resolve_path(old_virtual_path)
        new_path = self._resolve_path(new_virtual_path)
        if not _source_present(old_path):
            # Nothing moved: never reported as a move.
            raise MemberSourceMissing(errno.ENOENT, "no source on this member", str(old_path))
        new_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            renamed = rename_noreplace(old_path, new_path)
        except OSError as exc:
            if exc.errno in NOREPLACE_UNSUPPORTED:
                raise OSError(errno.ENOTSUP,
                              f"no-replace rename unsupported here ({os.strerror(exc.errno)})",
                              str(new_path)) from exc
            raise
        if not renamed:
            raise FileExistsError(errno.EEXIST, "an object is already at the new name",
                                  str(new_path))

    def get_free_space(self) -> Optional[int]:
        """Get free space in bytes"""
        try:
            stat = os.statvfs(self.root_path)
            return stat.f_bavail * stat.f_frsize
        except Exception:
            return None

    def stat(self, virtual_path: str) -> os.stat_result:
        return os.lstat(self._resolve_path(virtual_path))

    def lstat(self, virtual_path: str) -> os.stat_result:
        return os.lstat(self._resolve_path(virtual_path))

    def readlink(self, virtual_path: str) -> str:
        return os.readlink(self._resolve_path(virtual_path))

    def symlink(self, target: str, virtual_path: str):
        real_path = self._resolve_path(virtual_path)
        real_path.parent.mkdir(parents=True, exist_ok=True)
        os.symlink(target, real_path)

    def sync(self):
        """Sync any buffered writes to storage"""
        # On Linux, sync specific directory
        try:
            fd = os.open(self.root_path, os.O_RDONLY)
            os.fsync(fd)
            os.close(fd)
        except Exception:
            pass

    def filesystem_identity(self):
        try:
            return ("", 0, os.stat(self.root_path).st_dev)
        except OSError as exc:
            logging.getLogger(__name__).debug(
                "member %s: filesystem probe failed: %s", self.name, exc)
            return None

    def __repr__(self):
        return f"LocalBackend(name={self.name}, root={self.root_path})"

    # ------------------------------------------------------------------ #
    # Optional capabilities used by conflict detection
    # ------------------------------------------------------------------ #
    def get_fast_checksum(self, virtual_path: str, allow_download: bool = True) -> str:
        """Compute checksum directly from the real file without caching.

        A local read is not a download, so allow_download changes nothing.
        """
        real_path = self._resolve_path(virtual_path)
        return fast_checksum_file(real_path)

    def set_xattr(self, virtual_path: str, name: str, value: bytes):
        try:
            os.setxattr(str(self._resolve_path(virtual_path)), name, value)
        except OSError:
            # Best effort; some filesystems may not support xattrs
            pass

    def get_xattr(self, virtual_path: str, name: str):
        try:
            return os.getxattr(str(self._resolve_path(virtual_path)), name)
        except OSError:
            return None

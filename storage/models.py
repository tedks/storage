"""Data models for storage state and placement."""

from dataclasses import asdict, dataclass, fields
from enum import Enum
from fractions import Fraction
from typing import Dict, Optional, Tuple


class SyncStatus(Enum):
    """Status of file synchronization."""

    CLEAN = "clean"  # File is synced to all required members.
    DIRTY = "dirty"  # File has unsynced changes.
    SYNCING = "syncing"  # File is currently being synced.
    ERROR = "error"  # Sync error occurred.
    CONFLICT = "conflict"  # Conflict detected.


@dataclass
class FileMetadata:
    """Metadata for a file in the storage filesystem."""

    virtual_path: str
    size: int
    checksum: Optional[str]
    last_access: float
    last_modified: float
    sync_status: SyncStatus
    replica_count: int
    recomputable: bool
    recompute_cmd: Optional[str]
    encrypted: bool
    encryption_key_id: Optional[str]
    # Bumped by every local modification (StateManager.mark_dirty). Sync-side
    # status changes are conditioned on it, so a write that overlaps an
    # in-flight sync cannot be reported as synced.
    dirty_generation: int = 0
    # The target string of a symbolic link made through the mount; None for
    # a regular file. A link's row is synced by creating the link on the
    # members holding its target (SyncExecutor._process_link_task).
    link_target: Optional[str] = None

    def to_dict(self) -> Dict:
        """Convert to a SQLite-friendly dictionary."""
        payload = asdict(self)
        payload["sync_status"] = self.sync_status.value
        return payload

    @classmethod
    def from_dict(cls, data: Dict) -> "FileMetadata":
        """Build metadata from stored row data."""
        # Only the model's own fields: the index carries columns that are
        # not part of it (StateManager's cache_absent), and may gain more.
        names = {f.name for f in fields(cls)}
        payload = {key: value for key, value in dict(data).items() if key in names}
        payload["sync_status"] = SyncStatus(payload["sync_status"])
        return cls(**payload)


@dataclass
class FileLocation:
    """Tracks where a file currently exists."""

    virtual_path: str
    backend_name: str
    checksum: str
    last_synced: float
    is_cached: bool


@dataclass(frozen=True)
class StreamingKeepAfterClose:
    """When read-ahead outlives the last close of a streaming session.

    The longest contiguous span readers requested must reach any configured
    threshold, or every threshold when match_all is set.
    """

    byte_thresholds: Tuple[int, ...] = ()
    percent_thresholds: Tuple[Fraction, ...] = ()
    match_all: bool = False

    def __post_init__(self):
        if not self.byte_thresholds and not self.percent_thresholds:
            raise ValueError("at least one threshold is required")
        if any(value < 0 for value in self.byte_thresholds):
            raise ValueError("byte thresholds must not be negative")
        if any(not 0 <= value <= 100 for value in self.percent_thresholds):
            raise ValueError("percent thresholds must be between 0 and 100")

    def threshold(self, file_size: int) -> int:
        """The span in bytes a reader must reach on a file of file_size bytes."""
        if self.match_all:
            # Negate the floor of the negative percentage to round up exactly.
            thresholds = self.byte_thresholds + tuple(
                -(-file_size * percent // 100) for percent in self.percent_thresholds
            )
            return min(file_size, max(thresholds))

        # Preserve the rounding of existing comma-separated policies.
        return min(self.byte_thresholds + tuple(
            int(file_size * percent // 100) for percent in self.percent_thresholds
        ))

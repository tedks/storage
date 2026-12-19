"""
File state tracking using SQLite database and extended attributes

This module manages the state of all files in the Storage filesystem, including:
- File checksums and sizes
- Replication status across backing filesystems
- Last access and modification times
- Sync status (clean, dirty, syncing)
- Conflict information
"""

import errno
import math
import os
import threading
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

from .checksums import ChecksumBasis, ChecksumRecord, fast_checksum_file
from .file_config import (
    XATTR_CONFIG_NAME as FILE_CONFIG_XATTR_NAME,
    FileConfig,
    get_file_config,
    get_inherited_config,
    set_file_config,
)
from .models import FileLocation, FileMetadata, SyncStatus


class StateManager:
    """Manages file state in SQLite database"""

    XATTR_CONFIG_NAME = FILE_CONFIG_XATTR_NAME
    ACCESS_FLUSH_INTERVAL_SECONDS = 0.5
    ACCESS_FLUSH_BATCH_SIZE = 256
    WRITE_BATCH_SIZE = 1000
    _MAX_DIRECTORY_OBSERVATION_INVALIDATIONS = 8192

    # Keyset paging over file_locations. The cursor is a row-value comparison on
    # the (virtual_path, backend_name) primary key so each page is an index range
    # seek. The unary + on is_cached stops SQLite from choosing idx_cached, which
    # would re-sort all remaining cached rows for every page (quadratic).
    # tests/test_state.py bounds the work each page does.
    ITER_LOCATIONS_QUERY = """
        SELECT * FROM file_locations
        WHERE (virtual_path, backend_name) > (?, ?)
        ORDER BY virtual_path ASC, backend_name ASC
        LIMIT ?
    """
    ITER_LOCATIONS_BY_CACHE_QUERY = """
        SELECT * FROM file_locations
        WHERE +is_cached = ?
          AND (virtual_path, backend_name) > (?, ?)
        ORDER BY virtual_path ASC, backend_name ASC
        LIMIT ?
    """

    # Every whole-row write goes through this upsert. The content columns
    # (size, checksum, last_modified, sync_status) belong to the row's
    # dirty_generation: when the stored generation is newer than the one in
    # the incoming row, a write() landed after that row was read, and those
    # columns keep the stored values. Policy columns take the new values;
    # an older access stamp never replaces a newer one. These stamps
    # order accesses and can stay ahead of wall time after a correction.
    # Parameters are a _metadata_row tuple.
    _UPSERT_FILES_SQL = '''
        INSERT INTO files
        (virtual_path, size, checksum, last_access, last_modified,
         sync_status, replica_count, recomputable, recompute_cmd,
         encrypted, encryption_key_id, dirty_generation, link_target)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(virtual_path) DO UPDATE SET
            size = CASE WHEN files.dirty_generation > excluded.dirty_generation
                        THEN files.size ELSE excluded.size END,
            checksum = CASE WHEN files.dirty_generation > excluded.dirty_generation
                            THEN files.checksum ELSE excluded.checksum END,
            last_modified = CASE WHEN files.dirty_generation > excluded.dirty_generation
                                 THEN files.last_modified ELSE excluded.last_modified END,
            sync_status = CASE WHEN files.dirty_generation > excluded.dirty_generation
                               THEN files.sync_status ELSE excluded.sync_status END,
            link_target = CASE WHEN files.dirty_generation > excluded.dirty_generation
                               THEN files.link_target ELSE excluded.link_target END,
            dirty_generation = MAX(files.dirty_generation, excluded.dirty_generation),
            last_access = MAX(files.last_access, excluded.last_access),
            replica_count = excluded.replica_count,
            recomputable = excluded.recomputable,
            recompute_cmd = excluded.recompute_cmd,
            encrypted = excluded.encrypted,
            encryption_key_id = excluded.encryption_key_id
    '''

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._db_lock = threading.RLock()
        self._access_lock = threading.RLock()
        self._access_clock_lock = threading.Lock()  # Leaf lock, including under metadata_lock.
        self._pending_access_updates: Dict[str, float] = {}
        self._last_access_flush_mono = time.monotonic()
        # Rows changed by access-time flushes alone (content_change_count).
        self._access_flush_changes = 0
        self._configure_connection()
        self._init_db()
        # The existing last_access index supplies the largest persisted stamp
        # without a table scan, including indexes written by older versions.
        latest = self.conn.execute('SELECT MAX(last_access) FROM files').fetchone()[0]
        self._access_high_water = 0.0 if latest is None else latest
        # member_checksums has its own connection and lock: callers hold
        # StorageFS._checksum_lock across these statements, and readdir
        # takes that lock, so they must not wait behind the index lock
        # (held by eviction across file deletions). A leaf: nothing is
        # taken under it. WAL lets the two connections read concurrently;
        # SQLite's busy timeout orders their writes.
        if db_path == ":memory:":
            # A second connection would open another, empty database.
            self._checksum_conn = self.conn
            self._checksum_db_lock = self._db_lock
        else:
            self._checksum_conn = sqlite3.connect(db_path, check_same_thread=False)
            self._checksum_conn.row_factory = sqlite3.Row
            self._checksum_db_lock = threading.Lock()
            self._configure_connection(self._checksum_conn)

    def _execute_write(self, query: str, params: tuple = ()):
        """Execute a single write statement and commit it atomically."""
        with self._db_lock:
            self.conn.execute(query, params)
            self.conn.commit()

    def _commit_locked(self):
        """Commit the current transaction while the caller holds _db_lock."""
        self.conn.commit()

    def change_count(self) -> int:
        """Rows inserted, updated or deleted through the index connection so far.

        Monotonic for the life of this StateManager (sqlite3 total_changes),
        so an unchanged count means no row of files or file_locations moved
        in between: no CLEAN transition, new row, rename or delete. The
        member_checksums connection is not counted. A caller that cached an
        answer derived from the index compares counts to know it still holds.
        """
        with self._db_lock:
            return self.conn.total_changes

    def content_change_count(self) -> int:
        """change_count less the direct access-time updates.

        An access flush that also clears a cache_absent mark still moves
        the count, since that can change which rows are eligible.
        """
        with self._db_lock:
            return self.conn.total_changes - self._access_flush_changes

    @property
    def metadata_lock(self) -> threading.RLock:
        """The re-entrant lock that orders row writes.

        Hold it across a row write and the mirror of that row into the cache
        file's metadata xattr, so mirrors land in the same order as the
        writes they describe. Without it two writers can mirror their rows in
        the opposite order and leave the xattr describing the older one.
        """
        return self._db_lock

    @property
    def access_lock(self) -> threading.RLock:
        """Order pending access marks with operations that change their paths.

        Take this lock before metadata_lock and before a descriptor lock.
        """
        return self._access_lock

    def _configure_connection(self, conn: Optional[sqlite3.Connection] = None):
        """Configure SQLite pragmas for lower write amplification."""
        conn = conn or self.conn
        pragmas = (
            "PRAGMA journal_mode=WAL",
            "PRAGMA synchronous=NORMAL",
            "PRAGMA temp_store=MEMORY",
            "PRAGMA busy_timeout=5000",
        )
        for pragma in pragmas:
            try:
                conn.execute(pragma)
            except sqlite3.DatabaseError:
                # In-memory DBs and some filesystems may not support all pragmas.
                continue

    def _init_db(self):
        """Initialize database schema"""
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS files (
                virtual_path TEXT PRIMARY KEY,
                size INTEGER NOT NULL,
                checksum TEXT,
                last_access REAL NOT NULL,
                last_modified REAL NOT NULL,
                sync_status TEXT NOT NULL,
                replica_count INTEGER NOT NULL,
                recomputable INTEGER NOT NULL,
                recompute_cmd TEXT,
                encrypted INTEGER NOT NULL,
                encryption_key_id TEXT,
                dirty_generation INTEGER NOT NULL DEFAULT 0,
                link_target TEXT
            );

            CREATE TABLE IF NOT EXISTS file_locations (
                virtual_path TEXT NOT NULL,
                backend_name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                last_synced REAL NOT NULL,
                is_cached INTEGER NOT NULL,
                PRIMARY KEY (virtual_path, backend_name),
                FOREIGN KEY (virtual_path) REFERENCES files(virtual_path)
            );

            CREATE INDEX IF NOT EXISTS idx_last_access ON files(last_access);
            CREATE INDEX IF NOT EXISTS idx_sync_status ON files(sync_status);
            CREATE INDEX IF NOT EXISTS idx_recomputable ON files(recomputable);
            CREATE INDEX IF NOT EXISTS idx_cached ON file_locations(is_cached);

            CREATE TABLE IF NOT EXISTS directory_observations (
                path BLOB PRIMARY KEY,
                observation TEXT NOT NULL,
                observed_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_directory_observed_at
                ON directory_observations(observed_at);
            CREATE TABLE IF NOT EXISTS directory_observation_invalidations (
                parent BLOB NOT NULL,
                child BLOB NOT NULL,
                PRIMARY KEY (parent, child)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS directory_observation_invalidation_counts (
                parent BLOB PRIMARY KEY,
                count INTEGER NOT NULL
            ) WITHOUT ROWID;
            CREATE TRIGGER IF NOT EXISTS count_directory_observation_invalidation
                AFTER INSERT ON directory_observation_invalidations
            BEGIN
                INSERT INTO directory_observation_invalidation_counts VALUES (NEW.parent, 1)
                ON CONFLICT (parent) DO UPDATE SET count = count + 1;
            END;
            CREATE TRIGGER IF NOT EXISTS delete_directory_observation_invalidations
                AFTER DELETE ON directory_observations
            BEGIN
                DELETE FROM directory_observation_invalidations WHERE parent = OLD.path;
                DELETE FROM directory_observation_invalidation_counts WHERE parent = OLD.path;
            END;

            -- Member-side hashes for the conflict view, one per path and
            -- member, valid only while the member still reports the basis
            -- (st_size, st_mtime, st_ctime or NULL) it had when hashed.
            -- Acceleration state: a missing row costs one member hash.
            -- Created on open, so an older index gains it empty.
            CREATE TABLE IF NOT EXISTS member_checksums (
                virtual_path TEXT NOT NULL,
                backend_name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                hashed_at REAL NOT NULL,
                basis_size INTEGER NOT NULL,
                basis_mtime REAL NOT NULL,
                basis_ctime REAL,
                verified_at REAL NOT NULL,
                PRIMARY KEY (virtual_path, backend_name)
            );
            CREATE INDEX IF NOT EXISTS idx_member_checksums_verified
                ON member_checksums(backend_name, verified_at);
        ''')
        # Indexes created before dirty_generation existed get the column
        # appended, at the same default a fresh schema holds.
        columns = {row['name'] for row in self.conn.execute('PRAGMA table_info(files)')}
        if 'dirty_generation' not in columns:
            self.conn.execute(
                'ALTER TABLE files ADD COLUMN dirty_generation INTEGER NOT NULL DEFAULT 0'
            )
        # Likewise link_target (NULL: a regular file), from before links
        # replicated.
        if 'link_target' not in columns:
            self.conn.execute('ALTER TABLE files ADD COLUMN link_target TEXT')
        # cache_absent = 1: eviction found no regular cache file for the
        # row, and nothing has written the row since. A hint for the
        # eviction scan (iter_lru_paths), never the record of anything: a
        # rebuilt index starts every row at 0, which costs one full scan.
        # Not part of FileMetadata (from_dict keeps only its own fields).
        # To roll an index back to a build without the column:
        #   DROP INDEX idx_cache_eviction_candidates;
        #   DROP TRIGGER files_cache_absent_clear;
        #   ALTER TABLE files DROP COLUMN cache_absent;
        if 'cache_absent' not in columns:
            self.conn.execute(
                'ALTER TABLE files ADD COLUMN cache_absent INTEGER NOT NULL DEFAULT 0'
            )
        # The side table and the first eviction index of this branch, never
        # released; dropped so an index opened by that build converges.
        self.conn.executescript('''
            DROP TRIGGER IF EXISTS cache_absent_on_insert;
            DROP TRIGGER IF EXISTS cache_absent_on_update;
            DROP TRIGGER IF EXISTS cache_absent_on_delete;
            DROP TABLE IF EXISTS cache_absent;
            DROP INDEX IF EXISTS idx_cache_eviction;
        ''')
        # The predicate is exactly the scan's filters, so the scan reads
        # only live candidates: marked and size-0 rows are not in it.
        self.conn.execute('''
            CREATE INDEX IF NOT EXISTS idx_cache_eviction_candidates
            ON files(sync_status, recomputable, last_access, virtual_path)
            WHERE link_target IS NULL AND size > 0 AND cache_absent = 0
        ''')
        # Any write to a marked row clears the mark, except the marking
        # write itself (0 to 1, which this WHEN excludes) and this
        # trigger's own clear (1 to 0). That covers the upsert's ON
        # CONFLICT DO UPDATE (which leaves the column alone), mark_dirty,
        # publish_sync_status, record_cached_stat, a rename's rewrite of
        # virtual_path and the access batch's UPDATE of last_access. An
        # INSERT OR REPLACE re-inserts at the default 0. A fetch, a
        # streaming finalize, a create, or a write updates the row after
        # placing bytes in the cache.
        # For a recompute, the access batch's UPDATE after a successful
        # open clears the mark on any existing row. A mismatching CLEAN
        # row's contents are healed on a subsequent open.
        # The clear terminates whether or not recursive_triggers is on: its
        # own 1-to-0 update fails the WHEN.
        self.conn.execute('''
            CREATE TRIGGER IF NOT EXISTS files_cache_absent_clear
            AFTER UPDATE ON files
            WHEN OLD.cache_absent = 1 AND NEW.cache_absent = 1
            BEGIN
                UPDATE files SET cache_absent = 0 WHERE rowid = NEW.rowid;
            END
        ''')
        self.conn.execute('''
            CREATE INDEX IF NOT EXISTS idx_clean_cache_access
            ON files(sync_status, last_access, virtual_path)
            WHERE link_target IS NULL AND size > 0 AND cache_absent = 0
        ''')
        self.conn.commit()

    def _flush_access_updates(self, force: bool = False):
        """Flush pending access-time updates in a single commit."""
        with self._access_lock:
            if not self._pending_access_updates:
                return

            now_mono = time.monotonic()
            should_flush = (
                force
                or len(self._pending_access_updates) >= self.ACCESS_FLUSH_BATCH_SIZE
                or (now_mono - self._last_access_flush_mono) >= self.ACCESS_FLUSH_INTERVAL_SECONDS
            )
            if not should_flush:
                return

            rows = [(ts, path) for path, ts in self._pending_access_updates.items()]
            with self._db_lock:
                updated = self.conn.executemany(
                    'UPDATE files SET last_access = MAX(last_access, ?) WHERE virtual_path = ?',
                    rows
                ).rowcount
                self.conn.commit()
                # Count just the direct updates. The cache_absent trigger
                # can also make a row eligible, which is a content change.
                self._access_flush_changes += updated
            self._pending_access_updates.clear()
            self._last_access_flush_mono = now_mono

    def get_file_metadata(self, virtual_path: str) -> Optional[FileMetadata]:
        """Get metadata for a file"""
        with self._db_lock:
            cursor = self.conn.execute(
                'SELECT * FROM files WHERE virtual_path = ?',
                (virtual_path,)
            )
            row = cursor.fetchone()
        if not row:
            return None

        return FileMetadata(
            virtual_path=row['virtual_path'],
            size=row['size'],
            checksum=row['checksum'],
            last_access=row['last_access'],
            last_modified=row['last_modified'],
            sync_status=SyncStatus(row['sync_status']),
            replica_count=row['replica_count'],
            recomputable=bool(row['recomputable']),
            recompute_cmd=row['recompute_cmd'],
            encrypted=bool(row['encrypted']),
            encryption_key_id=row['encryption_key_id'],
            dirty_generation=row['dirty_generation'],
            link_target=row['link_target'],
        )

    def set_file_metadata(self, metadata: FileMetadata):
        """Store or update file metadata.

        Content columns from a snapshot older than the stored row do not
        move it backwards (see _UPSERT_FILES_SQL). Use mark_dirty to record
        a modification and publish_sync_status to report a sync outcome;
        both are conditioned on the generation instead of overwriting it.
        Callers that then mirror the row into the xattr must mirror a
        re-read of the row, not this snapshot (CacheManager.store_file_metadata).
        """
        self._execute_write(self._UPSERT_FILES_SQL, self._metadata_row(metadata))

    def mark_dirty(self, virtual_path: str, *, size: int, last_modified: float) -> Optional[int]:
        """Record a local modification of a file in one statement.

        Sets DIRTY with the new size and mtime and bumps dirty_generation.
        Every sync-side status change goes through publish_sync_status, which
        is conditioned on the generation it read, so a write that overlaps an
        in-flight sync leaves the file DIRTY. Returns the new generation, or
        None when the path has no row.
        """
        with self._db_lock:
            cursor = self.conn.execute(
                '''
                UPDATE files
                SET sync_status = ?, size = ?, last_modified = ?,
                    dirty_generation = dirty_generation + 1
                WHERE virtual_path = ?
                ''',
                (SyncStatus.DIRTY.value, size, last_modified, virtual_path),
            )
            if cursor.rowcount == 0:
                self.conn.commit()
                return None
            row = self.conn.execute(
                'SELECT dirty_generation FROM files WHERE virtual_path = ?',
                (virtual_path,),
            ).fetchone()
            self.conn.commit()
        return int(row['dirty_generation'])

    def mark_dirty_from_cache_file(self, virtual_path: str, cache_path: Path) -> Optional[int]:
        """mark_dirty with the cache file's current size and mtime.

        The stat is taken under the database lock, so concurrent writers
        record their stats in the order they update the row: the row never
        ends up holding a stat older than the one it held before.
        """
        with self._db_lock:
            st = os.lstat(str(cache_path))
            return self.mark_dirty(virtual_path, size=st.st_size, last_modified=st.st_mtime)

    def record_cached_stat(
        self,
        virtual_path: str,
        generation: int,
        *,
        size: int,
        last_modified: float,
        clear_checksum: bool = False,
    ) -> bool:
        """Bring a row's recorded stat up to a cache file that holds synced content.

        For a refetch after eviction: the transfer does not keep the mtime,
        and the row's stat must describe the file on disk or the file looks
        like a lost write. Touches size and last_modified
        (and, with clear_checksum, drops the checksum: a refresh installed
        another version, which the old checksum never describes), and only
        WHERE dirty_generation = `generation`, so a write recorded since the
        caller read the row is left alone. Returns whether it applied.
        """
        with self._db_lock:
            cursor = self.conn.execute(
                '''
                UPDATE files
                SET size = ?, last_modified = ?,
                    checksum = CASE WHEN ? THEN NULL ELSE checksum END
                WHERE virtual_path = ? AND dirty_generation = ?
                ''',
                (size, last_modified, 1 if clear_checksum else 0,
                 virtual_path, generation),
            )
            self.conn.commit()
            return cursor.rowcount == 1

    def publish_sync_status(
        self,
        virtual_path: str,
        generation: int,
        status: SyncStatus,
        *,
        checksum: Optional[str] = None,
    ) -> bool:
        """Set a sync-side status if the file has not been written since `generation`.

        Returns False and changes nothing when dirty_generation has moved on:
        a write() landed after the caller read the row, and the DIRTY it set
        must stand. A checksum, when given, is recorded with the status.
        """
        with self._db_lock:
            cursor = self.conn.execute(
                '''
                UPDATE files
                SET sync_status = ?, checksum = COALESCE(?, checksum)
                WHERE virtual_path = ? AND dirty_generation = ?
                ''',
                (status.value, checksum, virtual_path, generation),
            )
            self.conn.commit()
            return cursor.rowcount == 1

    def clear_location_checksums(self, virtual_path: str) -> None:
        """Forget every location's checksum for a path (another version was
        installed; the old checksums describe nothing that is there)."""
        with self._db_lock:
            self.conn.execute(
                "UPDATE file_locations SET checksum = '' WHERE virtual_path = ?",
                (virtual_path,),
            )
            self.conn.commit()

    def get_file_locations(self, virtual_path: str) -> List[FileLocation]:
        """Get all locations where a file is stored"""
        with self._db_lock:
            cursor = self.conn.execute(
                'SELECT * FROM file_locations WHERE virtual_path = ?',
                (virtual_path,)
            )
            rows = cursor.fetchall()
        return [
            FileLocation(
                virtual_path=row['virtual_path'],
                backend_name=row['backend_name'],
                checksum=row['checksum'],
                last_synced=row['last_synced'],
                is_cached=bool(row['is_cached'])
            )
            for row in rows
        ]

    def get_all_file_metadata(self) -> List[FileMetadata]:
        """Return all file metadata rows."""
        self._flush_access_updates(force=True)
        with self._db_lock:
            cursor = self.conn.execute('SELECT * FROM files ORDER BY virtual_path ASC')
            rows = cursor.fetchall()
        return [FileMetadata.from_dict(dict(row)) for row in rows]

    def iter_file_metadata(self, batch_size: int = WRITE_BATCH_SIZE) -> Iterator[FileMetadata]:
        """Yield file metadata rows in bounded batches."""
        self._flush_access_updates(force=True)
        last_path = ""
        while True:
            with self._db_lock:
                cursor = self.conn.execute(
                    '''
                    SELECT * FROM files
                    WHERE virtual_path > ?
                    ORDER BY virtual_path ASC
                    LIMIT ?
                    ''',
                    (last_path, batch_size),
                )
                rows = cursor.fetchall()

            if not rows:
                break

            for row in rows:
                yield FileMetadata.from_dict(dict(row))
            last_path = rows[-1]['virtual_path']

    def count_file_metadata(self) -> int:
        """Return the number of file metadata rows."""
        self._flush_access_updates(force=True)
        with self._db_lock:
            cursor = self.conn.execute('SELECT COUNT(*) AS count FROM files')
            return int(cursor.fetchone()['count'])

    def get_all_file_locations(self, is_cached: Optional[bool] = None) -> List[FileLocation]:
        """Return all file location rows, optionally filtered by cache membership."""
        query = 'SELECT * FROM file_locations'
        params: tuple = ()
        if is_cached is not None:
            query += ' WHERE is_cached = ?'
            params = (int(is_cached),)
        query += ' ORDER BY virtual_path ASC, backend_name ASC'

        with self._db_lock:
            cursor = self.conn.execute(query, params)
            rows = cursor.fetchall()

        return [
            FileLocation(
                virtual_path=row['virtual_path'],
                backend_name=row['backend_name'],
                checksum=row['checksum'],
                last_synced=row['last_synced'],
                is_cached=bool(row['is_cached'])
            )
            for row in rows
        ]

    def iter_file_locations(
        self,
        is_cached: Optional[bool] = None,
        batch_size: int = WRITE_BATCH_SIZE,
    ) -> Iterator[FileLocation]:
        """Yield file location rows in bounded batches (see ITER_LOCATIONS_QUERY)."""
        last_path = ""
        last_backend = ""
        while True:
            params: tuple
            if is_cached is None:
                query = self.ITER_LOCATIONS_QUERY
                params = (last_path, last_backend, batch_size)
            else:
                query = self.ITER_LOCATIONS_BY_CACHE_QUERY
                params = (int(is_cached), last_path, last_backend, batch_size)

            with self._db_lock:
                cursor = self.conn.execute(query, params)
                rows = cursor.fetchall()

            if not rows:
                break

            for row in rows:
                yield FileLocation(
                    virtual_path=row['virtual_path'],
                    backend_name=row['backend_name'],
                    checksum=row['checksum'],
                    last_synced=row['last_synced'],
                    is_cached=bool(row['is_cached'])
                )
            last_path = rows[-1]['virtual_path']
            last_backend = rows[-1]['backend_name']

    def get_location_backends(self, virtual_path: str, recursive: bool = False) -> Set[str]:
        """
        Return backend names that currently hold the path or subtree.

        Cache-only entries are excluded because callers use this to decide which
        remote backends need a path transform such as rename.
        """
        path = self._normalize_virtual_path(virtual_path)
        params: tuple
        query = 'SELECT DISTINCT backend_name FROM file_locations WHERE is_cached = 0 AND virtual_path = ?'
        params = (path,)
        if recursive:
            query = (
                'SELECT DISTINCT backend_name FROM file_locations '
                'WHERE is_cached = 0 AND (virtual_path = ? OR virtual_path LIKE ?)'
            )
            params = (path, f"{path}/%")

        with self._db_lock:
            cursor = self.conn.execute(query, params)
            rows = cursor.fetchall()

        return {row['backend_name'] for row in rows}

    def add_file_location(self, location: FileLocation):
        """Record that a file exists on a backend"""
        self._execute_write('''
            INSERT OR REPLACE INTO file_locations
            (virtual_path, backend_name, checksum, last_synced, is_cached)
            VALUES (?, ?, ?, ?, ?)
        ''', (
            location.virtual_path,
            location.backend_name,
            location.checksum,
            location.last_synced,
            int(location.is_cached)
        ))

    def _metadata_row(self, metadata: FileMetadata) -> tuple:
        self._observe_access_stamp(metadata.last_access)
        return (
            metadata.virtual_path,
            metadata.size,
            metadata.checksum,
            metadata.last_access,
            metadata.last_modified,
            metadata.sync_status.value,
            metadata.replica_count,
            int(metadata.recomputable),
            metadata.recompute_cmd,
            int(metadata.encrypted),
            metadata.encryption_key_id,
            metadata.dirty_generation,
            metadata.link_target,
        )

    @staticmethod
    def _location_row(location: FileLocation) -> tuple:
        return (
            location.virtual_path,
            location.backend_name,
            location.checksum,
            location.last_synced,
            int(location.is_cached),
        )

    def _insert_metadata_rows_locked(self, rows: List[tuple], *, table_name: str = "files"):
        if not rows:
            return
        if table_name not in {"files", "replacement_files"}:
            raise ValueError(f"unsupported metadata table: {table_name}")
        self.conn.executemany(
            f'''
            INSERT INTO {table_name}
            (virtual_path, size, checksum, last_access, last_modified,
             sync_status, replica_count, recomputable, recompute_cmd,
             encrypted, encryption_key_id, dirty_generation, link_target)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''',
            rows,
        )

    def _insert_location_rows_locked(self, rows: List[tuple], *, table_name: str = "file_locations"):
        if not rows:
            return
        if table_name not in {"file_locations", "replacement_file_locations"}:
            raise ValueError(f"unsupported location table: {table_name}")
        self.conn.executemany(
            f'''
            INSERT INTO {table_name}
            (virtual_path, backend_name, checksum, last_synced, is_cached)
            VALUES (?, ?, ?, ?, ?)
            ''',
            rows,
        )

    def replace_backend_locations_for_paths(
        self,
        backend_name: str,
        virtual_paths: List[str],
        locations: List[FileLocation],
        *,
        is_cached: bool,
    ):
        """Replace location rows for one backend, scoped to the provided paths only."""
        normalized_paths = [self._normalize_virtual_path(path) for path in virtual_paths]

        with self._db_lock:
            if normalized_paths:
                self.conn.executemany(
                    'DELETE FROM file_locations WHERE backend_name = ? AND is_cached = ? AND virtual_path = ?',
                    [
                        (backend_name, int(is_cached), path)
                        for path in normalized_paths
                    ],
                )

            if locations:
                self.conn.executemany(
                    '''
                    INSERT INTO file_locations
                    (virtual_path, backend_name, checksum, last_synced, is_cached)
                    VALUES (?, ?, ?, ?, ?)
                    ''',
                    [
                        (
                            location.virtual_path,
                            location.backend_name,
                            location.checksum,
                            location.last_synced,
                            int(location.is_cached),
                        )
                        for location in locations
                    ],
                )

            self.conn.commit()

    def apply_reprobe_backend_update(
        self,
        *,
        promoted_metadata: List[FileMetadata],
        backend_name: str,
        virtual_paths: List[str],
        locations: List[FileLocation],
        is_cached: bool,
    ):
        """Atomically apply reprobe metadata promotions and backend location replacement."""
        normalized_paths = [self._normalize_virtual_path(path) for path in virtual_paths]

        with self._db_lock:
            try:
                if promoted_metadata:
                    # Promotions come from an earlier scan of the index; the
                    # upsert keeps any content a write recorded since.
                    self.conn.executemany(
                        self._UPSERT_FILES_SQL,
                        [self._metadata_row(metadata) for metadata in promoted_metadata],
                    )

                if normalized_paths:
                    self.conn.executemany(
                        'DELETE FROM file_locations WHERE backend_name = ? AND is_cached = ? AND virtual_path = ?',
                        [
                            (backend_name, int(is_cached), path)
                            for path in normalized_paths
                        ],
                    )

                if locations:
                    self.conn.executemany(
                        '''
                        INSERT INTO file_locations
                        (virtual_path, backend_name, checksum, last_synced, is_cached)
                        VALUES (?, ?, ?, ?, ?)
                        ''',
                        [
                            (
                                location.virtual_path,
                                location.backend_name,
                                location.checksum,
                                location.last_synced,
                                int(location.is_cached),
                            )
                            for location in locations
                        ],
                    )
                self._commit_locked()
            except Exception:
                self.conn.rollback()
                raise

    def remove_file_location(self, virtual_path: str, backend_name: str):
        """Remove a file location"""
        self._execute_write(
            'DELETE FROM file_locations WHERE virtual_path = ? AND backend_name = ?',
            (virtual_path, backend_name)
        )

    @staticmethod
    def _normalize_virtual_path(path: str) -> str:
        """Ensure virtual paths consistently start with '/' and have no trailing slash."""
        if not path:
            return '/'
        if not path.startswith('/'):
            path = '/' + path
        if len(path) > 1 and path.endswith('/'):
            path = path.rstrip('/')
        return path

    @staticmethod
    def _subtree(root: str, below_only: bool = False) -> Tuple[str, Tuple[str, ...]]:
        """A WHERE clause for virtual_path at root (unless below_only) or below it.

        A range on the primary key, not LIKE: exact for names holding '_' or
        '%', and indexed. '0' is the byte after '/', so the range holds
        exactly the paths that start with root + '/' under SQLite's
        default BINARY collation, which virtual_path uses. root is
        normalized and not '/'.
        """
        below = '(virtual_path > ? AND virtual_path < ?)'
        params = (root + '/', root + '0')
        if below_only:
            return below, params
        return f'(virtual_path = ? OR {below})', (root,) + params

    def _has_rows_below(self, path: str, excluding: str) -> bool:
        below, below_params = self._subtree(path, below_only=True)
        source, source_params = self._subtree(excluding)
        cursor = self.conn.execute(
            f'SELECT 1 FROM files WHERE {below} AND NOT {source} LIMIT 1',
            below_params + source_params,
        )
        return cursor.fetchone() is not None

    def has_rows_below(self, virtual_path: str, excluding: str) -> bool:
        """Whether files rows exist strictly below virtual_path, other than
        at or below excluding (a rename's source)."""
        path = self._normalize_virtual_path(virtual_path)
        excluding = self._normalize_virtual_path(excluding)
        if '/' in (path, excluding):
            raise ValueError("root is not a rename endpoint")
        with self._db_lock:
            return self._has_rows_below(path, excluding)

    def flush_access_times(self) -> None:
        """Persist queued access times against the rows at their current names."""
        self._flush_access_updates(force=True)

    def rename_path(self, old_virtual_path: str, new_virtual_path: str) -> List[Tuple[str, str]]:
        """Rename metadata entries from old path (and descendants) to new path.

        Like rename(2), the move replaces what was at the new path: a file,
        or an empty directory. A directory is empty only if no files rows
        lie below it (a file evicted from the cache keeps its row), else
        this raises OSError(ENOTEMPTY) and changes nothing; the caller
        checks has_rows_below before moving the cache. The destination's
        row and location rows are dropped in the same transaction as the
        move, with any location rows below it, which no files row owns, so
        they cannot collide with the moved ones. That happens even when the
        source has no rows: the cache move has replaced the destination
        already. Root is never an endpoint (ValueError). Returns (old, new)
        for every files row moved.
        """
        old_path = self._normalize_virtual_path(old_virtual_path)
        new_path = self._normalize_virtual_path(new_virtual_path)
        if '/' in (old_path, new_path):
            raise ValueError("root is not a rename endpoint")

        if old_path == new_path:
            return []

        rename_map: List[Tuple[str, str]] = []
        with self._db_lock:
            try:
                if self._has_rows_below(new_path, old_path):
                    raise OSError(errno.ENOTEMPTY, os.strerror(errno.ENOTEMPTY), new_path)
                self.conn.execute('DELETE FROM files WHERE virtual_path = ?', (new_path,))
                target, target_params = self._subtree(new_path)
                source, source_params = self._subtree(old_path)
                self.conn.execute(
                    f'DELETE FROM file_locations WHERE {target} AND NOT {source}',
                    target_params + source_params,
                )

                cursor = self.conn.execute(
                    f'SELECT virtual_path FROM files WHERE {source}', source_params
                )
                for row in cursor.fetchall():
                    current_path = row['virtual_path']
                    rename_map.append((current_path, new_path + current_path[len(old_path):]))

                for original, updated in rename_map:
                    self.conn.execute(
                        'UPDATE files SET virtual_path = ? WHERE virtual_path = ?',
                        (updated, original)
                    )
                    self.conn.execute(
                        'UPDATE file_locations SET virtual_path = ? WHERE virtual_path = ?',
                        (updated, original)
                    )
                self.conn.commit()
            except BaseException:
                self.conn.rollback()
                raise

        return rename_map

    def rename_file(self, old_virtual_path: str, new_virtual_path: str):
        """Rename a single file entry (alias for rename_path)."""
        self.rename_path(old_virtual_path, new_virtual_path)

    # ------------------------------------------------------------------ #
    # Member checksums (the conflict view's persisted hashes)
    # ------------------------------------------------------------------ #
    @staticmethod
    def _member_checksum_record(row) -> ChecksumRecord:
        basis: ChecksumBasis = (row['basis_size'], row['basis_mtime'], row['basis_ctime'])
        return ChecksumRecord(checksum=row['checksum'], timestamp=row['hashed_at'], basis=basis)

    def get_member_checksum(self, virtual_path: str, backend_name: str) -> Optional[ChecksumRecord]:
        """The persisted hash of virtual_path on backend_name, or None.

        The caller compares its basis with the member's current one: a row
        whose basis differs describes an older file.
        """
        with self._checksum_db_lock:
            row = self._checksum_conn.execute(
                'SELECT * FROM member_checksums WHERE virtual_path = ? AND backend_name = ?',
                (virtual_path, backend_name),
            ).fetchone()
        return self._member_checksum_record(row) if row else None

    def put_member_checksum(self, virtual_path: str, backend_name: str, record: ChecksumRecord):
        """Persist a verified hash with its basis, replacing the path's row
        for the member; it counts as verified at record.timestamp.

        Only a digest taken from a known basis is worth keeping: an
        unverified record or one without a basis is refused (ValueError).
        """
        if record.checksum is None or record.basis is None:
            raise ValueError("only a digest with a basis is persisted")
        size, mtime, ctime = record.basis
        with self._checksum_db_lock:
            self._checksum_conn.execute(
                '''
                INSERT OR REPLACE INTO member_checksums
                (virtual_path, backend_name, checksum, hashed_at,
                 basis_size, basis_mtime, basis_ctime, verified_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''',
                (virtual_path, backend_name, record.checksum, record.timestamp,
                 size, mtime, ctime, record.timestamp),
            )
            self._checksum_conn.commit()

    def mark_member_checksum_verified(self, virtual_path: str, backend_name: str,
                                      checksum: str, verified_at: float) -> bool:
        """Move a row's verified_at forward if it still holds checksum.

        For a re-verify that found the same digest: a row replaced since the
        re-verify read it is left alone. Returns whether it applied.
        """
        with self._checksum_db_lock:
            cursor = self._checksum_conn.execute(
                '''
                UPDATE member_checksums SET verified_at = MAX(verified_at, ?)
                WHERE virtual_path = ? AND backend_name = ? AND checksum = ?
                ''',
                (verified_at, virtual_path, backend_name, checksum),
            )
            self._checksum_conn.commit()
            return cursor.rowcount == 1

    def delete_member_checksums(self, virtual_paths: Iterable[str], *, subtree: bool = False,
                                backend_name: Optional[str] = None):
        """Drop the persisted hashes of virtual_paths (with subtree, also of
        everything under them), for every member or only backend_name."""
        member_clause = '' if backend_name is None else ' AND backend_name = ?'
        member_args: tuple = () if backend_name is None else (backend_name,)
        with self._checksum_db_lock:
            for path in set(virtual_paths):
                self._checksum_conn.execute(
                    'DELETE FROM member_checksums WHERE virtual_path = ?' + member_clause,
                    (path,) + member_args,
                )
                if subtree:
                    # A range, not LIKE: names may hold % and _. '0' sorts
                    # right after '/', so the range is exactly path/*.
                    prefix = path.rstrip('/')
                    self._checksum_conn.execute(
                        'DELETE FROM member_checksums WHERE virtual_path > ? AND virtual_path < ?'
                        + member_clause,
                        (prefix + '/', prefix + '0') + member_args,
                    )
            self._checksum_conn.commit()

    def oldest_member_checksum(self, backend_name: str, verified_before: float,
                               exclude: Iterable[str] = ()) -> Optional[Tuple[str, ChecksumRecord, float]]:
        """The backend's row verified longest ago, if before verified_before
        and its path has a row on another member too (a name the conflict
        view compares; one recorded on a single member is never shown as a
        conflict on its own), skipping paths in exclude:
        (virtual_path, record, verified_at), else None.

        Walks the (backend_name, verified_at) index in order, checking each
        row's path by primary key, in pages.
        """
        exclude = set(exclude)
        offset = 0
        page = 64
        while True:
            with self._checksum_db_lock:
                rows = self._checksum_conn.execute(
                    '''
                    SELECT * FROM member_checksums AS m
                    WHERE m.backend_name = ? AND m.verified_at < ?
                      AND EXISTS (SELECT 1 FROM member_checksums AS o
                                  WHERE o.virtual_path = m.virtual_path
                                    AND o.backend_name != m.backend_name)
                    ORDER BY m.verified_at ASC LIMIT ? OFFSET ?
                    ''',
                    (backend_name, verified_before, page, offset),
                ).fetchall()
            for row in rows:
                if row['virtual_path'] not in exclude:
                    return row['virtual_path'], self._member_checksum_record(row), row['verified_at']
            if len(rows) < page:
                return None
            offset += page

    def _observe_access_stamp(self, stamp: float):
        # Imported metadata and replayed stamps retain their original order.
        # Only new accesses advance the clock past the observed high-water.
        with self._access_clock_lock:
            self._access_high_water = max(self._access_high_water, stamp)

    def access_stamp(self) -> float:
        """Capture a new access in index order, even at equal or earlier wall time."""
        with self._access_clock_lock:
            now = time.time()
            self._access_high_water = max(now, math.nextafter(self._access_high_water, math.inf))
            return self._access_high_water

    def update_access_time(self, virtual_path: str, *, accessed_at: Optional[float] = None):
        """Batch a demand access; an explicit stamp was captured earlier."""
        if accessed_at is None:
            accessed_at = self.access_stamp()
        else:
            self._observe_access_stamp(accessed_at)
        with self._access_lock:
            self._pending_access_updates[virtual_path] = max(
                self._pending_access_updates.get(virtual_path, accessed_at), accessed_at,
            )
        self._flush_access_updates()

    @contextmanager
    def eviction_index_guard(self):
        """Keep the rows and pending access marks stable across eviction."""
        with self._access_lock, self._db_lock:
            yield

    @contextmanager
    def eviction_metadata(self, virtual_path: str) -> Iterator[Optional[Tuple[FileMetadata, float]]]:
        """Hold a candidate's row and effective access time stable during eviction.

        Take the locks in flush order so a demand mark is visible either in
        the pending batch or in the row, even if a flush just moved it.
        """
        with self.eviction_index_guard():
            row = self.get_file_metadata(virtual_path)
            if row is None:
                yield None
            else:
                pending = self._pending_access_updates.get(virtual_path, row.last_access)
                yield row, max(row.last_access, pending)

    def mark_cache_absent(self, virtual_paths: Iterable[str]):
        """Mark rows whose cache file eviction found missing, in one commit.

        Only rows not marked already: re-marking a marked row would be a
        1-to-1 write, which the clearing trigger treats as a row write.
        """
        with self._db_lock:
            self.conn.executemany(
                'UPDATE files SET cache_absent = 1 WHERE virtual_path = ? AND cache_absent = 0',
                [(path,) for path in virtual_paths],
            )
            self.conn.commit()

    def reset_cache_absent(self):
        """Make every row an eviction candidate again; the mount calls it at startup.

        A mark commits before eviction's second stat, so a crash between
        them could keep a mark on a file a fill placed meanwhile, whose row
        then matches the file and is never written again. Clearing every
        mark when a mount starts means a hint never outlives the mount that
        set it, at the cost of one full scan. Opening the index does not
        call this, so diagnostic commands leave the marks as they are.
        """
        self._execute_write('UPDATE files SET cache_absent = 0 WHERE cache_absent = 1')

    def clear_cache_absent(self, virtual_paths: Iterable[str]):
        with self._db_lock:
            self.conn.executemany(
                'UPDATE files SET cache_absent = 0 WHERE virtual_path = ? AND cache_absent = 1',
                [(path,) for path in virtual_paths],
            )
            self.conn.commit()

    _LRU_CANDIDATES_SQL = '''
        FROM files
        WHERE sync_status = ? AND recomputable = ?
          AND link_target IS NULL AND size > 0 AND cache_absent = 0
    '''
    _LRU_PAGE_SQL = f'''
        SELECT virtual_path, last_access {_LRU_CANDIDATES_SQL}
          AND (last_access, virtual_path) > (?, ?) AND last_access <= ?
        ORDER BY last_access ASC, virtual_path ASC
        LIMIT ?
    '''
    _LRU_NEWER_SQL = f'''
        SELECT 1 {_LRU_CANDIDATES_SQL}
          AND last_access > ?
        LIMIT 1
    '''

    def iter_lru_paths(self, *, recomputable: Optional[bool] = False) -> Iterator[str]:
        """Walk candidate paths in access order."""
        for candidate in self.iter_lru_candidates(recomputable=recomputable):
            if candidate is not None:
                yield candidate[0]

    def iter_lru_candidates(
        self, *, recomputable: Optional[bool] = False, stop_on_reorder: bool = False,
    ) -> Iterator[Optional[Tuple[str, float]]]:
        """Walk CLEAN regular-file candidates as (path, selected access time).

        Yield None at exhaustion if the same index has a candidate past
        the bound. Its access may have advanced before we reached its page.
        With stop_on_reorder, yield None after an intervening access flush.
        An access stamped before the bound but published later can repeat
        a candidate. The dry run retries instead of taking credit twice.

        The cache tree is authoritative for whether the bytes are present,
        so evicted rows are walked too, except rows whose file eviction
        already found missing and that nothing has written since
        (cache_absent; see the trigger in _init_db, which counts the
        access batch's UPDATE as a write). Rows of size 0 free nothing: an
        evicted recomputable placeholder, an invalidated copy, or an empty
        file. A file that grew under a size-0 CLEAN row is a stale CLEAN,
        which the open path and the post-crash sweep heal; eviction would
        only mark it dirty and keep it. The WHERE matches the predicate of
        idx_cache_eviction_candidates, so each page reads only live
        candidates. Page past missing and pinned paths without loading the
        whole index.

        At the start of the pass, capture the access clock's high-water and
        flush pending accesses. Newly stamped reads sort above the bound and
        cannot keep refilling later pages, even if wall time goes backward.
        The cursor advances in (last_access, virtual_path) order, keeping
        memory bounded to a page. The caller rechecks recency after locking
        the candidate and can retry once with a fresh bound.
        """
        with self._access_clock_lock:
            bound = self._access_high_water
        self._flush_access_updates(force=True)
        cursor: Tuple[float, str] = (float('-inf'), '')
        kind = (int(recomputable),) if recomputable is not None else ()
        page_sql = self._LRU_PAGE_SQL if kind else self._LRU_PAGE_SQL.replace(' AND recomputable = ?', '')
        newer_sql = self._LRU_NEWER_SQL if kind else self._LRU_NEWER_SQL.replace(' AND recomputable = ?', '')
        access_changes = None
        while True:
            with self._db_lock:
                reordered = (stop_on_reorder and access_changes is not None
                             and access_changes != self._access_flush_changes)
                if not reordered:
                    rows = self.conn.execute(page_sql, (
                        SyncStatus.CLEAN.value, *kind, cursor[0], cursor[1],
                        bound, self.WRITE_BATCH_SIZE,
                    )).fetchall()
                    access_changes = self._access_flush_changes
            if reordered:
                yield None
                return
            for row in rows:
                yield row['virtual_path'], row['last_access']
            if len(rows) < self.WRITE_BATCH_SIZE:
                with self._db_lock:
                    newer = self.conn.execute(newer_sql, (
                        SyncStatus.CLEAN.value, *kind, bound,
                    )).fetchone()
                if newer is not None:
                    yield None
                return
            cursor = (rows[-1]['last_access'], rows[-1]['virtual_path'])

    def delete_file(self, virtual_path: str):
        """Delete file from state tracking"""
        with self._db_lock:
            self.conn.execute('DELETE FROM file_locations WHERE virtual_path = ?', (virtual_path,))
            self.conn.execute('DELETE FROM files WHERE virtual_path = ?', (virtual_path,))
            self.conn.commit()

    def replace_index(
        self,
        metadata_rows: Iterable[FileMetadata],
        locations: Iterable[FileLocation],
    ):
        """Replace the local index contents atomically."""
        with self._access_lock:
            self._pending_access_updates.clear()

        with self._db_lock:
            try:
                self.conn.execute('DELETE FROM file_locations')
                self.conn.execute('DELETE FROM files')

                batch: List[tuple] = []
                for metadata in metadata_rows:
                    batch.append(self._metadata_row(metadata))
                    if len(batch) >= self.WRITE_BATCH_SIZE:
                        self._insert_metadata_rows_locked(batch)
                        batch.clear()
                self._insert_metadata_rows_locked(batch)

                batch = []
                for location in locations:
                    batch.append(self._location_row(location))
                    if len(batch) >= self.WRITE_BATCH_SIZE:
                        self._insert_location_rows_locked(batch)
                        batch.clear()
                self._insert_location_rows_locked(batch)

                self._commit_locked()
            except Exception:
                self.conn.rollback()
                raise

    def replace_index_from_entries(
        self,
        entries: Iterable[Tuple[FileMetadata, Optional[FileLocation]]],
    ):
        """Replace the index from a streaming metadata/location entry source."""
        with self._access_lock:
            self._pending_access_updates.clear()

        with self._db_lock:
            try:
                self.conn.execute('DROP TABLE IF EXISTS replacement_files')
                self.conn.execute('DROP TABLE IF EXISTS replacement_file_locations')
                self.conn.execute(
                    '''
                    CREATE TEMP TABLE replacement_files (
                        virtual_path TEXT PRIMARY KEY,
                        size INTEGER NOT NULL,
                        checksum TEXT,
                        last_access REAL NOT NULL,
                        last_modified REAL NOT NULL,
                        sync_status TEXT NOT NULL,
                        replica_count INTEGER NOT NULL,
                        recomputable INTEGER NOT NULL,
                        recompute_cmd TEXT,
                        encrypted INTEGER NOT NULL,
                        encryption_key_id TEXT,
                        dirty_generation INTEGER NOT NULL DEFAULT 0,
                        link_target TEXT
                    )
                    '''
                )
                self.conn.execute(
                    '''
                    CREATE TEMP TABLE replacement_file_locations (
                        virtual_path TEXT NOT NULL,
                        backend_name TEXT NOT NULL,
                        checksum TEXT NOT NULL,
                        last_synced REAL NOT NULL,
                        is_cached INTEGER NOT NULL,
                        PRIMARY KEY (virtual_path, backend_name)
                    )
                    '''
                )

                metadata_batch: List[tuple] = []
                location_batch: List[tuple] = []
                for metadata, location in entries:
                    metadata_batch.append(self._metadata_row(metadata))
                    if location is not None:  # a link has no cache location row
                        location_batch.append(self._location_row(location))
                    if len(metadata_batch) >= self.WRITE_BATCH_SIZE:
                        self._insert_metadata_rows_locked(metadata_batch, table_name="replacement_files")
                        self._insert_location_rows_locked(location_batch, table_name="replacement_file_locations")
                        metadata_batch.clear()
                        location_batch.clear()
                self._insert_metadata_rows_locked(metadata_batch, table_name="replacement_files")
                self._insert_location_rows_locked(location_batch, table_name="replacement_file_locations")

                self.conn.execute('DELETE FROM file_locations')
                self.conn.execute('DELETE FROM files')
                self.conn.execute(
                    '''
                    INSERT INTO files
                    (virtual_path, size, checksum, last_access, last_modified,
                     sync_status, replica_count, recomputable, recompute_cmd,
                     encrypted, encryption_key_id, dirty_generation, link_target)
                    SELECT virtual_path, size, checksum, last_access, last_modified,
                           sync_status, replica_count, recomputable, recompute_cmd,
                           encrypted, encryption_key_id, dirty_generation, link_target
                    FROM replacement_files
                    '''
                )
                self.conn.execute(
                    '''
                    INSERT INTO file_locations
                    (virtual_path, backend_name, checksum, last_synced, is_cached)
                    SELECT virtual_path, backend_name, checksum, last_synced, is_cached
                    FROM replacement_file_locations
                    '''
                )
                self.conn.execute('DROP TABLE replacement_file_locations')
                self.conn.execute('DROP TABLE replacement_files')
                self._commit_locked()
            except Exception:
                self.conn.rollback()
                raise

    def get_dirty_files(self) -> List[FileMetadata]:
        """Get all files that need syncing"""
        with self._db_lock:
            cursor = self.conn.execute(
                'SELECT * FROM files WHERE sync_status = ?',
                (SyncStatus.DIRTY.value,)
            )
            rows = cursor.fetchall()
        return [FileMetadata.from_dict(dict(row)) for row in rows]

    @staticmethod
    def get_file_config(real_path: Path) -> Optional[FileConfig]:
        """Compatibility wrapper for xattr-backed file configuration."""
        return get_file_config(real_path)

    @staticmethod
    def set_file_config(real_path: Path, config: FileConfig):
        """Compatibility wrapper for xattr-backed file configuration."""
        set_file_config(real_path, config)

    @staticmethod
    def get_inherited_config(real_path: Path) -> FileConfig:
        """Compatibility wrapper for inherited xattr-backed configuration."""
        return get_inherited_config(real_path)

    @staticmethod
    def compute_checksum(file_path: Path) -> str:
        """Compute a fast non-cryptographic checksum of a file (XXH3-128)."""
        return fast_checksum_file(file_path)

    def load_directory_observations(self, limit):
        """Read saved observations and child invalidations from one SQLite snapshot."""
        conn = self._checksum_conn
        if conn is self.conn:  # no restart state in an in-memory index
            return []
        with self._checksum_db_lock, conn:
            conn.execute("BEGIN")
            rows = conn.execute(
                """
                SELECT path, observation FROM directory_observations
                ORDER BY observed_at DESC, path DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            invalidated = {path: set() for path, _ in rows}
            for parent, child in conn.execute(
                """
                SELECT delta.parent, delta.child FROM (
                    SELECT path FROM directory_observations
                    ORDER BY observed_at DESC, path DESC LIMIT ?
                ) AS recent
                JOIN directory_observation_invalidations AS delta ON delta.parent = recent.path
                """,
                (limit,),
            ):
                invalidated[parent].add(os.fsdecode(child))
        return [(os.fsdecode(path), observation, invalidated[path])
                for path, observation in reversed(rows)]

    def store_directory_observation(self, path, observation, limit):
        conn = self._checksum_conn
        if conn is self.conn:
            return
        path = os.fsencode(path)
        with self._checksum_db_lock, conn:
            conn.execute(
                "DELETE FROM directory_observations WHERE path = ?", (path,),
            )
            conn.execute(
                "INSERT INTO directory_observations VALUES (?, ?, ?)",
                (path, observation, time.time()),
            )
            conn.execute(
                """DELETE FROM directory_observations WHERE path IN (
                    SELECT path FROM directory_observations
                    ORDER BY observed_at DESC, path DESC LIMIT -1 OFFSET ?
                )""", (limit,),
            )

    def delete_directory_observations(self, paths=(), *, subtree=None, all_paths=False,
                                      parent=None, names=()):
        """Delete saved directory views and invalidate children of a surviving parent."""
        conn = self._checksum_conn
        if conn is self.conn:
            return
        with self._checksum_db_lock, conn:
            if all_paths:
                conn.execute("DELETE FROM directory_observations")
                return
            conn.executemany(
                "DELETE FROM directory_observations WHERE path = ?",
                ((os.fsencode(path),) for path in paths),
            )
            if subtree is not None:
                prefix = os.fsencode(subtree.rstrip("/") + "/")
                end = prefix[:-1] + b"0"
                conn.execute(
                    "DELETE FROM directory_observations WHERE path = ? OR (path >= ? AND path < ?)",
                    (os.fsencode(subtree), prefix, end),
                )
            if parent is not None:
                parent = os.fsencode(parent)
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO directory_observation_invalidations (parent, child)
                    SELECT path, ? FROM directory_observations WHERE path = ?
                    """,
                    ((os.fsencode(name), parent) for name in names),
                )
                # If edits outrun the next scan, drop the saved view rather
                # than forget which children must stay out of it.
                conn.execute(
                    """
                    DELETE FROM directory_observations WHERE path = ? AND (
                        SELECT count FROM directory_observation_invalidation_counts WHERE parent = ?
                    ) > ?
                    """,
                    (parent, parent, self._MAX_DIRECTORY_OBSERVATION_INVALIDATIONS),
                )

    def close(self):
        """Close database connection"""
        self._flush_access_updates(force=True)
        with self._db_lock:
            self.conn.close()
        if self._checksum_conn is not self.conn:
            with self._checksum_db_lock:
                self._checksum_conn.close()

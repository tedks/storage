import logging
import sys
from contextlib import ExitStack
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import click

from .backends.base import Backend
from .backends.ssh import SSHBackend, SSHProbeCleanupError, SSHProbeOpenTimeout
from .file_config import FileConfig, get_file_config, get_inherited_config, set_file_config
from .fs import fuse_mount_options, listing_fresh_window, mount_storage
from .mount_profiles import (
    create_storage_members,
    resolve_mount_configuration,
)
from .streaming_settings import (
    DEFAULT_STREAMING_KEEP_AFTER_CLOSE, DEFAULT_STREAMING_READ_AHEAD_WINDOW,
    parse_keep_after_close, parse_read_ahead_window, parse_size,
)
from .sync import sync_worker_limit


def shared_filesystems(backends: Dict[str, Backend]) -> List[List[str]]:
    """Member names, in groups of two or more, whose roots sit on one filesystem.

    Members are grouped by Backend.filesystem_identity(): the host string
    as configured (never resolved) and the device id of the root there.
    An SSH member alone on its host cannot share with anyone, so it is not
    probed (no connection is opened for it); local members are always
    checked, which is a stat. A member whose probe fails drops out of the
    grouping. The startup connection is reused per compatible identity and
    closed before daemonization. A failed connect skips just that identity.
    """
    on_host: Dict[Tuple[str, int], int] = {}
    for backend in backends.values():
        if isinstance(backend, SSHBackend):
            key = (backend.host, backend.port)
            on_host[key] = on_host.get(key, 0) + 1
    groups: Dict[Tuple[str, int, int], List[str]] = {}
    failed_connections = set()
    clients = {}
    with ExitStack() as probes:
        for name, backend in backends.items():
            if isinstance(backend, SSHBackend):
                scope = backend.probe_connection_scope()
                if on_host[(backend.host, backend.port)] < 2 or scope in failed_connections:
                    continue
                if backend.shares_transport():
                    client = clients.get(scope)
                    if client is not None:
                        transport = client.get_transport()
                        if transport is None or not transport.is_active():
                            # A previous root lost the authenticated connection.
                            # Try this root on a fresh one and let the stack
                            # close and join both transports before daemonizing.
                            client = None
                    if client is None:
                        try:
                            client = probes.enter_context(backend.filesystem_probe_connection())
                        except SSHProbeCleanupError:
                            raise
                        except Exception:
                            failed_connections.add(scope)
                            continue
                        clients[scope] = client
                    try:
                        identity = backend.filesystem_identity(client)
                    except SSHProbeOpenTimeout as exc:
                        backend.logger.debug("member %s: filesystem probe failed: %s", name, exc)
                        # The reader can still report active after a silent peer.
                        # ExitStack owns cleanup; only reuse needs to stop here.
                        del clients[scope]
                        continue
                else:
                    identity = backend.filesystem_identity()
                    if not backend.probe_reached_host:
                        failed_connections.add(scope)
            else:
                identity = backend.filesystem_identity()
            if identity is not None:
                groups.setdefault(identity, []).append(name)
    return [names for names in groups.values() if len(names) > 1]


@click.command()
@click.argument("mount_target", required=False)
@click.argument("backing_paths", nargs=-1, required=False)
@click.option(
    "--config",
    "config_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Load a named mount profile from a TOML config file.",
)
@click.option("-c", "--cache", help="Local cache directory")
@click.option("-s", "--cache-size", help="Cache size (e.g., 10G, 500M)")
@click.option("-d", "--database", help="State database path (default: cache/.storage.db)")
@click.option("-w", "--workers", type=int, help="Sync worker threads: the fixed pool size, or the minimum with --max-sync-workers")
@click.option(
    "--max-sync-workers", type=int,
    help=("Grow background sync from --workers up to this limit when tasks queue "
          "(at most 32 local-only, 8 with remote members, "
          "3 per default Paramiko connection serving ssh:// uploads)."),
)
@click.option("-r", "--remote", multiple=True, help="Remote storage member (ssh://user@host:/path)")
@click.option("-k", "--key-file", help="SSH private key file")
@click.option("-f", "--foreground", is_flag=True, default=None, help="Run in foreground")
@click.option(
    "--allow-other/--no-allow-other",
    default=None,
    help="Allow other users to access mount (requires root or fuse.conf setting). Auto-detects if not specified.",
)
@click.option("--debug", is_flag=True, default=None, help="Enable verbose debug logging")
@click.option(
    "--streaming-reads/--no-streaming-reads",
    default=None,
    help="Stream uncached reads while prefetching files in the background.",
)
@click.option(
    "--streaming-chunk-size",
    help=(
        "Unit of streaming read-ahead (e.g., 256K, 1M); read-ahead starts once readers "
        "have read one chunk. Reads fetch only what they ask for."
    ),
)
@click.option(
    "--max-streaming-sessions",
    type=int,
    hidden=True,
)
@click.option(
    "--max-download-workers",
    type=int,
    help="Optional background streaming worker throttle. Default is automatic.",
)
@click.option(
    "--max-retained-streaming-sessions",
    type=int,
    hidden=True,
)
@click.option(
    "--streaming-keep-after-close",
    help=(
        "Keep prefetching after the last close once readers have read a contiguous "
        "span this long. Comma-separated sizes and percentages use the first term reached. "
        f"Prefix with all: to require every term (default: {DEFAULT_STREAMING_KEEP_AFTER_CLOSE}). "
        "Use 0 for any read. Spans include kernel readahead."
    ),
)
@click.option(
    "--streaming-read-ahead-window",
    help="Speculative bytes ahead of a read span before it qualifies (default 4M, 0 disables).",
)
@click.option(
    "--readdir-ttl",
    type=float,
    help=(
        "Seconds a directory listing answers readdir, stat and lookups of missing names "
        "without asking a member (default: --revalidate-after). Past it the listing is "
        "served while one background refresh runs, up to the profile's listing_max_stale."
    ),
)
@click.option(
    "--enable-watchers/--no-enable-watchers",
    default=None,
    help="Run inotifywait on SSH backends for push-based cache invalidation.",
)
@click.option(
    "--revalidate-after",
    type=float,
    help=(
        "Seconds after which opening a cached, synced file stats its member and "
        "refetches it if the member's copy changed (default 60; 0 = every open)."
    ),
)
@click.option(
    "--fuse-threads/--no-fuse-threads",
    default=None,
    help=(
        "Serve FUSE requests on several threads, so one slow member call does not "
        "hold up listings, stats and reads of other files (default off)."
    ),
)
@click.option(
    "--bulk-capacity-wait-timeout",
    type=float,
    help=(
        "Seconds a bulk SSH copy waits for SFTP channel capacity before a threaded "
        "cold open returns EAGAIN (default off; 0 = off). Connection and transfer "
        "timeouts remain."
    ),
)
@click.option(
    "--max-foreground-operations",
    type=int,
    help=(
        "Cap admitted FUSE callbacks at this number (4-128; turns on --fuse-threads). "
        "Two read/write, one metadata and one other slot are reserved; the rest are "
        "shared. init, destroy, release, releasedir and flush are not admitted; "
        "libfuse's native threads are not capped (default off: no cap)."
    ),
)
@click.option(
    "--checksum-reverify-interval",
    type=float,
    help=(
        "Seconds between re-verifications of the conflict view's persisted hashes: each "
        "interval, every idle member hashes again the one file checked longest ago "
        "(default 60; 0 = off)."
    ),
)
@click.option(
    "--progressive-listings/--no-progressive-listings", default=None,
    help="Show the first responding member and expand the directory on subsequent listings.",
)
def mount(
    mount_target,
    backing_paths,
    config_path,
    cache,
    cache_size,
    database,
    workers,
    max_sync_workers,
    remote,
    key_file,
    foreground,
    allow_other,
    debug,
    streaming_reads,
    streaming_chunk_size,
    max_streaming_sessions,
    max_download_workers,
    max_retained_streaming_sessions,
    streaming_keep_after_close,
    streaming_read_ahead_window,
    readdir_ttl,
    enable_watchers,
    revalidate_after,
    fuse_threads,
    bulk_capacity_wait_timeout,
    max_foreground_operations,
    checksum_reverify_interval,
    progressive_listings,
):
    """
    Mount a Storage filesystem

    MOUNT_TARGET: Mountpoint path, or a named profile when --config is used
    BACKING_PATHS: Zero or more local storage member roots (optional)

    Remote storage members can be specified with --remote:
        --remote ssh://user@host:/remote/path

    Examples:
        # With local and remote backends
        storage mount /mnt/storage /srv/raid /srv/chunk0 \\
          -c /var/cache/storage -s 50G \\
          --remote ssh://user@example.com:/backup

        # Remote-only backends
        storage mount /mnt/storage \\
          -c /var/cache/storage -s 5G \\
          --remote ssh://host1:/path1 \\
          --remote ssh://host2:/path2

        # Auto-discovered profile from ~/.config/storage/storage.toml
        storage mount example-media

        # TOML-configured mount
        storage mount --config ~/.config/storage/storage.toml example-media
    """
    resolved = resolve_mount_configuration(
        mount_target,
        backing_paths,
        config_path,
        cache,
        cache_size,
        database,
        workers,
        remote,
        key_file,
        foreground,
        allow_other,
        debug,
        streaming_reads,
        streaming_chunk_size,
        max_streaming_sessions,
        readdir_ttl,
        enable_watchers,
        max_download_workers=max_download_workers,
        max_retained_streaming_sessions=max_retained_streaming_sessions,
        streaming_keep_after_close=streaming_keep_after_close,
        streaming_read_ahead_window=streaming_read_ahead_window,
        revalidate_after=revalidate_after,
        fuse_threads=fuse_threads,
        bulk_capacity_wait_timeout=bulk_capacity_wait_timeout,
        max_foreground_operations=max_foreground_operations,
        checksum_reverify_interval=checksum_reverify_interval,
        max_sync_workers=max_sync_workers,
        progressive_listings=progressive_listings,
    )

    try:
        cache_size_bytes = parse_size(resolved.cache_size)
    except ValueError as exc:
        raise click.ClickException(f"Invalid cache size: {exc}") from exc

    if resolved.workers < 0:
        raise click.ClickException("workers must be non-negative")
    if resolved.max_sync_workers is not None and resolved.max_sync_workers < 1:
        raise click.ClickException(
            "max-sync-workers must be at least 1 (with 0 the pool could never sync); "
            "set it to 1 or more, or unset it for a fixed pool"
        )
    if (resolved.max_sync_workers is not None
            and resolved.max_sync_workers < resolved.workers):
        raise click.ClickException(
            f"max-sync-workers must be at least workers ({resolved.workers}); "
            "raise max-sync-workers or lower workers"
        )

    try:
        streaming_chunk_bytes = parse_size(resolved.streaming_chunk_size)
    except ValueError as exc:
        raise click.ClickException(f"Invalid streaming chunk size: {exc}") from exc

    keep_after_close = None
    if resolved.streaming_keep_after_close is not None:
        try:
            keep_after_close = parse_keep_after_close(resolved.streaming_keep_after_close)
        except ValueError as exc:
            raise click.ClickException(f"Invalid streaming keep-after-close: {exc}") from exc

    read_ahead_window = DEFAULT_STREAMING_READ_AHEAD_WINDOW
    if resolved.streaming_read_ahead_window is not None:
        try:
            read_ahead_window = parse_read_ahead_window(resolved.streaming_read_ahead_window)
        except ValueError as exc:
            raise click.ClickException(f"Invalid streaming read-ahead window: {exc}") from exc

    cache_root = Path(resolved.cache).resolve()

    if resolved.database:
        db_path = Path(resolved.database)
    else:
        db_path = cache_root / ".storage.db"

    mountpoint_path = Path(resolved.mountpoint)

    backends = create_storage_members(
        resolved.member_specs, resolved.key_file,
        display_names=resolved.member_display_names,
        ssh_transport=resolved.ssh_transport,
        bulk_capacity_wait_timeout=resolved.bulk_capacity_wait_timeout,
    )
    if resolved.max_sync_workers is not None:
        # Only an explicit maximum is limited: a fixed pool keeps any size.
        limit, reason = sync_worker_limit(backends)
        if resolved.workers > limit:
            raise click.ClickException(
                f"workers ({resolved.workers}) is above the {limit}-worker limit "
                f"for max-sync-workers with these storage members ({reason}); "
                f"lower workers to at most {limit}, or unset max-sync-workers "
                "to keep a fixed pool of that size"
            )
        if resolved.max_sync_workers > limit:
            raise click.ClickException(
                f"max-sync-workers ({resolved.max_sync_workers}) is above the "
                f"{limit}-worker limit for these storage members ({reason}); "
                f"set it to at most {limit}"
            )
    cache_root.mkdir(parents=True, exist_ok=True)
    mountpoint_path.mkdir(parents=True, exist_ok=True)
    try:
        shared_devices = shared_filesystems(backends)
    except SSHProbeCleanupError as exc:
        raise click.ClickException(str(exc)) from exc
    for names in shared_devices:
        click.echo(
            f"Warning: members {', '.join(backends[name].label for name in names)} store on the same filesystem; "
            "replicas on it do not protect against that filesystem failing.",
            err=True,
        )

    if resolved.profile_name is not None:
        click.echo(f"Loaded mount profile: {resolved.profile_name} ({resolved.profile_source})")
    click.echo("\nMounting Storage filesystem:")
    click.echo(f"  Mountpoint: {resolved.mountpoint}")
    click.echo(f"  Cache: {cache_root}")
    click.echo(f"  Cache size: {resolved.cache_size} ({cache_size_bytes:,} bytes)")
    click.echo(f"  Database: {db_path}")
    click.echo(f"  Storage members: {len(backends)}")
    click.echo(
        f"  Sync workers: {resolved.workers}"
        + (f" to {resolved.max_sync_workers} on demand" if resolved.max_sync_workers is not None else "")
    )
    click.echo(f"  Streaming reads: {'enabled' if resolved.streaming_reads else 'disabled'}")
    click.echo(
        f"  Streaming chunk: {resolved.streaming_chunk_size} ({streaming_chunk_bytes:,} bytes)"
    )
    for setting in resolved.obsolete_streaming_limits:
        click.echo(f"Warning: {setting} is obsolete and ignored", err=True)
    worker_limit = resolved.max_download_workers
    click.echo(f"  Streaming download workers: {'automatic' if worker_limit is None else f'up to {worker_limit}'}")
    click.echo(
        "  Streaming keep after close: "
        f"{resolved.streaming_keep_after_close or DEFAULT_STREAMING_KEEP_AFTER_CLOSE}"
    )
    click.echo(f"  Streaming read-ahead window: {read_ahead_window:,} bytes")
    fresh_window = listing_fresh_window(resolved.readdir_ttl, resolved.revalidate_after)
    pull = (
        f"listings fresh {fresh_window}s, then served while refreshing up to "
        f"{max(fresh_window, resolved.listing_max_stale)}s"
    )
    if resolved.enable_watchers:
        non_watchable = [n for n, b in backends.items() if b.requires_pull_revalidation()]
        if non_watchable:
            click.echo(
                f"  Invalidation: push (watch-capable members) + pull, {pull} "
                f"({', '.join(non_watchable)})"
            )
        else:
            click.echo("  Invalidation: push (inotifywait); listings kept until invalidated")
    else:
        click.echo(f"  Invalidation: pull, {pull}")
    click.echo(f"  Revalidate cached files after: {resolved.revalidate_after}s")
    kernel = fuse_mount_options(
        backends,
        enable_watchers=resolved.enable_watchers,
        fresh_window=fresh_window,
        entry_timeout=resolved.entry_timeout,
        negative_timeout=resolved.negative_timeout,
    )
    click.echo(
        f"  Kernel cache: names {kernel['entry_timeout']}s, missing names {kernel['negative_timeout']}s, "
        f"attributes {kernel['attr_timeout']}s, pages kept while unchanged"
    )
    click.echo(f"  FUSE loop: {'multithreaded' if resolved.fuse_threads else 'single-threaded'}")
    if resolved.max_foreground_operations is not None:
        click.echo(
            f"  FUSE callback cap: {resolved.max_foreground_operations} "
            "(2 read/write, 1 metadata, 1 other reserved; libfuse threads not capped)"
        )
    capacity_wait = (
        f"{resolved.bulk_capacity_wait_timeout}s"
        if resolved.bulk_capacity_wait_timeout else "no deadline"
    )
    click.echo(f"  Bulk SSH capacity wait: {capacity_wait}")
    if resolved.checksum_reverify_interval > 0:
        click.echo(
            f"  Hash re-verification: one file per idle member every "
            f"{resolved.checksum_reverify_interval}s"
        )
    else:
        click.echo("  Hash re-verification: off")
    click.echo("\nPress Ctrl+C to unmount\n")

    logging.getLogger("paramiko").setLevel(logging.DEBUG if resolved.debug else logging.WARNING)

    try:
        mount_storage(
            str(mountpoint_path),
            cache_root,
            db_path,
            backends,
            cache_size_bytes,
            foreground=resolved.foreground,
            num_sync_workers=resolved.workers,
            max_sync_workers=resolved.max_sync_workers,
            allow_other=resolved.allow_other,
            debug=resolved.debug,
            streaming_reads=resolved.streaming_reads,
            streaming_chunk_size=streaming_chunk_bytes,
            max_download_workers=resolved.max_download_workers,
            streaming_keep_after_close=keep_after_close,
            streaming_read_ahead_window=read_ahead_window,
            readdir_ttl=resolved.readdir_ttl,
            progressive_listings=resolved.progressive_listings,
            enable_watchers=resolved.enable_watchers,
            revalidate_after=resolved.revalidate_after,
            listing_max_stale=resolved.listing_max_stale,
            entry_timeout=resolved.entry_timeout,
            negative_timeout=resolved.negative_timeout,
            fuse_threads=resolved.fuse_threads,
            max_foreground_operations=resolved.max_foreground_operations,
            checksum_reverify_interval=resolved.checksum_reverify_interval,
            # Path() drops a trailing '/.', so report the spelling the
            # profile has; the control CLI canonicalizes the same string.
            reported_mountpoint=resolved.mountpoint,
        )
    except PermissionError as exc:
        click.echo(f"Permission error: {exc}", err=True)
        click.echo("\nTo fix this, either:", err=True)
        click.echo("  1. Run as root (sudo)", err=True)
        click.echo("  2. Remove the --allow-other flag", err=True)
        click.echo("  3. Add 'user_allow_other' to /etc/fuse.conf", err=True)
        sys.exit(1)
    except Exception as exc:
        click.echo(f"Error mounting filesystem: {exc}", err=True)
        sys.exit(1)


@click.command()
@click.argument("path", type=click.Path(exists=True))
@click.option("-r", "--replicas", type=int, help="Number of replicas (-1 for all)")
@click.option("-b", "--backends", help="Preferred backends (comma-separated)")
@click.option("--recomputable/--no-recomputable", default=None, help="Mark as recomputable")
@click.option(
    "--recompute-cmd",
    help="Command to recompute file (use $STORAGE_OUTPUT for output path)",
)
@click.option("--encrypt/--no-encrypt", default=None, help="Enable/disable encryption")
@click.option("--encrypt-backends", help="Backends to encrypt for (comma-separated)")
def configure(path, replicas, backends, recomputable, recompute_cmd, encrypt, encrypt_backends):
    """
    Configure storage settings for a file or directory

    Example:
        storage configure /mnt/storage/backups --replicas 3
        storage configure /mnt/storage/downloads --recomputable --recompute-cmd "wget ..."
    """
    path_obj = Path(path)
    config = get_file_config(path_obj) or FileConfig()

    if replicas is not None:
        config.replica_count = replicas

    if backends:
        config.preferred_backends = [backend.strip() for backend in backends.split(",")]

    if recomputable is not None:
        config.recomputable = recomputable

    if recompute_cmd is not None:
        config.recompute_cmd = recompute_cmd

    if encrypt is not None:
        config.encrypted = encrypt

    if encrypt_backends:
        config.encryption_backends = [backend.strip() for backend in encrypt_backends.split(",")]

    set_file_config(path_obj, config)

    click.echo(f"Updated configuration for {path}:")
    click.echo(f"  Replica count: {config.replica_count}")
    if config.preferred_backends:
        click.echo(f"  Preferred backends: {', '.join(config.preferred_backends)}")
    if config.encrypted:
        click.echo("  Encryption: enabled")
        if config.encryption_backends:
            click.echo(f"  Encrypt for backends: {', '.join(config.encryption_backends)}")
    if config.recomputable:
        click.echo("  Recomputable: yes")
        if config.recompute_cmd:
            click.echo(f"  Recompute command: {config.recompute_cmd}")
            click.echo("\nEnvironment variables available:")
            click.echo("  $STORAGE_PATH - Virtual path of the file")
            click.echo("  $STORAGE_CACHE_PATH - Local cache path")
            click.echo("  $STORAGE_OUTPUT - Where to write output (same as CACHE_PATH)")


@click.command()
@click.argument("path", type=click.Path(exists=True))
def info(path):
    """Show storage information for a file or directory"""
    path_obj = Path(path)
    config = get_inherited_config(path_obj)

    click.echo(f"Storage configuration for {path}:")
    click.echo(f"  Replica count: {config.replica_count}")

    if config.preferred_backends:
        click.echo(f"  Preferred backends: {', '.join(config.preferred_backends)}")

    if config.encrypted:
        click.echo("  Encrypted: yes")
        if config.encryption_backends:
            click.echo(f"  Encryption backends: {', '.join(config.encryption_backends)}")

    if config.recomputable:
        click.echo("  Recomputable: yes")
        if config.recompute_cmd:
            click.echo(f"  Recompute command: {config.recompute_cmd}")

    if config.custom:
        click.echo(f"  Custom config: {config.custom}")

import click
import tomllib
from dataclasses import dataclass
import math
from pathlib import Path
import re
from typing import Any, Dict, Optional, Sequence, Tuple, Union

from .backends.local import LocalBackend
from .backends.ssh import SSHBackend, SSHTransportRegistry
from .checksum_queue import DEFAULT_CHECKSUM_REVERIFY_INTERVAL
from .foreground_admission import validate_cap
from .namespace import DEFAULT_LISTING_MAX_STALE
from .streaming import (
    OBSOLETE_STREAMING_LIMITS,
    validate_download_limits,
)
from .streaming_settings import parse_keep_after_close, parse_size


DEFAULT_CACHE_SIZE = "10G"
DEFAULT_SYNC_WORKERS = 2
DEFAULT_STREAMING_CHUNK_SIZE = "1M"
DEFAULT_REVALIDATE_AFTER = 60.0
DEFAULT_MOUNT_CONFIG_NAME = "storage.toml"
# Profile keys passed through to the kernel cache (storage.fs.fuse_mount_options).
KERNEL_TIMEOUT_KEYS = ("entry_timeout", "negative_timeout")


@dataclass(frozen=True)
class ResolvedMountConfig:
    mountpoint: str
    backing_paths: Tuple[str, ...]
    remote: Tuple[str, ...]
    cache: str
    cache_size: str
    database: Optional[str]
    workers: int
    key_file: Optional[str]
    foreground: bool
    allow_other: Optional[bool]
    debug: bool
    streaming_reads: bool
    streaming_chunk_size: str
    # Seconds a listing is fresh; None follows revalidate_after.
    readdir_ttl: Optional[float]
    enable_watchers: bool
    profile_name: Optional[str] = None
    profile_source: Optional[Path] = None
    streaming_keep_after_close: Optional[str] = None
    # Seconds after which opening a CLEAN cached file checks its member.
    revalidate_after: float = DEFAULT_REVALIDATE_AFTER
    # Kernel cache timeouts in seconds, profile only; None derives them from
    # revalidate_after and enable_watchers (see storage.fs.fuse_mount_options).
    entry_timeout: Optional[float] = None
    negative_timeout: Optional[float] = None
    # Run the FUSE loop multithreaded (storage.fs.mount_storage). Off by
    # default until the field test (docs/browsing_latency_plan.md D6).
    fuse_threads: bool = False
    # None or zero: wait for bulk SFTP capacity to drain without a deadline.
    bulk_capacity_wait_timeout: Optional[float] = None
    # Cap on admitted FUSE callbacks (storage.foreground_admission); None,
    # the default, admits every callback at once. Setting it turns on
    # fuse_threads.
    max_foreground_operations: Optional[int] = None
    # Seconds a listing past its fresh window is still served while a
    # background refresh runs (profile only).
    listing_max_stale: float = DEFAULT_LISTING_MAX_STALE
    # Seconds between re-verifications of persisted member hashes; 0: off.
    checksum_reverify_interval: float = DEFAULT_CHECKSUM_REVERIFY_INTERVAL
    # Optional presentation labels, in member_specs order. Never backend IDs.
    member_display_names: Tuple[Optional[str], ...] = ()
    # None keeps the historical fixed sync pool at `workers`.
    max_sync_workers: Optional[int] = None
    max_download_workers: Optional[int] = None
    obsolete_streaming_limits: Tuple[str, ...] = ()
    # A size string, or a TOML integer of bytes; parse_read_ahead_window
    # validates either form when the mount starts.
    streaming_read_ahead_window: Optional[Union[str, int]] = None
    progressive_listings: bool = False
    ssh_transport: str = "paramiko"

    @property
    def member_specs(self) -> Tuple[str, ...]:
        return self.backing_paths + self.remote


@dataclass(frozen=True)
class ResolvedMemberConfig:
    member_specs: Tuple[str, ...]
    member_names: Tuple[str, ...]
    key_file: Optional[str]
    cache_root: Path
    profile_name: Optional[str] = None
    profile_source: Optional[Path] = None
    member_display_names: Tuple[Optional[str], ...] = ()
    # The profile's mountpoint as configured; None without a profile.
    mountpoint: Optional[str] = None
    ssh_transport: str = "paramiko"


def default_mount_config_paths() -> Tuple[Path, ...]:
    return (
        Path.home() / ".config" / "storage" / DEFAULT_MOUNT_CONFIG_NAME,
        Path("/etc/storage") / DEFAULT_MOUNT_CONFIG_NAME,
    )


def _load_mount_profile(config_path: Path, profile_name: str) -> Dict[str, Any]:
    try:
        with config_path.open("rb") as fh:
            data = tomllib.load(fh)
    except FileNotFoundError as exc:
        raise click.ClickException(f"Mount config file not found: {config_path}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise click.ClickException(f"Invalid TOML in mount config {config_path}: {exc}") from exc

    profile: Optional[Dict[str, Any]] = None
    mounts = data.get("mounts")
    if isinstance(mounts, dict):
        candidate = mounts.get(profile_name)
        if isinstance(candidate, dict):
            profile = candidate

    if profile is None:
        candidate = data.get(profile_name)
        if isinstance(candidate, dict):
            profile = candidate

    if profile is None:
        raise click.ClickException(
            f"Mount profile '{profile_name}' not found in {config_path}"
        )

    return profile


def _require_profile_string(profile: Dict[str, Any], key: str, profile_name: str) -> str:
    value = profile.get(key)
    if not isinstance(value, str) or not value.strip():
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define a non-empty string '{key}'"
        )
    return value


def _optional_profile_string(profile: Dict[str, Any], key: str, profile_name: str) -> Optional[str]:
    value = profile.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define '{key}' as a non-empty string when present"
        )
    return value


def _optional_profile_size(
    profile: Dict[str, Any], key: str, profile_name: str,
) -> Optional[Union[str, int]]:
    """A size string or an integer of bytes, checked only for its type here.

    The value itself goes through the same parser as the flag of that name,
    so the profile and the command line accept the same sizes.
    """
    value = profile.get(key)
    if value is None or (isinstance(value, int) and not isinstance(value, bool)):
        return value
    if not isinstance(value, str) or not value.strip():
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define '{key}' as a non-empty "
            "size string or an integer of bytes when present"
        )
    return value


def _validated_revalidate_after(value: float) -> float:
    """revalidate_after is a finite number of seconds, 0 or more (0: check at every open)."""
    if not math.isfinite(value) or value < 0:
        raise click.ClickException(
            f"revalidate_after must be a finite number of seconds, 0 or more (got {value})"
        )
    return float(value)


def _validated_seconds(key: str, value: Optional[float]) -> Optional[float]:
    """Absent, or a finite number of seconds, 0 or more."""
    if value is None:
        return None
    if not math.isfinite(value) or value < 0:
        raise click.ClickException(
            f"{key} must be a finite number of seconds, 0 or more (got {value})"
        )
    return float(value)


def _optional_profile_float(profile: Dict[str, Any], key: str, profile_name: str) -> Optional[float]:
    value = profile.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define '{key}' as a number when present"
        )
    return float(value)


def _optional_profile_int(profile: Dict[str, Any], key: str, profile_name: str) -> Optional[int]:
    value = profile.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define '{key}' as an integer when present"
        )
    return value


def _optional_profile_bool(profile: Dict[str, Any], key: str, profile_name: str) -> Optional[bool]:
    value = profile.get(key)
    if value is None:
        return None
    if not isinstance(value, bool):
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define '{key}' as a boolean when present"
        )
    return value


def _profile_backends(
    profile: Dict[str, Any], profile_name: str,
) -> Tuple[Tuple[str, Optional[str]], ...]:
    raw = profile.get("backends")
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise click.ClickException(
            f"Mount profile '{profile_name}' must define 'backends' as a list"
        )
    entries = []
    seen_labels = set()
    for item in raw:
        if isinstance(item, str):
            spec, label = item, None
        elif isinstance(item, dict) and set(item) == {"spec", "name"}:
            spec, label = item["spec"], item["name"]
        else:
            raise click.ClickException(
                f"Mount profile '{profile_name}' backends must be strings or {{spec, name}} tables"
            )
        if not isinstance(spec, str) or not spec.strip():
            raise click.ClickException(f"Mount profile '{profile_name}' backend spec must be non-empty")
        if label is not None:
            if not _valid_display_name(label):
                raise click.ClickException(
                    f"Mount profile '{profile_name}' backend name must be printable text of 1 to 80 characters"
                )
            label = label.strip()
            if label.casefold() in seen_labels:
                raise click.ClickException(f"Duplicate display name in mount profile '{profile_name}': {label}")
            seen_labels.add(label.casefold())
        entries.append((spec, label))
    return tuple(entries)


def _valid_display_name(value: Any) -> bool:
    return (isinstance(value, str) and bool(value.strip())
            and value.isprintable() and len(value) <= 80)


def split_storage_member_specs(member_specs: Sequence[str]) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    local_members = []
    remote_members = []
    for spec in member_specs:
        if spec.startswith("ssh://") or spec.startswith("rsync://"):
            remote_members.append(spec)
        else:
            local_members.append(spec)
    return tuple(local_members), tuple(remote_members)


_EXPLICIT_MEMBER_NAME_RE = re.compile(r"^(local|remote)(\d+)$")


def _default_member_names(member_specs: Sequence[str]) -> Tuple[str, ...]:
    names = []
    local_index = 0
    remote_index = 0
    for spec in member_specs:
        if spec.startswith(("ssh://", "rsync://")):
            names.append(f"remote{remote_index}")
            remote_index += 1
        else:
            names.append(f"local{local_index}")
            local_index += 1
    return tuple(names)


def _parse_explicit_member_specs(member_specs: Sequence[str]) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    names = []
    specs = []
    seen_names = set()
    local_names = []
    remote_names = []
    for raw in member_specs:
        name, sep, spec = raw.partition("=")
        if sep != "=" or not name.strip() or not spec.strip():
            raise click.ClickException(
                "Explicit --member values must use NAME=SPEC so reprobe preserves stable backend identities."
            )

        name = name.strip()
        spec = spec.strip()
        match = _EXPLICIT_MEMBER_NAME_RE.fullmatch(name)
        if not match:
            raise click.ClickException(
                "Explicit --member names must match the mounted backend names, e.g. local0=/srv/data or remote1=ssh://user@host:/path."
            )

        expected_prefix = "remote" if spec.startswith(("ssh://", "rsync://")) else "local"
        if match.group(1) != expected_prefix:
            raise click.ClickException(
                f"Explicit member {name!r} does not match {spec!r}; use a {expected_prefix}N name."
            )

        if name in seen_names:
            raise click.ClickException(f"Duplicate explicit storage member name: {name}")
        seen_names.add(name)
        names.append(name)
        specs.append(spec)
        if expected_prefix == "local":
            local_names.append(name)
        else:
            remote_names.append(name)

    expected_local_names = {f"local{i}" for i in range(len(local_names))}
    expected_remote_names = {f"remote{i}" for i in range(len(remote_names))}
    if set(local_names) != expected_local_names or set(remote_names) != expected_remote_names:
        raise click.ClickException(
            "Explicit --member names must use the canonical mounted identity set with no gaps, "
            "for example local0..localN and remote0..remoteM for the supplied members."
        )

    return tuple(specs), tuple(names)


def create_storage_members(
    member_specs: Sequence[str],
    key_file: Optional[str],
    *,
    announce: bool = True,
    member_names: Optional[Sequence[str]] = None,
    display_names: Optional[Sequence[Optional[str]]] = None,
    bulk_capacity_wait_timeout: Optional[float] = None,
    ssh_transport: str = "paramiko",
):
    backends = {}
    resolved_names = tuple(member_names) if member_names is not None else _default_member_names(member_specs)
    if len(resolved_names) != len(tuple(member_specs)):
        raise click.ClickException("member_names must match member_specs length")
    labels = tuple(display_names) if display_names is not None else (None,) * len(resolved_names)
    if len(labels) != len(resolved_names):
        raise click.ClickException("display_names must match member_specs length")
    if any(label is not None and not _valid_display_name(label) for label in labels):
        raise click.ClickException("display_names must be printable text of 1 to 80 characters")
    present = [label.strip().casefold() for label in labels if label is not None]
    if len(present) != len(set(present)):
        raise click.ClickException("Duplicate display name")
    labels = tuple(label.strip() if label is not None else None for label in labels)

    transport_registry = SSHTransportRegistry()
    local_index = 0
    remote_index = 0
    for index, (name, spec) in enumerate(zip(resolved_names, member_specs)):
        try:
            is_rsync = spec.startswith("rsync://")
            is_ssh = spec.startswith("ssh://")
            if is_ssh or is_rsync:
                prefix_len = 8 if is_rsync else 6
                remote_spec = spec[prefix_len:]
                if "@" not in remote_spec or ":" not in remote_spec:
                    raise click.ClickException(
                        f"Invalid remote format. Use {'rsync' if is_rsync else 'ssh'}://user@host:/path"
                    )

                user_host, remote_path = remote_spec.split(":", 1)
                username, host = user_host.split("@", 1)
                priority = 50 + remote_index * 10
                remote_index += 1

                if is_rsync:
                    from .backends.rsync import RsyncBackend
                    from .backends.ssh_mux import shared_control_sockets
                    backend = RsyncBackend(
                        name=name,
                        host=host,
                        remote_path=remote_path,
                        username=username,
                        key_filename=key_file,
                        speed_priority=priority,
                        transport_registry=transport_registry,
                        ssh_transport=ssh_transport,
                        port=None if ssh_transport == "openssh" else 22,
                        control_sockets=(shared_control_sockets() if ssh_transport == "paramiko" else None),
                        bulk_capacity_wait_timeout=bulk_capacity_wait_timeout,
                    )
                    backend.display_name = labels[index]
                    if announce:
                        click.echo(
                            f"Added rsync storage member: {backend.label} -> "
                            f"{username}@{host}:{remote_path} (priority: {priority})"
                        )
                else:
                    backend = SSHBackend(
                        name=name,
                        host=host,
                        remote_path=remote_path,
                        username=username,
                        key_filename=key_file,
                        speed_priority=priority,
                        transport_registry=transport_registry,
                        ssh_transport=ssh_transport,
                        port=None if ssh_transport == "openssh" else 22,
                        bulk_capacity_wait_timeout=bulk_capacity_wait_timeout,
                    )
                    backend.display_name = labels[index]
                    if announce:
                        click.echo(
                            f"Added SSH storage member: {backend.label} -> "
                            f"{username}@{host}:{remote_path} (priority: {priority})"
                        )
            else:
                priority = local_index * 10
                local_index += 1
                backend = LocalBackend(name, spec, speed_priority=priority)
                backend.display_name = labels[index]
                if announce:
                    click.echo(f"Added local storage member: {backend.label} -> {spec} (priority: {priority})")
            backends[name] = backend
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        except click.ClickException:
            raise
        except Exception as exc:
            raise click.ClickException(f"Error adding remote backend {spec}: {exc}") from exc

    if not backends:
        raise click.ClickException("No valid storage members provided")

    return backends


def split_backend_specs(backend_specs: Sequence[str]) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    """Compatibility wrapper for older call sites."""
    return split_storage_member_specs(backend_specs)


def create_backends(backing_paths: Sequence[str], remote_specs: Sequence[str], key_file: Optional[str]):
    """Compatibility wrapper for older call sites."""
    return create_storage_members(tuple(backing_paths) + tuple(remote_specs), key_file)


def _find_mount_profile(
    profile_name: str, config_path: Optional[Path],
) -> Tuple[Path, Dict[str, Any]]:
    if config_path is not None:
        return config_path, _load_mount_profile(config_path, profile_name)

    defaults = default_mount_config_paths()
    available_configs = [candidate for candidate in defaults if candidate.exists()]
    if not available_configs:
        searched = ", ".join(str(path) for path in defaults)
        raise click.ClickException(
            f"No default mount config files found while looking for profile '{profile_name}': {searched}"
        )
    for candidate in available_configs:
        try:
            return candidate, _load_mount_profile(candidate, profile_name)
        except click.ClickException as exc:
            if f"Mount profile '{profile_name}' not found" not in str(exc):
                raise
    searched = ", ".join(str(path) for path in available_configs)
    raise click.ClickException(
        f"Mount profile '{profile_name}' not found in default config files: {searched}"
    )


def resolve_control_profile(profile_name: str, config_path: Optional[Path]) -> Tuple[Path, str]:
    """Resolve the two profile fields that identify a control endpoint."""
    _, profile = _find_mount_profile(profile_name, config_path)
    mountpoint = _require_profile_string(profile, "mountpoint", profile_name)
    cache = _require_profile_string(profile, "cache", profile_name)
    return Path(cache).resolve(), mountpoint


def resolve_member_configuration(
    profile_name: Optional[str],
    config_path: Optional[Path],
    member_specs: Sequence[str],
    key_file: Optional[str],
    cache_root: Optional[Path],
) -> ResolvedMemberConfig:
    if profile_name:
        if member_specs:
            raise click.ClickException(
                "Provide either a mount profile or explicit --member options, not both."
            )

        profile_source, profile = _find_mount_profile(profile_name, config_path)
        settings = _mount_profile_settings(profile, profile_name)

        resolved_specs = settings["backing_paths"] + settings["remote"]
        if not resolved_specs:
            raise click.ClickException(
                f"Mount profile '{profile_name}' does not define any storage members"
            )

        return ResolvedMemberConfig(
            member_specs=resolved_specs,
            member_names=_default_member_names(resolved_specs),
            key_file=key_file or settings["key_file"],
            ssh_transport=settings["ssh_transport"],
            cache_root=(cache_root or Path(settings["cache"])).resolve(),
            profile_name=profile_name,
            profile_source=profile_source,
            member_display_names=settings["local_display_names"] + settings["remote_display_names"],
            mountpoint=settings["mountpoint"],
        )

    if config_path is not None:
        raise click.ClickException("Provide the named mount profile when using --config")

    if not member_specs:
        raise click.ClickException("Provide at least one --member or a mount profile name")

    if cache_root is None:
        raise click.ClickException(
            "Provide --cache when using explicit --member values so cache metadata xattrs stay authoritative."
        )

    resolved_specs, resolved_names = _parse_explicit_member_specs(member_specs)

    return ResolvedMemberConfig(
        member_specs=resolved_specs,
        member_names=resolved_names,
        key_file=key_file,
        cache_root=cache_root.resolve(),
        member_display_names=(None,) * len(resolved_specs),
    )


def _load_mount_profile_settings(config_path: Path, profile_name: str) -> Dict[str, Any]:
    return _mount_profile_settings(_load_mount_profile(config_path, profile_name), profile_name)


def _mount_profile_settings(config_profile: Dict[str, Any], profile_name: str) -> Dict[str, Any]:
    entries = _profile_backends(config_profile, profile_name)
    local_entries = [(spec, label) for spec, label in entries if not spec.startswith(("ssh://", "rsync://"))]
    remote_entries = [(spec, label) for spec, label in entries if spec.startswith(("ssh://", "rsync://"))]
    config_backing_paths = tuple(spec for spec, _ in local_entries)
    config_remote = tuple(spec for spec, _ in remote_entries)
    ssh_transport = _optional_profile_string(config_profile, "ssh_transport", profile_name)
    if ssh_transport is None:
        ssh_transport = "paramiko"
    if ssh_transport not in ("paramiko", "openssh"):
        raise click.ClickException(f"Mount profile '{profile_name}' ssh_transport must be 'paramiko' or 'openssh'")
    return {
        "ssh_transport": ssh_transport,
        "mountpoint": _require_profile_string(config_profile, "mountpoint", profile_name),
        "cache": _require_profile_string(config_profile, "cache", profile_name),
        "cache_size": _optional_profile_string(config_profile, "cache_size", profile_name),
        "database": _optional_profile_string(config_profile, "database", profile_name),
        "workers": _optional_profile_int(config_profile, "workers", profile_name),
        "max_sync_workers": _optional_profile_int(config_profile, "max_sync_workers", profile_name),
        "key_file": _optional_profile_string(config_profile, "key_file", profile_name),
        "foreground": _optional_profile_bool(config_profile, "foreground", profile_name),
        "allow_other": _optional_profile_bool(config_profile, "allow_other", profile_name),
        "debug": _optional_profile_bool(config_profile, "debug", profile_name),
        "streaming_reads": _optional_profile_bool(config_profile, "streaming_reads", profile_name),
        "streaming_chunk_size": _optional_profile_string(
            config_profile, "streaming_chunk_size", profile_name
        ),
        "max_streaming_sessions": _optional_profile_int(
            config_profile, "max_streaming_sessions", profile_name
        ),
        "max_download_workers": _optional_profile_int(
            config_profile, "max_download_workers", profile_name
        ),
        "max_retained_streaming_sessions": _optional_profile_int(
            config_profile, "max_retained_streaming_sessions", profile_name
        ),
        "streaming_keep_after_close": _optional_profile_string(
            config_profile, "streaming_keep_after_close", profile_name
        ),
        "streaming_read_ahead_window": _optional_profile_size(
            config_profile, "streaming_read_ahead_window", profile_name
        ),
        "progressive_listings": _optional_profile_bool(config_profile, "progressive_listings", profile_name),
        "readdir_ttl": _optional_profile_float(config_profile, "readdir_ttl", profile_name),
        "enable_watchers": _optional_profile_bool(config_profile, "enable_watchers", profile_name),
        "revalidate_after": _optional_profile_float(config_profile, "revalidate_after", profile_name),
        "listing_max_stale": _optional_profile_float(config_profile, "listing_max_stale", profile_name),
        **{
            key: _validated_seconds(key, _optional_profile_float(config_profile, key, profile_name))
            for key in KERNEL_TIMEOUT_KEYS
        },
        "fuse_threads": _optional_profile_bool(config_profile, "fuse_threads", profile_name),
        "bulk_capacity_wait_timeout": _optional_profile_float(
            config_profile, "bulk_capacity_wait_timeout", profile_name
        ),
        "max_foreground_operations": _optional_profile_int(
            config_profile, "max_foreground_operations", profile_name
        ),
        "checksum_reverify_interval": _optional_profile_float(
            config_profile, "checksum_reverify_interval", profile_name
        ),
        "backing_paths": config_backing_paths,
        "remote": config_remote,
        "local_display_names": tuple(label for _, label in local_entries),
        "remote_display_names": tuple(label for _, label in remote_entries),
    }


def _target_looks_like_profile_name(mount_target: Optional[str]) -> bool:
    if not mount_target:
        return False
    if mount_target.startswith(("/", ".", "~")):
        return False
    return "/" not in mount_target


def _can_auto_load_mount_profile(
    mount_target: Optional[str],
    backing_paths: Sequence[str],
    cache: Optional[str],
    cache_size: Optional[str],
    database: Optional[str],
    workers: Optional[int],
    remote: Sequence[str],
    key_file: Optional[str],
    foreground: Optional[bool],
    allow_other: Optional[bool],
    debug: Optional[bool],
    streaming_reads: Optional[bool],
    streaming_chunk_size: Optional[str],
    max_streaming_sessions: Optional[int],
    readdir_ttl: Optional[float],
    enable_watchers: Optional[bool],
    streaming_keep_after_close: Optional[str] = None,
    revalidate_after: Optional[float] = None,
    fuse_threads: Optional[bool] = None,
    checksum_reverify_interval: Optional[float] = None,
    bulk_capacity_wait_timeout: Optional[float] = None,
    max_foreground_operations: Optional[int] = None,
    max_sync_workers: Optional[int] = None,
    max_download_workers: Optional[int] = None,
    max_retained_streaming_sessions: Optional[int] = None,
    streaming_read_ahead_window: Optional[str] = None,
) -> bool:
    if not _target_looks_like_profile_name(mount_target):
        return False
    return not any((
        backing_paths,
        cache,
        cache_size,
        database,
        workers is not None,
        remote,
        key_file,
        foreground is not None,
        allow_other is not None,
        debug is not None,
        streaming_reads is not None,
        streaming_chunk_size,
        max_streaming_sessions is not None,
        readdir_ttl is not None,
        enable_watchers is not None,
        streaming_keep_after_close is not None,
        revalidate_after is not None,
        fuse_threads is not None,
        checksum_reverify_interval is not None,
        bulk_capacity_wait_timeout is not None,
        max_foreground_operations is not None,
        max_sync_workers is not None,
        max_download_workers is not None,
        max_retained_streaming_sessions is not None,
        streaming_read_ahead_window is not None,
    ))


def resolve_mount_configuration(
    mount_target: Optional[str],
    backing_paths: Sequence[str],
    config_path: Optional[Path],
    cache: Optional[str],
    cache_size: Optional[str],
    database: Optional[str],
    workers: Optional[int],
    remote: Sequence[str],
    key_file: Optional[str],
    foreground: Optional[bool],
    allow_other: Optional[bool],
    debug: Optional[bool],
    streaming_reads: Optional[bool],
    streaming_chunk_size: Optional[str],
    max_streaming_sessions: Optional[int],
    readdir_ttl: Optional[float],
    enable_watchers: Optional[bool],
    streaming_keep_after_close: Optional[str] = None,
    revalidate_after: Optional[float] = None,
    fuse_threads: Optional[bool] = None,
    checksum_reverify_interval: Optional[float] = None,
    bulk_capacity_wait_timeout: Optional[float] = None,
    max_foreground_operations: Optional[int] = None,
    max_sync_workers: Optional[int] = None,
    max_download_workers: Optional[int] = None,
    max_retained_streaming_sessions: Optional[int] = None,
    streaming_read_ahead_window: Optional[str] = None,
    progressive_listings: Optional[bool] = None,
) -> ResolvedMountConfig:
    config_values = {
        "ssh_transport": "paramiko",
        "mountpoint": None,
        "cache": None,
        "cache_size": None,
        "database": None,
        "workers": None,
        "max_sync_workers": None,
        "key_file": None,
        "foreground": None,
        "allow_other": None,
        "debug": None,
        "streaming_reads": None,
        "streaming_chunk_size": None,
        "max_streaming_sessions": None,
        "max_download_workers": None,
        "max_retained_streaming_sessions": None,
        "streaming_keep_after_close": None,
        "streaming_read_ahead_window": None,
        "readdir_ttl": None,
        "enable_watchers": None,
        "revalidate_after": None,
        "listing_max_stale": None,
        "progressive_listings": None,
        **{key: None for key in KERNEL_TIMEOUT_KEYS},
        "fuse_threads": None,
        "bulk_capacity_wait_timeout": None,
        "max_foreground_operations": None,
        "checksum_reverify_interval": None,
        "backing_paths": (),
        "remote": (),
        "local_display_names": (),
        "remote_display_names": (),
    }
    profile_name = None

    if config_path is not None:
        if not mount_target:
            raise click.ClickException("Provide the named mount profile when using --config")
        profile_name = mount_target
        config_values = _load_mount_profile_settings(config_path, profile_name)
    elif _can_auto_load_mount_profile(
        mount_target,
        backing_paths,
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
        streaming_keep_after_close,
        revalidate_after,
        fuse_threads,
        checksum_reverify_interval,
        bulk_capacity_wait_timeout,
        max_foreground_operations,
        max_sync_workers,
        max_download_workers,
        max_retained_streaming_sessions,
        streaming_read_ahead_window,
    ):
        available_configs = [candidate for candidate in default_mount_config_paths() if candidate.exists()]
        if available_configs:
            profile_name = mount_target
            for candidate in available_configs:
                try:
                    config_values = _load_mount_profile_settings(candidate, profile_name)
                    config_path = candidate
                    break
                except click.ClickException as exc:
                    if f"Mount profile '{profile_name}' not found" in str(exc):
                        continue
                    raise
            if config_path is None:
                searched = ", ".join(str(path) for path in available_configs)
                raise click.ClickException(
                    f"Mount profile '{profile_name}' not found in default config files: {searched}"
                )

    mountpoint = config_values["mountpoint"] if config_values["mountpoint"] is not None else mount_target

    foreground_cap = (
        max_foreground_operations if max_foreground_operations is not None
        else config_values["max_foreground_operations"]
    )
    if foreground_cap is not None:
        try:
            validate_cap(foreground_cap)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
    explicit_threads = (
        fuse_threads if fuse_threads is not None else config_values["fuse_threads"]
    )
    if foreground_cap is not None and explicit_threads is False:
        raise click.ClickException(
            "max_foreground_operations requires fuse_threads; it cannot be combined "
            "with fuse_threads = false"
        )
    threaded = foreground_cap is not None or bool(explicit_threads)
    if not mountpoint:
        raise click.ClickException("Missing mountpoint. Provide one directly or load it from --config.")

    cache = cache or config_values["cache"]
    if not cache:
        raise click.ClickException("Missing cache directory. Provide --cache or set 'cache' in the mount profile.")

    resolved_local = tuple(backing_paths) if backing_paths else config_values["backing_paths"]
    resolved_remote = tuple(remote) if remote else config_values["remote"]
    display_names = (
        (None,) * len(resolved_local) if backing_paths else config_values["local_display_names"]
    ) + (
        (None,) * len(resolved_remote) if remote else config_values["remote_display_names"]
    )

    download_worker_limit = (config_values["max_download_workers"]
                             if max_download_workers is None else max_download_workers)
    try:
        validate_download_limits({"max_download_workers": download_worker_limit})
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    ignored = tuple(
        name for name, override in zip(OBSOLETE_STREAMING_LIMITS, (
            max_streaming_sessions, max_retained_streaming_sessions,
        )) if override is not None or config_values[name] is not None
    )

    return ResolvedMountConfig(
        ssh_transport=config_values["ssh_transport"],
        max_download_workers=download_worker_limit,
        obsolete_streaming_limits=ignored,
        mountpoint=mountpoint,
        backing_paths=resolved_local,
        remote=resolved_remote,
        cache=cache,
        cache_size=cache_size or config_values["cache_size"] or DEFAULT_CACHE_SIZE,
        database=database or config_values["database"],
        workers=workers if workers is not None else (
            config_values["workers"] if config_values["workers"] is not None else DEFAULT_SYNC_WORKERS
        ),
        max_sync_workers=(
            max_sync_workers if max_sync_workers is not None else config_values["max_sync_workers"]
        ),
        key_file=key_file or config_values["key_file"],
        foreground=foreground if foreground is not None else (
            config_values["foreground"] if config_values["foreground"] is not None else False
        ),
        allow_other=allow_other if allow_other is not None else config_values["allow_other"],
        debug=debug if debug is not None else (
            config_values["debug"] if config_values["debug"] is not None else False
        ),
        streaming_reads=streaming_reads if streaming_reads is not None else (
            config_values["streaming_reads"] if config_values["streaming_reads"] is not None else True
        ),
        streaming_chunk_size=(
            streaming_chunk_size or config_values["streaming_chunk_size"] or DEFAULT_STREAMING_CHUNK_SIZE
        ),
        readdir_ttl=_validated_seconds(
            "readdir_ttl",
            readdir_ttl if readdir_ttl is not None else config_values["readdir_ttl"],
        ),
        enable_watchers=enable_watchers if enable_watchers is not None else (
            config_values["enable_watchers"]
            if config_values["enable_watchers"] is not None
            else False
        ),
        profile_name=profile_name,
        profile_source=config_path,
        streaming_keep_after_close=(
            streaming_keep_after_close
            if streaming_keep_after_close is not None
            else config_values["streaming_keep_after_close"]
        ),
        streaming_read_ahead_window=(
            streaming_read_ahead_window
            if streaming_read_ahead_window is not None
            else config_values["streaming_read_ahead_window"]
        ),
        revalidate_after=_validated_revalidate_after(
            revalidate_after if revalidate_after is not None else (
                config_values["revalidate_after"]
                if config_values["revalidate_after"] is not None
                else DEFAULT_REVALIDATE_AFTER
            )
        ),
        entry_timeout=config_values["entry_timeout"],
        negative_timeout=config_values["negative_timeout"],
        fuse_threads=threaded,
        max_foreground_operations=foreground_cap,
        bulk_capacity_wait_timeout=_validated_seconds(
            "bulk_capacity_wait_timeout",
            bulk_capacity_wait_timeout if bulk_capacity_wait_timeout is not None else (
                config_values["bulk_capacity_wait_timeout"]
            ),
        ),
        progressive_listings=(progressive_listings if progressive_listings is not None
                              else bool(config_values["progressive_listings"])),
        listing_max_stale=_validated_seconds(
            "listing_max_stale", config_values["listing_max_stale"]
        ) if config_values["listing_max_stale"] is not None else DEFAULT_LISTING_MAX_STALE,
        checksum_reverify_interval=_validated_seconds(
            "checksum_reverify_interval",
            checksum_reverify_interval if checksum_reverify_interval is not None else (
                config_values["checksum_reverify_interval"]
                if config_values["checksum_reverify_interval"] is not None
                else DEFAULT_CHECKSUM_REVERIFY_INTERVAL
            ),
        ),
        member_display_names=display_names,
    )

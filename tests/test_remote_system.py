"""
Real-remote system tests: the SSH backend, rsync over SSH and the remote
watcher against sshd running in Docker containers, then a real FUSE mount of
StorageFS with both containers as SSH members (issue #105).

The fixtures build the image in tests/remote/ (tagged by a hash of that
directory, so an edited Dockerfile is never tested stale), generate a
test-only ed25519 client key and one host key per member under the test's
tmp dir, and start two members on a user-defined Docker network. Everything
they create in Docker is named ``storage-test-<run id>-*`` and removed at
teardown: containers by the id ``docker create`` returned, the network by
its exact name.

RsyncBackend and RemoteWatcher run the system ``ssh`` with
``StrictHostKeyChecking=accept-new`` and no way to pass a config or
known-hosts file, so left alone they would write these throwaway host keys
into ~/.ssh/known_hosts and fail on the next run that reuses an IP. The
session fixture puts an ``ssh`` shim first on PATH that runs the real ssh
with ``-F`` pointing at a per-run config whose known_hosts already holds the
members' host keys, and logs every invocation; tests read that log to prove
which commands went over ssh.

Docker is a hard requirement of this gate: without it every test fails with
a message naming Docker. It never skips.
"""

import errno
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
import re
import secrets
import select
import shlex
import shutil
import signal
import socket
import stat
import statistics
import subprocess
import sys
import threading
import time
import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import List
from unittest import mock

import paramiko
import pytest

from storage.backends.base import interactive_request
from storage.backends.openssh import (
    MasterLost, MasterStartError, OpenSSHMaster, SessionClosed, SessionRefused,
)
from storage.backends.rsync import RsyncBackend
from storage.backends.ssh import SSHBackend, SSHTransportRegistry
from storage.backends.ssh_mux import ControlSockets
from storage.checksums import fast_checksum_bytes
from storage.cli_mount import shared_filesystems
from storage.fs import StorageFS
from storage.member_repairs import MemberRepairs
from storage.models import SyncStatus
from storage.mount_profiles import create_storage_members, resolve_member_configuration
from storage.sync_tasks import DirOperation
from storage.watcher import RemoteWatcher
from tests.fuse_mount import (
    FUSE_THREAD_MODES, ORPHAN_GRACE, _thread_stacks, fuse_mode_id, native_thread_state,
    release_orphaned_loop, run_fuse, stop_fuse, unmount_fuse,
)

IMAGE_DIR = Path(__file__).resolve().parent / "remote"
IMAGE_REPO = "storage-test-sshd"
REMOTE_ROOT = "/srv/storage"
REMOTE_USER = "storage"
MEMBER_COUNT = 2
# Set to 1 to connect through ports published on 127.0.0.1 even when the
# container IPs are routable (the fallback for hosts that cannot route to
# the bridge network).
FORCE_PUBLISHED_ENV = "STORAGE_TEST_REMOTE_PUBLISHED"


def _docker(*args, check=True, timeout=120.0, input=None):
    result = subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        input=input,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"docker {' '.join(args)} exited {result.returncode}: {result.stderr.strip()}"
        )
    return result


def _docker_bytes(*args, input: bytes = None) -> bytes:
    """Like _docker, for commands whose stdin or stdout is binary."""
    result = subprocess.run(["docker", *args], input=input, capture_output=True,
                            timeout=60.0)
    if result.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args[:4])} ... exited {result.returncode}: "
                           f"{result.stderr.decode(errors='replace').strip()}")
    return result.stdout


def _require_docker():
    if shutil.which("docker") is None:
        pytest.fail(
            "Docker is unavailable: no docker CLI on PATH. "
            "//:storage_tests_remote_gate needs Docker; see AGENTS.md.",
            pytrace=False,
        )
    try:
        info = _docker("info", "--format", "{{.ServerVersion}}", check=False, timeout=30.0)
    except subprocess.TimeoutExpired:
        pytest.fail("Docker is unavailable: `docker info` timed out.", pytrace=False)
    if info.returncode != 0:
        pytest.fail(
            "Docker is unavailable: `docker info` failed: "
            f"{(info.stderr or info.stdout).strip()}",
            pytrace=False,
        )


def _image_files() -> List[Path]:
    # Plain files only, so a stray subdirectory cannot break the copy below.
    return sorted(p for p in IMAGE_DIR.iterdir() if p.is_file())


def _image_tag() -> str:
    digest = hashlib.sha256()
    for path in _image_files():
        digest.update(path.name.encode() + b"\0")
        digest.update(path.read_bytes() + b"\0")
    return f"{IMAGE_REPO}:{digest.hexdigest()[:16]}"


def _ensure_image(build_root: Path) -> str:
    tag = _image_tag()
    if _docker("image", "inspect", tag, check=False).returncode == 0:
        return tag
    # Runfiles are symlinks, which a build context sends as symlinks;
    # copy the real files into a context of our own.
    context = build_root / "image-context"
    context.mkdir()
    for path in _image_files():
        shutil.copyfile(path, context / path.name)
    # Under Bazel's "long" (900s) test timeout, so a slow build still
    # reports why it failed.
    result = _docker("build", "--label", "storage-test=1", "-t", tag, str(context),
                     check=False, timeout=600.0)
    if result.returncode != 0:
        pytest.fail(f"Building {tag} failed:\n{result.stderr[-4000:]}", pytrace=False)
    # Older tags are left alone: another run may be about to start one.
    return tag


def _create_network(run_id: str) -> str:
    """Create the run's network, or fall back to Docker's default bridge.

    A host whose other projects hold most of Docker's predefined address
    pools can refuse a new network; the tests need only host-to-container
    traffic, which the default bridge also carries.
    """
    result = _docker("network", "create", "--label", "storage-test=1", run_id, check=False)
    if result.returncode == 0:
        return run_id
    # Docker 29.8's wording for pool exhaustion; other wordings hard-fail.
    if "address pools have been fully subnetted" in result.stderr:
        warnings.warn(f"docker network create {run_id}: {result.stderr.strip()}; "
                      "using the default bridge network")
        return "bridge"
    raise RuntimeError(f"docker network create {run_id} failed: {result.stderr.strip()}")


def _ssh_keygen(path: Path, comment: str):
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", comment, "-f", str(path)],
        check=True, capture_output=True, timeout=30.0,
    )


def _ssh_banner(host: str, port: int, timeout: float) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            return sock.recv(64).startswith(b"SSH-2.0-")
    except OSError:
        return False


def _wait_for(predicate, timeout: float = 10.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


@dataclass
class Member:
    name: str
    container: str
    ip: str
    host: str
    port: int
    host_pubkey: str


class RemoteCluster:
    """The running members and the client-side files the tests connect with."""

    def __init__(self, run_id: str, members: List[Member], key_path: Path, ssh_log: Path,
                 limited: Member, low_session_members: dict[int, Member]):
        self.run_id = run_id
        # The members a mount uses; limited is a separate container whose
        # sshd allows only three session channels per connection.
        self.members = members
        self.limited = limited
        self.low_session_members = low_session_members
        self.key_path = key_path
        self.ssh_log = ssh_log

    def exec(self, member: Member, command: str, user: str = REMOTE_USER,
             check: bool = True, input=None) -> subprocess.CompletedProcess:
        """Run a shell command inside the member's container."""
        return _docker("exec", "-i", "-u", user, member.container, "sh", "-c", command,
                       check=check, timeout=60.0, input=input)

    def read_remote(self, member: Member, rel_path: str) -> bytes:
        return _docker_bytes("exec", "-u", REMOTE_USER, member.container,
                             "cat", f"{REMOTE_ROOT}/{rel_path.lstrip('/')}")

    def write_remote(self, member: Member, rel_path: str, data: bytes):
        path = f"{REMOTE_ROOT}/{rel_path.lstrip('/')}"
        _docker_bytes("exec", "-i", "-u", REMOTE_USER, member.container, "sh", "-c",
                      f"mkdir -p \"$(dirname {shlex.quote(path)})\" && cat > {shlex.quote(path)}",
                      input=data)

    def ssh_log_lines(self) -> List[str]:
        if not self.ssh_log.exists():
            return []
        return self.ssh_log.read_text().splitlines()

    def backend_kwargs(self, member: Member) -> dict:
        return dict(
            name=member.name,
            host=member.host,
            remote_path=REMOTE_ROOT,
            username=REMOTE_USER,
            key_filename=str(self.key_path),
            port=member.port,
        )

    def wipe(self):
        """Empty every exported directory and end any inotifywait left over.

        A stopped watcher's remote inotifywait outlives it (#106); without
        this, the next test's check that one is running would pass early.
        """
        for member in [*self.members, self.limited, *self.low_session_members.values()]:
            self.exec(member, "pkill -u storage -x inotifywait", check=False)
            if not _wait_for(lambda member=member: self.exec(
                    member, "pgrep -u storage -x inotifywait", check=False).returncode != 0,
                    timeout=10.0, interval=0.1):
                raise RuntimeError(f"inotifywait in {member.container} survived pkill")
            self.exec(member, f"find {REMOTE_ROOT} -mindepth 1 -delete")


def _install_ssh_shim(work: Path, known_hosts: Path) -> tuple:
    real_ssh = shutil.which("ssh")
    if real_ssh is None:
        pytest.fail("No ssh client on PATH; the remote gate needs one.", pytrace=False)
    config = work / "ssh_config"
    config.write_text(
        f"UserKnownHostsFile {known_hosts}\n"
        "GlobalKnownHostsFile /dev/null\n"
        "IdentitiesOnly yes\n"
        "IdentityAgent none\n"
        "LogLevel ERROR\n"
    )
    log = work / "ssh_invocations.log"
    shim_dir = work / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "ssh"
    shim.write_text(
        "#!/bin/sh\n"
        "# Test-only: see tests/test_remote_system.py.\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(log))}\n"
        f"exec {shlex.quote(real_ssh)} -F {shlex.quote(str(config))} \"$@\"\n"
    )
    shim.chmod(0o755)
    return shim_dir, log


@pytest.fixture(scope="session")
def cluster(tmp_path_factory):
    _require_docker()
    work = tmp_path_factory.mktemp("remote-gate")
    run_id = f"storage-test-{os.getpid()}-{secrets.token_hex(3)}"
    created_containers: List[str] = []
    created_network = None
    old_path = os.environ.get("PATH", "")
    try:
        image = _ensure_image(work)

        key_path = work / "client_ed25519"
        _ssh_keygen(key_path, f"{run_id}-client")
        client_pub = (work / "client_ed25519.pub").read_text()

        network = _create_network(run_id)
        if network != "bridge":
            created_network = network

        force_published = os.environ.get(FORCE_PUBLISHED_ENV) == "1"

        def start_member(name: str, sshd_args=()) -> Member:
            keys = work / f"keys-{name}"
            keys.mkdir()
            _ssh_keygen(keys / "ssh_host_ed25519_key", f"{run_id}-{name}")
            (keys / "authorized_keys").write_text(client_pub)
            container = f"{run_id}-{name}"
            # create fails on a name clash, and teardown removes by the id it
            # returns, so only a container this run made is ever removed.
            container_id = _docker(
                "create", "--pull=never", "--name", container, "--network", network,
                "--label", "storage-test=1", "-p", "127.0.0.1::22",
                "-v", f"{keys}:/keys:ro", image, *sshd_args).stdout.strip()
            created_containers.append(container_id)
            _docker("start", container)
            ip = _docker("inspect", "-f",
                         "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                         container).stdout.strip()
            published = _docker("port", container, "22/tcp").stdout.split()[0]
            published_port = int(published.rsplit(":", 1)[1])
            candidates = [("127.0.0.1", published_port)]
            if not force_published:
                candidates.insert(0, (ip, 22))
            answered: List[tuple] = []

            def sshd_answers(candidates=candidates, answered=answered):
                for candidate in candidates:
                    if _ssh_banner(*candidate, 1.0):
                        answered.append(candidate)
                        return True
                return False

            if not _wait_for(sshd_answers, timeout=30.0, interval=0.2):
                logs = _docker("logs", container, check=False)
                pytest.fail(f"sshd in {container} never answered on {candidates} "
                            "(the Docker daemon must be on this host):\n"
                            f"{logs.stdout}{logs.stderr}", pytrace=False)
            host, port = answered[0]
            host_pubkey = (keys / "ssh_host_ed25519_key.pub").read_text().split()
            return Member(name, container, ip, host, port, " ".join(host_pubkey[:2]))

        members = [start_member(f"remote{index}") for index in range(MEMBER_COUNT)]
        # Same image; sshd allows three session channels per connection
        # instead of ten, so the SSH channel pool meets refusals.
        limited = start_member("limited", ("-o", "MaxSessions=3"))

        low_session_members = {
            limit: start_member(f"sessions-{limit}", ("-o", f"MaxSessions={limit}"))
            for limit in (1, 2)
        }

        known_hosts = work / "known_hosts"
        known_hosts.write_text("".join(
            f"{m.host if m.port == 22 else f'[{m.host}]:{m.port}'} {m.host_pubkey}\n"
            for m in [*members, limited, *low_session_members.values()]
        ))
        shim_dir, ssh_log = _install_ssh_shim(work, known_hosts)
        os.environ["PATH"] = f"{shim_dir}{os.pathsep}{old_path}"

        yield RemoteCluster(run_id, members, key_path, ssh_log, limited, low_session_members)
    finally:
        os.environ["PATH"] = old_path
        removals = [("rm", "-f", "-v", c) for c in created_containers]
        if created_network is not None:
            removals.append(("network", "rm", created_network))
        for removal in removals:
            try:
                _docker(*removal, check=False, timeout=60.0)
            except subprocess.TimeoutExpired:
                warnings.warn(f"docker {' '.join(removal)} timed out; remove it by hand")
        shutil.rmtree(work, ignore_errors=True)


@pytest.fixture
def remote(cluster):
    """The cluster, with every member's exported directory emptied first."""
    cluster.wipe()
    return cluster


@pytest.fixture
def ssh_backend(remote):
    backend = SSHBackend(**remote.backend_kwargs(remote.members[0]))
    yield backend
    backend.close()


def test_members_are_distinct_containers(remote):
    """The fixture is live: each member's sshd is its own container."""
    hostnames = {remote.exec(m, "hostname").stdout.strip() for m in remote.members}
    assert len(hostnames) == MEMBER_COUNT
    for member in remote.members:
        assert _ssh_banner(member.host, member.port, 2.0)


def test_ssh_backend_operations(remote, ssh_backend, tmp_path):
    member = remote.members[0]
    payload = secrets.token_bytes(200_000)
    source = tmp_path / "upload.bin"
    source.write_bytes(payload)

    ssh_backend.mkdir("/dir")
    ssh_backend.copy_from_local(source, "/dir/upload.bin")

    # The bytes landed inside the container, read back through docker exec.
    assert remote.read_remote(member, "dir/upload.bin") == payload
    assert remote.exec(member, f"stat -c %U {REMOTE_ROOT}/dir/upload.bin").stdout.strip() \
        == REMOTE_USER

    assert ssh_backend.exists("/dir/upload.bin")
    assert not ssh_backend.exists("/dir/absent.bin")
    assert ssh_backend.isdir("/dir")
    assert ssh_backend.listdir("/dir") == ["upload.bin"]
    assert ssh_backend.stat("/dir/upload.bin").st_size == len(payload)
    assert ssh_backend.get_size("/dir/upload.bin") == len(payload)
    assert ssh_backend.read_file("/dir/upload.bin", 1000, 64) == payload[1000:1064]

    # A file made inside the container is visible and downloads intact.
    made_remotely = secrets.token_bytes(50_000)
    remote.write_remote(member, "dir/made-remotely.bin", made_remotely)
    assert sorted(ssh_backend.listdir("/dir")) == ["made-remotely.bin", "upload.bin"]
    download = tmp_path / "download.bin"
    ssh_backend.copy_to_local("/dir/made-remotely.bin", download)
    assert download.read_bytes() == made_remotely


def test_ssh_backend_rename_replaces_an_existing_file(remote, ssh_backend, tmp_path):
    """A rename onto an existing name replaces it, as rename(2) does: the
    save path of most editors (ditz rename-over-existing-file). Plain SFTP
    rename fails when the target exists on OpenSSH."""
    member = remote.members[0]
    new, old = secrets.token_bytes(10_000), secrets.token_bytes(20_000)
    for name, payload in (("save.tmp", new), ("saved.txt", old)):
        (tmp_path / name).write_bytes(payload)
        ssh_backend.copy_from_local(tmp_path / name, f"/renames/{name}")
    ssh_backend.rename("/renames/save.tmp", "/renames/saved.txt")
    assert remote.read_remote(member, "renames/saved.txt") == new
    assert not ssh_backend.exists("/renames/save.tmp")


@pytest.fixture
def storage_over_ssh(ssh_backend, tmp_path):
    """A StorageFS (not mounted) whose one member is the SSH member, with
    its first replacing member rename failing as an unreachable member's
    would. A rename onto a name the namespace did not hold never reaches
    rename on SSH (no verified no-replace operation): calls stays empty."""
    (tmp_path / "cache").mkdir()
    fs = StorageFS(
        cache_root=tmp_path / "cache",
        state_db=tmp_path / "state.db",
        backends={ssh_backend.name: ssh_backend},
        cache_size=10 * 1024 * 1024,
        num_sync_workers=1,
        start_sync=False,
    )
    fs.sync_manager.config.monitor_interval = 0.1
    real_rename, calls = ssh_backend.rename, []

    def failing_once(*args):
        calls.append(args)
        if len(calls) == 1:
            raise OSError("member unreachable")
        return real_rename(*args)

    with mock.patch.object(ssh_backend, "rename", side_effect=failing_once):
        yield fs, calls
    fs.sync_manager.stop()
    fs.state_manager.close()


def _write_through(fs, path: str, data: bytes):
    fh = fs.create(path, 0o644)
    fs.write(path, data, 0, fh)
    fs.release(path, fh)


def _wait_clean(fs, path: str):
    assert _wait_for(lambda: getattr(fs.state_manager.get_file_metadata(path), "sync_status", None)
                     == SyncStatus.CLEAN, timeout=30.0), f"{path} never synced"


def _repairs(cache_dir):
    """Read from the carriers on disk, as a fresh open of the cache would."""
    return sorted((m, r.old_path, r.new_path)
                  for r in MemberRepairs(cache_dir).list() for m in r.members)


def test_missed_rename_never_overwrites_a_new_target_on_an_ssh_member(
        remote, ssh_backend, storage_over_ssh, tmp_path):
    """The SSH member missed /a.txt -> /b.txt and gained an unrelated
    /b.txt inside the container. SSHBackend.rename uses posix-rename, which
    replaces its target, so a replay would destroy it: it is not replayed,
    and both objects stay."""
    fs, calls = storage_over_ssh
    member = remote.members[0]
    fs.sync_manager.start()
    _write_through(fs, "/a.txt", b"old bytes")
    _wait_clean(fs, "/a.txt")
    assert fs.sync_manager.wait_for_completion(timeout=30.0)

    fs.rename("/a.txt", "/b.txt")
    remote.write_remote(member, "b.txt", b"unrelated writer")
    # A retry queued by an older build carries only the two names.
    fs.sync_manager.queue_dir_sync("/a.txt", DirOperation.RENAME, new_path="/b.txt",
                                   backend_hint=ssh_backend.name, force=True)
    assert fs.sync_manager.wait_for_completion(timeout=30.0)
    fs.sync_manager.stop()

    assert remote.read_remote(member, "b.txt") == b"unrelated writer"
    assert remote.read_remote(member, "a.txt") == b"old bytes"
    # /b.txt was not the namespace's: SSH has no verified no-replace rename,
    # so the member was never asked to rename at all.
    assert calls == []
    # The mount's own record and the queued task's, each its own carrier.
    assert _repairs(tmp_path / "cache") == [(ssh_backend.name, "/a.txt", "/b.txt")] * 2


def test_missed_rename_never_moves_a_reused_source_on_an_ssh_member(
        remote, ssh_backend, storage_over_ssh):
    """The SSH member missed /d -> /e; /d was made again through the mount
    and gained a file inside the container. A replay would carry the new
    /d's contents to /e."""
    fs, calls = storage_over_ssh
    member = remote.members[0]
    fs.mkdir("/d", 0o755)
    remote.write_remote(member, "d/kept.txt", b"k")
    fs.rename("/d", "/e")
    fs.mkdir("/d", 0o755)
    remote.write_remote(member, "d/new.txt", b"n")

    fs.sync_manager.start()
    assert fs.sync_manager.wait_for_completion(timeout=30.0)
    fs.sync_manager.stop()

    assert sorted(ssh_backend.listdir("/d")) == ["kept.txt", "new.txt"]
    assert not ssh_backend.exists("/e")
    assert calls == []
    assert _repairs(fs.cache_manager.cache_root) == [(ssh_backend.name, "/d", "/e")]


@pytest.fixture
def plain_storage_over_ssh(ssh_backend, tmp_path):
    """A StorageFS (not mounted) whose one member is the SSH member."""
    (tmp_path / "cache").mkdir()
    fs = StorageFS(
        cache_root=tmp_path / "cache",
        state_db=tmp_path / "state.db",
        backends={ssh_backend.name: ssh_backend},
        cache_size=10 * 1024 * 1024,
        num_sync_workers=1,
        start_sync=False,
    )
    fs.sync_manager.config.monitor_interval = 0.1
    yield fs
    fs.sync_manager.stop()
    fs.state_manager.close()


def _synced_over_ssh(fs, path, data):
    fs.sync_manager.start()
    _write_through(fs, path, data)
    _wait_clean(fs, path)
    assert fs.sync_manager.wait_for_completion(timeout=30.0)
    fs.sync_manager.stop()


def test_first_rename_onto_an_occupied_ssh_name_keeps_both(
        remote, ssh_backend, plain_storage_over_ssh):
    """The SSH member holds a /b.txt the namespace never had: the first
    member rename of /a.txt -> /b.txt is not made there (SSH has no verified
    no-replace rename), both objects stay, the namespace move stands, and a
    repair names both paths (Ted's first-attempt ruling on #183)."""
    fs = plain_storage_over_ssh
    member = remote.members[0]
    _synced_over_ssh(fs, "/a.txt", b"renamed bytes")
    remote.write_remote(member, "b.txt", b"unrelated writer")
    fs.rename("/a.txt", "/b.txt")
    assert remote.read_remote(member, "b.txt") == b"unrelated writer"
    assert remote.read_remote(member, "a.txt") == b"renamed bytes"
    assert fs.cache_manager.get_cache_path("/b.txt").exists()
    assert _repairs(fs.cache_manager.cache_root) == [(ssh_backend.name, "/a.txt", "/b.txt")]


def test_first_rename_onto_a_free_ssh_name_is_not_made_unverified(
        remote, ssh_backend, plain_storage_over_ssh):
    """A directory, and a file, moved to names that are free on the SSH
    member: still not moved there, since nothing on SSH guarantees the
    names stay free; the sources stay and repairs are recorded."""
    fs = plain_storage_over_ssh
    member = remote.members[0]
    fs.mkdir("/d", 0o755)
    remote.write_remote(member, "d/kept.txt", b"k")
    fs.rename("/d", "/e")
    assert sorted(ssh_backend.listdir("/d")) == ["kept.txt"]
    assert not ssh_backend.exists("/e")
    _synced_over_ssh(fs, "/f.txt", b"file bytes")
    fs.rename("/f.txt", "/g.txt")
    assert remote.read_remote(member, "f.txt") == b"file bytes"
    assert not ssh_backend.exists("/g.txt")
    assert _repairs(fs.cache_manager.cache_root) == sorted(
        [(ssh_backend.name, "/d", "/e"), (ssh_backend.name, "/f.txt", "/g.txt")])


def test_first_rename_onto_an_occupied_ssh_directory_keeps_both(
        remote, ssh_backend, plain_storage_over_ssh):
    """The SSH member holds an unrelated /e with a file in it: /d -> /e is
    not made there, and both directories keep their contents."""
    fs = plain_storage_over_ssh
    member = remote.members[0]
    fs.mkdir("/d", 0o755)
    remote.write_remote(member, "d/mine.txt", b"mine")
    remote.write_remote(member, "e/theirs.txt", b"theirs")
    fs.rename("/d", "/e")
    assert sorted(ssh_backend.listdir("/d")) == ["mine.txt"]
    assert sorted(ssh_backend.listdir("/e")) == ["theirs.txt"]
    assert _repairs(fs.cache_manager.cache_root) == [(ssh_backend.name, "/d", "/e")]


def test_an_intended_replacement_whose_ssh_source_vanished_keeps_the_target(
        remote, ssh_backend, plain_storage_over_ssh):
    """Both files are recorded on the SSH member, but its /a.txt was removed
    inside the container: renaming /a.txt over /b.txt moves nothing there,
    is recorded as a miss, and the member's /b.txt keeps its bytes
    (CTO-183-SOURCE-OUTCOME)."""
    fs = plain_storage_over_ssh
    member = remote.members[0]
    _synced_over_ssh(fs, "/a.txt", b"renamed bytes")
    _synced_over_ssh(fs, "/b.txt", b"replaced bytes")
    remote.exec(member, f"rm {REMOTE_ROOT}/a.txt")
    fs.rename("/a.txt", "/b.txt")
    assert remote.read_remote(member, "b.txt") == b"replaced bytes"
    [record] = MemberRepairs(fs.cache_manager.cache_root).list()
    assert (record.state, record.old_path, record.new_path) == ("open", "/a.txt", "/b.txt")
    assert "no source" in record.reason


def test_intended_replacement_still_replaces_on_an_ssh_member(
        remote, ssh_backend, plain_storage_over_ssh):
    """Control: /b.txt is the namespace's, synced to the SSH member;
    renaming /a.txt over it replaces it there, as rename(2) does."""
    fs = plain_storage_over_ssh
    member = remote.members[0]
    _synced_over_ssh(fs, "/a.txt", b"renamed bytes")
    _synced_over_ssh(fs, "/b.txt", b"replaced bytes")
    fs.rename("/a.txt", "/b.txt")
    assert remote.read_remote(member, "b.txt") == b"renamed bytes"
    assert not ssh_backend.exists("/a.txt")
    assert _repairs(fs.cache_manager.cache_root) == []


def test_filesystem_identity_tells_same_and_different_filesystems_apart(remote):
    """Two roots in one container share a device unless one is its own mount."""
    member = remote.members[0]
    remote.exec(member, f"mkdir -p {REMOTE_ROOT}/sub")
    # /dev/shm is a tmpfs mount in every Docker container: a second filesystem.
    kwargs = remote.backend_kwargs(member)
    backends = {
        "same0": SSHBackend(**{**kwargs, "name": "same0"}),
        "same1": SSHBackend(**{**kwargs, "name": "same1", "remote_path": f"{REMOTE_ROOT}/sub"}),
        "other": SSHBackend(**{**kwargs, "name": "other", "remote_path": "/dev/shm"}),
    }
    try:
        assert shared_filesystems(backends) == [["same0", "same1"]]
    finally:
        for backend in backends.values():
            backend.close()


def test_filesystem_identity_of_a_missing_root_is_none(remote):
    backend = SSHBackend(**{**remote.backend_kwargs(remote.members[0]),
                            "remote_path": "/no/such/root"})
    try:
        assert backend.filesystem_identity() is None
    finally:
        backend.close()


def _ssh_to(line: str, member: Member) -> bool:
    """Whether a shim log line is an ssh invocation aimed at this member."""
    args = line.split()
    pairs = list(zip(args, args[1:]))
    # The watcher passes user@host; rsync passes -l user and the bare host.
    target = (f"{REMOTE_USER}@{member.host}" in args
              or (("-l", REMOTE_USER) in pairs and member.host in args))
    return target and ("-p", str(member.port)) in pairs


def _count_downloads(backend, monkeypatch) -> list:
    calls = []
    original = backend.copy_to_local

    def counting(virtual_path, local_path):
        calls.append(virtual_path)
        return original(virtual_path, local_path)

    monkeypatch.setattr(backend, "copy_to_local", counting)
    return calls


def test_fast_checksum_uses_remote_xxh128sum(remote, ssh_backend, monkeypatch):
    member = remote.members[0]
    payload = secrets.token_bytes(300_000)
    remote.write_remote(member, "hashed.bin", payload)
    remote_digest = remote.exec(member, f"xxh128sum {REMOTE_ROOT}/hashed.bin").stdout.split()[0]
    assert remote_digest == fast_checksum_bytes(payload)

    downloads = _count_downloads(ssh_backend, monkeypatch)
    assert ssh_backend.get_fast_checksum("/hashed.bin") == remote_digest
    assert downloads == [], "the fast path must hash on the remote, not download"


def test_fast_checksum_falls_back_to_download(remote, ssh_backend, monkeypatch):
    member = remote.members[0]
    payload = secrets.token_bytes(300_000)
    remote.write_remote(member, "hashed.bin", payload)
    xxh = remote.exec(member, "command -v xxh128sum").stdout.strip()
    assert xxh, "the image must ship xxh128sum for the fast-path test to mean anything"

    remote.exec(member, f"mv {xxh} {xxh}.hidden", user="root")
    try:
        assert remote.exec(member, "command -v xxh128sum", check=False).returncode != 0
        downloads = _count_downloads(ssh_backend, monkeypatch)
        assert ssh_backend.get_fast_checksum("/hashed.bin") == fast_checksum_bytes(payload)
        assert downloads == ["/hashed.bin"]
    finally:
        remote.exec(member, f"mv {xxh}.hidden {xxh}", user="root")


def test_rsync_write_over_ssh(remote, tmp_path):
    member = remote.members[1]
    backend = RsyncBackend(**remote.backend_kwargs(member))
    try:
        payload = secrets.token_bytes(400_000)
        source = tmp_path / "rsynced.bin"
        source.write_bytes(payload)
        log_before = len(remote.ssh_log_lines())

        backend.copy_from_local(source, "/sub/rsynced.bin")

        assert remote.read_remote(member, "sub/rsynced.bin") == payload
        rsync_calls = [line for line in remote.ssh_log_lines()[log_before:]
                       if "rsync --server" in line]
        assert rsync_calls, "the write must go through rsync over the ssh shim"
        assert all(_ssh_to(line, member) for line in rsync_calls)

        download = tmp_path / "back.bin"
        backend.copy_to_local("/sub/rsynced.bin", download)
        assert download.read_bytes() == payload
    finally:
        backend.close()


@pytest.mark.parametrize("backend_class", [SSHBackend, RsyncBackend], ids=["ssh", "rsync"])
def test_member_link_lstat_and_readlink(remote, backend_class):
    """A member's link: lstat reports it, readlink returns its target, and
    real sftp-server's answers for a non-link and a missing path map to
    EINVAL and ENOENT (ditz member-symlink-readlink)."""
    member = remote.members[0]
    remote.write_remote(member, "dir/target.txt", b"target")
    remote.exec(member, f"ln -s ../dir/target.txt {REMOTE_ROOT}/dir/link.txt")
    backend = backend_class(**remote.backend_kwargs(member))
    try:
        assert stat.S_ISLNK(backend.lstat("/dir/link.txt").st_mode)
        assert stat.S_ISREG(backend.stat("/dir/link.txt").st_mode)
        assert stat.S_ISDIR(backend.lstat("/").st_mode)
        assert backend.readlink("/dir/link.txt") == "../dir/target.txt"
        with pytest.raises(OSError) as not_link:
            backend.readlink("/dir/target.txt")
        assert not_link.value.errno == errno.EINVAL
        with pytest.raises(FileNotFoundError):
            backend.readlink("/dir/missing")
        assert backend.is_available()
    finally:
        backend.close()


@pytest.mark.parametrize("backend_class", [SSHBackend, RsyncBackend], ids=["ssh", "rsync"])
def test_mounted_member_only_link_reads_through_the_mount(remote, mounted_factory,
                                                          backend_class):
    """A link made on a member (not through the mount) is a link through it:
    lstat, readlink, and a read that the kernel resolves through the union
    to a target on the other member."""
    m0, m1 = remote.members
    remote.write_remote(m1, "data/target.txt", b"target bytes")
    remote.exec(m0, f"mkdir -p {REMOTE_ROOT}/links && "
                    f"ln -s ../data/target.txt {REMOTE_ROOT}/links/link.txt")
    mnt = mounted_factory(backend_class=backend_class)
    link = mnt.mount / "links" / "link.txt"

    assert stat.S_ISLNK(os.lstat(link).st_mode)
    assert "link.txt" in os.listdir(mnt.mount / "links")
    assert stat.S_ISLNK(os.lstat(link).st_mode)
    assert os.readlink(link) == "../data/target.txt"
    assert link.read_bytes() == b"target bytes"
    assert not os.path.lexists(mnt.cache / "links" / "link.txt")


@pytest.mark.parametrize("backend_class", [SSHBackend, RsyncBackend], ids=["ssh", "rsync"])
def test_mounted_link_is_placed_on_the_member_holding_its_target(remote, mounted_factory,
                                                                 backend_class):
    """ln -s through the mount: the link syncs to the member holding its
    target (and its directory is made there), not to the other member
    (ditz symlink-replication)."""
    m0, m1 = remote.members
    remote.write_remote(m1, "data/t.txt", b"target bytes")
    mnt = mounted_factory(backend_class=backend_class)
    (mnt.mount / "links").mkdir()

    os.symlink("../data/t.txt", mnt.mount / "links" / "l")

    link = mnt.mount / "links" / "l"
    assert stat.S_ISLNK(os.lstat(link).st_mode)
    assert link.read_bytes() == b"target bytes"
    readlink = f"readlink {REMOTE_ROOT}/links/l"
    assert _wait_for(lambda: remote.exec(m1, readlink, check=False).stdout.strip()
                     == "../data/t.txt", timeout=30.0), "the link never reached its target's member"
    assert remote.exec(m0, f"test -L {REMOTE_ROOT}/links/l", check=False).returncode != 0
    with pytest.raises(PermissionError):
        os.symlink("/etc/hostname", mnt.mount / "absolute")


def _watcher_for(remote, member, on_change) -> RemoteWatcher:
    return RemoteWatcher(
        backend_name=member.name,
        ssh_host=member.host,
        ssh_port=member.port,
        remote_path=REMOTE_ROOT,
        on_change=on_change,
        username=REMOTE_USER,
        key_filename=str(remote.key_path),
    )


def _remote_inotifywait_running(remote, member) -> bool:
    return remote.exec(member, "pgrep -u storage -x inotifywait",
                       check=False).returncode == 0


def _wait_for_remote_inotifywait(remote, member):
    # RuntimeError, not an assertion: the #106 xfail expects only
    # AssertionError, and a watcher that never starts must not pass as it.
    if not _wait_for(lambda: _remote_inotifywait_running(remote, member),
                     timeout=20.0, interval=0.2):
        raise RuntimeError(f"inotifywait never started in {member.container}")


def _wait_for_watch(remote, member, rel_dir: str, events: List[str]):
    """Block until a change under rel_dir reaches the watcher.

    inotifywait -r sets its watches after it starts, so a running process
    is not a ready one: touch probe files until one is reported.
    """
    _wait_for_remote_inotifywait(remote, member)
    deadline = time.monotonic() + 20.0
    index = 0
    while time.monotonic() < deadline:
        probe = "/" + "/".join(part for part in (rel_dir, f".probe-{index}") if part)
        remote.exec(member, f"touch {REMOTE_ROOT}{probe}")
        if _wait_for(lambda: probe in events, timeout=0.5):
            return
        index += 1
    raise RuntimeError(f"the watcher on {member.container} never reported a probe")


def test_watcher_reports_change_made_in_container(remote):
    member = remote.members[0]
    remote.exec(member, f"mkdir -p {REMOTE_ROOT}/watched")
    token = secrets.token_hex(4)
    events: List[str] = []
    seen = threading.Event()

    def on_change(virtual_path):
        events.append(virtual_path)
        if virtual_path == f"/watched/new-{token}":
            seen.set()

    log_before = len(remote.ssh_log_lines())
    watcher = _watcher_for(remote, member, on_change)
    watcher.start()
    try:
        _wait_for_watch(remote, member, "watched", events)
        assert not seen.is_set()

        remote.exec(member, f"echo changed > {REMOTE_ROOT}/watched/new-{token}")

        assert seen.wait(15.0), f"no watcher event for the docker exec change; saw {events}"
        # The parent directory is invalidated too. The probes also did that,
        # so look only after the change's own first event.
        first = events.index(f"/watched/new-{token}")
        assert _wait_for(lambda: "/watched" in events[first + 1:], timeout=5.0), events
        assert any("inotifywait" in line and _ssh_to(line, member)
                   for line in remote.ssh_log_lines()[log_before:])
    finally:
        watcher.stop()


# Known failure, #106: stop() kills only the local ssh; without a pty the
# remote inotifywait is reparented to init and lives until its next event.
# strict, so the fix turns this red and the marker comes off; raises, so a
# setup error (no Docker) is still an error and not an expected failure.
@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="#106: remote inotifywait outlives RemoteWatcher.stop()")
def test_watcher_stop_ends_remote_inotifywait(remote):
    member = remote.members[1]
    events: List[str] = []
    watcher = _watcher_for(remote, member, events.append)
    watcher.start()
    try:
        # Stop a fully established watch, not one still setting up.
        _wait_for_watch(remote, member, "", events)
    finally:
        watcher.stop()
    assert _wait_for(lambda: not _remote_inotifywait_running(remote, member),
                     timeout=10.0, interval=0.2), \
        "inotifywait still runs in the container after RemoteWatcher.stop()"


# --- Mounted half: a real FUSE mount of StorageFS over two SSH members ----

MOUNT_TIMEOUT = 30.0


@dataclass
class Mounted:
    fs: object
    mount: Path
    cache: Path
    backends: dict
    thread: threading.Thread
    fuse_threads: bool = False
    # Set by a test that unmounts itself, so teardown does not report the
    # mount as lost.
    unmounted_by_test: bool = False


@pytest.fixture(params=FUSE_THREAD_MODES, ids=fuse_mode_id)
def mounted_factory(remote, tmp_path, request):
    """Factory mounting StorageFS over remote0 and remote1 (both SSHBackend).

    Every mounted test runs twice, with the single-threaded FUSE loop and
    with fuse_threads (Mounted.fuse_threads says which). Unlike the other
    mounted suites this never skips: a mount that does not come up is a
    failure.
    """
    from storage.fs import StorageFS

    fuse_threads = request.param

    created: List[tuple] = []

    def make(backend_kwargs=None, backend_class=SSHBackend, *, backends=None, **fs_kwargs) -> Mounted:
        """backend_kwargs: backend_class arguments per member name, in place
        of one member per container."""
        assert not created, "one mount per test"
        mount = tmp_path / "mount"
        cache = tmp_path / "cache"
        mount.mkdir()
        cache.mkdir()
        if backends is None:
            if backend_kwargs is None:
                backend_kwargs = {m.name: remote.backend_kwargs(m) for m in remote.members}
            backends = {name: backend_class(**kwargs) for name, kwargs in backend_kwargs.items()}
        fs_kwargs.setdefault("num_sync_workers", 2)
        fs = StorageFS(cache_root=cache, state_db=tmp_path / "state.db",
                       backends=backends, cache_size=256 * 1024 * 1024, **fs_kwargs)
        errors: List[BaseException] = []
        # libfuse calls destroy on unmount; record it, so teardown runs it
        # itself exactly when libfuse never did.
        destroy_called = threading.Event()
        libfuse_destroy = fs.destroy

        def tracked_destroy(path):
            destroy_called.set()
            return libfuse_destroy(path)

        fs.destroy = tracked_destroy

        def run():
            try:
                run_fuse(fs, mount, fuse_threads=fuse_threads)
            except BaseException as exc:  # reported by the failure below
                errors.append(exc)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        handle = Mounted(fs, mount, cache, backends, thread, fuse_threads)
        came_up = _wait_for(lambda: os.path.ismount(mount) or bool(errors),
                            timeout=MOUNT_TIMEOUT, interval=0.1) and os.path.ismount(mount)
        created.append((handle, thread, errors, came_up, destroy_called))
        if not came_up:
            pytest.fail(f"FUSE mount did not come up: {errors or 'timed out'}", pytrace=False)
        return handle

    yield make

    problems: List[str] = []
    for handle, thread, errors, came_up, destroy_called in created:
        try:
            if os.path.ismount(handle.mount):
                problems += unmount_fuse(handle.mount)
            elif came_up and not handle.unmounted_by_test:
                problems.append("the mount went away before teardown")
            # On unmount libfuse calls StorageFS.destroy, which stops the
            # watchers and sync workers; a hang there leaves this thread alive.
            # With fuse_threads libfuse first joins its workers, so a request
            # still in a member call delays the end by up to that call's
            # SFTP timeout.
            # A member call retries once on a dropped link (ssh.py), so allow
            # two SFTP timeouts.
            join_timeout = 30.0
            if handle.fuse_threads:
                join_timeout += 2 * max(b.sftp_operation_timeout for b in handle.backends.values())
            orphan_note = ""
            join_deadline = time.monotonic() + join_timeout
            thread.join(timeout=min(join_timeout, ORPHAN_GRACE))
            if thread.is_alive() and not os.path.ismount(handle.mount):
                orphan_note = release_orphaned_loop(
                    handle.fs, thread,
                    wait=max(0.0, min(10.0, join_deadline - time.monotonic())))
            thread.join(timeout=max(0.0, join_deadline - time.monotonic()))
            if thread.is_alive():
                problems.append("the FUSE thread did not finish after unmount "
                                "(a request still in a member call, StorageFS.destroy "
                                "hung, or a lazy unmount still held open); "
                                f"destroy entered: {destroy_called.is_set()}; "
                                f"orphan release: {orphan_note or 'not tried'}\n"
                                + native_thread_state(thread, handle.mount) + "\n"
                                + _thread_stacks())
            elif not destroy_called.is_set():
                if came_up:
                    problems.append("libfuse unmounted without calling destroy")
                # Either way the sync workers still run; stop them.
                handle.fs.destroy("/")
            if errors:
                problems.append(f"the FUSE thread raised: {errors}")
        except Exception as exc:
            problems.append(f"teardown raised {exc!r}")
        finally:
            for backend in handle.backends.values():
                backend.close()
    # libfuse 2's teardown resets SIGPIPE to its default behind Python's back
    # (tests/test_fuse_thread_state.py); without this, a later test writing to
    # a socket whose far end was killed ends the whole run with exit 141.
    signal.signal(signal.SIGPIPE, signal.SIG_IGN)
    if problems:
        pytest.fail("mount teardown: " + "; ".join(problems), pytrace=False)


def _mount_table_type(mount: Path) -> str:
    """The filesystem type /proc/self/mountinfo records for the mount point."""
    target = str(mount.resolve())
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, _, right = line.partition(" - ")
        fields = left.split()
        if len(fields) < 5:
            continue
        # mountinfo writes space, tab, newline and backslash as \NNN octal
        mount_point = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
        if mount_point == target:
            return right.split()[0]
    raise AssertionError(f"{target} is not in /proc/self/mountinfo")


def test_progressive_tabs_share_ssh_transport_without_serializing_directories(
        remote, mounted_factory, monkeypatch):
    holder = remote.members[0]
    payload = b"the only copy"
    remote.write_remote(holder, "busy/first", b"first")
    remote.write_remote(holder, "quick/only", payload)
    mnt = mounted_factory(progressive_listings=True, streaming_reads=True)
    backend = mnt.backends[holder.name]
    original = backend.listdir_attrs
    entered, release, expired = threading.Event(), threading.Event(), threading.Event()

    def hold_one_channel(path):
        if path != "/busy":
            return original(path)
        with backend._pool.sftp(backend.connect_timeout):
            entered.set()
            if not release.wait(12):
                expired.set()
            return original(path)

    monkeypatch.setattr(backend, "listdir_attrs", hold_one_channel)
    try:
        # The other member completes the first enumeration. The holder's scan
        # and its real SFTP lease remain live throughout the second tab's read.
        os.listdir(mnt.mount / "busy")
        assert entered.wait(3)
        assert _wait_for(lambda: "only" in os.listdir(mnt.mount / "quick"), timeout=5)
        assert (mnt.mount / "quick" / "only").read_bytes() == payload
        assert not expired.is_set()
    finally:
        release.set()
    assert _wait_for(lambda: "first" in os.listdir(mnt.mount / "busy"))


def test_mount_over_ssh_members_is_typed_fuse_sshfs(remote, mounted_factory):
    """GLib treats only fuse.sshfs (not plain fuse) as a remote filesystem."""
    mnt = mounted_factory()
    assert _mount_table_type(mnt.mount) == "fuse.sshfs"


def test_mounted_write_syncs_to_both_members(remote, mounted_factory):
    from storage.file_config import FileConfig, set_file_config

    m0, m1 = remote.members
    for member in (m0, m1):
        assert remote.exec(member, f"ls -A {REMOTE_ROOT}").stdout.strip() == "", \
            "members must start empty or the replica check proves nothing"
    mnt = mounted_factory()
    # Replica count is read from the xattr on the cache path, inherited down.
    set_file_config(mnt.cache, FileConfig(replica_count=2))

    payload = secrets.token_bytes(300_000)
    (mnt.mount / "replicated.bin").write_bytes(payload)

    for member in (m0, m1):
        assert _wait_for(
            lambda member=member: remote.exec(
                member, f"cat {REMOTE_ROOT}/replicated.bin 2>/dev/null | wc -c"
            ).stdout.strip() == str(len(payload)), timeout=30.0), \
            f"{member.name} never received the replica"
        assert remote.read_remote(member, "replicated.bin") == payload


def test_watcher_reports_established_watches_after_every_restart(remote):
    # on_resync is what drops a mount's listings after an outage: it must
    # fire once the real inotifywait says its watches are set (the first
    # time too), and again for the process the watcher restarts after the
    # remote one dies.
    member = remote.members[0]
    resyncs: List[float] = []
    watcher = _watcher_for(remote, member, lambda _path: None)
    watcher.on_resync = lambda: resyncs.append(time.monotonic())
    watcher.start()
    try:
        assert _wait_for(lambda: len(resyncs) >= 1, timeout=20.0, interval=0.2), \
            "no 'Watches established' from the first inotifywait"
        remote.exec(member, "pkill -u storage -x inotifywait", check=False)
        assert _wait_for(lambda: len(resyncs) >= 2, timeout=40.0, interval=0.2), \
            "no resync after the remote inotifywait was killed"
    finally:
        watcher.stop()


def test_mounted_watcher_refreshes_listing(remote, mounted_factory):
    m1 = remote.members[1]
    log_before = len(remote.ssh_log_lines())
    mnt = mounted_factory(enable_watchers=True)
    assert mnt.fs._readdir_snapshot_ttl == float("inf"), \
        "both SSH members must be watchable, else a TTL would mask the watcher"
    os.listdir(mnt.mount)  # primes the snapshot; only the watcher can refresh it

    # A running inotifywait is not a ready one (its watches are set after it
    # starts): create probe files in the member until one shows up in the
    # mount's listing. Not dot-named, so no listing filter can hide them.
    deadline = time.monotonic() + 20.0
    index = 0
    while True:
        probe = f"probe-{index}"
        remote.write_remote(m1, probe, b"")
        if _wait_for(lambda: probe in os.listdir(mnt.mount), timeout=0.5):
            break
        index += 1
        if time.monotonic() >= deadline:
            pytest.fail(f"the mount's watcher on {m1.container} never refreshed the listing",
                        pytrace=False)

    token = secrets.token_hex(4)
    name = f"from-container-{token}.txt"
    body = f"hello {token}\n".encode()
    assert name not in os.listdir(mnt.mount)

    remote.write_remote(m1, name, body)

    assert _wait_for(lambda: name in os.listdir(mnt.mount), timeout=20.0), \
        "the container's new file never appeared in the mount listing"
    assert (mnt.mount / name).read_bytes() == body
    assert any("inotifywait" in line and _ssh_to(line, m1)
               for line in remote.ssh_log_lines()[log_before:]), \
        "the mount's watcher must have run inotifywait over ssh to remote1"


@pytest.mark.parametrize("streaming", [False, True], ids=["download", "stream"])
@pytest.mark.parametrize("mode", [0o640, 0o444], ids=["writable", "read-only"])
def test_mounted_browse_keeps_member_attributes(remote, mounted_factory, streaming, mode):
    member = remote.members[0]
    payload = b"a file older than the cache"
    remote.write_remote(member, "browse.bin", payload)
    path = f"{REMOTE_ROOT}/browse.bin"
    remote.exec(member, f"chmod {mode:o} {path} && touch -d @1000000000 {path}")
    snapshot = f"stat -c '%i %s %Y %Z %a %u %g' {path}"
    before = remote.exec(member, snapshot).stdout
    mnt = mounted_factory(streaming_reads=streaming)
    assert "browse.bin" in os.listdir(mnt.mount)
    mounted = mnt.mount / "browse.bin"
    cold = mounted.stat()
    assert cold.st_mtime == 1000000000
    assert mounted.read_bytes() == payload
    cached = mnt.cache / "browse.bin"
    assert _wait_for(cached.is_file)
    assert mounted.read_bytes() == payload
    assert mnt.fs.sync_manager.wait_for_completion(timeout=5)
    assert remote.exec(member, snapshot).stdout == before
    assert remote.read_remote(member, "browse.bin") == payload
    warm = mounted.stat()
    assert warm.st_mtime_ns == cold.st_mtime_ns
    assert (warm.st_mode, warm.st_uid, warm.st_gid) == (cold.st_mode, cold.st_uid, cold.st_gid)
    backing = cached.stat()
    assert backing.st_mtime_ns == cold.st_mtime_ns
    assert (backing.st_uid, backing.st_gid) == (os.geteuid(), os.getegid())
    row = mnt.fs.state_manager.get_file_metadata("/browse.bin")
    assert row.sync_status == SyncStatus.CLEAN
    if mode == 0o444 and os.geteuid() != 0:
        with pytest.raises(PermissionError):
            mounted.open("r+b")
        with pytest.raises(PermissionError):
            os.truncate(mounted, 0)
        assert remote.exec(member, snapshot).stdout == before


def test_mounted_same_stat_refetch_reads_fresh_bytes(remote, mounted_factory):
    member = remote.members[0]
    name = "same-stat.bin"
    path = f"{REMOTE_ROOT}/{name}"
    before, after = b"a" * 16384, b"b" * 16384
    stamp = 1_000_000_000
    remote.write_remote(member, name, before)
    remote.exec(member, f"touch -d @{stamp} {path}")

    mnt = mounted_factory(streaming_reads=False)
    target = mnt.mount / name
    cached = mnt.cache / name
    backend = mnt.backends[member.name]
    with mock.patch.object(backend, "copy_to_local", wraps=backend.copy_to_local) as download:
        assert target.read_bytes() == before
        assert target.read_bytes() == before
        assert download.call_count == 1

        remote.write_remote(member, name, after)
        remote.exec(member, f"touch -d @{stamp} {path}")
        # Deliver a deterministic watcher change. It leaves the last good
        # inode while expiring permission evidence, so a new open checks
        # the authenticated member before returning the refreshed bytes.
        mnt.fs._on_remote_change("/" + name)
        assert cached.read_bytes() == before
        with target.open("rb") as reader:
            assert reader.read() == after
        assert cached.read_bytes() == after
        with target.open("rb") as reader:
            assert target.stat().st_mtime == stamp
            assert reader.read() == after
        assert target.read_bytes() == after
        assert download.call_count == 2


def test_mounted_read_only_conflict_close_keeps_newer_member_bytes(
        remote, mounted_factory, monkeypatch):
    left, right = remote.members
    remote.write_remote(left, "both", b"left")
    remote.write_remote(right, "both", b"right")
    mnt = mounted_factory(streaming_reads=True)
    view = f"both.{left.name}"
    assert view in os.listdir(mnt.mount)
    released = threading.Event()
    release = mnt.fs.release

    def observed_release(path, fh):
        result = release(path, fh)
        if path == "/" + view:
            released.set()
        return result

    monkeypatch.setattr(mnt.fs, "release", observed_release)
    with (mnt.mount / view).open("rb") as reader:
        assert reader.read() == b"left"
        remote.write_remote(left, "both", b"newer member edit")
    assert released.wait(10)
    assert remote.read_remote(left, "both") == b"newer member edit"
    assert remote.read_remote(right, "both") == b"right"


def test_mounted_write_to_member_conflict_view(remote, mounted_factory):
    left, right = remote.members
    remote.write_remote(left, "both", b"left")
    remote.write_remote(right, "both", b"right")
    mnt = mounted_factory(streaming_reads=True)
    view = f"both.{left.name}"
    assert view in os.listdir(mnt.mount)

    with (mnt.mount / view).open("r+b") as writer:
        assert writer.write(b"edit") == 4

    assert _wait_for(lambda: remote.read_remote(left, "both") == b"edit")
    assert remote.read_remote(right, "both") == b"right"


def _streaming_read_case(remote, mounted_factory, monkeypatch, streaming: bool):
    chunk = 64 * 1024
    member = remote.members[0]
    payload = secrets.token_bytes(3 * 1024 * 1024)
    remote.write_remote(member, "stream.bin", payload)

    mnt = mounted_factory(streaming_reads=streaming, streaming_chunk_size=chunk,
                          num_sync_workers=0, start_sync=False)
    ranges: List[tuple] = []
    backend = mnt.backends[member.name]
    original = backend.read_file

    def recording(virtual_path, offset, size):
        ranges.append((virtual_path, offset, size))
        return original(virtual_path, offset, size)

    monkeypatch.setattr(backend, "read_file", recording)
    downloads = _count_downloads(backend, monkeypatch)

    assert "stream.bin" in os.listdir(mnt.mount)
    assert (mnt.mount / "stream.bin").read_bytes() == payload
    return ranges, downloads, chunk


def test_mounted_streaming_range_reads_reach_ssh_member(remote, mounted_factory, monkeypatch):
    ranges, downloads, chunk = _streaming_read_case(remote, mounted_factory, monkeypatch,
                                                    streaming=True)
    assert downloads == [], "a streaming read must not download the whole file"
    assert len(ranges) > 1, f"expected several range reads, saw {ranges}"
    # Foreground reads are the kernel's request (up to its 128 KiB
    # readahead), read-ahead is chunk-sized: neither is the whole file.
    assert all(size <= max(chunk, 128 * 1024) for _p, _o, size in ranges), ranges
    assert len({offset for _p, offset, _s in ranges}) > 1


def test_mounted_nonstreaming_read_makes_no_range_reads(remote, mounted_factory, monkeypatch):
    """Twin: without streaming the whole file is downloaded, not ranged."""
    ranges, downloads, _chunk = _streaming_read_case(remote, mounted_factory, monkeypatch,
                                                     streaming=False)
    assert ranges == []
    assert downloads == ["/stream.bin"], "the whole file must be downloaded exactly once"


def test_whole_file_opens_preserve_real_sftp_access_denials(remote, mounted_factory):
    left, right = remote.members
    remote.write_remote(left, "locked/inside", b"inaccessible")
    remote.write_remote(left, "denied", b"unreadable")
    remote.write_remote(left, "both", b"left")
    remote.write_remote(right, "both", b"right")
    remote.exec(left, f"chmod 000 {REMOTE_ROOT}/locked {REMOTE_ROOT}/denied {REMOTE_ROOT}/both")
    try:
        mnt = mounted_factory(streaming_reads=False)
        # Exercise source selection directly as the kernel may reject
        # traversal through the locked directory before invoking open.
        with pytest.raises(OSError) as source:
            mnt.fs.open("/locked/inside", os.O_RDONLY)
        assert source.value.errno == errno.EACCES
        view = f"both.{left.name}"
        assert view in os.listdir(mnt.mount)
        for name in ("denied", view):
            with pytest.raises(OSError) as transfer:
                mnt.fs.open("/" + name, os.O_RDONLY)
            assert transfer.value.errno == errno.EACCES
            with pytest.raises(PermissionError) as opened:
                (mnt.mount / name).read_bytes()
            assert opened.value.errno == errno.EACCES
            assert not (mnt.cache / name).exists()
    finally:
        remote.exec(left, f"chmod u+rwx {REMOTE_ROOT}/locked {REMOTE_ROOT}/denied {REMOTE_ROOT}/both")


@pytest.mark.parametrize("transport", ["paramiko", "openssh"])
def test_mounted_only_holder_reads_while_peer_lists_and_retries_a_closed_channel(
    remote, mounted_factory, monkeypatch, transport,
):
    first, holder = remote.members
    name = "single-holder-retry.bin"
    contents = secrets.token_bytes(773)
    remote.write_remote(holder, name, contents)
    registry = SSHTransportRegistry()
    backends = {member.name: SSHBackend(**remote.backend_kwargs(member),
                                        transport_registry=registry, ssh_transport=transport)
                for member in remote.members}
    logins_before = _accepted_logins(remote, holder)
    mnt = mounted_factory(backends=backends, streaming_reads=True, progressive_listings=True,
                          num_sync_workers=0, start_sync=False)
    peer = mnt.backends[first.name]
    source = mnt.backends[holder.name]
    entered, complete = threading.Event(), threading.Event()
    slow_listing = peer.listdir_attrs
    source_stat = source.stat
    target = "/" + name
    wrong_probes, stat_calls, read_channels = [], [], []

    def hold_listing(virtual_path):
        if virtual_path == "/":
            entered.set()
            if not complete.wait(15):
                raise TimeoutError("synthetic peer listing did not resume")
        return slow_listing(virtual_path)

    def watch_peer_probe(actual):
        def probe(virtual_path):
            if virtual_path == target:
                wrong_probes.append(virtual_path)
                raise TimeoutError("unrelated member called during only-holder open")
            return actual(virtual_path)
        return probe

    def counted_stat(virtual_path):
        if virtual_path == target:
            stat_calls.append(virtual_path)
        return source_stat(virtual_path)

    sftp_open = paramiko.SFTPClient.open
    remote_name = str(source._resolve_path(target))

    def channel_failure_once(sftp, path, *args, **kwargs):
        if path == remote_name:
            channel = sftp.get_channel()
            read_channels.append(channel)
            if len(read_channels) == 1:
                channel.close()
                raise paramiko.SSHException("Server connection dropped: synthetic EOF")
        return sftp_open(sftp, path, *args, **kwargs)

    monkeypatch.setattr(peer, "listdir_attrs", hold_listing)
    monkeypatch.setattr(peer, "lstat", watch_peer_probe(peer.lstat))
    monkeypatch.setattr(peer, "stat", watch_peer_probe(peer.stat))
    monkeypatch.setattr(source, "stat", counted_stat)
    monkeypatch.setattr(paramiko.SFTPClient, "open", channel_failure_once)
    try:
        assert name in os.listdir(mnt.mount)
        assert entered.wait(5), "test did not establish the peer listing barrier"
        with open(mnt.mount / name, "rb", buffering=0) as handle:
            assert stat_calls == [target]
            assert handle.read() == contents
        assert not complete.is_set()
        assert wrong_probes == []
        assert len(read_channels) == 2
        assert read_channels[0] is not read_channels[1]
        assert _accepted_logins(remote, holder) - logins_before == 1
        assert mnt.fs._streaming_manager._streaming_stats_snapshot()["streaming_fallback_opens"] == 0
    finally:
        complete.set()


def test_mounted_direct_lookup_of_only_holder_can_retry_a_timeout(remote, mounted_factory, monkeypatch):
    first, holder = remote.members
    name = "single-holder-direct.bin"
    payload = b"direct lookup exact bytes"
    remote.write_remote(holder, name, payload)
    mnt = mounted_factory(streaming_reads=True, num_sync_workers=0, start_sync=False)
    peer = mnt.backends[first.name]
    source = mnt.backends[holder.name]
    original_lookup = source.lstat
    original_probe = source.stat
    original_peer_probe = peer.stat
    target = "/" + name
    lookups, probes, other_probes = [], [], []

    def lookup_once_fails(virtual_path):
        if virtual_path == target:
            lookups.append(virtual_path)
            if len(lookups) == 1:
                raise TimeoutError("synthetic timeout on the only holder")
        return original_lookup(virtual_path)

    def counted_probe(virtual_path):
        if virtual_path == target:
            probes.append(virtual_path)
        return original_probe(virtual_path)

    def peer_probe(virtual_path):
        if virtual_path == target:
            other_probes.append(virtual_path)
            raise TimeoutError("re-probed a non-holder after successful lookup")
        return original_peer_probe(virtual_path)

    monkeypatch.setattr(source, "lstat", lookup_once_fails)
    monkeypatch.setattr(source, "stat", counted_probe)
    monkeypatch.setattr(peer, "stat", peer_probe)
    with pytest.raises(OSError) as caught:
        os.stat(mnt.mount / name)
    assert caught.value.errno == errno.ETIMEDOUT
    with open(mnt.mount / name, "rb", buffering=0) as handle:
        assert probes == [target]
        assert handle.read() == payload
    assert lookups == [target] * 2
    assert other_probes == []


def test_mounted_slow_read_does_not_delay_another_listing(remote, mounted_factory, monkeypatch):
    """A member transfer held on one file must not hold up browsing another.

    With fuse_threads a listing of the mount and a stat of another file
    return while the transfer is held. With the single-threaded loop they
    wait for it (what fuse_threads removes), which shows this case tells
    the two loops apart. The transfer is held before it leases an SFTP
    channel, so this shows the loop overlapping, not the pool sharing its
    channels (ditz threading-cold-open-pool-share).
    """
    member = remote.members[0]
    remote.write_remote(member, "slow.bin", secrets.token_bytes(256 * 1024))
    remote.write_remote(member, "other.txt", b"other")
    mnt = mounted_factory(num_sync_workers=0, start_sync=False)
    backend = mnt.backends[member.name]
    original = backend.copy_to_local
    held, release = threading.Event(), threading.Event()

    def held_transfer(virtual_path, local_path):
        if virtual_path == "/slow.bin":
            held.set()
            release.wait(60.0)
        return original(virtual_path, local_path)

    monkeypatch.setattr(backend, "copy_to_local", held_transfer)
    read: List[bytes] = []
    reader = threading.Thread(target=lambda: read.append((mnt.mount / "slow.bin").read_bytes()),
                              daemon=True)
    browsed = threading.Event()
    seen: List[object] = []

    browsing = threading.Event()

    def browse():
        browsing.set()
        seen.append(set(os.listdir(mnt.mount)))
        seen.append(os.stat(mnt.mount / "other.txt").st_size)
        browsed.set()

    browser = threading.Thread(target=browse, daemon=True)
    reader.start()
    try:
        assert held.wait(20.0), "the read never reached the member transfer"
        browser.start()
        assert browsing.wait(10.0)
        if mnt.fuse_threads:
            assert browsed.wait(10.0), "browsing waited for another file's transfer"
            assert reader.is_alive(), "the held transfer finished early; the case proves nothing"
        else:
            assert not browsed.wait(2.0), "the single-threaded loop answered during the transfer"
    finally:
        release.set()
    reader.join(30.0)
    assert not reader.is_alive() and len(read) == 1 and len(read[0]) == 256 * 1024
    assert browsed.wait(10.0)
    assert {"slow.bin", "other.txt"} <= seen[0]
    assert seen[1] == len(b"other")


def _record_range_reads(mnt, monkeypatch) -> List[tuple]:
    """Log (offset, size, background) for every range read on any member."""
    reads: List[tuple] = []
    for backend in mnt.backends.values():
        original = backend.read_file

        def recording(virtual_path, offset, size, original=original):
            background = threading.current_thread().name.startswith("storage-prefetch-")
            reads.append((offset, size, background))
            return original(virtual_path, offset, size)

        monkeypatch.setattr(backend, "read_file", recording)
    return reads


def test_mounted_sniff_of_uncached_file_costs_what_it_reads(remote, mounted_factory,
                                                           monkeypatch):
    """A content-type sniff through the kernel, at the mount's default chunk.

    Open, read 4 KiB, close an uncached multi-MiB file: the member is asked
    for no more than the kernel requested (at most its readahead),
    nothing is prefetched, and nothing is kept.
    """
    from storage.mount_profiles import DEFAULT_STREAMING_CHUNK_SIZE, parse_size

    member = remote.members[0]
    payload = secrets.token_bytes(6 * 1024 * 1024)
    remote.write_remote(member, "sniff.bin", payload)
    mnt = mounted_factory(streaming_reads=True,
                          streaming_chunk_size=parse_size(DEFAULT_STREAMING_CHUNK_SIZE),
                          num_sync_workers=0, start_sync=False)
    reads = _record_range_reads(mnt, monkeypatch)

    with open(mnt.mount / "sniff.bin", "rb", buffering=0) as handle:
        assert handle.read(4096) == payload[:4096]
        with mnt.fs._prefetch_sessions_lock:
            session = mnt.fs._prefetch_sessions["/sniff.bin"]
    # The kernel sends the release after close() returns.
    assert _wait_for(lambda: session.detached, timeout=10.0), "the close never stopped the session"
    assert session.background_finished.wait(timeout=10.0)

    # The kernel's readahead for this mount (128 KiB unless the host raised
    # it), read from its backing device info.
    st_dev = os.stat(mnt.mount).st_dev
    bdi = Path(f"/sys/class/bdi/{os.major(st_dev)}:{os.minor(st_dev)}/read_ahead_kb")
    readahead = int(bdi.read_text()) * 1024 if bdi.exists() else 128 * 1024

    assert reads, "the read never reached the member"
    assert not any(background for _o, _s, background in reads), reads
    assert sum(size for _o, size, _b in reads) <= max(readahead, 4096), reads
    assert not (mnt.cache / "sniff.bin").exists()


def test_mounted_revalidate_sees_container_change_after_age(remote, mounted_factory):
    """With watchers off, a changed member copy is refetched once the check ages.

    Each fetch records the member's stat as a baseline, and a check compares
    the member against it: first a size change, then a same-size change
    (SFTP reports whole seconds, so the test steps past one).
    """
    m0 = remote.members[0]
    age = 2.0
    remote.write_remote(m0, "reval.txt", b"first version\n")
    mnt = mounted_factory(revalidate_after=age, readdir_ttl=0.5)
    assert not mnt.fs._watchers
    path = mnt.mount / "reval.txt"
    assert path.read_bytes() == b"first version\n"

    # Different size; inside the age the cached copy is still served.
    remote.write_remote(m0, "reval.txt", b"second, longer version\n")
    assert path.read_bytes() == b"first version\n"
    assert _wait_for(lambda: path.read_bytes() == b"second, longer version\n",
                     timeout=age * 5, interval=0.5), \
        "the container's change was never seen after the revalidation age"
    # The refetch recorded the member's stat as the baseline; the same-size
    # change below is found by comparing against it.

    # Same size, later mtime (SFTP reports whole seconds, so step past one).
    time.sleep(1.1)
    remote.write_remote(m0, "reval.txt", b"SECOND, LONGER VERSION\n")
    assert _wait_for(lambda: path.read_bytes() == b"SECOND, LONGER VERSION\n",
                     timeout=age * 5, interval=0.5), \
        "a same-size change was never seen after the revalidation age"


# --------------------------------------------------------------------------- #
# Connections: one SSH transport per member (ditz ssh-connection-per-thread)
# --------------------------------------------------------------------------- #

def _accepted_logins(remote, member) -> int:
    """Public-key logins the member's sshd has accepted, from its log (-e
    sends it to stderr): one per TCP connection that authenticated."""
    result = _docker("logs", member.container, check=False)
    return sum(1 for line in (result.stdout + result.stderr).splitlines()
               if "Accepted publickey" in line)


UPLOADS = 5


@pytest.mark.parametrize(
    "max_sessions,watchers", [(1, True), (2, True), (3, True), (10, True), (3, False)],
)
def test_mounted_openssh_member_traffic_shares_one_login(
        remote, mounted_factory, tmp_path, monkeypatch, max_sessions, watchers):
    if max_sessions == 10:
        member = remote.members[0]
    elif max_sessions == 3:
        member = remote.limited
    else:
        member = remote.low_session_members[max_sessions]

    alias = "storage-mixed-" + secrets.token_hex(5)
    ssh_config = remote.ssh_log.parent / "ssh_config"
    with ssh_config.open("a") as config:
        config.write(f"\nHost {alias}\n    HostName {member.host}\n    Port {member.port}\n")
    profile = tmp_path / "storage.toml"
    profile.write_text(
        '[mounts.mixed]\n'
        f'mountpoint = "{tmp_path / "mount"}"\n'
        f'cache = "{tmp_path / "cache"}"\n'
        'ssh_transport = "openssh"\n'
        f'key_file = "{remote.key_path}"\n'
        f'backends = ["ssh://{REMOTE_USER}@{alias}:{REMOTE_ROOT}/left", '
        f'"rsync://{REMOTE_USER}@{alias}:{REMOTE_ROOT}/right"]\n'
    )
    resolved = resolve_member_configuration("mixed", profile, (), None, None)
    backends = create_storage_members(resolved.member_specs, resolved.key_file,
                                      announce=False, ssh_transport=resolved.ssh_transport)
    upload_member = backends["remote1"]
    # Keep transfer duration observable without relying on machine load.
    monkeypatch.setattr(upload_member, "_compress", False)
    monkeypatch.setattr(upload_member, "_rsync_args", ("--bwlimit=128",))
    remote.write_remote(member, "left/foreground", b"foreground bytes")
    remote.exec(member, f"mkdir {REMOTE_ROOT}/right")

    before_probe = _accepted_logins(remote, member)
    assert shared_filesystems(backends) == [["remote0", "remote1"]]
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    logins_before = _accepted_logins(remote, member)
    assert logins_before - before_probe == 1
    mnt = mounted_factory(
        backends=backends,
        enable_watchers=watchers, start_sync=False, num_sync_workers=0,
        streaming_reads=True, revalidate_after=60,
    )
    assert "foreground" in os.listdir(mnt.mount)
    if watchers and max_sessions >= 3:
        _wait_for_remote_inotifywait(remote, member)

    if not watchers:
        running = threading.Barrier(2, timeout=5)
        original = upload_member._run_rsync_with_shell

        def require_two_bulk_slots(*args):
            running.wait()
            return original(*args)

        monkeypatch.setattr(upload_member, "_run_rsync_with_shell", require_two_bulk_slots)

    source = tmp_path / "upload"
    data = secrets.token_bytes(512 * 1024)
    source.write_bytes(data)
    with ThreadPoolExecutor() as executor:
        upload = executor.submit(upload_member.copy_from_local, source, "/from-rsync")
        second_upload = None
        if not watchers:
            second_upload = executor.submit(upload_member.copy_from_local, source, "/second-rsync")
        assert _wait_for(lambda: remote.exec(
            member, "pgrep -u storage -x rsync", check=False).returncode == 0, timeout=5)
        foreground = executor.submit((mnt.mount / "foreground").read_bytes)
        assert foreground.result(timeout=8) == b"foreground bytes"
        if max_sessions >= 2:
            assert not upload.done(), "foreground lookup waited for the rsync transfer"
        upload.result(timeout=15)
        if second_upload is not None:
            second_upload.result(timeout=15)
            assert remote.read_remote(member, "right/second-rsync") == data

    assert remote.read_remote(member, "right/from-rsync") == data
    if watchers and max_sessions >= 3:
        assert _wait_for(lambda: "from-rsync" in os.listdir(mnt.mount), timeout=3), (
            "the watcher did not invalidate a mount listing within its 60-second TTL")
        assert (mnt.mount / "from-rsync").read_bytes() == data
    else:
        assert not _remote_inotifywait_running(remote, member)
    assert _established_ssh_connections(remote, member) == 1
    assert _accepted_logins(remote, member) - logins_before == 1

    mnt.unmounted_by_test = True
    assert stop_fuse(mnt.mount, mnt.thread, fs=mnt.fs) == []
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    assert _wait_for(lambda: not _remote_inotifywait_running(remote, member))


def test_openssh_master_carries_sftp_watcher_and_rsync(remote, tmp_path):
    """Exercise one authenticated connection with three sshd session slots."""
    member = remote.limited
    master = OpenSSHMaster(REMOTE_USER, member.host, member.port, str(remote.key_path))
    target = f"{REMOTE_USER}@{member.host}"

    class AttachOnlySockets(ControlSockets):
        def options(self, *_identity):
            return master.generation().attach_options()

    sockets = AttachOnlySockets()

    changed = threading.Event()
    ready = threading.Event()
    watcher = RemoteWatcher(
        backend_name=member.name, ssh_host=member.host, ssh_port=member.port,
        remote_path=REMOTE_ROOT, username=REMOTE_USER,
        key_filename=str(remote.key_path), control_sockets=sockets,
        on_resync=ready.set,
        on_change=lambda path: changed.set() if path == "/right/upload.bin" else None,
    )
    backend = RsyncBackend(**remote.backend_kwargs(member), control_sockets=sockets)
    source = tmp_path / "upload.bin"
    source.write_bytes(b"one OpenSSH connection\n")
    remote.exec(member, f"mkdir {REMOTE_ROOT}/left {REMOTE_ROOT}/right")
    logins_before = _accepted_logins(remote, member)

    def run_command(generation, command):
        with open(os.devnull, "rb+") as devnull:
            fd = devnull.fileno()
            with generation.open_command(command, fd, fd, fd, 10) as session:
                return session.wait(10)

    try:
        generation = master.generation()
        attach = ["ssh", "-T", "-p", str(member.port), *generation.attach_options()]
        watcher.start()
        assert ready.wait(10), "the watcher did not open its session"
        with generation.open_sftp(10) as bulk, generation.open_sftp(10) as interactive:
            assert bulk.listdir(f"{REMOTE_ROOT}/left") == []
            assert interactive.listdir(f"{REMOTE_ROOT}/right") == []
            with pytest.raises(SessionRefused):
                run_command(generation, "true")
            fourth = subprocess.run([*attach, target, "true"], capture_output=True, timeout=10)
            assert fourth.returncode == 255, fourth
            assert b"Session open refused" in fourth.stderr, fourth.stderr

        with generation.open_sftp(10) as interactive:
            # The watcher and the existing SFTP channel leave one slot for
            # the rsync command. The directories were prepared separately.
            backend._run_rsync(str(source), backend._remote_spec("/right/upload.bin"))
            assert changed.wait(10), "the watcher missed the rsync upload"
            with interactive.open(f"{REMOTE_ROOT}/right/upload.bin", "rb") as uploaded:
                assert uploaded.read() == source.read_bytes()
            assert run_command(generation, "exit 42") == 42
            assert _established_ssh_connections(remote, member) == 1
            assert _accepted_logins(remote, member) - logins_before == 1
    finally:
        watcher.stop()
        backend.close()
        sockets.close()
        master.close()

    with pytest.raises(MasterLost):
        generation.open_sftp(10)
    disconnected = subprocess.run([*attach, target, "true"], capture_output=True, timeout=10)
    assert disconnected.returncode == 255, disconnected
    assert _accepted_logins(remote, member) - logins_before == 1
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)


def test_openssh_master_replaces_only_the_current_generation(remote):
    member = remote.limited
    master = OpenSSHMaster(REMOTE_USER, member.host, member.port, str(remote.key_path))
    logins_before = _accepted_logins(remote, member)
    try:
        original = master.generation()
        read_end, write_end = socket.socketpair()
        with read_end, write_end, open(os.devnull, "rb+") as devnull:
            fd = devnull.fileno()
            with original.open_command("read line", read_end.fileno(), fd, fd, 5) as session:
                assert session.poll() is None
                with pytest.raises(TimeoutError):
                    session.wait(0.02)
                remote.exec(member, "pkill -u storage -x sshd")
                with pytest.raises((MasterLost, SessionClosed)):
                    session.wait(5)
        assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
        assert _wait_for(lambda: not original.is_active())

        replacement = master.generation()
        assert original is not replacement
        assert original.attach_options() != replacement.attach_options()
        master.reset(original)
        assert master.generation() is replacement
        with replacement.open_sftp(5) as sftp:
            assert sftp.listdir(REMOTE_ROOT) == []
        assert _established_ssh_connections(remote, member) == 1
        assert _accepted_logins(remote, member) - logins_before == 2
    finally:
        master.close()
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    with pytest.raises(MasterLost):
        master.generation()


@pytest.mark.parametrize("changed", [True, False], ids=["changed", "unknown"])
def test_openssh_master_requires_a_trusted_host_key(remote, tmp_path, monkeypatch, changed):
    member, wrong_key_member = remote.members
    known_hosts = tmp_path / "wrong_known_hosts"
    host_field = member.host if member.port == 22 else f"[{member.host}]:{member.port}"
    known_hosts.write_text(f"{host_field} {wrong_key_member.host_pubkey}\n" if changed else "")
    ssh = shutil.which("ssh")
    shim = tmp_path / "ssh"
    option = shlex.quote(f"UserKnownHostsFile={known_hosts}")
    shim.write_text(f'#!/bin/sh\nexec {shlex.quote(ssh)} -o {option} "$@"\n')
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    master = OpenSSHMaster(REMOTE_USER, member.host, member.port, str(remote.key_path))
    logins_before = _accepted_logins(remote, member)
    try:
        with pytest.raises(MasterStartError):
            master.generation()
        assert _accepted_logins(remote, member) == logins_before
        assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    finally:
        master.close()


@pytest.mark.parametrize("kill_supervisor", [False, True], ids=["close", "supervisor-loss"])
def test_openssh_master_honors_a_proxy_route(remote, tmp_path, monkeypatch, kill_supervisor):
    member, jump = remote.members
    alias = "storage-fixture-routed.invalid"
    known_hosts = tmp_path / "route_known_hosts"
    known_hosts.write_text(f"{alias} {member.host_pubkey}\n")
    ssh = shutil.which("ssh")
    proxy = shlex.join([
        ssh, "-p", str(jump.port), "-i", str(remote.key_path),
        "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
        "-W", f"{member.ip}:22", f"{REMOTE_USER}@{jump.host}",
    ])
    shim = tmp_path / "ssh"
    route_args = shlex.join([ssh, "-o", f"ProxyCommand={proxy}",
                             "-o", f"UserKnownHostsFile={known_hosts}"])
    shim.write_text(f'#!/bin/sh\nexec {route_args} "$@"\n')
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    master = OpenSSHMaster(REMOTE_USER, alias, 22, str(remote.key_path))
    member_before = _accepted_logins(remote, member)
    jump_before = _accepted_logins(remote, jump)
    try:
        original = master.generation()
        with original.open_sftp(5) as sftp:
            assert sftp.listdir(REMOTE_ROOT) == []
        assert _accepted_logins(remote, member) - member_before == 1
        assert _accepted_logins(remote, jump) - jump_before == 1
        if kill_supervisor:
            # Kill only the supervisor. The authenticated child and proxy
            # initially retain their own identities and descriptors.
            original._process.kill()
            original._process.wait(timeout=5)
            replacement = master.generation()
            assert replacement is not original
            with replacement.open_sftp(5) as sftp:
                assert sftp.listdir(REMOTE_ROOT) == []
            assert _established_ssh_connections(remote, member) == 1
            assert _established_ssh_connections(remote, jump) == 1
            assert _accepted_logins(remote, member) - member_before == 2
            assert _accepted_logins(remote, jump) - jump_before == 2
    finally:
        master.close()
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    assert _wait_for(lambda: _established_ssh_connections(remote, jump) == 0)


def test_openssh_master_exits_when_mount_process_is_killed(remote):
    member = remote.limited
    owner_script = """
import sys
from storage.backends.openssh import OpenSSHMaster

owner = OpenSSHMaster(sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4])
generation = owner.generation()
with generation.open_sftp(5):
    print(*(option.split('=', 1)[1] for option in generation.attach_options()
            if option.startswith('ControlPath=')), flush=True)
    sys.stdin.read()
"""
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    with subprocess.Popen(
        [sys.executable, "-c", owner_script, REMOTE_USER, member.host,
         str(member.port), str(remote.key_path)], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, env=env, text=True,
    ) as owner:
        try:
            poller = select.poll()
            poller.register(owner.stdout, select.POLLIN)
            assert poller.poll(15_000), "the mount fixture never started its master"
            control_path = owner.stdout.readline().strip()
            assert control_path and Path(control_path).is_socket()
            assert _established_ssh_connections(remote, member) == 1
        finally:
            owner.kill()
            owner.wait(timeout=5)
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    assert _wait_for(lambda: not Path(control_path).parent.exists())


@pytest.mark.parametrize("shared", [True, False], ids=["shared", "own-connections"])
def test_rsync_uploads_and_the_watcher_share_one_ssh_connection(remote, tmp_path, shared):
    """ditz ssh-system-ssh-controlmaster: with sharing, five uploads and a
    watcher add one connection (the master) to the transport's; without it,
    each upload and the watcher handshake for themselves."""
    member = remote.members[1]
    sockets = ControlSockets() if shared else None
    backend = RsyncBackend(**remote.backend_kwargs(member), control_sockets=sockets)
    events: List[str] = []
    watcher = RemoteWatcher(
        backend_name=member.name, ssh_host=member.host, ssh_port=member.port,
        remote_path=REMOTE_ROOT, on_change=events.append, username=REMOTE_USER,
        key_filename=str(remote.key_path), control_sockets=sockets)
    logins_before = _accepted_logins(remote, member)
    payloads = {}

    def upload(index):
        payloads[index] = secrets.token_bytes(50_000)
        source = tmp_path / f"mux-{index}.bin"
        source.write_bytes(payloads[index])
        backend.copy_from_local(source, f"/mux/{index}.bin")

    try:
        # The first upload starts the master. One that kept this rsync's
        # pipes open would hold it until ControlPersist ended the master.
        started = time.monotonic()
        upload(0)
        assert time.monotonic() - started < 30
        watcher.start()
        _wait_for_watch(remote, member, "", events)
        started = time.monotonic()
        for index in range(1, UPLOADS):
            upload(index)
        assert time.monotonic() - started < 30
        for index, payload in payloads.items():
            assert remote.read_remote(member, f"mux/{index}.bin") == payload
        logins = _accepted_logins(remote, member) - logins_before
    finally:
        watcher.stop()
        backend.close()
        if sockets is not None:
            socket_dir = next(iter(sockets._keys), None)
            socket_dir = socket_dir.parent if socket_dir else None
            sockets.close()
    # paramiko's transport and the watcher are one connection each; every
    # upload is one more unless they share.
    if shared:
        assert logins == 2, logins  # the transport, and the shared master
        assert socket_dir is not None and not socket_dir.exists()
        assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0,
                         timeout=10.0), "a master outlived close()"
    else:
        assert logins == 2 + UPLOADS, logins


def test_a_killed_ssh_master_does_not_wedge_the_next_upload(remote, tmp_path):
    member = remote.members[1]
    sockets = ControlSockets()
    backend = RsyncBackend(**remote.backend_kwargs(member), control_sockets=sockets)
    try:
        first = tmp_path / "first.bin"
        first.write_bytes(secrets.token_bytes(10_000))
        started = time.monotonic()
        backend.copy_from_local(first, "/stale/first.bin")
        assert time.monotonic() - started < 30  # not held by the master's pipes
        control_path = next(iter(sockets._keys))
        check = subprocess.run(
            ["ssh", "-o", f"ControlPath={control_path}", "-O", "check",
             "-p", str(member.port), f"{REMOTE_USER}@{member.host}"],
            capture_output=True, text=True, timeout=20)
        found = re.search(r"pid=(\d+)", check.stderr + check.stdout)
        assert found, f"no master to kill: {check.stderr!r}"
        master_pid = int(found.group(1))
        os.kill(master_pid, signal.SIGKILL)
        assert _wait_for(lambda: not Path(f"/proc/{master_pid}").exists(), timeout=10.0)
        assert control_path.exists(), "a killed master leaves its socket behind"

        second_payload = secrets.token_bytes(10_000)
        second = tmp_path / "second.bin"
        second.write_bytes(second_payload)
        started = time.monotonic()
        backend.copy_from_local(second, "/stale/second.bin")

        assert time.monotonic() - started < 30
        assert remote.read_remote(member, "stale/second.bin") == second_payload
    finally:
        backend.close()
        sockets.close()


def _established_ssh_connections(remote, member) -> int:
    """Established TCP connections to the container's sshd, from its /proc.

    The image has no ss; /proc/net/tcp{,6} lists every socket in the
    container's network namespace, local port 22 is 0016, and state 01 is
    ESTABLISHED.
    """
    out = remote.exec(member, "cat /proc/net/tcp /proc/net/tcp6", user="root").stdout
    count = 0
    for line in out.splitlines():
        fields = line.split()
        if len(fields) > 3 and fields[1].endswith(":0016") and fields[3] == "01":
            count += 1
    return count


@pytest.mark.parametrize("watchers", [False, True], ids=["pull", "push"])
def test_mount_shares_one_paramiko_transport_across_roots(remote, mounted_factory, watchers):
    member = remote.members[0]
    labels = ("remote0", "remote1", "remote2")
    payloads = [secrets.token_bytes(16_384 * (index + 1)) for index in range(len(labels))]
    for name, data in zip(labels, payloads):
        remote.write_remote(member, f"{name}/sentinel.bin", data)

    if member.port == 22:
        specs = tuple(f"ssh://{REMOTE_USER}@{member.host}:{REMOTE_ROOT}/{name}" for name in labels)
        backends = create_storage_members(specs, str(remote.key_path), announce=False)
    else:
        # Mount specs use port 22. The remote fixture's published-port
        # fallback still exercises the same registry and mount lifetime.
        registry = SSHTransportRegistry()
        backends = {
            name: SSHBackend(**{**remote.backend_kwargs(member), "name": name,
                               "remote_path": f"{REMOTE_ROOT}/{name}",
                               "transport_registry": registry})
            for name in labels
        }
    before = _accepted_logins(remote, member)
    assert shared_filesystems(backends) == [list(labels)]
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
    assert _accepted_logins(remote, member) - before == 1

    mnt = mounted_factory(backends=backends, enable_watchers=watchers)
    assert _mount_table_type(mnt.mount) == "fuse.sshfs"
    if watchers:
        _wait_for_remote_inotifywait(remote, member)
    assert set(os.listdir(mnt.mount)) >= {f"sentinel.bin.{name}" for name in labels}
    with ThreadPoolExecutor(max_workers=3) as executor:
        views = [mnt.mount / f"sentinel.bin.{name}" for name in labels]
        assert list(executor.map(Path.read_bytes, views)) == payloads
    assert mnt.fs.sync_manager.wait_for_completion(timeout=10)
    # One pre-fork login, one lazy serving login, plus the optional
    # OpenSSH watcher. Both active TCP and cumulative auth counts matter.
    assert _established_ssh_connections(remote, member) == 1 + watchers
    assert _accepted_logins(remote, member) - before == 2 + watchers

    assert unmount_fuse(mnt.mount) == []
    mnt.unmounted_by_test = True
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)


@pytest.mark.parametrize("transport", ["paramiko", "openssh"])
def test_shared_transport_spare_channel_preserves_cross_tab_progress(
        remote, mounted_factory, monkeypatch, transport):
    host, peer = remote.members
    if transport == "openssh":
        # The owned host advertises three slots. Hold two roots while the
        # remaining session serves the other directory and its sole holder.
        host = remote.limited
        names = ("left", "right")
    else:
        names = ("left", "center", "right")
    registry = SSHTransportRegistry()
    for name in names:
        remote.exec(host, f"mkdir -p {REMOTE_ROOT}/{name}/busy {REMOTE_ROOT}/{name}/quick")
    remote.write_remote(host, "left/quick/only", b"read from the second tab")
    remote.write_remote(peer, "busy/first", b"the first tab can return a partial listing")

    backends = {
        name: SSHBackend(**{**remote.backend_kwargs(host), "name": name,
                           "remote_path": f"{REMOTE_ROOT}/{name}",
                           "transport_registry": registry, "ssh_transport": transport})
        for name in names
    }
    backends[peer.name] = SSHBackend(**remote.backend_kwargs(peer), transport_registry=registry,
                                    ssh_transport=transport)
    mnt = mounted_factory(backends=backends, progressive_listings=True, start_sync=False)
    entered = [threading.Event() for _ in names]
    release = threading.Event()

    def held_listing(backend, entered):
        actual = backend.listdir_attrs

        def listdir(path):
            if path != "/busy":
                return actual(path)

            def hold(sftp):
                entered.set()
                assert release.wait(15)
                return actual(path)

            return backend._with_sftp("held listing", path, hold)

        return listdir

    for name, event in zip(names, entered):
        backend = backends[name]
        monkeypatch.setattr(backend, "listdir_attrs", held_listing(backend, event))
    try:
        assert "first" in os.listdir(mnt.mount / "busy")
        assert all(event.wait(5) for event in entered)
        assert _wait_for(lambda: "only" in os.listdir(mnt.mount / "quick"), timeout=5)
        assert (mnt.mount / "quick" / "only").read_bytes() == b"read from the second tab"
    finally:
        release.set()


def test_shared_transport_reserves_capacity_and_isolates_root_failure(remote):
    member = remote.members[0]
    registry = SSHTransportRegistry()
    backends = {
        name: SSHBackend(**{**remote.backend_kwargs(member), "name": name,
                           "remote_path": f"{REMOTE_ROOT}/{name}",
                           "transport_registry": registry})
        for name in ("left", "right", "missing")
    }
    left, right, missing = backends.values()
    remote.write_remote(member, "left/item", b"one")
    remote.write_remote(member, "right/item", b"two")
    before = _accepted_logins(remote, member)
    release = threading.Event()
    bulk_ready = threading.Barrier(4)

    def hold(backend):
        def hold_after_acquire(sftp):
            bulk_ready.wait(timeout=10)
            assert release.wait(10)
            return sftp.stat(f"{backend.remote_path}/item").st_size

        return backend._with_sftp("hold", "/item", hold_after_acquire)

    try:
        with ThreadPoolExecutor(max_workers=3) as executor:
            holders = [executor.submit(hold, backend) for backend in (left, right, right)]
            try:
                bulk_ready.wait(timeout=10)
                # The pool has three shared bulk leases. The other root
                # can still make a real interactive request while they hold.
                assert left._pool.snapshot()["bulk_leased"] == 3
                with interactive_request():
                    with pytest.raises(FileNotFoundError):
                        missing.stat("/")
                    assert left.read_file("/item", 0, 3) == b"one"
                missing.close()
                assert not missing.is_available()
                with pytest.raises(ConnectionError):
                    missing.stat("/")
                assert _established_ssh_connections(remote, member) == 1
                assert _accepted_logins(remote, member) - before == 1
            finally:
                release.set()
            assert [future.result(timeout=10) for future in holders] == [3, 3, 3]

        remote.exec(member, "pkill -u storage -x sshd")
        assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)
        with ThreadPoolExecutor(max_workers=2) as executor:
            reads = [executor.submit(backend.read_file, "/item", 0, 3)
                     for backend in (left, right)]
            assert [future.result(timeout=10) for future in reads] == [b"one", b"two"]
        assert _accepted_logins(remote, member) - before == 2
        left.close()
        assert right.read_file("/item", 0, 3) == b"two"
        assert _established_ssh_connections(remote, member) == 1
    finally:
        for backend in backends.values():
            backend.close()
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)


@pytest.mark.parametrize("shared", [False, True], ids=["standalone", "shared"])
def test_interactive_operations_during_active_bulk_transfer(remote, capsys, shared):
    member = remote.members[0]
    samples = 30
    chunk_size = 128 * 1024
    interval = 0.075
    expected_bytes = samples * chunk_size
    remote.write_remote(member, "bulk/payload.bin", secrets.token_bytes(expected_bytes))
    remote.write_remote(member, "interactive/item", b"foreground")
    registry = SSHTransportRegistry() if shared else None

    def backend(name):
        return SSHBackend(**{**remote.backend_kwargs(member), "name": name,
                             "remote_path": f"{REMOTE_ROOT}/{name}",
                             "transport_registry": registry})

    bulk, foreground = backend("bulk"), backend("interactive")
    barrier = threading.Barrier(2)
    started = [threading.Event() for _ in range(samples)]
    begin_at, finish_at = [0.0] * samples, [0.0] * samples

    def transfer():
        def read_fixed_chunks(sftp):
            with sftp.open(str(bulk.remote_path / "payload.bin"), "rb") as source:
                for index in range(samples):
                    barrier.wait(10)
                    begin_at[index] = time.perf_counter()
                    started[index].set()
                    assert len(source.read(chunk_size)) == chunk_size
                    finish_at[index] = time.perf_counter()
                    barrier.wait(10)

        bulk._with_sftp("bulk sample", "/payload.bin", read_fixed_chunks)

    read_ms, list_ms, read_started_at = [], [], []
    try:
        assert bulk.stat("/payload.bin").st_size == expected_bytes
        assert foreground.stat("/item").st_size == 10
        socks = {backend._pool._transport.sock for backend in (bulk, foreground)}
        nodelay = {sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) for sock in socks}
        if shared:
            assert nodelay == {1}
        assert _established_ssh_connections(remote, member) == (1 if shared else 2)

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(transfer)
            try:
                started_at = time.perf_counter()
                with interactive_request():
                    for index in range(samples):
                        time.sleep(max(0.0, started_at + index * interval - time.perf_counter()))
                        barrier.wait(10)
                        assert started[index].wait(5)
                        begin = time.perf_counter()
                        read_started_at.append(begin)
                        assert foreground.read_file("/item", 0, 10) == b"foreground"
                        read_ms.append((time.perf_counter() - begin) * 1000)
                        begin = time.perf_counter()
                        assert foreground.listdir("/") == ["item"]
                        list_ms.append((time.perf_counter() - begin) * 1000)
                        barrier.wait(10)
                future.result(timeout=10)
            finally:
                barrier.abort()
        elapsed_ms = (time.perf_counter() - started_at) * 1000
    finally:
        bulk.close()
        foreground.close()
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)

    # Report matched loopback observations without imposing latency cutoffs.
    overlap = sum(begin <= read_start <= end for begin, end, read_start in
                  zip(begin_at, finish_at, read_started_at))
    assert overlap > 0

    def distribution(values):
        return f"{statistics.median(values):.2f}/{statistics.quantiles(values, n=20)[18]:.2f}"

    with capsys.disabled():
        print(f"active-bulk shared={shared} sockets={len(socks)} nodelay={nodelay} "
              f"bytes={expected_bytes} n={samples} active_overlap={overlap} elapsed_ms={elapsed_ms:.0f} "
              f"read_ms_median/p95={distribution(read_ms)} list_ms_median/p95={distribution(list_ms)}")


def test_shared_transport_separates_distinct_credentials_on_same_server(remote, tmp_path):
    member = remote.members[0]
    second_key = tmp_path / "other_ed25519"
    _ssh_keygen(second_key, "synthetic-second-identity")
    second_pub = second_key.with_suffix(".pub").read_text()
    remote.exec(member, "cat >> /home/storage/.ssh/authorized_keys", input=second_pub)
    registry = SSHTransportRegistry()
    first = SSHBackend(**remote.backend_kwargs(member), transport_registry=registry)
    second = SSHBackend(**{**remote.backend_kwargs(member), "name": "second",
                          "key_filename": str(second_key)}, transport_registry=registry)
    try:
        before = _accepted_logins(remote, member)
        assert first.listdir("/") == second.listdir("/") == []
        assert _accepted_logins(remote, member) - before == 2
        assert _established_ssh_connections(remote, member) == 2
    finally:
        first.close()
        second.close()
        remote.exec(member, "cat /keys/authorized_keys > /home/storage/.ssh/authorized_keys",
                    user="root")
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0)


def test_maxsessions_3_refusals_shrink_the_pool_without_errors(remote, tmp_path):
    member = remote.limited
    backend = SSHBackend(**remote.backend_kwargs(member))
    try:
        backend.mkdir("/dir")
        payload = secrets.token_bytes(200_000)
        remote.write_remote(member, "dir/file.bin", payload)
        errors: List[BaseException] = []
        unavailable = []

        def work(index):
            try:
                for _ in range(10):
                    assert backend.stat("/dir/file.bin").st_size == len(payload)
                    assert backend.read_file("/dir/file.bin", 1000, 64) == payload[1000:1064]
                    assert "file.bin" in backend.listdir("/dir")
                    backend.write_file(f"/dir/out-{index}.bin", b"x" * 100, 0)
                    assert backend.get_fast_checksum("/dir/file.bin") == \
                        fast_checksum_bytes(payload)
                    if not backend.is_available():
                        unavailable.append(index)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=180)
        assert not any(thread.is_alive() for thread in threads), "a worker never finished"
        assert errors == []
        assert unavailable == []
        snapshot = backend._pool.snapshot()
        assert snapshot["connects"] == 1, snapshot
        assert snapshot["sftp_cap"] + snapshot["exec_cap"] <= 3, snapshot
        assert _established_ssh_connections(remote, member) == 1
    finally:
        backend.close()


def test_killed_ssh_session_reconnects_within_the_retry_interval(remote, ssh_backend):
    member = remote.members[0]
    remote.write_remote(member, "file.bin", b"hello")
    assert ssh_backend.read_file("/file.bin", 0, 5) == b"hello"
    assert ssh_backend._pool.connects == 1

    # The per-connection sshd runs as the storage user; killing it drops the
    # connection (the watcher is not running in this test).
    remote.exec(member, "pkill -u storage -x sshd")
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0, timeout=10.0)

    started = time.monotonic()
    assert ssh_backend.read_file("/file.bin", 0, 5) == b"hello"
    elapsed = time.monotonic() - started
    assert ssh_backend._pool.connects == 2
    assert ssh_backend.is_available()
    assert elapsed < ssh_backend._reconnect_probe_interval, elapsed


def test_session_killed_mid_transfer_is_retried_on_a_new_connection(remote, ssh_backend, tmp_path,
                                                                   monkeypatch):
    """The connection dies under a running download: paramiko reports it as
    an SSHException, the probe finds the transport gone, and the download is
    retried once on a new connection."""
    member = remote.members[0]
    payload = secrets.token_bytes(64 * 1024 * 1024)
    remote.write_remote(member, "big.bin", payload)
    ssh_backend.stat("/big.bin")
    assert ssh_backend._pool.connects == 1
    target = tmp_path / "big.bin"
    outcome = {}
    started, killed = threading.Event(), threading.Event()
    real_get = paramiko.SFTPClient.get

    def paused_get(self, remotepath, localpath, callback=None, **kwargs):
        # The first download stops after its first chunk until sshd is
        # killed, so the kill always lands mid-transfer.
        def progress(done, total):
            if not started.is_set():
                started.set()
                killed.wait(timeout=60)
            if callback is not None:
                callback(done, total)
        return real_get(self, remotepath, localpath, callback=progress, **kwargs)

    monkeypatch.setattr(paramiko.SFTPClient, "get", paused_get)

    def download():
        try:
            ssh_backend.copy_to_local("/big.bin", target)
        except BaseException as exc:
            outcome["error"] = exc

    worker = threading.Thread(target=download, daemon=True)
    worker.start()
    assert started.wait(timeout=30.0)
    remote.exec(member, "pkill -u storage -x sshd")
    assert _wait_for(lambda: _established_ssh_connections(remote, member) == 0, timeout=10.0)
    killed.set()
    worker.join(timeout=120)
    assert not worker.is_alive()
    assert "error" not in outcome, outcome
    assert target.read_bytes() == payload
    assert ssh_backend._pool.connects == 2
    assert ssh_backend.is_available()


_MEMBER_IO = ("exists", "read_file", "get_size", "listdir", "listdir_attrs", "isdir",
              "copy_to_local", "stat", "lstat", "readlink", "get_fast_checksum", "get_xattr")


def _count_member_requests(backends):
    """Record (member, method, path) for every member request from now on."""
    calls: List[tuple] = []
    lock = threading.Lock()
    for name, backend in backends.items():
        for method in _MEMBER_IO:
            real = getattr(backend, method)

            def counted(path, *args, _real=real, _name=name, _method=method, **kwargs):
                with lock:
                    calls.append((_name, _method, path))
                return _real(path, *args, **kwargs)

            setattr(backend, method, counted)
    return calls


def test_mounted_browse_request_budget(remote, mounted_factory):
    """A browse costs one listing per member per fresh window, nothing per entry.

    docs/browsing_latency_plan.md section 2: list a directory, stat every
    entry, list it again inside the window, probe a missing name, then list
    and stat again after the window, and stat every entry after the next
    window without listing. Prints the counts per step (run with
    --test_arg=-s to see them).
    """
    m0, m1 = remote.members
    names = {m0.name: [f"a{i:02d}.bin" for i in range(10)],
             m1.name: [f"b{i:02d}.bin" for i in range(10)]}
    for member in (m0, m1):
        writes = " && ".join(f"printf x > {REMOTE_ROOT}/browse/{n}" for n in names[member.name])
        remote.exec(member, f"mkdir -p {REMOTE_ROOT}/browse && {writes}")
    window = 6.0
    mnt = mounted_factory(revalidate_after=window, start_sync=False)
    browse = mnt.mount / "browse"
    os.listdir(mnt.mount)
    os.stat(browse)
    calls = _count_member_requests(mnt.backends)
    steps = {}

    def step(label, action):
        start = len(calls)
        action()
        steps[label] = list(calls[start:])

    every = sorted(names[m0.name] + names[m1.name])
    step("list", lambda: os.listdir(browse))
    step("stat every entry", lambda: [os.stat(browse / n) for n in every])
    step("list inside window", lambda: os.listdir(browse))
    step("missing name", lambda: os.path.exists(browse / "missing.bin"))
    time.sleep(2.0)  # still inside the window, past libfuse's 1 s and the old 1 s listing TTL

    def list_and_stat():
        os.listdir(browse)
        for n in every:
            os.stat(browse / n)
    step("list and stat 2 s later", list_and_stat)
    time.sleep(window - 1.5)

    def list_after_window():
        os.listdir(browse)
        assert _wait_for(lambda: not mnt.fs.namespace._background_refreshes, timeout=10.0)
    step("list after window", list_after_window)
    step("stat after window", lambda: [os.stat(browse / n) for n in every])
    time.sleep(window + 0.5)

    def stat_without_listing():
        for n in every:
            os.stat(browse / n)
        assert _wait_for(lambda: not mnt.fs.namespace._background_refreshes, timeout=10.0)
    step("stat every entry after the next window, no list", stat_without_listing)

    def summary(recorded):
        out: dict = {}
        for _, method, path in recorded:
            shown = "/browse/*" if path.startswith("/browse/") else path
            key = f"{method}({shown})"
            out[key] = out.get(key, 0) + 1
        return out

    report = {label: summary(recorded) for label, recorded in steps.items()}
    print("\nbrowse request budget (2 members, 20 entries):")
    for label, counts in report.items():
        print(f"  {label}: {sum(counts.values())} {counts}")

    on_browse = {label: [c for c in recorded if c[2].startswith("/browse")]
                 for label, recorded in steps.items()}
    assert sorted(m for _, m, _ in on_browse["list"]) == ["listdir_attrs"] * 2, report
    assert on_browse["stat every entry"] == [], report
    assert on_browse["list inside window"] == [], report
    assert on_browse["missing name"] == [], report
    assert on_browse["list and stat 2 s later"] == [], report
    assert sorted(m for _, m, _ in on_browse["list after window"]) == ["listdir_attrs"] * 2, report
    assert on_browse["stat after window"] == [], report
    # Served from the stale listing; its refresh is the only request.
    assert sorted(m for _, m, _ in on_browse["stat every entry after the next window, no list"]) \
        == ["listdir_attrs"] * 2, report
    # Requests outside /browse: at most the root's own background refresh.
    for label, recorded in steps.items():
        others = [c for c in recorded if not c[2].startswith("/browse")]
        assert all(m == "listdir_attrs" and p == "/" for _, m, p in others), report


def test_mounted_directory_reached_by_path_costs_one_stat_per_window(remote, mounted_factory):
    """A directory whose parent was never listed (a cd to a deep path).

    docs/browsing_latency_plan.md section 6: visiting it again inside the
    fresh window used to cost a member stat each time (attr_timeout is 0).
    Now the first stat is remembered for the window; listing it and
    stat-ing its entries stays at one listing per member.
    """
    m0, m1 = remote.members
    for member in (m0, m1):
        remote.exec(member, f"mkdir -p {REMOTE_ROOT}/deep/er && printf x > {REMOTE_ROOT}/deep/er/{member.name}.bin")
    window = 30.0
    mnt = mounted_factory(revalidate_after=window, start_sync=False)
    os.listdir(mnt.mount)
    calls = _count_member_requests(mnt.backends)
    target = mnt.mount / "deep" / "er"

    def under_deep():
        return [c for c in calls if c[2].startswith("/deep")]

    os.stat(target)
    first = list(under_deep())
    assert first and all(m == "lstat" for _, m, _ in first), first
    for _ in range(5):
        os.stat(target)
    assert under_deep() == first, f"a revisit inside the window asked a member: {under_deep()[len(first):]}"

    before = len(under_deep())
    entries = os.listdir(target)
    for n in entries:
        os.stat(target / n)
    after = under_deep()[before:]
    assert sorted(m for _, m, _ in after) == ["listdir_attrs"] * 2, after


def test_mounted_conflict_view_hash_budget(remote, mounted_factory):
    """What listing a directory of duplicates costs the members.

    docs/browsing_latency_plan.md D4: copies of different sizes split from
    the listing without a hash; copies of the same size are hashed once per
    member, one at a time, in the background, never by downloading. Counts
    the member exec calls (xxh128sum), the bytes they hash and any download,
    and prints them (run with --test_arg=-s to see them).
    """
    m0, m1 = remote.members
    size = 256 * 1024
    same, same_diverged, different = 4, 2, 4
    for i in range(same):
        # The last same_diverged hold different bytes of the same size.
        remote.write_remote(m0, f"dups/same{i}.bin", b"a" * size)
        remote.write_remote(m1, f"dups/same{i}.bin",
                            (b"b" if i >= same - same_diverged else b"a") * size)
    for i in range(different):
        remote.write_remote(m0, f"dups/diff{i}.bin", b"a" * size)
        remote.write_remote(m1, f"dups/diff{i}.bin", b"a" * (size + 1 + i))
    mnt = mounted_factory(start_sync=False)
    os.listdir(mnt.mount)

    lock = threading.Lock()
    commands: List[tuple] = []
    downloads: List[tuple] = []
    running = {name: 0 for name in mnt.backends}
    peak = {name: 0 for name in mnt.backends}
    for name, backend in mnt.backends.items():
        real_run, real_copy = backend._pool.run_command, backend.copy_to_local

        def run_command(command, timeout, _name=name, _real=real_run):
            with lock:
                commands.append((_name, command))
                running[_name] += 1
                peak[_name] = max(peak[_name], running[_name])
            try:
                return _real(command, timeout)
            finally:
                with lock:
                    running[_name] -= 1

        def copy_to_local(path, *args, _name=name, _real=real_copy, **kwargs):
            with lock:
                downloads.append((_name, path))
            return _real(path, *args, **kwargs)

        backend._pool.run_command = run_command
        backend.copy_to_local = copy_to_local

    def settled():
        with mnt.fs._checksum_lock:
            return not mnt.fs._checksum_tasks

    started = time.monotonic()
    first = set(os.listdir(mnt.mount / "dups"))
    listed_in = time.monotonic() - started
    assert _wait_for(settled, timeout=60.0)

    hashed = [(n, c) for n, c in commands if c.startswith("xxh128sum")]
    hashed_bytes = 0
    for member, command in hashed:
        name = shlex.split(command)[1].rsplit("/", 1)[1]
        if name.startswith("diff") and member == m1.name:
            hashed_bytes += size + 1 + int(name[len("diff"):-len(".bin")])
        else:
            hashed_bytes += size
    print(f"\nconflict view hash budget ({same} same-size and {different} different-size "
          f"duplicates of {size} bytes, 2 members): listing {listed_in * 1000:.0f} ms, "
          f"{len(hashed)} member hashes, {hashed_bytes} bytes hashed on the members, "
          f"{len(downloads)} downloads, peak hashes per member {peak}")

    # Different sizes split at the first listing, from the listing alone.
    for i in range(different):
        assert {f"diff{i}.bin.{m0.name}", f"diff{i}.bin.{m1.name}"} <= first, first
        assert f"diff{i}.bin" not in first
    # Identical same-size copies show the plain name. (A diverged pair may
    # already be split here if both hashes finished before the view was
    # applied: the workers start while the listing is still being merged.)
    for i in range(same - same_diverged):
        assert f"same{i}.bin" in first
    assert sorted(hashed) == sorted(
        (m.name, f"xxh128sum {shlex.quote(f'{REMOTE_ROOT}/dups/same{i}.bin')} 2>/dev/null")
        for m in (m0, m1) for i in range(same)), hashed
    assert hashed_bytes == 2 * same * size
    assert downloads == []
    assert all(v <= 1 for v in peak.values()), peak

    # The next readdir serves the snapshot with the hashes applied; nothing
    # is hashed again.
    commands.clear()
    second = set(os.listdir(mnt.mount / "dups"))
    for i in range(same):
        diverged = i >= same - same_diverged
        assert (f"same{i}.bin" in second) != diverged, second
        assert (f"same{i}.bin.{m1.name}" in second) == diverged, second
    assert [c for c in commands if c[1].startswith("xxh128sum")] == []


def test_mounted_synced_upload_needs_no_view_hash(remote, mounted_factory):
    """Sync records the hash of what it uploads against the SFTP member's
    stat after the upload. That stat must be the basis the member's listing
    reports (whole-second mtime, no ctime), or the record is never used: a
    listing of the synced name, now on both members, runs no member hash.
    """
    from storage.file_config import FileConfig, set_file_config

    m0, m1 = remote.members
    mnt = mounted_factory()
    set_file_config(mnt.cache, FileConfig(replica_count=2))
    payload = secrets.token_bytes(64 * 1024)
    (mnt.mount / "synced.bin").write_bytes(payload)

    state = mnt.fs.state_manager

    def recorded():
        return all(state.get_member_checksum("/synced.bin", m.name) for m in (m0, m1))

    assert _wait_for(recorded, timeout=30.0), "sync recorded no hash for an upload"
    for member in (m0, m1):
        row = state.get_member_checksum("/synced.bin", member.name)
        assert row.checksum == fast_checksum_bytes(payload)
        assert row.basis[0] == len(payload) and row.basis[2] is None, row.basis

    lock = threading.Lock()
    commands: List[tuple] = []
    for name, backend in mnt.backends.items():
        real_run = backend._pool.run_command

        def run_command(command, timeout, _name=name, _real=real_run):
            with lock:
                commands.append((_name, command))
            return _real(command, timeout)

        backend._pool.run_command = run_command

    # List the members again rather than serve a snapshot from before the
    # uploads.
    mnt.fs.namespace.readdir_snapshot_ttl = 0
    mnt.fs.namespace.listing_max_stale = 0
    assert "synced.bin" in os.listdir(mnt.mount)

    def settled():
        with mnt.fs._checksum_lock:
            return not mnt.fs._checksum_tasks

    assert _wait_for(settled, timeout=30.0)
    assert [c for c in commands if c[1].startswith("xxh128sum")] == []
    for member in (m0, m1):
        record = mnt.fs._checksum_records[("/synced.bin", member.name)]
        assert record.checksum == fast_checksum_bytes(payload)


def test_unmount_stops_background_work_and_frees_the_mount_lock(remote, mounted_factory, tmp_path):
    """After fusermount -u returns, the daemon ends its hash and listing
    workers and a remount can take the mount lock within 2 s.

    A listing schedules a view hash per name present on both members and
    starts a listing worker per member. Field test: the process ran minutes
    past the unmount finishing those, and a remount failed with 'Mount
    already active' meanwhile.
    """
    from storage.fs import _acquire_mount_lock_ex

    m0, m1 = remote.members
    payload = secrets.token_bytes(256 * 1024)
    for member in (m0, m1):
        remote.write_remote(member, "both.bin", payload)
    before = set(threading.enumerate())
    mnt = mounted_factory()
    lock_path = tmp_path / "mount.lock"
    mnt.fs.mount_lock_file, _ = _acquire_mount_lock_ex(lock_path, str(mnt.mount))

    # Hold every view hash in a real exec channel: the command a member runs
    # for it becomes a long sleep, so the worker is inside member I/O when
    # the unmount comes.
    in_channel = threading.Event()
    for backend in mnt.backends.values():
        real_run = backend._pool.run_command

        def run_command(command, timeout, _real=real_run):
            if command.startswith("xxh128sum"):
                in_channel.set()
                return _real("sleep 120", 150.0)
            return _real(command, timeout)

        backend._pool.run_command = run_command

    assert "both.bin" in os.listdir(mnt.mount)
    assert in_channel.wait(10.0), "no view hash reached a member channel"

    assert unmount_fuse(mnt.mount) == []
    mnt.unmounted_by_test = True

    def background_threads():
        return [t.name for t in threading.enumerate()
                if t.is_alive() and t not in before
                and t.name.startswith(("checksum-", "readdir-"))]

    def remount_ready():
        try:
            lock, _ = _acquire_mount_lock_ex(lock_path, str(mnt.mount))
        except RuntimeError:
            return False
        lock.close()
        return not background_threads()

    assert _wait_for(remount_ready, timeout=2.0, interval=0.05), (
        f"after unmount: threads {background_threads()}, lock "
        f"{'free' if mnt.fs.mount_lock_file.closed else 'held'}")

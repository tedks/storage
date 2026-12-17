# Storage

Storage is a meta-filesystem that multiplexes an abstract filesystem over multiple underlying filesystems. Unlike other network storage systems like Dropbox or Google Drive, which function like big USB sticks, or local storage systems like RAIDs, which create big USB sticks, Storage is a single filesystem that is split over multiple different substrates.

## Features

- **Local Cache with LRU**: Local cache mirrors remote files with automatic LRU eviction
- **Streaming Reads**: Uncached files are read straight from a remote member with background prefetch, so large files start without a full download
- **N-way Replication**: Configure per-directory replication (1 to N copies, or -1 for all storage members)
- **Multiple Backend Types**: Local filesystems and SSH remotes (SFTP for reads, rsync for writes)
- **Background Sync**: Writes go to cache first, sync to backends in background, with conflict detection and a `storage conflicts` command
- **Remote Change Notification**: inotify watchers on SSH members invalidate the cache when files change behind the mount
- **Mount Profiles**: Named TOML profiles for mounts
- **Extended Attribute Configuration**: Control replication, encryption, and recomputation via xattrs
- **Cache Metadata Xattrs**: Cached files carry `user.storage.metadata` so the local SQLite index can be rebuilt and verified
- **File Recomputation**: Mark files as recomputable for automatic space reclamation
- **FUSE-based**: Runs in userspace, no kernel modules required
- **SQLite State Tracking**: Efficient metadata tracking with optional extended attributes

See [Status](#status) before trusting it with anything.

## Installation

The flake's default package is the `storage` CLI, with its Python
dependencies and libfuse 2. Mounting also needs `/dev/fuse` and a setuid
`fusermount` from the host on `PATH`, and the rsync backend and remote
watcher run the host's `ssh`, `rsync` and (on the member) `inotifywait`.

```bash
nix profile install github:tedks/storage   # or a Home Manager flake input
# Named profiles come from ~/.config/storage/storage.toml; copy
# storage.example.toml there and edit it first.
storage mount example-media
```

For development:

```bash
# Set up local virtualenv (recommended)
./setup-venv.sh

# Or install manually
pip install -r requirements.txt
pip install -e .
```

The `setup-venv.sh` helper script creates `.venv/`, installs/upgrades `pip`, and applies `requirements.txt`. Activate it via `source .venv/bin/activate` before hacking or running pytest.

## Development Environment (Nix + Bazel + direnv)

- **Nix flake dev shell**: `nix develop` (provides Bazel 7, JDK 21, Python 3.11, git, direnv).
- **direnv auto-load**: Install `direnv` and `nix-direnv`, add `eval "$(direnv hook bash)"` (or zsh/fish) to your shell, then run `direnv allow` once in the repo. This auto-enters the flake environment on `cd`.
- **Devcontainer**: Open in VS Code Remote Containers; the image installs Nix with flakes and runs `nix develop` on startup. The `/nix` store is cached in a named Docker volume for speed.
- **Bazel**: Build/test from the dev shell: `bazel build //:storage_cli` and `bazel test //:storage_tests`.
- **Helper script**: `./scripts/ensure-nix-shell.sh` will fetch nix-portable if Nix is absent, then run `nix develop`.

## Testing

- **Pytest (venv)**: Activate the virtualenv (`source .venv/bin/activate`) and run `pytest`.
- **Bazel**: From the Nix dev shell, run `bazel test //:storage_tests` (or `bazel test //...` for every target not tagged `manual`). This uses the hermetic Bazel toolchain and the repo’s pinned Python deps.
- **Remote gate**: `bazel test //:storage_tests_remote_gate` runs the SSH, rsync and watcher tests against sshd in Docker containers. It needs Docker, and it fails when Docker is unavailable. It is tagged `manual`, so `//...` does not run it. See [AGENTS.md](AGENTS.md).

## Quick Start

### Basic Usage

Mount a Storage filesystem with local cache and multiple backing filesystems:

```bash
# Mount with 3 backing filesystems and 50GB cache
storage mount /mnt/storage /srv/raid /srv/chunk0 /srv/chunk1 \
  --cache /var/cache/storage \
  --cache-size 50G
```

This creates a unified filesystem at `/mnt/storage` backed by three directories with a local cache.

### Configure Replication

```bash
# Set backups directory to replicate across all backends
storage configure /mnt/storage/backups --replicas -1

# Set downloads to replicate to 2 backends
storage configure /mnt/storage/downloads --replicas 2

# View configuration
storage info /mnt/storage/backups
```

## CLI Commands

### mount

Mount a Storage filesystem:

```bash
storage mount MOUNTPOINT BACKING_PATHS... [OPTIONS]

Required:
  -c, --cache PATH         Local cache directory

Options:
  -s, --cache-size SIZE    Cache size (e.g., 10G, 500M) [default: 10G]
  -d, --database PATH      State database path [default: cache/.storage.db]
  -w, --workers N          Sync workers: fixed pool size, or the minimum with --max-sync-workers [default: 2]
  --max-sync-workers N     Grow sync workers on queued tasks up to N
  -f, --foreground         Run in foreground
```

Example:
```bash
storage mount /mnt/storage /srv/raid /srv/chunk0 /srv/chunk1 \
  -c /var/cache/storage -s 100G -f
```

TOML mount profiles are also supported:

```toml
[mounts.example-media]
mountpoint = "/home/user/mnt/media"
cache = "/home/user/.cache/storage/media"
cache_size = "50G"
key_file = "/home/user/.ssh/id_ed25519"
foreground = true
workers = 2
# max_sync_workers = 3
backends = [
  { spec = "ssh://user@storage-host.example:/srv/raid/media/", name = "RAID media" },
  { spec = "ssh://user@storage-host.example:/srv/chunk0/media/", name = "Chunk 0 media" },
  { spec = "ssh://user@storage-host.example:/srv/chunk1/media/", name = "Chunk 1 media" },
]
```

Each backend can be a bare string, as before, or an inline table with `spec`
and a human-readable `name`. The name appears with the stable member
ID in mount output and selected diagnostics, for example `RAID media (remote0)`.
Names must be non-empty printable text and unique within a profile ignoring
case. They are display labels only: `remote0`/`local0` remain the keys for
cache metadata, replication preferences, `storage conflicts --take`, and
conflict filenames such as `photo.jpg.remote0`. Changing a display name does
not rename a member or migrate indexed locations. As with bare entries,
reordering members of the same type can change their numbered IDs.

Save that as `~/.config/storage/storage.toml` to auto-load by name:

```bash
storage mount example-media
```

`workers` controls background file and directory sync, not foreground FUSE
requests or streaming prefetch. By default it stays a fixed pool of two, as
before. Set `max_sync_workers` in a profile (or `--max-sync-workers` on the
CLI) to add workers when distinct tasks wait behind busy workers. Excess
workers exit after 30 seconds idle. The configured maximum must be at least
`workers`, and both must be within the smallest limit that applies: 32 with
local members only; 8 when any member is remote (rsync uploads share one
OpenSSH connection per host, which also carries the remote watcher, under
the usual ten-session OpenSSH limit); and the background SFTP capacity
of each Paramiko connection handling `ssh://` uploads (three of its four
default SFTP channels, with one held for interactive calls). Uploads share
that connection with other background work and with foreground reads from
every root using it. Extra workers would wait for a channel while holding
their files' upload locks. `rsync://` uploads use the separate
OpenSSH connection. These limits come from configuration, not a probe of
the server: one that grants fewer sessions, or other background calls on
the same channels, can still make uploads wait, and servers configured with
a lower session limit may need a lower maximum. A maximum or minimum outside
them is refused with the limit and what sets it (for an `ssh://` limit, the
member). The limits
apply only with `max_sync_workers` set: a fixed pool keeps its configured
size. CPU
load average is not used: sync spends most of its time waiting for member I/O,
so CPU load is a poor guide to useful concurrency.

Stopping a sync pool waits for its workers to finish their current tasks and
leaves queued tasks for a later start. A fixed pool waits up to five seconds
for each worker, then five for the sync monitor, as before; with
`max_sync_workers` set, the whole pool and the monitor share one five-second
wait, however far the pool grew. These are waits, not a guarantee that every
upload finished: a worker still in a member call when they end keeps running
while the unmount continues. If a worker is still finishing, the pool
refuses a restart until it exits, so two generations never sync the same
path at once; this applies to fixed and adaptive pools alike.

Or mount from an explicit TOML path (`storage.example.toml` in this repo
is a fuller version of the same profile):

```bash
storage mount --config ./storage.example.toml example-media
```

A mount with at least one SSH or rsync-over-SSH member appears in the mount
table as type `fuse.sshfs` (a mount of only local members stays plain
`fuse`), so desktop tools that follow GLib's notion of remote (Nautilus,
LocalSearch) can treat it as a remote filesystem rather than a local disk and avoid thumbnails, item counts
and crawling through it.

Streaming reads (`streaming_reads`, on by default) serve an uncached file
by range reads while a background worker prefetches the rest into the
cache. A read fetches only the bytes it asks for (the kernel asks for at
most its readahead, 128K by default), and the worker starts only once the
readers have read a contiguous span of one `streaming_chunk_size` (1M by
default; the keep-after-close threshold below if that is smaller), then
prefetches in chunks of that size. The default `all:32M,30%` policy caps
its threshold at the file size, so a file smaller than one chunk would
reach it only once readers had requested all of it: under that policy
such a file is fetched on demand, one kernel request at a time, with no
read-ahead. So a file manager sniffing a content type costs about what
it reads, as on a plain sftp mount. A reader making
more than 1024 scattered reads of one file (a database, an archive index)
gets whole-chunk fetches again: once a file's session is that fragmented,
even a small read costs up to one chunk.

Measured in the remote gate (SSH members in local containers, one run
each), before and after this behaviour, at the default 1M chunk:

- open, read 4 KiB, close of an uncached 6 MiB file: 2 MiB from the
  member before, 16 KiB (the kernel's first readahead) now;
- the same for a 700 KiB file: fetched whole and kept before, 16 KiB and
  not kept now;
- a 64 MiB sequential read: 5.0 MiB/s before, 5.3 MiB/s now, in 71 member
  requests (512 at a 128K chunk, which matters on a link with real
  latency; paramiko's SFTP, not the chunk size, limits the speed here).

When the last reader closes, an unfinished download continues once the
longest contiguous span readers requested reaches
`streaming_keep_after_close` (`--streaming-keep-after-close`). The default
`all:32M,30%` requires the larger of 32 MiB and 30% of the file, capped at
the file size. Percentages in an `all:` policy round up to the next byte.
Existing comma-separated policies without `all:` still use the first
threshold reached and round percentages down. For example, `4M,50%`
qualifies at 4 MiB on a large file and halfway through a small one.
To adopt the new default in a profile that sets the old rule explicitly,
remove that setting or change it to `all:32M,30%`. Use `0` to qualify after
any read or `100%` to require a full-file read. A percentage may have up to
100 significant decimal places.
Storage counts the spans requested by the kernel, including its readahead.

Before a file qualifies, its background worker may fetch ahead of the
latest contiguous read span by up to `streaming_read_ahead_window`
(`--streaming-read-ahead-window`). The default is 4 MiB, independent of
file size and chunk size. In a profile it may be a size string or an
integer of bytes (`streaming_read_ahead_window = 4194304`). Use `0` to
disable speculative reads before qualification. Earlier builds used
`streaming_keep_after_close` as this window too, so a profile that set,
say, `100%` to read ahead to the end of a file while it is open now gets
4 MiB; set `streaming_read_ahead_window` to restore a wider window. If
the last reader closes before the file qualifies and the file is still
incomplete, Storage discards the partial download. On
a 2 GiB file, a 1 MiB contiguous read opens a speculative window of up to
4 MiB after that span, while a contiguous read of about 614.4 MiB
(644,245,095 bytes) qualifies the file to keep downloading after close.

The cache budget charges data blocks as the partial download writes them.
An open or a sparse seek reserves space only when bytes arrive and need
new blocks. When the next write cannot fit after reclaiming eligible
copies, foreground reads can return the fetched bytes directly and
preloading pauses.

Block charging needs a cache filesystem whose `SEEK_DATA`/`SEEK_HOLE`
report allocated extents exactly: ext4, xfs, btrfs and tmpfs do. A
download's first grant checks the reported extents against the blocks the
file has allocated; later grants charge the blocks the download itself
has written, with no extent query. A filesystem that reports holes as
data, such as one with only the generic `lseek`, fails that check, and so
can OpenZFS while a file has changes not yet synced (with
`zfs_dmu_offset_next_sync=0`). Downloads that fail it are served without
being cached, and the mount logs one warning. OpenZFS is not a supported
cache filesystem.

Streaming read-ahead and retained fills share an adaptive pool. Workers
start as chunks become runnable and retire after 30 idle seconds. By
default the pool grows with demand up to each member's own limit: bulk
SFTP capacity for SSH and rsync members, and four workers for a local
member, which sets no limit of its own. Set `max_download_workers`
(`--max-download-workers`) to a positive integer to throttle background
transfers across the mount instead; that number then bounds local
members too.
Each worker takes one chunk before checking the queue again. Files with
open readers take precedence, with a turn for a waiting closed file
after four reader turns. Reopening a retained fill gives it reader
priority and reuses the bytes it already has.

No setting limits how many files stream at once or how many fills are
retained. The old mount settings `max_streaming_sessions` and
`max_retained_streaming_sessions` are obsolete; existing profiles still
load and warn that the settings are ignored. Two resources bound
streaming instead:

- Cache space. A cold streaming open creates a sparse partial. Data
  blocks count as they are written; cache pressure can pause read-ahead
  and cause foreground reads to return transient member bytes. Retained
  fills can occupy the budget until they finish or stop. A whole-file open
  can return `ENOSPC` during that interval.
- Descriptors. Each streaming file holds one descriptor on its partial
  while it fills, with or without readers, and each open handle holds
  another. At mount the soft `RLIMIT_NOFILE` is raised to the hard limit
  (logged; a failure to raise it is logged and the mount continues).
  Processes the mount starts (recompute commands, `ssh`, `rsync`) inherit
  the raised limit; a program that still uses `select(2)` cannot handle
  descriptors numbered 1024 or above. A fill is not retained after its
  last close once streaming descriptors reach half the soft limit; it is
  discarded as an unqualified one is. A mount that reaches the limit
  anyway returns `EMFILE` from opens. A reader's descriptor is opened on
  its download's own file through `/proc/self/fd`, so streaming needs
  procfs mounted in the mount's namespace; without it streaming opens
  fail with `EIO` (logged).

On range-capable reads, a storage or member error returns its errno to
the caller; a file that disappears from its member during a read returns
`ESTALE`. A new open of a file whose streaming download failed starts a
fresh download instead of returning the old error. Readers still holding
the failed download keep its bytes and its error; its partial, unlinked,
stays charged against `cache_size` and counted among streaming
descriptors until they close. A failed download keeps the contiguous
prefix it fetched in the cache for files that were never cached whole.
A canonical read-only open can read an already cached prefix while its
source member reports unavailable. When that member is available, the
open refills the file through streaming or a whole-file copy. An open
that needs to replace a prefix returns `EAGAIN` while another descriptor
holds it. Write opens, truncation, and changes to timestamps, mode, or
ownership return `EROFS` until a read-only open refills the file. Storage
preserves prefixes whose marker predates
write protection or whose recorded stat has changed. They remain
readable while all members report unavailable. With an available member,
opening one returns `EIO` and leaves the local bytes in place. Those bytes
require a separate recovery decision about which content to keep. If a prefix
marker cannot be read because of an I/O or permission error, a write
open or truncate fails without changing the bytes.
A missing or failing source goes through the usual recompute and open
error handling. Recomputing a file moves such a prefix
aside while the command runs and puts it back if the command produces no
file. A prefix that cannot be put back stays beside its path, counts
toward the cache size, and is removed by the restart sweep. Losing it
loses no writes because only known-clean prefixes can be set aside.
A recomputable file whose members cannot be reached is recomputed. A selected member without
range support uses the whole-file cache path, as do write opens and opens
with streaming disabled.

When no worker can start, a readerless fill is discarded. A worker must
confirm even a fully fetched file with its member before publishing it.

For a cold streaming open, recent lookup and directory results can identify
which member to ask first. The selected member supplies a fresh stat. A
complete fresh record of absence can answer `ENOENT`; a missing response
from a member still leaves that member's copy unknown. When a read or stat
loses its SFTP channel and the SSH transport still answers, Storage makes
one more attempt on another channel.

SSH read-ahead and retained fills use bulk SFTP capacity, as do rsync
members' range reads. A worker claims bytes only after getting a bulk
channel, so a waiting worker leaves those bytes available to foreground
reads on the interactive reserve. If a member can open only one channel,
the current operation finishes before that channel is passed to a waiter.
A worker that has waited half a second for one member's bulk capacity
while files on another member, or a complete file on any member, wait for
a worker goes to those files, so a member whose bulk channels are taken
(by sync, say) cannot hold every worker.
A worker waiting for a bulk channel stops waiting once foreground reads
have fetched every byte of its file. A worker publishing a complete file
into the cache makes one member stat to confirm the version, on the
interactive reserve with its connection deadline and no bulk channel, so
publication does not count against or wait for a member's bulk capacity.
If that stat has waited half a second for a channel while other work waits
for a worker, the worker moves on and the publication is queued again.
Publication takes precedence for the next free worker (at most four in a
row while range reads are waiting). A complete file finished without a
worker (a close when no worker could start, or unmount) is not confirmed,
so it is discarded rather than published; the next open fetches it again.

A cached file that has been synced is checked against its member when it
is opened and was last checked more than `revalidate_after` seconds ago
(`--revalidate-after`, default 60; `0` checks at every open). The check is
one stat of one member that holds the file. If the member's size or mtime
changed, the cached copy is dropped and the file is fetched again. A file
with unsynced writes is never dropped, and a file open for writing keeps
its copy. If the member cannot be reached, the cached copy is served and
the outage is logged once. This applies with watchers on or off, so a file
changed behind the mount is seen within about a minute of being opened
again. The member's size and mtime are recorded when the file is fetched or
synced, and each check compares against them; they are also kept in a
read-only `user.storage.member_stat` xattr on the cached file. Check times
are kept in memory, so after a restart each cached file is checked at its
first open. With the default Paramiko transport, the first open after a
member silently drops off can spend the SSH connect timeout (10 s by
default) on each of the request, a connection probe and a reconnect.
When the connection answers but the member repeatedly times out, Paramiko
backs off that root after two consecutive stalls. Walking a large cached
tree after the age costs one round trip per file.

Directory listings follow the same policy. With watchers off, a listing
is fresh for `readdir_ttl` seconds (default: `revalidate_after`, so 60):
it answers `ls`, the `stat` of every entry in it, and a lookup of a name
it lacks (`ENOENT`, without asking any member), so a browse costs one
listing per member per directory per minute and nothing per entry. Past
that it is still served, and one listing per member runs in the
background to replace it, until it is `listing_max_stale` seconds old
(profile only, default 3600); an older listing is replaced before the
answer. A name is still asked of the members when a member's listing
failed or carried no attributes, or when the listing is past its fresh
window. A fresh window of 0 has no stale phase: every access lists. With
watchers on every member, listings stay until a watcher invalidates them,
so a change whose watcher event was lost stays out of `ls` until the
directory is invalidated, except across a watcher outage: whenever a
watcher reports its watches established (at mount and after every
restart) every listing is dropped; a lookup of a name missing
from a listing is still answered from it only for `readdir_ttl` (else
`revalidate_after`) seconds, and stat'd after that. Changes made through the mount (create, write, rename,
unlink, mkdir, rmdir) drop the affected listings at once; a file
added or changed directly on a member shows within the fresh window, plus
one more listing while a stale one is served.
A path whose parent was never listed (a `cd` to a deep path) is asked of a
member once per window (the shorter of the fresh and negative windows), not
once per access; the answer is dropped by the same writes that drop
listings.
A background refresh stops waiting for a member that has not answered 60
seconds after the refresh began (queue time included) and publishes without
it, as for a member that failed; refreshes then skip that member until its
listing worker is free. A member that always needs longer keeps the
names it last listed (its entries are stat'd) until a listing that waits
for it completes. A refresh is also published when only children of its directory
were invalidated meanwhile by an eviction or an upload (their names are
stat'd rather than answered from it); a directory's own invalidation, which
a watcher event makes for the event's parent, still keeps it from being
published. At most 4096 directories keep a listing, the least recently used
going first, which bounds the memory a mount with watchers uses.

Independent foreground directory scans can use separate SFTP channels on the
same connection. A large scan in one tab can run alongside another tab when the
connection has spare channels. A new request waits if all four default SFTP
channels are already serving interactive requests. The reserve protects
against bulk work. Background listing refreshes remain serial per member.

On a multi-member mount, `--progressive-listings` (profile `progressive_listings = true`)
returns a cold listing after the first member succeeds, including an empty result.
Concurrent opens share the scan. Each later response updates the directory for its
next enumeration. A program that enumerates once can see a partial union. Use the
default for tools that need a complete first pass. Directory lookups and writes
keep their usual member precedence. An already-open file manager needs a refresh
or a supported desktop notification to enumerate again.

Member requests for a browse of one directory, 2 SSH members, 20 entries,
a 6 s window (the remote gate's `test_mounted_browse_request_budget`):

| Step | Before (10c5cc8) | Now |
|---|---|---|
| list | 2 listings | 2 listings |
| stat every entry | 0 | 0 |
| probe a missing name | 2 stats | 0 |
| list and stat again 2 s later | 2 listings, 1 stat | 0 |
| list after the window | 2 listings, 2 stats | 2 background listings (and 2 of the parent) |
| stat every entry after the next window, no list | 61 stats | 2 background listings (and 2 of the parent) |

The kernel keeps its own cache in front of the mount. With watchers off,
it remembers names for the listing's fresh window, so a path walk inside
that window does not reach the mount at all; with watchers on it keeps
them for 1 s, because the mount cannot evict the kernel's entries when a
watcher reports a change. A name that does not exist is remembered as
missing for 10 s. Attributes are not kept: each `stat` reaches the
mount, which answers it from the cached file or from the parent's
listing, and asks a member only when neither knows the name. (Kept
attributes would hold a file's old size past a refetch, and reads would
stop there.) Each new open discards the mount's buffered pages from
earlier opens so a refetch can return fresh bytes with the same size and
mtime. Repeated opens can incur additional local FUSE reads. A warm open
still uses Storage's backing cache and requires no download of the
cached file; a file the mount has not kept (a short read of an uncached
file, discarded at close) is read from the member again on each open.
Changes made through the mount are visible at once. A file added
directly on a member can stay hidden for up to 10 s after a lookup
missed it, and a name removed on a member can still be walked through
for up to the fresh window. The profile keys `entry_timeout` and
`negative_timeout` (seconds) override the first two timeouts; attributes
have no override.

Members may share an SSH host; that only means more connections to it.
What the mount warns about, on stderr, is two or more member roots on one
filesystem of one host: their replicas do not protect against that
filesystem failing. The warning names the members by their profile names,
and the mount goes on. For SSH and rsync members on a host with two or
more members, the mount runs `stat -c %d` on each root (GNU or BusyBox
`stat`) over a short-lived connection of its own, and groups the device
ids by the host exactly as written in the profile (case included; nothing
is resolved, so one machine under two names is not grouped) and the port.
Local members are compared by `st_dev`. A member whose probe fails is left
out of the check; when the connection itself failed, so are the rest of
that host's members, so an unreachable host costs one connect timeout. Device ids tell mounts apart,
not disks: two btrfs subvolumes or two partitions of one drive look
different and get no warning.

#### Symbolic links

A link made through the mount (`ln -s`, `cp -a`, `tar x`) follows its
target. Its target is resolved relative to the link's directory through
the mount, and the link is created on exactly the members that hold the
target: on all of them when the target is replicated, making the link's
directory there if needed. Until then it lives in the cache with an index
row, as a new file does. Members get the link over SFTP (rsync members
too) or `os.symlink` (local members).

Some links are refused with `EPERM` ("Operation not permitted"), the reason
in the mount's log:

- an absolute target, or a relative one that climbs above the mount root:
  neither means the same thing on a member as through the mount;
- a target that does not exist yet: a link that only becomes valid later
  could not be placed. So `cp -a` or `tar x` of a tree fails for a link
  copied before its target;
- a target whose path passes through another link (`dl/file` where `dl` is
  a link): the target is resolved without following links, which is only
  right when there are none on the way.

These checks hold when the link is made. Renaming the link, or a directory
above it, keeps its target string, as on any filesystem, so a relative
target can then name something else or climb out of the mount; such a link
is not placed if it has not synced yet.

Placement is decided once, when the link first syncs (a target written
just before the link waits for its own sync), and is not revisited: a
target replicated to another member later, or removed from one, does not
move the link (a `storage debug rebuild-index`, which forgets every
member location, places each link again). A member that already has something else at the link's
name is a conflict, and nothing is overwritten. The conflict view compares
copies of a link by their target string, never by what they point at.

Links that already exist on a member show as links on every kind of
member: `ls -l` shows the arrow, `readlink` answers from the member, and
the kernel resolves the target on the client, through the mount for a
relative target that stays inside it. An absolute target, or a relative
one that climbs out of the mount, resolves against the client's own
filesystem, not the member's (as over NFS or sshfs), so such a link on an
SSH member no longer shows as the directory or file it names on that host.
A name that was cached before this changed keeps its cached view until it
is evicted.

#### OpenSSH transport

Set `ssh_transport = "openssh"` in a mount profile to carry SFTP, remote
commands, rsync uploads and inotify watches over one authenticated SSH
connection per compatible identity. Storage groups roots by the configured
SSH host token, user, port, key and connection settings. An alias can carry
its own routing or trust settings in your OpenSSH config. OpenSSH
authenticates in batch mode using keys or an agent. The server's host key
must already be trusted in the configured known-hosts files. Storage
refuses unknown or changed keys and leaves existing host keys intact.

On connection, Storage checks up to six simultaneous sessions, the total
default Paramiko session budget. At two
or more sessions it keeps a slot available for foreground operations.
A host must allow at least three sessions for Storage to run its watcher
alongside foreground operations and transfers. With a single session,
foreground and bulk operations take turns. Pull revalidation bounds the
listing age even when the watch is unavailable. The same-filesystem check
can briefly authenticate before the mount starts serving and closes its
probe before that serving connection opens.

OpenSSH uses the configured operation timeouts and the owned master's
failure signal. Automatic per-root backoff after confirmed remote stalls
is currently a Paramiko feature.

Profiles that omit the selector use `ssh_transport = "paramiko"`.

#### SSH host keys

There is no host-key setting yet: host-key verification is not configurable,
and the default `paramiko` transport uses the following SSH paths:

- **`ssh://` members** use paramiko (`SSHBackend`) for everything: reads,
  metadata and writes. It uses `AutoAddPolicy` without loading any
  known-hosts file and persists nothing, so every connection accepts
  whatever key the far end presents. An impersonator is not detected, on a
  LAN or a VPN as much as anywhere, and can receive every file replicated
  to the member and serve forged listings and file contents to the mount.
  Weigh that before pointing a profile at a host over a path you do not
  control.
- **`rsync://` members** use paramiko the same way for reads, metadata and
  directory operations, and the system `ssh` (through `rsync -e`, with
  `StrictHostKeyChecking=accept-new`) for uploads.
- **Remote watchers** (`enable_watchers`, off by default) run the system
  `ssh` with `StrictHostKeyChecking=accept-new`, grouping compatible roots
  into one watcher session.
- Within one mount, the Paramiko work of `ssh://` and `rsync://` members
  with the same configured host, port, login, authentication and connection
  settings shares one authenticated connection. The SFTP and command
  channel limits apply to all of its roots together. The connection uses
  TCP_NODELAY to reduce delay for small interactive requests during bulk
  transfers. Each root still has
  its own files, availability, member name and replication role. A startup
  same-filesystem check reuses a temporary connection for that login and
  reconnects after a lost probe. All temporary connections close before
  the serving connection opens.
- Those system `ssh` runs share one OpenSSH connection per host and user
  (`ControlMaster=auto`, bounded by `ControlPersist=60`), so an upload does
  not handshake again and a watcher rides the same connection. The sockets
  live in a private directory made for the mount (under `XDG_RUNTIME_DIR`
  when set) and are removed at unmount. The active OpenSSH master adds a
  second TCP connection for that login alongside Paramiko. If an rsync
  upload times out or loses the connection, Storage resets that master so
  the next upload starts fresh. `STORAGE_SSH_MUX=0` turns sharing off.

`accept-new` adds an unseen host to `~/.ssh/known_hosts` of the user running
the mount without asking and without showing anything (the output is only
logged when the command fails), and refuses a host whose recorded key
differs. Those `ssh` runs read your ssh config, so a `UserKnownHostsFile` or
`HostKeyAlias` there changes where the entry lives. Members are always
reached on port 22.

Rsync uploads and remote watchers explicitly set `UpdateHostKeys=no`. An
authenticated SSH server can offer additional host keys, and OpenSSH's
host-key update mechanism can remove trusted keys that server does not offer.
Keeping it off preserves keys for other backends sharing the same hostname,
even if ssh config explicitly enables updates for a dedicated known-hosts
file (which disables updates by default). This does not stop `accept-new`
from adding an unseen host key. It also means a server's replacement host key
is not learned automatically; verify and replace rotated keys as described
below.

**A changed host key splits the paths.** After a member is re-provisioned,
or its address is reused by another host, the paramiko paths keep working
while the system-`ssh` ones fail with
`REMOTE HOST IDENTIFICATION HAS CHANGED` (logged by rsync as
`rsync failed`, and by the watcher as `inotifywait exited with code 255`,
which is ssh failing). For an `rsync://` member that means reads and listings
work but uploads do not replicate; with watchers on, a failed watcher stops
invalidating the cache, so listings can go stale. It retries with
backoff of up to 5 minutes, so a fix takes effect without a remount, but
changes made while it was down are not replayed; remount, or wait for the
affected cache entries to be refetched, to be sure. An `ssh://` member with no watchers never notices.

If the new key is expected, first check its fingerprint through a channel
you trust (for example `ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`
on the member), and compare it with what the host offers now
(`ssh-keyscan -t ed25519 storage-host.example | ssh-keygen -lf -`): a
re-provisioned host does not make whatever key answers genuine. Then remove
the old entry; the next connection records the key it is then offered, so
make sure that is the verified one:

```bash
ssh-keygen -R storage-host.example
```

Use the name or address the profile uses; if your ssh config sets
`HostKeyAlias` or `UserKnownHostsFile` for it, pass that alias and file
instead (`ssh-keygen -R <alias> -f <file>`). If the change is not expected,
treat it as a possible impersonation and do not remove the entry. Storage's
rsync and watcher call sites do not expose a known-hosts file or a strict
policy; making host-key verification configurable across all three paths is
tracked in [#107](https://github.com/tedks/storage/issues/107) and
[#30](https://github.com/tedks/storage/issues/30).

### configure

Configure storage settings for files/directories:

```bash
storage configure PATH [OPTIONS]

Options:
  -r, --replicas N             Number of replicas (-1 for all)
  -b, --backends LIST          Preferred backends (comma-separated)
  --recomputable              Mark as recomputable
  --recompute-cmd CMD         Command to recompute file
```

Examples:
```bash
# Replicate across all backends
storage configure /mnt/storage/critical --replicas -1

# Mark downloads as recomputable
storage configure /mnt/storage/downloads --recomputable \
  --recompute-cmd "wget https://example.com/file"
```

### info

Show storage configuration for a path:

```bash
storage info PATH
```

### control

Inspect and tune a running mount as the user who started it. Use the mount's
cache directory or a profile name. Profile selection reads the configured
cache path and mountpoint. It also works for profiles whose storage members
were supplied on the mount command line. Use `--cache` when the mount used a cache
override or the profile now points to a different cache.

Two mounts configured with the same cache share one control socket, and only
the first to start owns it. With `--profile`, every request names the
profile's mountpoint and the mount refuses one that names another mount;
`set` and `cancel` also check the mount's reported mountpoint before sending
the change. `--cache` reaches whichever mount owns that cache's socket;
`status` shows its mountpoint. With either option, every request also names
the cache directory (by device and inode), and both the mount and the CLI
refuse a socket that was published in a different cache and moved here. Mountpoints are compared as the directory
mounted on: an absolute path with symlinks resolved, including a symlink as the
last component, so a profile whose mountpoint link now points elsewhere no
longer matches the mount made through its old target. A relative mountpoint
matches only from the working directory the mount was started in. A mountpoint whose last
component is `.` or `..` cannot be matched without looking inside the mount:
such a mount still publishes its control socket but reports no mountpoint, so
`--cache` and `storage debug streaming-stats` reach it while `--profile`
refuses. Write the mountpoint as the path it resolves to instead (drop a
final `.`; replace `dir/..` with the parent of `dir`, not with `dir`). A
running mount keeps the identity it started with, so after editing the
profile use `--cache` until the next mount. Both sides read the profile's
mountpoint string as written, so they agree on such a spelling.

```bash
storage control --profile media
storage control --profile media --config ./storage.toml get
storage control --cache '/var/cache/my media' set --max-download-workers 2
storage control --profile media set --streaming-keep-after-close 'all:32M,30%' --streaming-read-ahead-window 4M
storage control --profile media downloads
storage control --profile media cancel 474b595adc054281bced844067939d97
```

`status` is the default. It shows aggregate download activity and effective
streaming settings. `downloads` explicitly shows each file's path, progress,
reader count, and download ID. Pass `--json-output` before the command to
consume its response programmatically.

`get` shows the live limits. `set` applies all specified values together after
validating them. Changes last until the mount stops. Use these limits to tune
streaming downloads independently of background sync.

| Live limit | Range | Effect |
| --- | --- | --- |
| `--max-download-workers` | Positive integer or `auto` | Optional background transfer throttle. In-progress chunks finish when the throttle is lowered. Use `auto` to restore demand-driven growth. |
| `--streaming-keep-after-close` | Sizes and percentages | Re-evaluates open, unqualified files using the read spans already observed. Files that qualify stay qualified for that download. |
| `--streaming-read-ahead-window` | Non-negative size | Speculative window before qualification. A background range request already in flight can finish under the previous window. |

`get` reports chunk and window sizes in bytes and keep-after-close
thresholds as an `any` or `all` rule with byte counts and percentages.
A JSON client of the `streaming.set` request may send the window back as
the integer `get` reported, or as a size string such as `4M`. The
keep-after-close value accepts only the policy string (for example
`all:32M,30%`), not the structure `get` reports.
Changing `streaming_reads` or `streaming_chunk_size` requires a restart.
Change the mount profile or startup flags to persist settings across restarts.

To cancel, copy the exact ID from `downloads`. `cancelled` means the mount
abandoned the download, including its partial cache file. A download with a
reader, in finalization, or still cleaning up after a failure or an earlier
cancel reports `busy` and says which (`reason` in the JSON: `readers`,
`finalizing` or `stopping`). Close its readers, or wait, before retrying. A vanished ID reports `not-found`, including when a new
download has started for the same path. If the mount stops the download but
cannot remove its partial, it reports `cleanup-failed` and gives the path and
error. The ID is retired. After the filesystem error is resolved, a new
download can replace the partial or the next mount startup can remove it.
`busy` exits with status 3, `not-found` with 4, and `cleanup-failed` and
other errors with 1. Usage errors exit with 2.
The endpoint is the private `.storage.control.sock` in the mount cache.
The mount publishes it only when the cache directory is owned by the mount's
user and is not writable by all users unless sticky (group write, as under umask
002, is fine); otherwise the mount logs a warning and runs without a control
socket.
`storage debug streaming-stats` continues to query it.

Storage creates a private `.storage.mount.<32 hex digits>` directory in the
cache while publishing or withdrawing the socket. Older builds used 16 hex
digits. Takeover of a dead socket uses an atomic exchange so the incoming
socket is public and the displaced entry remains in the stage until it is
verified or restored. If restoration would displace a public entry in a
shared writable cache, Storage keeps the entry in the stage and logs its
location. Without exchange support, startup leaves an occupied name in
place and logs a warning. Without no-replace rename support, shutdown
leaves its dead socket in place. Failure to start the control thread leaves
the mount running without a control socket. Temporary accept errors are
retried with a delay, and a fatal accept error retires the endpoint.

An interrupted operation can leave a staging directory behind. A cache
writable by other users can also retain empty stages after normal
operation. Startup partial-file cleanup skips these directories so they
remain available for manual recovery. A stage can contain `nonce`
(the hex suffix), `socket` (the incoming or displaced entry), or `moved`
(the entry moved during shutdown). Only the mount user should clean up,
with no mount of that cache starting or stopping. Inspect each directory
with `ls -la`. Preserve any unexpected entry for recovery, and verify that
each socket is dead before removing it. `ss -xap` shows live sockets but
may display their original bind paths after a rename. If in doubt,
confirm a connection to the entry returns `ECONNREFUSED`. Check the public
socket the same way before removing a dead one by hand. Leave
`.storage.mount.<hash>.lock` mount-lock files in place.

### debug

Inspect or repair local cache/index state:

```bash
storage debug rebuild-index --cache /var/cache/storage --database /var/cache/storage/.storage.db
storage debug reprobe-locations --cache /var/cache/storage --database /var/cache/storage/.storage.db --member local0=/srv/raid --member remote0=ssh://user@example.com:/srv/archive
storage debug verify-index --cache /var/cache/storage --database /var/cache/storage/.storage.db
```

## Configuration System

Storage uses extended attributes to store YAML configuration for files and directories:

- **replica_count**: Number of replicas (1-N, or -1 for all backends)
- **preferred_backends**: Preferred backing filesystems (list)
- **encrypted**: Transparent encryption enabled
- **encryption_backends**: Which backends to encrypt for
- **recomputable**: File can be recomputed if deleted
- **recompute_cmd**: Command to recreate the file

Configuration is hierarchical - child directories inherit from parents, with the maximum replica count being selected along any path.

## Architecture

### Components

1. **StateManager** (`storage/state.py`): Rebuildable SQLite operational index
2. **CacheManager** (`storage/cache.py`): LRU cache management
3. **Cache Metadata** (`storage/cache_metadata.py`): Durable cache-file metadata xattrs and cache/index audit helpers
4. **ReplicationManager** (`storage/replication.py`): N-way replication across storage members
5. **Storage Member Adapters** (`storage/backends/`): Local and remote filesystem support behind one capability surface
6. **StorageFS** (`storage/fs.py`): FUSE filesystem implementation
7. **CLI** (`storage/cli.py`): Command-line tools

### How It Works

**Read Path:**
1. Check local cache for file
2. If not cached, download from the best available storage member
3. Future: Recompute if configured and available

**Write Path:**
1. Write to local cache first (ensure at least one copy)
2. Mark file as dirty in state database
3. Background sync to configured replicas (directory operations run best-effort synchronously; a mkdir or rmdir that a member misses is retried on that member, except a member fenced by an open member repair, which is skipped and not retried)
4. A rename or unlink of a file waits for its upload if one is in flight, and a directory rename for the uploads under it, so a member never receives a file under a name it no longer has
5. A rename's member move replaces an object at the new name only when replacing it was the request on member-specific evidence: the namespace held a file there whose copy on that member is recorded (a directory at the new name is never such evidence). Anywhere else the member gets a rename that refuses rather than replace (renameat2 `RENAME_NOREPLACE` on a local member). A member with no such operation is not renamed at all; that is every SSH member, so a rename onto a fresh name is not made on SSH members. A refused or skipped member keeps the source and anything at the new name, and is recorded for repair as below ([docs/first-member-rename-target.md](docs/first-member-rename-target.md))
6. A rename a member misses is never replayed on it later: by then nothing on the member proves the object at the old name is still the one renamed, or that the new name is free, and a replacing member rename would destroy what is there. The member keeps both names as they are, and the missed move is recorded as a repair in the cache itself (one carrier per record under `<cache>/.storage.repairs`, see [docs/member-rename-repairs.md](docs/member-rename-repairs.md)), so a fresh or rebuilt index loses none. `storage debug member-repairs -c CACHE` lists them, and `--resolve ID` drops one once the member is settled by hand. Until then the member's copy shows under the old name, that member gets no rename, mkdir, rmdir, file or link upload, or conflict-view write or delete (refused with EBUSY at open, unlink or `close()`; a write that a repair keeps off its member after `close()` succeeded, because the repair was recorded between the writer's last flush and its release, is kept, byte for byte, as a `view-write` repair listed with where its bytes are) at names overlapping either path (it is left out of those as a member that is down is), and cached files under the new name are not evicted
7. Limits of a missed-rename repair: a file that was not cached when its rename was missed can be readable on that member only under the old name; every rename with a member target first writes an intent record, so one fails, with nothing changed, if the cache refuses it (full, no `user.*` xattrs, or a record over 1 MiB, far beyond two PATH_MAX paths, ENAMETOOLONG); a rename interrupted before it settles leaves its intent fencing every target member until resolved

**Cache Management:**
1. Track demand access order for LRU. The index's access stamp keeps advancing through wall-clock corrections and is used only for ordering.
2. Reclaim clean, recoverable copies in access order as new data needs space
3. Keep dirty, open, repair-pinned, and recompute-only files, and copies no member is recorded to hold, under cache pressure

**Metadata and Recovery:**
1. File/directory policy remains xattr-defined via `user.storage.config`
2. Cached files persist cache-local metadata in `user.storage.metadata`
3. SQLite stores rebuildable acceleration state such as cache locations and LRU ordering
   - The first open by a build with demand-access eviction adds an eviction hint to the index (the `cache_absent` column, the `idx_cache_eviction_candidates` index and the `files_cache_absent_clear` trigger); each mount clears the hints at startup. Before running an older build on that index again, stop the mount and drop all three; the SQL is next to the migration in `storage/state.py`.
4. `storage debug rebuild-index` reconstructs cache-backed rows quickly from cache files plus xattrs
5. `storage debug reprobe-locations` explicitly repopulates non-cache member rows for the rebuilt file set using the cache root to keep `user.storage.metadata` authoritative
6. `storage debug verify-index` audits the cache/index boundary without mutating state
7. Full and streaming fills preserve a regular member file's mtime and initial atime as accurately as the member reports them. The mount reports observed member mode and numeric ownership while Storage owns and maintains the backing inode. Setuid and setgid bits are omitted. Storage's own backing permissions grant no additional access through the mount. A mode that no stat after the transfer confirmed keeps its denials and grants no write until a `chmod`. Explicit `chmod`, `chown`, and timestamp changes through the mount take precedence.

   When the member's path stats report a size and mtime, publication requires agreeing evidence before and after the transfer. A disagreement with the source descriptor, or between its opening and closing stats, also counts as a change. A full fill copies at most its reservation from one source open, with one extra byte probed for growth. It makes at most two confirming member stats per transfer, and can copy once more against a newer version token after reserving any extra space. A complete fill can publish with conservative attributes when neither the pathname nor the opened descriptor supplies a version token. A descriptor token alone cannot verify the pathname. A later size change triggers a refetch.

   If the attempts end with a changed or unconfirmed version, a cold full-fill open returns `EAGAIN` for both readers and writers. The staged copy is discarded without creating a cache entry, index row, or upload. A warm reader can use the last-good copy while a refresh stages beside it. Storage marks that inode stale before copying and a verified replacement takes its place atomically. A confirmed absence or matching version evidence can clear the mark. Truncating to zero or creating a new file discards the stale bytes. Other writes, including timestamp changes and nonzero truncation, require a usable baseline. A read denial observed during the attempt also prevents serving the old copy. Transfer I/O errors report `EIO`, unreachable members report `EHOSTUNREACH`, confirmed absence reports `ENOENT`, and insufficient cache space reports `ENOSPC`. A failed warm refresh can still leave the last-good copy available to readers.

   The stale marker can also record a read denial when invalidation has to keep the inode. If an access record is unreadable, a cached open returns the metadata read error and keeps the record for a later check. Removing owner read on the backing inode through chmod can make its user xattrs unreadable, causing cached opens, including write-only opens, to return `EACCES`. If a marker or a narrowed source mode cannot be written, the running mount keeps an inode reference so the restriction survives local writes, renames, and aliases while its member is offline. A later access can retry writing the evidence. The 64 references per mount include live checks, unwritten restrictions and pending discard cleanup. When the limit is reached, a live revalidation that needs a new reference returns `EAGAIN` before the member probe. Descriptor errors retain their errno unless an existing read denial already decides admission. Ordinary offline dirty copies and uncached fills remain available under their usual rules. A restart can recover only restrictions that reached disk or can be established again from the member. An unreadable CLEAN recovery record leaves the inode and its index status intact for a later check.

   An explicit discard of a marked inode reserves a reference before truncating. If marker cleanup fails after truncation, the admitted writer can write to the emptied inode. Later opens retry the cleanup on that inode and report the actual error if it still fails. A new denial takes precedence over pending cleanup. After remount, the cached bytes remain on disk and any surviving marker still governs admission because the live proof of discard is gone.

   With streaming enabled, a read-only open of a changed cached file streams the member's copy. A stream that changes during transfer or loses version confirmation is discarded after serving its existing readers. The next open fetches again. Revalidation compares exact member nanoseconds when both observations report them. Baselines that only record float seconds retain that precision limit. A hidden cache link keeps a displaced inode charged while readers or mappings still hold it. Storage removes the link after the last holder closes and retries any leftover links at startup.
8. Older CLEAN cache files can report their source mtime when one recorded member baseline matches the cache inode, size, and native mtime. Files with missing or conflicting evidence report their native cache timestamps until the next fill. Recovery only changes the value returned by stat, so the cache inode and its sync state retain their existing timestamps.

**Conflict View:**
1. A name on several members whose listings report regular files of different sizes is shown at once as `name.<member>`, one entry per copy, without hashing anything
2. Copies of equal size show the plain name and are hashed on the member in the background (`xxh128sum` over SSH): one hash at a time per member, behind interactive requests for the member's connection, newest directory first; they split into `name.<member>` at the next `readdir` if the hashes differ. Equal mtimes are not taken as identity
3. The view never downloads a file to hash it: a copy the member cannot hash itself (no `xxh128sum`, or the hash did not finish within the SFTP operation timeout) is left unverified, keeps the plain name, and is not hashed again until its listed size, mtime or (where the member reports it) ctime changes; a hash the member could not be asked for (the connection dropped, no channel was free) records nothing and is retried at the next listing of the directory
4. A change to a member's copy of a name split by size (a watcher event or an upload when a changed conflict copy is closed) makes the next `readdir` list the directory again. A content change to a conflict copy through the mount (a write, an `O_TRUNC` open or create, a size-changing truncate) is pending until the next close of any descriptor on that copy, read-only or writable, sends it; once sent it is not sent again, and a failed send stays pending. Timestamp, mode, owner and xattr changes stay local. When an open member repair keeps a changed copy off its member, the refusal (EBUSY) is reported to the close of a descriptor that made the change, not to a reader of the same copy. Pending changes are kept in memory only, and a truncate with no descriptor opened on the copy afterwards is never sent
5. `getfattr -n user.storage.checksums` on the name lists each copy as `<member>:<hash>:<time>`, `<member>:unverified:<time>`, or `<member>:size=<bytes>:<time>` for a size split
6. A hash is recorded with its basis, the member's listed size, mtime and ctime (SFTP reports no ctime), and kept in the index across remounts: a listing that reports the same basis uses it without hashing, so the first listing after a remount already splits a diverged name. The index is acceleration state; a lost row costs one hash
7. Sync records the hash of each file it uploads against the member's stat after the upload, so a change written through the mount is never hidden by an older hash, and needs no member hash to be compared. With `enable_watchers`, the member's own event for the upload drops that record again (an event means the member changed, whatever its stat says), so the next listing hashes the copy once. A write to the member by something else between the end of the upload and that stat would be recorded under the upload's hash
8. **The same-second window.** A basis cannot see a rewrite that keeps the size and the timestamps: on an SFTP member (no ctime), a same-size rewrite in the same second as the hashed copy, or one by a tool that preserves the mtime (`rsync -t`, `cp -p`) outside the mount, leaves the recorded hash in use, and the name can show as one file while the copies differ. Two things close it. Each `checksum_reverify_interval` seconds (default 60, `--checksum-reverify-interval`, 0 turns it off), every member whose hash queue is idle hashes again the one file whose recorded hash was checked longest ago, and over an hour ago, among the names recorded on more than one member (the ones the view compares), so every such hash is checked again eventually, off the browse path. A full pass over a member takes one interval per recorded name: about a week for 10,000 replicated files at the default, so this bounds how long a hidden rewrite can stay hidden only loosely. A file the pass cannot settle (the member cannot hash it, or it changes while hashed) is skipped for an hour. `storage conflicts --verify DIR` lists DIR and hashes every same-size duplicate in it again at once, waits for the hashes, and then lists the conflicts
9. Measured in the remote gate (`test_mounted_conflict_view_hash_budget`: two SSH members, four same-size and four different-size duplicates of 256 KiB): listing the directory schedules 8 member hashes reading 2 MiB, at most one at a time per member; before this change it was 16 hashes reading 4 MiB, up to four at a time per member, and the different-size copies split only after their hashes

**Replication:**
1. Use extended attributes for per-directory configuration
2. Select storage members using consistent hashing
3. Respect preferred member choices and speed priorities
4. Propagate via background sync workers with retry/backoff

## Status

Alpha. Do not point it at data you do not have elsewhere.

One person has used it on one setup: a laptop mounting three replicas on a
single SSH host over a home LAN, for media playback and desktop file
browsing, mostly in February and March 2026. The bugs found that way are
fixed, but the code has been refactored substantially since, and those
paths have not been re-exercised against a real remote. The automated
suite (about 290 tests, see [AGENTS.md](AGENTS.md) for the Bazel gates)
mounts real FUSE filesystems and runs real `rsync`, but every remote
member in it is a local directory flagged as remote. A separate gate that
needs Docker, `//:storage_tests_remote_gate`, runs the SSH backend, rsync
over SSH and the inotify watcher against sshd in containers, and mounts
the filesystem with two of those containers as SSH members. Nothing yet
has been run against a real host since the field use above.

Implemented:

- Local, SSH/SFTP and rsync storage members (SFTP for reads, rsync for writes); one Paramiko connection per compatible SSH identity within the mount, with a shared pool of SFTP channels
- Opt-in mount-owned OpenSSH transport shares the authenticated connection across compatible roots for SFTP, commands, rsync, and remote watches
- Directory listings fresh for `revalidate_after` and refreshed in the background after it, answering `stat` and missing names without a member round trip
- Local cache with LRU eviction, revalidated against the member on open (`revalidate_after`); streaming cold reads with background prefetch that stops when readers close early (`streaming_keep_after_close`)
- Member timestamps and stat attributes preserved on regular-file cache fills, including streaming reads. Legacy CLEAN cache entries report recovered source mtime when their recorded evidence agrees.
- Background sync workers with retry; N-way replication configured per directory through xattrs
- Conflict detection on sync, and `storage conflicts` to list and resolve conflicts (`--verify` to hash a directory's duplicates again first); a conflict view in listings that splits copies of different sizes from the listing alone and hashes equal-size copies in the background on the members, never by download, keeping hashes across remounts, recording what sync uploads and re-verifying recorded hashes slowly
- Remote inotify watchers that invalidate the cache when a member changes
- TOML mount profiles with optional display names for members; numbered member IDs remain stable when labels change
- A multithreaded FUSE loop (`fuse_threads`, off by default until field-tested), so a slow member call for one file does not hold up listings, stats and reads of others
- On a threaded mount, whole-file SSH cache copies use bulk SFTP channel capacity while directory listing keeps the interactive reserve. `bulk_capacity_wait_timeout` optionally bounds that bulk-capacity queue (off by default); an existing cold open reports `EAGAIN` on its expiry, and an interrupted native FUSE request reports `EINTR`. Single-threaded foreground copies keep their interactive class.
- An optional cap on admitted FUSE callbacks (`max_foreground_operations`, 4-128, off by default; setting it turns on `fuse_threads`). Two slots are reserved for reads, writes, fsync and flush on cached files (including an open of an already cached file), one for metadata reads (stat, listing, xattr reads, which may still ask a member) and one for everything else, such as cold opens, streaming reads of uncached files and namespace or metadata changes; the rest are shared. At the minimum cap a streaming read blocked on a slow member therefore holds the one ordinary slot, and cold opens and namespace changes wait behind it. A callback's class is fixed when it starts, so a cached open that turns out to refetch keeps its read slot until it finishes. Releasing a file (`release`, `releasedir`) never waits for a slot in Storage's gate and is not counted, though libfuse's own path locks can still hold closes, reads and stats behind a rename, unlink or rmdir of the file or a parent directory that is queued for a slot; `fsync` and `flush` (which `close()` sends, and which reports a conflict-view write refused by a member repair) are counted as demand, so a `close()` can wait for a demand slot, and one still waiting when the gate closes (unmount) fails with `EINTR`. The last close of a file unlinked while it was open is an exception: libfuse then removes its `.fuse_hidden` name with an unlink, which waits for an ordinary slot like any unlink. The cap bounds admitted callbacks only: callbacks in flight, counting exempt ones and waiters, and native threads can exceed it. A callback waiting for a slot keeps waiting when its caller is interrupted or the mount is unmounted, because one request can make several callbacks (a rename onto an open file hides that file first; mkdir and create look up what they made) and failing a later one would misreport a request whose first step already happened. So an interrupted caller, or an unmount, can wait for the queue to drain, which takes as many rounds as the cap needs and longer when a member stalls; there is no time limit. SSH channel capacity waits keep their own cancellation and `bulk_capacity_wait_timeout`. libfuse's own threads are not capped: a callback waiting for a slot still holds one.
- Cache metadata xattrs, with `storage debug rebuild-index`, `reprobe-locations` and `verify-index`
- `storage control` for a running mount, over a private socket in its cache: aggregate download status, the effective streaming settings, live streaming limits (`set`, lasting until unmount), and listing and cancelling background downloads; with `--profile` it refuses a socket that answers for another mount sharing the cache
- File recomputation
- Symbolic links: made through the mount, replicated to the members holding their target; links already on members show as links
- Transparent encryption (implemented; one test covers `storage/crypto.py`, so treat it as unverified)
- The first member rename never replaces an object the namespace did not mean to replace: only a member whose copy at the new name is recorded gets a replacing rename; any other gets a rename the member refuses if the name is taken (renameat2 `RENAME_NOREPLACE` on local members), or none. SSH and rsync members have no such operation, so a rename onto a fresh name is never made on them: it becomes an open member repair, the member keeps showing the old name, and it gets no uploads at either name until the repair is settled by hand (`storage debug member-repairs`). A directory is never moved onto an existing directory on any member, local ones included, and a member that has no source at the old name is recorded too, so those also leave repairs

Not implemented:

- Space management beyond cache eviction. Over-replication cleanup,
  defragmentation and hot/cold placement are stubs in
  `storage/spacemgmt.py`; the escalation chain in [DESIGN.md](DESIGN.md)
  describes the intent, not the code.
- Deleting member copies: an unlink through the mount removes the cached copy and the index row, but a file that has synced stays on its members and is listed again.
- Event-driven sync scheduling ([#17](https://github.com/tedks/storage/issues/17)); the sync monitor polls.
- Settling a rename a member missed: it is recorded for repair (`storage debug member-repairs`), never replayed, and the member keeps the old name until someone settles it by hand.

## Requirements

- Linux with FUSE (libfuse 2) and extended attribute support
- Python 3.11 (the Nix flake pins it; `setup.py` allows 3.7+ but that is not tested)
- SQLite3
- `rsync` and an SSH server on remote members; `inotifywait` there for change notification

## License

GNU Affero General Public License v3.0 or later. See [LICENSE](LICENSE).

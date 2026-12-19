# Storage's Nautilus bridge

On Linux, the bridge reconciles an opted-in Nautilus process's native
directory monitor with the committed Storage view. It reports added,
removed and changed children while Nautilus stays on the ordinary
`file://` URI. Each subscription belongs to one directory and one mount
generation. It also lets the user request a server refresh of the
current folder.

## Refresh from the server

Press **Ctrl+R** or **F5** three times within five seconds in the same
Nautilus tab and folder. Each press still invokes Nautilus Reload. The
third starts one Storage scan of the current folder across its members,
and Nautilus reloads that view automatically when Storage publishes. If
you switch tabs or navigate away, the scan can finish in Storage without
reloading the new view. Separate directory reads, tab openings, monitor
events and the automatic reload do not count toward the gesture.
Overlapping requests for the same folder share its active scan. A new
gesture after completion starts another scan.
The bridge observes the existing GTK Reload action, which is registered
on the window in Nautilus 46.4 and on each tab in Nautilus 50.2.2. Both
versions have been exercised with isolated Nautilus sessions.

`readdir_ttl` controls ordinary listing freshness and `revalidate_after`
controls ordinary checks of clean cached files on open. The gesture
bypasses the listing window for the current folder and makes its
immediate cached children eligible for the normal new-open revalidation.
The refreshed directory view ages from publication. Attribute evidence
keeps its original observation time.
For example, if the server reports a different size or mtime for a clean
cached file, the next open can fetch its updated bytes. Until then,
Storage continues to report the attributes of the cached bytes. The scan
leaves existing file contents and subdirectories alone and performs no
checksum scan.

The scan keeps the last known names from a member that fails to answer.
It publishes successful members' additions, removals and listing
attributes alongside that retained evidence and the local cache overlay.
If every member fails, the view keeps its existing listing. Local dirty
files and cached files with missing member copies stay available under
Storage's existing cache policy.

## Enable the bridge

1. Build against the host Nautilus's GIO and JSON-GLib development
   packages. On Ubuntu these are `libglib2.0-dev` and `libjson-glib-dev`.
   From the Storage worktree, run
   `nix develop --command bazel build //desktop:nautilus_bridge`.
   The library is `bazel-bin/desktop/libstorage-nautilus.so`.
2. Set `progressive_listings = true` and `negative_timeout = 0` in the
   Storage mount profile. Launch Storage with
   `STORAGE_EXPERIMENTAL_DESKTOP_ADDITIONS=1` and wait for its
   control socket. Run Storage and Nautilus as the same user.
3. Start a fresh Nautilus process. Set `STORAGE_NAUTILUS_MOUNT` to the
   canonical absolute mount path, `STORAGE_NAUTILUS_SOCKET` to the
   absolute path to `.storage.control.sock` in its cache, and
   prepend the library's literal absolute path to `LD_PRELOAD` for that invocation.
   The launcher can export these variables and then exec Nautilus directly.
   Nautilus normally reuses a running instance for new windows. See
   [the isolated acceptance test](acceptance/README.md) to try this in a
   private desktop session.

The shim initializes inside the native executable named `nautilus`.
It saves the mount and socket settings in memory and removes them from
the environment. It also removes its own `LD_PRELOAD` entries before
Nautilus launches applications, preserving other entries in their
original order. Scope the variables to the dedicated launch command.

The mount and virtual directory paths each support up to 768 native
bytes. The native tracer requires Linux 6.8 or newer for
`STATX_MNT_ID_UNIQUE`. Path checks use `openat2` and exclude symlinks and
nested mounts. The adapter captures the unique mount ID and directory
inode with cached path resolution before constructing the GIO monitor.
A subdirectory needing FUSE dentry revalidation uses ordinary GIO
monitoring. Explicit server refresh captures the same identity at its
gesture and verifies it before replaying Reload.

The worker verifies the peer's mount and time namespaces and matches the
socket's generation to a read-only virtual attribute of the current FUSE
root. Procfs must report PIDs from the client's active PID namespace.
A socket left running after a remount cannot establish interest for a
different mounted instance. The worker checks the directory and mount
generation after the reply. The owning context checks cached mount and
directory identity before each notification, including when an earlier
notification handler changes the directory. If it loses that evidence
the native GIO monitor continues on its own. The UID-checked socket
reports snapshot revisions, and the bridge compares a new committed
view with the last one it received. Skipped revisions coalesce into the latest view. Under
temporary socket failure the monitor keeps its last view and continues
polling. A different mount instance requires a new monitor.
The first snapshot includes recent removals so a row enumerated before
the bridge attached can disappear. If the removal history is evicted
or overflows after attachment, ordinary Reload can establish a new view.

The bridge polls about every 500 ms with one request per monitor and up to
16 monitors per process. Reconciliation accepts up to 8,192 entries
per directory. Above that limit the subscription reports degraded
delivery and can recover when the directory comes back within the bound.
Metadata changes in a directory snapshot do not fetch replacement file
bytes. A cached file's published size follows the local generation.

Run the synthetic native identity and clock probe with
`nix develop --command bazel run //desktop:mount_identity_probe`.

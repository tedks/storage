# Storage's Nautilus bridge

On Linux, this bridge can deliver names added by a later member of an
ongoing Storage directory listing to the ordinary native directory
monitor of an opted-in Nautilus process. A client stays on the
`file://` URI and uses normal Storage operations to resolve the new entry.
The bridge targets one mount and the exact monitor that registered for
the directory. It also lets the user request a server refresh of the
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
bytes. The UID-checked socket uses a mount generation and a bounded
journal of up to 128 additions. A monitor polls at roughly 500 ms
intervals, with at most one query outstanding and a maximum of 16
monitors in the process. Linux path checks require `openat2` and
`statx` mount IDs and exclude symlinks and nested mounts.

A delivery gap, invalidated or superseding snapshot, socket failure, or
mount identity change stops the affected subscription and logs a
warning. One later member adding more than 128 names can cause a gap.
Nautilus keeps the rows already on screen. Use Reload to enumerate the
current view, or navigate away and reopen it to attach a new monitor.
The monitor covers additions by late members in the same progressive
scan. Use the explicit gesture for changes after a completed scan. The
worker checks the mount identity before handing off an event. A remount
that races the handoff is outside this qualification.

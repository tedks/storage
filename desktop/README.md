# Experimental Nautilus late additions

On Linux, this bridge can deliver names added by a later member of an
ongoing Storage directory listing to the ordinary native directory
monitor of an opted-in Nautilus process. A client stays on the
`file://` URI and uses normal Storage operations to resolve the new entry.
The bridge targets one mount and the exact monitor that registered for
the directory.

## Run the experiment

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
monitors in the process. The native tracer requires Linux 6.8 or newer
for `STATX_MNT_ID_UNIQUE`. Path checks use `openat2` and exclude symlinks
and nested mounts. The adapter captures the unique mount ID and directory
inode with cached path resolution before constructing the GIO monitor.
A subdirectory whose FUSE dentry needs revalidation uses ordinary GIO
monitoring. The bridge also leaves GIO in charge whenever it cannot
establish the baseline identity.
The worker matches the socket's generation to a read-only virtual
attribute of the current FUSE root and verifies the peer's mount and time
namespaces. A socket left running after a remount cannot establish
interest for a different mounted instance. The time namespace check
keeps the attachment marker comparable with the server's publication times.
The bridge needs a procfs mount that reports PIDs in the client's active PID
namespace so it can resolve the socket peer.

A delivery gap, invalidated or superseding snapshot, socket failure, or
mount or directory identity change stops the affected subscription and logs a
warning. One later member adding more than 128 names can cause a gap.
Nautilus keeps the rows already on screen. Use Reload to enumerate the
current view, or navigate away and reopen it to attach a new monitor.
The tracer covers additions by late members in the
same progressive scan. Removal, replacement, metadata changes, refresh
of an already complete listing, and automatic reconciliation are
follow-up work. After a socket reply, the worker rechecks the mount and
directory identities before handing off the batch. The owning context
checks the cached identities again before each GIO notification. If it
cannot confirm them, the subscription stops and ordinary GIO monitoring
continues.

Run the synthetic native identity and clock probe with
`nix develop --command bazel run //desktop:mount_identity_probe`.

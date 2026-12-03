# Verify Storage in real Nautilus windows

## Explicit server refresh

`refresh_rows` uses a fresh Nautilus process, private Xvfb and D-Bus,
and a disposable two-member FUSE mount. It sends actual Ctrl+R keystrokes
and reads the current window through AT-SPI. With both freshness windows
set to a day, it verifies that ordinary directory reads and Reloads
spread across tabs never request a server scan. Three Reloads in one tab
cause one list per member. The test forwards monitor polls during normal
browsing, then holds each scan reply and filters out monitor updates so
the completion reload must show the addition,
removal and changed size. A held reader keeps the old bytes. After
release, new opens see both the larger replacement and the same-size
replacement with a different mtime. Two further keys check that the
automatic reload did not count toward another gesture. After those keys expire, three F5
presses in a newly opened tab publish a healthy member's addition and
retain an offline member's row. Passing `--test_arg=--nix-bash="$BASH"`
inside the Nix shell also exercises native and Nix Bash file activation
from the refreshed view.

The test also needs `xwininfo` and `libXtst` to drive the private
display. Build the bridge and run the test from the worktree.

```sh
nix develop --command bazel build //desktop:nautilus_bridge
nix develop --command bazel test //desktop/acceptance:refresh_rows \
  --nocache_test_results --test_output=errors \
  --test_arg=--library="$PWD/bazel-bin/desktop/libstorage-nautilus.so" \
  --test_arg=--xvfb="$(command -v Xvfb)"
```

## Progressive additions

This opt-in Linux test opens two windows in a fresh Nautilus process under a private X display, D-Bus session and home directory. It serves two temporary Storage members and holds one listing until the first row appears. It then opens another location, releases the member, confirms a separate client can enumerate the late child and checks both original windows through AT-SPI. The test repeats with the adapter enabled. With the adapter disabled the late row must stay absent during the observation window. With it enabled the fixture then tests a removal and a batch larger than the original 128-event window, without reloading or changing the open directory.

The host needs Nautilus with AT-SPI support, system Python with PyGObject, Xvfb and the usual FUSE test dependencies. Build the native bridge against the installed desktop ABI. From this checkout, with Xvfb on PATH or with an explicit absolute path:

```sh
nix develop --command bazel build //desktop:nautilus_bridge
nix develop --command bazel test //desktop/acceptance:visible_rows \
  --nocache_test_results --test_output=errors \
  --test_arg=--library="$PWD/bazel-bin/desktop/libstorage-nautilus.so" \
  --test_arg=--xvfb="$(command -v Xvfb)"
```

Use `--test_arg=--control-only` in place of the library argument to run the unmodified desktop baseline alone. The fixture runs with a threaded FUSE loop, progressive listings and a zero negative-entry timeout. It primes a negative lookup before adding the late child to the slow backing filesystem. It never requires an existing mount or a desktop session.

Run the GIO lifecycle check without Xvfb or AT-SPI:

```sh
nix develop --command bazel test //desktop/acceptance:monitor_lifecycle \
  --nocache_test_results --test_output=errors \
  --test_arg=--library="$PWD/bazel-bin/desktop/libstorage-nautilus.so"
```

The lifecycle test observes a late addition, a removal and an attribute
change on a private GLib main context. It also checks that a cancelled
monitor and another executable that inherited the preload get no bridge
events.
The opted-in probe checks that bridge aliases, including literal dollar
signs in filenames, are removed from `LD_PRELOAD`. It also checks that
the caller list survives byte for byte, including loader substitutions.

## Verify Nautilus application launches

`child_preloads` uses the same private desktop and synthetic mount. It registers
two file associations, selects each file through the private Nautilus
FileManager1 interface, and opens it with Return on the private X display.
When the file row lacks keyboard focus, a single click on its name cell moves
focus before Return. The Nautilus 50.2.2 double-click timed out on both the
staged baseline and the integration candidate.

A Nix Bash and a system Bash record which preloads they received and loaded. The test
checks that two caller preloads survive in order, including one with the
bridge's basename, and that the bridge and its mount settings stay out of
the child environment. It repeats the directory update checks in the same
opted-in Nautilus process.

With `update-desktop-database`, `xwininfo`, `libXtst` and Xvfb available, run:

```sh
nix develop --command bazel build //desktop:nautilus_bridge
nix develop --command bash -c '
  bazel test //desktop/acceptance:child_preloads \
    --nocache_test_results --test_output=errors \
    --test_arg=--library="$PWD/bazel-bin/desktop/libstorage-nautilus.so" \
    --test_arg=--xvfb="$(command -v Xvfb)" --test_arg=--nix-bash="$BASH"
'
```

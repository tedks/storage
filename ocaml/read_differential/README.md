# Checking the local read slice

`storage_read` is a standalone probe for **healthy, disposable, immutable local
directories**. Supply one to 128 distinct, existing replica roots in member
order. Use only regular files and directories. Keep the tree unchanged for
the whole invocation. Component checks and file opens are separate operations,
so this probe cannot confine reads in a tree another process can change.

```text
storage_read list PATH ROOT...
storage_read stat PATH ROOT...
storage_read cat PATH ROOT...
storage_read read PATH OFFSET COUNT ROOT...
```

- PATH is absolute within the virtual filesystem. Each ROOT is an absolute
  host directory. Each argument naming a path is limited to 4095 bytes.
  Parent components (`..`) and symlink traversal are refused.
- `list` emits sorted filename bytes, each followed by a NUL. Overlapping
  directories merge. Listings omit synthetic dots and internal Storage
  artifacts. A missing path or a regular file yields an empty listing,
  matching a direct unmounted `StorageFS.readdir` call.
- `stat` prints a single line with the kind (`file` or `directory`),
  four octal permission digits, decimal byte size and modification time
  in seconds since the Unix epoch, separated by spaces. The timestamp
  uses 17 significant digits of floating-point precision. For a merged
  directory, all fields come from the first member holding that directory.
  These are local member attributes, before any mount or cache policy.
  The displayed modification time cannot recover nanosecond precision. For example, at one nanosecond
  before Unix second 1700000001, Python rounds up to that second and
  OCaml 5.3 reports 1700000000.9999998. The tests pin this difference.
  Do not use the displayed time as a file identity or version token.
- `cat` streams the entire file from a single open descriptor in chunks
  of at most 64 KiB. It stops at the size observed on open. On premature
  EOF it reports `EIO`. Discard any output if the command fails, since an
  earlier chunk may already have reached stdout.
- `read` emits up to COUNT bytes from OFFSET with no framing. EOF and a
  zero count yield empty output on a readable file. Both numbers take
  one to 19 ASCII decimal digits. OFFSET fits a nonnegative signed 64-bit
  integer and COUNT is at most 16 MiB (16777216 bytes).
- Success exits 0. Invalid arguments print usage on stderr and exit 2.
  Filesystem errors print a diagnostic on stderr and exit 1. A missing
  read reports `ENOENT`, a directory read reports `EISDIR`, and a read
  below a regular file reports `ENOTDIR`. Diagnostics omit paths to
  keep filenames private.
- Multiple holders of a regular file or a file/directory collision cause
  `EEXIST` at the requested name or among a listing's visible children.
  Lookup checks ancestors as well. A missing replica root or an inconclusive
  stat fails the operation, even if another member answers. Repeating
  a root can therefore yield `EEXIST` for a single file. The probe has
  no index, verified checksums or conflict views. It sorts bytes, so comparisons with Python's text
  order assume UTF-8 names.

The standard-library executable assumes successful directory reads after open.
The pinned OCaml runtime can treat a mid-scan I/O failure as EOF, omitting
entries or concealing a collision. Do not rely on these listings to confirm
absence on fallible storage.

## Checked directory reads on Linux

For the same command set with error-aware directory iteration, build
the separate Linux executable with the matching OCaml C headers.

```sh
nix develop .#ocaml --command bazel build --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_read:storage_read_checked
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/read_differential:checked_read_parity_test \
  //ocaml/read_differential:directory_error_test
```

The checked executable uses the Linux glibc `readdir64` interface. It checks
errno before treating a null result as EOF. A read failure aborts the listing
before it emits names. The error test links a test-only wrapper that fails
after a real entry. This variant still requires a controlled immutable tree.
The original executable has no C stub and retains the limitation above.

## Tests

From the repository root, build and compare the native program in one step.
Bazel tracks the binary as a test input. See [the build notes](../BUILDING.md)
for the individual OCaml unit tests.

```sh
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/read_differential:local_read_parity_test
```

Run the Python characterization independently. For the differential, supply
the absolute path of the separately built native executable. Disable test
result reuse because Bazel cannot track changes to that external file.

```sh
nix develop --command bazel test //ocaml/read_differential:read_characterization_test
nix develop --command bazel test //ocaml/read_differential:read_differential_test \
  --nocache_test_results --test_arg=--ocaml-binary=/absolute/path/to/storage_read
```

Both tests require Linux, libfuse 2 for Python imports, and a temporary
filesystem suitable for the Storage cache. Neither mounts FUSE. Each test
creates its members, cache and SQLite index under TEST_TMPDIR, with sync and
watchers off. The fixtures check `StorageFS.readdir` and
`StorageFS.open/read/release` against known names and bytes, then compare
the executable's exact stdout, stderr and exit status. Expected metadata
comes from `LocalBackend.stat`, except for the explicit rollover difference.
The fractional tests skip on filesystems that round their input nanoseconds.
The directory-read error comes from
`LocalBackend.read_file` directly. The standalone CLI contract checks cover
ambiguous replicas, symlink traversal, missing roots, extreme EOF, reads
beneath regular files, large streams, output failures and syntax errors.
Those checks do not establish Python parity.

# Building the OCaml programs

From the repository root on Linux, use the OCaml development shell and
pass its tool path to Bazel.

```bash
nix develop .#ocaml --command bazel build --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_read:storage_read
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_read:tests
```

The first command builds `bazel-bin/ocaml/storage_read/storage_read`.
The second runs `local_replica_test`, `replica_union_test` and
`read_cli_test`. Each test can also be selected by name in the same
package. The filesystem tests use Bazel's temporary directory.

The shell supplies the native compiler, its Unix library and linker from
the locked Nix packages. Passing `STORAGE_OCAML_PATH` includes the tool
paths in Bazel's action key. Builds and tests run locally. The targets
are marked `manual`, so `//...` and the existing gates need no OCaml
installation. The default gates also exclude the Python characterization.
Run the [read comparison](read_differential/README.md#tests) separately.

Keep the flat source lists in dependency order with each interface
before its implementation and the entry point last. Each compilation
uses a fresh directory for intermediate files.

## Standalone `storage info`

The same shell builds the info executable and runs its unit tests
independently of the read modules.

```bash
nix develop .#ocaml --command bazel build --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_info:storage_info
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_info:storage_info_test
```

To compare the native build with the Python CLI on temporary fixtures,
use a filesystem with user xattrs.

```bash
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/differential:local_info_parity_test
```

## Isolated Linux read-only mount

This experiment serves disposable local members with the OCaml read path.
The tested target is Linux x86-64 with the locked OCaml 5.3 and libfuse 2
headers and libraries. Run the tests as an unprivileged user with access
to /dev/fuse and a working host fusermount helper. Permission failure
tests depend on the user being subject to ordinary file mode checks. The extra
Bazel tests include an actual mount in a private fixture directory.

```bash
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  --action_env=STORAGE_FUSE2 --test_env=PATH \
  //ocaml/storage_read:mount_ops_test //ocaml/read_differential:mount_test
nix develop .#ocaml --command bazel build --action_env=STORAGE_OCAML_PATH \
  --action_env=STORAGE_FUSE2 //ocaml/storage_read:storage_mount
```

For a manual probe, use two terminals. In the first, create a fresh
fixture and keep the server in the foreground.

```bash
base=$(mktemp -d) || exit 1
mkdir "$base"/{view,left,right} || exit 1
printf 'abcdef' >"$base/right/example"
printf 'Use this directory in the other terminal: %s\n' "$base/view"
bazel-bin/ocaml/storage_read/storage_mount "$base/view" "$base/left" "$base/right"
```

In the second, set VIEW to the absolute view directory printed above.
After the mount appears, list it, read a slice, then unmount it.

```bash
ls -l "$VIEW"
dd if="$VIEW/example" bs=1 skip=2 count=3 status=none
fusermount -u "$VIEW"
```

Expect `cde` and a clean exit in the first terminal. The disposable
directories remain for inspection.

### Contract

* Use trusted, separate, absolute directory trees. Keep all parents stable.
  Only atomic replacement of regular files is supported during reads.
  Do not supply live Storage members, cache directories, symlinks, bind
  aliases, nested mounts or trees that other users can modify. Startup
  checks reject nonempty mountpoints and lexical overlap. The server
  performs separate component checks and opens.
* Listings combine directories in member order and omit internal names.
  A failed scan produces an error instead of a partial directory. A
  conflicting non-directory produces EEXIST.
  Each open directory keeps the same snapshot across rewinds. Directory
  link counts are reported as unknown (1). Timestamps come from native
  stat and fstat with integer nanoseconds. Directory metadata comes
  from the first holder. Access follows the mounting user and kernel mode
  checks. The mount is read-only. Both path and descriptor attributes
  strip set-ID bits on regular files. The root repair directory and
  its descendants return ENOENT even on direct lookup.
* Each successful open pins its descriptor until release. Read and pread
  use that descriptor even after another opener sees an atomic replacement.
  This contract excludes mmap, in-place edits, and per-handle kernel
  metadata caching. The server uses direct I/O and serial callbacks.
* Only local members are supported. No caching, writes, replication,
  repair, network backends, or desktop notifications are enabled.

### Disposable write exercise

The default command above stays read-only. For a separate, single-user
exercise, run the following in the foreground as an unprivileged user.

```sh
base=$(mktemp -d) || exit 1
mkdir -m 700 "$base/view" "$base/scratch" || exit 1
echo "$base"
bazel-bin/ocaml/storage_read/storage_mount --scratch "$base/view" "$base/scratch"
```

From another terminal set `base` to the printed directory. Try
`printf abc > "$base/view/example"`, append with `printf d >> "$base/view/example"`,
then run `fusermount -u "$base/view"`. The bytes remain in
`"$base/scratch/example"`. Use a fresh empty directory for another run.

This mode accepts one empty, owned 0700 backing directory. Keep it private
and exclusively under this process's control for its lifetime, with stable
trusted ancestors and no aliases or other mounts. Identity checks catch a
changed leaf on writable reopen but cannot prevent concurrent namespace
changes or inode number reuse. Only create regular files directly in the
root. Internal names are refused and create permissions are limited to
owner read/write. Supported operations include read, positional write,
append, truncate, file fsync and reopen. Direct writes affect the backing
file immediately. There is no directory durability guarantee, rename,
unlink, replication, cache or recovery protocol. This is a disposable
local test mode only.

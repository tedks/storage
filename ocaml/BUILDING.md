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

To compare this build with the Python CLI on temporary fixtures, run
the following after the build. The comparison requires user xattrs.

```bash
nix develop --command bazel test //ocaml/differential:info_differential_test \
  --test_arg=--ocaml-binary="$(realpath bazel-bin/ocaml/storage_info/storage_info)" \
  --nocache_test_results
```

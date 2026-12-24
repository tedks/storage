load("@rules_python//python:defs.bzl", "py_library", "py_test")

py_library(
    name = "read_fixture",
    srcs = ["read_fixture.py"],
    deps = [
        "//storage:storage_lib",
        "//storage/backends:storage_backends",
    ],
)

py_test(
    name = "read_characterization_test",
    srcs = ["read_characterization_test.py"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = ["no-remote"],
    deps = [":read_fixture"],
)

# Supply the separately built executable with --test_arg=--ocaml-binary=/abs/path.
py_test(
    name = "read_differential_test",
    srcs = ["read_differential_test.py"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = [
        "manual",
        "no-remote",
    ],
    deps = [":read_fixture"],
)

# Declare the binary as a test input so changing OCaml sources reruns the comparison.
py_test(
    name = "local_read_parity_test",
    srcs = ["read_differential_test.py"],
    args = ["--ocaml-binary=$(rootpath //ocaml/storage_read:storage_read)"],
    data = ["//ocaml/storage_read:storage_read"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    main = "read_differential_test.py",
    tags = [
        "manual",
        "no-remote",
    ],
    deps = [":read_fixture"],
)

py_test(
    name = "checked_read_parity_test",
    srcs = ["read_differential_test.py"],
    args = ["--ocaml-binary=$(rootpath //ocaml/storage_read:storage_read_checked)"],
    data = ["//ocaml/storage_read:storage_read_checked"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    main = "read_differential_test.py",
    tags = [
        "manual",
        "no-remote",
    ],
    deps = [":read_fixture"],
)

py_test(
    name = "directory_error_test",
    srcs = ["directory_error_test.py"],
    args = ["$(rootpath //ocaml/storage_read:failing_listing)"],
    data = ["//ocaml/storage_read:failing_listing"],
    legacy_create_init = 0,
    tags = ["manual", "no-remote"],
)

py_test(
    name = "mount_test",
    srcs = ["mount_test.py"],
    args = [
        "$(rootpath //ocaml/storage_read:storage_mount)",
        "$(rootpath //ocaml/storage_read:failing_mount)",
    ],
    data = [
        "//ocaml/storage_read:storage_mount",
        "//ocaml/storage_read:failing_mount",
    ],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = ["local", "manual", "no-remote"],
    deps = [":read_fixture"],
)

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

load("@rules_python//python:defs.bzl", "py_binary", "py_library", "py_test")

package(default_visibility = ["//visibility:public"])

# The decoder adapter: the Python xattr/YAML decoder behind a wire format.
py_library(
    name = "decoder",
    srcs = ["xattr_yaml_decoder.py"],
    deps = ["//storage:storage_core"],
)

py_library(
    name = "harness",
    srcs = [
        "cases.py",
        "harness.py",
    ],
    data = ["golden.json"],
    deps = [
        ":decoder",
        "//:storage_lib",
    ],
)

# Pure: encodes values in memory and never opens a file.
py_test(
    name = "xattr_yaml_decoder_test",
    srcs = ["xattr_yaml_decoder_test.py"],
    legacy_create_init = 0,
    deps = [":decoder"],
)

# legacy_create_init = 0: `ocaml.differential` is a namespace package; nothing
# here relies on rules_python inventing __init__.py files.
py_binary(
    name = "characterize",
    srcs = ["characterize.py"],
    legacy_create_init = 0,
    deps = [":harness"],
)

# Sets and reads user xattrs on its own temporary files, like the other
# xattr suites: never remotely executed or cached.
py_test(
    name = "info_characterization_test",
    srcs = ["info_characterization_test.py"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = ["no-remote"],
    deps = [":harness"],
)

# Needs the OCaml executable, which this tree cannot build: no OCaml
# toolchain is declared here. Build it elsewhere and name it:
#   --test_arg=--ocaml-binary=/absolute/path/to/storage_info
# manual, so that //... does not run it without one.
py_test(
    name = "info_differential_test",
    srcs = ["info_differential_test.py"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = [
        "manual",
        "no-remote",
    ],
    deps = [
        ":harness",
        "@pypi//click",
    ],
)

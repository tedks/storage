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

# Optional comparison with an externally built binary. Disable result reuse.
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

# The local comparison includes the exact native binary in the action key.
py_test(
    name = "local_info_parity_test",
    srcs = ["info_differential_test.py"],
    args = ["--ocaml-binary=$(rootpath //ocaml/storage_info:storage_info)"],
    data = ["//ocaml/storage_info:storage_info"],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    main = "info_differential_test.py",
    tags = [
        "manual",
        "no-remote",
    ],
    deps = [
        ":harness",
        "@pypi//click",
    ],
)

py_binary(
    name = "storage_info_decoder",
    srcs = ["xattr_yaml_decoder.py"],
    legacy_create_init = 0,
    main = "xattr_yaml_decoder.py",
    tags = ["manual", "no-remote"],
    deps = ["//storage:storage_core"],
)

py_test(
    name = "info_launch_test",
    srcs = ["info_launch_test.py"],
    args = [
        "$(rootpath //ocaml/storage_info:storage_info)",
        "$(rootpath :storage_info_decoder)",
    ],
    data = [
        ":storage_info_decoder",
        "//ocaml/storage_info:storage_info",
    ],
    env_inherit = ["FUSE_LIBRARY_PATH"],
    legacy_create_init = 0,
    tags = ["manual", "no-remote"],
)

load("//ocaml:compile.bzl", "compile_program")

READ_MODULES = [
    "local_replica.ml",
    "replica_union.ml",
    "read_cli.ml",
]

compile_program(
    name = "storage_read",
    srcs = READ_MODULES + ["storage_read.ml"],
)

compile_program(
    name = "local_replica_test",
    srcs = [
        "local_replica.ml",
        "local_replica_test.ml",
    ],
    test = True,
)

compile_program(
    name = "replica_union_test",
    srcs = [
        "replica_union.ml",
        "replica_union_test.ml",
    ],
    test = True,
)

compile_program(
    name = "read_cli_test",
    srcs = READ_MODULES + ["read_cli_test.ml"],
    test = True,
)

test_suite(
    name = "tests",
    tags = ["manual"],
    tests = [
        ":local_replica_test",
        ":read_cli_test",
        ":replica_union_test",
    ],
)

compile_program(
    name = "storage_read_checked",
    srcs = READ_MODULES + [
        "checked_dir.c",
        "storage_read_checked.ml",
    ],
)

compile_program(
    name = "failing_listing",
    srcs = READ_MODULES + [
        "inject_readdir_error.c",
        "checked_dir.c",
        "storage_read_checked.ml",
    ],
    linkopts = ["-ccopt", "-Wl,--wrap=readdir64"],
    test_binary = True,
)

MOUNT_MODULES = [
    "local_replica.ml",
    "replica_union.ml",
    "checked_dir.c",
    "native_metadata.c",
    "mount_stat.ml",
    "mount_ops.ml",
]

compile_program(
    name = "mount_ops_test",
    srcs = MOUNT_MODULES + ["mount_ops_test.ml"],
    test = True,
)

MOUNT_FLAGS = [
    "-ccopt", "-D_FILE_OFFSET_BITS=64",
    "-ccopt", "-I$${STORAGE_FUSE2:?}/include/fuse",
    "-ccopt", "-I$$STORAGE_FUSE2/include",
    "-cclib", "-L$${STORAGE_FUSE2:?}/lib",
    "-cclib", "-Wl,-rpath,$$STORAGE_FUSE2/lib",
    "-cclib", "-lfuse",
    "-cclib", "-lpthread",
]

compile_program(
    name = "storage_mount",
    srcs = MOUNT_MODULES + ["mount_bridge.c", "storage_mount.ml"],
    linkopts = MOUNT_FLAGS,
)

compile_program(
    name = "failing_mount",
    srcs = MOUNT_MODULES + [
        "inject_readdir_error.c",
        "mount_bridge.c",
        "storage_mount.ml",
    ],
    linkopts = MOUNT_FLAGS + ["-ccopt", "-Wl,--wrap=readdir64"],
    test_binary = True,
)

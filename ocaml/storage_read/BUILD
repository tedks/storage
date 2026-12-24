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
    name = "failing_listing",
    srcs = READ_MODULES + [
        "inject_readdir_error.c",
        "storage_read.ml",
    ],
    linkopts = ["-ccopt", "-Wl,--wrap=readdir64"],
    test_binary = True,
)

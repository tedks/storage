load("//ocaml:compile.bzl", "compile_program")

package(default_visibility = ["//visibility:public"])

# Compile and link in dependency order. Keep the individual source labels
# available to consumers that supply their own build.
INFO_MODULES = [
    "replica_count.ml",
    "py_value.mli",
    "py_value.ml",
    "lexical_path.mli",
    "lexical_path.ml",
    "command_line.mli",
    "command_line.ml",
    "decoder_wire.mli",
    "decoder_wire.ml",
    "file_config.mli",
    "file_config.ml",
    "storage_info.mli",
    "storage_info.ml",
]

exports_files(INFO_MODULES + [
    "storage_info_main.ml",
    "storage_info_test.ml",
])

compile_program(
    name = "storage_info",
    srcs = INFO_MODULES + ["storage_info_main.ml"],
)

compile_program(
    name = "storage_info_test",
    srcs = INFO_MODULES + ["storage_info_test.ml"],
    test = True,
)

"""Local builds of small, flat OCaml programs with the Nix compiler."""

load("@bazel_skylib//rules:native_binary.bzl", "native_binary", "native_test")

def compile_program(name, srcs, test = False, test_binary = False, linkopts = []):
    """Compile OCaml sources and optional C stubs in dependency order.

    Keep the entry point last. test creates a runnable test, while
    test_binary creates a test-only binary for another test to launch.
    linkopts takes literal ocamlopt arguments, including any -ccopt flags.
    """
    tags = ["manual", "no-remote"]

    # ocamlopt writes intermediate files beside its inputs. Give each action
    # its own copies, even when the sandbox is disabled.
    native.genrule(
        name = name + "_compile",
        srcs = srcs,
        outs = [name + ".bin"],
        executable = True,
        tags = tags,
        testonly = test or test_binary,
        cmd = """
            export PATH="$${STORAGE_OCAML_PATH:?Use nix develop .#ocaml and --action_env=STORAGE_OCAML_PATH}"
            out="$$PWD/$@"
            work=$$(mktemp -d "$$PWD/$(@D)/ocaml.XXXXXXXX")
            trap 'rm -rf -- "$$work"' EXIT
            cp $(SRCS) "$$work/"
            cd "$$work"
            ocamlopt -I +unix unix.cmxa -o "$$out" """ + " ".join(srcs + linkopts),
    )

    if test:
        native_test(
            name = name,
            src = ":" + name + "_compile",
            size = "small",
            tags = tags,
        )
    else:
        native_binary(
            name = name,
            src = ":" + name + "_compile",
            out = name,
            testonly = test_binary,
            tags = tags,
            visibility = ["//visibility:public"],
        )

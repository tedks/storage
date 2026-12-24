"""Compare the OCaml `storage info` slice with the Python CLI, case by case.

    bazel test //ocaml/differential:info_differential_test \\
        --test_arg=--ocaml-binary=/absolute/path/to/storage_info

This tree declares no OCaml toolchain, so the slice is built elsewhere and
named here by absolute path. Both implementations run in the same fixture
with the same arguments and environment; the slice reads configs through
the decoder adapter (xattr_yaml_decoder.py). What must agree, per case, is
set by the case's `expect` (see cases.py).
"""

import argparse
import hashlib
import itertools
import json
import os
import shlex
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

from click.testing import CliRunner

from storage.cli import main as storage_cli
from storage.file_config import get_inherited_config

from ocaml.differential.cases import BASE, CASES, Case
from ocaml.differential.harness import (
    EXIT_DECODER, EXIT_OUTPUT, EXIT_UNIMPLEMENTED, OCAML_PREFIX, Fixture, Result, differential_problems,
    require_user_xattrs, run_ocaml, run_python, scratch_parent, skip_reason, write_decoder_launcher,
    write_launcher,
)

OCAML_BINARY = None

PLAIN = Case("plain", ("t/a/b/f",), BASE)


def slice_line(text: str) -> bytes:
    return (OCAML_PREFIX + text + "\n").encode("utf-8")


# The letters of --help, one that is not among them, and one that is not ASCII.
NEAR_HELP_ALPHABET = "-helpx\u00e9"


def edits(word: str) -> set:
    """`word` with one character dropped, swapped with the next, or replaced or added from the alphabet."""
    splits = [(word[:at], word[at:]) for at in range(len(word) + 1)]
    return {
        *(head + tail[1:] for head, tail in splits if tail),
        *(head + tail[1] + tail[0] + tail[2:] for head, tail in splits if len(tail) > 1),
        *(head + letter + tail[1:] for head, tail in splits if tail for letter in NEAR_HELP_ALPHABET),
        *(head + letter + tail for head, tail in splits for letter in NEAR_HELP_ALPHABET),
    }


def option_names_near_help() -> list:
    """Long option names on both sides of difflib's cutoff against --help, in a fixed order.

    Three sets: what one or two edits make of --help with the letters of
    NEAR_HELP_ALPHABET; "--" and up to four of the letters "-helpx"; and
    "help" with up to ten "x" before and after it. Only names that still
    begin with "--" are kept, the others not being long options. difflib
    compares characters for equality and nothing else, so one letter that
    is not in --help stands for all of them.
    """
    near = {"--help"}
    for _ in range(2):
        near |= {changed for word in near for changed in edits(word)}
    short = {"--" + "".join(tail) for size in range(1, 5) for tail in itertools.product("-helpx", repeat=size)}
    padded = {"--" + "x" * before + "help" + "x" * after for before in range(11) for after in range(11)}
    return sorted(name for name in near | short | padded if name.startswith("--") and len(name) > 2)


def python_lookups(path: str) -> list:
    """The paths get_inherited_config reads for `path`, in order, reading none of them."""
    asked = []
    with mock.patch("storage.file_config.get_file_config", side_effect=lambda current: asked.append(str(current))):
        get_inherited_config(Path(path))
    return asked


class InfoDifferential(unittest.TestCase):
    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.scratch = tempfile.TemporaryDirectory(prefix="differential-", dir=scratch_parent())
        cls.parent = cls.scratch.name
        require_user_xattrs(cls.parent)
        cls.decoder = write_decoder_launcher(cls.parent)

    @classmethod
    def tearDownClass(cls):
        cls.scratch.cleanup()

    def launcher(self, name: str, body: str) -> str:
        return write_launcher(os.path.join(self.parent, name), body)

    def test_every_case(self):
        report = []
        for case in CASES:
            with self.subTest(case=case.name):
                # Stays "error" if the fixture or a runner raises below.
                entry = {"case": case.name, "expect": case.expect, "verdict": "error"}
                report.append(entry)
                reason = skip_reason(case)
                if reason is not None:
                    entry["verdict"] = f"skipped: {reason}"
                    self.skipTest(reason)
                with Fixture(case, self.parent) as fixture:
                    python = run_python(["info", *case.argv], fixture.cwd)
                    ocaml = run_ocaml(OCAML_BINARY, list(case.argv), fixture.cwd, self.decoder)
                problems = differential_problems(case, python, ocaml)
                entry["python_exit"] = python.exit
                entry["ocaml_exit"] = ocaml.exit
                entry["verdict"] = "ok" if not problems else "MISMATCH"
                self.assertEqual(problems, [])
        verdicts = Counter((entry["expect"], entry["verdict"]) for entry in report)
        for (expect, verdict), count in sorted(verdicts.items()):
            print(f"info-differential {expect}: {count} {verdict}")
        outputs = os.environ.get("TEST_UNDECLARED_OUTPUTS_DIR")
        if outputs:
            with open(os.path.join(outputs, "info-differential.json"), "w", encoding="utf-8") as handle:
                json.dump(report, handle, indent=2)
                handle.write("\n")

    def test_option_names_near_help(self):
        """The slice suggests --help for exactly the option names click does.

        click asks difflib whether an unknown --name is close to --help;
        the slice carries its own version of that comparison. The cases
        pin a dozen names. This compares every name that
        option_names_near_help lists, --help itself among them.

        Python's side runs here in process, through click's test runner
        and the real command group: a new interpreter per name would take
        minutes. Three names are also run as the installed command is, to
        show that the two ways agree.
        """
        runner = CliRunner()

        def in_process(name: str) -> Result:
            done = runner.invoke(storage_cli, ["info", name], prog_name="storage")
            return Result(done.exit_code, done.stdout_bytes, done.stderr_bytes)

        for name in ("--help", "--hel", "--hxx"):
            with self.subTest(installed=name):
                self.assertEqual(in_process(name), run_python(["info", name], self.parent))
        names = option_names_near_help()
        answers, different = Counter(), []
        for name in names:
            python = in_process(name)
            ocaml = run_ocaml(OCAML_BINARY, [name], self.parent, None)
            if python.exit == 0:
                answers["help page"] += 1
            elif python.stderr.endswith(b" Did you mean --help?\n"):
                answers["suggestion"] += 1
            else:
                answers["no suggestion"] += 1
            if ocaml != python:
                different.append((name, python, ocaml))
        print(
            f"info-differential option names: {len(names)} compared, {answers['suggestion']} suggest --help, "
            f"{len(different)} differ"
        )
        self.assertEqual(different[:5], [])
        # Every answer must occur, or the comparison shows nothing: --help
        # itself, names click finds close to it, and names it does not.
        self.assertEqual(answers["help page"], 1)
        self.assertGreater(answers["suggestion"], 0)
        self.assertGreater(answers["no suggestion"], 0)

    def test_without_a_decoder_adapter(self):
        with Fixture(PLAIN, self.parent) as fixture:
            refused = run_ocaml(OCAML_BINARY, list(PLAIN.argv), fixture.cwd, None)
            # "." consults no path, so there is nothing to decode.
            dot_python = run_python(["info", "."], fixture.cwd)
            dot_ocaml = run_ocaml(OCAML_BINARY, ["."], fixture.cwd, None)
        reason = (
            "unimplemented: reading user.storage.config without a decoder adapter "
            "(set STORAGE_INFO_XATTR_DECODER)"
        )
        self.assertEqual(refused, Result(EXIT_UNIMPLEMENTED, b"", slice_line(reason)))
        self.assertEqual(dot_ocaml, dot_python)
        self.assertEqual(dot_python.exit, 0)

    def test_with_a_failing_decoder_adapter(self):
        failing = self.launcher("decoder-exits-3", "exit 3\n")
        garbling = self.launcher("decoder-garbles", "echo nonsense\n")
        short = self.launcher("decoder-answers-once", "printf 'storage-info-wire 1\\nA\\n'\n")
        absent = os.path.join(self.parent, "no-such-decoder")
        with Fixture(PLAIN, self.parent) as fixture:
            results = {
                name: run_ocaml(OCAML_BINARY, list(PLAIN.argv), fixture.cwd, decoder)
                for name, decoder in (("failing", failing), ("garbling", garbling), ("short", short), ("absent", absent))
            }
        self.assertEqual(
            results["failing"],
            Result(EXIT_DECODER, b"", slice_line(f"decoder adapter: {failing} exited with status 3")),
        )
        self.assertEqual(
            results["garbling"],
            Result(EXIT_DECODER, b"", slice_line("decoder adapter: the stream does not start with the version 1 header")),
        )
        self.assertEqual(
            results["short"],
            Result(EXIT_DECODER, b"", slice_line("decoder adapter: 1 records for 4 paths")),
        )
        # How a missing program is reported is the OCaml runtime's choice
        # (spawn error or exit 127); that it is a decoder failure is not.
        self.assertEqual((results["absent"].exit, results["absent"].stdout), (EXIT_DECODER, b""))
        self.assertTrue(results["absent"].stderr.startswith(slice_line(f"decoder adapter: {absent}")[:-1]))

    def test_with_stdout_that_cannot_be_written(self):
        """A failed write is its own status, not the usage error's 2."""
        if not os.path.exists("/dev/full"):
            self.skipTest("no /dev/full here")
        with Fixture(PLAIN, self.parent) as fixture, open("/dev/full", "wb") as full:
            result = run_ocaml(OCAML_BINARY, list(PLAIN.argv), fixture.cwd, self.decoder, stdout=full)
        self.assertEqual(result, Result(EXIT_OUTPUT, b"", slice_line("could not write the output")))

    def test_lookup_order_matches_python(self):
        """The slice asks for the paths the Python reads, in its order.

        A recording decoder answers "absent" without reading anything, and
        the Python walk is observed with its reader replaced, so absolute
        spellings can be compared without consulting any real directory's
        attributes.
        """
        log = os.path.join(self.parent, "lookups.log")
        recorder = self.launcher(
            "decoder-records",
            f"log={shlex.quote(log)}\n"
            ': > "$log"\n'
            'for path in "$@"; do printf \'%s\\n\' "$path" >> "$log"; done\n'
            "printf 'storage-info-wire 1\\n'\n"
            'for path in "$@"; do printf \'A\\n\'; done\n',
        )
        with Fixture(PLAIN, self.parent) as fixture:
            root = fixture.root
            spellings = [
                "t/a/b/f", "./t//a/./b/", "t/a/../a/b", "t/..", ".", "./", "..", "../" + os.path.basename(root),
                root + "/t/a/b/f", root + "//t/./a/", "/" + root + "/t", "//" + root + "/t/a", "/", "//", "///",
            ]
            for spelling in spellings:
                with self.subTest(path=spelling):
                    if os.path.exists(log):
                        os.unlink(log)
                    result = run_ocaml(OCAML_BINARY, [spelling], fixture.cwd, recorder)
                    self.assertEqual((result.exit, result.stderr), (0, b""))
                    asked = Path(log).read_text(encoding="utf-8").splitlines() if os.path.exists(log) else []
                    self.assertEqual(asked, python_lookups(spelling))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ocaml-binary", default=os.environ.get("STORAGE_INFO_OCAML"))
    arguments, remaining = parser.parse_known_args()
    binary = arguments.ocaml_binary
    if not binary or not os.path.isabs(binary) or not os.access(binary, os.X_OK):
        print(
            "info_differential_test needs --ocaml-binary=/absolute/path of the built OCaml "
            f"`storage info` slice (got {binary!r}); see ocaml/README.md",
            file=sys.stderr,
        )
        raise SystemExit(2)
    OCAML_BINARY = binary
    with open(binary, "rb") as handle:
        print(f"info-differential ocaml binary sha256 {hashlib.sha256(handle.read()).hexdigest()} {binary}")
    unittest.main(argv=[sys.argv[0], *remaining])

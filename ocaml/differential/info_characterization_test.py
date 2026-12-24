"""Hold the Python `storage info` to its recorded characterization."""

import tempfile
import unittest

from ocaml.differential.cases import CASES
from ocaml.differential.harness import (
    Fixture, classification_problems, load_golden, observe, require_user_xattrs, run_python,
    scratch_parent, skip_reason,
)


class InfoCharacterization(unittest.TestCase):
    maxDiff = None

    def test_every_case_is_recorded_once(self):
        names = [case.name for case in CASES]
        self.assertEqual(len(names), len(set(names)), "case names must be unique")
        self.assertEqual(sorted(load_golden()["cases"]), sorted(names))

    def test_python_matches_the_recorded_characterization(self):
        recorded = load_golden()["cases"]
        with tempfile.TemporaryDirectory(prefix="characterization-", dir=scratch_parent()) as parent:
            require_user_xattrs(parent)
            for case in CASES:
                with self.subTest(case=case.name):
                    reason = skip_reason(case)
                    if reason is not None:
                        self.skipTest(reason)
                    with Fixture(case, parent) as fixture:
                        result = run_python(["info", *case.argv], fixture.cwd)
                    self.assertEqual(classification_problems(case, result), [])
                    self.assertEqual(observe(result), recorded[case.name])

    def test_help_and_usage_of_info_do_not_depend_on_the_terminal_width(self):
        """click wraps help and usage to the terminal width less two, between 50 and 78 columns.

        COLUMNS=1 gives the narrowest formatter; a pipe and no COLUMNS, as
        in every case, the widest. Neither the help page of `info` nor its
        usage line differs between the two. Compared are the page, two
        errors that carry the usage line, and one that click prints
        without it. The help page of the `storage` group does differ, and
        that is what shows that the variable arrived and that click obeyed
        it.
        """
        narrow = {"COLUMNS": "1"}
        with tempfile.TemporaryDirectory(prefix="width-", dir=scratch_parent()) as cwd:
            for arguments in (["info", "--help"], ["info", "--bogus"], ["info"], ["info", "--help=1"]):
                with self.subTest(arguments=arguments):
                    self.assertEqual(run_python(arguments, cwd, narrow), run_python(arguments, cwd))
            wide, squeezed = run_python(["--help"], cwd), run_python(["--help"], cwd, narrow)
        self.assertEqual((wide.exit, squeezed.exit), (0, 0))
        self.assertNotEqual(squeezed.stdout, wide.stdout)


if __name__ == "__main__":
    unittest.main()

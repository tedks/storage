"""Check Python behavior independently of the native executable."""

import unittest

from ocaml.read_differential import read_fixture


class Characterization(read_fixture.ReadCases):
    pass


if __name__ == "__main__":
    unittest.main()

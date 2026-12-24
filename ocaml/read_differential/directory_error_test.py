"""A member listing that fails after a real entry must not publish any names."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class DirectoryError(unittest.TestCase):
    def test_failed_scan(self):
        with tempfile.TemporaryDirectory(dir=os.environ["TEST_TMPDIR"]) as scratch:
            roots = [Path(scratch) / name for name in ("left", "right")]
            for root in roots:
                root.mkdir()
                (root / "first").touch()
                (root / "second").touch()
            # Whichever name is read first, a conflicting name remains unread.
            self.assertEqual(set(os.listdir(roots[0])), {"first", "second"})
            result = subprocess.run([binary, "list", "/", *roots],
                                    capture_output=True, timeout=10)
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (1, b"", b"storage_read: EIO\n"))


if __name__ == "__main__":
    binary = os.path.abspath(sys.argv[1])
    unittest.main(argv=sys.argv[:1])

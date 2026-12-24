"""Run both built entry points from a disposable working directory."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class LaunchTest(unittest.TestCase):
    def test_inherited_count(self):
        with tempfile.TemporaryDirectory(dir=os.environ["TEST_TMPDIR"]) as scratch:
            parent = Path(scratch) / "tree"
            parent.mkdir()
            (parent / "item").touch()
            os.setxattr(parent, "user.storage.config", b"replica_count: 5\n")
            result = subprocess.run(
                [cli, "tree/item"], cwd=scratch, capture_output=True, timeout=15,
                env=dict(os.environ, STORAGE_INFO_XATTR_DECODER=decoder),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr, b"")
            self.assertIn(b"  Replica count: 5", result.stdout.splitlines())


if __name__ == "__main__":
    cli, decoder = map(os.path.abspath, sys.argv[1:])
    unittest.main(argv=sys.argv[:1])

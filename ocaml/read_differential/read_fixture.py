"""Cold unmounted Python Storage operations over disposable local members."""

import errno
import os
import tempfile
import unittest
from pathlib import Path

from storage.backends.local import LocalBackend
from storage.fs import StorageFS


class ReadCases(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(dir=os.environ["TEST_TMPDIR"])
        self.addCleanup(scratch.cleanup)
        base = Path(scratch.name).resolve()
        self.roots = left, right = [base / "first", base / "second member"]
        for root in self.roots:
            (root / "shared").mkdir(parents=True)
        (left / "empty").mkdir()
        (left / "shared" / "z").write_bytes(b"left")
        (left / ".storage.control.sock").touch()
        (right / ".visible").touch()
        (right / "shared" / "a\nb").write_bytes(b"\x00\xff\n\rZ")
        (right / "shared" / "é").touch()
        (right / "bulk").write_bytes(bytes(range(256)) * 513)
        self.members = {root.name: LocalBackend(root.name, str(root)) for root in self.roots}
        self.fs = StorageFS(
            base / "cache", base / "index.db", self.members, cache_size=8 << 20,
            start_sync=False, checksum_reverify_interval=0,
        )
        self.addCleanup(self.fs.destroy, "/")

    def compare(self, args, output, error=None):
        """The differential subclass checks the executable against the observed result."""

    def test_list(self):
        for path, expected in [
            ("/", [".visible", "bulk", "empty", "shared"]),
            ("/shared", ["a\nb", "z", "é"]),
            ("/empty", []),
            ("/absent", []),
            ("/bulk", []),
        ]:
            with self.subTest(path=path):
                names = [n for n in self.fs.readdir(path, None) if n not in (".", "..")]
                self.assertEqual(names, expected)
                self.compare(["list", path], b"".join(os.fsencode(n) + b"\0" for n in names))

    def test_internal_names(self):
        hidden = {".storage.rsync-tmp", ".storage.repairs", ".storage.control.sock",
                  ".storage.mount.x", "x.storage.partial"}
        visible = {".storage.rsync-tmpx", ".storage.repairsx", ".storage.control.sockx",
                   ".storage.mount", "x.storage.partialx"}
        for path in ("/", "/shared"):
            parent = self.roots[0] / path.lstrip("/")
            for name in hidden | visible:
                (parent / name).touch()
            names = [n for n in self.fs.readdir(path, None) if n not in (".", "..")]
            self.assertFalse(hidden.intersection(names))
            self.assertTrue(visible.issubset(names))
            self.compare(["list", path], b"".join(os.fsencode(n) + b"\0" for n in names))

    def test_read(self):
        for path, offset, count, expected in [
            ("/shared/z", 0, 4, b"left"),
            ("/shared/a\nb", 0, 5, b"\x00\xff\n\rZ"),
            ("/shared/a\nb", 1, 2, b"\xff\n"),
            ("/shared/a\nb", 3, 20, b"\rZ"),
            ("/shared/a\nb", 5, 1, b""),
            ("/shared/a\nb", 2**32 + 1, 3, b""),
            ("/shared/a\nb", 0, 0, b""),
            ("/shared/é", 0, 10, b""),
            ("/bulk", 256, 131072, bytes(range(256)) * 512),
        ]:
            with self.subTest(path=path, offset=offset, count=count):
                handle = self.fs.open(path, os.O_RDONLY)
                try:
                    data = self.fs.read(path, count, offset, handle)
                finally:
                    self.fs.release(path, handle)
                self.assertEqual(data, expected)
                self.compare(["read", path, str(offset), str(count)], data)

    def test_missing(self):
        with self.assertRaises(OSError) as caught:
            self.fs.open("/absent", os.O_RDONLY)
        self.assertEqual(caught.exception.errno, errno.ENOENT)
        self.compare(["read", "/absent", "0", "0"], b"", caught.exception.errno)

    def test_directory(self):
        # Direct backend read, since the kernel would normally block a directory read.
        with self.assertRaises(OSError) as caught:
            self.members["first"].read_file("/shared", 0, 1)
        self.assertEqual(caught.exception.errno, errno.EISDIR)
        self.compare(["read", "/shared", "0", "1"], b"", caught.exception.errno)

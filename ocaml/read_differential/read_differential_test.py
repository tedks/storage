"""Compare stdout bytes, stderr and exit status against actual Python operations."""

import argparse
import errno
import math
import os
import stat
import subprocess
import unittest
from pathlib import Path

from ocaml.read_differential import read_fixture


class Differential(read_fixture.ReadCases):
    def invoke(self, args, status, output, diagnostic):
        result = subprocess.run([self.binary, *args, *self.roots], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, status, result.stderr)
        self.assertEqual(result.stdout, output)
        self.assertEqual(result.stderr, diagnostic)

    def compare(self, args, output, error=None):
        diagnostic = b"" if error is None else f"storage_read: {errno.errorcode[error]}\n".encode()
        self.invoke(args, int(error is not None), output, diagnostic)

    def test_stat_rollover_runtime_difference(self):
        st = self.bulk_stat_at(1_700_000_000_999_999_999)
        self.assertEqual(st.st_mtime, 1_700_000_001.0)
        seconds = math.nextafter(st.st_mtime, -math.inf)
        row = f"file {stat.S_IMODE(st.st_mode):04o} {st.st_size} {seconds:.17g}\n"
        self.compare(["stat", "/bulk"], row.encode("ascii"))

    def test_collision_refusal(self):
        # Deliberately outside the parity domain. No verified replica checksums.
        (self.roots[1] / "shared" / "z").write_bytes(b"also")
        self.compare(["read", "/shared/z", "0", "4"], b"", errno.EEXIST)
        self.compare(["list", "/shared"], b"", errno.EEXIST)
        self.compare(["stat", "/shared/z"], b"", errno.EEXIST)

    def test_ambiguous_ancestor(self):
        (self.roots[1] / "empty").write_bytes(b"other")
        self.compare(["read", "/empty/file", "0", "1"], b"", errno.EEXIST)
        self.compare(["list", "/empty/child"], b"", errno.EEXIST)

    def test_missing_replica_root(self):
        self.roots.append(self.roots[0] / "nonexistent")
        self.compare(["list", "/"], b"", errno.ENOENT)
        self.compare(["read", "/bulk", "0", "1"], b"", errno.ENOENT)

    def test_cat_large(self):
        # More than one maximum range, with an unaligned tail.
        data = bytes(range(256)) * 65536 + b"end"
        (self.roots[1] / "large").write_bytes(data)
        self.compare(["cat", "/large"], data)

    def test_cat_output_failure(self):
        with open("/dev/full", "wb") as sink:
            result = subprocess.run([self.binary, "cat", "/bulk", *self.roots],
                                    stdout=sink, stderr=subprocess.PIPE, timeout=10)
        self.assertEqual(result.returncode, 1)
        message = os.strerror(errno.ENOSPC).encode()
        self.assertEqual(result.stderr, b"storage_read: " + message + b"\n")

    def test_cat_errors(self):
        self.compare(["cat", "/shared"], b"", errno.EISDIR)
        self.compare(["cat", "/absent"], b"", errno.ENOENT)
        (self.roots[0] / "bulk").touch()
        self.compare(["cat", "/bulk"], b"", errno.EEXIST)

    def test_extreme_eof(self):
        for count in ("0", "1"):
            self.invoke(["read", "/bulk", str(2**63 - 1), count], 0, b"", b"")

    def test_traversal_refusal(self):
        (self.roots[0] / "link").symlink_to("shared")
        self.compare(["read", "/link/z", "0", "4"], b"", errno.ELOOP)
        self.compare(["list", "/link"], b"", errno.ELOOP)

    def test_regular_ancestor(self):
        self.compare(["read", "/bulk/child", "0", "1"], b"", errno.ENOTDIR)

    def test_usage(self):
        usage = (b"usage: storage_read list PATH ROOT...\n"
                 b"       storage_read stat PATH ROOT...\n"
                 b"       storage_read cat PATH ROOT...\n"
                 b"       storage_read read PATH OFFSET COUNT ROOT...\n")
        for args in (["list", "/../shared"], ["read", "/bulk", "0", "16777217"],
                     ["read", "/bulk", "-1", "1"], ["list", "relative"]):
            with self.subTest(args=args):
                self.invoke(args, 2, b"", usage)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ocaml-binary", type=Path, required=True)
    binary = parser.parse_args().ocaml_binary.absolute()
    if not binary.is_file():
        parser.error("--ocaml-binary must name a file")
    Differential.binary = binary
    unittest.main(argv=[__file__])

"""Exercise the foreground mount on disposable local members."""

import errno
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from ocaml.read_differential import read_fixture


def fuse_mount_id(path):
    # stat can block on a wedged server or fail on a disconnected mount.
    target = (os.fsencode(path).replace(b"\\", b"\\134").replace(b" ", b"\\040")
              .replace(b"\t", b"\\011").replace(b"\n", b"\\012"))
    with open("/proc/self/mountinfo", "rb") as mounts:
        for line in mounts:
            fields = line.split(b" ")
            if fields[4] == target:
                kind = fields[fields.index(b"-") + 1]
                if kind.split(b".")[0] != b"fuse":
                    raise AssertionError(f"unexpected filesystem at {path}")
                return fields[0]
    return None


class MountedRead(unittest.TestCase):
    def setUp(self):
        self.fixture = read_fixture.ReadCases()
        self.addCleanup(lambda: self.assertTrue(self.fixture.doCleanups()))
        self.fixture.setUp()
        self.left, self.right = self.fixture.roots

    def mount(self, *, fault=False, scratch=None):
        # Keep the mount outside the fixture's recursive cleanup. Even after
        # a failed unmount, rmdir cannot descend into the served namespace.
        point = Path(tempfile.mkdtemp(dir=os.environ["TEST_TMPDIR"])).resolve()
        self.addCleanup(point.rmdir)
        self.assertIsNone(fuse_mount_id(point))
        self.mount_id = None
        args = ([binary, "--scratch", point, scratch] if scratch is not None else
                [fault_binary if fault else binary, point, self.left, self.right])
        server = subprocess.Popen(args)
        self.server = server
        self.addCleanup(self.stop_mount, point, server)
        # Bound even a blocking kernel read if a callback hangs.
        watchdog = threading.Timer(30, server.kill)
        self.addCleanup(watchdog.cancel)
        watchdog.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            self.assertIsNone(server.poll(), "mount exited during startup")
            self.mount_id = fuse_mount_id(point)
            if self.mount_id is not None:
                if scratch is not None:
                    self.assertFalse(os.statvfs(point).f_flag & os.ST_RDONLY)
                    return point
                self.assertTrue(os.statvfs(point).f_flag & os.ST_RDONLY)
                self.assertEqual((point / "shared/z").read_bytes(), b"left")
                return point
            time.sleep(0.02)
        self.fail("timed out waiting for FUSE mount")

    def stop_mount(self, point, server):
        def unmount(flags):
            # Like the Python mounted suite, tolerate brief desktop
            # probes during teardown. Check identity before every attempt.
            deadline = time.monotonic() + 10
            while True:
                current = fuse_mount_id(point)
                if current is None:
                    return
                if self.mount_id is None:
                    self.mount_id = current
                self.assertEqual(current, self.mount_id, "mount was replaced")
                result = subprocess.run(["fusermount", flags, point], timeout=5,
                                        env={**os.environ, "LC_ALL": "C"},
                                        stderr=subprocess.PIPE)
                if (not result.returncode or flags != "-u" or b"busy" not in result.stderr
                        or time.monotonic() >= deadline):
                    self.assertEqual(result.returncode, 0, result.stderr)
                    return
                time.sleep(0.2)

        try:
            unmount("-u")
            self.assertEqual(server.wait(timeout=5), 0)
        finally:
            if server.poll() is None:
                server.kill()
                server.wait(timeout=5)
            # Also catch a late mount after a startup timeout.
            unmount("-uz")
            self.assertIsNone(fuse_mount_id(point))

    def assert_errno(self, expected, operation, *args):
        with self.assertRaises(OSError) as caught:
            operation(*args)
        self.assertEqual(caught.exception.errno, expected)

    def test_scratch_writes(self):
        scratch = self.left / "scratch"
        scratch.mkdir(mode=0o700)
        point = self.mount(scratch=scratch)

        def exercise(path):
            fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_EXCL, 0o600)
            try:
                self.assert_errno(errno.EEXIST, os.open, path, os.O_CREAT | os.O_EXCL, 0o600)
                self.assertEqual(os.write(fd, b"a\x00cd"), 4)
                self.assertEqual(os.pwrite(fd, b"XY", 1), 2)
                self.assertEqual(os.pwrite(fd, b"!", 8), 1)
                first = os.pread(fd, 20, 0)
                os.fsync(fd)
                with path.open("ab", buffering=0) as out:
                    out.write(b"tail")
                second = os.pread(fd, 20, 0)
                os.ftruncate(fd, 3)
                third = os.fstat(fd).st_size, path.read_bytes()
                os.truncate(path, 6)
                fourth = os.pread(fd, 20, 0)
                path.write_bytes(b"new")
                return first, second, third, fourth, os.pread(fd, 20, 0)
            finally:
                os.close(fd)

        expected = exercise(self.right / "reference")
        self.assertEqual(exercise(point / "example"), expected)
        self.assertEqual((scratch / "example").read_bytes(), b"new")
        self.assertEqual(os.listdir(point), ["example"])
        self.assert_errno(errno.ENOENT, (point / ".storage.repairs").write_bytes, b"x")
        self.assertFalse((scratch / ".storage.repairs").exists())

    def test_scratch_storage_bytes(self):
        # Compare the write-visible contract, without enabling Python sync
        # or requiring identical cache placement and replication behavior.
        scratch = self.left / "scratch"
        scratch.mkdir(mode=0o700)
        point = self.mount(scratch=scratch)
        fs, name = self.fixture.fs, "/sample"
        path = point / "sample"
        writer = fs.create(name, 0o600)
        try:
            with path.open("xb", buffering=0) as out:
                for offset, data in [(0, bytes(range(256)) * 1025), (7, b"abc"), (300000, b"!")]:
                    expected = fs.write(name, data, offset, writer)
                    self.assertEqual(os.pwrite(out.fileno(), data, offset), expected)
                fs.fsync(name, False, writer)
                os.fsync(out.fileno())
        finally:
            fs.release(name, writer)
        for length in (None, 20, 37):
            if length is not None:
                fs.truncate(name, length)
                os.truncate(path, length)
            reader = fs.open(name, os.O_RDONLY)
            try:
                expected = fs.read(name, 300002, 0, reader)
                self.assertEqual(path.read_bytes(), expected)
                self.assertEqual(path.stat().st_size, len(expected))
            finally:
                fs.release(name, reader)

    def test_scratch_preflight(self):
        point = Path(tempfile.mkdtemp(dir=os.environ["TEST_TMPDIR"])).resolve()
        self.addCleanup(point.rmdir)
        unsafe = self.left / "wide"
        unsafe.mkdir()
        unsafe.chmod(0o755)
        for roots in ([self.left], [unsafe], [self.left, self.right], [point]):
            with self.subTest(roots=roots):
                self.assertIsNone(fuse_mount_id(point))
                self.mount_id = None
                server = subprocess.Popen([binary, "--scratch", point, *roots])
                try:
                    self.assertEqual(server.wait(timeout=5), 1)
                finally:
                    if server.poll() is None or fuse_mount_id(point) is not None:
                        self.stop_mount(point, server)

    def test_namespace_and_metadata(self):
        (self.left / "shared").chmod(0o750)
        (self.right / "shared").chmod(0o700)
        for item in (self.left, self.left / "shared", self.right / "shared/a\nb"):
            os.utime(item, ns=(0, 1700000000123456789))
        point = self.mount()
        for path in ("/", "/shared", "/empty"):
            with self.subTest(path=path):
                names = self.fixture.fs.readdir(path, None)
                expected = sorted(n for n in names if n not in (".", ".."))
                self.assertEqual(sorted(os.listdir(point / path[1:])), expected)
        for path, root in [("/", self.left), ("/shared", self.left),
                           ("/shared/a\nb", self.right)]:
            with self.subTest(path=path):
                source = self.fixture.members[root.name].stat(path)
                mounted = (point / path[1:]).stat()
                for field in ("st_mode", "st_uid", "st_gid", "st_size", "st_mtime_ns"):
                    self.assertEqual(getattr(mounted, field), getattr(source, field), field)

    def test_blocks_and_directory_links(self):
        point = self.mount()
        self.assertEqual((point / "bulk").stat().st_blocks, (self.right / "bulk").stat().st_blocks)
        self.assertEqual(point.stat().st_nlink, 1)  # union, unknown subdirectory count

    def test_read_append_flag(self):
        fd = os.open(self.mount() / "bulk", os.O_RDONLY | os.O_APPEND)
        try:
            self.assertEqual(os.read(fd, 4), bytes(range(4)))
        finally:
            os.close(fd)

    def test_listing_continuation(self):
        # More than a getdents buffer. Check multiplicity across page boundaries.
        names = [f"{i:04d}-" + "x" * 128 for i in range(400)]
        for i, name in enumerate(names):
            (self.fixture.roots[i % 2] / "shared" / name).touch()
        point = self.mount()
        fd = os.open(point / "shared", os.O_RDONLY | os.O_DIRECTORY)
        try:
            first = os.listdir(fd)
            self.assertCountEqual(first, names + ["a\nb", "z", "é"])
            os.lseek(fd, 0, os.SEEK_SET)
            self.assertEqual(os.listdir(fd), first)
        finally:
            os.close(fd)

    def test_ranges(self):
        offset = 2**32 + 3
        with (self.right / "sparse").open("wb") as sparse:
            sparse.seek(offset)
            sparse.write(b"tail")
        point = self.mount()
        member = self.fixture.members[self.right.name]
        for name, start, count in [
            ("shared/a\nb", 1, 2), ("shared/a\nb", 3, 20), ("shared/é", 0, 1),
            ("bulk", 255, 131072), ("bulk", 1, 0), ("bulk", offset, 5),
            ("sparse", offset, 8), ("sparse", offset + 4, 1),
        ]:
            with self.subTest(name=name, start=start, count=count):
                expected = member.read_file("/" + name, start, count)
                with (point / name).open("rb", buffering=0) as mounted:
                    self.assertEqual(os.pread(mounted.fileno(), count, start), expected)

    def test_open_survives_atomic_replacement(self):
        replacement = self.left / "replacement"
        replacement.write_bytes(b"new generation")
        target = self.mount() / "shared/z"
        with target.open("rb", buffering=0) as old:
            self.assertEqual(old.read(2), b"le")
            replacement.replace(self.left / "shared/z")
            self.assertEqual(target.stat().st_size, len(b"new generation"))
            with target.open("rb", buffering=0) as new:
                self.assertEqual(new.read(32), b"new generation")
                self.assertEqual(old.read(32), b"ft")
                self.assertEqual(os.pread(old.fileno(), 32, 0), b"left")
                self.assertEqual(os.pread(new.fileno(), 5, 4), b"gener")

    def test_atomic_shrink_and_equal_size_and_mtime(self):
        point = self.mount()
        leaf = self.left / "shared/z"
        visible = point / "shared/z"
        before = b"x" * 131073
        for after in (b"y" * len(before), b"a", b""):
            with self.subTest(length=len(after)):
                stamp = 1700000000123456789
                for name, data in [("before", before), ("after", after)]:
                    tmp = self.left / name
                    tmp.write_bytes(data)
                    os.utime(tmp, ns=(stamp, stamp))
                (self.left / "before").replace(leaf)
                with visible.open("rb", buffering=0) as old:
                    self.assertEqual(old.read(1), b"x")
                    (self.left / "after").replace(leaf)
                    with visible.open("rb", buffering=0) as new:
                        self.assertEqual(new.read(), after)
                        self.assertEqual(os.pread(old.fileno(), 8, len(before) - 1), b"x")
                        self.assertEqual(os.pread(old.fileno(), len(before), 0), before)
                        self.assertEqual(os.pread(new.fileno(), 1, len(after)), b"")

    def test_repair_carrier_is_unaddressable(self):
        carrier = self.left / ".storage.repairs"
        carrier.mkdir()
        (carrier / "record").write_bytes(b"hidden")
        (self.left / ".storage.repairsx").write_bytes(b"visible")
        point = self.mount()
        self.assertNotIn(carrier.name, os.listdir(point))
        for name in ("/.storage.repairs", "/.storage.repairs/record"):
            with self.subTest(name=name):
                self.assert_errno(errno.ENOENT, self.fixture.fs.getattr, name)
                self.assert_errno(errno.ENOENT, (point / name[1:]).stat)
        self.assert_errno(errno.ENOENT, (point / carrier.name / "record").read_bytes)
        self.assertEqual((point / ".storage.repairsx").read_bytes(), b"visible")

    def test_regular_file_strips_setid(self):
        from storage.cache_metadata import reported_mode
        source = self.left / "shared/z"
        source.chmod(0o6750)
        source.parent.chmod(0o2750)
        expected = reported_mode(source.stat().st_mode)
        self.assertEqual(expected, 0o100750)
        path = self.mount() / "shared/z"
        self.assertEqual(path.parent.stat().st_mode, 0o42750)
        self.assertEqual(path.stat().st_mode, expected)
        with path.open("rb") as stream:
            self.assertEqual(os.fstat(stream.fileno()).st_mode, expected)
        self.assertEqual(source.stat().st_mode, 0o106750)

    def test_errors(self):
        (self.left / "shared/link").symlink_to("z")
        (self.left / "bulk").write_bytes(b"ambiguous")
        point = self.mount()
        self.assert_errno(errno.ENOENT, (point / "missing").stat)
        self.assert_errno(errno.ENOTDIR, (point / "shared/z/child").stat)
        self.assert_errno(errno.EISDIR, (point / "shared").read_bytes)
        self.assert_errno(errno.ELOOP, (point / "shared/link").read_bytes)
        self.assert_errno(errno.EEXIST, (point / "bulk").read_bytes)
        self.assert_errno(errno.EEXIST, os.listdir, point)
        self.assertEqual((point / "shared/z").read_bytes(), b"left")

    def test_denied_member(self):
        # A readable first member cannot prove the union listing complete.
        denied = self.right / "shared"
        self.addCleanup(denied.chmod, 0o700)
        denied.chmod(0o100)
        self.assert_errno(errno.EACCES, self.fixture.members[self.right.name].listdir, "/shared")
        point = self.mount()
        self.assert_errno(errno.EACCES, os.listdir, point / "shared")
        denied.chmod(0)
        self.assert_errno(errno.EACCES, self.fixture.members[self.right.name].stat, "/shared/z")
        self.assert_errno(errno.EACCES, (point / "shared/z").read_bytes)
        denied.chmod(0o700)
        # access(2) checks kernel permissions without invoking open_file.
        self.assertTrue(os.access(point / "shared/z", os.R_OK))
        (self.left / "shared/z").chmod(0)
        self.assertFalse(os.access(point / "shared/z", os.R_OK))
        self.assert_errno(errno.EACCES, (point / "shared/z").read_bytes)
        self.assertCountEqual(os.listdir(point / "shared"), ["a\nb", "z", "é"])

    def test_mid_scan_error_is_not_eof(self):
        point = self.mount(fault=True)
        # One non-dot entry has already been returned by the backend when
        # the next call fails. No incomplete snapshot may be served.
        seen = []
        with self.assertRaises(OSError) as caught:
            with os.scandir(point) as names:
                seen.extend(entry.name for entry in names)
        self.assertEqual(caught.exception.errno, errno.EIO)
        self.assertEqual(seen, [])
        self.assertEqual((point / "bulk").read_bytes(), (self.right / "bulk").read_bytes())

    def test_signal_with_live_handles(self):
        point = self.mount()
        with (point / "bulk").open("rb") as f, os.scandir(point) as it:
            self.assertIsNotNone(next(it))
            self.assertEqual(f.read(1), b"\0")
            self.server.terminate()
            self.assertEqual(self.server.wait(timeout=5), 0)
        self.assertIsNone(fuse_mount_id(point))

    def test_read_only(self):
        point = self.mount()
        target = point / "shared/z"
        for mode in ("r+b", "wb", "ab"):
            with self.subTest(mode=mode):
                with self.assertRaises(OSError) as caught:
                    with target.open(mode):
                        self.fail("write open succeeded")
                self.assertEqual(caught.exception.errno, errno.EROFS)
        self.assert_errno(errno.EROFS, (point / "created").touch)
        self.assert_errno(errno.EROFS, target.unlink)
        self.assertEqual((self.left / "shared/z").read_bytes(), b"left")
        for root in self.fixture.roots:
            self.assertFalse((root / "created").exists())


if __name__ == "__main__":
    binary, fault_binary = map(os.path.abspath, sys.argv[1:3])
    unittest.main(argv=sys.argv[:1])

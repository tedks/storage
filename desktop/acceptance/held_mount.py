"""Serve two disposable roots. Release the second listing from the UI test."""

import os
import sys
import time
from pathlib import Path

from storage.backends.local import LocalBackend
from storage.fs import mount_storage


def main():
    root = Path(sys.argv[1])
    for directory in ("mount", "cache", "first", "second"):
        (root / directory).mkdir()
    if "--refresh" in sys.argv[2:]:
        mount_refresh_fixture(root)
        return
    (root / "first" / "first-visible.txt").write_bytes(b"first")

    class HeldListing(LocalBackend):
        def listdir_attrs(self, virtual_path):
            if virtual_path == "/":
                (root / "held").touch()
                deadline = time.monotonic() + 45
                while not (root / "release").exists():
                    if time.monotonic() >= deadline:
                        raise TimeoutError("UI did not release the test member")
                    time.sleep(0.05)
            return super().listdir_attrs(virtual_path)

    members = {
        "first": LocalBackend("first", str(root / "first")),
        "second": HeldListing("second", str(root / "second")),
    }
    os.environ["STORAGE_EXPERIMENTAL_DESKTOP_ADDITIONS"] = "1"
    mount_storage(
        str(root / "mount"), root / "cache", root / "index", members,
        16 << 20, foreground=True, fuse_threads=True, allow_other=False,
        progressive_listings=True, streaming_reads=True, negative_timeout=0, readdir_ttl=0.35,
    )


def mount_refresh_fixture(root):
    class TracedMember(LocalBackend):
        def listdir_attrs(self, path):
            with (root / "listings").open("a") as trace:
                trace.write(f"{self.name} {path}\n")
            if path == "/refresh-folder" and (root / "hold-refresh").exists():
                deadline = time.monotonic() + 15
                while not (root / "release-refresh").exists():
                    if time.monotonic() >= deadline:
                        raise TimeoutError("UI did not release the explicit scan")
                    time.sleep(0.05)
            if (root / f"fail-{self.name}").exists():
                raise TimeoutError("synthetic member failure")
            return super().listdir_attrs(path)

    first, second = root / "first", root / "second"
    for member in (first, second):
        for name in ("refresh-folder", "other-folder"):
            (member / name).mkdir()
    (first / "refresh-folder/removed-row.txt").write_bytes(b"old")
    (first / "refresh-folder/size-row.txt").write_bytes(b"tiny")
    (first / "refresh-folder/warm-row.txt").write_bytes(b"old bytes")
    (first / "refresh-folder/mtime-row.txt").write_bytes(b"mtime old")
    (second / "refresh-folder/retained-row.txt").write_bytes(b"retained")
    (second / "other-folder/other-row.txt").write_bytes(b"quiet")
    os.environ["STORAGE_EXPERIMENTAL_DESKTOP_ADDITIONS"] = "1"
    mount_storage(
        str(root / "mount"), root / "cache", root / "index",
        {member.name: TracedMember(member.name, str(member)) for member in (first, second)},
        16 << 20, foreground=True, fuse_threads=True, allow_other=False,
        progressive_listings=True, negative_timeout=0,
        readdir_ttl=86400, revalidate_after=86400,
    )


if __name__ == "__main__":
    main()

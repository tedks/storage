"""Exercise actual Nautilus Reload keystrokes on a disposable Storage mount."""

import argparse
import ctypes
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

from visible_rows import child, start_case, until


class XKeyboard:
    """Drive deliberate chords inside the test's private Xvfb server."""

    def __init__(self):
        self.x11 = ctypes.CDLL("libX11.so.6")
        self.xtest = ctypes.CDLL("libXtst.so.6")
        self.x11.XOpenDisplay.argtypes = [ctypes.c_char_p]
        self.x11.XOpenDisplay.restype = ctypes.c_void_p
        self.x11.XCloseDisplay.argtypes = [ctypes.c_void_p]
        self.x11.XKeysymToKeycode.argtypes = [ctypes.c_void_p, ctypes.c_ulong]
        self.x11.XSetInputFocus.argtypes = [ctypes.c_void_p, ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
        self.x11.XSync.argtypes = [ctypes.c_void_p, ctypes.c_int]
        self.xtest.XTestFakeKeyEvent.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_int, ctypes.c_ulong]
        self.display = self.x11.XOpenDisplay(None)
        assert self.display, "private X display did not open"

    def focus(self, title):
        tree = subprocess.check_output(["/usr/bin/xwininfo", "-root", "-tree"], text=True)
        target = next(int(line.strip().split()[0], 16) for line in tree.splitlines()
                      if f'"{title}"' in line)
        self.x11.XSetInputFocus(self.display, target, 2, 0)
        self.x11.XSync(self.display, 0)

    def press(self, keys):
        for symbol, down in keys:
            code = self.x11.XKeysymToKeycode(self.display, symbol)
            assert self.xtest.XTestFakeKeyEvent(self.display, code, down, 0)
        self.x11.XSync(self.display, 0)
        time.sleep(0.14)

    def ctrl(self, key):
        control = 0xFFE3
        target = ord(key)
        self.press(((control, 1), (target, 1), (target, 0), (control, 0)))

    def f5(self):
        f5 = 0xFFC2
        self.press(((f5, 1), (f5, 0)))

    def close(self):
        self.x11.XCloseDisplay(self.display)


def observe(root, library):
    import gi
    gi.require_version("Atspi", "2.0")
    from gi.repository import Atspi, Gio, GLib

    here = root / "mount/refresh-folder"
    elsewhere = root / "mount/other-folder"
    first = root / "first/refresh-folder"
    warm = here / "warm-row.txt"
    same_size = here / "mtime-row.txt"
    assert warm.read_bytes() == b"old bytes"
    assert same_size.read_bytes() == b"mtime old"
    until(lambda: "retained-row.txt" in os.listdir(here), "initial union is incomplete")
    env = dict(os.environ, GSETTINGS_BACKEND="keyfile")
    subprocess.run(["/usr/bin/gsettings", "set", "org.gnome.nautilus.preferences",
                    "default-folder-viewer", "list-view"], env=env, check=True)
    env.update(LD_PRELOAD=library, STORAGE_NAUTILUS_MOUNT=str(root / "mount"),
               STORAGE_NAUTILUS_SOCKET=str(root / "cache/.storage.control.sock"))

    def labels(frame):
        GLib.MainContext.default().iteration(False)
        names = set()
        todo = [frame]
        while todo:
            node = todo.pop()
            if node:
                names.update((node.get_name() or "").splitlines())
                todo.extend(node.get_child_at_index(i) for i in range(node.get_child_count()))
        return names

    def listings(directory):
        return sum(line.endswith(f" /{directory}")
                   for line in (root / "listings").read_text().splitlines())

    def observe_no_scan(expected, message):
        until_time = time.monotonic() + 0.6
        while time.monotonic() < until_time:
            assert listings("refresh-folder") == expected, message
            time.sleep(0.05)

    with child(["/usr/bin/nautilus", "--new-window", here.as_uri()], env=env) as process:
        Atspi.init()
        desktop = Atspi.get_desktop(0)

        def application():
            for i in range(desktop.get_child_count()):
                app = desktop.get_child_at_index(i)
                if app and app.get_process_id() == process.pid and app.get_child_count():
                    return app
            return None

        app = until(application, "private Nautilus did not start")
        frame = app.get_child_at_index(0)
        until(lambda: {"removed-row.txt", "size-row.txt", "retained-row.txt", "4 bytes"} <= labels(frame),
              "original list view did not expose its rows and size")
        subprocess.run(["/usr/bin/nautilus", "--new-window", elsewhere.as_uri()],
                       env=env, timeout=10, check=True)

        def other_window():
            for i in range(app.get_child_count()):
                candidate = app.get_child_at_index(i)
                if candidate and "other-row.txt" in labels(candidate):
                    return candidate
            return None

        other = until(other_window, "unrelated window did not display")
        until(lambda: listings("refresh-folder") == listings("other-folder") == 2,
              "initial member scans did not finish")
        bus = Gio.bus_get_sync(Gio.BusType.SESSION, None)

        def same_directory_tabs():
            locations, = bus.call_sync(
                "org.gnome.Nautilus", "/org/freedesktop/FileManager1",
                "org.freedesktop.DBus.Properties", "Get",
                GLib.Variant("(ss)", ("org.freedesktop.FileManager1", "OpenWindowsWithLocations")),
                None, Gio.DBusCallFlags.NO_AUTO_START, 2000, None,
            ).unpack()
            return sum(uri == here.as_uri() for tabs in locations.values() for uri in tabs)

        (first / "removed-row.txt").unlink()
        (first / "size-row.txt").write_bytes(b"x" * 53)
        (first / "added-row.txt").touch()
        (first / "warm-row.txt").write_bytes(b"new longer member bytes")
        member_mtime = first / "mtime-row.txt"
        old_mtime = member_mtime.stat().st_mtime
        member_mtime.write_bytes(b"mtime new")
        os.utime(member_mtime, (old_mtime + 5, old_mtime + 5))
        (root / "second/other-folder/unrelated-new.txt").touch()

        for _ in range(4):
            assert "added-row.txt" not in os.listdir(here)
        assert warm.read_bytes() == b"old bytes"
        assert same_size.read_bytes() == b"mtime old"
        keyboard = XKeyboard()
        try:
            keyboard.focus("refresh-folder")
            keyboard.ctrl("r")
            keyboard.ctrl("r")
            observe_no_scan(2, "two Reloads initiated a server scan")
            assert "added-row.txt" not in labels(frame)
            keyboard.ctrl("t")
            until(lambda: same_directory_tabs() == 2, "Ctrl+T did not duplicate the current location")
            # The exported URI can arrive while the new view is still
            # loading. Allow the tab to settle before sending Reload.
            observe_no_scan(2, "opening the duplicate tab initiated a server scan")
            keyboard.focus("refresh-folder")
            keyboard.ctrl("r")
            observe_no_scan(2, "Reloads accumulated across tabs")
            keyboard.ctrl("w")
            until(lambda: same_directory_tabs() == 1, "Ctrl+W did not restore the first tab")

            keyboard.ctrl("r")
            keyboard.ctrl("r")
            observe_no_scan(2, "the initial tab retained pre-switch gestures")
            keyboard.ctrl("r")
            until(lambda: listings("refresh-folder") == 4, "third Reload did not trigger one member scan each")
            until(lambda: {"added-row.txt", "53 bytes"} <= labels(frame)
                  and "removed-row.txt" not in labels(frame),
                  "current window did not show the addition, removal and changed size")
            assert warm.read_bytes() == b"new longer member bytes"
            assert same_size.read_bytes() == b"mtime new"
            assert "unrelated-new.txt" not in labels(other)
            assert listings("other-folder") == 2
            keyboard.ctrl("r")
            keyboard.ctrl("r")
            observe_no_scan(4, "completion reload was counted as a gesture")
            time.sleep(5.1)
            (root / "fail-second").touch()
            (root / "second/refresh-folder/retained-row.txt").unlink()
            (first / "partial-row.txt").touch()
            keyboard.f5()
            observe_no_scan(4, "expired gestures counted")
            keyboard.ctrl("t")
            until(lambda: same_directory_tabs() == 2, "new tab did not display the current folder")
            observe_no_scan(4, "opening the new tab initiated a server scan")
            keyboard.focus("refresh-folder")
            keyboard.f5()
            keyboard.f5()
            keyboard.f5()
            until(lambda: listings("refresh-folder") == 6, "three F5 presses did not reach both members")
            until(lambda: {"partial-row.txt", "retained-row.txt"} <= labels(frame),
                  "partial refresh did not display the healthy update and the retained row")
        finally:
            keyboard.close()

        print("Three Ctrl+R gestures refreshed one tab and two members exactly once. "
              "The same view showed an addition, removal and new size. "
              "New opens returned updated warm bytes after size and mtime-only changes. "
              "Other tabs and completion did not count. Three F5 gestures in a new tab "
              "published a partial result and retained the offline member's row.",
              flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path)
    parser.add_argument("--library", required=True)
    parser.add_argument("--fixture")
    parser.add_argument("--xvfb", default=shutil.which("Xvfb"))
    args = parser.parse_args()
    args.nix_bash = None  # The shared Xvfb harness also supports child-launch tests.
    if args.session:
        observe(args.session, args.library)
        return
    if not args.fixture or not args.xvfb:
        parser.error("supply --fixture and --xvfb")
    args.library = str(Path(args.library).resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix="storage-refresh-ui-") as directory:
        root = Path(directory)
        mount = root / "mount"
        with child([args.fixture, str(root), "--refresh"]):
            try:
                until(lambda: os.path.ismount(mount) and (root / "cache/.storage.control.sock").exists(),
                      "scratch mount and control socket did not start")
                start_case(root, args, True, session_script=__file__, session_timeout=80)
            finally:
                if os.path.ismount(mount):
                    subprocess.run(["/usr/bin/fusermount", "-u", str(mount)], timeout=10, check=True)
        assert not os.path.ismount(mount)


if __name__ == "__main__":
    main()

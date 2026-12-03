import os
import shutil
import threading
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import paramiko
from click.testing import CliRunner

from storage.backends.local import LocalBackend
from storage.backends.base import is_interactive_request
from storage.backends.ssh import SSHBackend, SSHProbeCleanupError, SSHTransportRegistry
from storage.cli import main
from storage.cli_mount import shared_filesystems


class TestMountConfigCLI(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.runner = CliRunner()

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_mount_profile_display_name_keeps_remote_identity(self):
        profile = self.temp_dir / "storage.toml"
        profile.write_text(f'''
[mounts.named]
progressive_listings = true
mountpoint = "{self.temp_dir / "mount"}"
cache = "{self.temp_dir / "cache"}"
backends = [
  {{ spec = "ssh://u@host.example:/one", name = "Archive" }},
  {{ spec = "ssh://u@host.example:/two", name = "Second root" }},
]
''')
        with patch("storage.cli_mount.mount_storage") as mock_mount, \
             patch("storage.cli_mount.shared_filesystems", return_value=[]):
            result = self.runner.invoke(main, ["mount", "--config", str(profile), "named"])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertTrue(mock_mount.call_args.kwargs["progressive_listings"])
        backends = mock_mount.call_args.args[3]
        self.assertEqual(("remote0", "remote1"), tuple(backends))
        self.assertEqual("Archive", backends["remote0"].display_name)
        self.assertEqual("Second root (remote1)", backends["remote1"].label)
        self.assertIn("Added SSH storage member: Archive (remote0)", result.output)

    def test_control_socket_reports_the_profile_spelling_of_the_mountpoint(self):
        # Path() turns ".../mount/." into ".../mount", so the mount would
        # report a mountpoint the control CLI refuses to compute from the
        # same profile string. The mount gets the raw string to report.
        (self.temp_dir / "backend").mkdir()
        spelled = f"{self.temp_dir / 'mount'}/."
        profile = self.temp_dir / "storage.toml"
        profile.write_text(f'''
[mounts.dotted]
mountpoint = "{spelled}"
cache = "{self.temp_dir / "cache"}"
backends = ["{self.temp_dir / "backend"}"]
''')
        with patch("storage.cli_mount.mount_storage") as mock_mount, \
             patch("storage.cli_mount.shared_filesystems", return_value=[]):
            result = self.runner.invoke(main, ["mount", "--config", str(profile), "dotted"])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(mock_mount.call_args.args[0], str(self.temp_dir / "mount"))
        self.assertEqual(mock_mount.call_args.kwargs["reported_mountpoint"], spelled)

    def test_bulk_capacity_wait_reaches_only_ssh_member_and_defaults_off(self):
        profile = self.temp_dir / "storage.toml"
        profile.write_text(f'''
[mounts.named]
mountpoint = "{self.temp_dir / "mount"}"
cache = "{self.temp_dir / "cache"}"
bulk_capacity_wait_timeout = 3.5
backends = ["ssh://u@host.example:/one"]
''')
        with patch("storage.cli_mount.mount_storage") as mock_mount, \
             patch("storage.cli_mount.shared_filesystems", return_value=[]):
            result = self.runner.invoke(main, ["mount", "--config", str(profile), "named"])
        self.assertEqual(0, result.exit_code, result.output)
        backend = mock_mount.call_args.args[3]["remote0"]
        self.assertEqual(3.5, backend._pool.bulk_capacity_wait_timeout)
        backend.close()

        with patch("storage.cli_mount.mount_storage") as mock_mount, \
             patch("storage.cli_mount.shared_filesystems", return_value=[]):
            result = self.runner.invoke(main, [
                "mount", "--config", str(profile), "--bulk-capacity-wait-timeout", "0", "named",
            ])
        self.assertEqual(0, result.exit_code, result.output)
        backend = mock_mount.call_args.args[3]["remote0"]
        self.assertIsNone(backend._pool.bulk_capacity_wait_timeout)
        backend.close()

    def test_invalid_bulk_capacity_wait_fails_before_mount_side_effects(self):
        cache = self.temp_dir / "never-created-cache"
        mountpoint = self.temp_dir / "never-created-mount"
        for value in ("-1", "nan", "inf"):
            with self.subTest(value=value), patch("storage.cli_mount.mount_storage") as mock_mount:
                result = self.runner.invoke(main, [
                    "mount", str(mountpoint), "-c", str(cache),
                    "--bulk-capacity-wait-timeout", value,
                ])
                self.assertNotEqual(0, result.exit_code)
                mock_mount.assert_not_called()
                self.assertFalse(cache.exists())
                self.assertFalse(mountpoint.exists())

    def test_mount_uses_named_profile_from_toml_config(self):
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            """
[mounts.example-media]
mountpoint = "/tmp/example-media"
cache = "/tmp/example-cache"
cache_size = "50G"
key_file = "/home/user/.ssh/id_ed25519"
foreground = true
streaming_reads = true
streaming_chunk_size = "2M"
max_streaming_sessions = 16
max_retained_streaming_sessions = 120
max_download_workers = 3
max_sync_workers = 3
backends = [
  "ssh://user@storage-host.example:/srv/raid/media/",
  "ssh://user@storage-host.example:/srv/chunk0/media/",
  "ssh://user@storage-host.example:/srv/chunk1/media/",
]
""".strip()
        )

        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                ["mount", "--progressive-listings", "--config", str(config_path), "example-media"],
            )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertIn("Loaded mount profile: example-media", result.output)
        mock_mount.assert_called_once()

        args = mock_mount.call_args.args
        kwargs = mock_mount.call_args.kwargs
        self.assertEqual("/tmp/example-media", args[0])
        self.assertEqual(Path("/tmp/example-cache"), args[1])
        self.assertEqual(Path("/tmp/example-cache/.storage.db"), args[2])
        self.assertEqual(50 * 1024 ** 3, args[4])
        self.assertEqual(["remote0", "remote1", "remote2"], sorted(args[3].keys()))
        self.assertEqual("storage-host.example", args[3]["remote0"].host)
        self.assertEqual("/srv/raid/media", str(args[3]["remote0"].remote_path))
        self.assertTrue(kwargs["foreground"])
        self.assertTrue(kwargs["progressive_listings"])
        self.assertTrue(kwargs["streaming_reads"])
        self.assertEqual(2 * 1024 ** 2, kwargs["streaming_chunk_size"])
        self.assertNotIn("max_streaming_sessions", kwargs)
        self.assertNotIn("max_retained_streaming_sessions", kwargs)
        self.assertIn("max_streaming_sessions is obsolete and ignored", result.output)
        self.assertIn("max_retained_streaming_sessions is obsolete and ignored", result.output)
        self.assertEqual(3, kwargs["max_download_workers"])
        self.assertEqual(3, kwargs["max_sync_workers"])

    def test_mount_auto_loads_default_storage_toml(self):
        home_dir = self.temp_dir / "home"
        config_dir = home_dir / ".config" / "storage"
        config_dir.mkdir(parents=True)
        config_path = config_dir / "storage.toml"
        config_path.write_text(
            """
[mounts.auto-profile]
mountpoint = "/tmp/auto-profile"
cache = "/tmp/auto-cache"
backends = [
  "ssh://user@storage-host.example:/srv/raid/media/",
]
""".strip()
        )

        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                ["mount", "auto-profile"],
                env={"HOME": str(home_dir)},
            )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertIn(f"Loaded mount profile: auto-profile ({config_path})", result.output)
        mock_mount.assert_called_once()
        self.assertEqual("/tmp/auto-profile", mock_mount.call_args.args[0])
        self.assertEqual(Path("/tmp/auto-cache"), mock_mount.call_args.args[1])

    def test_mount_cli_flags_override_profile_values(self):
        local_backend = self.temp_dir / "local-backend"
        local_backend.mkdir()
        cache_dir = self.temp_dir / "cache"
        mount_dir = self.temp_dir / "mount"
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            f"""
[mounts.override-me]
mountpoint = "{mount_dir}"
cache = "{cache_dir}"
cache_size = "50G"
workers = 2
max_sync_workers = 6
foreground = false
backends = [
  {{ spec = "ssh://user@storage-host.example:/srv/raid/media/", name = "Original host" }},
]
""".strip()
        )

        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                [
                    "mount",
                    "--config",
                    str(config_path),
                    "--cache-size",
                    "5G",
                    "--workers",
                    "3",
                    "--max-sync-workers",
                    "3",
                    "--foreground",
                    "--remote",
                    "ssh://user@mirror.example:/srv/cache/media/",
                    "override-me",
                    str(local_backend),
                ],
            )

        self.assertEqual(result.exit_code, 0, msg=result.output)
        mock_mount.assert_called_once()

        args = mock_mount.call_args.args
        kwargs = mock_mount.call_args.kwargs
        self.assertEqual(str(mount_dir), args[0])
        self.assertEqual(cache_dir.resolve(), args[1])
        self.assertEqual(5 * 1024 ** 3, args[4])
        self.assertEqual(["local0", "remote0"], sorted(args[3].keys()))
        self.assertEqual(local_backend.resolve(), args[3]["local0"].root_path)
        self.assertEqual("mirror.example", args[3]["remote0"].host)
        self.assertIsNone(args[3]["remote0"].display_name)
        self.assertEqual("/srv/cache/media", str(args[3]["remote0"].remote_path))
        self.assertTrue(kwargs["foreground"])
        self.assertEqual(3, kwargs["num_sync_workers"])
        self.assertEqual(3, kwargs["max_sync_workers"])

    def test_mount_rejects_ssh_worker_limit_above_session_budget(self):
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            f'''
[mounts.too-many]
mountpoint = "{self.temp_dir / 'mount'}"
cache = "{self.temp_dir / 'cache'}"
max_sync_workers = 9
backends = ["ssh://user@storage-host.example:/srv/data/"]
'''.strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main, ["mount", "--config", str(config_path), "too-many"]
            )
        self.assertNotEqual(0, result.exit_code)
        self.assertIn("max-sync-workers (9) is above the 3-worker limit", result.output)
        self.assertIn("3 background SFTP channel(s)", result.output)
        self.assertIn("set it to at most 3", result.output)
        mock_mount.assert_not_called()
        self.assertFalse((self.temp_dir / 'cache').exists())
        self.assertFalse((self.temp_dir / 'mount').exists())

    def _profile(self, name, body):
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            f"""
[mounts.{name}]
mountpoint = "{self.temp_dir / 'mount'}"
cache = "{self.temp_dir / 'cache'}"
{body}
""".strip()
        )
        return config_path

    def test_mount_rejects_a_floor_above_the_explicit_ssh_limit(self):
        config_path = self._profile("floor", """
workers = 4
max_sync_workers = 4
backends = ["ssh://user@storage-host.example:/srv/data/"]
""")
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(main, ["mount", "--config", str(config_path), "floor"])
        self.assertNotEqual(0, result.exit_code)
        self.assertIn("workers (4) is above the 3-worker limit", result.output)
        self.assertIn("lower workers to at most 3, or unset max-sync-workers", result.output)
        mock_mount.assert_not_called()
        self.assertFalse((self.temp_dir / 'cache').exists())

    def test_mount_keeps_a_fixed_pool_above_the_limit_when_the_option_is_unset(self):
        config_path = self._profile("fixed", """
workers = 16
backends = ["ssh://user@storage-host.example:/srv/data/"]
""")
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(main, ["mount", "--config", str(config_path), "fixed"])
        self.assertEqual(0, result.exit_code, msg=result.output)
        self.assertEqual(16, mock_mount.call_args.kwargs["num_sync_workers"])
        self.assertIsNone(mock_mount.call_args.kwargs["max_sync_workers"])

    def test_mount_allows_eight_workers_with_rsync_members_only(self):
        config_path = self._profile("rsync", """
workers = 1
max_sync_workers = 8
backends = ["rsync://user@storage-host.example:/srv/data/"]
""")
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(main, ["mount", "--config", str(config_path), "rsync"])
        self.assertEqual(0, result.exit_code, msg=result.output)
        self.assertEqual(8, mock_mount.call_args.kwargs["max_sync_workers"])

    def test_mount_rejects_negative_or_reversed_sync_worker_limits(self):
        local_member = self.temp_dir / "member"
        local_member.mkdir()
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            f'''
[mounts.bad-limits]
mountpoint = "{self.temp_dir / 'mount'}"
cache = "{self.temp_dir / 'cache'}"
backends = ["{local_member}"]
'''.strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            negative = self.runner.invoke(
                main, ["mount", "--config", str(config_path), "--workers", "-1", "bad-limits"]
            )
            reversed_limits = self.runner.invoke(
                main, ["mount", "--config", str(config_path),
                       "--workers", "2", "--max-sync-workers", "1", "bad-limits"]
            )
            zero_max = self.runner.invoke(
                main, ["mount", "--config", str(config_path),
                       "--workers", "0", "--max-sync-workers", "0", "bad-limits"]
            )
        self.assertNotEqual(0, negative.exit_code)
        self.assertIn("workers must be non-negative", negative.output)
        self.assertNotEqual(0, reversed_limits.exit_code)
        self.assertIn("max-sync-workers must be at least workers (2)", reversed_limits.output)
        self.assertNotEqual(0, zero_max.exit_code)
        self.assertIn("max-sync-workers must be at least 1", zero_max.output)
        mock_mount.assert_not_called()

    def test_mount_fails_when_named_profile_is_missing(self):
        config_path = self.temp_dir / "storage.toml"
        config_path.write_text(
            """
[mounts.other]
mountpoint = "/tmp/other"
cache = "/tmp/other-cache"
backends = ["ssh://user@storage-host.example:/srv/other/"]
""".strip()
        )

        result = self.runner.invoke(
            main,
            ["mount", "--config", str(config_path), "missing-profile"],
        )

        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("Mount profile 'missing-profile' not found", result.output)


class TestMountStreamingKeepAfterClose(unittest.TestCase):
    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.runner = CliRunner()
        self.config_path = self.temp_dir / "storage.toml"

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _mount(self, profile_line="", extra_args=()):
        self.config_path.write_text(
            f"""
[mounts.keep]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
{profile_line}
backends = [
  "ssh://user@storage-host.example:/srv/raid/media/",
]
""".strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                ["mount", "--config", str(self.config_path), *extra_args, "keep"],
            )
        return result, mock_mount

    def test_unset_passes_none_for_the_default(self):
        result, mock_mount = self._mount()
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertIsNone(mock_mount.call_args.kwargs["streaming_keep_after_close"])
        self.assertIn("Streaming keep after close: all:32M,30%", result.output)
        self.assertEqual(4 * 1024 ** 2, mock_mount.call_args.kwargs["streaming_read_ahead_window"])

    def test_profile_value_is_parsed(self):
        result, mock_mount = self._mount('streaming_keep_after_close = "8M,25%"')
        self.assertEqual(result.exit_code, 0, msg=result.output)
        spec = mock_mount.call_args.kwargs["streaming_keep_after_close"]
        self.assertEqual((8 * 1024 ** 2,), spec.byte_thresholds)
        self.assertEqual(2 * 1024 ** 2, spec.threshold(8 * 1024 ** 2))
        self.assertIn("Streaming keep after close: 8M,25%", result.output)

    def test_flag_overrides_profile(self):
        result, mock_mount = self._mount(
            'streaming_keep_after_close = "8M"',
            ["--streaming-keep-after-close", "0"],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)
        spec = mock_mount.call_args.kwargs["streaming_keep_after_close"]
        self.assertEqual(0, spec.threshold(10 * 1024 ** 3))

    def test_all_prefix_is_case_insensitive_at_mount(self):
        result, mock_mount = self._mount('streaming_keep_after_close = "ALL :8M,25%"')
        self.assertEqual(result.exit_code, 0, msg=result.output)
        spec = mock_mount.call_args.kwargs["streaming_keep_after_close"]
        self.assertTrue(spec.match_all)
        self.assertEqual(8 * 1024 ** 2, spec.threshold(16 * 1024 ** 2))

    def test_window_profile_and_flag_override(self):
        profile = 'streaming_read_ahead_window = "2.5M"'
        result, mock_mount = self._mount(profile)
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertEqual(2560 * 1024, mock_mount.call_args.kwargs["streaming_read_ahead_window"])

        result, mock_mount = self._mount(profile, ["--streaming-read-ahead-window", "0"])
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertEqual(0, mock_mount.call_args.kwargs["streaming_read_ahead_window"])

        for value in ("", "-1M", "25%", "invalid"):
            with self.subTest(value=value):
                result, mock_mount = self._mount(profile, ["--streaming-read-ahead-window", value])
                self.assertNotEqual(result.exit_code, 0, msg=result.output)
                self.assertIn("Invalid streaming read-ahead window", result.output)
                mock_mount.assert_not_called()

    def test_window_profile_accepts_a_toml_integer(self):
        for line, expected in (
            ("streaming_read_ahead_window = 0", 0),
            ("streaming_read_ahead_window = 4194304", 4 * 1024 ** 2),
        ):
            with self.subTest(line=line):
                result, mock_mount = self._mount(line)
                self.assertEqual(result.exit_code, 0, msg=result.output)
                self.assertEqual(expected, mock_mount.call_args.kwargs["streaming_read_ahead_window"])
                self.assertIn(f"Streaming read-ahead window: {expected:,} bytes", result.output)

        # A negative integer reaches the same parser as the flag; other
        # TOML types are refused by the profile loader.
        result, mock_mount = self._mount("streaming_read_ahead_window = -1")
        self.assertNotEqual(result.exit_code, 0, msg=result.output)
        self.assertIn("Invalid streaming read-ahead window", result.output)
        mock_mount.assert_not_called()
        for line in ("streaming_read_ahead_window = true", "streaming_read_ahead_window = 4.5",
                     'streaming_read_ahead_window = ""'):
            with self.subTest(line=line):
                result, mock_mount = self._mount(line)
                self.assertNotEqual(result.exit_code, 0, msg=result.output)
                self.assertIn("streaming_read_ahead_window", result.output)
                mock_mount.assert_not_called()

        # The flag overrides an integer in the profile.
        result, mock_mount = self._mount(
            "streaming_read_ahead_window = 4194304", ["--streaming-read-ahead-window", "1M"],
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertEqual(1024 ** 2, mock_mount.call_args.kwargs["streaming_read_ahead_window"])

    def test_bad_values_rejected_before_mounting(self):
        for profile_line, args in (
            ('streaming_keep_after_close = "150%"', ()),
            ('streaming_keep_after_close = "lots"', ()),
            ('streaming_keep_after_close = 0', ()),
            ("", ["--streaming-keep-after-close", ""]),
            ("", ["--streaming-keep-after-close", "4M,"]),
            ("", ["--streaming-keep-after-close", "all:lots"]),
        ):
            with self.subTest(profile_line=profile_line, args=args):
                result, mock_mount = self._mount(profile_line, args)
                self.assertNotEqual(result.exit_code, 0, msg=result.output)
                self.assertRegex(result.output, "keep.after.close")
                mock_mount.assert_not_called()


class TestMountKernelCacheCLI(unittest.TestCase):
    """The kernel cache timeouts come from the profile and are echoed at mount."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.temp_dir, True)
        self.runner = CliRunner()
        self.config_path = self.temp_dir / "storage.toml"

    def _mount(self, profile_lines="", extra_args=()):
        self.config_path.write_text(
            f"""
[mounts.kc]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
{profile_lines}
backends = [
  "ssh://user@storage-host.example:/srv/raid/media/",
]
""".strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main, ["mount", "--config", str(self.config_path), *extra_args, "kc"],
            )
        return result, mock_mount

    def test_defaults_follow_revalidate_after(self):
        result, mock_mount = self._mount(extra_args=("--revalidate-after", "90"))
        self.assertEqual(result.exit_code, 0, msg=result.output)
        kwargs = mock_mount.call_args.kwargs
        for key in ("entry_timeout", "negative_timeout"):
            self.assertIsNone(kwargs[key])
        self.assertNotIn("attr_timeout", kwargs)
        self.assertIn(
            "Kernel cache: names 90.0s, missing names 10.0s, attributes 0.0s",
            result.output,
        )

    def test_watchers_echo_one_second(self):
        result, _ = self._mount(extra_args=("--enable-watchers",))
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertIn("Kernel cache: names 1.0s, missing names 10.0s, attributes 0.0s",
                      result.output)

    def test_profile_overrides_reach_mount_and_echo(self):
        result, mock_mount = self._mount(
            "entry_timeout = 30\nnegative_timeout = 0"
        )
        self.assertEqual(result.exit_code, 0, msg=result.output)
        kwargs = mock_mount.call_args.kwargs
        self.assertEqual(30.0, kwargs["entry_timeout"])
        self.assertEqual(0.0, kwargs["negative_timeout"])
        self.assertIn("Kernel cache: names 30.0s, missing names 0.0s, attributes 0.0s",
                      result.output)

    def test_bad_timeout_rejected_before_mounting(self):
        result, mock_mount = self._mount("negative_timeout = -1")
        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("negative_timeout", result.output)
        mock_mount.assert_not_called()


class TestMountFuseThreads(unittest.TestCase):
    """fuse_threads: profile key and --fuse-threads/--no-fuse-threads, default off."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.runner = CliRunner()
        self.config_path = self.temp_dir / "storage.toml"

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _mount(self, profile_line="", extra_args=()):
        self.config_path.write_text(
            f"""
[mounts.threads]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
{profile_line}
backends = ["{self.temp_dir}"]
""".strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                ["mount", "--config", str(self.config_path), *extra_args, "threads"],
            )
        self.assertEqual(result.exit_code, 0, msg=result.output)
        return result, mock_mount.call_args.kwargs["fuse_threads"]

    def test_off_by_default(self):
        result, fuse_threads = self._mount()
        self.assertIs(False, fuse_threads)
        self.assertIn("FUSE loop: single-threaded", result.output)

    def test_profile_turns_it_on(self):
        result, fuse_threads = self._mount("fuse_threads = true")
        self.assertIs(True, fuse_threads)
        self.assertIn("FUSE loop: multithreaded", result.output)

    def test_flags_override_the_profile(self):
        self.assertIs(False, self._mount("fuse_threads = true", ["--no-fuse-threads"])[1])
        self.assertIs(True, self._mount("", ["--fuse-threads"])[1])

    def test_resolved_loop_mode_reaches_real_cache_copy_class(self):
        real_copy = LocalBackend.copy_to_local
        for name, setting, flags, expected_class in (
            ("default", "", (), True),
            ("explicit-off", "fuse_threads = false", (), True),
            ("threaded", "fuse_threads = true", (), False),
            ("override-off", "fuse_threads = true", ("--no-fuse-threads",), True),
            ("capped", "max_foreground_operations = 4", (), False),
            ("capped-flag", "", ("--max-foreground-operations", "6"), False),
        ):
            with self.subTest(name=name):
                root = self.temp_dir / name
                member, cache, mountpoint = (root / part for part in ("member", "cache", "mount"))
                for path in (member, cache, mountpoint):
                    path.mkdir(parents=True)
                (member / "cold").write_bytes(b"exact-mounted-copy")
                profile = root / "storage.toml"
                profile.write_text(f'''
[mounts.copy]
mountpoint = "{mountpoint}"
cache = "{cache}"
backends = ["{member}"]
streaming_reads = false
{setting}
''')
                classes = []
                returned = []

                def observe_copy(backend, virtual_path, local_path):
                    classes.append(is_interactive_request())
                    return real_copy(backend, virtual_path, local_path)

                def fake_fuse(fs, _mountpoint, **kwargs):
                    self.assertEqual(expected_class, kwargs["nothreads"])
                    try:
                        fd = fs("open", "/cold", os.O_RDONLY)
                        try:
                            returned.append(fs("read", "/cold", 1024, 0, fd))
                        finally:
                            fs("release", "/cold", fd)
                    finally:
                        fs.destroy("/")

                with patch.object(LocalBackend, "copy_to_local", new=observe_copy), \
                     patch("storage.fs.FUSE", side_effect=fake_fuse):
                    result = self.runner.invoke(
                        main, ["mount", "--config", str(profile), *flags, "copy"]
                    )
                self.assertEqual(0, result.exit_code, result.output)
                self.assertEqual([expected_class], classes)
                self.assertEqual([b"exact-mounted-copy"], returned)


class TestMountForegroundCap(unittest.TestCase):
    """max_foreground_operations: off by default, 4-128, turns on fuse_threads."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.runner = CliRunner()
        self.config_path = self.temp_dir / "storage.toml"

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _invoke(self, profile_line="", extra_args=()):
        self.config_path.write_text(
            f"""
[mounts.cap]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
{profile_line}
backends = ["{self.temp_dir}"]
""".strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main, ["mount", "--config", str(self.config_path), *extra_args, "cap"],
            )
        return result, mock_mount

    def _mount(self, profile_line="", extra_args=()):
        result, mock_mount = self._invoke(profile_line, extra_args)
        self.assertEqual(result.exit_code, 0, msg=result.output)
        kwargs = mock_mount.call_args.kwargs
        return result, kwargs["max_foreground_operations"], kwargs["fuse_threads"]

    def test_off_by_default_even_when_threaded(self):
        for line in ("", "fuse_threads = true"):
            with self.subTest(line=line):
                result, cap, _threads = self._mount(line)
                self.assertIsNone(cap)
                self.assertNotIn("FUSE callback cap", result.output)

    def test_profile_and_flag_turn_on_threads(self):
        result, cap, threads = self._mount("max_foreground_operations = 4")
        self.assertEqual((4, True), (cap, threads))
        self.assertIn("FUSE callback cap: 4", result.output)
        self.assertIn("FUSE loop: multithreaded", result.output)
        _, cap, threads = self._mount(
            "max_foreground_operations = 4", ["--max-foreground-operations", "128"],
        )
        self.assertEqual((128, True), (cap, threads))

    def test_out_of_range_rejected_before_mounting(self):
        for args in (["--max-foreground-operations", "3"],
                     ["--max-foreground-operations", "0"],
                     ["--max-foreground-operations", "129"]):
            with self.subTest(args=args):
                result, mock_mount = self._invoke("", args)
                self.assertNotEqual(0, result.exit_code)
                self.assertIn("max_foreground_operations must be an integer from 4 to 128",
                              result.output)
                self.assertIn("two demand slots", result.output)
                mock_mount.assert_not_called()
        result, mock_mount = self._invoke("max_foreground_operations = 3")
        self.assertNotEqual(0, result.exit_code)
        self.assertIn("from 4 to 128", result.output)
        mock_mount.assert_not_called()
        result, mock_mount = self._invoke('max_foreground_operations = "8"')
        self.assertNotEqual(0, result.exit_code)
        mock_mount.assert_not_called()

    def test_explicit_single_threaded_conflicts(self):
        for line, args in (("fuse_threads = false\nmax_foreground_operations = 4", ()),
                           ("max_foreground_operations = 4", ("--no-fuse-threads",))):
            with self.subTest(line=line, args=args):
                result, mock_mount = self._invoke(line, args)
                self.assertNotEqual(0, result.exit_code)
                self.assertIn("requires fuse_threads", result.output)
                mock_mount.assert_not_called()

    def test_direct_mount_rejects_bad_cap_before_mount_lock(self):
        from storage.fs import mount_storage

        member = self.temp_dir / "member"
        member.mkdir()
        for cap, threads in ((4, False), (3, True), (129, True), (True, True)):
            with self.subTest(cap=cap, threads=threads), \
                    patch("storage.fs._acquire_mount_lock_ex") as acquire, \
                    patch("storage.fs.FUSE") as fuse:
                with self.assertRaises(ValueError):
                    mount_storage(
                        str(self.temp_dir / "mnt"), self.temp_dir / "cache",
                        self.temp_dir / "state.db",
                        {"member": LocalBackend("member", str(member))}, 1024,
                        allow_other=False, fuse_threads=threads,
                        max_foreground_operations=cap,
                    )
                acquire.assert_not_called()
                fuse.assert_not_called()


class TestMountChecksumReverify(unittest.TestCase):
    """checksum_reverify_interval: profile key and flag, default 60, 0 = off."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.runner = CliRunner()
        self.config_path = self.temp_dir / "storage.toml"

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _mount(self, profile_line="", extra_args=()):
        self.config_path.write_text(
            f"""
[mounts.reverify]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
{profile_line}
backends = ["{self.temp_dir}"]
""".strip()
        )
        with patch("storage.cli_mount.mount_storage") as mock_mount:
            result = self.runner.invoke(
                main,
                ["mount", "--config", str(self.config_path), *extra_args, "reverify"],
            )
        interval = mock_mount.call_args.kwargs["checksum_reverify_interval"] if mock_mount.called else None
        return result, interval

    def test_default_once_a_minute(self):
        result, interval = self._mount()
        self.assertEqual(result.exit_code, 0, msg=result.output)
        self.assertEqual(interval, 60.0)
        self.assertIn("Hash re-verification: one file per idle member every 60.0s", result.output)

    def test_profile_and_flag(self):
        self.assertEqual(self._mount("checksum_reverify_interval = 300")[1], 300.0)
        result, interval = self._mount("checksum_reverify_interval = 300",
                                       ["--checksum-reverify-interval", "0"])
        self.assertEqual(interval, 0.0)
        self.assertIn("Hash re-verification: off", result.output)

    def test_negative_rejected_before_mounting(self):
        result, interval = self._mount("checksum_reverify_interval = -5")
        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("checksum_reverify_interval", result.output)
        self.assertIsNone(interval)


class _FakeChannel:
    def __init__(self, transport):
        self.transport = transport
        self.status_event = threading.Event()
        self.exit_status = None
        self.out = b""
        self.closed = threading.Event()

    def settimeout(self, _t):
        pass

    def get_transport(self):
        return self.transport

    def exec_command(self, command):
        member = self.transport.member
        member.commands.append(command)
        if getattr(member, "held_probe_command", None) == command:
            self.closed.wait(timeout=5)
        if getattr(member, "lost_probe_command", None) == command:
            self.transport.active = False
            raise EOFError("probe transport lost")
        rc, self.out = member.probe_results.get(command, member.fs)
        self.exit_status = rc
        if rc is not None:
            self.status_event.set()

    def recv(self, _n):
        out, self.out = self.out, b""
        return out

    def close(self):
        self.closed.set()


class _FakeProbeTransport:
    def __init__(self, member):
        self.member = member
        self.member.joined = []
        self.channels = []
        self.joined = False
        self.active = True

    def open_session(self, timeout):
        if not self.active:
            raise EOFError("probe transport lost")
        if any(not chan.closed.is_set() for chan in self.channels):
            raise RuntimeError("the previous channel was left open")
        channel = _FakeChannel(self)
        self.channels.append(channel)
        return channel

    def join(self, timeout):
        self.member.joined.append(timeout)
        self.joined = True

    def is_alive(self):
        return not self.joined or getattr(self.member, "probe_thread_stuck", False)

    def is_active(self):
        return self.active


class _FakeClient:
    """Stands in for the paramiko client the probe opens and must close."""

    def __init__(self, member):
        self.transport = _FakeProbeTransport(member)
        self.closed = False

    def get_transport(self):
        return self.transport

    def close(self):
        self.closed = True


def _fake(name, host, port=22, fs_output=b"1\n", rc=0, fail=False, *,
          path="/srv/root", registry=None, timeout=10):
    member = SSHBackend(name, host, path, "u", port=port, connect_timeout=timeout,
                        transport_registry=registry)
    member.fs = (rc, fs_output)
    member.commands = []
    member.probe_results = {}
    member.clients = []

    def open_client():
        member.probes += 1
        if fail:
            raise OSError("down")
        member.clients.append(_FakeClient(member))
        return member.clients[-1]

    member.probes = 0
    member._open_client = open_client
    return member


class TestSharedFilesystems(unittest.TestCase):
    def test_same_host_same_device_groups(self):
        backends = {
            "a": _fake("a", "h.example", fs_output=b"7\n"),
            "b": _fake("b", "h.example", fs_output=b"7\n"),
            "c": _fake("c", "h.example", fs_output=b"8\n"),
        }
        self.assertEqual([["a", "b"]], shared_filesystems(backends))

    def test_same_host_different_devices_do_not_warn(self):
        backends = {
            "a": _fake("a", "h.example", fs_output=b"7\n"),
            "b": _fake("b", "h.example", fs_output=b"8\n"),
        }
        self.assertEqual([], shared_filesystems(backends))

    def test_same_device_number_on_different_hosts_or_ports_does_not_group(self):
        backends = {
            "a": _fake("a", "h1.example", fs_output=b"7\n"),
            "b": _fake("b", "h2.example", fs_output=b"7\n"),
            "c": _fake("c", "h1.example", port=2222, fs_output=b"7\n"),
        }
        self.assertEqual([], shared_filesystems(backends))

    def test_a_member_alone_on_its_host_is_not_probed(self):
        a = _fake("a", "h1.example")
        b = _fake("b", "h2.example")
        self.assertEqual([], shared_filesystems({"a": a, "b": b}))
        self.assertEqual((0, 0), (a.probes, b.probes))

    def test_failed_probes_are_skipped(self):
        for kwargs in (dict(fail=True), dict(rc=1, fs_output=b""),
                       dict(fs_output=b"not a number\n")):
            with self.subTest(kwargs=kwargs):
                backends = {
                    "bad": _fake("bad", "h.example", **kwargs),
                    "d": _fake("d", "h.example", fs_output=b"7\n"),
                    "e": _fake("e", "h.example", fs_output=b"7\n"),
                    "f": _fake("f", "g.example", fs_output=b"7\n"),
                    "g": _fake("g", "g.example", fs_output=b"7\n"),
                }
                reachable = not kwargs.get("fail")
                expected = [["f", "g"]] if not reachable else [["d", "e"], ["f", "g"]]
                self.assertEqual(expected, shared_filesystems(backends))
                # A connection failure skips the host's other members;
                # a bad stat on a reachable host costs only that member.
                self.assertEqual(0 if kwargs.get("fail") else 1, backends["d"].probes)

    def test_bad_root_on_a_reachable_host_does_not_hide_the_others(self):
        backends = {
            "bad": _fake("bad", "h.example", rc=1, fs_output=b""),
            "d": _fake("d", "h.example", fs_output=b"7\n"),
            "e": _fake("e", "h.example", fs_output=b"7\n"),
        }
        self.assertEqual([["d", "e"]], shared_filesystems(backends))

    def test_missing_exit_status_times_out(self):
        member = _fake("a", "h.example", rc=None)
        member.connect_timeout = 0.05
        self.assertIsNone(member.filesystem_identity())

    def test_stalled_probe_releases_channel_for_healthy_roots(self):
        registry = SSHTransportRegistry()
        options = {"registry": registry, "timeout": 0.1}
        blocked = _fake("blocked", "h.example", path="/srv/blocked", **options)
        blocked.held_probe_command = "stat -L -c %d -- /srv/blocked"
        left = _fake("left", "h.example", path="/srv/left", **options)
        right = _fake("right", "h.example", path="/srv/right", **options)
        backends = {"blocked": blocked, "left": left, "right": right}
        self.assertEqual([["left", "right"]], shared_filesystems(backends))
        self.assertEqual([1, 0, 0], [member.probes for member in backends.values()])
        channels = blocked.clients[0].transport.channels
        self.assertEqual(3, len(channels))
        self.assertTrue(all(channel.closed.is_set() for channel in channels))

    def test_shared_probe_reconnects_only_after_transport_loss(self):
        for transport_lost in (False, True):
            with self.subTest(transport_lost=transport_lost):
                registry = SSHTransportRegistry()
                bad = _fake("bad", "h.example", path="/srv/bad", registry=registry,
                            rc=1, fs_output=b"")
                bad.probe_results = {
                    "stat -L -c %d -- /srv/left": (0, b"7\n"),
                    "stat -L -c %d -- /srv/right": (0, b"7\n"),
                }
                if transport_lost:
                    bad.lost_probe_command = "stat -L -c %d -- /srv/bad"
                left = _fake("left", "h.example", path="/srv/left", registry=registry,
                             fs_output=b"7\n")
                right = _fake("right", "h.example", path="/srv/right", registry=registry,
                              fs_output=b"7\n")
                backends = {"bad": bad, "left": left, "right": right}

                self.assertEqual([["left", "right"]], shared_filesystems(backends))
                self.assertEqual((1, int(transport_lost), 0),
                                 (bad.probes, left.probes, right.probes))
                self.assertTrue(all(client.closed for client in bad.clients + left.clients))

    def test_openssh_replacement_waits_for_probe_cleanup(self):
        for cleanup_fails in (False, True):
            with self.subTest(cleanup_fails=cleanup_fails):
                registry = SSHTransportRegistry()
                backends = {
                    name: SSHBackend(name, "h.example", f"/srv/{name}", "u",
                                     transport_registry=registry, ssh_transport="openssh")
                    for name in ("bad", "left", "right")
                }
                events = []

                class FakeMaster:
                    def __init__(self, *args, **kwargs):
                        self.active = True

                    def generation(self):
                        events.append("open")
                        return self

                    def is_active(self):
                        return self.active

                    def open_command(self, command, *args):
                        events.append(command)
                        if command.endswith("/srv/bad"):
                            self.active = False
                            raise EOFError("probe transport lost")
                        return 0, b"7\n"

                    def close(self):
                        if not self.active and cleanup_fails:
                            events.append("cleanup failed")
                            raise OSError("probe owner did not stop")
                        events.append("closed")

                def run_command(open_command, command, remaining, *, output_limit):
                    return open_command(command, None, None, None)

                with patch("storage.backends.openssh.OpenSSHMaster", FakeMaster), patch(
                    "storage.backends.openssh_pool.run_mux_command", side_effect=run_command,
                ):
                    if cleanup_fails:
                        with self.assertRaisesRegex(SSHProbeCleanupError, "Could not stop"):
                            shared_filesystems(backends)
                    else:
                        self.assertEqual([["left", "right"]], shared_filesystems(backends))

                expected = ["open", "stat -L -c %d -- /srv/bad"]
                if cleanup_fails:
                    expected.append("cleanup failed")
                else:
                    expected.extend([
                        "closed", "open", "stat -L -c %d -- /srv/left",
                        "stat -L -c %d -- /srv/right", "closed",
                    ])
                self.assertEqual(expected, events)

    def test_openssh_probe_replaces_live_owner_only_on_session_open_timeout(self):
        for open_times_out in (False, True):
            with self.subTest(open_times_out=open_times_out):
                registry = SSHTransportRegistry()
                backends = {
                    name: SSHBackend(name, "h.example", f"/srv/{name}", "u",
                                     transport_registry=registry, ssh_transport="openssh")
                    for name in ("bad", "left", "right")
                }
                events = []

                class FakeMaster:
                    def generation(self):
                        events.append("open master")
                        return self

                    def is_active(self):
                        return True

                    def open_command(self, command, stdin_fd, stdout_fd, stderr_fd, timeout):
                        root = command.rsplit("/", 1)[-1]
                        events.append(f"open {root}")
                        if root == "bad" and open_times_out:
                            raise TimeoutError("OpenSSH mux response timed out")

                        def wait(timeout):
                            if root == "bad":
                                raise TimeoutError("OpenSSH session wait timed out")
                            return 0

                        @contextmanager
                        def session():
                            if root != "bad":
                                os.write(stdout_fd, b"7\n")
                            yield SimpleNamespace(wait=wait)

                        return session()

                    def close(self):
                        events.append("close master")

                with patch("storage.backends.openssh.OpenSSHMaster",
                           side_effect=lambda *args, **kwargs: FakeMaster()):
                    self.assertEqual([["left", "right"]], shared_filesystems(backends))

                expected = ["open master", "open bad"]
                if open_times_out:
                    expected.extend(["close master", "open master"])
                expected.extend(["open left", "open right", "close master"])
                self.assertEqual(expected, events)

    def test_shared_failed_connect_skips_only_its_identity(self):
        registry = SSHTransportRegistry()
        bad = _fake("bad", "h.example", registry=registry, fail=True)
        skipped = _fake("skipped", "h.example", registry=registry)
        left = _fake("left", "h.example", registry=registry, timeout=1)
        right = _fake("right", "h.example", registry=registry, timeout=1)
        backends = {"bad": bad, "skipped": skipped, "left": left, "right": right}

        self.assertEqual([["left", "right"]], shared_filesystems(backends))
        self.assertEqual((1, 0, 1, 0), (bad.probes, skipped.probes, left.probes, right.probes))

    def test_startup_stops_if_probe_transport_thread_does_not_exit(self):
        member = _fake("a", "h.example")
        member.probe_thread_stuck = True
        peer = _fake("b", "h.example")
        with self.assertRaisesRegex(RuntimeError, "probe.*stop"):
            shared_filesystems({"a": member, "b": peer})
        self.assertTrue(member.clients[0].closed)
        self.assertEqual([member.connect_timeout], member.joined)

    def test_probe_uses_its_own_connection_and_closes_it(self):
        member = _fake("a", "h.example", fs_output=b"7\n")
        other = _fake("b", "h.example", fs_output=b"7\n")
        with patch.object(member._pool, "run_command") as run_command:
            self.assertEqual([["a", "b"]], shared_filesystems({"a": member, "b": other}))
            run_command.assert_not_called()
        # Nothing left open before the mount forks, and the root is quoted.
        self.assertTrue(all(c.closed for c in member.clients + other.clients))
        self.assertEqual(["stat -L -c %d -- /srv/root"], member.commands)
        # The transport thread is joined, so none is running at the fork.
        self.assertEqual([member.connect_timeout], member.joined)

    def test_local_members_group_by_st_dev(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        (root / "x").mkdir()
        (root / "y").mkdir()
        backends = {"x": LocalBackend("x", str(root / "x")),
                    "y": LocalBackend("y", str(root / "y"))}
        self.assertEqual([["x", "y"]], shared_filesystems(backends))
        devs = {str(root / "x"): 1, str(root / "y"): 2}
        with patch("storage.backends.local.os.stat",
                   side_effect=lambda p: SimpleNamespace(st_dev=devs[str(p)])):
            self.assertEqual([], shared_filesystems(backends))
        with patch("storage.backends.local.os.stat", side_effect=OSError("gone")):
            self.assertEqual([], shared_filesystems(backends))


class TestSameFilesystemWarning(unittest.TestCase):
    """The mount warns on stderr, by member name, and still mounts."""

    def setUp(self):
        self.temp_dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.temp_dir, True)
        for d in ("a", "b"):
            (self.temp_dir / d).mkdir()

    def _mount(self):
        config = self.temp_dir / "storage.toml"
        config.write_text(f"""
[mounts.sh]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
backends = ["{self.temp_dir / 'a'}", "{self.temp_dir / 'b'}"]
""".strip())
        with patch("storage.cli_mount.mount_storage") as mount:
            result = CliRunner().invoke(main, ["mount", "--config", str(config), "sh"])
        self.assertEqual(result.exit_code, 0, msg=result.output + result.stderr)
        mount.assert_called_once()
        return result

    def test_mount_recovers_from_unanswered_channel_open(self):
        config = self.temp_dir / "storage.toml"
        config.write_text(f"""
[mounts.sh]
mountpoint = "{self.temp_dir / 'mnt'}"
cache = "{self.temp_dir / 'cache'}"
backends = [
  "ssh://u@h.example:/bad",
  "ssh://u@h.example:/left",
  "ssh://u@h.example:/right",
]
""")
        for refused in (False, True):
            with self.subTest(refused=refused):
                clients = []
                opened = []

                def open_client(backend):
                    self.assertTrue(all(c.closed and c.transport.joined for c in clients))
                    member = SimpleNamespace(commands=[], probe_results={}, fs=(0, b"7\n"))
                    client = _FakeClient(member)
                    clients.append(client)
                    opened.append(str(backend.remote_path))
                    if len(clients) == 1:
                        open_session = client.transport.open_session

                        def first_transport_open(timeout):
                            if not refused:
                                assert client.transport.is_active()
                                raise paramiko.SSHException("Timeout opening channel.")
                            client.transport.open_session = open_session
                            raise paramiko.ChannelException(1, "Administratively prohibited")

                        client.transport.open_session = first_transport_open
                    return client

                def mount_storage(*args, **kwargs):
                    self.assertTrue(all(c.closed and c.transport.joined for c in clients))

                with patch.object(SSHBackend, "_open_client", autospec=True,
                                  side_effect=open_client), \
                     patch("storage.cli_mount.mount_storage", side_effect=mount_storage) as mount:
                    result = CliRunner().invoke(main, ["mount", "--config", str(config), "sh"])

                self.assertEqual(0, result.exit_code, result.output)
                mount.assert_called_once()
                expected_opens = ["/bad"] if refused else ["/bad", "/left"]
                self.assertEqual(expected_opens, opened)
                self.assertEqual(
                    ["stat -L -c %d -- /left", "stat -L -c %d -- /right"],
                    [command for client in clients for command in client.transport.member.commands],
                )
                self.assertIn("Warning: members remote1, remote2 store on the same filesystem",
                              result.stderr)

    def test_warns_by_name_on_stderr_without_paths(self):
        result = self._mount()
        warnings = [l for l in result.stderr.splitlines() if l.startswith("Warning:")]
        self.assertEqual(
            ["Warning: members local0, local1 store on the same filesystem; "
             "replicas on it do not protect against that filesystem failing."],
            warnings,
        )
        self.assertNotIn(str(self.temp_dir), "\n".join(warnings))
        self.assertNotIn("Warning:", result.stdout)

    def test_distinct_filesystems_do_not_warn(self):
        devs = {str((self.temp_dir / "a").resolve()): 1, str((self.temp_dir / "b").resolve()): 2}
        with patch.object(LocalBackend, "filesystem_identity", autospec=True,
                          side_effect=lambda member: ("", 0, devs[str(member.root_path)])):
            result = self._mount()
        self.assertNotIn("Warning:", result.stderr)

import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

import click

from storage.backends.local import LocalBackend
from storage.backends.ssh import SSHBackend
from storage.models import StreamingKeepAfterClose
from storage.mount_profiles import (
    _load_mount_profile_settings,
    _optional_profile_float,
    _optional_profile_int,
    create_storage_members,
    parse_keep_after_close,
    parse_size,
    resolve_member_configuration,
    resolve_mount_configuration,
    split_storage_member_specs,
)
from storage.pathing import resolve_path
from storage.streaming_settings import parse_read_ahead_window


class TestParseSize(unittest.TestCase):
    def test_parse_gigabytes(self):
        self.assertEqual(10 * 1024 ** 3, parse_size("10G"))

    def test_parse_megabytes(self):
        self.assertEqual(500 * 1024 ** 2, parse_size("500M"))

    def test_parse_kilobytes(self):
        self.assertEqual(100 * 1024, parse_size("100K"))

    def test_parse_terabytes(self):
        self.assertEqual(1024 ** 4, parse_size("1T"))

    def test_parse_plain_bytes(self):
        self.assertEqual(1024, parse_size("1024"))

    def test_parse_float(self):
        self.assertEqual(int(2.5 * 1024 ** 3), parse_size("2.5G"))

    def test_parse_invalid_raises(self):
        with self.assertRaises(ValueError):
            parse_size("abc")

    def test_parse_empty_raises(self):
        with self.assertRaises(ValueError):
            parse_size("")


class TestSplitStorageMemberSpecs(unittest.TestCase):
    def test_local_paths_separated(self):
        local, remote = split_storage_member_specs(["/local/path"])
        self.assertEqual(("/local/path",), local)
        self.assertEqual((), remote)

    def test_ssh_urls_separated(self):
        local, remote = split_storage_member_specs(["ssh://user@host:/path"])
        self.assertEqual((), local)
        self.assertEqual(("ssh://user@host:/path",), remote)

    def test_rsync_urls_separated(self):
        local, remote = split_storage_member_specs(["rsync://user@host:/path"])
        self.assertEqual((), local)
        self.assertEqual(("rsync://user@host:/path",), remote)

    def test_mixed_specs_split(self):
        specs = ["/local/one", "ssh://user@host:/remote", "/local/two", "rsync://user@host2:/other"]
        local, remote = split_storage_member_specs(specs)
        self.assertEqual(("/local/one", "/local/two"), local)
        self.assertEqual(("ssh://user@host:/remote", "rsync://user@host2:/other"), remote)


class TestOptionalProfileFloat(unittest.TestCase):
    def test_float_value_returned(self):
        profile = {"ttl": 3.5}
        result = _optional_profile_float(profile, "ttl", "test")
        self.assertEqual(3.5, result)

    def test_int_value_coerced(self):
        profile = {"ttl": 5}
        result = _optional_profile_float(profile, "ttl", "test")
        self.assertIsInstance(result, float)
        self.assertEqual(5.0, result)

    def test_none_returns_none(self):
        profile = {}
        result = _optional_profile_float(profile, "ttl", "test")
        self.assertIsNone(result)

    def test_string_raises(self):
        profile = {"ttl": "fast"}
        with self.assertRaises(click.ClickException):
            _optional_profile_float(profile, "ttl", "test")

    def test_bool_true_raises(self):
        profile = {"ttl": True}
        with self.assertRaises(click.ClickException):
            _optional_profile_float(profile, "ttl", "test")

    def test_bool_false_raises(self):
        profile = {"ttl": False}
        with self.assertRaises(click.ClickException):
            _optional_profile_float(profile, "ttl", "test")


class TestOptionalProfileInt(unittest.TestCase):
    def test_returns_none_when_missing(self):
        self.assertIsNone(_optional_profile_int({}, "workers", "test"))

    def test_returns_int(self):
        self.assertEqual(4, _optional_profile_int({"workers": 4}, "workers", "test"))

    def test_raises_for_float(self):
        with self.assertRaises(click.ClickException):
            _optional_profile_int({"workers": 2.5}, "workers", "test")

    def test_raises_for_string(self):
        with self.assertRaises(click.ClickException):
            _optional_profile_int({"workers": "4"}, "workers", "test")

    def test_bool_true_raises(self):
        with self.assertRaises(click.ClickException):
            _optional_profile_int({"workers": True}, "workers", "test")

    def test_bool_false_raises(self):
        with self.assertRaises(click.ClickException):
            _optional_profile_int({"workers": False}, "workers", "test")


class TestProfileSettingsReaddirTTL(unittest.TestCase):
    def test_readdir_ttl_loaded_from_profile(self):
        toml_content = '''
[mounts.test]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
readdir_ttl = 5.0
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            settings = _load_mount_profile_settings(config_path, "test")
            self.assertEqual(5.0, settings["readdir_ttl"])
        finally:
            config_path.unlink()

    def test_enable_watchers_loaded_from_profile(self):
        toml_content = '''
[mounts.test]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
enable_watchers = true
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            settings = _load_mount_profile_settings(config_path, "test")
            self.assertTrue(settings["enable_watchers"])
        finally:
            config_path.unlink()


class TestParseReadAheadWindow(unittest.TestCase):
    def test_size_strings(self):
        self.assertEqual(4 * 1024 ** 2, parse_read_ahead_window("4M"))
        self.assertEqual(0, parse_read_ahead_window(" 0 "))

    def test_non_negative_integers_are_bytes(self):
        # streaming.get reports an int; a JSON client can send it back.
        for value in (0, 1, 4 * 1024 ** 2, 2 ** 63 - 1):
            with self.subTest(value=value):
                self.assertEqual(value, parse_read_ahead_window(value))

    def test_strings_are_exact_and_truncate_to_whole_bytes(self):
        # parse_size goes through float and would round this up to 1024.
        self.assertEqual(1023, parse_read_ahead_window("0.999999999999999999K"))
        self.assertEqual(2560 * 1024, parse_read_ahead_window("2.5m"))
        self.assertEqual(1, parse_read_ahead_window("1.9"))
        self.assertEqual(8796082027091, parse_read_ahead_window("7.99999T"))
        self.assertEqual(7, parse_read_ahead_window("0" * 5000 + "7"))

    def test_bad_values_rejected(self):
        for value in (-1, True, False, 4.0, None, [4], "", "-1M", "25%", "4X", "8E",
                      2 ** 63, "8388608T", "9" * 41, "0." + "1" * 41):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    parse_read_ahead_window(value)


class TestParseKeepAfterClose(unittest.TestCase):
    def test_bytes_and_percent_list(self):
        spec = parse_keep_after_close("4M,50%")
        self.assertEqual((4 * 1024 ** 2,), spec.byte_thresholds)
        self.assertEqual((Fraction(50),), spec.percent_thresholds)

    def test_whitespace_and_decimals(self):
        spec = parse_keep_after_close(" 512k , 12.5% ,1024 ")
        self.assertEqual((512 * 1024, 1024), spec.byte_thresholds)
        self.assertEqual((Fraction(25, 2),), spec.percent_thresholds)

    def test_threshold_is_whichever_is_reached_first(self):
        spec = parse_keep_after_close("4M,50%")
        self.assertEqual(4 * 1024 ** 2, spec.threshold(100 * 1024 ** 2))
        self.assertEqual(1024 ** 2, spec.threshold(2 * 1024 ** 2))
        # Percentages round down.
        self.assertEqual(1, spec.threshold(3))

    def test_all_uses_the_largest_threshold_capped_at_the_file_size(self):
        spec = parse_keep_after_close(" all: 32M , 30% ")
        mib = 1024 ** 2
        self.assertEqual(32 * mib, spec.threshold(64 * mib))
        self.assertEqual(644_245_095, spec.threshold(2048 * mib))
        self.assertEqual(9, spec.threshold(9))
        self.assertEqual(0, spec.threshold(0))
        self.assertEqual(1, parse_keep_after_close("all:30%").threshold(1))
        self.assertEqual(0, parse_keep_after_close("all:0,0%").threshold(mib))

    def test_all_prefix_ignores_case_and_space_before_colon(self):
        for value in ("ALL:32M,30%", "All:32M,30%", "all :32M,30%", " aLl\t: 32M , 30% "):
            with self.subTest(value=value):
                spec = parse_keep_after_close(value)
                self.assertTrue(spec.match_all)
                self.assertEqual((32 * 1024 ** 2,), spec.byte_thresholds)
                self.assertEqual((Fraction(30),), spec.percent_thresholds)

    def test_percent_precision_is_bounded(self):
        self.assertEqual((Fraction(1, 10 ** 6),),
                         parse_keep_after_close("all:0.000001%").percent_thresholds)
        self.assertEqual((Fraction(100),), parse_keep_after_close("0" * 5000 + "100%").percent_thresholds)
        self.assertEqual((Fraction(101, 2),), parse_keep_after_close("050.500000%").percent_thresholds)
        # Trailing zeros are not significant, and any realistic precision parses.
        self.assertEqual((Fraction(50),), parse_keep_after_close("50.0000000%").percent_thresholds)
        self.assertEqual((Fraction(123456789, 10 ** 7),),
                         parse_keep_after_close("4M,12.3456789%").percent_thresholds)
        self.assertEqual((Fraction(1, 10 ** 100),),
                         parse_keep_after_close("0." + "0" * 99 + "1" + "0" * 5000 + "%").percent_thresholds)
        for value in ("0." + "0" * 100 + "1%", "all:0." + "0" * 4299 + "1%", "1" + "0" * 5000 + "%",
                      "0" * 5000 + "101%", "100.000001%"):
            with self.subTest(value=value[:40]):
                with self.assertRaises(ValueError):
                    parse_keep_after_close(value)
        with self.assertRaisesRegex(ValueError, "more than 100 significant decimal places"):
            parse_keep_after_close("all:32M,0." + "1" * 101 + "%")

    def test_unknown_term_error_names_the_expected_form(self):
        with self.assertRaisesRegex(ValueError, r"'lots'.*such as all:32M,30%"):
            parse_keep_after_close("lots")
        # A second prefix, or a misspelled one, is a bad term, not a mode.
        for value in ("all:32M,ALL:30%", "allx:32M", "a ll:32M"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "such as all:32M,30%"):
                    parse_keep_after_close(value)

    def test_zero_means_any_read(self):
        self.assertEqual(0, parse_keep_after_close("0").threshold(10 * 1024 ** 3))
        self.assertEqual(0, parse_keep_after_close("0%").threshold(10 * 1024 ** 3))

    def test_full_percent_is_whole_file(self):
        self.assertEqual(12345, parse_keep_after_close("100%").threshold(12345))

    def test_percent_of_empty_file_is_zero(self):
        self.assertEqual(0, parse_keep_after_close("50%").threshold(0))
        self.assertEqual(0, parse_keep_after_close("4M,50%").threshold(0))

    def test_bad_values_rejected(self):
        for value in ("", " ", ",", "4M,", ",50%", "-1M", "-5%", "101%", "100.5%",
                      "abc", "4X", "1/2%", "infM", "nan%", "50 %", "4M;50%", "0x10",
                      "all:", "ALL :", "all:,30%", "all:32M,all:30%", "\uff14M", "\u0665\u0660%"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    parse_keep_after_close(value)

    def test_model_rejects_empty_and_out_of_range(self):
        with self.assertRaises(ValueError):
            StreamingKeepAfterClose()
        with self.assertRaises(ValueError):
            StreamingKeepAfterClose(byte_thresholds=(-1,))
        with self.assertRaises(ValueError):
            StreamingKeepAfterClose(percent_thresholds=(Fraction(101),))


class TestResolvedMountConfig(unittest.TestCase):
    def _resolve(self, **overrides):
        """Helper to call resolve_mount_configuration with sensible defaults."""
        defaults = dict(
            mount_target="/mnt/test",
            backing_paths=["/srv/data"],
            config_path=None,
            cache="/tmp/cache",
            cache_size=None,
            database=None,
            workers=None,
            remote=[],
            key_file=None,
            foreground=None,
            allow_other=None,
            debug=None,
            streaming_reads=None,
            streaming_chunk_size=None,
            max_streaming_sessions=None,
            readdir_ttl=None,
            enable_watchers=None,
        )
        defaults.update(overrides)
        return resolve_mount_configuration(**defaults)

    def test_profile_can_select_openssh_for_mixed_members(self):
        config_path = self._profile('ssh_transport = "openssh"\n')
        config = self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)
        self.assertEqual("openssh", config.ssh_transport)
        self.assertEqual("paramiko", self._resolve().ssh_transport)
        backends = create_storage_members(
            ("ssh://user@alias:/one", "rsync://user@alias:/two", "ssh://user@other:/three"),
            config.key_file, announce=False, ssh_transport=config.ssh_transport,
        )
        try:
            first, second, third = backends.values()
            self.assertIs(first.io_capacity_scope(), second.io_capacity_scope())
            self.assertIsNot(first.io_capacity_scope(), third.io_capacity_scope())
            self.assertTrue(first.requires_pull_revalidation())
            self.assertEqual(first.push_invalidation_spec().group_key,
                             second.push_invalidation_spec().group_key)
        finally:
            for backend in backends.values():
                backend.close()

    def test_profile_rejects_unknown_ssh_transport(self):
        config_path = self._profile('ssh_transport = "automatic"\n')
        with self.assertRaisesRegex(click.ClickException, "ssh_transport"):
            self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)

    def test_readdir_ttl_defaults_to_none_following_revalidate_after(self):
        config = self._resolve()
        self.assertIsNone(config.readdir_ttl)
        self.assertEqual(3600.0, config.listing_max_stale)

    def test_mount_can_supply_members_for_an_identity_only_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            profile = Path(directory) / "storage.toml"
            profile.write_text('[mounts.test]\nmountpoint = "/mnt/test"\ncache = "/tmp/test-cache"\n')
            resolved = self._resolve(mount_target="test", cache=None, config_path=profile)
            self.assertEqual(("/srv/data",), resolved.member_specs)
            self.assertEqual("/mnt/test", resolved.mountpoint)
            self.assertEqual("/tmp/test-cache", resolved.cache)
            with self.assertRaisesRegex(click.ClickException, "does not define any storage members"):
                resolve_member_configuration("test", profile, (), None, None)

    def test_listing_max_stale_from_profile_and_validated(self):
        config_path = self._profile("listing_max_stale = 600\n")
        config = self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)
        self.assertEqual(600.0, config.listing_max_stale)
        for bad in ("-1", "nan", "inf", '"1h"'):
            config_path = self._profile(f"listing_max_stale = {bad}\n")
            with self.subTest(value=bad), self.assertRaises(click.ClickException):
                self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)

    def test_readdir_ttl_rejects_negative_nan_and_infinity(self):
        for bad in (-1.0, float("nan"), float("inf")):
            with self.subTest(value=bad), self.assertRaises(click.ClickException):
                self._resolve(readdir_ttl=bad)

    def test_download_worker_limits_out_of_range_are_rejected(self):
        for limit in (0, -1, True):
            with self.subTest(limit=limit), self.assertRaises(click.ClickException):
                self._resolve(max_download_workers=limit)
        for value in ("0", "-1", "true"):
            config_path = self._profile(f"max_download_workers = {value}\n")
            with self.subTest(value=value), self.assertRaises(click.ClickException):
                self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)

    def test_enable_watchers_defaults_to_false(self):
        config = self._resolve()
        self.assertFalse(config.enable_watchers)

    def test_member_specs_merge_local_and_remote_inputs(self):
        config = self._resolve(remote=["ssh://user@host:/remote"])
        self.assertEqual(("/srv/data", "ssh://user@host:/remote"), config.member_specs)

    def test_streaming_keep_after_close_defaults_to_none(self):
        self.assertIsNone(self._resolve().streaming_keep_after_close)

    def test_streaming_keep_after_close_from_cli_overrides_profile(self):
        toml_content = '''
[mounts.prof]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
streaming_keep_after_close = "8M,25%"
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            from_profile = self._resolve(
                mount_target="prof", backing_paths=[], config_path=config_path,
            )
            self.assertEqual("8M,25%", from_profile.streaming_keep_after_close)
            from_cli = self._resolve(
                mount_target="prof", backing_paths=[], config_path=config_path,
                streaming_keep_after_close="0",
            )
            self.assertEqual("0", from_cli.streaming_keep_after_close)
        finally:
            config_path.unlink()

    def test_readdir_ttl_from_cli_overrides_profile(self):
        toml_content = '''
[mounts.prof]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
readdir_ttl = 5.0
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            config = self._resolve(
                mount_target="prof",
                backing_paths=[],
                config_path=Path(config_path),
                readdir_ttl=2.0,
            )
            self.assertEqual(2.0, config.readdir_ttl)
        finally:
            Path(config_path).unlink()

    def test_revalidate_after_defaults_to_60(self):
        self.assertEqual(60.0, self._resolve().revalidate_after)

    def test_bulk_capacity_wait_defaults_off_and_cli_overrides_profile(self):
        self.assertIsNone(self._resolve().bulk_capacity_wait_timeout)
        profile = self._profile("bulk_capacity_wait_timeout = 2.5\n")
        from_profile = self._resolve(
            mount_target="prof", backing_paths=[], config_path=profile,
        )
        self.assertEqual(2.5, from_profile.bulk_capacity_wait_timeout)
        self.assertEqual(0.0, self._resolve(
            mount_target="prof", backing_paths=[], config_path=profile,
            bulk_capacity_wait_timeout=0,
        ).bulk_capacity_wait_timeout)
        self.assertEqual(0.25, self._resolve(
            mount_target="prof", backing_paths=[], config_path=profile,
            bulk_capacity_wait_timeout=0.25,
        ).bulk_capacity_wait_timeout)

    def test_bulk_capacity_wait_rejects_invalid_values(self):
        for bad in (-1.0, float("nan"), float("inf")):
            with self.subTest(cli=bad), self.assertRaises(click.ClickException):
                self._resolve(bulk_capacity_wait_timeout=bad)
        for bad in ('-1', 'nan', 'inf', 'true', '"5"'):
            profile = self._profile(f"bulk_capacity_wait_timeout = {bad}\n")
            with self.subTest(profile=bad), self.assertRaises(click.ClickException):
                self._resolve(mount_target="prof", backing_paths=[], config_path=profile)

    def test_revalidate_after_from_profile_and_cli_override(self):
        toml_content = '''
[mounts.prof]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
revalidate_after = 300
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            from_profile = self._resolve(
                mount_target="prof", backing_paths=[], config_path=config_path,
            )
            self.assertEqual(300.0, from_profile.revalidate_after)
            from_cli = self._resolve(
                mount_target="prof", backing_paths=[], config_path=config_path,
                revalidate_after=0.0,
            )
            self.assertEqual(0.0, from_cli.revalidate_after)
        finally:
            config_path.unlink()

    def test_kernel_timeouts_default_to_none(self):
        config = self._resolve()
        self.assertIsNone(config.entry_timeout)
        self.assertIsNone(config.negative_timeout)

    def _profile(self, body):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write('''
[mounts.prof]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data"]
''' + body)
        path = Path(f.name)
        self.addCleanup(path.unlink)
        return path

    def test_kernel_timeouts_from_profile(self):
        config_path = self._profile("entry_timeout = 15.5\nnegative_timeout = 0\n")
        config = self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)
        self.assertEqual(15.5, config.entry_timeout)
        self.assertEqual(0.0, config.negative_timeout)

    def test_kernel_timeouts_reject_negative_nan_infinity_and_strings(self):
        for key in ("entry_timeout", "negative_timeout"):
            for bad in ("-1", "nan", "inf", '"60"', "true"):
                config_path = self._profile(f"{key} = {bad}\n")
                with self.subTest(key=key, value=bad), self.assertRaises(click.ClickException):
                    self._resolve(mount_target="prof", backing_paths=[], config_path=config_path)

    def test_revalidate_after_rejects_negative_nan_and_infinity(self):
        for bad in (-1.0, float("nan"), float("inf")):
            with self.assertRaises(click.ClickException):
                self._resolve(revalidate_after=bad)


class TestResolvedMemberConfig(unittest.TestCase):
    def test_explicit_member_specs_require_names_and_cache_root(self):
        resolved = resolve_member_configuration(
            profile_name=None,
            config_path=None,
            member_specs=["local0=/srv/data", "remote0=ssh://user@host:/remote"],
            key_file="/tmp/key",
            cache_root=Path("/tmp/cache"),
        )

        self.assertEqual(("/srv/data", "ssh://user@host:/remote"), resolved.member_specs)
        self.assertEqual(("local0", "remote0"), resolved.member_names)
        self.assertEqual("/tmp/key", resolved.key_file)
        self.assertEqual(Path("/tmp/cache"), resolved.cache_root)
        self.assertIsNone(resolved.profile_name)

    def test_profile_name_loads_members_from_config(self):
        toml_content = '''
[mounts.test]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = ["/srv/data", "ssh://user@host:/remote"]
key_file = "/tmp/profile-key"
'''
        with tempfile.NamedTemporaryFile(mode='w', suffix='.toml', delete=False) as f:
            f.write(toml_content)
            config_path = Path(f.name)

        try:
            resolved = resolve_member_configuration(
                profile_name="test",
                config_path=config_path,
                member_specs=[],
                key_file=None,
                cache_root=None,
            )
            self.assertEqual(("/srv/data", "ssh://user@host:/remote"), resolved.member_specs)
            self.assertEqual(("local0", "remote0"), resolved.member_names)
            self.assertEqual("/tmp/profile-key", resolved.key_file)
            self.assertEqual(Path("/tmp/cache"), resolved.cache_root)
            self.assertEqual("test", resolved.profile_name)
            self.assertEqual(config_path, resolved.profile_source)
        finally:
            config_path.unlink()

    def test_profile_and_explicit_members_conflict(self):
        with self.assertRaises(click.ClickException):
            resolve_member_configuration(
                profile_name="test",
                config_path=None,
                member_specs=["local0=/srv/data"],
                key_file=None,
                cache_root=None,
            )

    def test_explicit_members_require_cache_root(self):
        with self.assertRaises(click.ClickException):
            resolve_member_configuration(
                profile_name=None,
                config_path=None,
                member_specs=["local0=/srv/data"],
                key_file=None,
                cache_root=None,
            )

    def test_explicit_members_require_stable_names(self):
        with self.assertRaises(click.ClickException):
            resolve_member_configuration(
                profile_name=None,
                config_path=None,
                member_specs=["/srv/data"],
                key_file=None,
                cache_root=Path("/tmp/cache"),
            )

    def test_explicit_members_reject_noncanonical_name_gaps(self):
        with self.assertRaises(click.ClickException):
            resolve_member_configuration(
                profile_name=None,
                config_path=None,
                member_specs=["local1=/srv/data"],
                key_file=None,
                cache_root=Path("/tmp/cache"),
            )

    def test_mount_member_capacity_is_shared_only_inside_one_compatible_group(self):
        specs = (
            "ssh://user@host:/left", "rsync://user@host:/right",
            "ssh://other@host:/third", "ssh://user@alias:/fourth",
        )
        backends = create_storage_members(specs, None, announce=False,
                                          bulk_capacity_wait_timeout=1)
        separate = create_storage_members(specs[:1], None, announce=False)
        try:
            scopes = [backend.io_capacity_scope() for backend in backends.values()]
            self.assertIs(scopes[0], scopes[1])
            self.assertEqual(len(set(scopes)), 3)
            self.assertIsNot(scopes[0], separate["remote0"].io_capacity_scope())
        finally:
            for backend in [*backends.values(), *separate.values()]:
                backend.close()

    def test_create_storage_members_handles_interleaved_specs_without_name_mismatch(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            local_a = Path(temp_dir) / "local-a"
            local_b = Path(temp_dir) / "local-b"
            local_a.mkdir()
            local_b.mkdir()

            backends = create_storage_members(
                [
                    str(local_a),
                    "ssh://user@example.com:/remote",
                    str(local_b),
                ],
                key_file=None,
                announce=False,
            )

            self.assertIsInstance(backends["local0"], LocalBackend)
            self.assertIsInstance(backends["remote0"], SSHBackend)
            self.assertIsInstance(backends["local1"], LocalBackend)


class TestMemberDisplayNames(unittest.TestCase):
    def _profile(self, backends):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "storage.toml"
        path.write_text('''
[mounts.test]
mountpoint = "/mnt/test"
cache = "/tmp/cache"
backends = [
''' + backends + "\n]\n")
        return path

    def test_named_tables_preserve_numbered_backend_identities(self):
        profile = self._profile('''
  { spec = "ssh://alice@host:/one", name = "jpg" },
  { spec = "/srv/fast", name = "Fast local" },
  "ssh://bob@host:/two",
  { spec = "ssh://carol@host:/three", name = "Archive" },''')
        settings = _load_mount_profile_settings(profile, "test")
        self.assertEqual(("/srv/fast",), settings["backing_paths"])
        self.assertEqual(("ssh://alice@host:/one", "ssh://bob@host:/two", "ssh://carol@host:/three"), settings["remote"])
        self.assertEqual(("Fast local",), settings["local_display_names"])
        self.assertEqual(("jpg", None, "Archive"), settings["remote_display_names"])
        resolved = resolve_member_configuration("test", profile, (), None, None)
        self.assertEqual(("local0", "remote0", "remote1", "remote2"), resolved.member_names)
        self.assertEqual(("Fast local", "jpg", None, "Archive"), resolved.member_display_names)
        remote = create_storage_members(resolved.member_specs[1:], None, announce=False,
                                        display_names=resolved.member_display_names[1:])
        self.assertEqual(("remote0", "remote1", "remote2"), tuple(remote))
        self.assertEqual("jpg (remote0)", remote["remote0"].label)
        self.assertEqual("remote1", remote["remote1"].label)
        self.assertEqual("jpg", remote["remote0"].get_info().display_name)
        path = resolve_path("/photo.jpg", remote, lambda p: Path("/cache") / p.lstrip("/"))
        self.assertEqual("/photo.jpg", path.canonical_path)
        self.assertIsNone(path.backend_name)

    def test_duplicate_and_invalid_labels_fail(self):
        for entries in (
            '{ spec = "ssh://u@h:/one", name = "Archive" }, { spec = "ssh://u@h:/two", name = "archive" },',
            '{ spec = "ssh://u@h:/one", name = "  " },',
            '{ spec = "ssh://u@h:/one", name = "bad\\nname" },',
            '{ spec = "ssh://u@h:/one", name = "' + 'x' * 81 + '" },',
            '{ spec = "ssh://u@h:/one", name = 7 },',
            '{ spec = "ssh://u@h:/one" },',
        ):
            with self.subTest(entries=entries), self.assertRaises(click.ClickException):
                _load_mount_profile_settings(self._profile(entries), "test")


if __name__ == "__main__":
    unittest.main()

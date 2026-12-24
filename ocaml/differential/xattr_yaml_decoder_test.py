"""The decoder adapter's encoding, checked without touching any file."""

import contextlib
import datetime
import io
import sys
import unittest
from unittest import mock

import yaml

from ocaml.differential import xattr_yaml_decoder as adapter
from storage.file_config import FileConfig


class Encoding(unittest.TestCase):
    def test_modelled_values(self):
        self.assertEqual(adapter.encode(None), b"n")
        self.assertEqual(adapter.encode(True), b"t")
        self.assertEqual(adapter.encode(False), b"f")
        self.assertEqual(adapter.encode(0), b"i0;")
        self.assertEqual(adapter.encode(-12), b"i-12;")
        self.assertEqual(adapter.encode(10 ** 30), b"i1" + b"0" * 30 + b";")
        self.assertEqual(adapter.encode("é\n"), b"s3:\xc3\xa9\n")
        self.assertEqual(adapter.encode([1, "a", []]), b"l3:i1;s1:al0:")
        self.assertEqual(adapter.encode({"k": {1: None}}), b"d1:s1:kd1:i1;n")

    def test_other_types_are_named_not_approximated(self):
        self.assertEqual(adapter.encode(0.5), b"o5:float")
        self.assertEqual(adapter.encode(datetime.date(2020, 1, 1)), b"o13:datetime.date")
        self.assertEqual(adapter.encode(b"x"), b"o5:bytes")
        self.assertEqual(adapter.encode({1, 2}), b"o3:set")
        self.assertEqual(adapter.encode((1, 2)), b"o5:tuple")
        self.assertEqual(adapter.encode("\ud800"), b"o19:str with surrogates")

    def test_a_subclass_is_not_its_base_type(self):
        class Text(str):
            pass

        class Table(dict):
            pass

        self.assertEqual(adapter.encode(Text("x"))[:1], b"o")
        self.assertEqual(adapter.encode(Table())[:1], b"o")

    def test_a_container_inside_itself_ends_the_walk(self):
        table = {}
        table["self"] = table
        self.assertEqual(adapter.encode(table), b"d1:s4:selfo14:recursive dict")
        ring = []
        ring.append(ring)
        self.assertEqual(adapter.encode(ring), b"l1:o14:recursive list")
        # The same thing through a YAML alias, as a config can carry it.
        self.assertEqual(adapter.encode(yaml.safe_load("&loop {self: *loop}")), b"d1:s4:selfo14:recursive dict")

    def test_a_shared_container_is_not_recursive(self):
        shared = [1]
        self.assertEqual(adapter.encode([shared, shared]), b"l2:l1:i1;l1:i1;")

    def test_an_integer_python_cannot_print(self):
        # YAML reads hexadecimal of any length; str() stops at 4300 digits.
        huge = yaml.safe_load("0x" + "f" * 3600)
        with self.assertRaises(ValueError):
            str(huge)
        self.assertEqual(adapter.encode({"n": huge}), b"d1:s1:no22:int too large to print")

    def test_a_value_nested_too_deeply_to_walk(self):
        deep = []
        for _ in range(sys.getrecursionlimit() * 2):
            deep = [deep]
        with self.assertRaises(RecursionError):
            adapter.encode(deep)
        self.assertEqual(adapter.encode_field(deep), b"o23:value nested too deeply")

    def test_shared_values_are_cut_off_at_the_limit(self):
        # What nested YAML aliases build: ten references to a list of ten
        # references, nine deep. A handful of objects, a billion leaves.
        shared = ["x"] * 10
        for _ in range(8):
            shared = [shared] * 10
        self.assertEqual(adapter.encode_field(shared), b"o23:value too large to send")

    def test_the_limit_is_on_what_is_sent_not_on_sharing(self):
        shared = ["x"] * 10
        self.assertEqual(adapter.encode_field([shared, shared]), b"l2:" + (b"l10:" + b"s1:x" * 10) * 2)
        exactly = "y" * (adapter.MAX_FIELD_BYTES - len(b"s%d:" % adapter.MAX_FIELD_BYTES))
        sent = adapter.encode_field(exactly)
        self.assertEqual(len(sent), adapter.MAX_FIELD_BYTES)
        # Not assertEqual: a megabyte of difference is not worth printing.
        self.assertTrue(sent == b"s1048567:" + exactly.encode("ascii"), "a value at the limit is sent whole")
        self.assertEqual(adapter.encode_field(exactly + "y"), b"o23:value too large to send")

    def test_every_byte_sent_is_counted_once(self):
        # One value through each branch of `encode`. A branch that did not
        # count its bytes would leave some of an exact budget unspent, and
        # enough values of that kind would then get past the limit.
        table = {}
        table["self"] = table
        ring = []
        ring.append(ring)
        values = [
            None, True, False, 0, -12, yaml.safe_load("0x" + "f" * 3600), "é\n", "\ud800", 0.5,
            datetime.date(2020, 1, 1), [], {}, [1, "a", [None, [True]]], {"k": {1: [0.5]}, 2: "v"},
            table, ring,
        ]
        for value in values:
            sent = adapter.encode(value)
            with self.subTest(sent=sent[:40]):
                exact = [len(sent)]
                self.assertEqual(adapter.encode(value, budget=exact), sent)
                self.assertEqual(exact, [0])
                with self.assertRaises(adapter._TooLarge):
                    adapter.encode(value, budget=[len(sent) - 1])


class Records(unittest.TestCase):
    def record(self, **behavior) -> bytes:
        with mock.patch.object(adapter, "get_file_config", **behavior):
            return adapter.record_for("t/a")

    def test_no_config(self):
        self.assertEqual(self.record(return_value=None), b"A")

    def test_a_config_is_its_seven_fields_in_declaration_order(self):
        config = FileConfig(replica_count=-1, preferred_backends=["m0"], custom={"k": 1})
        self.assertEqual(
            self.record(return_value=config),
            b"Cd7:s13:replica_counti-1;s18:preferred_backendsl1:s2:m0s9:encryptedf"
            b"s19:encryption_backendsl0:s12:recomputablefs13:recompute_cmdns6:customd1:s1:ki1;",
        )

    def test_one_unwalkable_field_does_not_lose_the_others(self):
        deep = []
        for _ in range(sys.getrecursionlimit() * 2):
            deep = [deep]
        self.assertEqual(
            self.record(return_value=FileConfig(replica_count=4, preferred_backends=deep, custom={"k": 1})),
            b"Cd7:s13:replica_counti4;s18:preferred_backendso23:value nested too deeply"
            b"s9:encryptedfs19:encryption_backendsl0:s12:recomputablefs13:recompute_cmdns6:customd1:s1:ki1;",
        )

    def test_an_exception_is_named_as_a_traceback_names_it(self):
        self.assertEqual(self.record(side_effect=TypeError("x")), b"Es9:TypeError")
        self.assertEqual(self.record(side_effect=yaml.parser.ParserError()), b"Es23:yaml.parser.ParserError")


class CommandLine(unittest.TestCase):
    def run_main(self, arguments, **behavior):
        output = io.BytesIO()
        errors = io.StringIO()
        stdout = mock.Mock(buffer=output)
        with mock.patch.object(adapter, "get_file_config", **behavior), \
                mock.patch.object(adapter.sys, "stdout", stdout), contextlib.redirect_stderr(errors):
            status = adapter.main(arguments)
        return status, output.getvalue(), errors.getvalue()

    def test_one_record_per_path_after_the_header(self):
        status, output, errors = self.run_main(["t/a", "t"], return_value=None)
        self.assertEqual((status, output, errors), (0, b"storage-info-wire 1\nA\nA\n", ""))

    def test_stop_before_ancestors_after_decoder_exception(self):
        lookup = mock.Mock(side_effect=[None, TypeError(), None])
        status, output, errors = self.run_main(["t/a/b", "t/a", "t"], side_effect=lookup)
        self.assertEqual((status, output, errors), (0, adapter.HEADER + b"A\nEs9:TypeError\n", ""))
        self.assertEqual(lookup.call_count, 2)

    def test_no_paths(self):
        status, output, errors = self.run_main([], return_value=None)
        self.assertEqual((status, output, errors), (0, b"storage-info-wire 1\n", ""))

    def test_a_path_pathlib_would_respell_is_refused_before_anything_is_written(self):
        for spelling in ("a//b", "./a", "a/", "a/./b"):
            with self.subTest(spelling=spelling):
                status, output, errors = self.run_main(["t", spelling], return_value=None)
                self.assertEqual((status, output), (64, b""))
                self.assertIn("is not a normalized pathlib path", errors)


if __name__ == "__main__":
    unittest.main()

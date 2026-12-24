"""Fixture matrix for `storage info`: one case per observable behavior.

Every case builds its own small tree under a temporary directory and runs
the command there with relative paths only. `get_inherited_config` walks
lexical parents and stops before ".", so a relative path keeps every
extended-attribute read inside the fixture: nothing above the fixture root,
and nothing of the user's, is ever consulted.

`expect` says how the OCaml slice relates to the Python CLI for the case:

- PARITY: stdout, stderr and exit status are byte-for-byte equal.
- PYTHON_RAISES: Python dies with an uncaught exception (`detail` names it)
  while decoding the xattr of `at`. The slice fails closed with exit 1 and
  one line naming the path and the exception. Its stderr differs by design.
- OCAML_UNIMPLEMENTED: the slice refuses with exit 70 and `detail` as the
  reason. Python's result is recorded in golden.json and is not a target
  the slice meets yet.
"""

from dataclasses import dataclass
from typing import Tuple

PARITY = "parity"
PYTHON_RAISES = "python-raises"
OCAML_UNIMPLEMENTED = "ocaml-unimplemented"


@dataclass(frozen=True)
class Case:
    name: str
    argv: Tuple[str, ...]
    tree: Tuple[tuple, ...] = ()
    cwd: str = "."
    expect: str = PARITY
    detail: str = ""
    at: str = ""
    # The case depends on mode bits denying the file's owner, which they do
    # not do for root.
    needs_permissions: bool = False


def d(path):
    return ("dir", path)


def f(path):
    return ("file", path)


def link(path, target):
    return ("link", path, target)


def x(path, payload):
    """Set the raw `user.storage.config` value of `path`."""
    return ("xattr", path, payload if isinstance(payload, bytes) else payload.encode("utf-8"))


def rc(path, count):
    return x(path, f"replica_count: {count}\n")


def mode(path, bits):
    return ("mode", path, bits)


def configure(path, *arguments):
    """Write the config with the real `storage configure`."""
    return ("configure", path, arguments)


BASE = (d("t/a/b"), f("t/a/b/f"))
LEAF = ("t/a/b/f",)


def aliases(field, depth):
    """YAML for `field`: a list of ten "x", then `depth` lists of ten aliases to the one before."""
    lines = [f"{field}:", "- &l0 [" + ", ".join(["x"] * 10) + "]"]
    for level in range(1, depth + 1):
        lines.append(f"- &l{level} [" + ", ".join([f"*l{level - 1}"] * 10) + "]")
    return "\n".join(lines) + "\n"


ANSI = "an ANSI escape sequence in the output (click removes it unless writing to a terminal)"

# Names that begin with a dash, each with a config of its own.
DASHED = BASE + (
    f("-x"), rc("-x", 3), f("-"), rc("-", 2), f("--"), f("--help"), rc("--help", 5),
    d("-d"), f("-d/f"), rc("-d", 4),
)

CASES = (
    # Inherited replica_count: default, maximum, and -1 (all members) sticking.
    Case("default_file", LEAF, BASE),
    Case("default_directory", ("t/a",), BASE),
    Case("leaf_config", LEAF, BASE + (rc("t/a/b/f", 3),)),
    Case("ancestor_config_is_inherited", LEAF, BASE + (rc("t", 2),)),
    Case("max_ancestor_above_leaf", LEAF, BASE + (rc("t", 4), rc("t/a", 2), rc("t/a/b/f", 3))),
    Case("max_in_the_middle", LEAF, BASE + (rc("t", 2), rc("t/a/b", 5), rc("t/a/b/f", 3))),
    Case("all_members_in_the_middle_sticks", LEAF, BASE + (rc("t", 2), rc("t/a/b", -1), rc("t/a/b/f", 3))),
    Case("all_members_on_the_leaf", LEAF, BASE + (rc("t", 3), rc("t/a/b/f", -1))),
    Case("all_members_on_the_top_ancestor", LEAF, BASE + (rc("t", -1), rc("t/a", 2))),
    Case("zero_keeps_the_default", LEAF, BASE + (rc("t", 0),)),
    Case("negative_other_than_all_keeps_the_default", LEAF, BASE + (rc("t/a", -5),)),
    Case("largest_native_count", LEAF, BASE + (rc("t", 4611686018427387903),)),
    Case(
        "count_beyond_the_native_range", LEAF, BASE + (rc("t", 4611686018427387904),),
        expect=OCAML_UNIMPLEMENTED, detail="replica_count outside the native integer range",
    ),
    Case("configure_writes_what_info_reads", LEAF, BASE + (configure("t/a", "-r", "3"),)),
    Case("configure_all_members", LEAF, BASE + (configure("t", "-r", "-1"), configure("t/a/b/f", "-r", "2"))),

    # Which paths are consulted: lexical parents, never ".".
    Case("working_directory_config_is_not_consulted", LEAF, BASE + (rc(".", 7),)),
    Case("dot_reads_no_config_at_all", (".",), BASE + (rc(".", 7),)),
    Case("dotdot_reads_itself", ("..",), (d("w"), rc(".", 4)), cwd="w"),
    Case("child_of_dotdot_inherits_from_dotdot", ("../x",), (d("w"), f("x"), rc(".", 4)), cwd="w"),
    Case("lexical_parent_of_a_dotdot_path", ("a/..",), (d("a"), rc("a", 6))),
    Case("spelling_is_normalized_for_lookup_only", ("./t//a/./b/",), BASE + (rc("t", 2), rc("t/a/b", 5))),
    Case("symlink_leaf_reads_its_target", ("link",), BASE + (rc("t", 5), rc("t/a", 3), link("link", "t/a"))),
    Case("symlink_ancestor_reads_its_target", ("link/b/f",), BASE + (rc("t", 5), rc("t/a", 3), link("link", "t/a"))),

    # The other fields that `info` prints.
    Case(
        "preferred_backends_last_non_empty_wins", LEAF,
        BASE + (
            x("t", "preferred_backends: [m0, m1]\n"),
            x("t/a", "preferred_backends: [m2]\n"),
            x("t/a/b/f", "preferred_backends: []\n"),
        ),
    ),
    Case(
        "encrypted_sticks", LEAF,
        BASE + (x("t", "encrypted: true\nencryption_backends: [m1, m2]\n"), x("t/a", "encrypted: false\n")),
    ),
    Case("encrypted_without_backends", LEAF, BASE + (x("t", "encrypted: true\n"),)),
    Case("encryption_backends_hidden_unless_encrypted", LEAF, BASE + (x("t", "encryption_backends: [m1]\n"),)),
    Case(
        "recompute_command_of_the_last_recomputable", LEAF,
        BASE + (
            x("t", "recomputable: true\nrecompute_cmd: make a\n"),
            x("t/a", "recomputable: true\nrecompute_cmd: make b\n"),
        ),
    ),
    Case(
        "recompute_command_cleared_by_a_later_recomputable", LEAF,
        BASE + (x("t", "recomputable: true\nrecompute_cmd: make a\n"), x("t/a", "recomputable: true\n")),
    ),
    Case(
        "recompute_command_survives_a_non_recomputable_child", LEAF,
        BASE + (
            x("t", "recomputable: true\nrecompute_cmd: make a\n"),
            x("t/a", "recomputable: false\nrecompute_cmd: other\n"),
        ),
    ),
    Case("recompute_command_ignored_unless_recomputable", LEAF, BASE + (x("t", "recompute_cmd: make a\n"),)),
    Case("empty_recompute_command", LEAF, BASE + (x("t", "recomputable: true\nrecompute_cmd: ''\n"),)),
    Case(
        "multiline_recompute_command", LEAF,
        BASE + (x("t", 'recomputable: true\nrecompute_cmd: "one\\ntwo"\n'),),
    ),
    Case(
        "custom_merges_by_key_in_first_seen_order", LEAF,
        BASE + (
            x("t", "custom: {b: 1, a: x}\n"),
            x("t/a", "custom: {a: z, c: [1, two], d: {e: null, f: true}}\n"),
        ),
    ),
    Case(
        "custom_string_quoting", LEAF,
        BASE + (
            x(
                "t",
                'custom: {single: "it\'s", both: "it\'s \\"q\\"", double: "say \\"q\\"", '
                'slash: "a\\\\b", control: "tab\\there\\nline\\rcr\\x01\\x7f"}\n',
            ),
        ),
    ),
    Case(
        "custom_empty_and_scalar_values", LEAF,
        BASE + (x("t", "custom: {empty: '', list: [], dict: {}, none: null, zero: 0, negative: -3, flag: false}\n"),),
    ),
    Case(
        "custom_integer_beyond_the_native_range", LEAF,
        BASE + (x("t", "custom: {big: 123456789012345678901234567890}\n"),),
    ),
    Case("custom_nested_keys_of_other_types", LEAF, BASE + (x("t", "custom: {k: {1: a, true: b, null: c}}\n"),)),
    Case(
        "every_field_written_by_configure", LEAF,
        BASE + (
            configure(
                "t", "-r", "3", "-b", "m0,m1", "--encrypt", "--encrypt-backends", "m1",
                "--recomputable", "--recompute-cmd", "make it",
            ),
        ),
    ),
    Case(
        "empty_payloads_mean_defaults", LEAF,
        BASE + (x("t", b""), x("t/a", "null\n"), x("t/a/b", "{}\n"), x("t/a/b/f", "0\n")),
    ),
    Case(
        "falsy_payloads_mean_defaults", LEAF,
        BASE + (x("t", "false\n"), x("t/a", "[]\n"), x("t/a/b", "''\n")),
    ),
    Case(
        "non_ascii_values_pass_through", LEAF,
        BASE + (x("t", "preferred_backends: [mémoire, 東京]\nrecomputable: true\nrecompute_cmd: écho ✓\n"),),
    ),
    Case("non_ascii_path_passes_through", ("t/ü",), (d("t"), f("t/ü"), rc("t", 2))),

    # click removes ANSI escape sequences (ESC, "[", parameters, a letter)
    # from what it writes to a pipe. The slice refuses to print one.
    Case(
        "ansi_sequence_in_a_value", LEAF,
        BASE + (x("t", 'recomputable: true\nrecompute_cmd: "\\e[31mmake\\e[0m"\n'),),
        expect=OCAML_UNIMPLEMENTED, detail=ANSI,
    ),
    Case(
        "ansi_sequence_in_the_path", ("t/\x1b[1mbold",), (d("t"), f("t/\x1b[1mbold")),
        expect=OCAML_UNIMPLEMENTED, detail=ANSI,
    ),
    Case(
        "ansi_sequence_in_an_extra_argument", ("t/a", "\x1b[0m"), BASE,
        expect=OCAML_UNIMPLEMENTED, detail=ANSI,
    ),
    Case(
        "escape_that_starts_no_sequence_passes_through", LEAF,
        BASE + (x("t", 'recomputable: true\nrecompute_cmd: "a\\eb \\e[31 \\e[;?"\n'),),
    ),
    Case("missing_path_with_an_ansi_sequence", ("\x1b[1mnope",), BASE),

    # Path checks made before any config is read.
    Case("missing_path", ("t/nope",), BASE),
    Case("missing_path_with_a_single_quote", ("it's",), BASE),
    Case("missing_path_with_a_double_quote", ('say "q"',), BASE),
    Case("missing_path_with_both_quotes", ("it's \"q\"",), BASE),
    Case("missing_path_with_control_characters", ("a\tb\nc\rd\\e\x01\x7f",), BASE),
    Case("empty_path", ("",), BASE),
    Case("dangling_symlink", ("dangling",), BASE + (link("dangling", "t/nope"),)),
    Case("path_through_a_file", ("t/a/b/f/x",), BASE),
    Case("unreadable_file", LEAF, BASE + (mode("t/a/b/f", 0o000),), needs_permissions=True),
    Case("unreadable_directory", ("t/a",), BASE + (mode("t/a", 0o311),), needs_permissions=True),
    Case("unsearchable_parent", LEAF, BASE + (mode("t/a", 0o000),), needs_permissions=True),
    Case(
        "missing_non_ascii_path", ("nöpe",), BASE,
        expect=OCAML_UNIMPLEMENTED, detail="repr of a non-ASCII str",
    ),

    # Argument count.
    Case("no_arguments", (), BASE),
    Case("extra_argument", ("t/a", "t/a/b"), BASE),
    Case("extra_arguments", ("t/a", "t/a/b", "x y"), BASE),
    Case("missing_path_is_reported_before_extra_arguments", ("t/nope", "t/a"), BASE),
    Case("help_option", ("--help",), BASE),
    Case("unknown_option", ("--bogus", "t/a"), BASE),
    Case("option_after_the_path", ("t/a", "-x"), BASE),
    Case("double_dash", ("--", "t/a"), BASE),
    Case("single_dash", ("-",), BASE),

    # --help. It is eager: once the whole argument list has been scanned
    # without an option error, it is acted on before any path is looked at.
    Case("help_after_the_path", ("t/a", "--help"), BASE),
    Case("help_before_a_missing_path", ("--help", "t/nope"), BASE),
    Case("help_after_a_missing_path", ("t/nope", "--help"), BASE),
    Case("help_among_extra_arguments", ("t/a", "t/a/b", "--help", "x"), BASE),
    Case("help_twice", ("--help", "--help"), BASE),
    Case("help_before_double_dash", ("--help", "--", "-x"), BASE),
    Case("help_after_double_dash_is_a_path", ("--", "--help"), BASE),
    Case("help_given_a_value", ("--help=1",), BASE),
    Case("help_given_an_empty_value", ("--help=", "t/a"), BASE),
    Case("help_given_a_value_after_help", ("--help", "--help=1"), BASE),
    Case("short_help_is_not_an_option", ("-h",), BASE),
    Case("help_beside_an_ansi_sequence", ("--help", "t/\x1b[1mbold"), BASE),
    Case(
        "help_beside_an_argument_that_is_not_utf8", ("--help", "\udcff"), BASE,
        expect=OCAML_UNIMPLEMENTED, detail="an argument that is not UTF-8",
    ),

    # Unknown options. The first one in the list ends the scan, wherever
    # --help or the path stands.
    Case("unknown_option_cluster_names_its_first_letter", ("-xyz", "t/a"), BASE),
    Case("unknown_long_option_given_a_value", ("--bogus=1", "t/a"), BASE),
    Case("unknown_short_option_given_a_value", ("-x=1",), BASE),
    Case("dash_and_equals", ("-=",), BASE),
    Case("double_dash_and_equals", ("--=x",), BASE),
    Case("three_dashes", ("---",), BASE),
    Case("unknown_option_before_help", ("--bogus", "--help"), BASE),
    Case("unknown_option_after_help", ("--help", "--bogus"), BASE),
    Case("first_unknown_option_is_the_one_reported", ("-a", "--bogus", "-c"), BASE),
    Case("unknown_option_before_a_bad_help", ("--bogus=1", "--help=1"), BASE),
    Case("bad_help_before_an_unknown_option", ("--help=1", "--bogus"), BASE),
    Case("unknown_option_after_a_missing_path", ("t/nope", "-x"), BASE),
    Case("unknown_option_after_extra_arguments", ("t/a", "t/a/b", "-x"), BASE),
    Case("unknown_option_before_double_dash", ("-x", "--", "t/a"), BASE),
    Case("unknown_non_ascii_short_option", ("-éa",), BASE),
    Case("unknown_non_ascii_long_option", ("--éa",), BASE),
    Case("unknown_option_with_an_escape_that_starts_no_sequence", ("-\x1b[0m",), BASE),
    Case(
        "unknown_option_with_an_ansi_sequence", ("--\x1b[0m",), BASE,
        expect=OCAML_UNIMPLEMENTED, detail=ANSI,
    ),
    Case("unknown_option_300_characters_long", ("--" + "h" * 298,), BASE),

    # An unknown --option close enough to --help is answered with a
    # suggestion: difflib's ratio of the two, at least 0.6.
    Case("close_option_suggests_help", ("--hel",), BASE),
    Case("close_option_given_a_value_suggests_help", ("--hel=1", "t/a"), BASE),
    Case("longer_close_option_suggests_help", ("--help-me",), BASE),
    Case("transposed_option_suggests_help", ("--hlep",), BASE),
    # difflib matches the longest block the two names share, then looks on
    # either side of it. The longest block need not come first ("help",
    # after "--xx"), and of several it is the first found that is kept:
    # after "--", the "h" of "--eph", which leaves "e" and "p" unmatched.
    Case("suggestion_counts_the_block_before_the_longest", ("--xxhelp",), BASE),
    Case("suggestion_follows_the_first_of_equal_blocks", ("--eph",), BASE),
    Case("option_at_the_similarity_cutoff_suggests_help", ("--hx",), BASE),
    Case("option_below_the_similarity_cutoff", ("--hxx",), BASE),
    Case("longest_option_that_suggests_help", ("--help" + "x" * 8,), BASE),
    Case("one_character_too_long_to_suggest_help", ("--help" + "x" * 9,), BASE),
    Case("option_in_other_case_suggests_nothing", ("--HELP",), BASE),
    Case("single_dash_close_to_help_suggests_nothing", ("-help",), BASE),
    Case("similarity_counts_characters_not_bytes", ("--hé",), BASE),

    # A bare "--" ends the scan: everything after it is positional.
    Case("double_dash_alone", ("--",), BASE),
    Case("double_dash_after_the_path", ("t/a", "--"), BASE),
    Case("double_dash_between_arguments", ("t/a", "--", "t/a/b"), BASE),
    Case("second_double_dash_is_an_argument", ("--", "t/a", "--"), BASE),
    Case("double_dash_twice_names_a_path", ("--", "--"), BASE),
    Case("double_dash_ends_option_parsing", ("--", "-x"), BASE),
    Case("options_after_double_dash_are_extra_arguments", ("t/a", "--", "-x", "--help", "--"), BASE),
    Case("missing_path_after_double_dash_is_reported_before_extra_arguments", ("--", "t/nope", "-x"), BASE),

    # "-" alone is positional, and an ordinary path.
    Case("single_dash_names_a_file", ("-",), DASHED),
    Case("single_dash_as_an_extra_argument", ("t/a", "-"), BASE),
    Case("single_dash_before_an_unknown_option", ("-", "-x"), BASE),
    Case("single_dash_after_double_dash", ("--", "-"), DASHED),

    # Paths that begin with a dash.
    Case("dashed_file_is_taken_for_an_option", ("-x",), DASHED),
    Case("dashed_file_after_double_dash", ("--", "-x"), DASHED),
    Case("dashed_file_spelled_with_dot_slash", ("./-x",), DASHED),
    Case("dashed_directory_is_inherited_from", ("--", "-d/f"), DASHED),
    Case("file_named_like_the_help_option", ("--", "--help"), DASHED),
    Case("help_wins_over_a_file_named_like_it", ("--help",), DASHED),
    Case("file_named_double_dash", ("--", "--"), DASHED),
    Case(
        "unreadable_dashed_file", ("--", "-x"), DASHED + (mode("-x", 0o000),), needs_permissions=True,
    ),

    # Configs that cannot be read or decoded.
    Case(
        "unreadable_ancestor_config_is_skipped", LEAF,
        BASE + (rc("t/a", 5), mode("t/a", 0o311)), needs_permissions=True,
    ),
    Case(
        "malformed_yaml", LEAF, BASE + (x("t/a", "replica_count: [1\n"),),
        expect=PYTHON_RAISES, detail="yaml.parser.ParserError", at="t/a",
    ),
    Case(
        "unknown_key", LEAF, BASE + (x("t/a", "bogus: 1\n"),),
        expect=PYTHON_RAISES, detail="TypeError", at="t/a",
    ),
    Case(
        "sequence_instead_of_mapping", LEAF, BASE + (x("t/a", "- 1\n- 2\n"),),
        expect=PYTHON_RAISES, detail="TypeError", at="t/a",
    ),
    Case(
        "scalar_instead_of_mapping", LEAF, BASE + (x("t/a", "hello\n"),),
        expect=PYTHON_RAISES, detail="TypeError", at="t/a",
    ),
    Case(
        "non_string_key", LEAF, BASE + (x("t/a", "1: 2\n"),),
        expect=PYTHON_RAISES, detail="TypeError", at="t/a",
    ),
    Case(
        "invalid_utf8", LEAF, BASE + (x("t/a", b"\xff\xfe"),),
        expect=PYTHON_RAISES, detail="UnicodeDecodeError", at="t/a",
    ),
    Case(
        "unsafe_yaml_tag_is_refused", LEAF,
        BASE + (x("t/a", '!!python/object/apply:os.system ["true"]\n'),),
        expect=PYTHON_RAISES, detail="yaml.constructor.ConstructorError", at="t/a",
    ),
    Case(
        "leaf_failure_is_reported_before_an_ancestor_failure", LEAF,
        BASE + (x("t", "bogus: 1\n"), x("t/a/b/f", b"\xff\xfe")),
        expect=PYTHON_RAISES, detail="UnicodeDecodeError", at="t/a/b/f",
    ),

    # Decodable configs whose shape the slice does not implement.
    Case(
        "replica_count_string", LEAF, BASE + (x("t", 'replica_count: "3"\n'),),
        expect=OCAML_UNIMPLEMENTED, detail="replica_count of type str",
    ),
    Case(
        "replica_count_float", LEAF, BASE + (x("t", "replica_count: 2.5\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="replica_count of type float",
    ),
    Case(
        "replica_count_bool", LEAF, BASE + (x("t", "replica_count: true\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="replica_count of type bool",
    ),
    Case(
        "replica_count_null", LEAF, BASE + (x("t", "replica_count: null\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="replica_count of type NoneType",
    ),
    Case(
        "preferred_backends_string", LEAF, BASE + (x("t", "preferred_backends: abc\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="preferred_backends of type str",
    ),
    Case(
        "preferred_backends_integer_item", LEAF, BASE + (x("t", "preferred_backends: [1, 2]\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="preferred_backends item of type int",
    ),
    Case(
        "encrypted_string", LEAF, BASE + (x("t", 'encrypted: "yes"\n'),),
        expect=OCAML_UNIMPLEMENTED, detail="encrypted of type str",
    ),
    Case(
        "recompute_command_integer", LEAF, BASE + (x("t", "recomputable: true\nrecompute_cmd: 5\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="recompute_cmd of type int",
    ),
    Case(
        "custom_list", LEAF, BASE + (x("t", "custom: [1, 2]\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="custom of type list",
    ),
    Case(
        "custom_non_string_key", LEAF, BASE + (x("t", "custom: {1: a}\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="custom key of type int",
    ),
    Case(
        "custom_float_value", LEAF, BASE + (x("t", "custom: {ratio: 0.5}\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="repr of float",
    ),
    Case(
        "custom_non_ascii_value", LEAF, BASE + (x("t", "custom: {name: é}\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="repr of a non-ASCII str",
    ),
    Case(
        "custom_date_value", LEAF, BASE + (x("t", "custom: {when: 2020-01-01}\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="repr of datetime.date",
    ),
    Case(
        "custom_containing_itself", LEAF, BASE + (x("t", "custom: &loop {self: *loop}\n"),),
        expect=OCAML_UNIMPLEMENTED, detail="repr of recursive dict",
    ),
    # A few hundred bytes of YAML that name a hundred million strings, in
    # a field `info` does not print here. Python never walks it.
    Case(
        "aliases_multiplied_in_a_field_that_is_not_printed", LEAF,
        BASE + (x("t", aliases("recompute_cmd", 7)),),
        expect=OCAML_UNIMPLEMENTED, detail="recompute_cmd of type value too large to send",
    ),
)

# OCaml transition: `storage info`

This experiment implements `storage info PATH` and its
`--help`, compared with the Python CLI on stdout, stderr and exit status.
For local file reads, see [the read probe](read_differential/README.md).
For the experimental read-only mount, see [the mount contract](BUILDING.md#isolated-linux-read-only-mount).
The info probe is opt-in and isolated. Nothing in the Python package calls it, no mount
uses it, and no gate builds or runs it.

## What is here

`storage_info/` holds the OCaml sources: flat modules, one per file, with
the standard library only (plus `Unix` in the executable).

| Module | What it is |
|--------|------------|
| `Replica_count` | the inherited replica count: default 1, maximum along the path, `-1` (every member) sticks |
| `Lexical_path` | which paths a config is read from, as `pathlib` parents |
| `Command_line` | which arguments are options and which are positional, as click's parser sorts them |
| `Py_value` | decoded YAML values and Python's `repr` of them |
| `Decoder_wire` | parser for the decoder adapter's output |
| `File_config` | `FileConfig`, its field shapes and its inheritance |
| `Storage_info` | the command over an abstract world: checks, messages, rendering |
| `Storage_info_main` | the executable: the filesystem and the adapter process |
| `Storage_info_test` | unit tests of the modules above, with a fake world |

`differential/` holds the comparison with Python:

- `cases.py`: the fixture matrix, one case per observable behavior.
- `golden.json`: the characterization, what the Python CLI did for each
  case and with which versions. `characterize.py` writes it.
- `info_characterization_test.py`: holds the Python CLI to `golden.json`.
- `xattr_yaml_decoder.py`: the decoder adapter (below), and
  `xattr_yaml_decoder_test.py`, which checks its encoding in memory.
- `info_differential_test.py`: runs both implementations on every case,
  and on some three thousand option names around `--help`.
- `harness.py`: fixtures, runners and the comparison.

Every case runs in its own temporary tree with relative paths. The lookup
walk stops before `.`, so no extended attribute outside the fixture is read.

Both implementations are run under a UTF-8 locale with stdout and stderr
as pipes. Both conditions matter to the Python: it encodes its output for
the locale, where the slice writes the bytes it was given, and click
treats a terminal differently (see below).

## What the slice does

The OCaml owns the arguments (options, `--`, how many are left), the path
checks, the lookup walk, the shape checks, inheritance and rendering. It
does not read extended attributes or parse YAML. For those it runs a
decoder adapter, named by `STORAGE_INFO_XATTR_DECODER`, which passes each
path through the Python `get_file_config` and reports the result in a
small typed format. Without the variable the slice refuses any path that
needs a config read.

Exit statuses:

| Status | Meaning |
|--------|---------|
| 0, 2 | the Python CLI's own: success or the help page, and a usage error. Same bytes on stdout and stderr. |
| 1 | the Python decoder raises for a config on the lookup path. Python dies with that traceback and the same status; the slice prints one line naming the path and the exception class. |
| 70 | the input is outside what the slice implements. One line names what it refused. It never guesses. |
| 71 | the decoder adapter failed or broke its format. |
| 74 | stdout or stderr could not be written. |

The slice waits for the adapter as long as it runs and reads everything it
writes, as the Python waits on the attribute read itself. The lookup paths
go to the adapter as arguments.

## Running it

Build both entry points and run them on a disposable relative path.
Keep the adapter executable and its Bazel runfiles together.

```bash
nix develop .#ocaml --command bazel build --action_env=STORAGE_OCAML_PATH \
  //ocaml/storage_info:storage_info //ocaml/differential:storage_info_decoder
(
  set -eu
  cli="$PWD/bazel-bin/ocaml/storage_info/storage_info"
  export STORAGE_INFO_XATTR_DECODER="$PWD/bazel-bin/ocaml/differential/storage_info_decoder"
  scratch=$(mktemp -d)
  cd "$scratch"
  touch sample
  "$cli" sample
  unlink sample
  rmdir "$scratch"
)
```

The characterization needs only this tree:

```bash
nix develop --command bazel test //ocaml/differential:info_characterization_test \
  //ocaml/differential:xattr_yaml_decoder_test
nix develop --command bazel run //ocaml/differential:characterize -- --write   # re-record
```

Use the [OCaml shell](BUILDING.md) to compare the in-tree implementation.
Bazel tracks the executable as a test input.

```bash
nix develop .#ocaml --command bazel test --action_env=STORAGE_OCAML_PATH \
  //ocaml/differential:local_info_parity_test
```

For an external executable, use the manual target
`//ocaml/differential:info_differential_test` with
`--test_arg=--ocaml-binary=/absolute/path/to/storage_info` and
`--nocache_test_results`.

## What the characterization found

These are the Python CLI's behaviors, recorded as they are. The slice
matches each of them unless noted.

- Options are looked for through the whole argument list, on both sides
  of the path, up to a bare `--`. An argument is an option if it begins
  with a dash and is longer than that. `-` alone is an ordinary path, and
  so is everything after `--`. A file whose name begins with a dash is
  reached as `-- -name` or `./-name`.
- `--help` is the only option, and it is acted on before any path is
  looked at: `storage info no/such/path --help` prints the help. An error
  in the options comes first all the same, wherever `--help` stands:
  `storage info --help --bogus` is "No such option: --bogus", exit 2.
- An unknown `--name` is reported whole, cut at any `=`. If Python's
  `difflib` finds it similar to `--help` (a ratio of at least 0.6, counted
  in characters), click adds "Did you mean --help?": `--hel`, `--hlep`,
  `--help-me`. An unknown `-name` is reported by its first character
  only, so `-help` is "No such option: -h", with no suggestion.
- `--help=anything` is an error, and the only usage error printed without
  the usage line and the hint above it: click raises it without the
  command's context.
- The help page and the usage line do not depend on the width of the
  terminal. click wraps them to that width less two, but never to less
  than 50 columns, and every line fits in 50. `info_characterization_test`
  holds the Python to that at 50 columns, where the `storage` group's own
  help page does change.
- The path `.` is never consulted: not when it is the argument
  (`storage info .` always reports the defaults) and not as the last parent
  of a relative path, so a file does not inherit from the directory the
  command runs in. The same directory is read when it is spelled another
  way, such as `a/..` or an absolute path.
- Parents are lexical. `storage info a/..` reads the configs of `a/..` and
  then of `a`, as if `a` were the parent of the directory containing it.
  A symbolic link is read through, but its parents are the link's.
- click removes ANSI escape sequences (ESC, `[`, parameters, a letter)
  from everything it writes unless the stream is a terminal. A backend
  name, a recompute command, the path in the heading and an extra argument
  in an error all lose them in a pipe and keep them on a terminal.
- A config that cannot be read is skipped without a word. An ancestor that
  is searchable but not readable loses its config silently, so a file
  under it reports fewer replicas than were configured.
- A config that does not decode (malformed YAML, an unknown key, a
  non-mapping, bytes that are not UTF-8, a refused YAML tag) ends in an
  uncaught exception and a traceback, exit 1. The slice exits 1 with one
  line.
- A decodable config with a wrong field type sometimes raises (a string
  replica count), sometimes after printing part of the output (a number in
  a backend list), and sometimes prints something unintended (a backend
  list given as a string prints its characters). The slice refuses all of
  these with exit 70.
- YAML keys `1` and `true` are one key in a Python dict.

## Not implemented

Each of these exits 70 and says so:

- an argument that is not UTF-8, wherever it stands. Beside `--help`, or
  after an unknown option, the Python never looks at it; the slice refuses
  it all the same;
- a path with non-ASCII characters in an error message (Python's `repr`
  needs Unicode tables); such a path prints normally when it exists;
- a `replica_count` that is not an integer, or is outside the native
  63-bit range;
- any other field of the wrong type, checked whether or not it would be
  printed;
- in `custom`: a top-level key that is not a string, and anywhere in it
  floats, dates, bytes, sets, non-ASCII strings, a list or dict that
  contains itself, and an integer too large for Python to print;
- in any field: a value nested too deeply for the adapter to walk, and one
  that YAML aliases expand past a megabyte on the wire (Python holds such
  a value in a few shared objects and walks it only if it prints it);
- output that would contain an ANSI escape sequence, whatever it is
  written to, the name of an unknown option included;
- reading extended attributes and parsing YAML natively.

Known limits that end in exit 71 instead: a path of so many short
components that its lookups exceed the system's argument size, and
anything wrong with the adapter itself. An adapter that never finishes is
waited for.

Not compared at all: a terminal or a non-UTF-8 locale; stdout closed
early (Python exits 1; the slice is ended by the signal); click's shell
completion, which a `_STORAGE_COMPLETE` variable in the environment puts
in place of the command (read in click's source, not recorded here; the
slice does not look at the variable); and the `info` entry of the Bazel
binary `//:storage_cli`, whose usage and help text name
`storage_cli_main.py` where the installed `storage` names `storage`.

The slice is what follows `info` on the command line. Arguments before it
belong to the `storage` group (`storage --help`, an unknown command) and
are not its business.

The recording is of the click that `requirements.lock` pins, 8.3.1. Every
message above is click's, and `setup.py` accepts any click from 8.0;
nothing here says another release prints the same.

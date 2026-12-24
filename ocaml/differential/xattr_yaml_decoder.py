"""The existing Python xattr/YAML decoder behind a strict wire format.

The OCaml `storage info` slice does not read extended attributes or parse
YAML itself. It runs this adapter with the paths it wants decoded, in the
order `get_inherited_config` would ask for them, and reads one record per
visited path from stdout, stopping at the first exception. Each path goes through
`storage.file_config.get_file_config` unchanged, so absence, YAML decoding
and FileConfig construction are the Python implementation's own.

Wire format, version 1 (bytes):

    stream := "storage-info-wire 1\n" record*
    record := "A\n"            get_file_config returned None
            | "C" dict "\n"    the FileConfig, as a dict of its fields
            | "E" str "\n"     get_file_config raised; str names the exception
    value  := "n" | "t" | "f"                None, True, False
            | "i" ["-"] digit+ ";"           int
            | "s" length ":" bytes           str, as UTF-8
            | "l" count ":" value*           list
            | "d" count ":" (value value)*   dict, in insertion order
            | "o" length ":" bytes           anything else; bytes name it

"o" is how a value leaves the modelled set without being approximated: a
float, a date, a set, a subclass, and also a list or dict that contains
itself, an int too large for Python to print, a value nested too deeply
to walk, and a field that YAML aliases expand past MAX_FIELD_BYTES. Two
different dict keys can therefore both be "o" with the same name; every
other key is distinct on the wire because it is distinct in the dict.

Nothing is written to stderr on success, and nothing but paths is read
from the command line. The exit status is 0 after all paths or the first E record.
"""

import sys
from dataclasses import fields
from pathlib import Path

from storage.file_config import FileConfig, get_file_config

HEADER = b"storage-info-wire 1\n"

# The most one field may come to on the wire. An xattr value is at most
# 64 KiB and nothing here is much longer than the YAML it came from, so
# only YAML aliases get near this: they put one object in many places, and
# nested they multiply. Python holds such a value in a few objects and
# prints it only if `info` shows that field; walking all of it takes time
# and space that grow exponentially with the nesting.
MAX_FIELD_BYTES = 1 << 20


class _TooLarge(Exception):
    pass


def _spend(budget, data: bytes) -> bytes:
    """Count `data` against `budget`, a one-item list of bytes left, or None for no limit."""
    if budget is not None:
        budget[0] -= len(data)
        if budget[0] < 0:
            raise _TooLarge
    return data


def _counted(tag: bytes, payload: bytes) -> bytes:
    return tag + str(len(payload)).encode("ascii") + b":" + payload


def _type_name(value) -> str:
    kind = type(value)
    if kind.__module__ == "builtins":
        return kind.__qualname__
    return f"{kind.__module__}.{kind.__qualname__}"


def encode(value, enclosing=frozenset(), budget=None) -> bytes:
    """Encode one decoded YAML value. Exact types only: a subclass is 'other'.

    `enclosing` holds the ids of the lists and dicts this value sits inside,
    so that a YAML alias to its own container ends the walk. `budget` ends
    it with _TooLarge once more than that many bytes have been produced.
    """
    kind = type(value)
    if value is None:
        return _spend(budget, b"n")
    if kind is bool:
        return _spend(budget, b"t" if value else b"f")
    if kind is int:
        try:
            digits = str(value)
        except ValueError:  # past Python's limit for printing an int in decimal
            return _spend(budget, _counted(b"o", b"int too large to print"))
        return _spend(budget, b"i" + digits.encode("ascii") + b";")
    if kind is str:
        try:
            text = value.encode("utf-8")
        except UnicodeEncodeError:
            return _spend(budget, _counted(b"o", b"str with surrogates"))
        return _spend(budget, _counted(b"s", text))
    if kind is list or kind is dict:
        if id(value) in enclosing:
            return _spend(budget, _counted(b"o", f"recursive {kind.__name__}".encode("ascii")))
        inside = enclosing | {id(value)}
        if kind is list:
            head = _spend(budget, b"l" + str(len(value)).encode("ascii") + b":")
            return head + b"".join(encode(item, inside, budget) for item in value)
        head = _spend(budget, b"d" + str(len(value)).encode("ascii") + b":")
        return head + b"".join(
            encode(key, inside, budget) + encode(item, inside, budget) for key, item in value.items()
        )
    return _spend(budget, _counted(b"o", _type_name(value).encode("utf-8")))


def encode_field(value) -> bytes:
    try:
        return encode(value, budget=[MAX_FIELD_BYTES])
    except RecursionError:
        return _counted(b"o", b"value nested too deeply")
    except _TooLarge:
        return _counted(b"o", b"value too large to send")


def record_for(raw: str) -> bytes:
    try:
        config = get_file_config(Path(raw))
    except Exception as exc:  # `storage info` dies with this exception's traceback
        return b"E" + _counted(b"s", _type_name(exc).encode("utf-8"))
    if config is None:
        return b"A"
    names = [field.name for field in fields(FileConfig)]
    items = b"".join(encode(name) + encode_field(getattr(config, name)) for name in names)
    return b"Cd" + str(len(names)).encode("ascii") + b":" + items


def main(argv) -> int:
    for raw in argv:
        # The caller owns path normalization. Re-normalizing here would hide
        # a caller that asks for a path pathlib would have spelled differently.
        if str(Path(raw)) != raw:
            print(f"xattr_yaml_decoder: {raw!r} is not a normalized pathlib path", file=sys.stderr)
            return 64
    out = sys.stdout.buffer
    out.write(HEADER)
    for raw in argv:
        record = record_for(raw)
        out.write(record + b"\n")
        if record.startswith(b"E"):
            break
    out.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

"""Command-line entry point for the Python Storage config decoder."""

import sys

from ocaml.differential.xattr_yaml_decoder import main


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

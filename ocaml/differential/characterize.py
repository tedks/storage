"""Run every case against the Python CLI and print, or record, what it does.

    bazel run //ocaml/differential:characterize            # print the observations
    bazel run //ocaml/differential:characterize -- --write # rewrite golden.json

golden.json is the characterization: what `storage info` did, case by case,
with the interpreter and library versions that produced it. Review its diff
like any other change; `info_characterization_test` holds the CLI to it.
"""

import argparse
import json
import os
import platform
import sys
import tempfile
from importlib import metadata

from ocaml.differential.cases import CASES
from ocaml.differential.harness import (
    Fixture, classification_problems, observe, require_user_xattrs, run_python, scratch_parent, skip_reason,
)


def characterize() -> dict:
    observations = {}
    with tempfile.TemporaryDirectory(prefix="characterize-", dir=scratch_parent()) as parent:
        require_user_xattrs(parent)
        for case in CASES:
            reason = skip_reason(case)
            if reason is not None:
                raise RuntimeError(f"cannot characterize {case.name}: {reason}")
            with Fixture(case, parent) as fixture:
                result = run_python(["info", *case.argv], fixture.cwd)
            problems = classification_problems(case, result)
            if problems:
                raise RuntimeError(f"{case.name}: {'; '.join(problems)}")
            observations[case.name] = observe(result)
    return {
        "recorded_with": {
            "python": platform.python_version(),
            "click": metadata.version("click"),
            "pyyaml": metadata.version("PyYAML"),
        },
        "cases": observations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", help="rewrite golden.json in the source tree")
    arguments = parser.parse_args()
    text = json.dumps(characterize(), indent=2, sort_keys=True) + "\n"
    if not arguments.write:
        sys.stdout.write(text)
        return 0
    workspace = os.environ.get("BUILD_WORKSPACE_DIRECTORY")
    if not workspace:
        print("--write needs `bazel run`, which names the source tree", file=sys.stderr)
        return 2
    target = os.path.join(workspace, "ocaml", "differential", "golden.json")
    with open(target, "w", encoding="utf-8") as handle:
        handle.write(text)
    print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

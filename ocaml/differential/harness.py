"""Build one isolated fixture per case and run a `storage info` implementation in it.

The Python CLI runs as its installed console script does: `storage.cli:main`
with `storage` as the program name. Both implementations get the same
working directory, arguments and environment: a UTF-8 locale, and pipes
for stdout and stderr, never a terminal. Both matter to the Python: it
encodes its output for the locale, and click removes ANSI escape sequences
from what it writes to anything but a terminal.
"""

import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

from ocaml.differential.cases import OCAML_UNIMPLEMENTED, PARITY, PYTHON_RAISES, Case

XATTR = "user.storage.config"
GOLDEN = Path(__file__).with_name("golden.json")
ADAPTER = Path(__file__).with_name("xattr_yaml_decoder.py")

# What `setup.py`'s console script does, with the name it is installed under.
CONSOLE_SCRIPT = "import sys; sys.argv[0] = 'storage'; from storage.cli import main; main()"

OCAML_PREFIX = "storage info (OCaml slice): "
EXIT_INVALID_CONFIG = 1
EXIT_UNIMPLEMENTED = 70
EXIT_DECODER = 71
EXIT_OUTPUT = 74
DECODER_VARIABLE = "STORAGE_INFO_XATTR_DECODER"


@dataclass(frozen=True)
class Result:
    exit: int
    stdout: bytes
    stderr: bytes


def _import_path() -> str:
    return os.pathsep.join(entry for entry in sys.path if entry)


def _environment(extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    environment = {
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
    }
    # storage.cli imports fusepy, which loads libfuse 2 at import time.
    if "FUSE_LIBRARY_PATH" in os.environ:
        environment["FUSE_LIBRARY_PATH"] = os.environ["FUSE_LIBRARY_PATH"]
    environment.update(extra or {})
    return environment


def _run(command: List[str], cwd: str, environment: Dict[str, str], stdout=subprocess.PIPE) -> Result:
    done = subprocess.run(
        command, cwd=cwd, env=environment, stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.PIPE,
        timeout=300,
    )
    return Result(done.returncode, done.stdout or b"", done.stderr)


def run_python(arguments: List[str], cwd: str, extra: Optional[Dict[str, str]] = None) -> Result:
    """Run `storage ARGUMENTS` with this interpreter and import path.

    `extra` adds environment variables to the fixed ones.
    """
    # -P keeps the fixture directory off sys.path.
    command = [sys.executable, "-P", "-c", CONSOLE_SCRIPT, *arguments]
    return _run(command, cwd, _environment({**(extra or {}), "PYTHONPATH": _import_path()}))


def run_ocaml(
    binary: str, arguments: List[str], cwd: str, decoder: Optional[str], stdout=subprocess.PIPE,
) -> Result:
    """Run the OCaml `storage info` slice; `decoder` is its xattr/YAML adapter.

    `stdout` replaces the captured pipe with an open file; the result's
    stdout is then empty.
    """
    extra = {} if decoder is None else {DECODER_VARIABLE: decoder}
    return _run([os.path.abspath(binary), *arguments], cwd, _environment(extra), stdout)


def write_launcher(path: str, body: str) -> str:
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("#!/bin/sh\n" + body)
    os.chmod(path, 0o700)
    return path


def write_decoder_launcher(directory: str) -> str:
    """One executable for DECODER_VARIABLE: the adapter under this interpreter."""
    command = f"exec {shlex.quote(sys.executable)} -P {shlex.quote(str(ADAPTER))}"
    body = f'PYTHONPATH={shlex.quote(_import_path())} {command} "$@"\n'
    return write_launcher(os.path.join(directory, "xattr-yaml-decoder"), body)


def scratch_parent() -> str:
    return os.environ.get("TEST_TMPDIR") or tempfile.gettempdir()


def require_user_xattrs(directory: str) -> None:
    probe = os.path.join(directory, "xattr-probe")
    Path(probe).touch()
    try:
        os.setxattr(probe, XATTR, b"probe")
    except OSError as exc:
        raise RuntimeError(
            f"{directory} does not take user extended attributes ({exc}). The fixtures need a "
            "filesystem that does; this is an environment problem, not a result."
        ) from exc
    finally:
        os.unlink(probe)


class Fixture:
    """The tree of one case, under a fresh directory that is removed afterwards."""

    def __init__(self, case: Case, parent: str):
        self.case = case
        self.root = tempfile.mkdtemp(prefix="info-", dir=parent)

    def __enter__(self) -> "Fixture":
        try:
            for step in self.case.tree:
                self._apply(step)
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    @property
    def cwd(self) -> str:
        return os.path.join(self.root, self.case.cwd)

    def _apply(self, step: tuple) -> None:
        kind, relative, *rest = step
        target = os.path.join(self.root, relative)
        if kind == "dir":
            os.makedirs(target, exist_ok=True)
        elif kind == "file":
            Path(target).touch()
        elif kind == "link":
            os.symlink(rest[0], target)
        elif kind == "xattr":
            os.setxattr(target, XATTR, rest[0])
        elif kind == "configure":
            done = run_python(["configure", relative, *rest[0]], self.root)
            if done.exit != 0:
                raise RuntimeError(f"storage configure {relative} failed: {done.stderr!r}")
        elif kind == "mode":
            os.chmod(target, rest[0])
        else:
            raise ValueError(f"unknown fixture step {kind!r}")

    def close(self) -> None:
        for step in self.case.tree:
            if step[0] == "mode":
                try:
                    os.chmod(os.path.join(self.root, step[1]), 0o700)
                except OSError:
                    pass
        shutil.rmtree(self.root)


def python_exception(result: Result) -> Optional[str]:
    """The class named by an uncaught Python traceback, or None without one."""
    if result.exit != 1 or not result.stderr.startswith(b"Traceback (most recent call last):\n"):
        return None
    lines = result.stderr.decode("utf-8", "replace").splitlines()
    last_frame = max(index for index, line in enumerate(lines) if line.startswith("  File "))
    for line in lines[last_frame + 1:]:
        if line and not line.startswith(" "):
            return line.split(":", 1)[0]
    return None


def observe(result: Result) -> dict:
    """What golden.json records for one Python run.

    A traceback names files and line numbers, so only its exception class
    is recorded.
    """
    observed = {"exit": result.exit, "stdout": result.stdout.decode("utf-8")}
    raised = python_exception(result)
    if raised is None:
        observed["stderr"] = result.stderr.decode("utf-8")
    else:
        observed["raises"] = raised
    return observed


def load_golden() -> dict:
    with open(GOLDEN, encoding="utf-8") as handle:
        return json.load(handle)


def skip_reason(case: Case) -> Optional[str]:
    if case.needs_permissions and os.geteuid() == 0:
        return "mode bits do not deny root"
    return None


def classification_problems(case: Case, python: Result) -> List[str]:
    """Check that Python behaves as the case's `expect` says it does."""
    raised = python_exception(python)
    if case.expect == PYTHON_RAISES:
        problems = []
        if raised != case.detail:
            problems.append(f"expected Python to raise {case.detail}, saw {raised} ({python!r})")
        if python.stdout != b"":
            problems.append(f"Python wrote to stdout before raising: {python.stdout!r}")
        return problems
    if case.expect == PARITY and raised is not None:
        return [f"a parity case must not end in a Python traceback ({raised})"]
    return []


def expected_ocaml(case: Case, python: Result) -> Result:
    """What the OCaml slice must produce for the case, given Python's result."""
    if case.expect == PARITY:
        return python
    if case.expect == PYTHON_RAISES:
        line = f"{OCAML_PREFIX}invalid {XATTR} on {case.at}: the Python decoder raises {case.detail}\n"
        return Result(EXIT_INVALID_CONFIG, b"", line.encode("utf-8"))
    if case.expect == OCAML_UNIMPLEMENTED:
        line = f"{OCAML_PREFIX}unimplemented: {case.detail}\n"
        return Result(EXIT_UNIMPLEMENTED, b"", line.encode("utf-8"))
    raise ValueError(f"unknown expectation {case.expect!r}")


def differential_problems(case: Case, python: Result, ocaml: Result) -> List[str]:
    problems = classification_problems(case, python)
    expected = expected_ocaml(case, python)
    for field in ("exit", "stdout", "stderr"):
        want, got = getattr(expected, field), getattr(ocaml, field)
        if want != got:
            problems.append(f"{field}: expected {want!r}, OCaml gave {got!r}")
    return problems

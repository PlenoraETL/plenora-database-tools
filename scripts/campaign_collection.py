"""Collect independent campaign stages without turning failures into evidence.

Only harness identifiers and fixed diagnostics enter the machine-readable ledger.
Raw exception messages and test payloads are deliberately never copied there.

A failed stage still has to be diagnosable from CI: the ledger names the
exception class and the harness location (`scripts/<file>.py:<line>`), and
`write_diagnostics` saves the captured command output, redacted of
credentials, next to the server logs.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import json
from pathlib import Path
import re
import subprocess
import traceback

_active = ContextVar("campaign_stage", default=None)
_collection = ContextVar("campaign_collection", default=None)
ERRORS = (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired)
RUST_RESULT = re.compile(r"^test ([\w:]+) \.\.\. (ok|FAILED|ignored)\s*$", re.MULTILINE)
HARNESS_FRAME = re.compile(r"[\\/]scripts[\\/]([\w.-]+\.py)$")
# Credenziali e URL con password, in qualunque forma le scrivano i driver.
SECRETS = (
    re.compile(r"(://[^/\s:]+:)[^@\s]+(?=@)"),
    re.compile(r"((?:password|passwd|pwd|secret|token)\s*[=:]\s*)\S+", re.IGNORECASE),
)


def error_location(error: BaseException) -> str:
    """`ClassName at scripts/file.py:line`: the innermost harness frame, no message."""
    location = ""
    for frame in traceback.extract_tb(error.__traceback__):
        match = HARNESS_FRAME.search(frame.filename)
        if match:
            location = f"scripts/{match[1]}:{frame.lineno}"
    return type(error).__name__ + (f" at {location}" if location else "")


def redact(text: str) -> str:
    for pattern in SECRETS:
        text = pattern.sub(lambda match: match[1] + "<redatto>", text)
    return text


def failure_message(name: str, output: str) -> str:
    """Keep operational locations and numeric server codes, never assertion values."""
    block = re.search(r"---- " + re.escape(name) + r" stdout ----\n(.*?)(?=\n---- |\nfailures:|\ntest result:|\Z)",
                      output, re.DOTALL)
    message = "test did not pass; payload redacted"
    if block:
        location = re.search(r"\b((?:crates|src)/[\w/.-]+\.rs:\d+(?::\d+)?)", block[1])
        code = re.search(r"\bcodice (\d{1,6})\b", block[1])
        if location:
            message += "; location=" + location[1]
        if code:
            message += "; server_code=" + code[1]
    return message


def observe(output: str) -> None:
    """Called before checking a command's exit status, including failed commands."""
    active = _active.get()
    if active is not None:
        active.append(output)


def complete_command(command: list[str]) -> list[str]:
    """Cargo must also finish subsequent test binaries after a binary fails."""
    command = list(command)
    for index in range(len(command) - 1):
        if command[index:index + 2] == ["cargo", "test"]:
            if "--no-fail-fast" not in command:
                command.insert(index + 2, "--no-fail-fast")
            break
    return command


class Collection:
    def __init__(self, gate: str):
        self.gate = gate
        self.results: list[dict[str, str]] = []
        # Captured output and error of each failed stage, for `write_diagnostics`.
        self.captured: dict[tuple[str, str], tuple[str, str]] = {}

    @property
    def failed(self) -> bool:
        return any(row["outcome"] not in ("passed", "ignored") for row in self.results)

    @contextmanager
    def stage(self, version: str, stage: str, expected=()):
        outputs: list[str] = []
        token = _active.set(outputs)
        parent = _collection.set(self)
        error = None
        try:
            yield
        except ERRORS as caught:
            error = caught
            if isinstance(caught, subprocess.TimeoutExpired):
                partial = caught.stdout or ""
                outputs.append(partial.decode(errors="replace") if isinstance(partial, bytes) else partial)
        finally:
            _active.reset(token)
            _collection.reset(parent)
        seen = set()
        output = "\n".join(outputs)
        for name, status in dict.fromkeys(RUST_RESULT.findall(output)):
            expected_name = name if name in expected else name.rsplit("::", 1)[-1]
            # Default libtest runs also report the separately scheduled ignored family.
            if expected and expected_name not in expected and status == "ignored":
                continue
            outcome = {"ok": "passed", "FAILED": "failed", "ignored": "ignored"}[status]
            if expected and expected_name in expected and status == "ignored":
                outcome = "blocked"
            seen.add(expected_name)
            self.results.append(dict(version=version, stage=stage, test=name,
                                     outcome=outcome, message="" if outcome == "passed" else failure_message(name, output)))
        # Pytest -rA lists each case. Parameter values are payload: retain only
        # the function and a stable occurrence number, never the parameter ID.
        for index, match in enumerate(re.finditer(
                r"^(PASSED|FAILED|ERROR|SKIPPED|XFAIL|XPASS) ([\w./:-]+)(?:\[[^\n]*?\])?(?:\s|$)",
                "\n".join(outputs), re.MULTILINE)):
            status, name = match.groups()
            self.results.append(dict(version=version, stage=stage, test=f"{name}#{index}",
                                     outcome="passed" if status == "PASSED" else "ignored" if status in ("SKIPPED", "XFAIL") else "failed",
                                     message="" if status == "PASSED" else "pytest " + status.lower() + "; payload redacted"))
        for name in sorted(set(expected) - seen):
            self.results.append(dict(version=version, stage=stage, test=name,
                                     outcome="blocked", message="no test result observed"))
        if error is not None:
            where = error_location(error)
            self.captured[(version, stage)] = (where, redact(output))
            message = ("timeout" if isinstance(error, subprocess.TimeoutExpired) else "stage failed")
            message += f"; {where}; diagnostic redacted"
        else:
            message = ""
        self.results.append(dict(version=version, stage=stage, test=stage,
                                 outcome="failed" if error else "passed", message=message))

    def write_diagnostics(self, directory: Path) -> list[Path]:
        """One `<version>-<stage>.log` per failed stage: the error location and
        the captured command output, with credentials redacted. Best effort."""
        written = []
        try:
            directory.mkdir(parents=True, exist_ok=True)
        except OSError:
            return written
        for (version, stage), (where, output) in self.captured.items():
            name = re.sub(r"[^\w.-]+", "_", f"{version}-{stage}") + ".log"
            try:
                (directory / name).write_text(f"{where}\n\n{output}", encoding="utf-8")
                written.append(directory / name)
            except OSError:
                continue
        return written

    def finish(self) -> None:
        parent = _collection.get()
        if parent is not None and parent is not self:
            parent.results.extend(self.results)
            parent.captured.update(self.captured)
        print(json.dumps(dict(schema_version=1, gate=self.gate,
                              status="failed" if self.failed else "passed",
                              collection=self.results), sort_keys=True))
        if self.failed:
            raise RuntimeError("campaign collection contains failures")


def collect_all(items, operation, *, gate, key):
    """Attempt every independent item, then fail once with the complete ledger."""
    collection = Collection(gate)
    values = {}
    for item in items:
        identity = key(item)
        with collection.stage(identity, "measure"):
            values[identity] = operation(item)
            document = values[identity]
            if isinstance(document, dict):
                for observation in document.get("observations", ()):
                    collection.results.append(dict(
                        version=identity, stage="measure", test=observation["probe"],
                        outcome="passed", observed_outcome=observation["outcome"],
                        message="observation collected; detail redacted"))
    collection.finish()
    return values

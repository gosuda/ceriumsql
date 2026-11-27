from __future__ import annotations

import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
from typing import cast


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TypeError("expected string-key mapping")
    return cast(dict[str, object], value)


def sequence(value: object) -> list[object]:
    if not isinstance(value, list):
        raise TypeError("expected list")
    return cast(list[object], value)


def string(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("expected string")
    return value


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


workspace = Path.cwd()
proof_root = workspace / "proof"
proof = proof_root / "ci-tools/supersql-pr15-repair-focused-r24"
fixtures = proof_root / "ci-tools/supersql-pr15-review-r23-extra"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-repair-focused-r24"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: list[dict[str, object]] = []
failures: list[str] = []
observations: dict[str, object] = {}
prepared: dict[str, object] = {}


def run(name: str, command: list[str], cwd: Path, updates: dict[str, str] | None = None, expected: int = 0, required: tuple[str, ...] = (), stdin: str | None = None, seconds: int = 900) -> subprocess.CompletedProcess[str]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    try:
        result = subprocess.run(command, cwd=cwd, env=environment | (updates or {}), input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=seconds)
    except subprocess.TimeoutExpired as error:
        captured = error.stdout or b""
        text = captured.decode("utf-8", errors="replace") if isinstance(captured, bytes) else captured
        result = subprocess.CompletedProcess(command, 124, text + "\nFOCUSED TIMEOUT\n")
    accepted = result.returncode == expected and all(marker in result.stdout for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": result.returncode, "expected_exit": expected, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(result.stdout.encode())}
    (output / (name + ".log")).write_text(result.stdout, encoding="utf-8")
    results.append(entry)
    if not accepted:
        failures.append(name)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(result.stdout, end="", flush=True)
    print("FOCUSED_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    return result


def git(source: Path, *arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, text=True, env=environment).strip()


def identity(source: Path, spec: dict[str, object]) -> dict[str, str]:
    actual = {"head": git(source, "rev-parse", "HEAD"), "tree": git(source, "rev-parse", "HEAD^{tree}")}
    assert actual == {"head": string(spec["head"]), "tree": string(spec["tree"])}, actual
    assert git(source, "status", "--porcelain") == ""
    hashes = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert hashes == mapping(manifest["baseline_sha256"]) and len(hashes) == 231
    return actual


def parse_records(text: str, marker: str) -> list[dict[str, object]]:
    return [mapping(json.loads(line.split(marker, 1)[1])) for line in text.splitlines() if marker in line]


def test(source: Path, name: str, pattern: str, expected: int = 0, updates: dict[str, str] | None = None, required: tuple[str, ...] = ()) -> subprocess.CompletedProcess[str]:
    return run(name, ["go", "test", "-count=1", "-timeout=12m", "-run", pattern, "-v", "."], source, updates, expected, required, seconds=780)


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
specs = {string(mapping(value)["name"]): mapping(value) for value in sequence(manifest["sources"])}
for label, spec in specs.items():
    print("SOURCE_IDENTITY " + json.dumps({"source": label, **identity(workspace / label, spec)}), flush=True)
    assert run(label + "-go-cache-program", ["go", "env", "GOCACHEPROG"], workspace / label).stdout.strip() == ""
baseline = workspace / "baseline"
candidate = workspace / "candidate"
overlaid: list[Path] = []
try:
    assert run("format-narrow-splitter", ["gofmt", "-w", "regression_test.go", "regression_psql_boundary_test.go"], candidate).returncode == 0
    assert run("generate-catalogs", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"], candidate, {"CGO_ENABLED": "0"}).returncode == 0
    assert run("generate-docs", ["go", "run", "./internal/tools/docgen"], candidate, {"CGO_ENABLED": "0"}).returncode == 0
    changed = git(candidate, "diff", "--name-only").splitlines()
    assert set(changed) <= {"regression_test.go", "regression_psql_boundary_test.go", "docs/reference/sqlstates.md", "docs/reference/sql-compatibility.md"}, changed
    if changed:
        git(candidate, "add", "--", *changed)
    tree = git(candidate, "write-tree")
    source_paths = sorted(set(mapping(manifest["candidate_sha256"])) | set(changed))
    elements = [{"path": path, "content": (candidate / path).read_text(), "sha256": sha((candidate / path).read_bytes())} for path in source_paths]
    prepared = {"input_head": specs["candidate"]["head"], "input_tree": specs["candidate"]["tree"], "prepared_tree": tree, "elements": elements, "generated_or_formatted_paths": changed}
    write_json(output / "prepared-source.json", prepared)
    print("PREPARED_SOURCE " + json.dumps(prepared, sort_keys=True), flush=True)
    run("generated-doc-check", ["go", "run", "./internal/tools/docgen", "-check"], candidate, {"CGO_ENABLED": "0"})
    container = os.environ["PG_ORACLE_CONTAINER"]
    version = run("native-version", ["docker", "exec", container, "psql", "-X", "-A", "-t", "-U", "postgres", "-c", "SHOW server_version_num"], workspace)
    assert version.stdout.strip() == "180004"
    native = run("native-print-buffer", ["docker", "exec", "-i", container, "sh", "-c", "exec stdbuf -o0 -e0 psql -X -q -a -P pager=off -U postgres 2>&1"], workspace,
                 stdin=(proof / "psql-print-buffer.sql").read_text(), required=("\nBUFFER_STATE 00000\n", "\nBUFFER_ROWS 3\n", "\nAFTER_STATE 00000\n"))
    assert sha(native.stdout.encode()) == manifest["frozen_buffer_output_sha256"]
    updates = {"PR15_BUFFER_INPUT": str(proof / "psql-print-buffer.sql"), "PR15_BUFFER_OUTPUT": str(output / "native-print-buffer.log")}
    for label, source in (("baseline", baseline), ("candidate", candidate)):
        target = source / "pr15_psql_buffer_observation_test.go"
        assert not target.exists()
        target.write_bytes((proof / "print_buffer_test.go.txt").read_bytes())
        overlaid.append(target)
        test(source, label + "-print-buffer", "^TestPR15PsqlPrintBufferObservation$", updates=updates, required=("PSQL_BUFFER_OBSERVATION client_buffers=1 sql_units=1",))
    for relative in ("regression_psql_boundary_test.go", "testdata/postgres184/review/psql-print-buffer.sql"):
        target = baseline / relative
        assert not target.exists()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((candidate / relative).read_bytes())
        overlaid.append(target)
    test(baseline, "old-gset-red", "^TestRegressionPsqlCommandKeepsFollowingTransaction$", expected=1, required=("FAIL: TestRegressionPsqlCommandKeepsFollowingTransaction",))
    test(baseline, "old-non-gset-controls", "^TestRegressionPsql(PrintBufferStaysClient|CommandIgnoresSQLLexicalContents)$")
    test(candidate, "candidate-focused-regressions", "^Test(Aggregate|Regression|JSONPathTemporalOutputPostgres184|JSONPathTimestampTimezoneConversions|DropRoleRetainsObjectGrants|CursorEvaluatesRowErrors)")
    for path in overlaid:
        path.unlink(missing_ok=True)
    assert git(candidate, "diff", "--name-only") == ""
    assert git(candidate, "write-tree") == tree
    print("PREPARED_SOURCE_UNCHANGED " + tree, flush=True)
finally:
    for path in overlaid:
        path.unlink(missing_ok=True)
    for label, spec in specs.items():
        source = workspace / label
        git(source, "restore", "--source=HEAD", "--staged", "--worktree", "--", ".")
        print("SOURCE_RESTORED " + json.dumps({"source": label, **identity(source, spec)}), flush=True)
    report = {"manifest": manifest, "results": results, "failures": failures, "prepared_tree": prepared.get("prepared_tree"),
              "status": "combined source preparation and focused gset/native-buffer checks; full mandatory source gates and corpus attribution pending"}
    write_json(output / "results.json", report)
    print("COMBINED_PREPARATION_COMPLETE " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import cast

import yaml

def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TypeError("expected a string-key mapping")
    return cast(dict[str, object], value)

def string(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("expected a string")
    return value

def strings(value: object) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise TypeError("expected a string list")
    return cast(list[str], value)

def sequence(value: object) -> list[object]:
    if not isinstance(value, list):
        raise TypeError("expected a list")
    return cast(list[object], value)

def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()

source = Path.cwd()
proof_root = source.parent / "proof"
proof = proof_root / "ci-tools" / "supersql-pr15-review-r23"
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-review-r23-proof"
evidence.mkdir(exist_ok=True)
manifest = mapping(json.loads((proof / "manifest.json").read_text()))
head = string(manifest["head"])
tree = string(manifest["tree"])
parent = string(manifest["source_parent"])
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: list[dict[str, object]] = []
failures: list[str] = []

def report() -> None:
    (evidence / "results.json").write_text(json.dumps({"head": head, "tree": tree, "results": results, "failures": failures}, indent=2) + "\n")

def run(name: str, arguments: list[str], expected: int = 0, required: tuple[str, ...] = (), stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    print("COMMAND " + name + " " + json.dumps(arguments), flush=True)
    start = time.monotonic()
    try:
        result = subprocess.run(arguments, cwd=source, env=environment, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", timeout=900, check=False)
    except subprocess.TimeoutExpired as error:
        captured = error.stdout or b""
        text = captured.decode("utf-8", errors="replace") if isinstance(captured, bytes) else captured
        result = subprocess.CompletedProcess(arguments, 124, text + "\nOWNED COMMAND TIMEOUT\n")
    accepted = result.returncode == expected and all(marker in result.stdout for marker in required)
    entry: dict[str, object] = {"name": name, "command": arguments, "raw_exit": result.returncode, "expected_exit": expected, "accepted": accepted, "seconds": time.monotonic() - start, "log_sha256": hashlib.sha256(result.stdout.encode()).hexdigest()}
    (evidence / (name + ".log")).write_text(result.stdout)
    results.append(entry)
    if not accepted:
        failures.append(name)
    report()
    print("CONTROL_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    print(result.stdout[-50000:], flush=True)
    return result

def identity() -> dict[str, str]:
    actual = {key: subprocess.check_output(["git", "rev-parse", expression], cwd=source, text=True).strip() for key, expression in (("head", "HEAD"), ("tree", "HEAD^{tree}"))}
    assert actual == {"head": head, "tree": tree}, actual
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    changed = subprocess.check_output(["git", "diff", "--name-only", parent, "HEAD"], cwd=source, text=True).splitlines()
    assert sorted(changed) == sorted(strings(manifest["changed_paths"])), changed
    for path, expected in mapping(manifest["source_sha256"]).items():
        assert sha(source / path) == string(expected), path
    baseline_hashes = mapping(manifest["baseline_sha256"])
    actual_baselines = {path.relative_to(source).as_posix(): sha(path) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert actual_baselines == baseline_hashes
    assert len(actual_baselines) == 231
    print("CANDIDATE_IDENTITY " + json.dumps(actual | {"parent": parent, "preserved_baseline_count": "231"}, sort_keys=True), flush=True)
    return actual

for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha(proof_root / path) == string(expected), path
actual = identity()
(evidence / "identity.json").write_text(json.dumps({"source": actual, "manifest": manifest}, indent=2) + "\n")
assert run("cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == ""
mode = sys.argv[1]
if mode == "prepare":
    print("CANDIDATE_PREPARED " + json.dumps(actual, sort_keys=True), flush=True)
    raise SystemExit(bool(failures))
if mode != "proof":
    raise ValueError("expected prepare or proof")

run("create-review-oracle", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", "pr15_review_oracle"])
environment["SUPERSQL_PG184_DSN"] = "postgres://postgres:pw@localhost:5432/pr15_review_oracle?sslmode=disable"
run("postgres-18.4-psql-oracle", ["docker", "exec", "-i", os.environ["PG_ORACLE_CONTAINER"], "psql", "-X", "-U", "postgres", "-d", "pr15_review_oracle", "-At", "-v", "ON_ERROR_STOP=1"], stdin=(proof / "oracle.sql").read_text(), required=("VERSION|180004", "GSET_COMMIT 00000", "GSET_IDLE|t", "FIRST_ROW_ERROR 22012", "FAILED_CURSOR 55000", "HEALTHY_CURSOR 00000", "DOLLAR_CONTROL 00000", "LEXICAL_COMMENT|1", "LEXICAL_LINE|3"))
overlay = source / "pr15_review_witness_test.go"
assert not overlay.exists()
try:
    overlay.write_bytes((proof / "witness_test.go.txt").read_bytes())
    assert sha(overlay) == string(manifest["frozen_witness_sha256"])
    result = run("frozen-live-differentials", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15Review(JSONPathTimezoneDifferential|CursorOracle|SplitterKeepsStatementsAfterPsql)$", "-v", "."], required=("PR15_NATIVE_VERSION 180004", "PR15_DIFFERENTIAL_RECORD", "PASS: TestPR15ReviewJSONPathTimezoneDifferential", "PASS: TestPR15ReviewCursorOracle", "PASS: TestPR15ReviewSplitterKeepsStatementsAfterPsql"))
    record_lines = [line for line in result.stdout.splitlines() if "PR15_DIFFERENTIAL_RECORD {" in line]
    native_records = [mapping(json.loads(line.split("PR15_DIFFERENTIAL_RECORD ", 1)[1])) for line in record_lines]
    assert len(native_records) == 40, len(native_records)
    (evidence / "native-differentials.json").write_text(json.dumps(native_records, indent=2) + "\n")
finally:
    overlay.unlink(missing_ok=True)

focused = ["go", "test", "-count=1", "-timeout=10m", "-run", "^(TestJSONPathTimestampTimezoneConversions|TestRegressionPsqlCommand.*|TestCursorEvaluatesRowErrors)$", "-v", "."]
run("permanent-regressions", focused, required=("PASS: TestJSONPathTimestampTimezoneConversions", "PASS: TestRegressionPsqlCommandIgnoresSQLLexicalContents", "PASS: TestCursorEvaluatesRowErrors"))
jsonpath = source / "internal/query/builtin/jsonpath_execute.go"
saved = jsonpath.read_bytes()
try:
    text = saved.decode()
    arm = "\tcase source == 1114 && target == 1184: cast, timezone = 2028, true\n"
    assert text.count(arm) == 1
    jsonpath.write_text(text.replace(arm, ""))
    run("old-jsonpath-missing-cast", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestJSONPathTimestampTimezoneConversions$", "-v", "."], 1, ("FAIL: TestJSONPathTimestampTimezoneConversions", "22031"))
finally:
    jsonpath.write_bytes(saved)

splitter = source / "regression_test.go"
saved = splitter.read_bytes()
try:
    splitter.write_bytes(subprocess.check_output(["git", "show", parent + ":regression_test.go"], cwd=source))
    run("old-client-newline", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionPsqlCommand", "-v", "."], 1, ("standalone transaction", "PASS: TestRegressionPsqlCommandIgnoresSQLLexicalContents"))
finally:
    splitter.write_bytes(saved)

cursor_test = source / "cursor_proof_test.go"
saved = cursor_test.read_bytes()
try:
    cursor_test.write_bytes(subprocess.check_output(["git", "show", parent + ":cursor_proof_test.go"], cwd=source))
    run("old-cursor-proof-expectation", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestCursorEvaluatesRowErrors$", "-v", "."], 1, ('"55000"', "want 22012"))
finally:
    cursor_test.write_bytes(saved)

ci = mapping(yaml.load((source / ".github/workflows/ci.yml").read_text(), Loader=yaml.BaseLoader))
jobs = mapping(ci["jobs"])
steps = sequence(mapping(jobs["test-full"])["steps"])
baseline = mapping(steps[-1])
assert baseline["name"] == "Check bounded PostgreSQL 18.4 PR baselines"
script = string(baseline["run"])
assert script.count("export SUPERSQL_REGRESS_FILES") == 1
prefix = script.split("export SUPERSQL_REGRESS_FILES", 1)[0]
assert "go test" not in prefix
selector = source / "testdata/postgres184/pr_baselines.txt"
selector_bytes = selector.read_bytes()
run("bounded-selection-positive", ["bash", "-euo", "pipefail", "-c", prefix], required=("PR corpus selection:",))
for name, contents in (
    ("expanded-selection", selector_bytes + b"advisory_lock\n"),
    ("replaced-selection", selector_bytes.replace(b"alter_generic\n", b"advisory_lock\n", 1)),
    ("duplicate-selection", selector_bytes.replace(b"bit\n", b"alter_generic\n", 1)),
):
    try:
        selector.write_bytes(contents)
        run(name, ["bash", "-euo", "pipefail", "-c", prefix], 1)
    finally:
        selector.write_bytes(selector_bytes)
selected_baseline = source / "testdata/postgres184/baseline/alter_generic.txt"
saved = selected_baseline.read_bytes()
try:
    selected_baseline.unlink()
    run("missing-selected-baseline", ["bash", "-euo", "pipefail", "-c", prefix], 1)
finally:
    selected_baseline.write_bytes(saved)
run("restored-selection", ["bash", "-euo", "pipefail", "-c", prefix], required=("PR corpus selection:",))
run("restored-permanent-regressions", focused, required=("PASS: TestJSONPathTimestampTimezoneConversions", "PASS: TestCursorEvaluatesRowErrors"))
identity()
report()
print("PRIVATE_REVIEW_CONTROLS_COMPLETE " + json.dumps({"head": head, "tree": tree, "results": results, "failures": failures}, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

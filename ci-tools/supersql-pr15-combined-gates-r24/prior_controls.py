from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import cast

source = Path.cwd()
proof = source.parent / "proof" / "ci-tools" / "supersql-pr15-combined-gates-r24"
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-combined-gates-r24-retained-controls"
evidence.mkdir(exist_ok=True)
manifest = cast(dict[str, str], json.loads((proof / "manifest.json").read_text()))
environment = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: dict[str, int] = {}

def run(name: str, args: list[str], expected: int = 0, required: str = "", updates: dict[str, str] | None = None, stdin: str | None = None) -> str:
    print(f"RUN {name}: {args!r}", flush=True)
    result = subprocess.run(args, cwd=source, env=environment | (updates or {}), text=True, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
    (evidence / f"{name}.log").write_text(result.stdout)
    results[name] = result.returncode
    (evidence / "results.json").write_text(json.dumps({"manifest": manifest, "exits": results}, sort_keys=True, indent=2) + "\n")
    print(f"EXIT {name}: {result.returncode}\n{result.stdout[-24000:]}", flush=True)
    assert result.returncode == expected, (name, result.returncode, expected)
    if required:
        assert required in result.stdout, (name, required)
    return result.stdout

def identity() -> None:
    for expression, expected in [("HEAD", manifest["head"]), ("HEAD^{tree}", manifest["tree"])]:
        assert subprocess.check_output(["git", "rev-parse", expression], cwd=source, text=True).strip() == expected
    print("SUPERSQL_SOURCE " + json.dumps(manifest, sort_keys=True), flush=True)


identity()
assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
assert sys.argv[1] == "proof"
run("create-oracle-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", "cursor_oracle"])
oracle = run("postgres-18.4-cursor-oracle", ["docker", "exec", "-i", os.environ["PG_ORACLE_CONTAINER"], "psql", "-X", "-U", "postgres", "-d", "cursor_oracle", "-At", "-v", "ON_ERROR_STOP=1"], stdin=(proof / "retained_oracle.sql").read_text())
for marker in ["PostgreSQL 18.4", "FAILED_FETCH 55000", "RECOVERED_COMMIT 00000", "DROPPED_CURSOR 34000", "MATERIALIZE_COMMIT 22012", "KEPT_INSERT|7", "ROLLED_BACK|0"]:
    assert marker in oracle, marker
formatted = run("format", ["gofmt", "-l", "regression_fixture_test.go", "regression_review_test.go", "internal/query/session/cursor.go", "bootstrap.go"])
if formatted.strip():
    run("format-diff", ["gofmt", "-d", "regression_fixture_test.go", "regression_review_test.go", "internal/query/session/cursor.go"])
    raise AssertionError("candidate must be gofmt clean")
test = ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestRegression(FailedHoldable|HoldableMaterialization|FixtureCopyPreserves)", "-v", "."]
run("focused", test, required="--- PASS: TestRegressionFixtureCopyPreservesColumnsAndFilter")
cursor = source / "internal/query/session/cursor.go"
candidate = cursor.read_bytes()
try:
    text = candidate.decode()
    before = "if cursor.holdable && !cursor.failed {"
    assert text.count(before) == 1
    cursor.write_text(text.replace(before, "if cursor.holdable {"))
    output = run("old-failed-holdable-commit", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionFailedHoldableCursorAllowsRecoveredCommit$", "-v", "."], 1, "recovered holdable cursor")
    assert '"COMMIT": state="55000"' in output
finally:
    cursor.write_bytes(candidate)
try:
    text = candidate.decode()
    before = "if materializeErr := cursor.materialize(statementContext); materializeErr != nil {"
    assert text.count(before) == 1
    cursor.write_text(text.replace(before, "if materializeErr := cursor.materialize(statementContext); false {"))
    output = run("ignored-materialization-error", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionHoldableMaterializationFailureStillAbortsCommit$", "-v", "."], 1, 'want "22012"')
finally:
    cursor.write_bytes(candidate)
fixture = source / "regression_fixture_test.go"
candidate = fixture.read_bytes()
try:
    fixture.write_bytes(subprocess.check_output(["git", "show", f"{manifest['original']}:regression_fixture_test.go"], cwd=source))
    run("old-copy-resolution", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionFixtureCopyPreservesColumnsAndFilter$", "-v", "."], 1, "fixture COPY was not resolved")
finally:
    fixture.write_bytes(candidate)
run("restored-focused", test, required="--- PASS: TestRegressionFailedHoldableCursorAllowsRecoveredCommit")
run("source-restored", ["git", "diff", "--exit-code"])
identity()
print("SUPERSQL_REVIEW_PROOF_COMPLETE " + json.dumps(results, sort_keys=True), flush=True)

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import cast

source = Path.cwd()
proof = source.parent / "proof" / "ci-tools" / "supersql-fixtures"
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-fixture-evidence"
evidence.mkdir(exist_ok=True)
manifest = cast(dict[str, str], json.loads((proof / "manifest.json").read_text()))
environment = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: dict[str, int] = {}

def run(name: str, args: list[str], expected: int = 0, required: str = "", updates: dict[str, str] | None = None) -> str:
    print(f"RUN {name}: {args!r}", flush=True)
    result = subprocess.run(args, cwd=source, env=environment | (updates or {}), text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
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
if sys.argv[1] == "proof":
    formatted = run("format", ["gofmt", "-l", "regression_test.go", "regression_fixture_test.go", "internal/query/session/cursor.go"])
    if formatted.strip():
        run("format-diff", ["gofmt", "-d", "regression_test.go", "regression_fixture_test.go", "internal/query/session/cursor.go"])
        raise AssertionError("candidate must be gofmt clean")
    test = ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestRegression(Fixture|Fixtures|Schedule)", "-v", "."]
    run("focused", test, required="--- PASS: TestRegressionFixturesAndFourWorkerCursorCapacity")
    cursor = source / "internal/query/session/cursor.go"
    original = cursor.read_bytes()
    try:
        cursor.write_bytes(subprocess.check_output(["git", "show", "7a0a1c764f14149103fdb4a62fcc30dc5d60cb6d:internal/query/session/cursor.go"], cwd=source))
        output = run("old-cursor-state", ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestRegressionFixturesAndFourWorkerCursorCapacity$", "-v", "."], 1, "populated cursor")
        assert 'want "55000"' in output and 'state="22012"' in output
    finally:
        cursor.write_bytes(original)
    bootstrap = source / "bootstrap.go"
    original = bootstrap.read_bytes()
    try:
        text = original.decode()
        assert text.count("maxGroups := max(1024, parallelism*4)") == 1
        bootstrap.write_text(text.replace("maxGroups := max(1024, parallelism*4)", "maxGroups := max(16, parallelism*4)"))
        output = run("old-capacity", ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestRegressionFixturesAndFourWorkerCursorCapacity$", "-v", "."], 1, "four-worker portal")
        assert "state=53200" in output
    finally:
        bootstrap.write_bytes(original)
    regression = source / "regression_test.go"
    original = regression.read_bytes()
    try:
        text = original.decode()
        block = '\t\tif err := resolveRegressionFixtureCopies(corpus, statements); err != nil {\n\t\t\tt.Fatalf("%s: resolve fixture COPY: %v", name, err)\n\t\t}\n'
        assert text.count(block) == 1
        regression.write_text(text.replace(block, ""))
        run("omitted-fixture-load", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionScheduleLoadsCopyFixtures$", "-v", "."], 1, "baseline mismatches")
    finally:
        regression.write_bytes(original)
    run("restored-focused", test, required="--- PASS: TestRegressionScheduleLoadsCopyFixtures")
    run("source-restored", ["git", "diff", "--exit-code"])
    identity()
    print("SUPERSQL_PROOF_COMPLETE " + json.dumps(results, sort_keys=True), flush=True)
elif sys.argv[1] == "docs":
    run("docgen-refresh", ["go", "run", "./internal/tools/docgen"])
    changed = subprocess.check_output(["git", "diff", "--name-only"], cwd=source, text=True).splitlines()
    assert changed == ["docs/reference/sqlstates.md"], changed
    run("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
    path = source / changed[0]
    data = path.read_text()
    print("DOCGEN_FILE " + json.dumps({"path": changed[0], "sha256": hashlib.sha256(data.encode()).hexdigest(), "content": data}, sort_keys=True), flush=True)
    subprocess.run(["git", "add", "--", changed[0]], cwd=source, check=True)
    print("DOCGEN_TREE " + subprocess.check_output(["git", "write-tree"], cwd=source, text=True).strip(), flush=True)
elif sys.argv[1] == "ratchet":
    selected = "test_setup,int8,oid,bit,regproc,date,time,misc_sanity,insert_conflict,inherit,create_am,hash_func,select_into,select_distinct_on,transactions,brin_bloom,alter_generic,dbsize,merge,tidrangescan,collate.windows.win1252,portals_p2,tsdicts,json,sqljson_jsontable,prepare,largeobject,partition_aggregate,compression"
    updates = {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": selected, "SUPERSQL_REGRESS_DUMP": str(evidence / "dump")}
    command = ["go", "test", "-count=1", "-timeout=0", "-run", "^TestPostgres18OfficialRegression$", "-v", "."]
    try:
        run("regenerate", command + ["-update"], updates=updates)
        run("ratchet", command, updates=updates)
    finally:
        paths = sorted((source / "testdata/postgres184/baseline").glob("*.txt"))
        for path in paths:
            data = path.read_text()
            print("BASELINE_FILE " + json.dumps({"path": str(path.relative_to(source)), "sha256": hashlib.sha256(data.encode()).hexdigest(), "content": data}, sort_keys=True), flush=True)
        subprocess.run(["git", "diff", "--stat"], cwd=source, check=True)
else:
    raise ValueError(sys.argv[1])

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
for path, expected in mapping(manifest["candidate_sha256"]).items():
    assert sha((workspace / "candidate" / path).read_bytes()) == string(expected), path
baseline = workspace / "baseline"
candidate = workspace / "candidate"
overlay_name = "pr15_focused_observation_test.go"
overlaid: list[Path] = []
baseline_map = output / "baseline-expected-map.json"
candidate_map = output / "candidate-expected-map.json"
try:
    format_paths = [string(value) for value in sequence(manifest["format_paths"])]
    assert run("format-authored-files", ["gofmt", "-w", *format_paths], candidate).returncode == 0
    assert run("generate-catalogs", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"], candidate, {"CGO_ENABLED": "0"}).returncode == 0
    assert run("generate-docs", ["go", "run", "./internal/tools/docgen"], candidate, {"CGO_ENABLED": "0"}).returncode == 0
    changed = git(candidate, "diff", "--name-only").splitlines()
    allowed = set(format_paths) | set(string(value) for value in sequence(manifest["generated_paths"]))
    assert set(changed) <= allowed, changed
    if changed:
        git(candidate, "add", "--", *changed)
    tree = git(candidate, "write-tree")
    source_paths = sorted(set(mapping(manifest["candidate_sha256"])) | set(changed))
    elements: list[dict[str, object]] = []
    for path in source_paths:
        data = (candidate / path).read_bytes()
        elements.append({"path": path, "content": data.decode("utf-8"), "sha256": sha(data)})
    prepared = {"input_head": specs["candidate"]["head"], "input_tree": specs["candidate"]["tree"], "prepared_tree": tree, "elements": elements, "generated_or_formatted_paths": changed}
    write_json(output / "prepared-source.json", prepared)
    print("PREPARED_SOURCE " + json.dumps(prepared, sort_keys=True), flush=True)
    assert run("generated-doc-check", ["go", "run", "./internal/tools/docgen", "-check"], candidate, {"CGO_ENABLED": "0"}).returncode == 0
    for path in sequence(manifest["baseline_overlay_paths"]):
        relative = string(path)
        target = baseline / relative
        assert not target.exists(), relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((candidate / relative).read_bytes())
        overlaid.append(target)
    for source in (baseline, candidate):
        target = source / overlay_name
        assert not target.exists()
        target.write_bytes((proof / "observe_test.go.txt").read_bytes())
        overlaid.append(target)
    for name in ("TestJSONPathTemporalOutputPostgres184", "TestRegressionEchoPostgres184", "TestDropRoleRetainsObjectGrants", "TestJSONPathTimestampTimezoneConversions", "TestRegressionPsqlCommandKeepsFollowingTransaction"):
        test(baseline, "old-" + name, "^" + name + "$", expected=1, required=("FAIL: " + name,))
    test(baseline, "old-literal-identity", "^TestRegressionEchoKeepsLiteralIdentity$", expected=1, required=("FAIL: TestRegressionEchoKeepsLiteralIdentity",))
    for label, source, target in (("baseline", baseline, baseline_map), ("candidate", candidate, candidate_map)):
        test(source, label + "-expected-map", "^TestPR15ExpectedErrorMaps$", updates={"PR15_EXPECTED_MAP": str(target)}, required=("EXPECTED_MAP_COMPLETE files=231",))
    if baseline_map.exists() and candidate_map.exists():
        def keyed(path: Path) -> dict[tuple[str, object, str], dict[str, object]]:
            entries = [mapping(value) for value in sequence(json.loads(path.read_text()))]
            return {(string(value["file"]), value["line"], string(value["sha256"])): value for value in entries}
        old_map, new_map = keyed(baseline_map), keyed(candidate_map)
        changes = [{"old": old_map.get(key), "candidate": value} for key, value in new_map.items() if key not in old_map or old_map[key]["expected_error"] != value["expected_error"]]
        removed = [value for key, value in old_map.items() if key not in new_map]
        observations["expected_error_map"] = {"old_count": len(old_map), "candidate_count": len(new_map), "changes": changes, "removed": removed}
        write_json(output / "expected-map-changes.json", observations["expected_error_map"])
        print("EXPECTED_ERROR_MAP_CHANGES " + json.dumps(observations["expected_error_map"], sort_keys=True), flush=True)
    permanent = "^Test(JSONPathTemporalOutputPostgres184|JSONPathTimestampTimezoneConversions|RegressionEchoPostgres184|RegressionEchoKeepsLiteralIdentity|RegressionEchoKeepsEncodingBytes|DropRoleRetainsObjectGrants|RegressionPsqlCommandKeepsFollowingTransaction|RegressionPsqlCommandIgnoresSQLLexicalContents|CIFixExpectedErrorTrailingComments|CursorEvaluatesRowErrors)$"
    test(candidate, "candidate-permanent-regressions", permanent)
    run("candidate-role-binder-control", ["go", "test", "-count=1", "./internal/query/bind", "-run", "^TestHasObjectPrivilegeAndGrantOption$"], candidate)
    container = os.environ["PG_ORACLE_CONTAINER"]
    run("create-echo-database", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_repair_echo"], workspace)
    native_echo = run("native-echo-output", ["docker", "exec", "-i", container, "sh", "-c", "exec stdbuf -o0 -e0 psql -X -q -a -P pager=off -U postgres -d pr15_repair_echo 2>&1"], workspace, stdin=(fixtures / "plpgsql-echo.sql").read_text(), required=("PL_COMMENT 42804", "PL_REPEAT_MISSING_AFTER 42P01"))
    assert sha(native_echo.stdout.encode()) == string(manifest["ordered_echo_sha256"])
    run("create-candidate-oracle", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_repair_candidate"], workspace)
    updates = {
        "SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/pr15_repair_candidate?sslmode=disable&default_query_exec_mode=simple_protocol",
        "PR15_FOCUSED_FIXTURES": str(fixtures),
        "PR15_FORMAT_CASES": str(proof / "formats.json"),
        "PR15_ECHO_OUTPUT": str(output / "native-echo-output.log"),
        "PR15_AFFECTED_JSONPATH": str(proof / "affected-jsonpath.json"),
    }
    native_records: list[dict[str, object]] = []
    echo_records: list[dict[str, object]] = []
    for suite, name, count in (("temporal", "TestPR15FocusedTemporalFormats", 256), ("lifecycle", "TestPR15FocusedRoleDependency", 27), ("echo", "TestPR15FocusedEchoClassification", 15), ("cursor", "TestPR15FocusedCursorAbort", 24), ("affected-jsonpath", "TestPR15AffectedJSONPathRows", 13)):
        result = test(candidate, "native-" + suite, "^" + name + "$", updates=updates, required=("PR15_FOCUSED_SUITE " + suite + " count=" + str(count) + " native_violations=0 mismatches=0",))
        native_records.extend(parse_records(result.stdout, "PR15_FOCUSED_RECORD "))
        echo_records.extend(parse_records(result.stdout, "PR15_ECHO_RECORD "))
    write_json(output / "native-records.json", native_records)
    write_json(output / "echo-records.json", echo_records)
    observations["native_counts"] = {"records": len(native_records), "echo": len(echo_records), "unsupported_control": "has_table_privilege is still 0A000/server_observability; stored ACL is checked by TestDropRoleRetainsObjectGrants"}
    run("candidate-focused-race", ["go", "test", "-race", "-count=1", "-timeout=12m", "-run", permanent, "."], candidate, seconds=780)
    selected = [string(value) for value in sequence(manifest["observed_corpora"])]
    saved = {name: (candidate / ("testdata/postgres184/baseline/" + name + ".txt")).read_bytes() for name in selected}
    try:
        corpus_env = {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": ",".join(selected)}
        run("candidate-scoped-corpus-observation", ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestPostgres18OfficialRegression$", "-v", ".", "-args", "-update"], candidate, corpus_env, seconds=960)
        changes = git(candidate, "diff", "--name-only").splitlines()
        assert set(changes) <= {"testdata/postgres184/baseline/" + name + ".txt" for name in selected}, changes
        corpus_records: dict[str, object] = {}
        for name in selected:
            path = candidate / ("testdata/postgres184/baseline/" + name + ".txt")
            before, after = saved[name].decode(), path.read_text()
            corpus_records[name] = {"before": before, "observed": after, "before_sha256": sha(saved[name]), "observed_sha256": sha(path.read_bytes()), "diff": "".join(difflib.unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True), fromfile="maintained/" + name, tofile="candidate-observed/" + name))}
        observations["scoped_corpora"] = {"mode": "observation only; no baseline rewrite accepted by this job", "source_tree": tree, "files": corpus_records}
        write_json(output / "scoped-corpora.json", observations["scoped_corpora"])
        print("SCOPED_CORPUS_OBSERVATION " + json.dumps(observations["scoped_corpora"], sort_keys=True), flush=True)
    finally:
        for name, data in saved.items():
            (candidate / ("testdata/postgres184/baseline/" + name + ".txt")).write_bytes(data)
    for path in overlaid:
        path.unlink(missing_ok=True)
    assert git(candidate, "diff", "--name-only") == ""
    assert git(candidate, "write-tree") == string(prepared["prepared_tree"])
    print("PREPARED_SOURCE_UNCHANGED " + string(prepared["prepared_tree"]), flush=True)
except BaseException as error:
    failures.append("focused-exception: " + type(error).__name__ + ": " + str(error))
    raise
finally:
    for path in overlaid:
        path.unlink(missing_ok=True)
    for label, spec in specs.items():
        source = workspace / label
        git(source, "restore", "--source=HEAD", "--staged", "--worktree", "--", ".")
        print("SOURCE_RESTORED " + json.dumps({"source": label, **identity(source, spec)}), flush=True)
    report = {"manifest": manifest, "results": results, "failures": failures, "observations": observations, "prepared_tree": prepared.get("prepared_tree"), "status": "focused candidate proof and scoped observations; full mandatory gates and baseline review still required"}
    write_json(output / "results.json", report)
    print("FOCUSED_REPAIR_COMPLETE " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

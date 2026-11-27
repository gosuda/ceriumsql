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
selected = [string(value) for value in sequence(manifest["observed_corpora"])]
saved = {name: (baseline / ("testdata/postgres184/baseline/" + name + ".txt")).read_bytes() for name in selected}
try:
    for source in (baseline, candidate):
        target = source / overlay_name
        assert not target.exists()
        target.write_bytes((proof / "observe_test.go.txt").read_bytes())
        overlaid.append(target)
    container = os.environ["PG_ORACLE_CONTAINER"]
    run("create-result-row-database", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_result_row"], workspace)
    native_echo = run(
        "native-result-row-output",
        ["docker", "exec", "-i", container, "sh", "-c", "exec stdbuf -o0 -e0 psql -X -q -a -P pager=off -U postgres -d pr15_result_row 2>&1"],
        workspace, stdin=(proof / "result-row-echo.sql").read_text(),
        required=("ECHO_LITERAL 00000", "ECHO_MISSING 42883"),
    )
    updates = {"PR15_RESULT_ROW_INPUT": str(proof / "result-row-echo.sql"), "PR15_RESULT_ROW_OUTPUT": str(output / "native-result-row-output.log")}
    for label, source in (("baseline", baseline), ("candidate", candidate)):
        test(source, label + "-result-row-red", "^TestPR15EchoResultRowObservation$", expected=1, updates=updates,
             required=("ECHO_RESULT_ROW_OBSERVATION count=2 mismatches=1", "FAIL: TestPR15EchoResultRowObservation"))
    observations["result_row_echo"] = {
        "source_sha256": sha((proof / "result-row-echo.sql").read_bytes()),
        "native_output": native_echo.stdout, "native_output_sha256": sha(native_echo.stdout.encode()),
        "status": "frozen old and current candidate mismatch before any new matcher repair",
    }
    run("create-projected-oracle", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_projected"], workspace)
    updates = {
        "SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/pr15_projected?sslmode=disable&default_query_exec_mode=simple_protocol",
        "PR15_AFFECTED_JSONPATH": str(proof / "affected-jsonpath.json"),
    }
    result = test(candidate, "native-affected-jsonpath-text", "^TestPR15AffectedJSONPathRows$", updates=updates,
                  required=("PR15_FOCUSED_SUITE affected-jsonpath count=13 native_violations=0 mismatches=0",))
    records = parse_records(result.stdout, "PR15_FOCUSED_RECORD ")
    write_json(output / "projected-native-records.json", records)
    observations["affected_jsonpath_text"] = {"records": records, "status": "same13 exact queries with explicit SQL text projection on both engines; original native JSONB byte transport remains in prior failed proof"}
    corpus_env = {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": ",".join(selected)}
    run("maintained-scoped-corpus-observation", ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestPostgres18OfficialRegression$", "-v", ".", "-args", "-update"], baseline, corpus_env, seconds=960)
    changes = git(baseline, "diff", "--name-only").splitlines()
    assert set(changes) <= {"testdata/postgres184/baseline/" + name + ".txt" for name in selected}, changes
    candidate_observation = mapping(json.loads((proof / "previous-candidate-scoped.json").read_text(encoding="utf-8")))
    assert candidate_observation["source_tree"] == specs["candidate"]["tree"]
    prior_files = mapping(candidate_observation["files"])
    corpus_records: dict[str, object] = {}
    for name in selected:
        path = baseline / ("testdata/postgres184/baseline/" + name + ".txt")
        before, observed = saved[name].decode(), path.read_text()
        prior = mapping(prior_files[name])
        assert prior["before_sha256"] == sha(saved[name])
        previous_candidate = string(prior["observed"])
        assert prior["observed_sha256"] == sha(previous_candidate.encode())
        corpus_records[name] = {
            "saved": before, "maintained_observed": observed, "candidate_observed": previous_candidate,
            "saved_sha256": sha(saved[name]), "maintained_observed_sha256": sha(path.read_bytes()),
            "candidate_observed_sha256": prior["observed_sha256"],
            "saved_to_maintained": "".join(difflib.unified_diff(before.splitlines(keepends=True), observed.splitlines(keepends=True), fromfile="saved/" + name, tofile="maintained-observed/" + name)),
            "maintained_to_candidate": "".join(difflib.unified_diff(observed.splitlines(keepends=True), previous_candidate.splitlines(keepends=True), fromfile="maintained-observed/" + name, tofile="candidate-observed/" + name)),
        }
    observations["scoped_corpus_causality"] = {"files": corpus_records, "candidate_proof": manifest["prior_focused_proof"], "mode": "same five-file schedule; both observations preserved, no baseline rewrite accepted"}
    write_json(output / "scoped-corpus-causality.json", observations["scoped_corpus_causality"])
    print("SCOPED_CORPUS_CAUSALITY " + json.dumps(observations["scoped_corpus_causality"], sort_keys=True), flush=True)
finally:
    for name, data in saved.items():
        (baseline / ("testdata/postgres184/baseline/" + name + ".txt")).write_bytes(data)
    for path in overlaid:
        path.unlink(missing_ok=True)
    for label, spec in specs.items():
        source = workspace / label
        git(source, "restore", "--source=HEAD", "--staged", "--worktree", "--", ".")
        print("SOURCE_RESTORED " + json.dumps({"source": label, **identity(source, spec)}), flush=True)
    report = {"manifest": manifest, "results": results, "failures": failures, "observations": observations,
              "status": "bounded native observation and harness correction; result-row matcher defect remains unfixed; no full-gate success claim"}
    write_json(output / "results.json", report)
    print("BOUNDED_OBSERVATION_COMPLETE " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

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
try:
    format_paths = ["regression_test.go", "regression_echo_test.go"]
    assert run("format-echo-files", ["gofmt", "-w", *format_paths], candidate).returncode == 0
    changed = git(candidate, "diff", "--name-only").splitlines()
    assert set(changed) <= set(format_paths)
    if changed:
        git(candidate, "add", "--", *changed)
    tree = git(candidate, "write-tree")
    elements = [{"path": path, "content": (candidate / path).read_text(), "sha256": sha((candidate / path).read_bytes())} for path in sorted(mapping(manifest["candidate_sha256"]))]
    prepared = {"input_head": specs["candidate"]["head"], "input_tree": specs["candidate"]["tree"], "prepared_tree": tree, "elements": elements, "formatted_paths": changed}
    write_json(output / "prepared-source.json", prepared)
    print("PREPARED_SOURCE " + json.dumps(prepared, sort_keys=True), flush=True)
    for source in (baseline, candidate):
        target = source / overlay_name
        assert not target.exists()
        target.write_bytes((proof / "observe_test.go.txt").read_bytes())
        overlaid.append(target)
    container = os.environ["PG_ORACLE_CONTAINER"]
    run("create-echo-database", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_echo_layout"], workspace)
    native_outputs: dict[str, object] = {}
    for name, markers in (
        ("result-row-echo", ("ECHO_LITERAL 00000", "ECHO_MISSING 42883")),
        ("header-echo", ("HEADER_LITERAL 00000", "HEADER_MISSING 42883")),
        ("layout-controls", ("INDENTED_STATE 42883", "DIVIDER_STATE 42883")),
    ):
        native = run("native-" + name, ["docker", "exec", "-i", container, "sh", "-c", "exec stdbuf -o0 -e0 psql -X -q -a -P pager=off -U postgres -d pr15_echo_layout 2>&1"], workspace, stdin=(proof / (name + ".sql")).read_text(), required=markers)
        native_outputs[name] = {"input": (proof / (name + ".sql")).read_text(), "input_sha256": sha((proof / (name + ".sql")).read_bytes()), "output": native.stdout, "output_sha256": sha(native.stdout.encode())}
    assert mapping(native_outputs["result-row-echo"])["output_sha256"] == manifest["frozen_row_output_sha256"]
    for label, source in (("baseline", baseline), ("candidate", candidate)):
        row_expected = 1 if label == "baseline" else 0
        test(source, label + "-result-row", "^TestPR15EchoResultRowObservation$", expected=row_expected,
             updates={"PR15_RESULT_ROW_INPUT": str(proof / "result-row-echo.sql"), "PR15_RESULT_ROW_OUTPUT": str(output / "native-result-row-echo.log")},
             required=("ECHO_RESULT_ROW_OBSERVATION count=2 mismatches=" + str(row_expected),))
        test(source, label + "-header", "^TestPR15EchoHeaderObservation$", expected=row_expected,
             updates={"PR15_HEADER_INPUT": str(proof / "header-echo.sql"), "PR15_HEADER_OUTPUT": str(output / "native-header-echo.log")},
             required=("ECHO_HEADER_OBSERVATION count=2 mismatches=" + str(row_expected),))
        test(source, label + "-layout-controls", "^TestPR15EchoLayoutObservation$",
             updates={"PR15_LAYOUT_INPUT": str(proof / "layout-controls.sql"), "PR15_LAYOUT_OUTPUT": str(output / "native-layout-controls.log")},
             required=("ECHO_LAYOUT_OBSERVATION count=2 mismatches=0",))
    for name, expected in mapping(manifest["frozen_output_sha256"]).items():
        assert mapping(native_outputs[name])["output_sha256"] == expected
    original_matcher = (candidate / "regression_test.go").read_bytes()
    needle = b"\t\t\tstart, rows = previousStart, 0\n"
    assert original_matcher.count(needle) == 1
    try:
        (candidate / "regression_test.go").write_bytes(original_matcher.replace(needle, needle + b"\t\t\tstart = next\n"))
        test(candidate, "header-range-mutant-red", "^TestPR15EchoHeaderObservation$", expected=1,
             updates={"PR15_HEADER_INPUT": str(proof / "header-echo.sql"), "PR15_HEADER_OUTPUT": str(output / "native-header-echo.log")},
             required=("ECHO_HEADER_OBSERVATION count=2 mismatches=1", "FAIL: TestPR15EchoHeaderObservation"))
        test(candidate, "row-range-mutant-control", "^TestPR15EchoResultRowObservation$",
             updates={"PR15_RESULT_ROW_INPUT": str(proof / "result-row-echo.sql"), "PR15_RESULT_ROW_OUTPUT": str(output / "native-result-row-echo.log")},
             required=("ECHO_RESULT_ROW_OBSERVATION count=2 mismatches=0",))
    finally:
        (candidate / "regression_test.go").write_bytes(original_matcher)
    assert git(candidate, "diff", "--name-only") == ""
    observations["native_echo"] = native_outputs
    write_json(output / "native-echo.json", native_outputs)
    test(candidate, "candidate-permanent-echo-controls", "^TestRegressionEcho")
    run("candidate-echo-race", ["go", "test", "-race", "-count=1", "-timeout=12m", "-run", "^TestRegressionEcho", "."], candidate, seconds=780)
    maps: dict[str, dict[tuple[str, object, str], dict[str, object]]] = {}
    map_hashes: dict[str, str] = {}
    for label, source in (("baseline", baseline), ("candidate", candidate)):
        target = output / (label + "-expected-map.json")
        test(source, label + "-expected-map", "^TestPR15ExpectedErrorMaps$", updates={"PR15_EXPECTED_MAP": str(target)}, required=("EXPECTED_MAP_COMPLETE files=231",))
        entries = [mapping(value) for value in sequence(json.loads(target.read_text()))]
        maps[label] = {(string(value["file"]), value["line"], string(value["sha256"])): value for value in entries}
        map_hashes[label] = sha(target.read_bytes())
    assert map_hashes["baseline"] == manifest["previous_candidate_map_sha256"]
    old_map, new_map = maps["baseline"], maps["candidate"]
    changes = [{"old": old_map.get(key), "candidate": value} for key, value in new_map.items() if key not in old_map or old_map[key]["expected_error"] != value["expected_error"]]
    removed = [value for key, value in old_map.items() if key not in new_map]
    observations["expected_error_map"] = {"source_from": specs["baseline"], "source_to_tree": tree, "old_count": len(old_map), "candidate_count": len(new_map), "hashes": map_hashes, "changes": changes, "removed": removed}
    write_json(output / "expected-map-changes.json", observations["expected_error_map"])
    print("EXPECTED_ERROR_MAP_CHANGES " + json.dumps(observations["expected_error_map"], sort_keys=True), flush=True)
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
    report = {"manifest": manifest, "results": results, "failures": failures, "observations": observations, "prepared_tree": prepared.get("prepared_tree"),
              "status": "bounded aligned row/header repair and causal control; full mandatory gates and causal baseline updates remain pending; no all-psql-format identity claim"}
    write_json(output / "results.json", report)
    print("ECHO_LAYOUT_PROOF_COMPLETE " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

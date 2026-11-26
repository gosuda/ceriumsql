from __future__ import annotations

import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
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


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


workspace = Path.cwd()
proof_root = workspace / "proof"
proof = proof_root / "ci-tools/supersql-pr15-review-focused-r23"
fixtures = proof_root / "ci-tools/supersql-pr15-review-r23-extra"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-review-focused-r23"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: list[dict[str, object]] = []
failures: list[str] = []
observations: dict[str, object] = {}


def run(name: str, command: list[str], cwd: Path = workspace, updates: dict[str, str] | None = None, expected: int | tuple[int, ...] = 0, required: tuple[str, ...] = (), stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    try:
        result = subprocess.run(command, cwd=cwd, env=environment | (updates or {}), input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=900)
    except subprocess.TimeoutExpired as error:
        captured = error.stdout or b""
        text = captured.decode("utf-8", errors="replace") if isinstance(captured, bytes) else captured
        result = subprocess.CompletedProcess(command, 124, text + "\nOBSERVATION TIMEOUT\n")
    accepted = result.returncode in (expected if isinstance(expected, tuple) else (expected,)) and all(marker in result.stdout for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": result.returncode, "expected_exit": expected, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": hashlib.sha256(result.stdout.encode()).hexdigest()}
    (output / (name + ".log")).write_text(result.stdout, encoding="utf-8")
    results.append(entry)
    if not accepted:
        failures.append(name)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(result.stdout, end="", flush=True)
    print("OBSERVATION_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    return result


def identity(source: Path, spec: dict[str, object]) -> dict[str, str]:
    actual = {key: subprocess.check_output(["git", "rev-parse", expression], cwd=source, text=True).strip() for key, expression in (("head", "HEAD"), ("tree", "HEAD^{tree}"))}
    assert actual == {"head": string(spec["head"]), "tree": string(spec["tree"])}, actual
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    hashes = {path.relative_to(source).as_posix(): sha(path) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert hashes == mapping(manifest["baseline_sha256"])
    assert len(hashes) == 231
    return actual


def parse_records(text: str, marker: str) -> list[dict[str, object]]:
    return [mapping(json.loads(line.split(marker, 1)[1])) for line in text.splitlines() if marker in line]


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha(proof_root / path) == string(expected), path
print("FOCUSED_OBSERVATION_MANIFEST " + json.dumps(manifest, sort_keys=True), flush=True)
container = os.environ["PG_ORACLE_CONTAINER"]
run("create-native-echo-database", ["docker", "exec", container, "createdb", "-U", "postgres", "pr15_focused_echo"])
echo = run("native-echo", ["docker", "exec", "-i", container, "psql", "-X", "-q", "-a", "-P", "pager=off", "-U", "postgres", "-d", "pr15_focused_echo"], stdin=(fixtures / "plpgsql-echo.sql").read_text(encoding="utf-8"), required=("PL_COMMENT ", "PL_REPEAT_MISSING_AFTER "))
echo_output = output / "native-echo.log"
native_markers: dict[str, str] = {}
for line in echo.stdout.splitlines():
    if re.fullmatch(r"PL_[A-Z_]+ [A-Z0-9]{5}", line.strip()):
        key, value = line.split()
        native_markers[key] = value
assert native_markers["PL_COMMENT"] != "00000"
assert native_markers["PL_COMMENT"] == native_markers["PL_NO_COMMENT"]
assert native_markers["PL_VALID_ASSIGNMENT"] == "00000"
assert native_markers["PL_REPEAT_MISSING_BEFORE"] == "42P01"
assert native_markers["PL_REPEAT_PRESENT"] == "00000"
assert native_markers["PL_REPEAT_MISSING_AFTER"] == "42P01"
write_json(output / "native-echo-states.json", native_markers)

for item in sequence(manifest["sources"]):
    spec = mapping(item)
    label = string(spec["name"])
    source = workspace / label
    initial = identity(source, spec)
    print("SOURCE_IDENTITY " + json.dumps({"source": label, **initial}), flush=True)
    assert run(label + "-cache-program", ["go", "env", "GOCACHEPROG"], cwd=source).stdout.strip() == ""
    database = "pr15_focused_" + label
    run(label + "-create-oracle", ["docker", "exec", container, "createdb", "-U", "postgres", database])
    updates = {
        "SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/" + database + "?sslmode=disable",
        "PR15_FOCUSED_FIXTURES": str(fixtures),
        "PR15_FORMAT_CASES": str(proof / "formats.json"),
        "PR15_ECHO_OUTPUT": str(echo_output),
    }
    overlay = source / "pr15_focused_observation_test.go"
    assert not overlay.exists()
    selected = ("collate.windows.win1252", "txid", "jsonb_jsonpath")
    saved = {name: (source / ("testdata/postgres184/baseline/" + name + ".txt")).read_bytes() for name in selected}
    try:
        overlay.write_bytes((proof / "observe_test.go.txt").read_bytes())
        assert sha(overlay) == string(manifest["go_witness_sha256"])
        run(label + "-format-overlay", ["gofmt", "-w", str(overlay)], cwd=source)
        formatted = {"source": label, "sha256": sha(overlay), "content": overlay.read_text(encoding="utf-8")}
        write_json(output / (label + "-formatted-witness.json"), formatted)
        print("FORMATTED_WITNESS " + json.dumps(formatted, sort_keys=True), flush=True)
        all_records: list[dict[str, object]] = []
        all_echo: list[dict[str, object]] = []
        for suite, test_name in (("temporal", "TestPR15FocusedTemporalFormats"), ("lifecycle", "TestPR15FocusedAggregateDependency"), ("echo", "TestPR15FocusedEchoClassification"), ("cursor", "TestPR15FocusedCursorAbort")):
            observed = run(label + "-" + suite, ["go", "test", "-count=1", "-timeout=10m", "-run", "^" + test_name + "$", "-v", "."], cwd=source, updates=updates, expected=(0, 1) if suite == "cursor" else 1, required=("PR15_FOCUSED_SUITE " + suite,) if suite == "cursor" else ("PR15_FOCUSED_SUITE " + suite, "FAIL: " + test_name))
            summaries = re.findall(r"PR15_FOCUSED_SUITE " + suite + r" count=(\d+) native_violations=(\d+) mismatches=(\d+)", observed.stdout)
            assert len(summaries) == 1, (label, suite, summaries)
            count, native_violations, mismatches = map(int, summaries[0])
            assert native_violations == 0, (label, suite, summaries)
            if suite == "cursor":
                assert count == 24 and observed.returncode == (1 if mismatches else 0), (count, observed.returncode, mismatches)
            else:
                assert mismatches > 0, (label, suite, summaries)
            if suite == "temporal":
                assert count == 256, count
            elif suite == "lifecycle":
                assert count >= 30, count
            elif suite == "echo":
                assert count == len(native_markers), (count, len(native_markers))
            all_records.extend(parse_records(observed.stdout, "PR15_FOCUSED_RECORD "))
            all_echo.extend(parse_records(observed.stdout, "PR15_ECHO_RECORD "))
        assert any(record["id"] == "PL_COMMENT" and record["expected_error"] is True and record["matched_error"] is False for record in all_echo)
        write_json(output / (label + "-native-observations.json"), all_records)
        write_json(output / (label + "-echo-observations.json"), all_echo)
        corpus_env = {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": ",".join(selected)}
        run(label + "-scoped-corpus-observation", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPostgres18OfficialRegression$", "-v", ".", "-args", "-update"], cwd=source, updates=corpus_env)
        changed = subprocess.check_output(["git", "diff", "--name-only"], cwd=source, text=True).splitlines()
        allowed = {"testdata/postgres184/baseline/" + name + ".txt" for name in selected}
        assert set(changed) <= allowed, changed
        corpus_records: dict[str, object] = {}
        for name in selected:
            path = source / ("testdata/postgres184/baseline/" + name + ".txt")
            before = saved[name].decode("utf-8")
            after = path.read_text(encoding="utf-8")
            corpus_records[name] = {"before": before, "observed": after, "before_sha256": hashlib.sha256(saved[name]).hexdigest(), "observed_sha256": sha(path), "diff": "".join(difflib.unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True), fromfile="committed/" + name, tofile=label + "/observed/" + name))}
        record = {"source": label, "source_identity": initial, "mode": "scoped observation with -update, not a ratchet-pass claim", "files": corpus_records}
        write_json(output / (label + "-corpus-observations.json"), record)
        print("SCOPED_CORPUS_OBSERVATION " + json.dumps(record, sort_keys=True), flush=True)
        observations[label] = {"identity": initial, "native_record_count": len(all_records), "echo_record_count": len(all_echo), "scoped_corpus": record}
    finally:
        overlay.unlink(missing_ok=True)
        for name, content in saved.items():
            (source / ("testdata/postgres184/baseline/" + name + ".txt")).write_bytes(content)
        restored = identity(source, spec)
        print("SOURCE_RESTORED " + json.dumps({"source": label, **restored}), flush=True)

report = {"status": "observations only; no candidate repair acceptance", "manifest": manifest, "native_echo_states": native_markers, "results": results, "failures": failures, "observations": observations}
write_json(output / "results.json", report)
print("FOCUSED_OBSERVATIONS_COMPLETE " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from typing import cast


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TypeError("expected mapping")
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
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-repair-focused-r24"
output.mkdir(exist_ok=False)
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: list[dict[str, object]] = []
failures: list[str] = []
records: dict[str, list[dict[str, object]]] = {}


def git(source: Path, *arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, env=environment, text=True).strip()


def identity(spec: dict[str, object]) -> dict[str, object]:
    source = workspace / string(spec["path"])
    actual = {"head": git(source, "rev-parse", "HEAD"), "tree": git(source, "rev-parse", "HEAD^{tree}")}
    assert actual == {"head": spec["head"], "tree": spec["tree"]}, actual
    assert git(source, "status", "--porcelain") == ""
    baseline = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert len(baseline) == 231 and baseline == mapping(manifest["baseline_sha256"])
    return {"label": spec["name"], **actual, "baseline_count": len(baseline)}


def run(name: str, command: list[str], source: Path, updates: dict[str, str] | None = None) -> subprocess.CompletedProcess[bytes]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    process: subprocess.Popen[bytes] = subprocess.Popen(command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
    timeout = False
    try:
        captured, _ = process.communicate(timeout=600)
    except subprocess.TimeoutExpired:
        timeout = True
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        captured, _ = process.communicate()
    code = 124 if timeout else process.returncode
    result = subprocess.CompletedProcess(command, code, captured)
    record: dict[str, object] = {"name": name, "command": command, "raw_exit": code, "seconds": time.monotonic() - started, "log_sha256": sha(captured), "timed_out": timeout}
    results.append(record)
    if code != 0:
        failures.append(name)
    (output / (name + ".log")).write_bytes(captured)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(captured.decode("utf-8", errors="replace"), end="", flush=True)
    print("CONTEXT_COMMAND_RESULT " + json.dumps(record, sort_keys=True), flush=True)
    return result


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
sources = [mapping(value) for value in sequence(manifest["sources"])]
for spec in sources:
    print("SOURCE_IDENTITY " + json.dumps(identity(spec), sort_keys=True), flush=True)
    source = workspace / string(spec["path"])
    label = string(spec["name"])
    test_path = source / "pr15_stats_context_observation_test.go"
    assert not test_path.exists()
    try:
        assert run(label + "-cache", ["go", "env", "GOCACHEPROG"], source).stdout.strip() == b""
        run(label + "-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", "context_" + label], source)
        test_path.write_bytes((proof / "stats_context_test.go.txt").read_bytes())
        dsn = "host=localhost port=5432 user=postgres dbname=context_" + label + " password=" + os.environ["PGPASSWORD"] + " sslmode=disable default_query_exec_mode=simple_protocol"
        result = run(label + "-context", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestPR15StatsContextObservation$", "-v", "."], source, {"SUPERSQL_PG184_DSN": dsn})
        found: list[dict[str, object]] = []
        for line in result.stdout.decode("utf-8", errors="replace").splitlines():
            marker = "STATS_CONTEXT_RECORD "
            if marker in line:
                found.append(mapping(json.loads(line.split(marker, 1)[1])))
        records[label] = found
        if len(found) != 15:
            failures.append(label + " incomplete records")
    finally:
        test_path.unlink(missing_ok=True)
        print("SOURCE_RESTORED " + json.dumps(identity(spec), sort_keys=True), flush=True)


def indexed(label: str) -> dict[str, dict[str, object]]:
    return {string(record["case"]) + "/" + str(record["index"]): record for record in records[label]}


old, candidate = indexed("maintained"), indexed("candidate")
same_context: list[str] = []
different_context: list[str] = []
for key in sorted(set(old) & set(candidate)):
    if key.startswith("ordered-direct"):
        continue
    before, after = mapping(old[key]["embedded"]), mapping(candidate[key]["embedded"])
    if (before["state"], before["rows"]) == (after["state"], after["rows"]):
        same_context.append(key)
    else:
        different_context.append(key)
if different_context:
    failures.append("source-dependent minimal context behavior")
classification: dict[str, object] = {"same_context": same_context, "different_context": different_context}
if len(old) == 15 and len(candidate) == 15:
    temp_states = {label: mapping(indexed(label)["temp-drop-ctas/3"]["embedded"])["state"] for label in ("maintained", "candidate")}
    transaction_states = {label: [mapping(indexed(label)["stats-transaction/" + str(index)]["embedded"])["state"] for index in (2, 3, 4, 6)] for label in ("maintained", "candidate")}
    aggregate_states = {label: mapping(indexed(label)["ordered-direct-corpus-1033/0"]["embedded"])["state"] for label in ("maintained", "candidate")}
    classification.update(temp_ctas_states=temp_states, transaction_states=transaction_states, aggregate_states=aggregate_states)
    if temp_states != {"maintained": "42704", "candidate": "42704"}:
        failures.append("minimal temp CTAS hypothesis not established")
    if any(value != ["0A000", "25P02", "25P02", ""] for value in transaction_states.values()):
        failures.append("minimal transaction context hypothesis not established")
    if aggregate_states != {"maintained": "", "candidate": "42803"}:
        failures.append("exact aggregate corpus state correction not established")
report = {"manifest": manifest, "results": results, "records": records, "classification": classification, "failures": failures, "scope": "native15-step context observation on maintained and candidate; no production or baseline edits"}
write_json(output / "observation.json", report)
print("STATS_CONTEXT_OBSERVATION_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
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
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


workspace = Path.cwd()
proof = workspace / "proof/ci-tools/supersql-aggregate-scan-r24"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-aggregate-scan-r24"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
assert sha(Path(__file__).read_bytes()) == manifest["driver_sha256"]
index_raw = (proof / "source-index.json").read_bytes()
assert sha(index_raw) == manifest["source_index_sha256"]
index = sequence(json.loads(index_raw))
assert len(index) == 3406
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4", CGO_ENABLED="0")
results: list[dict[str, object]] = []
stage_records: dict[str, object] = {}
scan = source / string(manifest["path"])
view = source / "internal/dataplane/txn/transaction_view.go"
witness = source / "pr15_aggregate_scan_review_test.go"
original_scan = scan.read_bytes()
original_view = view.read_bytes()
candidate = (proof / "scan_parallel.go.txt").read_bytes()
frozen_witness = (proof / "witness_test.go.txt").read_bytes()
assert sha(original_scan) == manifest["baseline_sha256"]
assert sha(candidate) == manifest["candidate_sha256"]
assert sha(frozen_witness) == manifest["witness_sha256"]
assert sha(original_view) == manifest["diagnostic_baseline_sha256"]
assert not witness.exists()
needle = b"if len(view.plans) >= view.transaction.maxViews {\n\t\treturn storage.PushdownPlan{}, errTransactionBudget\n\t}"
replacement = b'if len(view.plans) >= view.transaction.maxViews {\n\t\treturn storage.PushdownPlan{}, &model.Error{Code: "53200", Message: "transaction resource limit exceeded: retained scan plan count"}\n\t}'
assert original_view.count(needle) == 1
diagnostic = original_view.replace(needle, replacement)
assert sha(diagnostic) == manifest["diagnostic_sha256"]


def identity(label: str, overrides: dict[str, bytes] | None = None) -> dict[str, object]:
    expected = mapping(manifest["source"])
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=source, text=True).strip()
    assert head == expected["head"] and tree == expected["tree"]
    hashes: dict[str, str] = {}
    changed = overrides or {}
    for item in index:
        entry = mapping(item)
        path = string(entry["path"])
        data = (source / path).read_bytes()
        if path in changed:
            assert data == changed[path], path
        else:
            blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            assert blob == entry["sha"], path
        hashes[path] = sha(data)
    unknown = subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"], cwd=source, text=True).splitlines()
    assert unknown in ([], [witness.name]), unknown
    result: dict[str, object] = {"head": head, "tree": tree, "tracked_blobs": len(hashes), "overrides": sorted(changed), "source_sha256": hashes}
    write_json(output / (label + "-source.json"), result)
    print("SOURCE_IDENTITY " + json.dumps({"label": label, "head": head, "tree": tree, "tracked_blobs": len(hashes), "overrides": sorted(changed)}), flush=True)
    return result


def run(name: str, command: list[str], expected: int = 0, required: tuple[str, ...] = (), updates: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    result = subprocess.run(command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=600)
    accepted = result.returncode == expected and all(marker in result.stdout for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": result.returncode, "expected_exit": expected, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(result.stdout.encode())}
    (output / (name + ".log")).write_text(result.stdout, encoding="utf-8")
    results.append(entry)
    write_json(output / "partial-results.json", {"results": results, "stage_records": stage_records})
    print(result.stdout, end="", flush=True)
    print("COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command result: " + name)
    return result


def check_stage(label: str, expected: int, diagnostic_message: bool = False, race: bool = False) -> None:
    database = "pr15_scan_" + label.replace("-", "_")
    run(label + "-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", database])
    command = ["go", "test", "-count=1", "-v", "-run", "^TestPR15AggregateScanPlanLifetime$", "-timeout", "3m"]
    if race:
        command.append("-race")
    command.append(".")
    result = run(label, command, expected=expected, required=("PR15_SCAN_NATIVE_CONTRACTS failures=0 cases=10", "\nPASS\n" if expected == 0 else "--- FAIL: TestPR15AggregateScanPlanLifetime"), updates={"SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/" + database + "?sslmode=disable&default_query_exec_mode=simple_protocol", "CGO_ENABLED": "1" if race else "0"})
    marker = "PR15_SCAN_RECORD "
    records = [mapping(json.loads(line.split(marker, 1)[1])) for line in result.stdout.splitlines() if marker in line]
    target = next(record for record in records if record["id"] == "original-filter")
    native = mapping(target["native"])
    embedded = mapping(target["embedded"])
    assert native["state"] == "" and native["rows"] == [["4950"]], target
    if expected == 0:
        assert embedded["state"] == "" and embedded["rows"] == [["4950"]], target
    else:
        assert embedded["state"] == "53200", target
        if diagnostic_message:
            assert "retained scan plan count" in string(embedded["error"]), target
    stage_records[label] = records
    write_json(output / (label + "-records.json"), records)


try:
    identity("initial")
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == ""
    run("go-version", ["go", "version"])
    run("native-image", ["docker", "inspect", "--format={{.Image}}", os.environ["PG_ORACLE_CONTAINER"]])
    witness.write_bytes(frozen_witness)
    run("format-frozen-test", ["gofmt", "-w", str(witness)])
    formatted_witness = witness.read_bytes()
    (output / "witness_test.go").write_bytes(formatted_witness)
    print("FORMATTED_WITNESS_BEGIN", flush=True)
    print(formatted_witness.decode(), end="", flush=True)
    print("FORMATTED_WITNESS_END", flush=True)
    check_stage("baseline", 1)
    identity("baseline")
    view.write_bytes(diagnostic)
    check_stage("diagnostic", 1, diagnostic_message=True)
    identity("diagnostic", {"internal/dataplane/txn/transaction_view.go": diagnostic})
    view.write_bytes(original_view)
    scan.write_bytes(candidate)
    check_stage("candidate", 0)
    identity("candidate", {string(manifest["path"]): candidate})
    scan.write_bytes(original_scan)
    check_stage("mutant", 1)
    identity("mutant")
    scan.write_bytes(candidate)
    check_stage("restored", 0, race=True)
    run("scan-and-transaction-race", ["go", "test", "-race", "-short", "-count=1", "./internal/query/exec", "./internal/dataplane/txn"], updates={"CGO_ENABLED": "1"})
    identity("restored", {string(manifest["path"]): candidate})
finally:
    scan.write_bytes(original_scan)
    view.write_bytes(original_view)
    witness.unlink(missing_ok=True)
    restored = identity("final")
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    write_json(output / "results.json", {"manifest": manifest, "results": results, "stage_records": stage_records, "restored": {key: value for key, value in restored.items() if key != "source_sha256"}})
    print("FINAL_SOURCE_RESTORED", flush=True)

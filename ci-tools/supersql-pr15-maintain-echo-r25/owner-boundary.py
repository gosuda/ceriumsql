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
source = workspace / "source"
proof_root = workspace / "proof"
proof = proof_root / "ci-tools/supersql-pr15-maintain-echo-r25"
manifest = mapping(json.loads((proof / "owner-boundary-manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-owner-boundary-r25"
output.mkdir(exist_ok=False)
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
environment.pop("SUPERSQL_REGRESS_PREAMBLE", None)
results: list[dict[str, object]] = []
failures: list[str] = []


def git(*arguments: str, updates: dict[str, str] | None = None) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, env=environment | (updates or {}), text=True).strip()


def identity() -> dict[str, object]:
    actual = {"head": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}")}
    assert actual == {"head": manifest["head"], "tree": manifest["tree"]}, actual
    assert git("status", "--porcelain") == ""
    baseline = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert len(baseline) == 231 and baseline == mapping(manifest["baseline_sha256"])
    return {**actual, "baseline_count": len(baseline)}


def run(name: str, command: list[str], expected: tuple[int, ...] = (0,), updates: dict[str, str] | None = None, stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    process: subprocess.Popen[bytes] = subprocess.Popen(command, cwd=source, env=environment | (updates or {}), stdin=subprocess.PIPE if stdin is not None else None, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
    timed_out = False
    try:
        captured, _ = process.communicate(input=stdin, timeout=900)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        captured, _ = process.communicate()
    code = 124 if timed_out else process.returncode
    result = subprocess.CompletedProcess(command, code, captured)
    record: dict[str, object] = {"name": name, "command": command, "raw_exit": code, "accepted": code in expected and not timed_out, "seconds": time.monotonic() - started, "log_sha256": sha(captured), "timed_out": timed_out}
    results.append(record)
    if record["accepted"] is not True:
        failures.append(name)
    (output / (name + ".log")).write_bytes(captured)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(captured.decode("utf-8", errors="replace"), end="", flush=True)
    print("R25_COMMAND_RESULT " + json.dumps(record, sort_keys=True), flush=True)
    return result


def records(data: bytes, marker: str) -> list[dict[str, object]]:
    found: list[dict[str, object]] = []
    for line in data.decode("utf-8", errors="replace").splitlines():
        if marker in line:
            found.append(mapping(json.loads(line.split(marker, 1)[1])))
    return found


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
print("SOURCE_IDENTITY " + json.dumps(identity(), sort_keys=True), flush=True)
assert run("go-cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == b""
container = os.environ["PG_ORACLE_CONTAINER"]
run("database-maintain-review", ["docker", "exec", container, "createdb", "-U", "postgres", "maintain_review"])
destination = source / "pr15_maintenance_observation_test.go"
observations: list[dict[str, object]] = []
try:
    assert not destination.exists()
    destination.write_bytes((proof / "owner-boundary-observer_test.go.txt").read_bytes())
    run("format-observer", ["gofmt", "-w", str(destination)])
    dsn = "host=localhost port=5432 user=postgres dbname=maintain_review password=" + os.environ["PGPASSWORD"] + " sslmode=disable default_query_exec_mode=simple_protocol"
    native = run("owner-boundary-observation", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15MaintenanceObservation$", "-v", "."], updates={
        "SUPERSQL_PG184_DSN": dsn, "PR15_MAINTENANCE_CASES": str(proof / "owner-boundary-cases.json"),
    })
    observations = records(native.stdout, "MAINTENANCE_RECORD ")
    if len(observations) != 57:
        failures.append("owner boundary record count")
finally:
    destination.unlink(missing_ok=True)
    print("SOURCE_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)
mismatches = [
    {"case": record["case"], "id": record["id"], "native": record["native"], "embedded": record["embedded"]}
    for record in observations
    if (mapping(record["native"])["state"], mapping(record["native"])["rows"]) != (mapping(record["embedded"])["state"], mapping(record["embedded"])["rows"])
]
report = {"manifest": manifest, "results": results, "failures": failures, "records": observations, "mismatches": mismatches,
    "scope": "PostgreSQL18.4 owner-success/error and restricted search_path observations on unchanged8ae source. No source, baseline or authorization mutation. Earlier124 maintenance observations and8 ordered send cases retain their separate immutable proofs."}
write_json(output / "observation.json", report)
print("R25_OWNER_BOUNDARY_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

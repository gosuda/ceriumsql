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
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-maintain-echo-r25"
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
parents = git("show", "-s", "--format=%P", "HEAD").split()
assert parents == [manifest["maintained"], manifest["main"]]
assert git("merge-base", *parents) == manifest["previous_main"]
assert git("diff", "--name-only", parents[0], "HEAD") == "regression_test.go"
merged = run("native-merge-tree", ["git", "merge-tree", "--write-tree", *parents], (0, 1))
automatic_tree = merged.stdout.decode().splitlines()[0]
assert len(automatic_tree) == 40 and all(character in "0123456789abcdef" for character in automatic_tree)
index_environment = {"GIT_INDEX_FILE": str(output / "merge.index")}
git("read-tree", automatic_tree, updates=index_environment)
for path in (".github/workflows/ci.yml", "regression_test.go"):
    mode, kind, rest = git("ls-tree", "HEAD", "--", path).split(" ", 2)
    blob, name = rest.split("\t", 1)
    assert kind == "blob" and name == path
    git("update-index", "--add", "--cacheinfo", mode + "," + blob + "," + path, updates=index_environment)
assert git("write-tree", updates=index_environment) == manifest["tree"]
print("NATIVE_INTEGRATION_TREE_MATCH " + string(manifest["tree"]), flush=True)
run("preamble-tests", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestSelectRegressionFilesPreamble$", "-v", "."])

container = os.environ["PG_ORACLE_CONTAINER"]
for database in ("maintain_review", "send_review"):
    run("database-" + database, ["docker", "exec", container, "createdb", "-U", "postgres", database])
version = run("native-version", ["docker", "exec", container, "psql", "-X", "-U", "postgres", "-d", "send_review", "-Atc", "SHOW server_version_num"])
assert version.stdout.strip() == b"180004"
echo_output = run("native-send-output", ["docker", "exec", "-i", container, "psql", "-X", "-q", "-a", "-U", "postgres", "-d", "send_review"], stdin=(proof / "send.sql").read_bytes())
expected_states = {string(mapping(item)["id"]): string(mapping(item)["state"]) for item in sequence(mapping(json.loads((proof / "send-cases.json").read_text()))["cases"])}
actual_states: dict[str, str] = {}
for line in echo_output.stdout.decode("utf-8").splitlines():
    if line.startswith("SEND_STATE "):
        fields = line.split()
        assert len(fields) == 3
        actual_states[fields[1]] = fields[2]
assert actual_states == expected_states, (actual_states, expected_states)
corpus = output / "corpus"
(corpus / "expected").mkdir(parents=True)
(corpus / "expected/send.out").write_bytes(echo_output.stdout)
write_json(output / "native-send-states.json", actual_states)
test_paths = [
    (source / "pr15_maintenance_observation_test.go", proof / "maintenance_observer_test.go.txt"),
    (source / "pr15_send_echo_observation_test.go", proof / "send_echo_observer_test.go.txt"),
]
maintenance_records: list[dict[str, object]] = []
send_records: list[dict[str, object]] = []
try:
    for destination, template in test_paths:
        assert not destination.exists()
        destination.write_bytes(template.read_bytes())
    run("format-observers", ["gofmt", "-w", *[str(path) for path, _ in test_paths]])
    dsn = "host=localhost port=5432 user=postgres dbname=maintain_review password=" + os.environ["PGPASSWORD"] + " sslmode=disable default_query_exec_mode=simple_protocol"
    native = run("maintenance-observation", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15MaintenanceObservation$", "-v", "."], updates={
        "SUPERSQL_PG184_DSN": dsn, "PR15_MAINTENANCE_CASES": str(proof / "maintenance-cases.json"),
    })
    maintenance_records = records(native.stdout, "MAINTENANCE_RECORD ")
    if len(maintenance_records) != 124:
        failures.append("maintenance record count")
    echo_environment = {"PR15_SEND_CASES": str(proof / "send-cases.json"), "PR15_SEND_SOURCE": str(proof / "send.sql"), "PR15_SEND_CORPUS": str(corpus)}
    observation = run("send-echo-observation", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestPR15SendEchoObservation$", "-v", "."], updates=echo_environment)
    send_records = records(observation.stdout, "SEND_ECHO_RECORD ")
    if len(send_records) != 8:
        failures.append("send record count")
    contract = run("old-send-contract", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestPR15SendEchoContract$", "-v", "."], expected=(1,), updates=echo_environment)
    if b"syntax-send matched_error=false native_state=42601" not in contract.stdout:
        failures.append("missing exact standalone send RED")
finally:
    for destination, _ in test_paths:
        destination.unlink(missing_ok=True)
    print("SOURCE_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)

maintenance_mismatches = [
    {"case": record["case"], "id": record["id"], "native": record["native"], "embedded": record["embedded"]}
    for record in maintenance_records
    if (mapping(record["native"])["state"], mapping(record["native"])["rows"]) != (mapping(record["embedded"])["state"], mapping(record["embedded"])["rows"])
]
primary = {(string(record["case"]), string(record["id"])): record for record in maintenance_records}
for case, identifier in (("direct", "delegated-analyze"), ("direct", "delegated-reindex-table"), ("direct", "delegated-reindex-index"), ("materialized-owner", "delegated-refresh"), ("direct", "delegated-lock-access-exclusive")):
    record = primary.get((case, identifier))
    if record is None or mapping(record["native"])["state"] != "" or mapping(record["embedded"])["state"] != "42501":
        failures.append("primary baseline hypothesis " + case + "/" + identifier)
report = {
    "manifest": manifest, "results": results, "failures": failures,
    "maintenance_records": maintenance_records, "maintenance_mismatches": maintenance_mismatches,
    "send_records": send_records, "native_send_states": actual_states,
    "scope": "Immutable native baseline observations plus genuine integration reconstruction. No production or saved baseline mutation. Native ANALYZE revoked/no-grant warning behavior is kept separate from existing embedded42501 policy.",
}
write_json(output / "observation.json", report)
print("R25_BASELINE_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

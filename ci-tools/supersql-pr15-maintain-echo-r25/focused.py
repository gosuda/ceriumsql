from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import time
import urllib.parse
import urllib.request
import zipfile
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
manifest = mapping(json.loads((proof / "focused-manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-maintenance-echo-focused-r25"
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



artifacts: dict[str, dict[str, bytes]] = {}
artifact_receipts: list[dict[str, object]] = []

def archive(spec: dict[str, object]) -> dict[str, bytes]:
    key = str(spec["artifact"])
    if key in artifacts:
        return artifacts[key]
    connection = http.client.HTTPSConnection("api.github.com", timeout=60)
    try:
        connection.request("GET", "/repos/gosuda/supersql-alpha/actions/artifacts/" + key + "/zip", headers={
            "Authorization": "Bearer " + os.environ["GH_TOKEN"], "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "supersql-private-source-verification",
        })
        response = connection.getresponse()
        if response.status == 200:
            data = response.read()
        elif response.status in (301, 302, 303, 307, 308):
            location = response.getheader("Location")
            if location is None or urllib.parse.urlsplit(location).scheme != "https":
                raise ValueError("artifact redirect must be HTTPS")
            response.read()
            # The signed storage request receives no GitHub authorization header.
            with urllib.request.urlopen(location, timeout=60) as download:
                data = download.read()
        else:
            raise ValueError("artifact HTTP status " + str(response.status))
    finally:
        connection.close()
    digest = sha(data)
    assert digest == string(spec["artifact_sha256"]), (key, digest)
    (output / ("artifact-" + key + ".zip")).write_bytes(data)
    with zipfile.ZipFile(io.BytesIO(data)) as zipped:
        files = {name: zipped.read(name) for name in zipped.namelist() if not name.endswith("/")}
    artifacts[key] = files
    artifact_receipts.append({"artifact": spec["artifact"], "sha256": digest, "files": len(files), "bytes": len(data)})
    print("AUTHENTICATED_ARTIFACT " + json.dumps(artifact_receipts[-1], sort_keys=True), flush=True)
    return files


def named(files: dict[str, bytes], basename: str) -> bytes:
    matches = [data for path, data in files.items() if Path(path).name == basename]
    if len(matches) != 1:
        raise ValueError("expected one archive member named " + basename + ", got " + str(len(matches)))
    return matches[0]


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
print("SOURCE_IDENTITY " + json.dumps(identity(), sort_keys=True), flush=True)
for path, digest in mapping(manifest["source_sha256"]).items():
    assert sha((source / path).read_bytes()) == digest, path
assert git("diff", "--name-only", string(manifest["base"]), "HEAD").splitlines() == sorted(mapping(manifest["source_sha256"]))
for path in sequence(manifest["unchanged_refresh_paths"]):
    name = string(path)
    assert subprocess.check_output(["git", "show", string(manifest["base"]) + ":" + name], cwd=source) == (source / name).read_bytes(), name
assert run("go-cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == b""

maintenance_files = archive(mapping(manifest["native_maintenance"]))
maintenance_report = mapping(json.loads(named(maintenance_files, "observation.json")))
assert not sequence(maintenance_report["failures"])
assert mapping(maintenance_report["manifest"])["head"] == manifest["base"]
assert len(sequence(maintenance_report["maintenance_records"])) == 124
native_records = {
    (string(mapping(record)["case"]), string(mapping(record)["id"])): mapping(record)
    for record in sequence(maintenance_report["maintenance_records"])
}
owner_files = archive(mapping(manifest["native_owner_stats"]))
owner_report = mapping(json.loads(named(owner_files, "observation.json")))
assert not sequence(owner_report["failures"])
assert mapping(owner_report["manifest"])["head"] == manifest["base"]
owner_records = {string(mapping(record)["id"]): mapping(record) for record in sequence(owner_report["records"])}
assert mapping(owner_records["stats-rows"]["native"])["rows"] == [["n", "false"]]
assert mapping(owner_records["stats-rows"]["embedded"])["rows"] == [["__supersql_row_identity", "false"], ["n", "false"]]
assert mapping(owner_records["visible-column-stats"]["native"])["rows"] == [["1"]]
assert mapping(owner_records["visible-column-stats"]["embedded"])["rows"] == [["1"]]
print("EXISTING_STATS_CATALOG_LIMITATION " + json.dumps(owner_records["stats-rows"], sort_keys=True), flush=True)

container = os.environ["PG_ORACLE_CONTAINER"]
run("database-projection-review", ["docker", "exec", container, "createdb", "-U", "postgres", "projection_review"])
projection_path = source / "pr15_projection_observation_test.go"
projection_records: list[dict[str, object]] = []
try:
    assert not projection_path.exists()
    projection_path.write_bytes((proof / "projection-observer_test.go.txt").read_bytes())
    run("format-projection-observer", ["gofmt", "-w", str(projection_path)])
    dsn = "host=localhost port=5432 user=postgres dbname=projection_review password=" + os.environ["PGPASSWORD"] + " sslmode=disable default_query_exec_mode=simple_protocol"
    projection_result = run("native-revised-analyze-contract", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15MaintenanceObservation$", "-v", "."], updates={
        "SUPERSQL_PG184_DSN": dsn, "PR15_MAINTENANCE_CASES": str(proof / "projection-cases.json"),
    })
    projection_records = records(projection_result.stdout, "MAINTENANCE_RECORD ")
    assert len(projection_records) == 11
    for record in projection_records:
        assert record["case"] == "analyze-all"
        assert record["postgres_version"] == "180004"
        native_records[(string(record["case"]), string(record["id"]))] = record
finally:
    projection_path.unlink(missing_ok=True)
    print("PROJECTION_SOURCE_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)
write_json(output / "native-revised-analyze-contract.json", projection_records)

fixture = mapping(json.loads((source / "testdata/postgres184/review/maintenance-privileges.json").read_text()))
assert fixture["postgres_version"] == 180004
selected_count = exceptions = 0
for case_value in sequence(fixture["cases"]):
    case = mapping(case_value)
    for step_value in sequence(case["steps"]):
        step = mapping(step_value)
        record = native_records[(string(case["name"]), string(step["id"]))]
        native = mapping(record["native"])
        assert record["sql"] == step["sql"]
        assert record["postgres_version"] == "180004"
        assert native["state"] == step["state"]
        if "rows" in step:
            assert native["rows"] == step["rows"]
        if "embedded_state" in step:
            assert (case["name"], step["id"], step["embedded_state"], step["state"]) == ("direct", "revoked-analyze", "42501", "")
            exceptions += 1
        selected_count += 1
assert selected_count == 97 and exceptions == 1

send_files = archive(mapping(manifest["native_send"]))
send_report = mapping(json.loads(named(send_files, "observation.json")))
assert not sequence(send_report["failures"])
assert mapping(send_report["manifest"])["head"] == manifest["base"]
send_fixture = mapping(json.loads((source / "testdata/postgres184/review/standalone-send.json").read_text()))
native_send = named(send_files, "native-send-output.log")
assert native_send == string(send_fixture["output"]).encode()
assert sha(native_send) == send_report["native_send_sha256"] == send_fixture["output_sha256"]
assert sha(string(send_fixture["source"]).encode()) == "5e7df207e259e6d6098e63ccf1fcba13f59e136a5520e2a26c7708368984fe08"
assert mapping(send_report["native_send_states"]) == {
    string(mapping(record)["id"]): string(mapping(record)["state"]) for record in sequence(send_fixture["cases"])
}
print("AUTHENTICATED_NATIVE_CONTRACTS " + json.dumps({"maintenance": 97, "maintenance_baseline_total": 124, "reused_maintenance": 86, "fresh_revised_analyze": 11, "held_out_refresh": 27, "send": 8, "unchanged_analyze_denial_exception": 1}), flush=True)

formatted = run("new-test-format", ["gofmt", "-l", "maintenance_privilege_test.go", "regression_send_test.go"])
if formatted.stdout.strip():
    failures.append("new-test-format-output")
    run("new-test-format-diff", ["gofmt", "-d", "maintenance_privilege_test.go", "regression_send_test.go"])

maintenance_paths = [string(path) for path in sequence(manifest["maintenance_source_paths"])]
mutated_paths = [*maintenance_paths, "regression_test.go"]
saved = {path: (source / path).read_bytes() for path in mutated_paths}
observer = source / "pr15_echo_map_observation_test.go"
old_map: dict[str, object] = {}
new_map: dict[str, object] = {}
try:
    for path in maintenance_paths:
        (source / path).write_bytes(subprocess.check_output(["git", "show", string(manifest["base"]) + ":" + path], cwd=source))
    old_maintenance = run("original-maintenance-contract", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestMaintenancePrivilegesPostgres184$", "-v", "."], expected=(1,))
    assert b'delegated-analyze: state="42501" want""' in old_maintenance.stdout
    assert b'delegated-reindex-table: state="42501" want""' in old_maintenance.stdout
    assert b'delegated-lock-access-exclusive: state="42501" want""' in old_maintenance.stdout
    for path in maintenance_paths:
        (source / path).write_bytes(saved[path])
    (source / "regression_test.go").write_bytes(subprocess.check_output(["git", "show", string(manifest["base"]) + ":regression_test.go"], cwd=source))
    old_send = run("original-send-contract", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestRegressionEchoStandaloneSendPostgres184$", "-v", "."], expected=(1,))
    for identifier, state in (("syntax-send", "42601"), ("divide-send", "22012"), ("missing-send", "42883")):
        assert (identifier + ": matched rejection=false, native state=" + state).encode() in old_send.stdout
    assert not observer.exists()
    observer.write_bytes((proof / "echo-map-observer_test.go.txt").read_bytes())
    run("format-map-observer", ["gofmt", "-w", str(observer)])
    before_path = output / "old-echo-map.json"
    run("original-echo-map", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15EchoMapObservation$", "-v", "."], updates={"PR15_ECHO_MAP_OUTPUT": str(before_path)})
    old_map = mapping(json.loads(before_path.read_text()))
    (source / "regression_test.go").write_bytes(saved["regression_test.go"])
    after_path = output / "candidate-echo-map.json"
    run("candidate-echo-map", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPR15EchoMapObservation$", "-v", "."], updates={"PR15_ECHO_MAP_OUTPUT": str(after_path)})
    new_map = mapping(json.loads(after_path.read_text()))
finally:
    for path, data in saved.items():
        (source / path).write_bytes(data)
    observer.unlink(missing_ok=True)
    print("MUTATIONS_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)

assert set(old_map) == set(new_map) and len(old_map) == 231
changes: list[dict[str, object]] = []
for name in sorted(old_map):
    old, new = mapping(old_map[name]), mapping(new_map[name])
    assert old["source_sha256"] == new["source_sha256"]
    assert old["statement_count"] == new["statement_count"]
    assert old.get("parse_error") == new.get("parse_error")
    old_entries = {string(mapping(entry)["key"]): mapping(entry) for entry in sequence(old["expected"] or [])}
    new_entries = {string(mapping(entry)["key"]): mapping(entry) for entry in sequence(new["expected"] or [])}
    for key in sorted(set(old_entries) | set(new_entries)):
        before, after = old_entries.get(key), new_entries.get(key)
        if before != after:
            changes.append({"file": name, "key": key, "before": before, "after": after})
write_json(output / "echo-map-delta.json", changes)
print("ECHO_MAP_DELTA " + json.dumps(changes, sort_keys=True), flush=True)

pattern = "^Test(MaintenancePrivilegesPostgres184|RegressionEcho|RegressionPsqlCommand|RegressionPsqlPrintBuffer|Phase3StatsPrivilegeAndOwnershipSecurity|Phase4DDLOwnership|Phase4LockTriggerSecurity)"
run("candidate-focused", ["go", "test", "-count=1", "-timeout=10m", "-run", pattern, "-v", "."])
run("candidate-focused-race", ["go", "test", "-race", "-count=1", "-timeout=15m", "-run", pattern, "-v", "."], updates={"CGO_ENABLED": "1"})
print("SOURCE_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)
report = {"manifest": manifest, "results": results, "failures": failures, "artifact_receipts": artifact_receipts,
    "native_maintenance_contracts": 97, "reused_maintenance_contracts": 86, "fresh_revised_analyze_contracts": 11, "projection_records": projection_records, "native_send_contracts": 8, "echo_map_corpora": 231, "echo_map_changes": changes,
    "scope": "Focused source-bound proof for ANALYZE, REINDEX, LOCK and standalone psql send matching. The86 unchanged maintenance contracts and8 send contracts are authenticated from immutable PostgreSQL18.4 artifacts; all11 revised analyze-all steps are verified live against18.4. The older hidden-identity statistics row remains an explicit limitation. REFRESH sources remain byte-identical to8ae and its delegation finding remains unresolved. Full combined AGENTS/ordinary CI and affected baseline verification remain pending.",
    "overall_pr_ready": False}
write_json(output / "focused-results.json", report)
print("R25_FOCUSED_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

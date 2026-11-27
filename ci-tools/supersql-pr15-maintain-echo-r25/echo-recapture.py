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
manifest = mapping(json.loads((proof / "echo-recapture-manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-echo-recapture-r25"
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
assert run("go-cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == b""
previous_spec = mapping(manifest["previous_observation"])
previous_files = archive(previous_spec)
previous = mapping(json.loads(named(previous_files, "observation.json")))
assert mapping(previous["manifest"])["head"] == manifest["head"]
assert mapping(previous["manifest"])["tree"] == manifest["tree"]
assert not sequence(previous["failures"])
assert len(sequence(previous["maintenance_records"])) == 124
assert len(sequence(previous["maintenance_mismatches"])) == 25
for result in sequence(previous["results"]):
    assert mapping(result)["accepted"] is True
write_json(output / "authenticated-prior-observation.json", previous)
print("REUSED_NATIVE_MAINTENANCE " + json.dumps({"records": 124, "mismatches": 25, "source": manifest["head"], "artifact": previous_spec["artifact"], "prior_echo_transport_ordering_not_reused": True}), flush=True)
container = os.environ["PG_ORACLE_CONTAINER"]
run("database-send-review", ["docker", "exec", container, "createdb", "-U", "postgres", "send_review"])
version = run("native-version", ["docker", "exec", container, "psql", "-X", "-U", "postgres", "-d", "send_review", "-Atc", "SHOW server_version_num"])
assert version.stdout.strip() == b"180004"
echo_output = run("native-send-output", ["docker", "exec", "-i", container, "sh", "-c", "exec psql -X -q -a -U postgres -d send_review 2>&1"], stdin=(proof / "send.sql").read_bytes())
expected_states = {string(mapping(item)["id"]): string(mapping(item)["state"]) for item in sequence(mapping(json.loads((proof / "send-cases.json").read_text()))["cases"])}
actual_states: dict[str, str] = {}
segment_errors: list[str] = []
ordered_errors: dict[str, list[str]] = {}
for line in echo_output.stdout.decode("utf-8").splitlines():
    if line.startswith("ERROR:"):
        segment_errors.append(line)
    if line.startswith("SEND_STATE "):
        fields = line.split()
        assert len(fields) == 3
        actual_states[fields[1]] = fields[2]
        ordered_errors[fields[1]] = segment_errors
        assert len(segment_errors) == int(fields[2] != "00000"), (fields, segment_errors)
        segment_errors = []
assert actual_states == expected_states, (actual_states, expected_states)
assert not segment_errors
corpus = output / "corpus"
(corpus / "expected").mkdir(parents=True)
(corpus / "expected/send.out").write_bytes(echo_output.stdout)
write_json(output / "native-send-states.json", {"states": actual_states, "ordered_errors": ordered_errors})
destination = source / "pr15_send_echo_observation_test.go"
send_records: list[dict[str, object]] = []
try:
    assert not destination.exists()
    destination.write_bytes((proof / "send_echo_observer_test.go.txt").read_bytes())
    run("format-observer", ["gofmt", "-w", str(destination)])
    echo_environment = {"PR15_SEND_CASES": str(proof / "send-cases.json"), "PR15_SEND_SOURCE": str(proof / "send.sql"), "PR15_SEND_CORPUS": str(corpus)}
    observation = run("send-echo-observation", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestPR15SendEchoObservation$", "-v", "."], updates=echo_environment)
    send_records = records(observation.stdout, "SEND_ECHO_RECORD ")
    assert len(send_records) == 8
    contract = run("old-send-contract", ["go", "test", "-count=1", "-timeout=5m", "-run", "^TestPR15SendEchoContract$", "-v", "."], expected=(1,), updates=echo_environment)
    for identifier in ("syntax-send", "divide-send", "missing-send"):
        assert (identifier + " matched_error=false native_state=").encode() in contract.stdout
    assert all(record["matched_error"] is False for record in send_records), send_records
finally:
    destination.unlink(missing_ok=True)
    print("SOURCE_RESTORED " + json.dumps(identity(), sort_keys=True), flush=True)
report = {
    "manifest": manifest, "results": results, "failures": failures, "artifact_receipts": artifact_receipts,
    "send_records": send_records, "native_send_states": actual_states, "ordered_errors": ordered_errors,
    "native_send_sha256": sha(echo_output.stdout),
    "scope": "Eight PostgreSQL18.4 psql send observations recaptured with stderr joined inside the container before Docker transport. The prior 124 maintenance observations and integration reconstruction are authenticated and reused, not rerun. The prior Docker-stream echo ordering is explicitly not reused.",
}
write_json(output / "observation.json", report)
print("R25_ECHO_RECAPTURE_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures))

from __future__ import annotations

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
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def output_text(value: str | bytes | None) -> str:
    if value is None:
        return ""
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value


workspace = Path.cwd()
proof = workspace / "proof/ci-tools/supersql-grouped-direct-r25"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-r25"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof / path).read_bytes()) == string(expected), path
index = sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))
assert len(index) == 3432
environment: dict[str, str] = dict(os.environ)
environment.update(
    GOENV="off",
    GOCACHEPROG="",
    GOTOOLCHAIN="local",
    GOMAXPROCS="4",
    GOFLAGS="-p=4",
    CGO_ENABLED="0",
    GOCACHE=str(Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-go-cache-r25"),
    GROUPED_DIRECT_CASES=str(proof / "cases.json"),
    SUPERSQL_PG184_DSN="postgres://postgres:pw@localhost:5432/postgres?sslmode=disable&default_query_exec_mode=simple_protocol",
)
results: list[dict[str, object]] = []
records: list[dict[str, object]] = []
observer = source / "pr15_grouped_direct_review_test.go"
assert not observer.exists()
formatted_observer_sha256 = ""
status = "incomplete"


def identity(label: str) -> None:
    expected = mapping(manifest["source"])
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=source, text=True).strip()
    assert head == expected["head"] and tree == expected["tree"]
    hashes: dict[str, str] = {}
    for item in index:
        entry = mapping(item)
        path = string(entry["path"])
        data = (source / path).read_bytes()
        assert entry["mode"] == "100644"
        blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
        assert blob == entry["sha"], path
        hashes[path] = sha(data)
    unknown = set(subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"], cwd=source, text=True).splitlines())
    assert unknown == ({observer.name} if observer.exists() else set()), sorted(unknown)
    assert subprocess.check_output(["git", "diff", "--name-only"], cwd=source, text=True) == ""
    write_json(output / (label + "-source.json"), {"head": head, "tree": tree, "hashes": hashes})
    print("GROUPED_DIRECT_SOURCE_IDENTITY " + json.dumps({"label": label, "head": head, "tree": tree, "tracked_blobs": len(index), "temporary_observer": observer.exists()}), flush=True)


def run(name: str, command: list[str], expected: int = 0, required: tuple[str, ...] = ()) -> str:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    timed_out = False
    raw_exit: int | None
    try:
        result = subprocess.run(command, cwd=source, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=900)
        raw_exit, text = result.returncode, result.stdout
    except subprocess.TimeoutExpired as error:
        timed_out = True
        raw_exit, text = None, output_text(error.stdout)
    accepted = not timed_out and raw_exit == expected and all(marker in text for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": raw_exit, "expected_exit": expected, "timed_out": timed_out, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(text.encode())}
    (output / (name + ".log")).write_text(text, encoding="utf-8")
    results.append(entry)
    write_json(output / "partial-results.json", {"results": results, "records": records})
    print(text, end="", flush=True)
    print("GROUPED_DIRECT_COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command outcome: " + name)
    return text


try:
    identity("initial")
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    observer.write_bytes((proof / "observe_test.go.txt").read_bytes())
    run("format-observer", ["gofmt", "-w", str(observer)])
    formatted_observer_sha256 = sha(observer.read_bytes())
    (output / "formatted-observer.go.txt").write_bytes(observer.read_bytes())
    run("compile-frozen-observer", ["go", "test", "-count=1", "-run", "^$", "."])
    text = run("native-baseline", ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectNativeWitnesses$", "-timeout", "6m", "."], expected=1, required=("GROUPED_DIRECT_NATIVE_VERSION 180004", "GROUPED_DIRECT_CONTRACTS native_failures=0", "--- FAIL: TestGroupedDirectNativeWitnesses"))
    marker = "GROUPED_DIRECT_RECORD "
    records = [mapping(json.loads(line.split(marker, 1)[1])) for line in text.splitlines() if marker in line]
    case_file = mapping(json.loads((proof / "cases.json").read_text(encoding="utf-8")))
    cases = [mapping(item) for item in sequence(case_file["cases"])]
    assert len(records) == len(cases) == 14
    by_id = {string(record["id"]): record for record in records}
    assert len(by_id) == 14 and set(by_id) == {string(case["id"]) for case in cases}
    for case in cases:
        record = by_id[string(case["id"])]
        assert record["sql"] == case["sql"] and record["contract"] == case["contract"]
        native = mapping(record["native"])
        assert native["state"] == case["state"], record
        if native["state"] == "":
            assert native["rows"] == case["rows"], record
    summary = re.findall(r"GROUPED_DIRECT_CONTRACTS native_failures=(\d+) mismatches=(\d+) cases=(\d+)", text)
    assert len(summary) == 1 and summary[0][0] == "0" and summary[0][2] == "14"
    assert int(summary[0][1]) > 0
    primary = by_id["grouped-percentile"]
    assert mapping(primary["native"])["rows"] == [["15"]]
    assert mapping(primary["embedded"])["state"] != "" or mapping(primary["embedded"])["rows"] != [["15"]]
    for identifier in ("constant-direct-control", "local-aggregate-control", "lower-grouped-direct-rejected"):
        record = by_id[identifier]
        native, embedded = mapping(record["native"]), mapping(record["embedded"])
        assert native["state"] == embedded["state"], record
        if native["state"] == "":
            assert native["rows"] == embedded["rows"], record
    rejection = mapping(by_id["ungrouped-direct-rejected"]["embedded"])
    assert rejection["state"] != "" or rejection["error"] != "", rejection
    identity("baseline")
    write_json(output / "native-baseline-records.json", records)
    status = "authentic native RED and frozen controls verified; no production change"
finally:
    observer.unlink(missing_ok=True)
    identity("final")
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    report = {"schema": 1, "status": status, "manifest": manifest, "results": results, "records": records, "formatted_observer_sha256": formatted_observer_sha256, "source_restored": True}
    write_json(output / "results.json", report)
    print("GROUPED_DIRECT_FINAL_REPORT " + json.dumps(report, sort_keys=True), flush=True)
    print("GROUPED_DIRECT_FINAL_SOURCE_RESTORED", flush=True)

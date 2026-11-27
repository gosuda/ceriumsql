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
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-enrollment-r25"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
for name, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof / name).read_bytes()) == string(expected), name
proposal = mapping(json.loads((proof / "candidate/manifest.json").read_text(encoding="utf-8")))
index = [mapping(item) for item in sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))]
assert len(index) == 3432
entries = [mapping(item) for item in sequence(proposal["files"])]
assert len(entries) == 10 and len({string(item["path"]) for item in entries}) == 10
original: dict[str, bytes] = {string(item["path"]): (source / string(item["path"])).read_bytes() for item in index}
candidate: dict[str, bytes] = {}
temporary = {
    "pr15_grouped_direct_review_test.go": (proof / "observe_test.go.txt").read_bytes(),
    "internal/query/ir/grouped_direct_prefix_boundary_test.go": (proof / "prefix-boundary.go.txt").read_bytes(),
}
assert all(not (source / name).exists() for name in temporary)
environment: dict[str, str] = dict(os.environ)
environment.update(
    GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local",
    GOMAXPROCS="4", GOFLAGS="-p=4", CGO_ENABLED="0",
    GOCACHE=str(Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-green-cache-r25"),
    GROUPED_DIRECT_CASES=str(proof / "cases.json"),
    SUPERSQL_PG184_DSN="postgres://postgres:pw@localhost:5432/postgres?sslmode=disable&default_query_exec_mode=simple_protocol",
)
results: list[dict[str, object]] = []
observations: dict[str, list[dict[str, object]]] = {}
identities: list[dict[str, object]] = []
status = "incomplete"
candidate_tree = ""


def git(*args: str, extra_env: dict[str, str] | None = None, data: bytes | None = None) -> str:
    env = dict(environment)
    if extra_env is not None:
        env.update(extra_env)
    return subprocess.check_output(["git", *args], cwd=source, env=env, input=data).decode().strip()


def tree_of(files: dict[str, bytes]) -> str:
    tree_index = output / "identity.git-index"
    tree_index.unlink(missing_ok=True)
    env = {"GIT_INDEX_FILE": str(tree_index)}
    git("read-tree", "HEAD", extra_env=env)
    records: list[str] = []
    for name, data in files.items():
        if name in original and data == original[name]:
            continue
        blob = git("hash-object", "-w", "--stdin", data=data)
        records.append(f"100644 {blob}\t{name}\n")
    if records:
        git("update-index", "--index-info", extra_env=env, data="".join(records).encode())
    tree = git("write-tree", extra_env=env)
    tree_index.unlink()
    return tree


def identity(label: str, changes: dict[str, bytes]) -> str:
    expected_source = mapping(manifest["source"])
    assert git("rev-parse", "HEAD") == expected_source["head"]
    assert git("rev-parse", "HEAD^{tree}") == expected_source["tree"]
    expected = original | changes
    blobs: list[dict[str, str]] = []
    for name, data in expected.items():
        actual = (source / name).read_bytes()
        assert actual == data, (label, name)
        blobs.append({"path": name, "mode": "100644", "sha": hashlib.sha1(b"blob " + str(len(actual)).encode() + b"\0" + actual).hexdigest(), "sha256": sha(actual)})
    allowed = {name for name in temporary if (source / name).exists()} | (set(changes) - set(original))
    unknown = set(git("ls-files", "--others", "--exclude-standard").splitlines())
    assert unknown == allowed, (label, sorted(unknown), sorted(allowed))
    actual_changed = set(git("diff", "--name-only").splitlines())
    expected_changed = {name for name in changes if name in original and changes[name] != original[name]}
    assert actual_changed == expected_changed, (label, actual_changed, expected_changed)
    tree = tree_of(changes)
    blobs.sort(key=lambda item: item["path"])
    encoded = (json.dumps(blobs, sort_keys=True, separators=(",", ":")) + "\n").encode()
    (output / f"{label}-source-index.json").write_bytes(encoded)
    entry: dict[str, object] = {"label": label, "base_head": expected_source["head"], "tree": tree, "tracked_blobs": len(blobs), "source_index_sha256": sha(encoded), "temporary_files": sorted(name for name in temporary if (source / name).exists())}
    identities.append(entry)
    print("GROUPED_DIRECT_SOURCE_IDENTITY " + json.dumps(entry, sort_keys=True), flush=True)
    return tree


def run(name: str, command: list[str], expected: int = 0, required: tuple[str, ...] = (), timeout: int = 1800) -> str:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    timed_out = False
    raw_exit: int | None
    try:
        result = subprocess.run(command, cwd=source, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=timeout)
        raw_exit, text = result.returncode, result.stdout
    except subprocess.TimeoutExpired as error:
        timed_out = True
        raw_exit, text = None, output_text(error.stdout)
    accepted = not timed_out and raw_exit == expected and all(marker in text for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": raw_exit, "expected_exit": expected, "timed_out": timed_out, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(text.encode()), "cgo_enabled": environment["CGO_ENABLED"], "gocache": environment["GOCACHE"]}
    (output / (name + ".log")).write_text(text, encoding="utf-8")
    results.append(entry)
    write_json(output / "partial-results.json", {"results": results, "identities": identities, "observations": observations})
    print(text, end="", flush=True)
    print("GROUPED_DIRECT_COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command outcome: " + name)
    return text


def install_temporary() -> None:
    for name, data in temporary.items():
        (source / name).write_bytes(data)
    run("format-observers", ["gofmt", "-w", *[str(source / name) for name in temporary]])


def native_direct(name: str, mismatches: int) -> None:
    code = 0 if mismatches == 0 else 1
    text = run(name, ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectNativeWitnesses$", "-timeout", "6m", "."], expected=code, required=("GROUPED_DIRECT_NATIVE_VERSION 180004", f"GROUPED_DIRECT_CONTRACTS native_failures=0 mismatches={mismatches} cases=14"))
    marker = "GROUPED_DIRECT_RECORD "
    records = [mapping(json.loads(line.split(marker, 1)[1])) for line in text.splitlines() if marker in line]
    cases = [mapping(item) for item in sequence(mapping(json.loads((proof / "cases.json").read_text(encoding="utf-8")))["cases"])]
    by_id = {string(record["id"]): record for record in records}
    assert len(records) == len(by_id) == len(cases) == 14
    assert set(by_id) == {string(case["id"]) for case in cases}
    for case in cases:
        record = by_id[string(case["id"])]
        assert record["sql"] == case["sql"] and record["contract"] == case["contract"]
        native = mapping(record["native"])
        assert native["state"] == case["state"], record
        if native["state"] == "":
            assert native["rows"] == case["rows"], record
    assert re.findall(r"GROUPED_DIRECT_CONTRACTS native_failures=(\d+) mismatches=(\d+) cases=(\d+)", text) == [("0", str(mismatches), "14")]
    if mismatches:
        for case in cases[:10]:
            assert mapping(by_id[string(case["id"])]["embedded"])["state"] == "42803"
    observations[name] = records
    write_json(output / f"{name}-observations.json", records)


try:
    identity("initial", {})
    for item in index:
        data = original[string(item["path"])]
        assert hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest() == item["sha"]
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    install_temporary()
    run("compile-original-prefix-control", ["go", "test", "-count=1", "-run", "^$", "./internal/query/ir"])
    run("original-prefix-control", ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectAncestorOperandBoundary$", "./internal/query/ir"], required=("GROUPED_DIRECT_PREFIX_BOUNDARY rejected before promotion:", "GROUPED_DIRECT_PREFIX_BOUNDARY same-scope full Build passed"))
    identity("original-prefix-control", {})
    entries.append({"path": "internal/query/opt/dependencies.go", "proof_path": "ci-tools/supersql-grouped-direct-r25/enrollment-dependencies.go.txt", "sha256": manifest["enrollment_sha256"]})
    for entry in entries:
        name = string(entry["path"])
        data = (workspace / "proof" / string(entry["proof_path"])).read_bytes()
        assert sha(data) == entry["sha256"], name
        (source / name).write_bytes(data)
    go_files = [string(entry["path"]) for entry in entries if string(entry["path"]).endswith(".go")]
    run("format-enrollment-candidate", ["gofmt", "-w", *go_files])
    candidate = {string(entry["path"]): (source / string(entry["path"])).read_bytes() for entry in entries}
    for name, data in candidate.items():
        print("GROUPED_DIRECT_CANDIDATE_FILE " + json.dumps({"path": name, "sha256": sha(data), "content": data.decode()}, ensure_ascii=True), flush=True)
    candidate_tree = identity("enrollment-only", candidate)
    run("candidate-prefix-control", ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectAncestorOperandBoundary$", "./internal/query/ir"], required=("GROUPED_DIRECT_PREFIX_BOUNDARY rejected before promotion:", "GROUPED_DIRECT_PREFIX_BOUNDARY same-scope full Build passed"))
    run("compile-enrollment-native", ["go", "test", "-count=1", "-run", "^$", "."])
    text = run("enrollment-native-observation", ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectNativeWitnesses$", "-timeout", "6m", "."], expected=1, required=("GROUPED_DIRECT_NATIVE_VERSION 180004", "GROUPED_DIRECT_CONTRACTS native_failures=0 mismatches=3 cases=14"))
    records = [mapping(json.loads(line.split("GROUPED_DIRECT_RECORD ", 1)[1])) for line in text.splitlines() if "GROUPED_DIRECT_RECORD " in line]
    cases = [mapping(item) for item in sequence(mapping(json.loads((proof / "cases.json").read_text(encoding="utf-8")))["cases"])]
    by_id = {string(record["id"]): record for record in records}
    assert len(records) == len(by_id) == len(cases) == 14
    failed_ids = {"grouped-direct-subquery", "grouped-direct-nested-subquery", "grouped-direct-local-subquery"}
    for case in cases:
        record = by_id[string(case["id"])]
        assert record["sql"] == case["sql"] and record["contract"] == case["contract"]
        native, actual = mapping(record["native"]), mapping(record["embedded"])
        assert native["state"] == case["state"]
        if native["state"] == "":
            assert native["rows"] == case["rows"]
        if case["id"] in failed_ids:
            assert actual["state"] != "", record
        elif case["contract"] == "parity":
            assert actual["state"] == case["state"]
            if case["state"] == "":
                assert actual["rows"] == case["rows"]
        else:
            assert actual["state"] != ""
    observations["enrollment-native-observation"] = records
    assert identity("enrollment-final", candidate) == candidate_tree
    status = "Enrollment-only diagnostic retained three native discrepancies and all eleven controls; actual errors are recorded. This is not a passing source candidate."
finally:
    for name in temporary:
        (source / name).unlink(missing_ok=True)
    for entry in entries:
        name = string(entry["path"])
        if name in original:
            (source / name).write_bytes(original[name])
        else:
            (source / name).unlink(missing_ok=True)
    identity("final-restored-original", {})
    assert git("status", "--porcelain") == ""
    report = {"schema": 1, "status": status, "manifest": manifest, "results": results, "identities": identities, "candidate_tree": candidate_tree, "candidate_files": [{"path": name, "sha256": sha(data)} for name, data in candidate.items()], "observations": observations}
    write_json(output / "report.json", report)
    print("GROUPED_DIRECT_ENROLLMENT_REPORT " + json.dumps(report, sort_keys=True), flush=True)

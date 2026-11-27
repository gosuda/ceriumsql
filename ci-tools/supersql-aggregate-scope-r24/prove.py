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
proof = workspace / "proof/ci-tools/supersql-aggregate-scope-r24"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-aggregate-scope-r24"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
assert sha(Path(__file__).read_bytes()) == manifest["driver_sha256"]
index_raw = (proof / "source-index.json").read_bytes()
assert sha(index_raw) == manifest["source_index_sha256"]
index = sequence(json.loads(index_raw))
assert len(index) == 3408
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4", CGO_ENABLED="0")
results: list[dict[str, object]] = []
stage_records: dict[str, object] = {}
candidate: dict[str, bytes] = {}
originals: dict[str, bytes | None] = {}
for path, expected in mapping(manifest["candidate_sha256"]).items():
    value = (proof / "candidate" / (path + ".txt")).read_bytes()
    assert sha(value) == string(expected), path
    candidate[path] = value
    original = source / path
    originals[path] = original.read_bytes() if original.exists() else None
observer = source / "pr15_aggregate_scope_review_test.go"
assert not observer.exists()
observer_bytes = (proof / "observe_test.go.txt").read_bytes()
assert sha(observer_bytes) == manifest["observer_sha256"]
test_paths = ("aggregate_scope_test.go", "testdata/postgres184/review/aggregate-scope.json")
formatted: dict[str, bytes] = {}
candidate_tree = ""


def identity(label: str, overrides: dict[str, bytes] | None = None) -> None:
    expected = mapping(manifest["source"])
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=source, text=True).strip()
    assert head == expected["head"] and tree == expected["tree"]
    changes = overrides or {}
    tracked: set[str] = set()
    hashes: dict[str, str] = {}
    for item in index:
        entry = mapping(item)
        path = string(entry["path"])
        tracked.add(path)
        data = (source / path).read_bytes()
        if path in changes:
            assert data == changes[path], path
        else:
            blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            assert blob == entry["sha"], path
        hashes[path] = sha(data)
    for path, data in changes.items():
        assert (source / path).read_bytes() == data, path
        hashes[path] = sha(data)
    unknown = set(subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"], cwd=source, text=True).splitlines())
    expected_unknown = set(changes) - tracked
    if observer.exists():
        expected_unknown.add(observer.name)
    assert unknown == expected_unknown, (unknown, expected_unknown)
    write_json(output / (label + "-source.json"), {"head": head, "base_tree": tree, "hashes": hashes})
    print("SCOPE_SOURCE_IDENTITY " + json.dumps({"label": label, "head": head, "base_tree": tree, "original_blobs": len(index), "changed_paths": sorted(changes)}), flush=True)


def run(name: str, command: list[str], expected: int = 0, required: tuple[str, ...] = (), updates: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    result = subprocess.run(command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=600)
    accepted = result.returncode == expected and all(marker in result.stdout for marker in required)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": result.returncode, "expected_exit": expected, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(result.stdout.encode())}
    (output / (name + ".log")).write_text(result.stdout, encoding="utf-8")
    results.append(entry)
    write_json(output / "partial-results.json", {"results": results, "stage_records": stage_records, "candidate_tree": candidate_tree})
    print(result.stdout, end="", flush=True)
    print("SCOPE_COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command result: " + name)
    return result


def write_candidate(files: dict[str, bytes]) -> None:
    for path, value in files.items():
        destination = source / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(value)


def restore_production() -> None:
    for path, original in originals.items():
        if path in test_paths:
            continue
        destination = source / path
        if original is None:
            destination.unlink(missing_ok=True)
        else:
            destination.write_bytes(original)


def native_stage(label: str, expected: int) -> None:
    database = "pr15_scope_" + label
    run(label + "-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", database])
    result = run(label, ["go", "test", "-count=1", "-v", "-run", "^TestPR15NativeAggregateScope$", "-timeout", "4m", "."], expected=expected, required=("PR15_SCOPE_CONTRACTS native_failures=0", "cases=32", "\nPASS\n" if expected == 0 else "--- FAIL: TestPR15NativeAggregateScope"), updates={"SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/" + database + "?sslmode=disable&default_query_exec_mode=simple_protocol"})
    marker = "PR15_SCOPE_RECORD "
    records = [mapping(json.loads(line.split(marker, 1)[1])) for line in result.stdout.splitlines() if marker in line]
    primary = next(record for record in records if record["id"] == "original-nested-correlated")
    native, embedded = mapping(primary["native"]), mapping(primary["embedded"])
    assert native["state"] == "" and native["rows"] == [["9999"]], primary
    assert embedded["state"] == "", primary
    assert embedded["rows"] == ([["9999"]] if expected == 0 else [["7"], ["9999"], ["42"]]), primary
    stage_records[label] = records
    write_json(output / (label + "-records.json"), records)


def exact_candidate_tree() -> str:
    tree_env = environment | {"GIT_INDEX_FILE": str(output / "candidate.index")}
    subprocess.run(["git", "read-tree", "HEAD"], cwd=source, env=tree_env, check=True)
    for path, value in formatted.items():
        blob = subprocess.check_output(["git", "hash-object", "-w", "--stdin"], cwd=source, env=tree_env, input=value).decode().strip()
        subprocess.run(["git", "update-index", "--add", "--cacheinfo", "100644," + blob + "," + path], cwd=source, env=tree_env, check=True)
    return subprocess.check_output(["git", "write-tree"], cwd=source, env=tree_env, text=True).strip()


try:
    identity("initial")
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == ""
    run("go-version", ["go", "version"])
    observer.write_bytes(observer_bytes)
    write_candidate({path: candidate[path] for path in test_paths})
    run("format-frozen-tests", ["gofmt", "-w", str(observer), str(source / test_paths[0])])
    baseline_tests = {path: (source / path).read_bytes() for path in test_paths}
    identity("frozen-tests", baseline_tests)
    write_candidate(candidate)
    go_files = [str(source / path) for path in candidate if path.endswith(".go")]
    run("format-candidate", ["gofmt", "-w", *go_files])
    formatted = {path: (source / path).read_bytes() for path in candidate}
    assert all(formatted[path] == baseline_tests[path] for path in test_paths), "frozen tests changed"
    candidate_tree = exact_candidate_tree()
    print("SCOPE_CANDIDATE_TREE " + candidate_tree, flush=True)
    for path, value in formatted.items():
        print("FORMATTED_SCOPE_SOURCE " + json.dumps({"path": path, "sha256": sha(value), "content": value.decode()}, ensure_ascii=True), flush=True)
        destination = output / "candidate" / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(value)
    trace_path = source / "internal/query/bind/aggregate_invocation.go"
    trace_text = formatted["internal/query/bind/aggregate_invocation.go"].decode()
    trace_text = trace_text.replace('import (\n', 'import (\n\t"fmt"\n', 1)
    anchor = '\tif b.catalog == nil || n == nil {'
    assert trace_text.count(anchor) == 1
    trace_text = trace_text.replace(anchor, '\tif name == "review_sum" {\n\t\tfmt.Printf("DECLARED_LOOKUP_ENTRY schema=%q catalog=%t direct=%d args=%#v\\n", schema, b.catalog != nil, directCount, call.values)\n\t}\n' + anchor)
    anchor = '\t\tif spec.Aggregate == nil {'
    assert trace_text.count(anchor) == 1
    trace_text = trace_text.replace(anchor, '\t\tif name == "review_sum" {\n\t\t\tfmt.Printf("DECLARED_LOOKUP_DESCRIPTOR name=%#v aggregate=%+v\\n", p.Descriptor.Name(), spec.Aggregate)\n\t\t}\n' + anchor)
    anchor = '\t\tif !aggregateCallMatches(spec.Aggregate, n, call, directCount) {'
    assert trace_text.count(anchor) == 1
    trace_text = trace_text.replace(anchor, '\t\tif name == "review_sum" {\n\t\t\tfmt.Printf("DECLARED_LOOKUP_MATCH matched=%t arguments=%#v\\n", aggregateCallMatches(spec.Aggregate, n, call, directCount), spec.Aggregate.Arguments)\n\t\t}\n' + anchor)
    trace_path.write_text(trace_text, encoding="utf-8")
    try:
        run("lookup-format", ["gofmt", "-w", str(trace_path)])
        run("lookup-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", "pr15_lookup"])
        run("declared-lookup", ["go", "test", "-count=1", "-v", "-run", "^TestPR15DeclaredAggregateLookup$", "-timeout", "4m", "."],
            required=("DECLARED_LOOKUP_NATIVE_CONTRACTS cases=4", "\nPASS\n"),
            updates={"SUPERSQL_PG184_DSN": "postgres://postgres:pw@localhost:5432/pr15_lookup?sslmode=disable&default_query_exec_mode=simple_protocol"})
    finally:
        trace_path.write_bytes(formatted["internal/query/bind/aggregate_invocation.go"])
    identity("diagnostic-restored", formatted)
    run("binder-and-ir-race", ["go", "test", "-race", "-short", "-count=1", "./internal/query/bind", "./internal/query/ir"], updates={"CGO_ENABLED": "1"})
    run("permanent-scan-race", ["go", "test", "-race", "-count=1", "-run", "^TestAggregateScanPlanLifetime$", "-v", "-timeout", "4m", "."], required=("\nPASS\n",), updates={"CGO_ENABLED": "1"})
    identity("diagnostic-gates-complete", formatted)
    raise RuntimeError("diagnostic only: declared aggregate native mismatch remains unresolved; candidate is ineligible")

finally:
    for path, original in originals.items():
        destination = source / path
        if original is None:
            destination.unlink(missing_ok=True)
        else:
            destination.write_bytes(original)
    observer.unlink(missing_ok=True)
    identity("final")
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    write_json(output / "results.json", {"manifest": manifest, "results": results, "stage_records": stage_records, "candidate_tree": candidate_tree, "source_restored": True, "formatted_sha256": {path: sha(value) for path, value in formatted.items()}})
    print("SCOPE_FINAL_SOURCE_RESTORED", flush=True)

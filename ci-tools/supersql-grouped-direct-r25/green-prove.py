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
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-green-r25"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
for name, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof / name).read_bytes()) == string(expected), name
proposal = mapping(json.loads((proof / "candidate/manifest.json").read_text(encoding="utf-8")))
index = [mapping(item) for item in sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))]
assert len(index) == 3432
entries = [mapping(item) for item in sequence(proposal["files"])]
assert len(entries) == 13 and len({string(item["path"]) for item in entries}) == 13
original: dict[str, bytes] = {string(item["path"]): (source / string(item["path"])).read_bytes() for item in index}
candidate: dict[str, bytes] = {}
temporary = {
    "pr15_grouped_direct_review_test.go": (proof / "observe_test.go.txt").read_bytes(),
    "pr15_aggregate_scope_review_test.go": (proof / "scope-observe.go.txt").read_bytes(),
    "internal/query/ir/grouped_direct_promotion_witness_test.go": (proof / "ir-witness.go.txt").read_bytes(),
    "internal/query/ir/grouped_direct_promotion_adapter_test.go": (proof / "candidate/ir-candidate-adapter.go.txt").read_bytes(),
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
    witness = source / "internal/query/ir/grouped_direct_promotion_witness_test.go"
    assert sha(witness.read_bytes()) == "c9daceb569c46acf28db96cce1c53e10aa8cec8339fb5196022774708bb40598"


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
        assert item["mode"] == "100644"
        assert hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest() == item["sha"]
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    for entry in entries:
        name = string(entry["path"])
        payload_path = workspace / "proof" / string(entry["proof_path"])
        data = payload_path.read_bytes()
        assert sha(data) == entry["sha256"], name
        (source / name).write_bytes(data)
    go_files = [string(entry["path"]) for entry in entries if string(entry["path"]).endswith(".go")]
    run("format-candidate", ["gofmt", "-w", *go_files])
    candidate = {string(entry["path"]): (source / string(entry["path"])).read_bytes() for entry in entries}
    for name, data in candidate.items():
        record = {"path": name, "sha256": sha(data), "content": data.decode()}
        (output / "candidate-files").mkdir(exist_ok=True)
        target = output / "candidate-files" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        print("GROUPED_DIRECT_CANDIDATE_FILE " + json.dumps(record, ensure_ascii=True), flush=True)
    before_fixture = mapping(json.loads(original["testdata/postgres184/review/aggregate-scope.json"]))
    after_fixture = mapping(json.loads(candidate["testdata/postgres184/review/aggregate-scope.json"]))
    assert after_fixture["postgres_version"] == before_fixture["postgres_version"] == 180004
    assert after_fixture["setup"] == before_fixture["setup"]
    old_cases, new_cases = sequence(before_fixture["cases"]), sequence(after_fixture["cases"])
    assert len(old_cases) == 32 and len(new_cases) == 45 and new_cases[:32] == old_cases
    assert len({string(mapping(case)["id"]) for case in new_cases}) == 45
    frozen_cases = sequence(mapping(json.loads((proof / "cases.json").read_text(encoding="utf-8")))["cases"])
    appended = []
    for value in frozen_cases:
        case = mapping(value)
        if case["contract"] == "parity":
            appended.append({key: ("direct-phase-" + string(item) if key == "id" else item) for key, item in case.items() if key != "contract"})
    assert new_cases[32:] == appended
    candidate_tree = identity("prepared", candidate)
    install_temporary()
    run("compile-frozen-ir", ["go", "test", "-count=1", "-run", "^$", "./internal/query/ir"])
    run("candidate-frozen-ir", ["go", "test", "-count=1", "-v", "-run", "^TestGroupedDirectPromotion", "-timeout", "3m", "./internal/query/ir"], required=("--- PASS: TestGroupedDirectPromotionPreservesPhaseSlots", "--- PASS: TestGroupedDirectPromotionPreservesSiblingCaptures"))
    run("physical-phase-capture-controls", ["go", "test", "-count=1", "-v", "-run", "^TestAggregateDirect(SubqueryValidationUsesEachPhase|CaptureInputs)$", "./internal/query/physical"], required=("--- PASS: TestAggregateDirectSubqueryValidationUsesEachPhase", "--- PASS: TestAggregateDirectCaptureInputs"))
    run("compile-frozen-native", ["go", "test", "-count=1", "-run", "^$", "."])
    native_direct("candidate-native-direct", 0)
    assert identity("candidate-before-mutation", candidate) == candidate_tree

    # The mutation restores every original source byte, not only a guessed fix.
    for entry in entries:
        name = string(entry["path"])
        if name in original:
            (source / name).write_bytes(original[name])
        else:
            (source / name).unlink()
    (source / "internal/query/ir/grouped_direct_promotion_adapter_test.go").write_bytes((proof / "ir-legacy-adapter.go.txt").read_bytes())
    identity("original-mutation", {})
    environment["GOCACHE"] = str(Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-original-cache-r25")
    run("compile-original-mutation", ["go", "test", "-count=1", "-run", "^$", "."])
    native_direct("original-native-mutation", 10)
    for name, data in candidate.items():
        (source / name).write_bytes(data)
    (source / "internal/query/ir/grouped_direct_promotion_adapter_test.go").write_bytes(temporary["internal/query/ir/grouped_direct_promotion_adapter_test.go"])
    environment["GOCACHE"] = str(Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-green-cache-r25")
    assert identity("candidate-restored", candidate) == candidate_tree
    native_direct("restored-native-direct", 0)

    scope_text = run("native-all-aggregate-scope", ["go", "test", "-count=1", "-v", "-run", "^TestPR15NativeAggregateScope$", "-timeout", "8m", "."], required=("PR15_SCOPE_NATIVE_VERSION 180004", "PR15_SCOPE_CONTRACTS native_failures=0 mismatches=0 cases=45"))
    scope_records = [mapping(json.loads(line.split("PR15_SCOPE_RECORD ", 1)[1])) for line in scope_text.splitlines() if "PR15_SCOPE_RECORD " in line]
    scope_cases = [record for record in scope_records if record["id"] != "setup"]
    assert len(scope_records) == 45 + len(sequence(after_fixture["setup"]))
    scope_by_id = {string(record["id"]): record for record in scope_cases}
    assert len(scope_by_id) == 45 and set(scope_by_id) == {string(mapping(case)["id"]) for case in new_cases}
    for value in new_cases:
        case = mapping(value)
        record = scope_by_id[string(case["id"])]
        assert record["sql"] == case["sql"]
        for side in ("native", "embedded"):
            result = mapping(record[side])
            assert result["state"] == case["state"]
            if case["state"] == "":
                assert result["rows"] == case["rows"]
    observations["native-all-aggregate-scope"] = scope_records
    for name in temporary:
        (source / name).unlink()
    assert identity("permanent-source", candidate) == candidate_tree
    environment["CGO_ENABLED"] = "1"
    run("permanent-scan-and-scope-race", ["go", "test", "-race", "-count=1", "-v", "-run", "^(TestAggregateSemanticScope|TestAggregateScanPlanLifetime)$", "-timeout", "12m", "."], required=("--- PASS: TestAggregateSemanticScope", "--- PASS: TestAggregateScanPlanLifetime"))
    run("query-packages-full-race", ["go", "test", "-race", "-short", "-count=1", "-timeout", "12m", "./internal/query/bind", "./internal/query/ir", "./internal/query/opt", "./internal/query/physical", "./internal/query/exec/..."])
    environment["CGO_ENABLED"] = "0"
    run("build", ["go", "build", "./..."])
    run("focused-vet", ["go", "vet", "./internal/query/bind", "./internal/query/ir", "./internal/query/opt", "./internal/query/physical", "./internal/query/exec/..."])
    run("generate-bind-builtin", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
    run("generate-docs", ["go", "run", "./internal/tools/docgen"])
    run("check-generated-docs", ["go", "run", "./internal/tools/docgen", "-check"])
    assert run("format-check", ["gofmt", "-l", *go_files]) == ""
    run("whitespace-check", ["git", "diff", "--check", "HEAD", candidate_tree])
    assert identity("final-candidate", candidate) == candidate_tree
    status = "candidate native contracts, frozen IR, restored-original mutation, permanent races, build, vet and generation passed; combined repository gates remain owned by integration worker"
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
    report = {"schema": 1, "status": status, "manifest": manifest, "proposal": proposal, "results": results, "identities": identities, "candidate_tree": candidate_tree, "candidate_files": [{"path": name, "sha256": sha(data)} for name, data in candidate.items()], "observations": observations}
    write_json(output / "report.json", report)
    print("GROUPED_DIRECT_GREEN_REPORT " + json.dumps(report, sort_keys=True), flush=True)

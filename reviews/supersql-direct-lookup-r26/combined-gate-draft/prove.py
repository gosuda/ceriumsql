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
proof = workspace / "proof/ci-tools/supersql-direct-lookup-r26"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-direct-lookup-r26"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
assert sha((workspace / "proof/.github/workflows/supersql-direct-lookup-r26.yml").read_bytes()) == manifest["workflow_sha256"]
for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof / path).read_bytes()) == string(expected), path
index = [mapping(item) for item in sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))]
assert len(index) == 3439
base_paths = {string(entry["path"]) for entry in index}
authored = [mapping(item) for item in sequence(json.loads((proof / "authored.json").read_text(encoding="utf-8")))]
assert len(authored) == 6 and len({string(item["path"]) for item in authored}) == 6
for item in authored:
    assert sha(string(item["content"]).encode()) == item["sha256"]
environment: dict[str, str] = dict(os.environ)
environment.update(
    GOENV="off",
    GOCACHEPROG="",
    GOTOOLCHAIN="local",
    GOMAXPROCS="4",
    GOFLAGS="-p=4",
    CGO_ENABLED="0",
    GOCACHE=str(Path(os.environ["RUNNER_TEMP"]) / "supersql-direct-lookup-baseline-cache-r26"),
    WIDE_DIRECT_CASES=str(proof / "cases.json"),
)
native_dsn = "postgres://postgres:pw@localhost:5432/postgres?sslmode=disable&default_query_exec_mode=simple_protocol"
results: list[dict[str, object]] = []
records: list[dict[str, object]] = []
observer = source / "pr15_wide_direct_review_test.go"
physical_observer = source / "internal/query/physical/direct_lookup_review_test.go"
admission_observer = source / "internal/query/exec/aggregate/percentile_admission_review_test.go"
assert not observer.exists() and not physical_observer.exists() and not admission_observer.exists()
temporary = (observer, physical_observer, admission_observer)
candidate_files: list[dict[str, object]] = []
candidate_hashes: dict[str, str] = {}
candidate_tree = ""
candidate_index_sha256 = ""
status = "incomplete"
restored = False


def identity(label: str, expected: dict[str, str] | None = None) -> dict[str, str]:
    source_manifest = mapping(manifest["source"])
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=source, text=True).strip()
    assert head == source_manifest["head"] and tree == source_manifest["tree"]
    hashes: dict[str, str] = {}
    for entry in index:
        path = string(entry["path"])
        data = (source / path).read_bytes()
        assert entry["mode"] == "100644" and (source / path).stat().st_mode & 0o111 == 0
        blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
        hashes[path] = sha(data)
        if expected is None:
            assert blob == entry["sha"], path
        else:
            assert hashes[path] == expected[path], path
    if expected is not None:
        for path in expected.keys() - base_paths:
            hashes[path] = sha((source / path).read_bytes())
            assert hashes[path] == expected[path] and (source / path).stat().st_mode & 0o111 == 0, path
        assert hashes == expected
    unknown = set(subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"], cwd=source, text=True).splitlines())
    allowed = {str(path.relative_to(source)) for path in temporary if path.exists()}
    if expected is not None:
        allowed |= expected.keys() - base_paths
    assert unknown == allowed, sorted(unknown)
    if expected is None:
        assert subprocess.check_output(["git", "diff", "--name-only"], cwd=source, text=True) == ""
    write_json(output / (label + "-source.json"), {"head": head, "base_tree": tree, "hashes": hashes})
    print("WIDE_DIRECT_SOURCE_IDENTITY " + json.dumps({"label": label, "head": head, "base_tree": tree, "verified_blobs": len(hashes), "temporary_observers": [str(path.relative_to(source)) for path in temporary if path.exists()]}), flush=True)
    return hashes


def run(name: str, command: list[str], expected: int = 0, required: tuple[str, ...] = (), extra_environment: dict[str, str] | None = None, vet_baseline: bool = False) -> str:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    timed_out = False
    raw_exit: int | None
    selected_environment = dict(environment)
    if extra_environment is not None:
        selected_environment.update(extra_environment)
    try:
        result = subprocess.run(command, cwd=source, env=selected_environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=2100)
        raw_exit, text = result.returncode, result.stdout
    except subprocess.TimeoutExpired as error:
        timed_out = True
        raw_exit, text = None, output_text(error.stdout)
    accepted = not timed_out and raw_exit == expected and all(marker in text for marker in required)
    ignored_vet: list[str] = []
    if vet_baseline:
        unexpected: list[str] = []
        for line in text.splitlines():
            if line.startswith("# ") or line.startswith("go: downloading "):
                continue
            if re.fullmatch(r"(?:.*/)?scan\.rl:\d+: unreachable code", line):
                ignored_vet.append(line)
            elif line.strip():
                unexpected.append(line)
        accepted = not timed_out and raw_exit in (0, 1) and not unexpected and (raw_exit == 0 or bool(ignored_vet))
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": raw_exit, "expected_exit": expected, "timed_out": timed_out, "accepted": accepted, "seconds": time.monotonic() - started, "log_sha256": sha(text.encode()), "ignored_generated_vet": ignored_vet}
    (output / (name + ".log")).write_text(text, encoding="utf-8")
    results.append(entry)
    write_json(output / "partial-results.json", {"results": results, "records": records})
    print(text, end="", flush=True)
    print("WIDE_DIRECT_COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command outcome: " + name)
    return text


def native_records(text: str) -> list[dict[str, object]]:
    marker = "WIDE_DIRECT_RECORD "
    observed = [mapping(json.loads(line.split(marker, 1)[1])) for line in text.splitlines() if marker in line]
    cases = [mapping(item) for item in sequence(mapping(json.loads((proof / "cases.json").read_text(encoding="utf-8")))["cases"])]
    by_id = {string(record["id"]): record for record in observed}
    assert len(observed) == len(by_id) == len(cases) == 5
    assert set(by_id) == {string(case["id"]) for case in cases}
    for case in cases:
        record = by_id[string(case["id"])]
        assert record["sql"] == case["sql"] and record["contract"] == case["contract"]
        native, embedded = mapping(record["native"]), mapping(record["embedded"])
        assert native["state"] == embedded["state"] == case["state"], record
        if native["state"] == "":
            assert native["rows"] == embedded["rows"] == case["rows"], record
    assert re.findall(r"WIDE_DIRECT_CONTRACTS native_failures=(\d+) mismatches=(\d+) cases=(\d+)", text) == [("0", "0", "5")]
    return observed


try:
    original_hashes = identity("initial")
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    # The new graph-local work control is checked before any production edit.
    physical_observer.write_text((proof / "physical_test.go.txt").read_text(encoding="utf-8") + (proof / "foreign_control.go.txt").read_text(encoding="utf-8"), encoding="utf-8")
    admission_observer.write_bytes((proof / "admission_test.go.txt").read_bytes())
    run("format-baseline-observer", ["gofmt", "-w", str(physical_observer), str(admission_observer)])
    frozen_admission_bytes = admission_observer.read_bytes()
    (output / "frozen-admission-test.go.txt").write_bytes(frozen_admission_bytes)
    baseline_physical_sha = sha(physical_observer.read_bytes())
    run("compile-baseline-control", ["go", "test", "-count=1", "-run", "^$", "./internal/query/physical", "./internal/query/exec/aggregate"])
    run("original-graph-and-phase-controls", ["go", "test", "-count=1", "-v", "-run", "^(TestDirectLookupKeepsGraphLocalScalarIDs|TestDirectLookupPreservesConstructionGuards|TestAggregateDirect(SubqueryValidationUsesEachPhase|CaptureInputs))$", "./internal/query/physical"], required=("--- PASS: TestDirectLookupKeepsGraphLocalScalarIDs", "PASS"))
    run("original-admission-and-resource-controls", ["go", "test", "-count=1", "-v", "-run", "^(TestPercentileAdmissionRetainsOtherCallAllowances|TestPercentileAdmissionPreservesResourceFailures|TestOutputBudgetFailureClosesInput|TestOrderedSpillCloseAndCancellationReleaseResources|TestOrderedSpillFailureReleasesResources|TestSpillFailuresReleaseAllResources|TestCancellationReleasesOrderedState)$", "./internal/query/exec/aggregate"], required=("--- PASS: TestPercentileAdmissionRetainsOtherCallAllowances", "--- PASS: TestPercentileAdmissionPreservesResourceFailures", "PASS"))
    run("original-wide-admission-red", ["go", "test", "-count=1", "-v", "-run", "^TestWideFloatPercentileAdmission$", "./internal/query/exec/aggregate"], expected=1, required=("aggregate group exceeds group workspace", "--- FAIL: TestWideFloatPercentileAdmission/distinct", "--- FAIL: TestWideFloatPercentileAdmission/duplicate"))
    identity("graph-and-admission-baseline")
    physical_observer.unlink()
    admission_observer.unlink()
    # Candidate builds use an independent, initially empty Go cache.
    environment["GOCACHE"] = str(Path(os.environ["RUNNER_TEMP"]) / "supersql-direct-lookup-candidate-cache-r26")
    for item in authored:
        path = source / string(item["path"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(string(item["content"]), encoding="utf-8")
    go_paths = [str(source / string(item["path"])) for item in authored if string(item["path"]).endswith(".go")]
    run("format-candidate", ["gofmt", "-w", *go_paths])
    assert (source / "internal/query/exec/aggregate/percentile_admission_test.go").read_bytes() == frozen_admission_bytes
    candidate_hashes = dict(original_hashes)
    for item in authored:
        path = string(item["path"])
        content = (source / path).read_text(encoding="utf-8")
        candidate_hashes[path] = sha(content.encode())
        record: dict[str, object] = {"path": path, "content": content, "sha256": candidate_hashes[path]}
        candidate_files.append(record)
        print("WIDE_DIRECT_CANDIDATE_FILE " + json.dumps(record, sort_keys=True), flush=True)
    write_json(output / "candidate-files.json", candidate_files)
    identity("candidate-before-tests", candidate_hashes)
    index_environment = dict(environment)
    index_environment["GIT_INDEX_FILE"] = str(output / "candidate.git-index")
    subprocess.run(["git", "read-tree", "HEAD"], cwd=source, env=index_environment, check=True)
    subprocess.run(["git", "add", "--", *[string(item["path"]) for item in authored]], cwd=source, env=index_environment, check=True)
    candidate_tree = subprocess.check_output(["git", "write-tree"], cwd=source, env=index_environment, text=True).strip()
    candidate_index = [{"path": path, "sha256": value} for path, value in sorted(candidate_hashes.items())]
    write_json(output / "candidate-source-index.json", candidate_index)
    candidate_index_sha256 = sha((output / "candidate-source-index.json").read_bytes())
    print("WIDE_DIRECT_CANDIDATE_IDENTITY " + json.dumps({"tree": candidate_tree, "verified_blobs": len(candidate_hashes), "index_sha256": candidate_index_sha256, "files": [{key: value for key, value in record.items() if key != "content"} for record in candidate_files]}), flush=True)
    run("candidate-whitespace", ["git", "diff", "--cached", "--check"], extra_environment={"GIT_INDEX_FILE": str(output / "candidate.git-index")})
    observer.write_bytes((proof / "observe_test.go.txt").read_bytes())
    run("format-native-observer", ["gofmt", "-w", str(observer)])
    assert sha(observer.read_bytes()) == "6c93f84bad09217e22ff422a0fe83944002b3d58d9d37b4d488aaf34d80123b4"
    run("compile-candidate", ["go", "test", "-count=1", "-run", "^$", ".", "./internal/query/physical", "./internal/query/exec/aggregate"])
    run("candidate-physical-controls", ["go", "test", "-count=1", "-v", "-run", "^(TestDirectLookup|TestAggregateDirect|TestLimitsBoundConstructionAndCancellation)", "./internal/query/physical"], required=("--- PASS: TestDirectLookupWorkIsBounded", "--- PASS: TestDirectLookupReleasesScratchBudget", "PASS"))
    run("candidate-admission-and-resource-controls", ["go", "test", "-count=1", "-v", "-run", "^(TestWideFloatPercentileAdmission|TestPercentileAdmissionRetainsOtherCallAllowances|TestPercentileAdmissionPreservesResourceFailures|TestOutputBudgetFailureClosesInput|TestOrderedSpillCloseAndCancellationReleaseResources|TestOrderedSpillFailureReleasesResources|TestSpillFailuresReleaseAllResources|TestCancellationReleasesOrderedState)$", "./internal/query/exec/aggregate"], required=("--- PASS: TestWideFloatPercentileAdmission/distinct", "--- PASS: TestWideFloatPercentileAdmission/duplicate", "--- PASS: TestPercentileAdmissionRetainsOtherCallAllowances", "PASS"))
    text = run("native-five-parity", ["go", "test", "-count=1", "-v", "-run", "^TestWideDirectNativeWitnesses$", "-timeout", "6m", "."], required=("WIDE_DIRECT_NATIVE_VERSION 180004", "WIDE_DIRECT_CONTRACTS native_failures=0 mismatches=0 cases=5", "PASS"), extra_environment={"SUPERSQL_PG184_DSN": native_dsn})
    records = native_records(text)
    observer.unlink()
    # Falsify graph qualification without changing its frozen resource limits.
    product = source / "internal/query/physical/scalar_subplan.go"
    candidate_product = product.read_bytes()
    old = b"if ref.Graph == n.Logical.Graph && len(directIDs) != 0 {"
    assert candidate_product.count(old) == 1
    try:
        product.write_bytes(candidate_product.replace(old, b"if len(directIDs) != 0 {"))
        run("graph-qualification-mutation", ["go", "test", "-count=1", "-v", "-run", "^TestDirectLookupKeepsGraphLocalScalarIDs$", "./internal/query/physical"], expected=1, required=("physical plan resource limit exceeded", "--- FAIL: TestDirectLookupKeepsGraphLocalScalarIDs"))
    finally:
        product.write_bytes(candidate_product)
    # A once-per-lookup mutant must not evade the frozen collision-work bound.
    start = candidate_product.index(b"\tdirectBucket := func")
    end = candidate_product.index(b"\n\tvar visit", start)
    bucket_source = candidate_product[start:end]
    work = b"\t\t\tif remaining == 0 {\n\t\t\t\treturn nil, ErrLimit\n\t\t\t}\n\t\t\tremaining--\n"
    assert bucket_source.count(work) == 1 and bucket_source.count(b"\t\tfor {") == 1
    once = b"\t\t\tif first {\n\t\t\t\tif remaining == 0 {\n\t\t\t\t\treturn nil, ErrLimit\n\t\t\t\t}\n\t\t\t\tremaining--\n\t\t\t\tfirst = false\n\t\t\t}\n"
    mutant_bucket = bucket_source.replace(b"\t\tfor {", b"\t\tfirst := true\n\t\tfor {", 1).replace(work, once)
    try:
        product.write_bytes(candidate_product[:start] + mutant_bucket + candidate_product[end:])
        run("collision-probe-accounting-mutation", ["go", "test", "-count=1", "-v", "-run", "^TestDirectLookupBoundsDistinctCollisions/collision_probes_charged$", "./internal/query/physical"], expected=1, required=("error=<nil>, want physical plan resource limit exceeded", "--- FAIL: TestDirectLookupBoundsDistinctCollisions/collision_probes_charged"))
    finally:
        product.write_bytes(candidate_product)
    identity("candidate-after-mutation", candidate_hashes)
    run("candidate-build-cgo-zero", ["go", "build", "./..."])
    run("modules", ["go", "mod", "download"])
    run("vet-generated-baseline-only", ["go", "vet", "./..."], vet_baseline=True)
    run("licenses", ["go", "run", "./internal/tools/licensecheck"])
    run("full-short-suite", ["go", "test", "-short", "-count=1", "-timeout", "20m", "./..."])
    run("required-race-suite", ["go", "test", "-race", "-count=1", "-timeout", "30m", "./internal/dataplane/...", "./internal/controlplane/...", "./clock/...", "./pgwire/...", "./pgx/...", "./internal/query/session/...", "."], extra_environment={"CGO_ENABLED": "1"})
    run("changed-packages-race", ["go", "test", "-race", "-count=1", "./internal/query/physical", "./internal/query/exec/aggregate"], extra_environment={"CGO_ENABLED": "1"})
    run("generate", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
    identity("candidate-after-generation", candidate_hashes)
    run("docgen", ["go", "run", "./internal/tools/docgen"])
    run("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
    identity("candidate-final", candidate_hashes)
    run("final-whitespace", ["git", "diff", "--cached", "--check"], extra_environment={"GIT_INDEX_FILE": str(output / "candidate.git-index")})
    status = "Candidate passed original-runtime admission RED, candidate admission GREEN, native five-case parity, preserved phase/resource and graph controls, graph-qualification and collision-accounting mutations, required CGO0 build/vet/license/full short/race/generation gates; all exact candidate blobs verified."
finally:
    for path in temporary:
        path.unlink(missing_ok=True)
    for item in authored:
        path = string(item["path"])
        if path not in base_paths:
            (source / path).unlink(missing_ok=True)
    subprocess.run(["git", "restore", "--worktree", "--", "."], cwd=source, check=True)
    identity("final-original")
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    restored = True
    report = {"schema": 1, "status": status, "manifest": manifest, "results": results, "records": records, "candidate_tree": candidate_tree, "candidate_index_sha256": candidate_index_sha256, "candidate_verified_blobs": len(candidate_hashes), "candidate_files": [{key: value for key, value in record.items() if key != "content"} for record in candidate_files], "source_restored": restored}
    write_json(output / "results.json", report)
    print("WIDE_DIRECT_FINAL_REPORT " + json.dumps(report, sort_keys=True), flush=True)
    print("WIDE_DIRECT_FINAL_SOURCE_RESTORED", flush=True)

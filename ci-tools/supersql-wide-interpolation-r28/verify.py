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
proof = workspace / "proof/ci-tools/supersql-wide-interpolation-r28"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-wide-interpolation-r28"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
assert sha((workspace / "proof/.github/workflows/supersql-wide-interpolation-r28.yml").read_bytes()) == manifest["workflow_sha256"]
for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof / path).read_bytes()) == string(expected), path
index = [mapping(item) for item in sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))]
assert len(index) == 3441
base_paths = {string(entry["path"]) for entry in index}
authored = [mapping(item) for item in sequence(json.loads((proof / "authored.json").read_text(encoding="utf-8")))]
assert len(authored) == 1 and len({string(item["path"]) for item in authored}) == 1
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
    GOCACHE=str(Path(os.environ["RUNNER_TEMP"]) / "supersql-wide-interpolation-cache-r28"),
)
results: list[dict[str, object]] = []
records: list[dict[str, object]] = []
temporary: tuple[Path, ...] = ()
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
    print("WIDE_INTERPOLATION_SOURCE_IDENTITY " + json.dumps({"label": label, "head": head, "base_tree": tree, "verified_blobs": len(hashes), "temporary_observers": [str(path.relative_to(source)) for path in temporary if path.exists()]}), flush=True)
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
    print("WIDE_INTERPOLATION_COMMAND_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    if not accepted:
        raise RuntimeError("unexpected command outcome: " + name)
    return text


try:
    original_hashes = identity("initial")
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    for item in authored:
        path = string(item["path"])
        assert path == "internal/query/exec/aggregate/percentile_admission_test.go"
        (source / path).write_text(string(item["content"]), encoding="utf-8")
    run("format-candidate", ["gofmt", "-w", str(source / string(authored[0]["path"]))])
    candidate_hashes = dict(original_hashes)
    for item in authored:
        path = string(item["path"])
        content = (source / path).read_text(encoding="utf-8")
        candidate_hashes[path] = sha(content.encode())
        record: dict[str, object] = {"path": path, "content": content, "sha256": candidate_hashes[path]}
        candidate_files.append(record)
        print("WIDE_INTERPOLATION_CANDIDATE_FILE " + json.dumps(record, sort_keys=True), flush=True)
    identity("candidate-before-tests", candidate_hashes)
    assert sum(original_hashes[path] != digest for path, digest in candidate_hashes.items()) == 1
    index_environment = dict(environment)
    index_environment["GIT_INDEX_FILE"] = str(output / "candidate.git-index")
    subprocess.run(["git", "read-tree", "HEAD"], cwd=source, env=index_environment, check=True)
    subprocess.run(["git", "add", "--", string(authored[0]["path"])], cwd=source, env=index_environment, check=True)
    candidate_tree = subprocess.check_output(["git", "write-tree"], cwd=source, env=index_environment, text=True).strip()
    candidate_index = [{"path": path, "sha256": value} for path, value in sorted(candidate_hashes.items())]
    write_json(output / "candidate-source-index.json", candidate_index)
    candidate_index_sha256 = sha((output / "candidate-source-index.json").read_bytes())
    print("WIDE_INTERPOLATION_CANDIDATE_IDENTITY " + json.dumps({"tree": candidate_tree, "verified_blobs": len(candidate_hashes), "index_sha256": candidate_index_sha256, "files": [{key: value for key, value in record.items() if key != "content"} for record in candidate_files]}), flush=True)
    run("candidate-whitespace", ["git", "diff", "--cached", "--check"], extra_environment={"GIT_INDEX_FILE": str(output / "candidate.git-index")})
    run("compile-candidate", ["go", "test", "-count=1", "-run", "^$", "./internal/query/exec/aggregate"])
    focused = run("wide-memory-and-spill", ["go", "test", "-count=1", "-v", "-run", "^TestWideFloatPercentileAdmission$", "./internal/query/exec/aggregate"], required=(
        "--- PASS: TestWideFloatPercentileAdmission/distinct ",
        "--- PASS: TestWideFloatPercentileAdmission/duplicate ",
        "--- PASS: TestWideFloatPercentileAdmission/distinct_spill ",
        "--- PASS: TestWideFloatPercentileAdmission/duplicate_spill ",
        "--- PASS: TestWideFloatPercentileAdmission/distinct_interpolation_spill ",
        "--- PASS: TestWideFloatPercentileAdmission/duplicate_interpolation_spill ",
        "PASS",
    ))
    matches = re.findall(r"wide percentile usage: spill=(true|false) work_peak=(\d+) spill_peak=(\d+) peak_files=(\d+) peak_readers=(\d+)", focused)
    assert len(matches) == 6, matches
    for name, expected_spill, match in zip(("distinct", "duplicate", "distinct spill", "duplicate spill", "distinct interpolation spill", "duplicate interpolation spill"), (False, False, True, True, True, True), matches, strict=True):
        spill, work_peak, spill_peak, files, readers = match
        assert (spill == "true") == expected_spill
        measured = (int(spill_peak) > 0, int(files) > 0, int(readers) > 0)
        assert all(value == expected_spill for value in measured), (name, measured)
        records.append({"name": name, "spill": expected_spill, "work_peak": int(work_peak), "spill_peak": int(spill_peak), "peak_files": int(files), "peak_readers": int(readers)})
    print("WIDE_INTERPOLATION_MEASUREMENTS " + json.dumps(records, sort_keys=True), flush=True)

    mutation_path = source / "internal/query/exec/aggregate/ordered_set.go"
    original_ordered_set = mutation_path.read_bytes()
    assert sha(original_ordered_set) == string(mapping(manifest["mutation"])["original_sha256"])
    original_line = b"\treturn lower, upper, position - float64(lower)\n"
    assert original_ordered_set.count(original_line) == 1
    mutated_ordered_set = original_ordered_set.replace(original_line, b"\treturn lower, upper, 0\n")
    assert sha(mutated_ordered_set) == string(mapping(manifest["mutation"])["mutated_sha256"])
    try:
        mutation_path.write_bytes(mutated_ordered_set)
        mutant_hashes = dict(candidate_hashes)
        mutant_hashes["internal/query/exec/aggregate/ordered_set.go"] = sha(mutated_ordered_set)
        identity("mutation-before-tests", mutant_hashes)
        run("mutation-old-exact-rank-spill-controls", ["go", "test", "-count=1", "-v", "-run", "^TestWideFloatPercentileAdmission$/(distinct_spill|duplicate_spill)$", "./internal/query/exec/aggregate"], required=(
            "--- PASS: TestWideFloatPercentileAdmission/distinct_spill ",
            "--- PASS: TestWideFloatPercentileAdmission/duplicate_spill ",
            "PASS",
        ))
        run("mutation-new-interpolation-spill-red", ["go", "test", "-count=1", "-v", "-run", "^TestWideFloatPercentileAdmission$/(distinct_interpolation_spill|duplicate_interpolation_spill)$", "./internal/query/exec/aggregate"], expected=1, required=(
            "--- FAIL: TestWideFloatPercentileAdmission/distinct_interpolation_spill ",
            "--- FAIL: TestWideFloatPercentileAdmission/duplicate_interpolation_spill ",
            "want 0.0625",
            "want 64.0625",
            "FAIL",
        ))
        identity("mutation-after-tests", mutant_hashes)
    finally:
        mutation_path.write_bytes(original_ordered_set)
        assert sha(mutation_path.read_bytes()) == string(mapping(manifest["mutation"])["original_sha256"])
        identity("candidate-after-mutation-restoration", candidate_hashes)
    print("WIDE_INTERPOLATION_MUTATION_RESTORED", flush=True)
    run("retained-admission-and-cleanup-controls", ["go", "test", "-count=1", "-v", "-run", "^(TestPercentileAdmission|TestOrderedSpill|TestOutputBudgetFailureClosesInput|TestSpillFailuresReleaseAllResources|TestCancellationReleasesOrderedState)", "./internal/query/exec/aggregate"], required=("PASS",))
    run("candidate-build-cgo-zero", ["go", "build", "./..."])
    run("modules", ["go", "mod", "download"])
    run("vet-generated-baseline-only", ["go", "vet", "./..."], vet_baseline=True)
    run("licenses", ["go", "run", "./internal/tools/licensecheck"])
    run("full-short-suite", ["go", "test", "-short", "-count=1", "-timeout", "20m", "./..."])
    run("required-race-suite", ["go", "test", "-race", "-count=1", "-timeout", "30m", "./internal/dataplane/...", "./internal/controlplane/...", "./clock/...", "./pgwire/...", "./pgx/...", "./internal/query/session/...", "."], extra_environment={"CGO_ENABLED": "1"})
    run("changed-package-race", ["go", "test", "-race", "-count=1", "./internal/query/exec/aggregate"], extra_environment={"CGO_ENABLED": "1"})
    run("generate", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
    run("docgen", ["go", "run", "./internal/tools/docgen"])
    run("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
    identity("candidate-after-generation", candidate_hashes)
    run("final-whitespace", ["git", "diff", "--cached", "--check"], extra_environment={"GIT_INDEX_FILE": str(output / "candidate.git-index")})
    identity("candidate-final", candidate_hashes)
    status = "Test-only candidate passed all six exact 128-call result/evaluation cases with measured real spill. The no-interpolation mutant passed both original exact-rank spill controls and failed both new fractional-rank spill cases, then exact production bytes were restored before required build/vet/license/full short/race/generation gates. All production blobs remain unchanged."
finally:
    subprocess.run(["git", "restore", "--worktree", "--", "."], cwd=source, check=True)
    identity("final-original")
    restored = True
    report = {"schema": 1, "status": status, "manifest": manifest, "results": results, "measurements": records, "candidate_tree": candidate_tree, "candidate_index_sha256": candidate_index_sha256, "candidate_verified_blobs": len(candidate_hashes), "candidate_files": [{key: value for key, value in record.items() if key != "content"} for record in candidate_files], "source_restored": restored}
    write_json(output / "results.json", report)
    print("WIDE_INTERPOLATION_FINAL_REPORT " + json.dumps(report, sort_keys=True), flush=True)

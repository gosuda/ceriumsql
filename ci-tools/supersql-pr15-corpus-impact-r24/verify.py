from __future__ import annotations

import difflib
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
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
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


workspace = Path.cwd()
proof_root = workspace / "proof"
proof = proof_root / "ci-tools/supersql-pr15-corpus-impact-r24"
source = workspace / "source"
label = sys.argv[1]
manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
spec = mapping(mapping(manifest["sources"])[label])
output = Path(os.environ["RUNNER_TEMP"]) / ("supersql-pr15-corpus-impact-r24-" + label)
output.mkdir(exist_ok=False)
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
results: list[dict[str, object]] = []
failures: list[str] = []


def git(*arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, env=environment, text=True).strip()


def identity() -> dict[str, object]:
    actual = {"head": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}")}
    assert actual == {"head": string(spec["head"]), "tree": string(spec["tree"])}, actual
    assert git("status", "--porcelain") == ""
    hashes = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert len(hashes) == 231 and hashes == mapping(manifest["baseline_sha256"])
    return {"label": label, **actual, "baseline_count": len(hashes)}


def run(name: str, command: list[str], updates: dict[str, str] | None = None, timeout: int = 1200) -> subprocess.CompletedProcess[bytes]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    process: subprocess.Popen[bytes] = subprocess.Popen(
        command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True,
    )
    timed_out = False
    try:
        captured, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        captured, _ = process.communicate()
    code = 124 if timed_out else process.returncode
    result = subprocess.CompletedProcess(command, code, captured)
    record: dict[str, object] = {"name": name, "command": command, "raw_exit": code, "seconds": time.monotonic() - started, "log_sha256": sha(captured), "timed_out": timed_out}
    results.append(record)
    if code != 0:
        failures.append(name)
    (output / (name + ".log")).write_bytes(captured)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(captured.decode("utf-8", errors="replace"), end="", flush=True)
    print("CORPUS_COMMAND_RESULT " + json.dumps(record, sort_keys=True), flush=True)
    return result


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
print("SOURCE_IDENTITY " + json.dumps(identity(), sort_keys=True), flush=True)
selected = [string(value) for value in sequence(manifest["selected_files"])]
assert len(selected) == 32 and len(set(selected)) == 32
saved = {name: (source / ("testdata/postgres184/baseline/" + name + ".txt")).read_bytes() for name in selected}
observed: dict[str, object] = {}
original_harness = (source / "regression_test.go").read_bytes()
trace_file = source / "pr15_attribution_trace_test.go"
instrumentation: dict[str, object] = {}
try:
    assert not trace_file.exists()
    trace_file.write_bytes((proof / "attribution_trace_test.go.txt").read_bytes())
    before = b"\t\t\toutcome, state, err := runRegressionStatement(t, database, scope, statement, unsupported)\n"
    after = b"\t\t\toutcome = mapCascadeToDependent(outcome, state, broken)\n"
    assert original_harness.count(before) == 1 and original_harness.count(after) == 1
    instrumented = original_harness.replace(before, b"\t\t\tpr15TraceRoleACL(t, database, name, statement, \"before\")\n" + before)
    instrumented = instrumented.replace(after, after + b"\t\t\tpr15TraceAttribution(t, name, statement, outcome, state, err)\n\t\t\tpr15TraceRoleACL(t, database, name, statement, \"after\")\n")
    (source / "regression_test.go").write_bytes(instrumented)
    git("add", "--", "regression_test.go", trace_file.name)
    instrumentation = {
        "original_harness_sha256": sha(original_harness), "instrumented_harness_sha256": sha(instrumented),
        "helper_sha256": sha(trace_file.read_bytes()), "instrumented_tree": git("write-tree"),
        "scope": "three diagnostic callbacks in the regression test harness only; all production engine blobs unchanged",
    }
    write_json(output / "instrumentation.json", instrumentation)
    (output / "instrumented-regression-test.go").write_bytes(instrumented)
    (output / "attribution-trace-test.go").write_bytes(trace_file.read_bytes())
    print("TEST_INSTRUMENTATION " + json.dumps(instrumentation, sort_keys=True), flush=True)
    assert run("go-cache-program", ["go", "env", "GOCACHEPROG"], timeout=30).stdout.strip() == b""
    updates = {
        "NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184",
        "SUPERSQL_REGRESS_FILES": ",".join(selected), "SUPERSQL_REGRESS_DUMP": str(output / "diagnostics"),
    }
    result = run("affected-corpus-observation", ["go", "test", "-count=1", "-timeout=18m", "-run", "^TestPostgres18OfficialRegression$", "-v", ".", "-args", "-update"], updates)
    changed = git("diff", "--name-only").splitlines()
    allowed = {"testdata/postgres184/baseline/" + name + ".txt" for name in selected}
    assert set(changed) <= allowed, changed
    completed = [name for name in selected if ("testdata/postgres184/" + name + ": baseline rewritten (").encode() in result.stdout]
    for name in selected:
        path = source / ("testdata/postgres184/baseline/" + name + ".txt")
        before, after = saved[name].decode("utf-8"), path.read_text(encoding="utf-8")
        observed[name] = {
            "completed": name in completed, "saved": before, "observed": after,
            "saved_sha256": sha(saved[name]), "observed_sha256": sha(path.read_bytes()),
            "diff": "".join(difflib.unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True), fromfile="saved/" + name, tofile=label + "/" + name)),
        }
    if len(completed) != len(selected):
        failures.append("incomplete affected files")
    diagnostics: dict[str, object] = {}
    directory = output / "diagnostics"
    if directory.exists():
        for path in sorted(directory.iterdir()):
            data = path.read_bytes()
            diagnostics[path.name] = {"sha256": sha(data), "content": data.decode("utf-8", errors="replace")}
    report = {
        "manifest": manifest, "source": spec, "source_label": label, "results": results, "failures": failures,
        "completed": completed, "files": observed, "diagnostics": diagnostics, "instrumentation": instrumentation,
        "scope": "same32file ordered schedule with combined aggregate and narrow-gset changes; diagnostics-only test callbacks; temporary baseline updates only",
    }
    write_json(output / "observation.json", report)
    print("CORPUS_IMPACT_OBSERVATION " + json.dumps(report, sort_keys=True), flush=True)
finally:
    for name, data in saved.items():
        (source / ("testdata/postgres184/baseline/" + name + ".txt")).write_bytes(data)
    git("restore", "--source=HEAD", "--staged", "--worktree", "--", ".")
    trace_file.unlink(missing_ok=True)
    restored = identity()
    print("SOURCE_RESTORED " + json.dumps(restored, sort_keys=True), flush=True)
    write_json(output / "final-status.json", {"manifest": manifest, "source_restored": restored, "results": results, "failures": failures, "status": "affected-source observation; no baseline row accepted or production source changed"})
raise SystemExit(bool(failures))

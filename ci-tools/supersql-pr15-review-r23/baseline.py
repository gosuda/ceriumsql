from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

source = Path.cwd()
proof_root = source.parent / "proof"
proof = proof_root / "ci-tools" / "supersql-pr15-review-r23"
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-review-r23-baseline"
evidence.mkdir(exist_ok=False)
manifest = json.loads((proof / "manifest.json").read_text())
env = dict(os.environ, GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
records = []
failed = []
def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
def record():
    (evidence / "results.json").write_text(json.dumps({"manifest": manifest, "results": records, "failed": failed}, indent=2) + "\n")
def run(name, args, expected=0, stdin=None, timeout=900, required=()):
    started = time.monotonic()
    try:
        result = subprocess.run(args, cwd=source, env=env, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", timeout=timeout, check=False)
        code, output = result.returncode, result.stdout
    except subprocess.TimeoutExpired as error:
        output = error.stdout or b""
        if isinstance(output, bytes): output = output.decode("utf-8", errors="replace")
        code, output = 124, output + "\nOWNED COMMAND TIMEOUT\n"
    elapsed = time.monotonic() - started
    accepted = code == expected and all(marker in output for marker in required)
    (evidence / (name + ".log")).write_text(output)
    entry = {"name": name, "command": args, "raw_exit": code, "expected_exit": expected, "accepted": accepted, "seconds": elapsed, "log_sha256": hashlib.sha256(output.encode()).hexdigest()}
    records.append(entry)
    if not accepted: failed.append(name)
    record()
    print("BASELINE_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    print(output[-32000:], flush=True)
    return code, output
def identity():
    got = {key: subprocess.check_output(["git", "rev-parse", expression], text=True, cwd=source).strip() for key, expression in [("head", "HEAD"), ("tree", "HEAD^{tree}")]}
    assert got == {"head": manifest["head"], "tree": manifest["tree"]}, got
    assert subprocess.check_output(["git", "status", "--porcelain"], text=True, cwd=source) == ""
    print("SOURCE_IDENTITY " + json.dumps(got, sort_keys=True), flush=True)
    return got

for path, expected in manifest["proof_sha256"].items():
    assert sha(proof_root / path) == expected, path
identity()
assert run("go-cache-program", ["go", "env", "GOCACHEPROG"])[1].strip() == ""
run("go-version", ["go", "version"])
run("create-native-oracle-database", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "createdb", "-U", "postgres", "pr15_review_oracle"])
env["SUPERSQL_PG184_DSN"] = "postgres://postgres:pw@localhost:5432/pr15_review_oracle?sslmode=disable"
run("postgres-18.4-psql-oracle", ["docker", "exec", "-i", os.environ["PG_ORACLE_CONTAINER"], "psql", "-X", "-U", "postgres", "-d", "pr15_review_oracle", "-At", "-v", "ON_ERROR_STOP=1"], stdin=(proof / "oracle.sql").read_text(), required=("VERSION|180004", "GSET_COMMIT 00000", "GSET_IDLE|t", "GSET_INSERT|7", "FIRST_ROW_ERROR 22012", "FAILED_CURSOR 55000", "HEALTHY_CURSOR 00000"))
baselines = sorted((source / "testdata/postgres184/baseline").glob("*.txt"))
baseline_before = {path.relative_to(source).as_posix(): sha(path) for path in baselines}
schedule = []
for line in (source / "testdata/postgres184/parallel_schedule").read_text().splitlines():
    if line.startswith("test:"): schedule.extend(line.split()[1:])
assert len(baselines) == 230 and len(schedule) == 231
pr_names = manifest["bounded_pr_corpus"]
assert len(pr_names) == 29 and len(set(pr_names)) == 29
assert set(pr_names) <= {path.stem for path in baselines} and set(pr_names) <= set(schedule)
selection = {"existing_glob_count": len(baselines), "scheduled_count": len(schedule), "existing_glob": [path.stem for path in baselines], "bounded_pr_corpus_count": len(pr_names), "bounded_pr_corpus": pr_names, "baseline_sha256": baseline_before}
(evidence / "selection.json").write_text(json.dumps(selection, indent=2) + "\n")
print("CORPUS_SELECTION " + json.dumps(selection, sort_keys=True), flush=True)
overlay = source / "pr15_review_witness_test.go"
assert not overlay.exists()
try:
    overlay.write_bytes((proof / "witness_test.go.txt").read_bytes())
    run("format-frozen-witness", ["gofmt", "-w", str(overlay)])
    witness = overlay.read_bytes()
    (evidence / "frozen-witness_test.go").write_bytes(witness)
    print("FROZEN_WITNESS " + json.dumps({"path": overlay.name, "sha256": hashlib.sha256(witness).hexdigest(), "content": witness.decode()}), flush=True)
    binary = evidence / "witness.test"
    compiled, _ = run("compile-frozen-witnesses", ["go", "test", "-c", "-o", str(binary), "."])
    if compiled == 0:
        run("jsonpath-current-versus-postgres", [str(binary), "-test.run=^TestPR15ReviewJSONPathTimezoneDifferential$", "-test.v", "-test.timeout=5m"], expected=1, required=("PR15_NATIVE_VERSION 180004", "JSONPATH_DIFF", "PR15_DIFFERENTIAL_RECORD"))
        run("cursor-current-versus-postgres", [str(binary), "-test.run=^TestPR15ReviewCursorOracle$", "-test.v", "-test.timeout=5m"], required=("PR15_NATIVE_VERSION 180004", "cursor/failed-refetch", "PASS"))
        run("splitter-standalone-transaction-boundary", [str(binary), "-test.run=^TestPR15ReviewSplitterKeepsStatementsAfterPsql$", "-test.v", "-test.timeout=5m"], expected=1, required=("standalone transaction",))
        run("existing-stale-cursor-proof", [str(binary), "-test.run=^TestCursorEvaluatesRowErrors$", "-test.v", "-test.timeout=5m"], expected=1, required=('want 22012', '"55000"'))
finally:
    overlay.unlink(missing_ok=True)
    assert baseline_before == {path.relative_to(source).as_posix(): sha(path) for path in baselines}
    identity()
    record()
print("PRIVATE_BASELINE_COMPLETE " + json.dumps({"head": manifest["head"], "tree": manifest["tree"], "results": records, "failed": failed}, sort_keys=True), flush=True)
raise SystemExit(bool(failed))

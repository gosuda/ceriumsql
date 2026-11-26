#!/usr/bin/env python3
"""Retain exact main/candidate evidence for the five corpus outcome changes."""
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = Path(sys.argv[1]).resolve()
MANIFEST = json.loads((HERE / "manifest.json").read_text())
OUT = Path(os.environ["RUNNER_TEMP"]) / "private-operator-ratchet-triage"
OUT.mkdir(parents=True, exist_ok=True)
ENV = os.environ.copy()
ENV.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
RESULTS = []
def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()
def save():
    (OUT / "results.json").write_text(json.dumps({"manifest": MANIFEST, "producer": os.environ["GITHUB_SHA"], "results": RESULTS}, indent=2) + "\n")
def text(args, source):
    return subprocess.check_output(args, cwd=source, env=ENV, text=True).strip()
def identity(source, head, tree):
    assert text(["git", "rev-parse", "HEAD"], source) == head
    assert text(["git", "write-tree"], source) == tree
    assert not text(["git", "status", "--porcelain"], source)
    return {"head": head, "tree": tree}
def execute(name, args, source, extra=None, stdin=None):
    env = ENV.copy()
    env.update(extra or {})
    start = time.monotonic()
    result = subprocess.run(args, cwd=source, env=env, input=stdin, text=True, capture_output=True, timeout=900)
    output = result.stdout + result.stderr
    (OUT / (name + ".log")).write_text(output)
    record = {"name": name, "command": args, "environment_overrides": extra or {}, "raw_exit": result.returncode,
              "elapsed_seconds": time.monotonic() - start, "finished_at": now(),
              "log_sha256": hashlib.sha256(output.encode()).hexdigest()}
    RESULTS.append(record)
    save()
    print("TRIAGE_COMMAND " + json.dumps(record), flush=True)
    print(output, flush=True)
    return result.returncode, output
container = os.environ["PG_ORACLE_CONTAINER"]
code, _ = execute("create-owned-oracle", ["docker", "exec", container, "createdb", "-U", "postgres", "operator_ratchet"], ROOT)
assert code == 0
code, oracle = execute("postgres184-owner-oracle", ["docker", "exec", "-i", container, "psql", "-X", "-U", "postgres", "-d", "operator_ratchet", "-At"],
                       ROOT, stdin=(HERE / "oracle.sql").read_text())
assert code == 0
assert "PostgreSQL 18.4" in oracle and "PG_NONOWNER 42501" in oracle and "PG_OWNER 00000" in oracle
for label in ("main", "candidate"):
    source = ROOT / label
    identity(source, MANIFEST[label], MANIFEST[label + "_tree"])
    assert text(["go", "env", "GOCACHEPROG"], source) == ""
    fixture = source / "review_operator_ratchet_test.go"
    assert not fixture.exists()
    fixture.write_bytes((HERE / "operator_test.go.txt").read_bytes())
    try:
        code, _ = execute(label + "-gofmt", ["gofmt", "-w", str(fixture)], source)
        assert code == 0
        fixture_hash = hashlib.sha256(fixture.read_bytes()).hexdigest()
        code, output = execute(label + "-owner-witness",
                              ["go", "test", "-count=1", "-timeout=5m", "-run",
                               "^(TestReviewOperatorCorpusAuthorizationWitness|TestReviewOperatorRealOwnerBoundary|TestPhase4DDLOwnershipOperatorsAggregatesAndCasts)$", "-v", "."], source)
        assert code == 0
        assert output.count("CORPUS_OPERATOR line=") == 11
        assert "TestReviewOperatorRealOwnerBoundary" in output
        RESULTS[-1]["fixture_sha256"] = fixture_hash
    finally:
        fixture.unlink()
        RESULTS.append({"name": label + "-source-restored", "identity": identity(source, MANIFEST[label], MANIFEST[label + "_tree"])})
        save()
    code, output = execute(label + "-unchanged-alter-generic",
                          ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPostgres18OfficialRegression$", "-v", "."],
                          source, {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": "alter_generic"})
    if label == "main":
        assert code == 0
    else:
        assert code == 1
        observed = re.findall(r'baseline "(\d+) (\w+)", observed "(\d+) (\w+)"', output)
        wanted = [(str(item["line"]), item["before"], str(item["line"]), item["after"]) for item in MANIFEST["expected_mismatches"]]
        assert observed == wanted, (observed, wanted)
        assert "5 baseline mismatches" in output
        RESULTS[-1]["accepted_as_expected_red"] = True
        RESULTS[-1]["exact_mismatches"] = observed
    RESULTS.append({"name": label + "-final-identity", "identity": identity(source, MANIFEST[label], MANIFEST[label + "_tree"])})
    save()
print("TRIAGE_COMPLETE " + json.dumps(RESULTS), flush=True)

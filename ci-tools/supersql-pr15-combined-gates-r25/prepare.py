from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
from typing import cast

import yaml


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


def main() -> None:
    source = Path.cwd()
    proof_root = source.parent / "proof"
    proof = proof_root / "ci-tools/supersql-pr15-combined-gates-r25"
    manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
    environment = dict(os.environ)
    environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local")
    evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-combined-gates-r25-identity"
    evidence.mkdir()
    for path, expected in mapping(manifest["proof_sha256"]).items():
        assert hashlib.sha256((proof_root / path).read_bytes()).hexdigest() == string(expected), path
    for expression, key in (("HEAD", "head"), ("HEAD^{tree}", "tree")):
        assert subprocess.check_output(["git", "rev-parse", expression], cwd=source, text=True).strip() == string(manifest[key])
    assert subprocess.check_output(["git", "status", "--porcelain"], cwd=source, text=True) == ""
    parents = [string(value) for value in sequence(manifest["parents"])]
    assert subprocess.check_output(["git", "show", "-s", "--format=%P", "HEAD"], cwd=source, text=True).strip().split() == parents
    reconstructed = subprocess.check_output(["git", "merge-tree", "--write-tree", *parents], cwd=source, text=True).strip()
    assert reconstructed == string(manifest["tree"]), reconstructed
    for ancestor in (string(manifest["maintained"]), string(manifest["main"]), string(manifest["base"])):
        subprocess.run(["git", "merge-base", "--is-ancestor", ancestor, "HEAD"], cwd=source, check=True)
    for path in ("internal/query/bind/object_declaration.go", "internal/query/session/object_ddl.go"):
        original = subprocess.check_output(["git", "show", string(manifest["base"]) + ":" + path], cwd=source)
        assert (source / path).read_bytes() == original, "Held-out REFRESH source changed: " + path
    for group in ("maintenance_paths", "aggregate_paths"):
        expected = mapping(manifest[group])
        for path, digest in expected.items():
            assert hashlib.sha256((source / path).read_bytes()).hexdigest() == string(digest), path
    assert subprocess.check_output(["go", "env", "GOCACHEPROG"], cwd=source, env=environment, text=True).strip() == ""
    for path, expected in mapping(manifest["source_sha256"]).items():
        assert hashlib.sha256((source / path).read_bytes()).hexdigest() == string(expected), path
    baseline = {path.relative_to(source).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest() for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert len(baseline) == 231 and baseline == mapping(manifest["baseline_sha256"])
    inventory: dict[str, str] = {}
    raw = subprocess.check_output(["git", "ls-tree", "-r", "-z", "HEAD"], cwd=source)
    for entry in raw.split(b"\0"):
        if not entry:
            continue
        metadata, name = entry.split(b"\t", 1)
        path = name.decode("utf-8")
        if not path.startswith("testdata/postgres184/baseline/"):
            inventory[path] = metadata.decode("ascii")
    (evidence / "nonbaseline-source-inventory.json").write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")
    for path in (".github/workflows/ci.yml", ".github/workflows/postgres-regression.yml"):
        workflow = mapping(yaml.load((source / path).read_text(encoding="utf-8"), Loader=yaml.BaseLoader))
        jobs = mapping(workflow["jobs"])
        assert all(mapping(job)["runs-on"] == "depot-ubuntu-24.04-4" for job in jobs.values())
    identity = {"head": manifest["head"], "tree": manifest["tree"], "baseline_count": len(baseline), "nonbaseline_count": len(inventory), "nonbaseline_inventory_sha256": hashlib.sha256((evidence / "nonbaseline-source-inventory.json").read_bytes()).hexdigest()}
    (evidence / "identity.json").write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
    print("EXACT_COMBINED_SOURCE " + json.dumps(identity, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()

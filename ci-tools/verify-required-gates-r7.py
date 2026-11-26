from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from zipfile import ZipFile

CANDIDATE = "b541282844743cba3a0c09ea4b99bf44847d9ea7"
CANDIDATE_TREE = "7ad070d5d0742968a83a9333d3f7d9349746a9d8"
BASE = "75e68728e6f2ae0a0c0304cd4552a567614ea31b"
BASE_TREE = "4846808235a4cb7a678bf9a2edbd08610a800f87"
ARTIFACT_SHA = "3c11d93fe222352e8093762536579cf3126469c79e6d89890567a1d7bf3db8d8"


def main() -> int:
    source, baseline, output, artifact = (Path(argument).resolve() for argument in sys.argv[1:])
    output.mkdir(parents=True, exist_ok=False)
    assert hashlib.sha256(artifact.read_bytes()).hexdigest() == ARTIFACT_SHA
    with ZipFile(artifact) as archive:
        prior = json.loads(archive.read("results.json"))
    assert prior["identity"]["head"] == CANDIDATE
    assert prior["identity"]["tree"] == CANDIDATE_TREE
    prior_failed = [item for item in prior["results"] if not item["accepted"]]
    assert {item["name"] for item in prior_failed} == {"short-tests", "whitespace"}
    assert prior["aggregate_controls"] == 13 and prior["normal_job_count"] == 7 and prior["manual_corpus_only"]
    for relative, expected in prior["identity"]["workflows"].items():
        assert hashlib.sha256((source / relative).read_bytes()).hexdigest() == expected
    for directory, head, tree in ((source, CANDIDATE, CANDIDATE_TREE), (baseline, BASE, BASE_TREE)):
        assert subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=directory, text=True).strip() == head
        assert subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=directory, text=True).strip() == tree
    changed = subprocess.check_output(["git", "diff", "--name-only", BASE, "HEAD"], cwd=source, text=True).splitlines()
    assert changed == [".github/workflows/ci.yml", ".github/workflows/postgres-regression.yml"], changed
    print(f"IDENTITY candidate={CANDIDATE} tree={CANDIDATE_TREE} base={BASE} base_tree={BASE_TREE}", flush=True)
    print(f"VERIFIED_PREVIOUS_ARTIFACT id=15110436274 sha256={ARTIFACT_SHA}", flush=True)
    print(f"PRIOR_FAILURES {json.dumps(prior_failed, sort_keys=True)}", flush=True)
    print(f"SOURCE_DIFF {json.dumps(changed)}", flush=True)
    results: list[dict[str, object]] = []
    environment = dict(os.environ)
    environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")

    def run(name: str, directory: Path, arguments: list[str]) -> int:
        print(f"COMMAND {name}: {json.dumps(arguments)}", flush=True)
        result = subprocess.run(
            arguments, cwd=directory, env=environment, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
            check=False, timeout=1800,
        )
        (output / f"{name}.log").write_text(result.stdout, encoding="utf-8")
        print(result.stdout, end="", flush=True)
        print(f"EXIT {name} {result.returncode}", flush=True)
        results.append({"name": name, "raw_exit": result.returncode})
        return result.returncode

    run("baseline-full-short", baseline, ["go", "test", "-short", "-count=1", "./..."])
    run("baseline-pool-repeat", baseline, ["go", "test", "-short", "-count=10", "-run", "^TestConcurrentPgxPool$", "./pgwire"])
    focused = run("candidate-pool-repeat", source, ["go", "test", "-short", "-count=10", "-run", "^TestConcurrentPgxPool$", "./pgwire"])
    short = run("candidate-full-short", source, ["go", "test", "-short", "-count=1", "./..."])
    whitespace = run("committed-whitespace", source, ["git", "diff", "--check", BASE, "HEAD"])
    clean = run("source-unchanged", source, ["git", "diff", "--exit-code"])
    report = {
        "candidate": CANDIDATE, "candidate_tree": CANDIDATE_TREE,
        "base": BASE, "base_tree": BASE_TREE,
        "prior_artifact": {"id": 15110436274, "sha256": ARTIFACT_SHA},
        "prior_results": prior, "current_results": results,
        "retained_passes": [item for item in prior["results"] if item["accepted"]],
    }
    (output / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"BASELINE_COMPARISON_RESULT {json.dumps(report, sort_keys=True)}", flush=True)
    return int(any(code != 0 for code in (focused, short, whitespace, clean)))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())

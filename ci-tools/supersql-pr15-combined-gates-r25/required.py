from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import cast

import yaml

EXPECTED_HEAD = "a2d7904f975b79b7cef54c11db79f964169ae300"
EXPECTED_TREE = "7f7c31c1ed36fba7086472e3809dc8971f8c2d14"


@dataclasses.dataclass(frozen=True)
class Outcome:
    name: str
    raw_exit: int
    accepted: bool
    detail: str


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TypeError(f"expected string-key mapping, got {type(value).__name__}")
    return cast(dict[str, object], value)


def sequence(value: object) -> list[object]:
    if not isinstance(value, list):
        raise TypeError(f"expected list, got {type(value).__name__}")
    return cast(list[object], value)


def string(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"expected string, got {type(value).__name__}")
    return value


def main() -> int:
    if len(sys.argv) != 3:
        raise ValueError("usage: required.py SOURCE OUTPUT")
    source, output = (Path(argument).resolve() for argument in sys.argv[1:])
    output.mkdir(parents=True, exist_ok=False)
    base_env = dict(os.environ)
    base_env.update(
        GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local",
        GOMAXPROCS="4", GOFLAGS="-p=4",
    )
    base_env["SUPERSQL_PG184_DSN"] = "host=localhost port=5432 user=postgres dbname=postgres password=" + os.environ["PGPASSWORD"] + " sslmode=disable"
    outcomes: list[Outcome] = []
    timings: list[dict[str, object]] = []

    def execute(
        name: str, command: list[str], updates: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        environment = base_env | (updates or {})
        print(f"COMMAND {name}: {json.dumps(command)}", flush=True)
        started = time.monotonic()
        try:
            result = subprocess.run(
                command, cwd=source, env=environment, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                errors="replace", check=False, timeout=2700,
            )
        except subprocess.TimeoutExpired as error:
            captured = error.stdout or b""
            captured_text = captured.decode("utf-8", errors="replace") if isinstance(captured, bytes) else captured
            result = subprocess.CompletedProcess(command, 124, f"{captured_text}\nCOMMAND TIMEOUT after 2700 seconds\n")
        elapsed = time.monotonic() - started
        timings.append({"name": name, "seconds": elapsed, "raw_exit": result.returncode, "command": command})
        (output / "timings.json").write_text(json.dumps(timings, indent=2) + "\n", encoding="utf-8")
        print(f"COMMAND_SECONDS {name} {elapsed:.6f}", flush=True)
        (output / f"{name}.log").write_text(result.stdout, encoding="utf-8")
        print(result.stdout, end="", flush=True)
        print(f"EXIT {name} {result.returncode}", flush=True)
        return result

    def gate(name: str, command: list[str], updates: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        result = execute(name, command, updates)
        outcomes.append(Outcome(name, result.returncode, result.returncode == 0, "exact command"))
        (output / "partial-results.json").write_text(json.dumps([dataclasses.asdict(outcome) for outcome in outcomes], indent=2) + "\n", encoding="utf-8")
        return result

    identity = {
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip(),
        "tree": subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=source, text=True).strip(),
        "workflows": {
            path: hashlib.sha256((source / path).read_bytes()).hexdigest()
            for path in (".github/workflows/ci.yml", ".github/workflows/postgres-regression.yml")
        },
    }
    assert identity["head"] == EXPECTED_HEAD, identity
    assert identity["tree"] == EXPECTED_TREE, identity
    print(f"SOURCE_IDENTITY {json.dumps(identity, sort_keys=True)}", flush=True)
    (output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n", encoding="utf-8")
    assert execute("cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == ""
    version = gate("postgres-version", ["docker", "exec", os.environ["PG_ORACLE_CONTAINER"], "psql", "-X", "-A", "-t", "-U", "postgres", "-c", "SHOW server_version_num"])
    assert version.stdout.strip() == "180004", version.stdout
    gate("go-version", ["go", "version"])
    gate("build-cgo-disabled", ["go", "build", "./..."], {"CGO_ENABLED": "0"})
    gate("mod-download", ["go", "mod", "download"])

    vet = execute("vet-raw", ["go", "vet", "./..."])
    diagnostics = [
        line for line in vet.stdout.splitlines()
        if line and not line.startswith("# ") and not line.startswith("go: downloading ")
    ]
    accepted_scanner = bool(diagnostics) and all(
        re.fullmatch(r"(?:[^\n]+[/\\])?scan\.rl:\d+(?::\d+)?: unreachable code", line)
        for line in diagnostics
    )
    vet_accepted = vet.returncode == 0 or (vet.returncode == 1 and accepted_scanner)
    outcomes.append(Outcome(
        "vet", vet.returncode, vet_accepted,
        "only generated scan.rl unreachable-code diagnostics accepted" if vet.returncode else "no diagnostics",
    ))
    print(f"VET_DECISION raw_exit={vet.returncode} accepted={vet_accepted} diagnostic_count={len(diagnostics)}", flush=True)
    gate("licensecheck", ["go", "run", "./internal/tools/licensecheck"])
    gate("short-tests", ["go", "test", "-short", "-count=1", "./..."])
    gate("race-tests", [
        "go", "test", "-race", "-count=1",
        "./internal/dataplane/...", "./internal/controlplane/...",
        "./clock/...", "./pgwire/...", "./pgx/...", "./internal/query/session/...", ".",
    ], {"CGO_ENABLED": "1"})
    gate("full-tests", ["go", "test", "-count=1", "./..."])
    gate("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
    gate("regenerate-docs", ["go", "run", "./internal/tools/docgen"])
    gate("generated-files", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
    gate("source-unchanged", ["git", "diff", "--exit-code"])
    gate("whitespace", ["git", "diff", "--check", "43ddc7f6d60db6f2f53aee6d11d5b03e1eba280d"])
    changed = subprocess.check_output(["git", "diff", "--name-only"], cwd=source, text=True).splitlines()
    generated = {path: (source / path).read_text(encoding="utf-8") for path in changed if path.startswith("docs/") and path.endswith(".md")}
    (output / "generated-source.json").write_text(json.dumps(generated, indent=2) + "\n", encoding="utf-8")

    ci = mapping(yaml.load((source / ".github/workflows/ci.yml").read_text(), Loader=yaml.BaseLoader))
    corpus = mapping(yaml.load((source / ".github/workflows/postgres-regression.yml").read_text(), Loader=yaml.BaseLoader))
    jobs = mapping(ci["jobs"])
    expected_jobs = {"build-vet", "race", "govulncheck", "test-full", "fuzz-smoke", "pg184-differential", "pg184-verdict"}
    assert set(jobs) == expected_jobs, set(jobs)
    assert set(mapping(ci["on"])) == {"push", "pull_request"}
    assert set(mapping(corpus["on"])) == {"workflow_dispatch"}
    assert all(mapping(job)["runs-on"] == "depot-ubuntu-24.04-4" for job in jobs.values())
    corpus_jobs = mapping(corpus["jobs"])
    assert set(corpus_jobs) == {"regression"}
    regression = mapping(corpus_jobs["regression"])
    assert regression["runs-on"] == "depot-ubuntu-24.04-4"
    assert regression["timeout-minutes"] == "360"
    assert "services" not in regression
    corpus_step = mapping(sequence(regression["steps"])[-1])
    assert mapping(corpus_step["env"]) == {"SUPERSQL_REGRESS_CORPORA": "postgres184"}
    assert string(corpus_step["run"]) == "NEOSEPIA_POSTGRES_REGRESS=1 go test -count=1 -timeout 0 -run '^TestPostgres18OfficialRegression$' -v ."
    assert "SUPERSQL_REGRESS_FILES" not in (source / ".github/workflows/postgres-regression.yml").read_text()
    race_step = mapping(sequence(mapping(jobs["race"])["steps"])[-1])
    assert string(race_step["run"]) == "go test -race -count=1 ./internal/dataplane/... ./internal/controlplane/... ./clock/... ./pgwire/... ./pgx/... ./internal/query/session/... ."
    full_test_steps = sequence(mapping(jobs["test-full"])["steps"])
    baseline_step = mapping(full_test_steps[-1])
    assert baseline_step["name"] == "Check bounded PostgreSQL 18.4 PR baselines"
    baseline_env = {key: string(value) for key, value in mapping(baseline_step["env"]).items()}
    assert baseline_env == {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184"}
    baseline_script = string(baseline_step["run"])
    assert "-update" not in baseline_script and "baseline/*.txt" not in baseline_script
    assert "TestPostgres18OfficialRegression" in baseline_script
    manifest_path = source / "testdata/postgres184/pr_baselines.txt"
    assert hashlib.sha256(manifest_path.read_bytes()).hexdigest() == "4e35586800832b8473cfbe4971ffd009af483dec7ee831161c3e61573c003733"
    selected = manifest_path.read_text().splitlines()
    assert len(selected) == 29 and len(set(selected)) == 29
    assert "sha256sum --check --status" in baseline_script
    available = list((source / "testdata/postgres184/baseline").glob("*.txt"))
    assert len(available) == 231
    print("EXACT_PR_CORPUS " + json.dumps({"selected_count": len(selected), "available_baselines": len(available), "selected": selected}), flush=True)
    # Corpus equality remains mandatory in the separate final corpus proof.
    pending_corpus_gates = ["same-run actual-selected-29", "affected manual corpus attribution"]
    aggregate = mapping(jobs["pg184-verdict"])
    dependencies = ("build-vet", "race", "test-full", "pg184-differential")
    assert set(sequence(aggregate["needs"])) == set(dependencies)
    assert aggregate["name"] == "postgres 18.4 differential + regression"
    assert aggregate["if"] == "always()"
    aggregate_script = string(mapping(sequence(aggregate["steps"])[0])["run"])
    expressions = {
        "build-vet": "$" + "{{ needs['build-vet'].result }}",
        "race": "$" + "{{ needs.race.result }}",
        "test-full": "$" + "{{ needs['test-full'].result }}",
        "pg184-differential": "$" + "{{ needs['pg184-differential'].result }}",
    }
    scenarios: list[tuple[str, dict[str, str], bool]] = [
        ("all-success", {name: "success" for name in dependencies}, True),
    ]
    for dependency in dependencies:
        for status in ("failure", "cancelled", "skipped"):
            statuses = {name: "success" for name in dependencies}
            statuses[dependency] = status
            scenarios.append((f"{dependency}-{status}", statuses, False))
    for name, statuses, expected_success in scenarios:
        script = aggregate_script
        for dependency, expression in expressions.items():
            assert expression in script, expression
            script = script.replace(expression, statuses[dependency])
        assert "$" + "{{" not in script
        result = execute(f"aggregate-{name}", ["bash", "-euo", "pipefail", "-c", script])
        outcomes.append(Outcome(
            f"aggregate-{name}", result.returncode,
            (result.returncode == 0) == expected_success,
            "actual aggregate shell with substituted GitHub result enums",
        ))
    config = output / "actionlint.yml"
    config.write_text("self-hosted-runner:\n  labels:\n    - depot-ubuntu-24.04-4\n", encoding="utf-8")
    if shutil.which("shellcheck") is None:
        raise FileNotFoundError("ShellCheck must be installed for workflow validation")
    gate("actionlint", ["actionlint", "-color", "-config-file", str(config),
                        ".github/workflows/ci.yml", ".github/workflows/postgres-regression.yml"])
    differential = mapping(jobs["pg184-differential"])
    differential_env = {key: string(value) for key, value in mapping(differential["env"]).items()}
    assert differential_env == {"PGPASSWORD": "pw"}
    differential_step = mapping(sequence(differential["steps"])[-1])
    assert differential_step["name"] == "Differential gate"
    differential_script = string(differential_step["run"])
    assert "export SUPERSQL_PG184_DSN=" in differential_script and "***" not in differential_script
    assert "go test -count=1 -timeout 0 -run '^TestPG184Differential$' -v ." in differential_script
    gate("pg184-differential", ["bash", "-euo", "pipefail", "-c", differential_script], differential_env)
    tools_dir = output / "bin"
    tools_dir.mkdir()
    installed = gate("install-govulncheck", ["go", "install", "golang.org/x/vuln/cmd/govulncheck@v1.7.0"], {"GOBIN": str(tools_dir)})
    if installed.returncode == 0:
        gate("govulncheck", [str(tools_dir / "govulncheck"), "./..."])
    for target, package in (
        ("FuzzEncodedBatchFraming", "./internal/dataplane/storage"),
        ("FuzzDecodeMutation", "./internal/dataplane/storage"),
        ("FuzzReverseMVCCVisibility", "./internal/dataplane/storage/neosepia"),
        ("FuzzPAXColumnDecoding", "./internal/dataplane/storage/neosepia"),
    ):
        gate("fuzz-" + target, ["go", "test", "-run", "^$", "-fuzz", "^" + target + "$", "-fuzztime", "30s", package])
    gate("final-source-unchanged", ["git", "diff", "--exit-code"])
    gate("final-source-clean", ["bash", "-euo", "pipefail", "-c", 'test -z "$(git status --porcelain)"'])
    report = {
        "identity": identity,
        "normal_job_count": len(jobs),
        "manual_corpus_only": True,
        "aggregate_controls": len(scenarios),
        "selected_corpus_files": selected,
        "selected_corpus_count": len(selected),
        "available_baseline_count": len(available),
        "pending_corpus_gates": pending_corpus_gates,
        "overall_pr_ready": False,
        "scope": "All prescribed source gates and ordinary CI semantics on the exact combined candidate. The same-run corpus step records the unchanged selected29 shell and paired affected-corpus attribution. The REFRESH delegation gap remains unresolved; no blanket finding-resolution claim.",
        "timings": timings,
        "results": [dataclasses.asdict(outcome) for outcome in outcomes],
    }
    (output / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"REQUIRED_GATE_RESULT {json.dumps(report, sort_keys=True)}", flush=True)
    return int(any(not outcome.accepted for outcome in outcomes))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())

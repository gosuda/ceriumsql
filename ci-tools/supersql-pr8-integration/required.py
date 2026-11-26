from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import shlex
import subprocess
import sys
from typing import cast

import yaml

EXPECTED_HEAD = "383083aa576949343562207bc2c1f04f62b979e8"
EXPECTED_TREE = "def514dfb6bc56e8be789a11847e0a803a847695"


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
    outcomes: list[Outcome] = []

    def execute(
        name: str, command: list[str], updates: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        environment = base_env | (updates or {})
        print(f"COMMAND {name}: {json.dumps(command)}", flush=True)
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
    gate("whitespace", ["git", "diff", "--check", "b541282844743cba3a0c09ea4b99bf44847d9ea7"])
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
    build_steps = [mapping(step) for step in sequence(mapping(jobs["build-vet"])["steps"])]
    go_setup = [step for step in build_steps if str(step.get("uses", "")).startswith("actions/setup-go@")]
    assert len(go_setup) == 1 and go_setup[0]["id"] == "go_setup"
    independent_steps = [step for step in build_steps if "run" in step]
    assert len(independent_steps) == 6
    condition = "$" + "{{ !cancelled() && steps.go_setup.outcome == 'success' }}"
    assert all(step.get("if") == condition and "continue-on-error" not in step for step in independent_steps)
    assert independent_steps[0]["run"] == "CGO_ENABLED=0 go build ./..."

    old_ci = mapping(yaml.load(subprocess.check_output(
        ["git", "show", "b541282844743cba3a0c09ea4b99bf44847d9ea7:.github/workflows/ci.yml"],
        cwd=source, text=True,
    ), Loader=yaml.BaseLoader))
    old_jobs = mapping(old_ci["jobs"])
    old_race_step = mapping(sequence(mapping(old_jobs["race"])["steps"])[-1])
    old_race = string(old_race_step["run"])
    current_race = string(race_step["run"])
    coverage_checker = output / "race-coverage.py"
    coverage_checker.write_text(
        "import json, sys\n"
        "actual, required = (set(json.loads(arg)) for arg in sys.argv[1:])\n"
        "missing = sorted(required - actual)\n"
        "print(json.dumps({'missing': missing}))\n"
        "raise SystemExit(int(bool(missing)))\n", encoding="utf-8",
    )
    required_packages = shlex.split(current_race)[4:]
    old_coverage = execute("old-race-coverage", [
        sys.executable, str(coverage_checker), json.dumps(shlex.split(old_race)[4:]),
        json.dumps(required_packages),
    ])
    expected_missing = ["./internal/query/session/...", "./pgwire/..."]
    old_missing = json.loads(old_coverage.stdout)["missing"]
    outcomes.append(Outcome(
        "old-race-coverage", old_coverage.returncode,
        old_coverage.returncode == 1 and old_missing == expected_missing,
        "the published old workflow omits both packages added on current main",
    ))
    gate("current-race-coverage", [
        sys.executable, str(coverage_checker), json.dumps(shlex.split(current_race)[4:]),
        json.dumps(required_packages),
    ])

    fuzz_step = mapping(sequence(mapping(jobs["fuzz-smoke"])["steps"])[-1])
    fuzz_script = string(fuzz_step["run"])
    fuzz_commands = []
    for line in fuzz_script.splitlines():
        if line.startswith("go test "):
            assert line.endswith(" || status=$?")
            fuzz_commands.append(shlex.split(line.removesuffix(" || status=$?")))
    fuzz_targets = [
        "FuzzEncodedBatchFraming", "FuzzDecodeMutation",
        "FuzzReverseMVCCVisibility", "FuzzPAXColumnDecoding",
    ]
    fuzz_packages = [
        "./internal/dataplane/storage", "./internal/dataplane/storage",
        "./internal/dataplane/storage/neosepia", "./internal/dataplane/storage/neosepia",
    ]
    expected_fuzz_commands = [
        ["go", "test", "-run", "^$", "-fuzz", "^" + target + "$", "-fuzztime", "30s", package]
        for target, package in zip(fuzz_targets, fuzz_packages, strict=True)
    ]
    assert fuzz_commands == expected_fuzz_commands
    stub_dir = output / "fuzz-control-bin"
    stub_dir.mkdir()
    stub = stub_dir / "go"
    stub.write_text(
        "#!" + sys.executable + "\n"
        "import json, os, sys\n"
        "with open(os.environ['FUZZ_CONTROL_LOG'], 'a', encoding='utf-8') as out:\n"
        "    out.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "target = sys.argv[sys.argv.index('-fuzz') + 1]\n"
        "raise SystemExit(7 if target == os.environ['FUZZ_CONTROL_FAIL'] else 0)\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    fuzz_controls = [("all-success", "", 0)] + [
        (target, "^" + target + "$", 7) for target in fuzz_targets
    ]
    for name, failure_target, expected_exit in fuzz_controls:
        call_log = output / ("fuzz-control-" + name + "-calls.jsonl")
        controlled = execute("fuzz-control-" + name, ["bash", "-euo", "pipefail", "-c", fuzz_script], {
            "PATH": str(stub_dir) + os.pathsep + base_env["PATH"],
            "FUZZ_CONTROL_LOG": str(call_log),
            "FUZZ_CONTROL_FAIL": failure_target,
        })
        calls = [json.loads(line) for line in call_log.read_text().splitlines()]
        accepted = controlled.returncode == expected_exit and calls == [command[1:] for command in fuzz_commands]
        outcomes.append(Outcome(
            "fuzz-control-" + name, controlled.returncode, accepted,
            "actual workflow shell executes all four targets and preserves a failing final exit",
        ))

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
            result.returncode == (0 if expected_success else 1),
            "actual aggregate shell with substituted GitHub result enums",
        ))
    config = output / "actionlint.yml"
    config.write_text("self-hosted-runner:\n  labels:\n    - depot-ubuntu-24.04-4\n", encoding="utf-8")
    if shutil.which("shellcheck") is None:
        raise FileNotFoundError("ShellCheck must be installed for workflow validation")
    gate("actionlint", ["actionlint", "-color", "-config-file", str(config),
                        ".github/workflows/ci.yml", ".github/workflows/postgres-regression.yml"])
    gate("pg184-differential", ["go", "test", "-count=1", "-timeout=0", "-run", "^TestPG184Differential$", "-v", "."])
    tools_dir = output / "bin"
    tools_dir.mkdir()
    installed = gate("install-govulncheck", ["go", "install", "golang.org/x/vuln/cmd/govulncheck@v1.7.0"], {"GOBIN": str(tools_dir)})
    if installed.returncode == 0:
        gate("govulncheck", [str(tools_dir / "govulncheck"), "./..."])
    for target, command in zip(fuzz_targets, fuzz_commands, strict=True):
        gate("fuzz-" + target, command)
    gate("final-source-unchanged", ["git", "diff", "--exit-code"])
    report = {
        "identity": identity,
        "normal_job_count": len(jobs),
        "manual_corpus_only": True,
        "aggregate_controls": len(scenarios),
        "fuzz_controls": len(fuzz_controls),
        "old_missing_race_packages": old_missing,
        "results": [dataclasses.asdict(outcome) for outcome in outcomes],
    }
    (output / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"PR8_REQUIRED_GATE_RESULT {json.dumps(report, sort_keys=True)}", flush=True)
    return int(any(not outcome.accepted for outcome in outcomes))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())

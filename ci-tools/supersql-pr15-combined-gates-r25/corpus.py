from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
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


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    source = Path.cwd()
    proof = source.parent / "proof/ci-tools/supersql-pr15-combined-gates-r25"
    manifest = mapping(json.loads((proof / "manifest.json").read_text(encoding="utf-8")))
    output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-combined-gates-r25-corpus"
    output.mkdir()
    environment = dict(os.environ)
    environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
    for key in ("NEOSEPIA_POSTGRES_REGRESS", "SUPERSQL_REGRESS_CORPORA", "SUPERSQL_REGRESS_FILES", "SUPERSQL_REGRESS_PREAMBLE", "SUPERSQL_REGRESS_DUMP"):
        environment.pop(key, None)
    results: list[dict[str, object]] = []
    failures: list[str] = []

    def git(root: Path, *arguments: str) -> str:
        return subprocess.check_output(["git", *arguments], cwd=root, text=True).strip()

    def run(name: str, command: list[str], root: Path, updates: dict[str, str] | None = None, timeout: int = 1200) -> subprocess.CompletedProcess[str]:
        started = time.monotonic()
        print("COMMAND " + name + " " + json.dumps(command), flush=True)
        timed_out = False
        try:
            completed = subprocess.run(command, cwd=root, env=environment | (updates or {}), text=True, encoding="utf-8", errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as error:
            captured = error.stdout or b""
            text = captured.decode("utf-8", errors="replace") if isinstance(captured, bytes) else captured
            completed = subprocess.CompletedProcess(command, 124, text + "\nCOMMAND TIMEOUT\n")
            timed_out = True
        elapsed = time.monotonic() - started
        raw = completed.stdout.encode("utf-8")
        (output / (name + ".log")).write_bytes(raw)
        results.append({"name": name, "command": command, "source_head": git(root, "rev-parse", "HEAD"), "seconds": elapsed, "raw_exit": completed.returncode, "timed_out": timed_out, "log_sha256": sha(raw)})
        write_json(output / "partial-results.json", results)
        print(completed.stdout, end="", flush=True)
        print("ACTUAL_EXIT " + name + " " + str(completed.returncode) + " SECONDS " + str(elapsed), flush=True)
        return completed

    def identity(root: Path, expected: str, tree: str | None = None) -> None:
        assert git(root, "rev-parse", "HEAD") == expected
        if tree is not None:
            assert git(root, "rev-parse", "HEAD^{tree}") == tree
        assert git(root, "status", "--porcelain") == ""
        actual = {path.relative_to(root).as_posix(): sha(path.read_bytes()) for path in (root / "testdata/postgres184/baseline").glob("*.txt")}
        assert len(actual) == 231 and actual == mapping(manifest["baseline_sha256"])

    identity(source, string(manifest["head"]), string(manifest["tree"]))
    assert run("go-cache-program", ["go", "env", "GOCACHEPROG"], source).stdout.strip() == ""
    ci = mapping(yaml.load((source / ".github/workflows/ci.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader))
    jobs = mapping(ci["jobs"])
    steps = sequence(mapping(jobs["test-full"])["steps"])
    step = mapping(steps[-1])
    assert step["name"] == "Check bounded PostgreSQL 18.4 PR baselines"
    script = string(step["run"])
    assert "-update" not in script and "baseline/*.txt" not in script
    assert "sha256sum --check --status" in script
    selection = source / "testdata/postgres184/pr_baselines.txt"
    assert sha(selection.read_bytes()) == "4e35586800832b8473cfbe4971ffd009af483dec7ee831161c3e61573c003733"
    selected = selection.read_text().splitlines()
    assert len(selected) == len(set(selected)) == 29 and "errors" not in selected
    updates = {key: string(value) for key, value in mapping(step["env"]).items()}
    assert updates == {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184"}
    selected_result = run("actual-selected-29", ["bash", "-euo", "pipefail", "-c", script], source, updates)
    if selected_result.returncode:
        failures.append("actual-selected-29")
    identity(source, string(manifest["head"]), string(manifest["tree"]))

    original = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-original-context-r25"
    subprocess.run(["git", "worktree", "add", "--detach", str(original), string(manifest["base"])], cwd=source, check=True)
    lane_reports: dict[str, object] = {}
    try:
        for lane, root in (("original", original), ("candidate", source)):
            expected = string(manifest["base"] if lane == "original" else manifest["head"])
            identity(root, expected)
            original_bytes = (root / "regression_test.go").read_bytes()
            text = original_bytes.decode("utf-8")
            declaration = "\t\tvar observed []string\n"
            append = "\t\t\tdump.recordFailure(name, statement, outcome, state, err)\n"
            finish = "\t\tcheckRegressionBaseline(t, corpus, name, statements, observed)\n"
            assert text.count(declaration) == text.count(append) == text.count(finish) == 1
            text = text.replace(declaration, declaration + "\t\tvar reviewRows []map[string]any\n\t\treviewOccurrences := make(map[int]int)\n")
            text = text.replace(append, """\t\t\treviewOccurrences[statement.line]++
\t\t\treviewMessage := ""
\t\t\tif err != nil {
\t\t\t\treviewMessage = err.Error()
\t\t\t}
\t\t\treviewRows = append(reviewRows, map[string]any{
\t\t\t\t"key": fmt.Sprintf("%d#%d", statement.line, reviewOccurrences[statement.line]),
\t\t\t\t"line": statement.line, "index": i, "sql": statement.text, "kind": statement.kind,
\t\t\t\t"bucket": regressionBucketName(outcome), "sqlstate": state, "error": reviewMessage,
\t\t\t\t"expected_error": expected[i],
\t\t\t})
""" + append)
            text = text.replace(finish, """\t\treviewSaved, reviewErr := os.ReadFile(filepath.Join(corpus, "baseline", name+".txt"))
\t\tif reviewErr != nil {
\t\t\tt.Fatal(reviewErr)
\t\t}
\t\treviewData, reviewErr := json.MarshalIndent(map[string]any{
\t\t\t"file": name, "saved": string(reviewSaved), "rows": reviewRows,
\t\t}, "", "  ")
\t\tif reviewErr != nil {
\t\t\tt.Fatal(reviewErr)
\t\t}
\t\tif reviewErr := os.WriteFile(filepath.Join(os.Getenv("SUPERSQL_REVIEW_OBSERVATION"), name+".json"), append(reviewData, '\\n'), 0o644); reviewErr != nil {
\t\t\tt.Fatal(reviewErr)
\t\t}
""" + finish)
            directory = output / lane
            directory.mkdir()
            try:
                (root / "regression_test.go").write_text(text, encoding="utf-8")
                formatted = run(lane + "-format-observer", ["gofmt", "-w", "regression_test.go"], root)
                assert formatted.returncode == 0
                command = ["go", "test", "-count=1", "-timeout=15m", "-run", "^TestPostgres18OfficialRegression$", "-v", "."]
                observation = run(lane + "-affected-corpora", command, root, {
                    "NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184",
                    "SUPERSQL_REGRESS_FILES": "errors,privileges,aggregates", "SUPERSQL_REGRESS_PREAMBLE": "test_setup",
                    "SUPERSQL_REVIEW_OBSERVATION": str(directory),
                })
                assert observation.returncode in (0, 1), observation.returncode
                observed_files = {path.stem: mapping(json.loads(path.read_text(encoding="utf-8"))) for path in directory.glob("*.json")}
                assert set(observed_files) == {"test_setup", "errors", "privileges", "aggregates"}, set(observed_files)
                lane_reports[lane] = {"head": expected, "raw_exit": observation.returncode, "files": observed_files}
            finally:
                (root / "regression_test.go").write_bytes(original_bytes)
                identity(root, expected)
    finally:
        subprocess.run(["git", "worktree", "remove", str(original)], cwd=source, check=True)
    old = mapping(mapping(lane_reports["original"])["files"])
    new = mapping(mapping(lane_reports["candidate"])["files"])
    changed_rows: list[dict[str, object]] = []
    changed_outcomes: list[dict[str, object]] = []
    common_context_rows: list[dict[str, object]] = []
    for name in sorted(new):
        before, after = mapping(old[name]), mapping(new[name])
        assert before["saved"] == after["saved"]
        old_rows, new_rows = sequence(before["rows"]), sequence(after["rows"])
        assert len(old_rows) == len(new_rows)
        occurrences: dict[str, int] = {}
        saved: dict[str, str] = {}
        for raw in string(after["saved"]).splitlines():
            if not raw or raw.startswith("#"):
                continue
            line, bucket = raw.split()
            occurrences[line] = occurrences.get(line, 0) + 1
            saved[line + "#" + str(occurrences[line])] = bucket
        for old_raw, new_raw in zip(old_rows, new_rows, strict=True):
            left, right = mapping(old_raw), mapping(new_raw)
            for field in ("key", "line", "index", "sql", "kind"):
                assert left[field] == right[field], (name, field)
            key = string(right["key"])
            changed_fields = [field for field in ("bucket", "sqlstate", "expected_error") if left[field] != right[field]]
            if changed_fields:
                changed_outcomes.append({"file": name, "key": key, "changed_fields": changed_fields, "saved": saved.get(key), "before": left, "after": right})
            if left["bucket"] != right["bucket"]:
                changed_rows.append({"file": name, "key": key, "saved": saved.get(key), "before": left, "after": right})
            elif saved.get(key) != right["bucket"]:
                common_context_rows.append({"file": name, "key": key, "saved": saved.get(key), "observed": right["bucket"], "sqlstate": right["sqlstate"]})
    identity(source, string(manifest["head"]), string(manifest["tree"]))
    report = {
        "head": manifest["head"], "tree": manifest["tree"], "base": manifest["base"],
        "selected_count": len(selected), "selected_command_raw_exit": selected_result.returncode,
        "observations": lane_reports, "changed_rows": changed_rows, "changed_outcomes": changed_outcomes, "common_context_rows": common_context_rows,
        "results": results, "failures": failures, "all_231_baselines_unchanged": True,
        "source_restored": True, "overall_pr_ready": False,
        "scope": "Actual unchanged 29-file PR shell plus paired integrated-original and candidate observations of errors, privileges and aggregates with the identical test_setup preamble. All baseline assertions stay active; observation failures are recorded as actual exits, not converted into strict corpus success. No baseline mutation.",
    }
    write_json(output / "results.json", report)
    summary = {key: value for key, value in report.items() if key not in ("observations", "common_context_rows")}
    summary["common_context_row_count"] = len(common_context_rows)
    print("R25_COMBINED_CORPUS_RESULT " + json.dumps(summary, sort_keys=True), flush=True)
    return int(bool(failures))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())

from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import zipfile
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


source = Path.cwd()
proof_root = source.parent / "proof"
proof = proof_root / "ci-tools/supersql-pr15-combined-gates-r25"
manifest = mapping(json.loads((proof / "final-manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-final-baseline-r25"
output.mkdir()
environment = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4")
for key in ("NEOSEPIA_POSTGRES_REGRESS", "SUPERSQL_REGRESS_CORPORA", "SUPERSQL_REGRESS_FILES", "SUPERSQL_REGRESS_PREAMBLE", "SUPERSQL_REGRESS_DUMP"):
    environment.pop(key, None)
results: list[dict[str, object]] = []
failures: list[str] = []


def git(*arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, env=environment, text=True).strip()


def run(name: str, command: list[str], updates: dict[str, str] | None = None) -> subprocess.CompletedProcess[bytes]:
    started = time.monotonic()
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    process: subprocess.Popen[bytes] = subprocess.Popen(command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
    timed_out = False
    try:
        captured, _ = process.communicate(timeout=900)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        captured, _ = process.communicate()
    code = 124 if timed_out else process.returncode
    record: dict[str, object] = {"name": name, "command": command, "raw_exit": code, "accepted": code == 0 and not timed_out, "seconds": time.monotonic() - started, "log_sha256": sha(captured), "timed_out": timed_out}
    results.append(record)
    if record["accepted"] is not True:
        failures.append(name)
    (output / (name + ".log")).write_bytes(captured)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(captured.decode("utf-8", errors="replace"), end="", flush=True)
    print("R25_FINAL_COMMAND " + json.dumps(record, sort_keys=True), flush=True)
    return subprocess.CompletedProcess(command, code, captured)


def inventory() -> dict[str, str]:
    result: dict[str, str] = {}
    for entry in subprocess.check_output(["git", "ls-tree", "-r", "-z", "HEAD"], cwd=source).split(b"\0"):
        if entry:
            metadata, name = entry.split(b"\t", 1)
            path = name.decode("utf-8")
            if not path.startswith("testdata/postgres184/baseline/"):
                result[path] = metadata.decode("ascii")
    return result


def identity() -> dict[str, object]:
    actual = {"head": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}")}
    assert actual == {"head": manifest["head"], "tree": manifest["tree"]}
    assert git("status", "--porcelain") == ""
    baselines = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
    assert len(baselines) == 231 and baselines == mapping(manifest["baseline_sha256"])
    return {**actual, "baseline_count": len(baselines)}


artifacts: dict[str, dict[str, bytes]] = {}
artifact_receipts: list[dict[str, object]] = []

def archive(spec: dict[str, object]) -> dict[str, bytes]:
    key = str(spec["artifact"])
    if key in artifacts:
        return artifacts[key]
    connection = http.client.HTTPSConnection("api.github.com", timeout=60)
    try:
        connection.request("GET", "/repos/gosuda/supersql-alpha/actions/artifacts/" + key + "/zip", headers={
            "Authorization": "Bearer " + os.environ["GH_TOKEN"], "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "supersql-private-source-verification",
        })
        response = connection.getresponse()
        if response.status == 200:
            data = response.read()
        elif response.status in (301, 302, 303, 307, 308):
            location = response.getheader("Location")
            if location is None or urllib.parse.urlsplit(location).scheme != "https":
                raise ValueError("artifact redirect must be HTTPS")
            response.read()
            # The signed storage request receives no GitHub authorization header.
            with urllib.request.urlopen(location, timeout=60) as download:
                data = download.read()
        else:
            raise ValueError("artifact HTTP status " + str(response.status))
    finally:
        connection.close()
    digest = sha(data)
    assert digest == string(spec["artifact_sha256"]), (key, digest)
    (output / ("artifact-" + key + ".zip")).write_bytes(data)
    with zipfile.ZipFile(io.BytesIO(data)) as zipped:
        files = {name: zipped.read(name) for name in zipped.namelist() if not name.endswith("/")}
    artifacts[key] = files
    artifact_receipts.append({"artifact": spec["artifact"], "sha256": digest, "files": len(files), "bytes": len(data)})
    print("AUTHENTICATED_ARTIFACT " + json.dumps(artifact_receipts[-1], sort_keys=True), flush=True)
    return files


def named(files: dict[str, bytes], basename: str) -> bytes:
    matches = [data for path, data in files.items() if Path(path).name == basename]
    if len(matches) != 1:
        raise ValueError("expected one archive member named " + basename + ", got " + str(len(matches)))
    return matches[0]


def suffix(files: dict[str, bytes], ending: str) -> bytes:
    found = [content for path, content in files.items() if path == ending or path.endswith("/" + ending)]
    if len(found) != 1:
        raise ValueError("expected one archive member ending in " + ending + ", got " + str(len(found)))
    return found[0]


def keyed_rows(text: str) -> list[tuple[str, str, str]]:
    occurrences: dict[str, int] = {}
    result: list[tuple[str, str, str]] = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        number, bucket = line.split()
        occurrences[number] = occurrences.get(number, 0) + 1
        result.append((number + "#" + str(occurrences[number]), bucket, line))
    return result


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
print("FINAL_SOURCE_IDENTITY " + json.dumps(identity(), sort_keys=True), flush=True)
assert git("show", "-s", "--format=%P", "HEAD") == string(manifest["source_proof_head"])
for ancestor in ("maintained", "main"):
    subprocess.run(["git", "merge-base", "--is-ancestor", string(manifest[ancestor]), "HEAD"], cwd=source, check=True)
assert run("cache-program", ["go", "env", "GOCACHEPROG"]).stdout.strip() == b""

combined_files = archive(mapping(manifest["combined"]))
prior_identity = mapping(json.loads(suffix(combined_files, "supersql-pr15-combined-gates-r25-identity/identity.json")))
assert prior_identity["head"] == manifest["source_proof_head"] and prior_identity["tree"] == manifest["source_proof_tree"]
old_inventory_bytes = suffix(combined_files, "supersql-pr15-combined-gates-r25-identity/nonbaseline-source-inventory.json")
assert sha(old_inventory_bytes) == prior_identity["nonbaseline_inventory_sha256"] == manifest["nonbaseline_inventory_sha256"]
old_inventory = mapping(json.loads(old_inventory_bytes))
assert len(old_inventory) == 3208 and old_inventory == inventory()
assert git("diff", "--name-only", string(manifest["source_proof_head"]), "HEAD").splitlines() == [
    "testdata/postgres184/baseline/errors.txt", "testdata/postgres184/baseline/privileges.txt",
]
for path in ("internal/query/bind/object_declaration.go", "internal/query/session/object_ddl.go"):
    assert (source / path).read_bytes() == subprocess.check_output(["git", "show", string(manifest["integration"]) + ":" + path], cwd=source)
print("EXACT_NONBASELINE_EQUALITY " + json.dumps({"entries": len(old_inventory), "head": manifest["source_proof_head"], "tree": manifest["source_proof_tree"]}), flush=True)

prior_required = mapping(json.loads(suffix(combined_files, "supersql-pr15-combined-gates-r25-required/results.json")))
assert mapping(prior_required["identity"])["head"] == manifest["source_proof_head"]
assert mapping(prior_required["identity"])["tree"] == manifest["source_proof_tree"]
prior_decisions = [mapping(value) for value in sequence(prior_required["results"])]
expected_decisions = mapping(manifest["required_decisions"])
assert len(prior_decisions) == len(expected_decisions) == 37
assert {string(value["name"]) for value in prior_decisions} == set(expected_decisions)
timings = {string(mapping(value)["name"]): mapping(value) for value in sequence(prior_required["timings"])}
for decision in prior_decisions:
    name = string(decision["name"])
    assert decision["accepted"] is True and decision["raw_exit"] == expected_decisions[name], name
    timing = timings["vet-raw" if name == "vet" else name]
    assert timing["raw_exit"] == decision["raw_exit"], name
assert prior_required["aggregate_controls"] == 13 and prior_required["normal_job_count"] == 7
write_json(output / "authenticated-source-decisions.json", prior_required)

corpus = mapping(json.loads(suffix(combined_files, "supersql-pr15-combined-gates-r25-corpus/results.json")))
assert corpus["head"] == manifest["source_proof_head"] and corpus["tree"] == manifest["source_proof_tree"]
assert corpus["base"] == manifest["integration"] and corpus["source_restored"] is True
assert corpus["all_231_baselines_unchanged"] is True and corpus["selected_count"] == 29
assert corpus["selected_command_raw_exit"] == 0 and not sequence(corpus["failures"])
observations = mapping(corpus["observations"])
before_lane, after_lane = mapping(observations["original"]), mapping(observations["candidate"])
assert before_lane["head"] == manifest["integration"] and after_lane["head"] == manifest["source_proof_head"]
assert before_lane["raw_exit"] == after_lane["raw_exit"] == 1
before_files, after_files = mapping(before_lane["files"]), mapping(after_lane["files"])
assert set(before_files) == set(after_files) == {"test_setup", "errors", "privileges", "aggregates"}
assert len(sequence(corpus["changed_rows"])) == len(sequence(corpus["changed_outcomes"])) == 4
common = sequence(corpus["common_context_rows"])
assert len(common) == 7
expected_changes = mapping(manifest["expected_changes"])
actual_changes: dict[str, object] = {}
changed_paths: list[str] = []
common_preserved: list[dict[str, object]] = []
preserved_changed_file_rows = 0
attribution: list[dict[str, object]] = []
for name in sorted(after_files):
    old_file, new_file = mapping(before_files[name]), mapping(after_files[name])
    assert old_file["saved"] == new_file["saved"]
    saved_text = string(new_file["saved"])
    saved = keyed_rows(saved_text)
    saved_map = {key: (bucket, line) for key, bucket, line in saved}
    old_rows, new_rows = sequence(old_file["rows"]), sequence(new_file["rows"])
    assert len(old_rows) == len(new_rows)
    replacement: dict[str, str] = {}
    old_rows_by_key: dict[str, dict[str, object]] = {}
    new_rows_by_key: dict[str, dict[str, object]] = {}
    for old_raw, new_raw in zip(old_rows, new_rows, strict=True):
        left, right = mapping(old_raw), mapping(new_raw)
        for field in ("key", "index", "line", "sql", "kind"):
            assert left[field] == right[field], (name, field)
        key = string(right["key"])
        old_rows_by_key[key], new_rows_by_key[key] = left, right
        fields = [field for field in ("bucket", "sqlstate", "expected_error") if left[field] != right[field]]
        if fields:
            label = name + ":" + key
            expected = mapping(expected_changes[label])
            assert left["bucket"] == expected["before_bucket"] and right["bucket"] == expected["after_bucket"]
            assert left["sqlstate"] == expected["before_state"] and right["sqlstate"] == expected["after_state"]
            assert right["sql"] == expected["sql"] and left["expected_error"] == expected["before_expected_error"]
            assert right["expected_error"] == expected["after_expected_error"]
            actual_changes[label] = {"changed_fields": fields, "before": left, "after": right}
        if left["bucket"] != right["bucket"]:
            assert key in saved_map and saved_map[key][0] == left["bucket"]
            replacement[key] = str(right["line"]) + " " + string(right["bucket"])
        elif key in saved_map and saved_map[key][0] != right["bucket"]:
            common_preserved.append({"file": name, "key": key, "saved": saved_map[key][0], "observed": right["bucket"]})
    assert [string(mapping(value)["key"]) for value in old_rows] == [string(mapping(value)["key"]) for value in new_rows]
    counters: dict[str, int] = {}
    rebuilt_lines: list[str] = []
    for line in saved_text.splitlines(keepends=True):
        content = line.rstrip("\r\n")
        if not content or content.startswith("#"):
            rebuilt_lines.append(line)
            continue
        number, _ = content.split()
        counters[number] = counters.get(number, 0) + 1
        key = number + "#" + str(counters[number])
        newline = line[len(content):]
        rebuilt_lines.append(replacement.get(key, content) + newline)
    rebuilt = "".join(rebuilt_lines)
    path = "testdata/postgres184/baseline/" + name + ".txt"
    assert (source / path).read_bytes() == rebuilt.encode("utf-8"), path
    old_bytes = subprocess.check_output(["git", "show", string(manifest["source_proof_head"]) + ":" + path], cwd=source)
    assert old_bytes == saved_text.encode("utf-8")
    if replacement:
        changed_paths.append(path)
        preserved_changed_file_rows += len(saved) - len(replacement)
    attribution.append({"path": path, "changed_keys": sorted(replacement), "rows": len(saved), "final_sha256": sha(rebuilt.encode())})
    if name == "privileges":
        for key in ("2047#1", "2064#1"):
            assert old_rows_by_key[key]["bucket"] == new_rows_by_key[key]["bucket"] == "pass"
assert set(actual_changes) == set(expected_changes) and len(actual_changes) == 4
assert sorted(changed_paths) == ["testdata/postgres184/baseline/errors.txt", "testdata/postgres184/baseline/privileges.txt"]
assert preserved_changed_file_rows == 1409 and len(common_preserved) == 7
assert {(string(mapping(value)["file"]), string(mapping(value)["key"])) for value in common} == {(string(value["file"]), string(value["key"])) for value in common_preserved}
old_baselines = mapping(manifest["source_baseline_sha256"])
for path, digest in old_baselines.items():
    if path not in changed_paths:
        assert sha((source / path).read_bytes()) == string(digest), path
assert len(old_baselines) - len(changed_paths) == 229
write_json(output / "strict-baseline-attribution.json", {"files": attribution, "changes": actual_changes, "preserved_common_context": common_preserved, "preserved_other_rows": 1409, "unchanged_other_baselines": 229, "original_manual_exit": 1, "candidate_manual_exit": 1})
print("FOUR_BASELINE_ROWS_VERIFIED " + json.dumps({"changed_rows": 4, "changed_files": 2, "preserved_rows": 1409, "preserved_common_context": common_preserved, "unchanged_baseline_files": 229}), flush=True)

native_maintenance = mapping(json.loads(named(archive(mapping(manifest["native_maintenance"])), "observation.json")))
assert mapping(native_maintenance["manifest"])["head"] == manifest["integration"]
assert not sequence(native_maintenance["failures"])
maintenance = {(string(mapping(value)["case"]), string(mapping(value)["id"])): mapping(value) for value in sequence(native_maintenance["maintenance_records"])}
contracts = {
    "grant": "GRANT MAINTAIN ON maintain_direct TO maint_direct",
    "assume": "SET ROLE maint_direct",
    "delegated-analyze": "ANALYZE maintain_direct",
    "delegated-reindex-table": "REINDEX TABLE maintain_direct",
    "delegated-reindex-index": "REINDEX INDEX maintain_direct_idx",
}
for identifier, sql in contracts.items():
    value = maintenance[("direct", identifier)]
    assert value["postgres_version"] == "180004" and value["sql"] == sql
    assert mapping(value["native"])["state"] == ""
native_send_files = archive(mapping(manifest["native_send"]))
native_send_report = mapping(json.loads(named(native_send_files, "observation.json")))
assert mapping(native_send_report["manifest"])["head"] == manifest["integration"]
assert not sequence(native_send_report["failures"])
send_fixture = mapping(json.loads((source / "testdata/postgres184/review/standalone-send.json").read_text()))
send_output = named(native_send_files, "native-send-output.log")
assert send_output == string(send_fixture["output"]).encode()
assert sha(send_output) == send_fixture["output_sha256"] == native_send_report["native_send_sha256"]
assert mapping(native_send_report["native_send_states"])["syntax-send"] == "42601"
assert "CREATE TABLE\n\\g\nERROR:  syntax error at end of input" in send_output.decode()
print("NATIVE_FOUR_ROW_PROVENANCE_VERIFIED", flush=True)

run("whitespace", ["git", "diff", "--check", string(manifest["maintained"])])
run("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
run("regenerate-docs", ["go", "run", "./internal/tools/docgen"])
run("generated-files", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
run("source-unchanged", ["git", "diff", "--exit-code"])
generated = git("diff", "--name-only").splitlines()
write_json(output / "generated-source.json", {path: (source / path).read_text(encoding="utf-8") for path in generated})
ci = mapping(yaml.load((source / ".github/workflows/ci.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader))
steps = sequence(mapping(mapping(ci["jobs"])["test-full"])["steps"])
step = mapping(steps[-1])
assert step["name"] == "Check bounded PostgreSQL 18.4 PR baselines"
script = string(step["run"])
assert "-update" not in script and "baseline/*.txt" not in script and "sha256sum --check --status" in script
selection = source / "testdata/postgres184/pr_baselines.txt"
assert sha(selection.read_bytes()) == "4e35586800832b8473cfbe4971ffd009af483dec7ee831161c3e61573c003733"
assert len(selection.read_text().splitlines()) == 29
updates = {key: string(value) for key, value in mapping(step["env"]).items()}
assert updates == {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184"}
run("committed-corpus-baselines", ["bash", "-euo", "pipefail", "-c", script], updates)
run("affected-errors-strict", ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPostgres18OfficialRegression$", "-v", "."], {
    "NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184",
    "SUPERSQL_REGRESS_FILES": "errors", "SUPERSQL_REGRESS_PREAMBLE": "test_setup",
})
run("final-source-unchanged", ["git", "diff", "--exit-code"])
run("final-source-clean", ["bash", "-euo", "pipefail", "-c", 'test -z "$(git status --porcelain)"'])
identity()
assert old_inventory == inventory()
by_name = {string(value["name"]): value for value in results}
combined_decisions: list[dict[str, object]] = []
for prior in prior_decisions:
    name = string(prior["name"])
    if name in by_name:
        current = by_name[name]
        combined_decisions.append({"name": name, "raw_exit": current["raw_exit"], "accepted": current["accepted"], "provenance": "current exact baseline-only candidate"})
    else:
        combined_decisions.append({**prior, "provenance": "authenticated successful full source proof; all3208 non-baseline blob/mode entries identical"})
for name in ("committed-corpus-baselines", "affected-errors-strict"):
    current = by_name[name]
    combined_decisions.append({"name": name, "raw_exit": current["raw_exit"], "accepted": current["accepted"], "provenance": "current exact candidate command"})
assert len(combined_decisions) == 39
report = {
    "manifest": manifest, "artifact_receipts": artifact_receipts, "results": results, "combined_required_decisions": combined_decisions,
    "failures": failures, "overall_pr_ready": not failures and all(value["accepted"] is True for value in combined_decisions),
    "all_review_findings_resolved": False,
    "baseline_attribution": {"changed_rows": 4, "changed_files": 2, "preserved_other_rows": 1409, "unchanged_other_baselines": 229, "shared_context_rows_preserved": 7},
    "limitations": [
        "MAINTAIN remains open for the unchanged REFRESH stored-query identity and owner/restricted-search-path boundary.",
        "Original and candidate paired affected-manual commands both actually exited1; seven shared-context deviations remain saved unchanged. This does not claim strict success for the full manual corpus.",
        "Existing pg_stats hidden-row identity exposure and explicit-ANALYZE native warning versus embedded42501 policy remain unchanged.",
        "The earlier failed focused and aggregate execution workflows remain failures; their exact dispositions are preserved in immutable receipts.",
    ],
}
write_json(output / "results.json", report)
print("R25_FINAL_BASELINE_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures) or not all(value["accepted"] is True for value in combined_decisions))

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
from typing import cast
import urllib.parse
import urllib.request
import zipfile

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
proof = proof_root / "ci-tools/supersql-pr15-combined-gates-r24"
manifest = mapping(json.loads((proof / "final-manifest.json").read_text(encoding="utf-8")))
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr15-combined-gates-r24-final"
output.mkdir(exist_ok=False)
environment: dict[str, str] = dict(os.environ)
environment.update(GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4", GOFLAGS="-p=4", CGO_ENABLED="0")
results: list[dict[str, object]] = []
failures: list[str] = []
artifacts: dict[str, dict[str, bytes]] = {}
artifact_receipts: list[dict[str, object]] = []


def git(*arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], cwd=source, env=environment, text=True).strip()


def inventory() -> dict[str, str]:
    answer: dict[str, str] = {}
    for entry in subprocess.check_output(["git", "ls-tree", "-r", "-z", "HEAD"], cwd=source).split(b"\0"):
        if entry:
            metadata, name = entry.split(b"\t", 1)
            path = name.decode("utf-8")
            if not path.startswith("testdata/postgres184/baseline/"):
                answer[path] = metadata.decode("ascii")
    return answer


def run(name: str, command: list[str], updates: dict[str, str] | None = None, timeout: int = 1200) -> subprocess.CompletedProcess[bytes]:
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    started = time.monotonic()
    process: subprocess.Popen[bytes] = subprocess.Popen(command, cwd=source, env=environment | (updates or {}), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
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
    record: dict[str, object] = {"name": name, "command": command, "raw_exit": code, "accepted": code == 0, "seconds": time.monotonic() - started, "log_sha256": sha(captured), "timed_out": timed_out}
    results.append(record)
    if code != 0:
        failures.append(name)
    (output / (name + ".log")).write_bytes(captured)
    write_json(output / "partial-results.json", {"results": results, "failures": failures})
    print(captured.decode("utf-8", errors="replace"), end="", flush=True)
    print("FINAL_COMMAND_RESULT " + json.dumps(record, sort_keys=True), flush=True)
    return result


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


def row_entries(text: str) -> list[tuple[str, str, str]]:
    counts: dict[str, int] = {}
    answer: list[tuple[str, str, str]] = []
    for raw in text.splitlines():
        line, bucket = raw.split()
        ordinal = counts.get(line, 0) + 1
        counts[line] = ordinal
        answer.append((line + "#" + str(ordinal), bucket, raw))
    return answer


for path, expected in mapping(manifest["proof_sha256"]).items():
    assert sha((proof_root / path).read_bytes()) == string(expected), path
assert git("rev-parse", "HEAD") == string(manifest["head"])
assert git("rev-parse", "HEAD^{tree}") == string(manifest["tree"])
assert git("status", "--porcelain") == ""
for path, expected in mapping(manifest["source_sha256"]).items():
    assert sha((source / path).read_bytes()) == string(expected), path
baseline = {path.relative_to(source).as_posix(): sha(path.read_bytes()) for path in (source / "testdata/postgres184/baseline").glob("*.txt")}
assert len(baseline) == 231 and baseline == mapping(manifest["baseline_sha256"])
assert run("go-cache-program", ["go", "env", "GOCACHEPROG"], timeout=30).stdout.strip() == b""

source_spec = mapping(manifest["previous_source_gates"])
source_archive = archive(source_spec)
source_reports = [
    mapping(json.loads(data)) for path, data in source_archive.items()
    if Path(path).name == "results.json" and "normal_job_count" in mapping(json.loads(data))
]
assert len(source_reports) == 1
retained_reports = [
    mapping(json.loads(data)) for path, data in source_archive.items()
    if Path(path).name == "results.json" and "exits" in mapping(json.loads(data))
]
assert len(retained_reports) == 1
retained = retained_reports[0]
assert mapping(retained["manifest"])["head"] == source_spec["head"]
assert mapping(retained["exits"]) == {
    "cache-program": 0, "create-oracle-database": 0, "postgres-18.4-cursor-oracle": 0,
    "format": 0, "focused": 0, "old-failed-holdable-commit": 1,
    "ignored-materialization-error": 1, "old-copy-resolution": 1,
    "restored-focused": 0, "source-restored": 0,
}
write_json(output / "retained-causal-controls.json", retained)
previous = source_reports[0]
assert mapping(previous["identity"])["head"] == source_spec["head"]
assert mapping(previous["identity"])["tree"] == source_spec["tree"]
prior_results = [mapping(value) for value in sequence(previous["results"])]
assert len(prior_results) == 37
rejected = [value for value in prior_results if value["accepted"] is not True]
assert len(rejected) == 1 and rejected[0]["name"] == "whitespace" and rejected[0]["raw_exit"] == 2
old_inventory = mapping(json.loads(named(source_archive, "nonbaseline-source-inventory.json")))
current_inventory = inventory()
attributes = current_inventory.pop(".gitattributes")
assert current_inventory == old_inventory, "production, tests, docs or workflow blobs differ from full source proof"
write_json(output / "reused-source-inventory.json", current_inventory)
print("EXACT_SOURCE_GATE_REUSE " + json.dumps({"head": source_spec["head"], "tree": source_spec["tree"], "historical_run_conclusion": "failure", "accepted_decisions": 36, "only_rejected_decision": "native fixture whitespace", "nonbaseline_blobs_equal": len(current_inventory), "sole_additional_nonbaseline_path": ".gitattributes", "attribute_git_metadata": attributes}, sort_keys=True), flush=True)

lane_specs = mapping(manifest["paired_corpus"])
old_report = mapping(json.loads(named(archive(mapping(lane_specs["maintained"])), "observation.json")))
new_report = mapping(json.loads(named(archive(mapping(lane_specs["candidate"])), "observation.json")))
assert mapping(old_report["source"])["head"] == manifest["maintained_head"]
assert mapping(new_report["source"])["head"] == source_spec["head"]
assert mapping(new_report["source"])["tree"] == source_spec["tree"]
assert not sequence(old_report["failures"]) and not sequence(new_report["failures"])
old_files, new_files = mapping(old_report["files"]), mapping(new_report["files"])
assert set(old_files) == set(new_files) and len(old_files) == 32
assert len(sequence(old_report["completed"])) == 32 and len(sequence(new_report["completed"])) == 32
changed_files: list[str] = []
changed_rows = added_rows = preserved_context = 0
baseline_audit: list[dict[str, object]] = []
for name in sorted(new_files):
    old_file, new_file = mapping(old_files[name]), mapping(new_files[name])
    assert old_file["saved"] == new_file["saved"]
    saved = row_entries(string(new_file["saved"]))
    before = row_entries(string(old_file["observed"]))
    after = row_entries(string(new_file["observed"]))
    assert [entry[0] for entry in saved] == [entry[0] for entry in before], name
    saved_map = {entry[0]: entry for entry in saved}
    before_map = {entry[0]: entry for entry in before}
    reconstructed: list[str] = []
    count = extra = context_count = 0
    for key, bucket, raw in after:
        old_entry = before_map.get(key)
        if old_entry is None or old_entry[1] != bucket:
            reconstructed.append(raw)
            count += 1
            if old_entry is None:
                extra += 1
        else:
            preserved = saved_map[key]
            reconstructed.append(preserved[2])
            if preserved[1] != bucket:
                context_count += 1
    expected = "\n".join(reconstructed) + "\n"
    path = "testdata/postgres184/baseline/" + name + ".txt"
    assert (source / path).read_text(encoding="utf-8") == expected, path
    if count:
        changed_files.append(path)
    changed_rows += count
    added_rows += extra
    preserved_context += context_count
    baseline_audit.append({"path": path, "changed_rows": count, "added_rows": extra, "preserved_context_rows": context_count, "sha256": sha(expected.encode())})
assert changed_rows == 171 and added_rows == 88 and len(changed_files) == 27 and preserved_context == 260
assert set(changed_files) == set(sequence(manifest["changed_baseline_paths"]))
actual_baseline_changes = git("diff", "--name-only", string(manifest["maintained_head"]), "--", "testdata/postgres184/baseline").splitlines()
assert set(actual_baseline_changes) == set(changed_files)
write_json(output / "baseline-attribution.json", {"files": baseline_audit, "changed_rows": changed_rows, "added_rows": added_rows, "preserved_context_rows": preserved_context})
print("BASELINE_ATTRIBUTION_VERIFIED " + json.dumps({"changed_files": len(changed_files), "changed_rows": changed_rows, "added_rows": added_rows, "preserved_context_rows": preserved_context}), flush=True)

context_report = mapping(json.loads(named(archive(mapping(manifest["context_observation"])), "observation.json")))
assert not sequence(context_report["failures"])
context = mapping(context_report["classification"])
assert context["different_context"] == [] and len(sequence(context["same_context"])) == 14
assert context["temp_ctas_states"] == {"maintained": "42704", "candidate": "42704"}
assert context["aggregate_states"] == {"maintained": "", "candidate": "42803"}
assert context["transaction_states"] == {"maintained": ["0A000", "25P02", "25P02", ""], "candidate": ["0A000", "25P02", "25P02", ""]}
write_json(output / "native-context-attribution.json", context_report)

fixture_paths: list[str] = []
for raw in sequence(manifest["native_transcripts"]):
    fixture = mapping(raw)
    path = string(fixture["path"])
    fixture_paths.append(path)
    original = named(archive(fixture), string(fixture["native_command"]) + ".log")
    assert sha(original) == fixture["sha256"] and (source / path).read_bytes() == original, path
assert len(fixture_paths) == 4
assert sha((source / ".gitattributes").read_bytes()) == string(manifest["attribute_sha256"])
changed = git("diff", "--name-only", string(manifest["maintained_head"])).splitlines()
attribute_output = subprocess.check_output(["git", "check-attr", "-z", "whitespace", "--", *changed], cwd=source)
fields = attribute_output.decode().split("\0")
assert fields[-1] == ""
values: dict[str, str] = {}
for offset in range(0, len(fields) - 1, 3):
    path, attribute, value = fields[offset:offset + 3]
    assert attribute == "whitespace"
    values[path] = value
assert {path for path, value in values.items() if value != "unspecified"} == set(fixture_paths)
assert all(values[path] == "-blank-at-eol" for path in fixture_paths)
write_json(output / "whitespace-attributes.json", values)
run("whitespace", ["git", "diff", "--check", string(manifest["maintained_head"])])
run("default-whitespace-other-paths", ["git", "-c", "core.whitespace=blank-at-eol,blank-at-eof,space-before-tab", "diff", "--check", string(manifest["maintained_head"]), "--", ".", *[":(exclude)" + path for path in fixture_paths]])
run("docgen-check", ["go", "run", "./internal/tools/docgen", "-check"])
run("regenerate-docs", ["go", "run", "./internal/tools/docgen"])
run("generated-files", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
run("source-unchanged-after-generation", ["git", "diff", "--exit-code"])
generated_paths = git("diff", "--name-only").splitlines()
write_json(output / "generated-source.json", {path: (source / path).read_text(encoding="utf-8") for path in generated_paths})

ci = mapping(yaml.load((source / ".github/workflows/ci.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader))
jobs = mapping(ci["jobs"])
full = mapping(jobs["test-full"])
step = mapping(sequence(full["steps"])[-1])
assert step["name"] == "Check bounded PostgreSQL 18.4 PR baselines"
script = string(step["run"])
assert "-update" not in script and "baseline/*.txt" not in script
assert "sha256sum --check --status" in script
selection = source / "testdata/postgres184/pr_baselines.txt"
assert sha(selection.read_bytes()) == "4e35586800832b8473cfbe4971ffd009af483dec7ee831161c3e61573c003733"
selected = selection.read_text().splitlines()
assert len(selected) == 29 and len(set(selected)) == 29
updates = {key: string(value) for key, value in mapping(step["env"]).items()}
assert updates == {"NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184"}
run("committed-corpus-baselines", ["bash", "-euo", "pipefail", "-c", script], updates)
for name in ("txid", "jsonb_jsonpath"):
    run("affected-manual-corpus-" + name, ["go", "test", "-count=1", "-timeout=10m", "-run", "^TestPostgres18OfficialRegression$", "-v", "."], {
        "NEOSEPIA_POSTGRES_REGRESS": "1", "SUPERSQL_REGRESS_CORPORA": "postgres184", "SUPERSQL_REGRESS_FILES": name,
    })
run("final-source-unchanged", ["git", "diff", "--exit-code"])
run("final-source-clean", ["bash", "-euo", "pipefail", "-c", 'test -z "$(git status --porcelain)"'])
new_by_name = {string(value["name"]): value for value in results}
combined: list[dict[str, object]] = []
for decision in prior_results:
    name = string(decision["name"])
    if name in new_by_name:
        combined.append({"name": name, "raw_exit": new_by_name[name]["raw_exit"], "accepted": new_by_name[name]["accepted"], "provenance": "current final exact candidate"})
    else:
        combined.append({**decision, "provenance": "authenticated full source proof with exact production/test/doc/workflow equality"})
for name in ("committed-corpus-baselines", "affected-manual-corpus-txid", "affected-manual-corpus-jsonb_jsonpath"):
    decision = new_by_name[name]
    combined.append({"name": name, "raw_exit": decision["raw_exit"], "accepted": decision["accepted"], "provenance": "current final exact candidate"})
assert len(combined) == 40
report = {
    "manifest": manifest, "artifact_receipts": artifact_receipts, "results": results, "combined_required_decisions": combined,
    "failures": failures, "overall_pr_ready": not failures and all(value["accepted"] is True for value in combined),
    "baseline_attribution": {"changed_files": 27, "changed_rows": 171, "added_rows": 88, "preserved_context_rows": preserved_context},
    "limitations": ["Prior source run remains FAILURE at native transcript whitespace; the current unchanged global check supplements that one decision.", "The exhaustive manual six-hour corpus was not rerun. Common saved-context differences from the paired32-file observation remain unchanged.", "The frozen temp-drop/CTAS42704 and excluded statistics transaction effects are older behavior, not fixed by this PR."],
}
write_json(output / "results.json", report)
print("FINAL_PRIVATE_PR15_RESULT " + json.dumps(report, sort_keys=True), flush=True)
raise SystemExit(bool(failures) or not all(value["accepted"] is True for value in combined))

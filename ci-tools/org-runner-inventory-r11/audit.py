from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
from typing import cast

import yaml

ROOT = Path(__file__).parent
MATRIX_RUNNER = re.compile(r"\$\{\{\s*matrix\.([A-Za-z0-9_-]+)\s*\}\}")
CONDITIONAL_JSON = re.compile(
    r"\$\{\{\s*fromJSON\(\(github\.event_name\s*==\s*'schedule'\s*\|\|\s*"
    r"github\.event_name\s*==\s*'workflow_dispatch'(?:\s*\|\|\s*github\.ref_type\s*==\s*'tag')?\)\s*&&\s*'([^']*)'\s*"
    r"\|\|\s*'([^']*)'\)\s*\}\}",
    re.IGNORECASE,
)
DIST_MATRIX = re.compile(
    r"\$\{\{\s*fromJson\(needs\.plan\.outputs\.val\)\.ci\.github\.artifacts_matrix\s*\}\}",
    re.IGNORECASE,
)
MAPPED = {
    "\u0024{{ (matrix.os == 'macos-latest' && 'depot-macos-latest') || (matrix.os == 'windows-latest' && 'depot-windows-2025-16') || 'depot-ubuntu-24.04' }}":
        ["depot-macos-latest", "depot-windows-2025-16", "depot-ubuntu-24.04"],
    "\u0024{{ matrix.os == 'macos-latest' && 'depot-macos-latest' || matrix.os == 'windows-latest' && 'depot-windows-2025' || 'depot-ubuntu-24.04' }}":
        ["depot-macos-latest", "depot-windows-2025", "depot-ubuntu-24.04"],
}


def verified_json(name: str, expected: str) -> object:
    data = (ROOT / name).read_bytes()
    assert hashlib.sha256(data).hexdigest() == expected, name
    return json.loads(data)


def alternatives(value: object) -> list[object]:
    if not isinstance(value, str):
        return [value]
    match = CONDITIONAL_JSON.fullmatch(value)
    if match is None:
        raise ValueError(f"unresolved matrix expression: {value}")
    return [json.loads(branch) for branch in match.groups()]


def runner_values(runner: object, matrix: object) -> list[str]:
    if not isinstance(runner, str):
        raise ValueError(f"runner is not a label: {runner}")
    if "\u0024{{" not in runner:
        return [runner]
    if runner in MAPPED:
        return MAPPED[runner]
    match = MATRIX_RUNNER.fullmatch(runner)
    if match is None:
        raise ValueError(f"unresolved runner expression: {runner}")
    key = match.group(1)
    labels: set[str] = set()
    for branch in alternatives(matrix):
        if not isinstance(branch, dict):
            raise ValueError(f"matrix is not a mapping: {branch}")
        if key in branch:
            for axis in alternatives(branch[key]):
                if not isinstance(axis, list) or not all(isinstance(label, str) for label in axis):
                    raise ValueError(f"invalid runner axis: {axis}")
                labels.update(axis)
        for includes in alternatives(branch.get("include", [])):
            if not isinstance(includes, list):
                raise ValueError(f"unresolved includes: {includes}")
            for row in includes:
                if not isinstance(row, dict):
                    raise ValueError(f"invalid matrix row: {row}")
                if key in row:
                    label = row[key]
                    if not isinstance(label, str) or "\u0024{{" in label:
                        raise ValueError(f"unresolved included runner: {label}")
                    labels.add(label)
                elif key not in branch:
                    raise ValueError(f"matrix row has no runner: {row}")
    if not labels:
        raise ValueError("runner axis has no possible values")
    return sorted(labels)


def allowed(label: str) -> bool:
    if label.startswith("depot-macos-"):
        return label == "depot-macos-latest"
    return label.startswith(("depot-ubuntu-", "depot-windows-")) and "26.04" not in label


def main() -> int:
    manifest = cast(dict[str, object], json.loads((ROOT / "manifest.json").read_text()))
    hashes = cast(dict[str, str], manifest["files"])
    source = cast(dict[str, object], verified_json("inventory.json", hashes["inventory.json"]))
    sources: list[dict[str, object]] = []
    for filename in cast(list[str], manifest["source_chunks"]):
        sources.extend(cast(list[dict[str, object]], verified_json(filename, hashes[filename])))
    evidence = cast(dict[str, object], verified_json("bibeam-plans.json", hashes["bibeam-plans.json"]))
    plan_records = {record["head"]: record for record in cast(list[dict[str, object]], evidence["records"])}
    blobs = {(item["headRepo"], item["blob"]): item for item in sources}
    files = cast(list[dict[str, object]], source["files"])
    paths = {(item["headRepo"], item["head"], item["path"]) for item in files}
    jobs: list[dict[str, object]] = []
    violations: list[dict[str, object]] = []
    unresolved: list[dict[str, object]] = []
    identity_errors: list[dict[str, object]] = []
    for file in files:
        content = cast(str, blobs[(file["headRepo"], file["blob"])]["content"])
        raw = content.encode()
        digest = hashlib.sha1(f"blob {len(raw)}\0".encode() + raw).hexdigest()
        if digest != file["blob"]:
            identity_errors.append({**file, "error": f"blob identity mismatch: {digest}"})
            continue
        document = yaml.load(content, Loader=yaml.BaseLoader)
        if not isinstance(document, dict) or not isinstance(document.get("jobs"), dict):
            unresolved.append({**file, "error": "workflow has no jobs mapping"})
            continue
        for name, job in document["jobs"].items():
            item = {
                "repo": file["headRepo"], "pr": file["n"], "head": file["head"],
                "scope": file["scope"], "archived": file["archived"],
                "path": file["path"], "blob": file["blob"], "job": name,
            }
            try:
                if not isinstance(job, dict):
                    raise ValueError("job is not a mapping")
                if "runs-on" in job:
                    matrix = job.get("strategy", {}).get("matrix")
                    if isinstance(matrix, str) and DIST_MATRIX.fullmatch(matrix):
                        if file["headRepo"] != "gosuda/BiBeam":
                            raise ValueError("unrecognized cargo-dist matrix producer")
                        plan = plan_records.get(file["head"])
                        if plan is None:
                            raise ValueError("cargo-dist plan unavailable for this exact head")
                        item["native_plan_evidence"] = evidence["producer"]
                        item["native_plan_exit"] = plan["exit"]
                        if plan["exit"] != 0:
                            item["runner_config_verified"] = plan.get("runner_config_verified", False)
                            raise ValueError("exact-head cargo-dist plan failed; no generated runner matrix")
                        matrix = {"include": [{"runner": row["runner"]} for row in plan["jobs"]]}
                    values = runner_values(job["runs-on"], matrix)
                    item["labels"] = values
                    item["dynamic"] = "\u0024{{" in job["runs-on"]
                    bad = [label for label in values if not allowed(label)]
                    if bad:
                        violations.append({**item, "noncompliant_labels": bad})
                elif "uses" in job:
                    target = job["uses"]
                    if not isinstance(target, str) or not target.startswith("./"):
                        raise ValueError(f"external or unresolved reusable workflow: {target}")
                    if (file["headRepo"], file["head"], target[2:]) not in paths:
                        raise ValueError(f"missing reusable workflow: {target}")
                    item["reusable"] = target
                else:
                    raise ValueError("job has neither runs-on nor reusable workflow")
            except ValueError as error:
                unresolved.append({**item, "error": str(error)})
            jobs.append(item)
    def grouped(items: list[dict[str, object]]) -> list[dict[str, object]]:
        groups: dict[tuple[object, object, object], dict[str, object]] = {}
        for item in items:
            key = (item["repo"], item["pr"], item["head"])
            record = groups.setdefault(key, {
                "repo": item["repo"], "pr": item["pr"], "head": item["head"],
                "scope": item["scope"], "archived": item["archived"], "jobs": [],
            })
            cast(list[object], record["jobs"]).append({
                "path": item["path"], "job": item["job"],
                "labels": item.get("noncompliant_labels", item.get("labels", [])),
                "error": item.get("error"),
            })
        return list(groups.values())
    summary = {
        "repositories": manifest["repository_count"],
        "head_count": len(cast(list[object], source["heads"])),
        "workflow_instances": len(files), "unique_workflow_blobs": len(blobs),
        "job_instances": len(jobs),
        "distinct_jobs": len({(job["repo"], job["blob"], job["job"]) for job in jobs}),
        "dynamic_job_instances": sum(bool(job.get("dynamic")) for job in jobs),
        "reusable_job_instances": sum("reusable" in job for job in jobs),
        "noncompliant_job_instances": len(violations),
        "unresolved_job_instances": len(unresolved),
        "identity_errors": identity_errors,
        "noncompliant_heads": grouped(violations),
        "unresolved_heads": grouped(unresolved),
    }
    report = {"manifest": manifest, "summary": summary, "jobs": jobs, "violations": violations, "unresolved": unresolved}
    (ROOT / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    (ROOT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("ORG_RUNNER_AUDIT " + json.dumps(summary, sort_keys=True), flush=True)
    return int(bool(violations or unresolved or identity_errors))


if __name__ == "__main__":
    raise SystemExit(main())

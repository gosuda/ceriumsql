from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

source = Path.cwd()
proof = source.parent / "proof" / "ci-tools" / "supersql-pr8-integration"
manifest = json.loads((proof / "manifest.json").read_text())
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-pr8-identity"
evidence.mkdir(exist_ok=False)
for item in manifest["proof_files"]:
    path = source.parent / "proof" / item["path"]
    assert hashlib.sha256(path.read_bytes()).hexdigest() == item["sha256"], item["path"]


def git(*args: str, cwd: Path = source) -> str:
    return subprocess.check_output(["git", *args], cwd=cwd, text=True).strip()


def entries(ref: str) -> dict[str, str]:
    data = subprocess.check_output(["git", "ls-tree", "-rz", "--full-tree", ref], cwd=source)
    return {
        record.split(b"\t", 1)[1].decode(): record.split(b"\t", 1)[0].decode()
        for record in data.split(b"\0") if record
    }


assert git("rev-parse", "HEAD") == manifest["head"]
assert git("rev-parse", "HEAD^{tree}") == manifest["tree"]
assert not git("status", "--porcelain")
parents = re.findall(r"^parent ([0-9a-f]{40})$", git("cat-file", "-p", "HEAD"), re.M)
assert parents == manifest["parents"] == [manifest["pr_head"], manifest["main"]]
assert git("merge-base", manifest["pr_head"], manifest["main"]) == manifest["base"]
base, ours, theirs, combined = (entries(manifest[key]) for key in ("base", "pr_head", "main", "head"))
paths = sorted(set(base) | set(ours) | set(theirs) | set(combined))
main_only, feature_only, overlap = [], [], []
for path in paths:
    b, o, t, c = (mapping.get(path) for mapping in (base, ours, theirs, combined))
    if o == b:
        assert c == t, ("main preservation", path)
        if t != b:
            main_only.append(path)
    elif t == b:
        assert c == o, ("feature preservation", path)
        feature_only.append(path)
    elif o == t:
        assert c == o, ("identical change", path)
    else:
        overlap.append(path)
        assert path in manifest["overlap"], path
assert overlap == manifest["overlap"]
assert len(main_only) == manifest["expected_main_only"]
assert len(feature_only) == manifest["expected_feature_only"]
main_differences = [path for path in paths if combined.get(path) != theirs.get(path)]
assert main_differences == sorted(manifest["main_different_paths"]), main_differences
for path, digest in manifest["workflow_sha256"].items():
    assert hashlib.sha256((source / path).read_bytes()).hexdigest() == digest

def from_ref(ref: str, path: str) -> str:
    return subprocess.check_output(["git", "show", ref + ":" + path], cwd=source, text=True)

ci_path = ".github/workflows/ci.yml"
head_ci = from_ref(manifest["pr_head"], ci_path)
base_ci = from_ref(manifest["base"], ci_path)
main_ci = from_ref(manifest["main"], ci_path)
assert head_ci.count(manifest["old_race_command"]) == 1
assert (source / ci_path).read_text() == head_ci.replace(manifest["old_race_command"], manifest["race_command"])
assert base_ci.replace("run: go build ./...", "run: CGO_ENABLED=0 go build ./...").replace(manifest["base_race_command"], manifest["race_command"]) == main_ci
assert (source / ".github/workflows/postgres-regression.yml").read_text() == from_ref(manifest["pr_head"], ".github/workflows/postgres-regression.yml")

with tempfile.TemporaryDirectory(prefix="supersql-pr8-merge-", dir=os.environ["RUNNER_TEMP"]) as temporary:
    worktree = Path(temporary) / "source"
    subprocess.run(["git", "worktree", "add", "--detach", str(worktree), manifest["pr_head"]], cwd=source, check=True)
    try:
        result = subprocess.run(
            ["git", "-c", "user.name=Supersql CI", "-c", "user.email=ci@example.invalid",
             "merge", "--no-commit", "--no-ff", manifest["main"]],
            cwd=worktree, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        (evidence / "native-merge.log").write_text(result.stdout)
        conflicts = git("diff", "--name-only", "--diff-filter=U", cwd=worktree).splitlines()
        assert result.returncode == 1 and conflicts == [ci_path], (result.returncode, conflicts, result.stdout)
        (worktree / ci_path).write_bytes((source / ci_path).read_bytes())
        subprocess.run(["git", "add", "--", ci_path], cwd=worktree, check=True)
        assert git("write-tree", cwd=worktree) == manifest["tree"]
    finally:
        subprocess.run(["git", "worktree", "remove", "--force", str(worktree)], cwd=source, check=True)

assert not git("status", "--porcelain")
record = {
    "manifest": manifest, "parents": parents, "main_only_paths": main_only,
    "feature_only_paths": feature_only, "overlap_paths": overlap,
    "main_different_paths": main_differences, "native_conflicts": conflicts,
    "native_merge_exit": result.returncode, "native_merge_tree": manifest["tree"],
    "source_clean": True,
}
(evidence / "identity.json").write_text(json.dumps(record, indent=2) + "\n")
print("PR8_NATIVE_IDENTITY " + json.dumps(record, sort_keys=True), flush=True)

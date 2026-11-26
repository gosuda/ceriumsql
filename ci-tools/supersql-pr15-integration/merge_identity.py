from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

source = Path.cwd()
proof = source.parent / "proof" / "ci-tools" / "supersql-pr15-integration"
manifest = json.loads((proof / "manifest.json").read_text())
evidence = Path(os.environ["RUNNER_TEMP"]) / "supersql-merge-evidence"
evidence.mkdir(exist_ok=True)

def git(*args: str, cwd: Path = source) -> str:
    return subprocess.check_output(["git", *args], cwd=cwd, text=True).strip()

def entries(ref: str) -> dict[str, str]:
    data = subprocess.check_output(["git", "ls-tree", "-rz", "--full-tree", ref], cwd=source)
    return {record.split(b"\t", 1)[1].decode(): record.split(b"\t", 1)[0].decode()
            for record in data.split(b"\0") if record}

assert git("rev-parse", "HEAD") == manifest["head"]
assert git("rev-parse", "HEAD^{tree}") == manifest["tree"]
assert not git("status", "--porcelain")
parents = re.findall(r"^parent ([0-9a-f]{40})$", git("cat-file", "-p", "HEAD"), re.M)
assert parents == manifest["parents"], parents
merge_parents = re.findall(r"^parent ([0-9a-f]{40})$", git("cat-file", "-p", manifest["merge_head"]), re.M)
assert merge_parents == manifest["merge_parents"], merge_parents
assert git("rev-parse", manifest["merge_head"] + "^{tree}") == manifest["merge_tree"]
assert parents == [manifest["merge_head"]]
base, ours, theirs, combined = (entries(manifest[key]) for key in ("base", "pr_head", "main", "merge_head"))
paths = sorted(set(base) | set(ours) | set(theirs) | set(combined))
main_only = []
head_only = []
overlap = []
for path in paths:
    b, o, t, c = (values.get(path) for values in (base, ours, theirs, combined))
    if o == b:
        assert c == t, ("main preservation", path, c, t)
        if t != b:
            main_only.append(path)
    elif t == b:
        assert c == o, ("feature preservation", path, c, o)
        head_only.append(path)
    elif o == t:
        assert c == o, ("same change preservation", path)
    else:
        overlap.append(path)
        assert path in manifest["overlap"], path
        assert hashlib.sha256((source / path).read_bytes()).hexdigest() == manifest["resolved_sha256"][path]
assert sorted(overlap) == sorted(manifest["overlap"])
assert len(main_only) == manifest["expected_main_only"], len(main_only)
assert len(head_only) == manifest["expected_head_only"], len(head_only)
final = entries(manifest["head"])
ratchet = manifest["ratchet_update"]
assert set(final) == set(combined), "follow-up changed tree membership"
assert [path for path in sorted(final) if final[path] != combined[path]] == [ratchet["path"]]
before = subprocess.check_output(["git", "show", manifest["merge_head"] + ":" + ratchet["path"]], cwd=source)
assert hashlib.sha256(before).hexdigest() == ratchet["before_sha256"]
expected = before.decode()
for row in ratchet["rows"]:
    old = str(row["line"]) + " " + row["before"] + "\n"
    new = str(row["line"]) + " " + row["after"] + "\n"
    assert expected.count(old) == 1, old
    expected = expected.replace(old, new)
observed = (source / ratchet["path"]).read_bytes()
assert observed == expected.encode(), "follow-up changed more than the five triaged rows"
assert hashlib.sha256(observed).hexdigest() == ratchet["after_sha256"]
cursor = (source / "internal/query/session/cursor.go").read_text()
for token in (
    "var _ catalogrel.RoleProvider = cursorSettingsRuntime{}",
    "catalogScanDependencies(options.Catalog, options.Environment.Catalog)",
    "environment.Native.Database, _ = environment.Catalog.(model.DatabaseRuntime)",
    "if cursor.holdable && !cursor.failed {",
    "cursor.failed = true",
):
    assert token in cursor, token
assert cursor.count("routineAtomicStatement(txn.WithLockTimeout") == 3
assert cursor.count('Message: fmt.Sprintf("portal %q cannot be run", cursor.name)') == 2
with tempfile.TemporaryDirectory(prefix="supersql-merge-", dir=os.environ["RUNNER_TEMP"]) as temporary:
    worktree = Path(temporary) / "source"
    subprocess.run(["git", "worktree", "add", "--detach", str(worktree), manifest["pr_head"]], cwd=source, check=True)
    try:
        result = subprocess.run(
            ["git", "-c", "user.name=Supersql CI", "-c", "user.email=ci@example.invalid",
             "merge", "--no-commit", "--no-ff", manifest["main"]],
            cwd=worktree, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        (evidence / "merge.log").write_text(result.stdout)
        assert result.returncode in (0, 1), result.stdout
        conflicts = git("diff", "--name-only", "--diff-filter=U", cwd=worktree).splitlines()
        assert set(conflicts) <= set(manifest["overlap"]), conflicts
        if result.returncode == 1:
            assert conflicts, result.stdout
        for path in manifest["overlap"]:
            if path == "internal/query/session/cursor.go" and path not in conflicts:
                assert (worktree / path).read_bytes() == (source / path).read_bytes(), "automatic cursor merge differs"
            (worktree / path).write_bytes((source / path).read_bytes())
            subprocess.run(["git", "add", "--", path], cwd=worktree, check=True)
        assert git("write-tree", cwd=worktree) == manifest["merge_tree"], "native Git reconciliation differs"
        (worktree / ratchet["path"]).write_bytes(observed)
        subprocess.run(["git", "add", "--", ratchet["path"]], cwd=worktree, check=True)
        assert git("write-tree", cwd=worktree) == manifest["tree"], "triaged follow-up differs"
    finally:
        subprocess.run(["git", "worktree", "remove", "--force", str(worktree)], cwd=source, check=True)
assert not git("status", "--porcelain")
record = {"manifest": manifest, "parents": parents, "main_only_paths": main_only,
          "head_only_paths": head_only, "overlap_paths": overlap, "git_conflicts": conflicts,
          "native_merge_tree": manifest["merge_tree"], "final_tree": manifest["tree"],
          "merge_parents": merge_parents, "ratchet_update": ratchet, "source_clean": True}
(evidence / "merge-identity.json").write_text(json.dumps(record, indent=2) + "\n")
print("PRIVATE_MERGE_IDENTITY " + json.dumps(record, sort_keys=True), flush=True)

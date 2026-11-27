from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
from typing import BinaryIO, cast
from email.message import Message
from io import BytesIO
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen
from zipfile import ZipFile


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
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def output_text(value: str | bytes | None) -> str:
    if value is None:
        return ""
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value



workspace = Path.cwd()
proof = workspace / "proof/ci-tools/supersql-grouped-direct-r25"
source = workspace / "source"
output = Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-completion-r25"
output.mkdir(exist_ok=False)
manifest = mapping(json.loads((proof / "completion.json").read_text(encoding="utf-8")))
assert sha(Path(__file__).read_bytes()) == manifest["driver_sha256"]
assert sha((workspace / "proof/.github/workflows/supersql-grouped-direct-r25.yml").read_bytes()) == manifest["workflow_sha256"]
assert sha((proof / "source-index.json").read_bytes()) == manifest["source_index_sha256"]
index = [mapping(item) for item in sequence(json.loads((proof / "source-index.json").read_text(encoding="utf-8")))]
assert len(index) == 3432
original = {string(item["path"]): (source / string(item["path"])).read_bytes() for item in index}
candidate: dict[str, bytes] = {}
results: list[dict[str, object]] = []
identities: list[dict[str, object]] = []
status = "incomplete"
environment: dict[str, str] = dict(os.environ)
environment.pop("PROOF_GITHUB_TOKEN")
environment.update(
    GOENV="off", GOCACHEPROG="", GOTOOLCHAIN="local", GOMAXPROCS="4",
    GOFLAGS="-p=4", CGO_ENABLED="0",
    GOCACHE=str(Path(os.environ["RUNNER_TEMP"]) / "supersql-grouped-direct-completion-cache-r25"),
)
reused_results: list[dict[str, object]] = []


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req: Request, fp: BinaryIO, code: int, msg: str, headers: Message, newurl: str) -> Request | None:
        return None


def authenticated_artifact() -> bytes:
    receipt = mapping(manifest["execution"])
    headers = {"Authorization": f"Bearer {os.environ['PROOF_GITHUB_TOKEN']}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    endpoint = f"https://api.github.com/repos/gosuda/supersql-alpha/actions/artifacts/{receipt['artifact']}"
    with build_opener(NoRedirect()).open(Request(endpoint, headers=headers), timeout=60) as response:
        metadata = mapping(json.loads(response.read()))
    workflow = mapping(metadata["workflow_run"])
    assert metadata["id"] == receipt["artifact"] and metadata["size_in_bytes"] == receipt["artifact_size"]
    assert metadata["digest"] == "sha256:" + string(receipt["artifact_zip_sha256"])
    assert workflow["id"] == receipt["run"] and workflow["head_sha"] == receipt["producer"]
    assert metadata["expired"] is False
    write_json(output / "verified-artifact-metadata.json", metadata)
    try:
        with build_opener(NoRedirect()).open(Request(endpoint + "/zip", headers=headers), timeout=60) as response:
            data = response.read()
    except HTTPError as error:
        if error.code != 302:
            raise
        location = error.headers.get("Location")
        error.close()
        if location is None or urlparse(location).scheme != "https":
            raise RuntimeError("artifact redirect is not HTTPS")
        # The storage request deliberately has no GitHub Authorization header.
        with urlopen(Request(location), timeout=60) as response:
            data = response.read()
    assert len(data) == receipt["artifact_size"] and sha(data) == receipt["artifact_zip_sha256"]
    (output / "verified-execution-artifact.zip").write_bytes(data)
    print("GROUPED_DIRECT_VERIFIED_ARTIFACT " + json.dumps({"id": receipt["artifact"], "run": receipt["run"], "producer": receipt["producer"], "zip_sha256": sha(data), "size": len(data)}), flush=True)
    return data


def git(*args: str, extra_env: dict[str, str] | None = None, data: bytes | None = None) -> str:
    env = dict(environment)
    if extra_env is not None:
        env.update(extra_env)
    return subprocess.check_output(["git", *args], cwd=source, env=env, input=data).decode().strip()


def tree_of(changes: dict[str, bytes]) -> str:
    tree_index = output / "identity.git-index"
    tree_index.unlink(missing_ok=True)
    env = {"GIT_INDEX_FILE": str(tree_index)}
    git("read-tree", "HEAD", extra_env=env)
    records: list[str] = []
    for name, data in changes.items():
        blob = git("hash-object", "-w", "--stdin", data=data)
        records.append(f"100644 {blob}\t{name}\n")
    if records:
        git("update-index", "--index-info", extra_env=env, data="".join(records).encode())
    tree = git("write-tree", extra_env=env)
    tree_index.unlink()
    return tree


def identity(label: str, changes: dict[str, bytes]) -> str:
    source_identity = mapping(manifest["source"])
    assert git("rev-parse", "HEAD") == source_identity["head"] and git("rev-parse", "HEAD^{tree}") == source_identity["tree"]
    blobs: list[dict[str, str]] = []
    for name, expected in (original | changes).items():
        data = (source / name).read_bytes()
        assert data == expected, (label, name)
        blobs.append({"path": name, "mode": "100644", "sha": hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest(), "sha256": sha(data)})
    assert set(git("ls-files", "--others", "--exclude-standard").splitlines()) == set(changes) - set(original)
    assert set(git("diff", "--name-only").splitlines()) == {name for name in changes if name in original and changes[name] != original[name]}
    blobs.sort(key=lambda item: item["path"])
    encoded = (json.dumps(blobs, sort_keys=True, separators=(",", ":")) + "\n").encode()
    (output / f"{label}-source-index.json").write_bytes(encoded)
    tree = tree_of(changes)
    entry: dict[str, object] = {"label": label, "tree": tree, "tracked_blobs": len(blobs), "source_index_sha256": sha(encoded)}
    identities.append(entry)
    print("GROUPED_DIRECT_COMPLETION_IDENTITY " + json.dumps(entry, sort_keys=True), flush=True)
    return tree


def run(name: str, command: list[str]) -> str:
    started = time.monotonic()
    print("COMMAND " + name + " " + json.dumps(command), flush=True)
    timed_out = False
    raw_exit: int | None
    try:
        result = subprocess.run(command, cwd=source, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", check=False, timeout=900)
        raw_exit, text = result.returncode, result.stdout
    except subprocess.TimeoutExpired as error:
        timed_out = True
        raw_exit, text = None, output_text(error.stdout)
    entry: dict[str, object] = {"name": name, "command": command, "raw_exit": raw_exit, "timed_out": timed_out, "seconds": time.monotonic() - started, "log_sha256": sha(text.encode())}
    (output / f"{name}.log").write_text(text, encoding="utf-8")
    results.append(entry)
    print(text, end="", flush=True)
    print("GROUPED_DIRECT_COMPLETION_RESULT " + json.dumps(entry, sort_keys=True), flush=True)
    assert not timed_out and raw_exit == 0, name
    return text


try:
    identity("initial", {})
    for item in index:
        data = original[string(item["path"])]
        assert item["mode"] == "100644"
        assert hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest() == item["sha"]
    archive_data = authenticated_artifact()
    with ZipFile(BytesIO(archive_data)) as archive:
        partial = mapping(json.loads(archive.read("partial-results.json")))
        previous = [mapping(item) for item in sequence(partial["results"])]
        required = [mapping(item) for item in sequence(mapping(manifest["execution"])["required_commands"])]
        assert len(previous) == len(required) == 22
        assert [item["name"] for item in previous] == [item["name"] for item in required]
        for actual, expected in zip(previous, required, strict=True):
            assert actual["command"] == expected["command"]
            assert actual["accepted"] is True and actual["timed_out"] is False
            assert actual["raw_exit"] == actual["expected_exit"] == expected["expected_exit"]
            name = string(actual["name"])
            assert sha(archive.read(name + ".log")) == actual["log_sha256"] == expected["log_sha256"]
        reused_results = previous
        source_index = archive.read("permanent-source-source-index.json")
        assert sha(source_index) == manifest["compiled_index_sha256"]
        source_records = [mapping(item) for item in sequence(json.loads(source_index))]
        assert len(source_records) == 3435
        by_path = {string(item["path"]): item for item in source_records}
        compiled = [mapping(item) for item in sequence(manifest["compiled_files"])]
        assert len(compiled) == 13
        for entry in compiled:
            path = string(entry["path"])
            data = archive.read("candidate-files/" + path)
            assert sha(data) == entry["sha256"] == by_path[path]["sha256"]
            candidate[path] = data
            (source / path).write_bytes(data)
        assert set(by_path) == set(original) | set(candidate)
        for path, expected in by_path.items():
            data = (source / path).read_bytes()
            assert sha(data) == expected["sha256"]
            assert hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest() == expected["sha"]
    assert identity("authenticated-compiled-source", candidate) == manifest["compiled_tree"]
    assert identities[-1]["source_index_sha256"] == manifest["compiled_index_sha256"]
    assert run("cache-program", ["go", "env", "GOCACHEPROG"]).strip() == ""
    assert run("go-version", ["go", "version"]).strip() == "go version go1.27.3 linux/amd64"
    expected_docs: dict[str, bytes] = {}
    for item in sequence(manifest["generated_files"]):
        entry = mapping(item)
        path = string(entry["path"])
        data = (proof / string(entry["proof_path"])).read_bytes()
        assert sha(data) == entry["sha256"]
        expected_docs[path] = data
    assert len(expected_docs) == 2
    transformed = {path: original[path].decode() for path in expected_docs}
    edits = [mapping(item) for item in sequence(manifest["generated_edits"])]
    assert len(edits) == 4
    for edit in edits:
        path, before, after = string(edit["path"]), string(edit["before"]), string(edit["after"])
        assert transformed[path].count(before) == 1
        transformed[path] = transformed[path].replace(before, after)
    assert {path: text.encode() for path, text in transformed.items()} == expected_docs
    print("GROUPED_DIRECT_EXACT_GENERATED_EDITS " + json.dumps(edits, sort_keys=True), flush=True)
    run("generate-bind-builtin", ["go", "generate", "./internal/query/bind", "./internal/query/builtin"])
    run("generate-docs", ["go", "run", "./internal/tools/docgen"])
    for path, expected in expected_docs.items():
        assert (source / path).read_bytes() == expected, path
        candidate[path] = expected
        print("GROUPED_DIRECT_GENERATED_FILE " + json.dumps({"path": path, "sha256": sha(expected), "content": expected.decode()}, ensure_ascii=True), flush=True)
    assert len(candidate) == 15
    assert identity("final-generated-source", candidate) == manifest["final_tree"]
    run("check-generated-docs", ["go", "run", "./internal/tools/docgen", "-check"])
    go_files = [path for path in candidate if path.endswith(".go")]
    assert run("format-check", ["gofmt", "-l", *go_files]) == ""
    run("whitespace-check", ["git", "diff", "--check", "HEAD", string(manifest["final_tree"])])
    assert identity("final-verified-source", candidate) == manifest["final_tree"]
    status = "Generated-doc completion verified. All thirteen compiled/test paths are byte-identical to authenticated execution artifact; the only final additions are four generated line references in two docs. Earlier workflow remains recorded as failure."
finally:
    for path, data in original.items():
        (source / path).write_bytes(data)
    for path in set(candidate) - set(original):
        (source / path).unlink(missing_ok=True)
    identity("final-restored-original", {})
    assert git("status", "--porcelain") == ""
    report = {"schema": 1, "status": status, "manifest": manifest, "results": results, "identities": identities, "reused_execution_results": reused_results, "files": [{"path": path, "sha256": sha(data)} for path, data in candidate.items()]}
    write_json(output / "report.json", report)
    print("GROUPED_DIRECT_COMPLETION_REPORT " + json.dumps(report, sort_keys=True), flush=True)

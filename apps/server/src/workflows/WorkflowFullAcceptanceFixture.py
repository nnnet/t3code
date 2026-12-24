"""Runs the pinned OpenViking HTTP service against an isolated synthetic workspace."""
import contextlib
import csv
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import resource
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import threading
import time
from urllib.parse import urlencode


BASE = "viking://resources/same-project"
RESOURCES = {name: f"{BASE}/{name}.md" for name in ("own", "shared", "private")}
ROOT_SOCKET = "ov.sock"
REVISION = "c37c208b955988e50a0728f29b03705641cfd3fc"


def serve():
    # Seed ACL-compatible index rows without a remote embedding provider. Acceptance searches scan
    # the real storage with strict grep and do not use these fixture vectors.
    class SeedVectors(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/v1/embeddings":
                return self.send_error(404)
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            inputs = data["input"] if isinstance(data["input"], list) else [data["input"]]
            body = json.dumps({
                "object": "list", "model": "offline-fixture",
                "data": [{"object": "embedding", "index": i, "embedding": [0.125] * 32}
                         for i in range(len(inputs))],
                "usage": {"prompt_tokens": 0, "total_tokens": 0},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    import uvicorn
    with http.server.ThreadingHTTPServer(("127.0.0.1", 32103), SeedVectors) as embedding:
        threading.Thread(target=embedding.serve_forever, daemon=True).start()
        uvicorn.run("openviking.server.app:create_app", factory=True, uds=ROOT_SOCKET, access_log=False)


class UnixHttp(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(ROOT_SOCKET)


def request(method, path, key=None, *, body=None, params=None, headers=None, expected=200):
    connection = UnixHttp("ov-fixture", timeout=8)
    try:
        connection.request(method, path + ("?" + urlencode(params) if params else ""),
                           json.dumps(body) if body is not None else None,
                           {**({"X-API-Key": key} if key else {}),
                            **({"Content-Type": "application/json"} if body is not None else {}),
                            **(headers or {})})
        with connection.getresponse() as response:
            data = json.loads(response.read())
            if expected is None:
                return {"status": response.status, "result": data.get("result") if response.status == 200 else None}
            if response.status != expected:
                error = data.get("error", {})
                detail = error.get("message", "") if isinstance(error, dict) else ""
                raise AssertionError(f"{method} {path}: expected {expected}, got {response.status}: {detail}")
            return data.get("result") if expected == 200 else None
    finally:
        connection.close()


@contextlib.contextmanager
def isolated_provider(root):
    source = Path(os.environ["T3_OV_SOURCE"]).resolve(strict=True)
    python = Path(os.environ["T3_OV_PYTHON"]).absolute()
    revision = os.environ["T3_OV_REVISION"]
    git = ["/usr/bin/git", "-C", str(source)]
    env = {"PATH": "/usr/bin:/bin", "GIT_OPTIONAL_LOCKS": "0"}
    head = subprocess.check_output(git + ["rev-parse", "HEAD"], env=env, text=True).strip()
    if revision != REVISION or head != revision or not python.is_relative_to(source):
        raise AssertionError("OpenViking source, interpreter or revision did not match the pinned candidate")
    if subprocess.check_output(git + ["status", "--porcelain", "--untracked-files=no"], env=env):
        raise AssertionError("OpenViking dependency has tracked changes")
    native = tuple(python.parent.parent.glob("lib/python*/site-packages/openviking/lib"))
    if len(native) != 1 or not (native[0] / "ragfs_python.abi3.so").is_file():
        raise AssertionError("The pinned OpenViking venv does not contain its native RAGFS binding")
    snapshot = root / "pinned-source"
    snapshot.mkdir()
    # Overlay only the already-installed native modules. Import all Python code from the pinned tree.
    archive = root / "provider-source.tar"
    with archive.open("wb") as stream:
        subprocess.run(git + ["archive", revision, "openviking", "openviking_cli"],
                       env=env, stdout=stream, check=True)
    with tarfile.open(archive) as stream:
        stream.extractall(snapshot, filter="data")
    archive.unlink()
    for location in ("lib", "storage/vectordb/engine"):
        destination = snapshot / "openviking" / location
        destination.mkdir(parents=True, exist_ok=True)
        for binary in (native[0].parent / location).glob("*.so"):
            shutil.copyfile(binary, destination / binary.name)

    key = secrets.token_hex(24)
    config = root / "ov.conf"
    config.touch(mode=0o600)
    config.write_text(json.dumps({
        "enable_default_resources": False,
        "enable_watch_scheduler": False,
        "gateway": {"enabled": False},
        "storage": {"workspace": str(root / "storage"), "agfs": {"backend": "local"},
                    "vectordb": {"backend": "local"}},
        "embedding": {"dense": {"provider": "openai", "model": "offline-fixture",
                                "dimension": 32, "api_key": "unused-test",
                                "api_base": "http://127.0.0.1:32103/v1"}},
        "vlm": {"provider": "openai", "model": "offline-fixture", "api_key": "unused-test",
                "api_base": "http://127.0.0.1:1/v1"},
        "server": {"auth_mode": "api_key", "root_api_key": key, "roles": ["api", "queue_worker"],
                   "gc_freeze_on_startup": False, "executor_threads": 4},
    }))
    command = [
        "/usr/bin/bwrap", "--unshare-all", "--unshare-user", "--disable-userns",
        "--die-with-parent", "--cap-drop", "ALL", "--clearenv", "--dev", "/dev", "--proc", "/proc",
        "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
        "--size", "33554432", "--tmpfs", "/tmp",
        "--ro-bind", str(source), str(source),
        "--bind", str(root), str(root),
        "--ro-bind", str(snapshot), str(snapshot),
        "--ro-bind", str(Path(__file__).resolve()), "/provider-fixture.py",
        "--setenv", "PATH", "/usr/bin", "--setenv", "HOME", "/tmp",
        "--setenv", "PYTHONPATH", str(snapshot),
        "--setenv", "LITELLM_LOCAL_MODEL_COST_MAP", "True",
        "--setenv", "OPENVIKING_CONFIG_FILE", str(config),
        "--chdir", str(root), "--",
        str(python), "-B", "/provider-fixture.py", "serve",
    ]
    with (root / "openviking.log").open("w") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env={})
        try:
            until = time.monotonic() + 15
            while process.poll() is None and time.monotonic() < until:
                try:
                    request("GET", "/health")
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    time.sleep(0.05)
            else:
                raise AssertionError(f"OpenViking never became ready; see {root / 'openviking.log'}")
            os.chmod(ROOT_SOCKET, 0o600)
            yield key
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def seed(root_key):
    users, markers = {}, {}
    for account, labels in (("north", ("a", "b")), ("south", ("foreign",))):
        result = request("POST", "/api/v1/admin/accounts", root_key, body={
            "account_id": account, "admin_user_id": "owner",
            "settings": {"acl": {"enabled": True, "strict_metadata_visibility": True}},
        })
        owner = result["user_key"]
        registered = {}
        for label in labels:
            user_id = "reader" if label in ("a", "foreign") else "recipient"
            person = request("POST", f"/api/v1/admin/accounts/{account}/users", owner,
                             body={"user_id": user_id, "role": "user"})
            registered[label] = (account, user_id, person["user_key"])
        users.update(registered)
        strict = request("GET", f"/api/v1/admin/accounts/{account}/configuration", owner)
        assert strict["settings"]["acl"] == {"enabled": True, "strict_metadata_visibility": True}
        request("POST", "/api/v1/fs/mkdir", owner, body={"uri": BASE})
        markers[account] = {}
        for name, uri in RESOURCES.items():
            marker = f"synthetic-{secrets.token_hex(10)}"
            markers[account][name] = marker
            request("POST", "/api/v1/content/write", owner, body={
                "uri": uri, "mode": "create", "content": marker,
                "processing_mode": "vectors_only", "wait": True,
            })
            allow = list(registered.values()) if name == "shared" else (
                list(registered.values())[:1] if name == "own" else []
            )
            request("PUT", "/api/v1/acl", owner, body={
                "uri": uri, "acl_mode": "restricted",
                "entries": [{"principal": f"user:{user_id}", "level": "read"}
                            for _, user_id, _ in allow],
            })
        users[f"{account}-owner"] = (account, "owner", owner)
    return users, markers


def read(key, uri, expected=200, headers=None):
    return request("GET", "/api/v1/content/read", key, params={"uri": uri}, expected=expected,
                   headers=headers)


@contextlib.contextmanager
def operator_proxy(users, root, release_pending):
    token = secrets.token_hex(24)
    receipts = []
    profiles = {"a": "a", "shared": "a", "b": "b", "c": "foreign", "revoked": "b", "pending": "b"}

    def operation(role, op, target):
        account, user, key = users[profiles[role]]
        if op == "read" and target in RESOURCES:
            if role == "shared" and target != "shared":
                return {"status": 403, "result": None}
            result = read(key, RESOURCES[target], None)
        elif op == "search" and target == "project":
            result = request("POST", "/api/v1/search/grep", key, expected=None, body={
                "uri": BASE, "pattern": "synthetic-", "files_with_matches": True, "strict": True,
            })
        elif op == "list" and target == "project":
            result = request("GET", "/api/v1/fs/ls", key, expected=None,
                             params={"uri": BASE, "simple": "true"})
        else:
            return {"status": 403, "result": None}
        receipts.append({"role": role, "account": account, "user": user, "operation": op,
                         "target": target, "status": result["status"]})
        return result

    class Proxy(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.headers.get("Authorization") != "Bearer " + token:
                return self.send_error(403)
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size < 4096:
                return self.send_error(400)
            data = json.loads(self.rfile.read(size))
            if (self.path in ("/operation", "/tool") and set(data) == {"role", "op", "target"}
                    and data["role"] in profiles):
                role, op, target = data["role"], data["op"], data["target"]
                if op == "audit" and target == "project" and role == "b":
                    reply = {name: operation(role, item, subject) for name, item, subject in (
                        ("shared", "read", "shared"), ("denied", "read", "own"),
                        ("search", "search", "project"), ("list", "list", "project"),
                    )}
                else:
                    reply = operation(role, op, target)
                    if (self.path == "/tool" and role == "pending" and
                            (op, target, reply["status"]) == ("read", "shared", 200)):
                        proof = root / "pending-tool.tmp"
                        proof.write_text(json.dumps({"role": role, "operation": op, "status": 200,
                                                     "target": target, "responseReleased": False,
                                                     "observedAt": time.monotonic()}))
                        proof.rename(root / "pending-tool.json")
                        if not release_pending.wait(15):
                            return self.send_error(504)
            elif (self.path == "/operator" and set(data) == {"role", "allow"}
                  and data["role"] in ("a", "b") and type(data["allow"]) is bool):
                key = users["north-owner"][2]
                grant = [{"principal": f"user:{user}", "level": "read"}
                         for role, user in (("a", "reader"), ("b", "recipient"))
                         if data["role"] != role or data["allow"]]
                request("PUT", "/api/v1/acl", key, body={
                    "uri": RESOURCES["shared"], "acl_mode": "restricted", "entries": grant,
                })
                reply = {"status": 200}
            else:
                return self.send_error(403)
            body = json.dumps(reply).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except BrokenPipeError:
                if data.get("role") != "pending":
                    raise

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            bindings = {role: [users[label][0], users[label][1],
                               hashlib.sha256(users[label][2].encode()).hexdigest()]
                        for role, label in profiles.items()}
            yield {"port": server.server_port, "token": token, "bindings": bindings}, receipts
        finally:
            server.shutdown()
            thread.join(timeout=3)


def run_matrix(root, markers, proxy, receipts, release_pending):
    repo = Path(__file__).resolve().parents[4]
    script = Path(__file__).with_suffix(".ts")
    node = repo / ".pcc/tools/node/bin/node"
    revision = subprocess.check_output(
        ["/usr/bin/git", "-C", repo, "rev-parse", "HEAD"], text=True).strip()
    tree = subprocess.check_output(
        ["/usr/bin/git", "-C", repo, "write-tree"], text=True).strip()
    index_matches = subprocess.run(
        ["/usr/bin/git", "-C", repo, "diff", "--quiet"], check=False).returncode == 0
    matrix = [{"case": i, "candidate": REVISION, "t3Base": revision, "workflowVersion": 1,
               "t3Tree": tree if index_matches else None,
               "outcome": "unproven", "evidence": [], "failure": "No terminal receipt"}
              for i in range(1, 8)]
    started = time.monotonic()
    phases = []
    manifests = {}
    for label, version, probe in (("pinned-v1", 1, 1), ("pinned-v2", 2, 2), ("changed-v1", 1, 101)):
        path = root / (label + ".json")
        serialized = json.dumps({"version": version, "probe": probe}).encode()
        path.write_bytes(serialized)
        path.chmod(0o444)
        manifests[label] = (path, hashlib.sha256(serialized + b"\0" + script.read_bytes()).hexdigest())

    def record():
        report = {"matrix": matrix, "workerPhases": phases, "providerReceipts": receipts,
                  "elapsedMs": round((time.monotonic() - started) * 1000),
                  "peakChildKiB": resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss}
        (root / "matrix.json").write_text(json.dumps(report, indent=2))
        with (root / "matrix.csv").open("w") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(matrix[0]))
            writer.writeheader()
            writer.writerows(matrix)

    def worker(phase, prior=None):
        begin = time.monotonic()
        state = root / (phase + ".json")
        log_path = root / (phase + ".log")
        env = {k: v for k, v in os.environ.items()
               if k.startswith("T3_CLAUDE_LOCAL_") or k == "PATH"}
        label = {"upgrade": "pinned-v2", "changed-build": "changed-v1"}.get(phase, "pinned-v1")
        manifest, digest = manifests[label]
        env["T3_FULL_ACCEPTANCE_CONTROL"] = json.dumps({
            "root": str(root), "state": str(state), "phase": phase, "prior": prior,
            "proxy": proxy, "markers": markers, "definitionPath": str(manifest), "buildDigest": digest,
        })
        with log_path.open("w") as log:
            process = subprocess.Popen([node, script],
                                       cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
                                       start_new_session=True)
            try:
                deadline = time.monotonic() + 85
                pending = root / "pending-tool.json"
                def ready():
                    return state.is_file() and (phase != "before-crash" or pending.is_file())
                while not ready() and process.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                if not ready():
                    raise AssertionError(f"{phase} published incomplete receipts; see {log_path}")
                phase_result = json.loads(state.read_text())
                if phase == "before-crash":
                    phase_result["pendingTool"] = json.loads(pending.read_text())
                    observed = phase_result["pendingTool"].pop("observedAt")
                    if time.monotonic() - observed >= 6:
                        raise AssertionError("The pending call was not killed before the broker timeout")
                    os.killpg(process.pid, signal.SIGKILL)
                code = process.wait(timeout=10)
                if phase == "before-crash":
                    release_pending.set()
                phases.append({"phase": phase, "elapsedMs": round((time.monotonic() - begin) * 1000),
                               "pid": process.pid, "exit": code, "evidence": str(state),
                               "definition": label, "buildDigest": digest})
                if code != (-9 if phase == "before-crash" else 0):
                    raise AssertionError(f"{phase} exited with {code}; see {log_path}")
                return phase_result
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)

    try:
        before = worker("before-crash")
        for key, evidence in before["controls"].items():
            row = matrix[int(key) - 1]
            row.update(outcome="pass", evidence=evidence, failure="")
        upgrade = worker("upgrade", before)
        changed = worker("changed-build", before)
        unmarked = worker("unmarked", before)
        rebound = worker("rebind", before)
        (root / "approval-v1").write_text("operator approves pinned v1 checkpoint only\n")
        rollback = worker("rollback", before)
        if len({item["pid"] for item in phases}) != 6:
            raise AssertionError("Expected six distinct workflow worker processes")
        assert before["buildDigest"] == rollback["buildDigest"] != changed["buildDigest"]
        assert upgrade["buildDigest"] != rollback["buildDigest"]
        matrix[0].update(outcome="pass", failure="", evidence=[
            before["checkpoint"], before["pendingTool"], upgrade, changed, unmarked, rebound, rollback,
            "SIGKILL with committed checkpoint and pending tool call; same pinned build explicitly restored",
        ])
        matrix[1]["evidence"].append(rebound)
        matrix[5]["evidence"].extend([rebound, unmarked])
    except Exception as error:
        for row in matrix:
            if row["outcome"] == "unproven":
                row["failure"] = str(error)
        raise
    finally:
        record()
    print(json.dumps({"matrix": str(root / "matrix.json")}), flush=True)


def main(root):
    os.chdir(root)
    with isolated_provider(root) as root_key:
        users, markers = seed(root_key)
        north = read(users["a"][2], RESOURCES["shared"])
        south = read(users["foreign"][2], RESOURCES["shared"])
        assert markers["north"]["shared"] in json.dumps(north)
        assert markers["south"]["shared"] in json.dumps(south)
        read(users["b"][2], RESOURCES["own"], 403)
        read(users["b"][2], RESOURCES["own"], 403, {
            "X-OpenViking-User": "reader", "X-OpenViking-Account": "south",
        })
        read(users["b"][2], RESOURCES["own"], 401, {"X-API-Key": "invented-token"})
        release_pending = threading.Event()
        with operator_proxy(users, root, release_pending) as (proxy, receipts):
            try:
                run_matrix(root, markers, proxy, receipts, release_pending)
            finally:
                release_pending.set()


if __name__ == "__main__":
    if sys.argv[1:] == ["serve"]:
        serve()
    else:
        main(Path(sys.argv[1]).resolve(strict=True))

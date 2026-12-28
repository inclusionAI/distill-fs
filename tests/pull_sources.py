# SPDX-License-Identifier: Apache-2.0
"""Run on an isolated Linux host with FUSE, OpenSSL and nydus-image 2.4."""

import argparse
import contextlib
import hashlib
import json
import os
import re
import ssl
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MIB = 1 << 20


def certificates(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, stderr=subprocess.PIPE)

    openssl(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=TestCA",
        "-keyout",
        "ca.key",
        "-out",
        "ca",
    )
    openssl(
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=localhost",
        "-keyout",
        "key",
        "-out",
        "request",
    )
    (root / "ext").write_text("subjectAltName=IP:127.0.0.1\n")
    openssl(
        "x509",
        "-req",
        "-in",
        "request",
        "-CA",
        "ca",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-out",
        "cert",
        "-extfile",
        "ext",
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(root / "cert", root / "key")
    context.load_verify_locations(root / "ca")
    context.verify_mode = ssl.CERT_REQUIRED
    return context


class BlobHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def respond(self):
        state = self.server.state
        role = self.server.role
        state["calls"].append((role, self.command, self.headers.get("Range")))
        if role != "origin" and (
            self.headers.get("Authorization")
            or self.headers.get("Host") != state["host"]
        ):
            state["violation"] = True
            return self.send_error(403)
        match = re.fullmatch(r"/v2/team/image/blobs/sha256:([0-9a-f]{64})", self.path)
        if not match:
            return self.send_error(404)
        mode = state[role]
        if role in ("local", "old") and "parent" in state:
            if (role == "old") != (match[1] == state["parent"]):
                return self.send_error(404)
        if isinstance(mode, int):
            return self.send_error(mode)
        if self.command == "GET" and "parent" in state:
            state["served"].add((role, match[1]))
        path = state["blobs"] / match[1]
        size = path.stat().st_size
        start, end = 0, size - 1
        if self.command == "GET":
            span = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
            if not span:
                return self.send_error(416)
            start, end = int(span[1]), min(end, int(span[2]))
            self.send_response(206)
            pos = start + int(mode == "wrong_range")
            self.send_header("Content-Range", f"bytes {pos}-{end}/{size}")
        else:
            self.send_response(200)
        digest = "0" * 64 if mode == "wrong_digest" else match[1]
        self.send_header("Docker-Content-Digest", "sha256:" + digest)
        self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        if self.command == "GET":
            with path.open("rb") as blob:
                blob.seek(start)
                try:
                    while blob.tell() <= end:
                        chunk = blob.read(min(end - blob.tell() + 1, MIB))
                        if not chunk:
                            raise EOFError
                        self.wfile.write(chunk)
                except (ConnectionError, ssl.SSLError):
                    pass  # The reader rejects deliberately malformed replies.

    do_GET = do_HEAD = respond


@contextlib.contextmanager
def serve(state, role, tls):
    with ThreadingHTTPServer(("127.0.0.1", 0), BlobHandler) as server:
        server.state, server.role = state, role
        if tls:
            server.socket = tls.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(
            target=server.serve_forever, args=(0.05,), daemon=True
        )
        thread.start()
        try:
            yield "127.0.0.1:" + str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


@contextlib.contextmanager
def mount(binary, root, work, config, dedup, proxy=False):
    mnt = work / "mnt"
    mnt.mkdir()
    env = {**os.environ, "TMPDIR": str(work)}
    # Avoid depending on developer or CI proxy settings.
    for key in list(env):
        if key.lower() in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
            del env[key]
    if proxy:
        env.update(http_proxy="http://127.0.0.1:1", no_proxy="localhost")
    env.pop("SANDBOXD_PULL_CONFIG", None)
    if config is not None:
        env["SANDBOXD_PULL_CONFIG"] = str(work / "pull.json")
        (work / "pull.json").write_text(config)
    args = [
        binary,
        "mount",
        "--src",
        "nydus",
        "--name",
        "test-image",
        "--bootstrap",
        root / "bootstrap",
        "--cfg",
        root / "backend",
        "--mountpoint",
        mnt,
    ]
    if dedup:
        for name in ("chunk-db-dir", "image-meta-dir"):
            (work / name).mkdir()
            args += ["--" + name, work / name]
    with (work / "log").open("w+b") as log:
        proc = subprocess.Popen(args, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("mount process exited early")
                if os.path.ismount(mnt):
                    break
                time.sleep(0.05)
            else:
                raise TimeoutError("mount timed out")
            yield mnt / "hello"
        except Exception:
            log.seek(max(log.seek(0, 2) - 1600, 0))
            print(log.read(1600).decode(errors="replace"))
            raise
        finally:
            if os.path.ismount(mnt):
                subprocess.run(["umount", mnt], check=True, timeout=10)
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
        if proc.returncode:
            raise RuntimeError(f"mount exited with {proc.returncode}")


def exercise(args, root, state, config, version, dedup, expected):
    # Each case starts with a fresh mount, filecache and ChunkDB.
    cases = [
        ("disabled", None, "ok", "ok", "ok", "ok", ["origin"]),
        ("invalid", "{", "ok", "ok", "ok", "ok", ["origin"]),
        (
            "unlisted",
            json.dumps(dict(config, repositories=[])),
            "ok",
            "ok",
            "ok",
            "ok",
            ["origin"],
        ),
        (
            "missing_identity",
            json.dumps(dict(config, key=str(root / "absent"))),
            "ok",
            "ok",
            "ok",
            "ok",
            ["origin"],
        ),
        (
            "single_owner",
            json.dumps(
                dict(config, routes={k: v[:1] for k, v in config["routes"].items()})
            ),
            502,
            404,
            "ok",
            "ok",
            ["df", "local", "origin"],
        ),
        ("cache", json.dumps(config), "ok", 404, 404, 404, ["df"]),
        ("unsynced", json.dumps(config), 502, "ok", 404, 404, ["df", "local"]),
        ("migration", json.dumps(config), 502, 404, "ok", 404, ["df", "local", "old"]),
        (
            "origin",
            json.dumps(config),
            502,
            404,
            404,
            "ok",
            ["df", "local", "old", "origin"],
        ),
        (
            "invalid_reply",
            json.dumps(config),
            "wrong_digest",
            "wrong_range",
            "ok",
            404,
            ["df", "local", "old"],
        ),
        ("late_failure", json.dumps(config), "ok", "ok", 404, 404, ["df", "local"]),
    ]
    if version == "6":
        cases.append(
            ("loopback_proxy", json.dumps(config), "ok", "ok", "ok", "ok", ["origin"])
        )
    for name, cfg, mirror, local, old, origin, order in cases:
        # The same optional endpoints must be completely ignored by native v6.
        if version == "6":
            origin, order = "ok", ["origin"]
        state.update(
            calls=[], violation=False, df=mirror, local=local, old=old, origin=origin
        )
        with tempfile.TemporaryDirectory(dir=root) as temp:
            with mount(
                args.binary, root, Path(temp), cfg, dedup, name == "loopback_proxy"
            ) as file:
                with file.open("rb", buffering=0) as f:
                    assert f.read(1)
                    if name == "late_failure":
                        assert {c[0] for c in state["calls"]} == {order[0]}
                        state["df"] = 502
                        mark = len(state["calls"])
                        f.seek(-4096, 2)
                        assert len(f.read(4096)) == 4096
                        late = state["calls"][mark:]
                        assert [c[0] for c in late if c[1] == "GET"][-1:] == [
                            order[-1]
                        ], late
                    f.seek(0)
                    actual = hashlib.sha256()
                    while chunk := f.read(MIB):
                        actual.update(chunk)
                    assert actual.digest() == expected, name
        sequence = list(dict.fromkeys(c[0] for c in state["calls"]))
        assert sequence == order, (name, sequence, state["calls"][:8])
        assert not state["violation"], name
        print(f"PASS v{version} dedup={dedup} {name} {'>'.join(sequence)}", flush=True)

    # A miss on all sources must surface as a failed read, never zero fill.
    # On v6 a healthy optional endpoint cannot mask a failed origin.
    state.update(
        calls=[],
        violation=False,
        df="ok",
        local=404,
        old=404,
        origin="ok" if version == "6" else 404,
    )
    with tempfile.TemporaryDirectory(dir=root) as temp:
        with mount(args.binary, root, Path(temp), json.dumps(config), dedup) as file:
            with file.open("rb", buffering=0) as f:
                assert f.read(1)
                state["origin" if version == "6" else "df"] = 404
                f.seek(-4096, 2)
                try:
                    f.read(4096)
                except OSError:
                    pass
                else:
                    raise AssertionError("read succeeded despite missing blob")
    order = ["origin"] if version == "6" else ["df", "local", "old", "origin"]
    assert list(dict.fromkeys(c[0] for c in state["calls"])) == order
    assert not state["violation"]
    print(f"PASS v{version} dedup={dedup} all_miss read_error", flush=True)


def run(args, root):
    tls = certificates(root)
    source = root / "source"
    source.mkdir()
    expected = hashlib.sha256()
    with (source / "hello").open("wb") as f:
        for _ in range(18):
            data = os.urandom(MIB)
            expected.update(data)
            f.write(data)
    state = {}
    with contextlib.ExitStack() as stack:
        origin = stack.enter_context(serve(state, "origin", None))
        host = state["host"] = origin.replace("127.0.0.1", "localhost")
        urls = [
            "https://" + stack.enter_context(serve(state, role, tls))
            for role in ("df", "local", "old")
        ]
        key = host + "/team/image"
        config = dict(
            repositories=[key],
            mirrors={host: urls[0]},
            routes={key: urls[1:]},
            **{k: str(root / k) for k in ("cert", "key", "ca")},
        )
        backend = dict(
            host=host,
            repo="team/image",
            scheme="http",
            timeout=5,
            connect_timeout=1,
            retry_limit=0,
            registry_token=os.urandom(12).hex(),
        )
        (root / "backend").write_text(
            json.dumps(dict(type="registry", registry=backend))
        )
        for version in ("5", "6"):
            blobs = state["blobs"] = root / version
            blobs.mkdir()
            boot = root / "bootstrap"
            extra = ["--features", "blob-toc"] if version == "6" else []
            subprocess.run(
                [
                    args.nydus_image,
                    "create",
                    "--fs-version",
                    version,
                    "--digester",
                    "sha256",
                    "--bootstrap",
                    boot,
                    "--blob-dir",
                    blobs,
                    *extra,
                    source,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            for dedup in [False, True] if version == "6" else [False]:
                exercise(args, root, state, config, version, dedup, expected.digest())
            # Split v5 layers across owners. Both v6 layers must use the origin.
            base = root / "base"
            boot.rename(base)
            (parent,) = blobs.iterdir()
            child = root / f"child-{version}"
            child.mkdir()
            payload = os.urandom(65536)
            (child / "second").write_bytes(payload)
            subprocess.run(
                [
                    args.nydus_image,
                    "create",
                    "--fs-version",
                    version,
                    "--digester",
                    "sha256",
                    *extra,
                    "--bootstrap",
                    boot,
                    "--blob-dir",
                    blobs,
                    "--parent-bootstrap",
                    base,
                    child,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            # The builder also writes filecache and digest sidecars here.
            ids = {
                b.name for b in blobs.iterdir() if re.fullmatch("[0-9a-f]{64}", b.name)
            }
            (child_id,) = ids - {parent.name}
            for dedup in [False, True] if version == "6" else [False]:
                state.update(
                    calls=[],
                    violation=False,
                    parent=parent.name,
                    served=set(),
                    df=502,
                    local="ok",
                    old="ok",
                    origin="ok" if version == "6" else 404,
                )
                with tempfile.TemporaryDirectory(dir=root) as temp:
                    with mount(
                        args.binary, root, Path(temp), json.dumps(config), dedup
                    ) as file:
                        with file.with_name("second").open("rb") as second:
                            assert second.read(65537) == payload
                        actual = hashlib.sha256()
                        with file.open("rb") as f:
                            while chunk := f.read(MIB):
                                actual.update(chunk)
                        assert actual.digest() == expected.digest()
                if version == "6":
                    assert {c[0] for c in state["calls"]} == {"origin"}
                    assert state["served"] == {
                        ("origin", parent.name),
                        ("origin", child_id),
                    }
                else:
                    assert {c[0] for c in state["calls"]} == {"df", "local", "old"}
                    assert state["served"] == {
                        ("old", parent.name),
                        ("local", child_id),
                    }
                assert not state["violation"]
                print(f"PASS v{version} dedup={dedup} split_layers", flush=True)
            del state["parent"]
            boot.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--nydus-image", required=True)
    with tempfile.TemporaryDirectory() as directory:
        run(parser.parse_args(), Path(directory))

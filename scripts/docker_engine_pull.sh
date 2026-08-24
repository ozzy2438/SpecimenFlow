#!/usr/bin/env bash
# Pull a public image through the Docker Engine API.
# Docker Desktop's credsStore (macOS keychain) can block `docker pull` in
# non-interactive agent sessions; the Engine API does not use that helper.
set -euo pipefail

IMAGE="${1:?usage: docker_engine_pull.sh name:tag}"
SOCK="${DOCKER_SOCKET:-${HOME}/.docker/run/docker.sock}"
if [[ ! -S "$SOCK" && -S /var/run/docker.sock ]]; then
  SOCK=/var/run/docker.sock
fi

python3 - "$IMAGE" "$SOCK" <<'PY'
import json
import platform
import sys
import urllib.parse

image, sock = sys.argv[1], sys.argv[2]
if ":" in image:
    name, tag = image.rsplit(":", 1)
else:
    name, tag = image, "latest"
params = {"fromImage": name, "tag": tag}
machine = platform.machine().lower()
if machine in {"arm64", "aarch64"}:
    params["platform"] = "linux/arm64"
elif machine in {"x86_64", "amd64"}:
    params["platform"] = "linux/amd64"
qs = urllib.parse.urlencode(params)
try:
    import http.client

    class UnixHTTPSConnection(http.client.HTTPConnection):
        def __init__(self, path):
            super().__init__("localhost")
            self.path = path

        def connect(self):
            import socket

            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.sock.connect(self.path)

    conn = UnixHTTPSConnection(sock)
    conn.request("POST", f"/v1.43/images/create?{qs}")
    resp = conn.getresponse()
    last = None
    while True:
        line = resp.readline()
        if not line:
            break
        text = line.decode("utf-8", errors="replace").strip()
        if text:
            print(text, flush=True)
            last = text
    if resp.status >= 400:
        sys.exit(f"engine pull HTTP {resp.status}: {last}")
    if last:
        try:
            payload = json.loads(last)
        except json.JSONDecodeError:
            payload = {}
        if payload.get("error"):
            sys.exit(payload["error"])
except Exception as exc:
    sys.exit(f"engine pull failed: {exc}")
print(f"pulled {name}:{tag}", flush=True)
PY

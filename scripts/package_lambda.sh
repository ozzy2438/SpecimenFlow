#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
rm -rf "$root/dist/lambda"
mkdir -p "$root/dist/lambda"
cp "$root/infra/lambda/kinesis_to_s3/handler.py" "$root/dist/lambda/handler.py"
python3 - <<'PY'
from pathlib import Path
print("lambda package at dist/lambda (handler only; runtime provides boto3)")
print(Path("dist/lambda/handler.py").resolve())
PY

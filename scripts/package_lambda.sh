#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
rm -rf "$root/dist/lambda"
mkdir -p "$root/dist/lambda"
cp "$root/lambda/handler.py" "$root/dist/lambda/handler.py"
cp -R "$root/src/specimenflow" "$root/dist/lambda/specimenflow"
# boto3 is provided by Lambda runtime
python3 - <<'PY'
from pathlib import Path
root = Path("dist/lambda")
# drop pyc
for p in root.rglob("__pycache__"):
    import shutil
    shutil.rmtree(p, ignore_errors=True)
print("lambda package at dist/lambda")
PY

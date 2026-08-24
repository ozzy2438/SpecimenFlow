#!/usr/bin/env bash
# Console login for profile default. Opens Chrome; you must click the existing
# AWS console session (account 016365604217). Same-device then returns to
# 127.0.0.1 and this command exits on its own.
set -euo pipefail
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_CREDENTIAL_EXPIRATION || true
unset VSCODE_IPC_HOOK_CLI || true
export AWS_PROFILE="${AWS_PROFILE:-default}"
export AWS_REGION="${AWS_REGION:-ap-southeast-2}"
export BROWSER="${BROWSER:-/usr/bin/open}"

echo "A browser tab will open on the AWS session picker."
echo "Click the existing console session for account 016365604217, then wait."
echo "Do not paste a JWT. Do not decode anything."
if [[ "${1:-}" == "--remote" ]]; then
  echo "Remote mode: after you click the session, copy the FULL displayed blob"
  echo "(it starts with Y29kZT1) and paste it into this prompt as-is."
  exec aws login --remote --profile "$AWS_PROFILE" --region "$AWS_REGION" --no-cli-pager
fi
exec aws login --profile "$AWS_PROFILE" --region "$AWS_REGION" --no-cli-pager

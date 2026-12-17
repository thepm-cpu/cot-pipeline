#!/usr/bin/env bash
# Runs one shell command on the server through AWS Systems Manager and waits for the result.
# No SSH keys and no open ports: the server's SSM agent picks up the command.
#
# Usage: ssm-run.sh "<command>"
# Needs AWS credentials, AWS_REGION, and optionally SERVER_TAG (default: cotpipe).
set -euo pipefail

command="${1:?usage: ssm-run.sh \"<command>\"}"
tag="${SERVER_TAG:-cotpipe}"

instance_id="$(aws ec2 describe-instances \
  --filters "Name=tag:Project,Values=${tag}" "Name=instance-state-name,Values=running" \
  --query 'Reservations[].Instances[].InstanceId' --output text | awk '{print $1}')"
if [ -z "$instance_id" ] || [ "$instance_id" = "None" ]; then
  echo "No running server tagged Project=${tag} was found." >&2
  exit 1
fi
echo "Server: ${instance_id}"

params="$(python3 -c 'import json, sys; print(json.dumps({"commands": [sys.argv[1]], "executionTimeout": ["1800"]}))' "$command")"
sha="${GITHUB_SHA:-local}"
command_id="$(aws ssm send-command \
  --instance-ids "$instance_id" \
  --document-name AWS-RunShellScript \
  --comment "GitHub Actions ${GITHUB_WORKFLOW:-manual} ${sha:0:7}" \
  --parameters "$params" \
  --query Command.CommandId --output text)"
echo "Command: ${command_id}"

status=Pending
for _ in $(seq 1 180); do # up to 30 minutes
  sleep 10
  status="$(aws ssm get-command-invocation --command-id "$command_id" --instance-id "$instance_id" \
    --query Status --output text 2>/dev/null || echo Pending)"
  case "$status" in
    Pending | InProgress | Delayed) continue ;;
    *) break ;;
  esac
done

echo "----- server output -----"
aws ssm get-command-invocation --command-id "$command_id" --instance-id "$instance_id" \
  --query StandardOutputContent --output text || true
errors="$(aws ssm get-command-invocation --command-id "$command_id" --instance-id "$instance_id" \
  --query StandardErrorContent --output text 2>/dev/null || true)"
if [ -n "$errors" ] && [ "$errors" != "None" ]; then
  echo "----- server errors -----"
  echo "$errors"
fi
echo "Result: ${status}"
[ "$status" = "Success" ]

#!/bin/sh
# Loads the credentials and workflows, publishes them, then starts n8n.
set -eu
dir=${WORKFLOW_DIR:-/kit}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cat > "$tmp/credentials.json" <<JSON
[
  {"id": "rkitWorkflowAuth", "name": "Reliability kit", "type": "httpHeaderAuth",
   "data": {"name": "Authorization", "value": "Bearer $RKIT_WORKFLOW_TOKEN"}},
  {"id": "rkitWebhookAuth", "name": "Calls from the kit", "type": "httpHeaderAuth",
   "data": {"name": "X-Kit-Auth", "value": "$N8N_WEBHOOK_TOKEN"}}
]
JSON
n8n import:credentials --input="$tmp/credentials.json"
for file in "$dir"/*.json; do
  n8n import:workflow --input="$file"
  n8n publish:workflow --id="$(sed -n 's/^  "id": "\(.*\)",$/\1/p' "$file")"
done
rm -rf "$tmp"
trap - EXIT
unset RKIT_WORKFLOW_TOKEN N8N_WEBHOOK_TOKEN
exec n8n start

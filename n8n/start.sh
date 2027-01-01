#!/bin/sh
# Starts n8n. The first time, it also loads and publishes the credentials and workflows.
# Later starts leave them alone, so your own changes stay.
set -eu
dir=${WORKFLOW_DIR:-/kit}
ready=${READY_FILE:-/home/node/.n8n/kit-ready}
rkit_token=$RKIT_WORKFLOW_TOKEN
webhook_token=$N8N_WEBHOOK_TOKEN
unset RKIT_WORKFLOW_TOKEN N8N_WEBHOOK_TOKEN  # workflows do not need to see these

[ ! -f "$ready" ] || exec n8n start

status() { # the status code of a request, or 0
  node -e 'fetch(process.argv[1], {method: process.argv[2]}).then(r => console.log(r.status), () => console.log(0))' "$1" "$2"
}
wait_for() {
  until [ "$(status "http://127.0.0.1:5678$1" "$2")" = "$3" ]; do
    kill -0 "$n8n" || exit 1
    sleep 2
  done
}

n8n start &
n8n=$!
trap 'kill -TERM "$n8n"; wait "$n8n"' TERM INT
wait_for /healthz GET 200

umask 077
tmp=$(mktemp -d)
cat > "$tmp/credentials.json" <<JSON
[
  {"id": "rkitWorkflowAuth", "name": "Reliability kit", "type": "httpHeaderAuth",
   "data": {"name": "Authorization", "value": "Bearer $rkit_token"}},
  {"id": "rkitWebhookAuth", "name": "Calls from the kit", "type": "httpHeaderAuth",
   "data": {"name": "X-Kit-Auth", "value": "$webhook_token"}}
]
JSON
# n8n 3 creates its encryption key during the first start, sometimes after it reports healthy.
# Credentials cannot be imported before that, so try again for a while.
tries=0
until n8n import:credentials --input="$tmp/credentials.json"; do
  tries=$((tries + 1))
  [ "$tries" -lt 20 ] && kill -0 "$n8n" || exit 1
  sleep 3
done
rm -rf "$tmp"
for file in "$dir"/*.json; do
  n8n import:workflow --input="$file"
done
for file in "$dir"/*.json; do
  n8n publish:workflow --id="$(sed -n 's/^  "id": "\(.*\)",$/\1/p' "$file")"
done
# 403 means that the webhook exists and wants its secret header. Before that, n8n answers 404.
wait_for /webhook/orders POST 403
touch "$ready"
echo "The kit's workflows are ready."
wait "$n8n"

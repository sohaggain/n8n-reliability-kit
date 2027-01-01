#!/bin/sh
# Sends 20 orders, every one twice, and shows how many invoices exist afterwards.
set -eu
kit=${KIT:-http://127.0.0.1:8000}
crm=${CRM:-http://127.0.0.1:9000}
token=${RKIT_INGEST_TOKEN:-demo-ingest-token}
run=$(date +%s)
for n in $(seq 1 20); do
  for _ in 1 2; do
    curl -fsS --retry 3 --retry-connrefused -o /dev/null "$kit/in/orders" -H "Authorization: Bearer $token" \
      -H "Content-Type: application/json" -d "{\"order\":{\"id\":\"$run-$n\"}}"
  done
done
echo "40 messages accepted for 20 orders. The CRM now refuses or ignores some of them."
for _ in $(seq 1 12); do
  sleep 5
  curl -fsS "$crm/invoices" | python3 -c "
import json, sys
c = [v for k, v in json.load(sys.stdin).items() if k.startswith('$run-')]
print(f'orders with an invoice: {len(c)} of 20, extra invoices: {sum(c) - len(c)}')"
done
echo "Anything still missing is waiting for a person at $kit"

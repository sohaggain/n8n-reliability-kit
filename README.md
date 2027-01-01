# n8n reliability kit

[![CI](https://github.com/sohaggain/n8n-reliability-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/sohaggain/n8n-reliability-kit/actions/workflows/ci.yml)

**Put it in front of n8n: every accepted event is kept until it is delivered or a person decides, and a retry does not repeat a side effect.**

n8n can retry a node. It cannot remember a webhook that arrived while it was down, and it cannot know that the invoice it is about to create already exists. This kit adds both, with PostgreSQL and one small service.

![The operator page with ten events waiting for a decision](docs/console.png)

## How it works

```mermaid
flowchart LR
  S[Sender] -->|event + key| K[Kit]
  K -->|saved first| P[(PostgreSQL)]
  K -->|deliver, retry with backoff| N[n8n workflow]
  N -->|may I run this step?| K
  N -->|side effect| C[CRM, payment, email]
  N -.->|error workflow| K
  K -->|gave up| D[Dead letters]
  D --> A[One alert]
  D --> H[Person: resolve, replay]
  H --> K
```

| Problem | What the kit does |
|---|---|
| n8n is down when the webhook arrives | Saves the event before it answers the sender, then delivers it later |
| The sender sends the same event twice | Keeps one event per idempotency key. The same key with a different body is refused |
| The CRM is busy | Retries with exponential backoff and full jitter, and respects `Retry-After` |
| The request is wrong | Stops at once. Retrying a bad request cannot help |
| A retry would repeat a side effect | The workflow claims the step first. A finished step returns its saved result |
| Nobody knows whether the side effect happened | Holds the step for a person, who answers "It happened" or "It did not" |
| Everything fails at once | One alert per cause in 15 minutes, with a count of the rest |
| The other system works again | Replays dead events with their original keys, at a rate you choose |

## Try it

You need Docker. No account or API key is used.

```bash
docker compose up --build --wait
./demo/send.sh
```

This starts PostgreSQL, the kit, n8n with two ready workflows, and a pretend CRM that refuses 20% of calls and silently accepts 3% without answering. The script sends 20 orders twice each and counts the invoices.

- Operator page: http://127.0.0.1:8000 (token `demo-admin-token`)
- n8n: http://127.0.0.1:5678

## Results

300 orders, 366 messages, because one order in five arrives twice. The pretend CRM refuses 20% of calls and silently accepts 3%. n8n is killed with no warning about half-way and started again after five seconds.

| n8n 3.7.9, GitHub Actions, 1 January 2027 | Orders with no invoice | Extra invoices | Left for a person |
|---|---|---|---|
| Plain workflow, sender calls once | 262 | 6 | 0 |
| n8n's Retry On Fail, sender tries 3 times | 77 | 52 | 0 |
| **This kit**, sender tries 3 times | **0** | **0** | 10 |

The ten orders left for a person all have their invoice. The CRM went silent or n8n died at that moment, and the kit asks instead of guessing.

Two runs on a laptop with n8n 2.50.24 gave the same result for the kit. The other two rows change with the timing of the crash: 199 and 199 missing for the plain workflow, 77 and 102 with retries. The test is hard on purpose, so read it as "what breaks", not as your own error rate. Scripts and raw results are in [`benchmarks/`](benchmarks). To repeat the run on GitHub, start the CI workflow by hand.

## Use it with your workflow

1. Copy `.env.example` to `.env` and replace every value.
2. Add a route in `RKIT_ROUTES`. `key_path` names the event's own id in the body, for senders that set no `Idempotency-Key` header.
3. Import [`orders-with-kit.json`](n8n/workflows/orders-with-kit.json) and copy its pattern around each step that must not repeat: claim, act, mark as done.
4. Import [`report-failures.json`](n8n/workflows/report-failures.json) and select it as the error workflow of your other workflows.
5. Let the workflow answer with a status the kit understands:

| Answer | Meaning |
|---|---|
| 2xx | Done |
| 404, 408, 409, 423, 425, 429, 5xx, no answer | Try again later |
| Any other status | Stop and ask a person |

### API

| Call | Token | Purpose |
|---|---|---|
| `POST /in/{route}` | ingest | Add an event: 202 new, 200 duplicate, 409 key reused with another body |
| `POST /steps/claim` | workflow | Answers `run`, `skip`, `busy` or `unknown` |
| `POST /steps/complete`, `/steps/release` | workflow | The step happened, or certainly did not |
| `POST /failures` | workflow | Report from n8n's Error Trigger |
| `GET /events`, `/events/{id}`, `/failures`, `/stats`, `/metrics` | admin | Read. Metrics are in Prometheus format |
| `POST /replay`, `/events/{id}/replay`, `/steps/resolve` | admin | Decide |

The same work is possible in a terminal: `rkit dead`, `rkit replay --route orders --per-second 5`, `rkit purge --days 30`.

## Design decisions

- **PostgreSQL is the queue.** Workers take rows with `FOR UPDATE SKIP LOCKED`. A broker would be one more thing to run and back up, and n8n installations usually have PostgreSQL already.
- **At least once, then guarded steps.** No system can deliver exactly once over a network. The kit delivers at least once and makes the side effect safe instead.
- **An unknown result is not a failure.** If the CRM goes silent, the invoice may exist. Trying again could charge a customer twice and giving up could lose the order, so the default is to ask. Use `on_expired: "retry"` for steps that are safe to repeat, or for an API that accepts idempotency keys itself.
- **Leases, not locks.** If a worker dies, its event becomes free when the lease ends. A late worker cannot overwrite the newer result.
- **No hidden keys.** An event without a key is refused. Hashing the body instead would drop a customer's second, identical order.
- **404 is retried.** The first benchmark run sent 55 good events to dead letters, because n8n answers 404 while it starts, before its webhooks are registered.

## Tests

```bash
pip install -e ".[dev]"
TEST_DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:5432/rkit_test pytest
```

The tests use a real PostgreSQL. One kills the kit with `SIGKILL` while it delivers 100 events and checks that all 100 arrive. CI also starts the whole stack, kills n8n half-way, and fails if the kit loses or repeats an order.

## Security

- Three tokens, for senders, workflows and people, so that a leaked one opens as little as possible. Comparison takes constant time.
- Each route can send a secret header, which n8n's Webhook node checks with Header Auth.
- Event bodies are stored as they arrive and may contain personal data. Delivered events are removed by `rkit purge`; run it on a schedule.
- The demo ports listen on this computer only. Put a TLS proxy in front before you open them.

## Limitations

- The kit is now the part that must be up. Senders have to try again until they receive 202 or 200.
- It does not check the signatures of specific senders such as Stripe. Verify them in front of the kit.
- Events are not delivered in order.
- A failure after the side effect and before "mark as done" needs a person, by design.
- Tested with n8n 2.50.24 and 3.7.9. n8n's queue mode is not tested.

## Licence

MIT

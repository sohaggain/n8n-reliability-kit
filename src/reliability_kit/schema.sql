CREATE TABLE IF NOT EXISTS events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    route           text NOT NULL,
    idempotency_key text NOT NULL,
    body            jsonb NOT NULL,
    body_hash       text NOT NULL,
    status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'delivering', 'delivered', 'dead')),
    attempts        int NOT NULL DEFAULT 0,
    replays         int NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until     timestamptz,
    lease_id        uuid,
    last_error      text,
    received_at     timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    UNIQUE (route, idempotency_key)
);
-- The worker's query: due events, and events whose worker died.
CREATE INDEX IF NOT EXISTS events_due ON events (next_attempt_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS events_leased ON events (lease_until) WHERE status = 'delivering';
CREATE INDEX IF NOT EXISTS events_dead ON events (route, finished_at) WHERE status = 'dead';

CREATE TABLE IF NOT EXISTS attempts (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id    uuid NOT NULL REFERENCES events ON DELETE CASCADE,
    number      int NOT NULL,
    outcome     text NOT NULL,
    http_status int,
    error       text,
    duration_ms int NOT NULL,
    at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS attempts_event ON attempts (event_id);

-- One row per side effect inside a workflow, for example "send the invoice for order 42".
CREATE TABLE IF NOT EXISTS steps (
    scope       text NOT NULL,
    key         text NOT NULL,
    status      text NOT NULL CHECK (status IN ('claimed', 'done')),
    claim_id    uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    result      jsonb,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

-- Workflow failures reported by n8n's Error Trigger.
CREATE TABLE IF NOT EXISTS failures (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow_id   text NOT NULL,
    workflow_name text NOT NULL,
    execution_id  text,
    execution_url text,
    node          text,
    message       text NOT NULL,
    at            timestamptz NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, execution_id)
);

CREATE TABLE IF NOT EXISTS alerts (
    fingerprint text PRIMARY KEY,
    last_sent   timestamptz NOT NULL,
    suppressed  int NOT NULL DEFAULT 0
);

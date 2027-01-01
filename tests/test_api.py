import pytest
from fastapi.testclient import TestClient

from reliability_kit.api import create_app


@pytest.fixture
def client(settings, sql):
    with TestClient(create_app(settings, run_worker=False)) as client:
        sql("TRUNCATE events, attempts, steps, failures, alerts")
        yield client


INGEST, FLOW, ADMIN = ({"Authorization": f"Bearer {t}-token-for-tests"} for t in ("ingest", "workflow", "admin"))


def test_each_token_opens_only_its_own_part(client):
    step = {"scope": "a", "key": "b"}
    assert client.get("/events").status_code == 401
    for headers, ok in [(INGEST, "in"), (FLOW, "step"), (ADMIN, "read")]:
        assert (client.post("/in/orders", json={"order": {"id": ok}}, headers=headers).status_code == 202) is (
            ok == "in"
        )
        assert (client.post("/steps/claim", json=step, headers=headers).status_code == 200) is (ok == "step")
        for path in ("/events", "/metrics", "/failures", "/stats", "/steps/unknown"):
            assert (client.get(path, headers=headers).status_code == 200) is (ok == "read")


def test_add_event(client):
    first = client.post("/in/orders", json={"order": {"id": 7}}, headers=INGEST)
    again = client.post("/in/orders", json={"order": {"id": 7}}, headers=INGEST)
    assert (first.status_code, again.status_code) == (202, 200)
    assert again.json() == {"id": first.json()["id"], "duplicate": True}
    changed = client.post("/in/orders", json={"order": {"id": 7}, "total": 1}, headers=INGEST)
    assert changed.status_code == 409


def test_header_key_wins_over_body_key(client):
    for key in ("a", "b"):
        r = client.post("/in/orders", json={"order": {"id": 7}}, headers=INGEST | {"Idempotency-Key": key})
        assert r.status_code == 202


@pytest.mark.parametrize(
    ("path", "body", "code"),
    [
        ("/in/orders", b"{}", 422),
        ("/in/orders", b"not json", 400),
        ("/in/orders", b'{"order":{"id":"1"},"x":"\\u0000"}', 400),
        ("/in/orders", b'"' + b"x" * 1_000_001 + b'"', 413),
        ("/in/other", b"{}", 404),
    ],
)
def test_bad_input(client, path, body, code):
    assert client.post(path, content=body, headers=INGEST).status_code == code


def test_failures_are_reported_once(client):
    failure = {"workflow_id": "w1", "workflow_name": "Orders", "execution_id": "9", "message": "boom", "node": "CRM"}
    assert client.post("/failures", json=failure, headers=FLOW).json() == {"new": True}
    assert client.post("/failures", json=failure, headers=FLOW).json() == {"new": False}
    assert client.get("/failures", headers=ADMIN).json()[0]["message"] == "boom"


def test_replay_event_detail_and_metrics(client, sql):
    event_id = client.post("/in/orders", json={"order": {"id": 1}}, headers=INGEST).json()["id"]
    assert client.post(f"/events/{event_id}/replay", headers=ADMIN).status_code == 409
    sql("UPDATE events SET status = 'dead'")
    assert 'rkit_events{route="orders",status="dead"} 1.0' in client.get("/metrics", headers=ADMIN).text
    assert client.post("/replay", json={}, headers=ADMIN).json() == {"replayed": 1}
    detail = client.get(f"/events/{event_id}", headers=ADMIN).json()
    assert detail["status"] == "pending" and "lease_id" not in detail


def test_open_pages(client):
    assert client.get("/healthz").json()["status"] == "ok"
    page = client.get("/")
    assert "{{nonce}}" not in page.text and "default-src 'none'" in page.headers["content-security-policy"]

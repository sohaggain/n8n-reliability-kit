"""One message per problem. Slack, Mattermost and many chat tools accept this {"text": ...} body."""

import hashlib
import json
import logging

import httpx

from .config import Settings
from .store import Store

log = logging.getLogger("rkit.alerts")


async def alert(store: Store, settings: Settings, client: httpx.AsyncClient, source: str, cause: str) -> bool:
    fingerprint = hashlib.sha256(f"{source}|{cause}".encode()).hexdigest()
    held_back = await store.take_alert_slot(fingerprint, settings.alert_cooldown_seconds)
    if held_back is None:
        return False
    text = f"{source}: {cause}" + (f" ({held_back} more since the last alert)" if held_back else "")
    log.error(json.dumps({"event": "alert", "text": text}))
    if settings.alert_webhook_url is None:
        return True
    try:
        reply = await client.post(settings.alert_webhook_url.get_secret_value(), json={"text": text}, timeout=10)
        reply.raise_for_status()
    except httpx.HTTPError as exc:
        # Losing a message must not stop deliveries. The dead event itself is safe in the database.
        log.error(json.dumps({"event": "alert_failed", "error": type(exc).__name__}))
    return True

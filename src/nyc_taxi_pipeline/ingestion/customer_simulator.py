"""Demo passengers. Read committed state, issue decisions only through the dispatch API."""
import logging
import math
from dataclasses import dataclass
from datetime import timedelta
from urllib.parse import quote

import requests

from .common import stable_id
from ..warehouse.connection import transaction
from ..warehouse.replay_state import rows

LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class CustomerPolicy:
    seed: int = 2025
    wait_probability: float = 0.80
    consent_probability: float = 0.85
    extension_probability: float = 0.40
    change_to_solo_probability: float = 0.0
    min_delay_seconds: float = 5
    max_delay_seconds: float = 30
    max_extensions: int = 2
    workers: int = 4

    def __post_init__(self):
        for name in ("seed", "max_extensions", "workers"):
            if type(getattr(self, name)) is not int:
                raise ValueError(f"customer_simulator.{name} must be an integer")
        if self.max_extensions < 0 or not 1 <= self.workers <= 32:
            raise ValueError("Require max_extensions >= 0 and 1..32 customer workers")
        for name, value in vars(self).items():
            if name.endswith(("_probability", "_seconds")):
                if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                    raise ValueError(f"Invalid customer_simulator.{name}")
                if name.endswith("_probability") and value > 1:
                    raise ValueError(f"customer_simulator.{name} must be in [0,1]")
        if self.max_delay_seconds < self.min_delay_seconds:
            raise ValueError("max_delay_seconds must be at least min_delay_seconds")

    def decide(self, row, now):
        """Rebuild the same action and deadline after a worker restart or a lost HTTP reply."""
        status = row["status"]
        if status not in ("waiting", "reserved", "awaiting_extension"):
            return None
        identity = row.get("source_record_id") or row["request_id"]

        def draw(stage, turn=0):
            # A stable fraction in [0, 1), independent of polling order and random proposal UUIDs.
            return int(stable_id(self.seed, identity, stage, turn)[:13], 16) / 2**52

        def delay(stage, turn=0):
            seconds = self.min_delay_seconds + draw(stage, turn) * (self.max_delay_seconds - self.min_delay_seconds)
            return timedelta(seconds=seconds)

        # A fast match may have reserved the request before its initial solo choice arrives.
        first = row["requested_at"] + delay("initial_delay")
        if draw("initial") >= self.wait_probability:
            return "solo" if now >= first else None
        if self.change_to_solo_probability and draw("change") < self.change_to_solo_probability:
            if now >= first + delay("change_delay"):
                return "solo"
        if status == "awaiting_extension":
            count = row["extension_count"]
            if now >= row["expires_at"] + delay("expiry_delay", count):
                if count < self.max_extensions and draw("extend", count) < self.extension_probability:
                    return "extension"
                return "solo"
        if status == "reserved" and not row["has_consent"] and row.get("reserved_at"):
            turn = row["version"]
            if now >= row["reserved_at"] + delay("proposal_delay", turn):
                return "consent" if draw("proposal", turn) < self.consent_probability else "reject"
        return None


def send_decision(api, replay, row, action):
    request = row["request_id"]
    key = stable_id(replay, request, row["version"], row["proposal_id"], action)
    url = f"{api.rstrip('/')}/replays/{quote(replay, safe='')}"
    body = {"idempotency_key": "customer:" + key}
    if action == "reject":
        url += f"/proposals/{quote(row['proposal_id'], safe='')}/decision"
        body.update(expected_version=row["proposal_version"], decision="reject")
    else:
        url += f"/requests/{quote(request, safe='')}/{action}"
        body["expected_version"] = row["version"]
        if action in ("solo", "consent"):
            body["consent_reference"] = "demo:" + key
    try:
        response = requests.post(url, json=body, timeout=5)
    except requests.RequestException as error:
        LOG.warning("Customer API unavailable, retry on next scan: %s", error)
        return
    # Re-read current state on races, expiry, or uncertain delivery. Never force the stale version.
    if response.status_code == 409:
        return
    if response.status_code >= 500:
        LOG.warning("Customer API returned %d, retry on next scan", response.status_code)
        return
    response.raise_for_status()


def customer_page(store, api, policy, executor, now, active, cursor, limit):
    """Page through currently actionable requests. The cursor is only a fairness optimization."""
    with transaction(store.dsn) as conn:
        page = rows(conn, """
            SELECT r.request_id,r.source_record_id,r.status,r.version,r.requested_at,r.expires_at,
                   r.extension_count,(r.consent_reference IS NOT NULL OR p.solo_until IS NOT NULL) AS has_consent,
                   p.proposal_id,p.version AS proposal_version,j.occurred_at AS reserved_at
            FROM ride_requests r
            LEFT JOIN match_proposals p ON p.replay_id=r.replay_id AND p.status='pending'
                AND r.status='reserved' AND r.request_id IN (p.request_a_id,p.request_b_id)
            LEFT JOIN transition_journal j ON j.replay_id=r.replay_id AND j.entity_type='match_proposal'
                AND j.entity_id=p.proposal_id AND j.action='reserved'
            WHERE r.scope_id=%s AND r.replay_id=%s AND r.request_id>%s
                AND r.status IN ('waiting','reserved','awaiting_extension')
                AND r.dropoff_zone_id IS NOT NULL AND r.source_duration_seconds IS NOT NULL
            ORDER BY r.request_id LIMIT %s
        """, (store.scope_id, store.replay_id, cursor, limit))

    def submit(pair):
        if active():
            send_decision(api, store.replay_id, *pair)
            return 1
        return 0

    actions = [(row, action) for row in page if (action := policy.decide(row, now))]
    attempted = sum(executor.map(submit, actions))
    return (page[-1]["request_id"] if len(page) == limit else ""), attempted

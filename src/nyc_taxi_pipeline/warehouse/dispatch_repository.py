"""Map the dispatch protocol onto PostGIS and durable warehouse transactions."""

import math
from hashlib import sha256

from . import matching_repository as warehouse
from .connection import transaction
from .replay_state import execute, item_key, rows
from .schedule_repository import complete_request
from ..pipeline.stream import ride_matching as dispatch


_REQUEST_STATES = {
    "reserved": dispatch.PROPOSED, "awaiting_extension": dispatch.EXPIRED,
    "matched": dispatch.DISPATCHED, "solo": dispatch.DISPATCHED,
}


def require(result):
    if not result["ok"]:
        reason = result["conflict_reason"]
        code = {
            "idempotency_conflict": dispatch.IDEMPOTENCY_CONFLICT,
            "invalid_consent": dispatch.INVALID_CONSENT,
            "version_mismatch": dispatch.VERSION_CONFLICT,
            "proposal_not_found": dispatch.NOT_FOUND,
            "request_not_found": dispatch.NOT_FOUND,
            "distance_exceeded": dispatch.TOO_FAR,
            "pair_previously_rejected": dispatch.PAIR_REJECTED,
            "request_expired_or_invalid": dispatch.EXPIRED_ERROR,
        }.get(reason, dispatch.INVALID_STATE)
        raise dispatch.DispatchError(code, reason)
    return result


class DispatchRepository:
    def __init__(self, store, *, target=False, solo_priority_window_seconds=1):
        if (isinstance(solo_priority_window_seconds, bool)
                or not isinstance(solo_priority_window_seconds, (int, float))
                or not math.isfinite(solo_priority_window_seconds) or solo_priority_window_seconds < 0):
            raise ValueError("solo_priority_window_seconds must be finite and nonnegative")
        self.target = target
        self.solo_priority = solo_priority_window_seconds if target else 0
        self.store = store

    def _replay(self, replay):
        if replay != self.store.replay_id:
            raise dispatch.DispatchError(dispatch.NOT_FOUND, "Unknown replay")

    def replay_ids(self):
        return [self.store.replay_id]

    def _operation(self, replay, now, key, identity, action):
        self._replay(replay)
        signature = sha256(item_key(identity).encode()).hexdigest()
        with self.store.locked("dispatch-key:" + key) as conn:
            previous = self.store.get("operation", key, conn=conn)
            if previous:
                if previous["signature"] != signature:
                    raise dispatch.DispatchError(dispatch.IDEMPOTENCY_CONFLICT, "Key belongs to another operation")
                return previous["result"]
            with conn.cursor() as cursor:
                warehouse.lock_dispatch_key(cursor, replay, key.strip())
            if not self.target:
                warehouse.expire_requests(conn, replay_id=replay, now=now)
            result = action(conn)
            self.store.put("operation", [(key, {"signature": signature, "result": result}, None, None)], conn=conn)
            return result

    def register_requests(self, requests, initial_wait):
        with transaction(self.store.dsn) as conn:
            count = 0
            for request in requests:
                values = dict(request)
                values["ineligible_reason"] = values.pop("match_ineligible_reason", None)
                duration = values.get("source_duration_seconds")
                if duration is None or not math.isfinite(duration) or duration < 0:
                    values.update(source_duration_seconds=None, match_eligible=False)
                count += warehouse.register_ride_request(
                    conn, **values, initial_wait_seconds=int(initial_wait.total_seconds()),
                )["created"]
        return count

    def find_candidates(self, replay, request, now):
        self._replay(replay)
        candidates = warehouse.find_candidates(
            self.store.dsn, replay_id=replay, request_id=request, now=now,
        )
        return [{**r, "request_id": r["candidate_request_id"], "version": r["candidate_version"]} for r in candidates]

    def _requests(self, replay, request=None, *, conn=None):
        self._replay(replay)
        with transaction(conn or self.store.dsn) as tx:
            return rows(tx, """
                SELECT r.*, p.proposal_id, p.pair_consent, tr.trip_id
                FROM ride_requests r LEFT JOIN trip_requests tr USING (replay_id, request_id)
                LEFT JOIN LATERAL (
                    SELECT proposal_id, CASE WHEN r.request_id=request_a_id THEN consent_a_ref
                                             ELSE consent_b_ref END AS pair_consent
                    FROM match_proposals
                    WHERE replay_id = r.replay_id AND status = 'pending'
                      AND r.request_id IN (request_a_id, request_b_id) LIMIT 1
                ) p ON TRUE
                WHERE r.replay_id = %s AND (%s IS NULL OR r.request_id = %s)
                ORDER BY requested_at, request_id
            """, (replay, request, request))

    @staticmethod
    def _request_view(row):
        return {key: row[key] for key in ("replay_id", "request_id", "version", "match_eligible", "proposal_id", "trip_id")} | {
            "state": _REQUEST_STATES.get(row["status"], row["status"]), "deadline": row["expires_at"].isoformat(),
            "has_consent": bool(row["consent_reference"] or row["pair_consent"]),
        }

    def _request(self, replay, request, *, conn=None):
        found = self._requests(replay, request, conn=conn)
        if not found:
            raise dispatch.DispatchError(dispatch.NOT_FOUND, "Unknown request")
        return found[0]

    def get_request(self, replay, request, *, conn=None):
        return self._request_view(self._request(replay, request, conn=conn))

    def list_requests(self, replay, state=None):
        result = [self._request_view(row) for row in self._requests(replay)]
        return [row for row in result if state is None or row["state"] == state]

    def _proposals(self, replay, proposal=None, *, conn=None):
        self._replay(replay)
        with transaction(conn or self.store.dsn) as tx:
            return rows(tx, """
                SELECT p.*, t.trip_id FROM match_proposals p LEFT JOIN trips t USING (proposal_id, replay_id)
                WHERE p.replay_id = %s AND (%s IS NULL OR p.proposal_id = %s)
                ORDER BY p.created_at, p.proposal_id
            """, (replay, proposal, proposal))

    @staticmethod
    def _proposal_view(row):
        state = {"confirmed": dispatch.DISPATCHED, "expired": "cancelled"}.get(row["status"], row["status"])
        return {key: row[key] for key in ("replay_id", "proposal_id", "version", "trip_id")} | {
            "state": state, "request_ids": [row["request_a_id"], row["request_b_id"]],
            "cancel_reason": "expired" if row["status"] == "expired" else None,
            "solo_until": row["solo_until"].isoformat() if state == "pending" and row["solo_until"] else None,
        }

    def get_proposal(self, replay, proposal, *, conn=None):
        found = self._proposals(replay, proposal, conn=conn)
        if not found:
            raise dispatch.DispatchError(dispatch.NOT_FOUND, "Unknown proposal")
        return self._proposal_view(found[0])

    def list_proposals(self, replay, state=None):
        result = [self._proposal_view(row) for row in self._proposals(replay)]
        return [row for row in result if state is None or row["state"] == state]

    def get_trip(self, replay, trip, *, conn=None):
        self._replay(replay)
        with transaction(conn or self.store.dsn) as tx:
            found = rows(tx, """
                SELECT t.*, p.outbox_id FROM trips t JOIN pickup_outbox p USING (trip_id)
                WHERE t.replay_id = %s AND t.trip_id = %s
            """, (replay, trip))
            if not found:
                raise dispatch.DispatchError(dispatch.NOT_FOUND, "Unknown trip")
            members = rows(tx, """
                SELECT request_id, dropoff_completed_at FROM trip_requests WHERE trip_id = %s ORDER BY member_order
            """, (trip,))
            pickup = self.store.get("pickup_seen", trip, conn=tx)
        record = found[0]
        completed = record["completed_at"]
        state = record["status"] if record["status"] != "active" else (
            dispatch.PICKED_UP if pickup else dispatch.DISPATCHED
        )
        return {key: record[key] for key in ("replay_id", "trip_id", "scope_id", "trip_mode", "outbox_id")} | {
            "state": state, "version": 1 + bool(pickup) + sum(bool(m["dropoff_completed_at"]) for m in members),
            "request_ids": [m["request_id"] for m in members],
            "picked_up_at": pickup and pickup["at"], "completed_at": completed and completed.isoformat(),
            "completed_zone_ids": record["completed_zone_ids"] or (
                [record["completed_zone_id"]] if record["completed_zone_id"] is not None else []),
            "dropoffs": {m["request_id"]: m["dropoff_completed_at"] and m["dropoff_completed_at"].isoformat()
                         for m in members},
        }

    def expire_requests(self, replay, now):
        self._replay(replay)
        with transaction(self.store.dsn) as conn:
            return warehouse.expire_requests(conn, replay_id=replay, now=now)["expired_requests"]

    def finalize_ready(self, replay, now, limit=100):
        """Commit fully consented pairs after the inclusive solo deadline, even after restart."""
        import logging

        self._replay(replay)
        log = logging.getLogger(__name__)
        committed = 0
        with transaction(self.store.dsn) as conn:
            ready = rows(conn, """
                SELECT proposal_id, consent_a_ref, consent_b_ref, version FROM match_proposals
                WHERE replay_id=%s AND status='pending' AND solo_until < %s
                ORDER BY solo_until, proposal_id LIMIT %s FOR UPDATE SKIP LOCKED
            """, (replay, now, limit))
            for proposal in ready:
                pid = proposal["proposal_id"]
                with conn.cursor() as cur:
                    cur.execute("SAVEPOINT sp_finalize_proposal")
                try:
                    require(warehouse.commit_dispatch(
                        conn, replay_id=replay, proposal_id=pid, now=now, expected_version=proposal["version"],
                        consent_a_ref=proposal["consent_a_ref"], consent_b_ref=proposal["consent_b_ref"],
                        idempotency_key="system:finalize:" + pid, defer_schedule=self.target,
                    ))
                    with conn.cursor() as cur:
                        cur.execute("RELEASE SAVEPOINT sp_finalize_proposal")
                    committed += 1
                except Exception as exc:
                    with conn.cursor() as cur:
                        cur.execute("ROLLBACK TO SAVEPOINT sp_finalize_proposal")
                        cur.execute("RELEASE SAVEPOINT sp_finalize_proposal")
                    log.warning("Skipping failed finalize_ready proposal %s: %s", pid, exc)
            return committed

    def reserve_pair(self, replay, ids, now, versions, key):
        first, second = ids

        def reserve(conn):
            result = require(warehouse.reserve_pair(
                conn, replay_id=replay, request_a_id=first, request_b_id=second, now=now,
                expected_version_a=versions[first], expected_version_b=versions[second],
            ))
            return self.get_proposal(replay, result["proposal_id"], conn=conn)

        return self._operation(replay, now, key, ("reserve", ids, versions), reserve)

    def reserve_candidate(self, replay, ids, now, versions, key):
        def action(conn):
            result = require(warehouse.reserve_pair(conn,replay_id=replay,request_a_id=ids[0],request_b_id=ids[1],
                now=now,expected_version_a=versions[ids[0]],expected_version_b=versions[ids[1]]))
            proposal = self.get_proposal(replay,result["proposal_id"],conn=conn)
            trip = None
            if all(self.get_request(replay,r,conn=conn)["has_consent"] for r in ids):
                trip = self._dispatch(conn,replay,proposal,now,proposal["version"],key,None)
                proposal = self.get_proposal(replay,result["proposal_id"],conn=conn)
            return {"status":proposal["state"],"version":proposal["version"],"proposal":proposal,"trip":trip,"request":None}

        return self._operation(replay, now, key, ("candidate",ids,versions), action)

    def _dispatch(self, conn, replay, proposal, now, version, key, references):
        ids = proposal["request_ids"]
        references = references or {}
        if references.keys() - set(ids):
            raise dispatch.DispatchError(dispatch.INVALID_CONSENT, "Consent belongs to another request")
        values = []
        for request in ids:
            record = self._request(replay, request, conn=conn)
            saved = record["consent_reference"] or record["pair_consent"]
            supplied = references.get(request)
            if saved and supplied and supplied != saved:
                raise dispatch.DispatchError(dispatch.INVALID_CONSENT, "Consent reference conflicts with saved value")
            if not (saved or supplied):
                raise dispatch.DispatchError(dispatch.MISSING_CONSENT, "Both passengers must consent")
            values.append(saved or supplied)
        result = require(warehouse.commit_dispatch(
            conn, replay_id=replay, proposal_id=proposal["proposal_id"], consent_a_ref=values[0],
            consent_b_ref=values[1], now=now, idempotency_key=key, expected_version=version, defer_schedule=self.target,
            solo_priority_window_seconds=self.solo_priority,
        ))
        if result["trip_id"] is None:
            return None
        return self.get_trip(replay, result["trip_id"], conn=conn)

    def commit_dispatch(self, replay, proposal, now, expected_version, idempotency_key, consent_references=None,
                        *, with_proposal=False):
        def commit(conn):
            record = self.get_proposal(replay, proposal, conn=conn)
            trip = self._dispatch(conn, replay, record, now, expected_version, idempotency_key, consent_references)
            # The grace period can end between commit and the HTTP reply. Save both views under the lock.
            return {"proposal": self.get_proposal(replay, proposal, conn=conn), "trip": trip}

        result = self._operation(replay, now, idempotency_key,
                                 ("dispatch", proposal, expected_version, consent_references), commit)
        if result and "proposal" in result:
            return result if with_proposal else result["trip"]
        # Older operations stored just the trip.
        return {"proposal": self.get_proposal(replay, proposal), "trip": result} if with_proposal else result

    def submit_consent(self, replay, request, consent, now, version, key):
        def submit(conn):
            proposal_rows = rows(conn, """
                SELECT request_a_id,request_b_id FROM match_proposals
                WHERE replay_id=%s AND status='pending' AND %s IN (request_a_id,request_b_id) FOR UPDATE
            """, (replay,request))
            members = ([proposal_rows[0]["request_a_id"],proposal_rows[0]["request_b_id"]]
                       if proposal_rows else [request])
            execute(conn, """SELECT request_id FROM ride_requests WHERE replay_id=%s AND request_id=ANY(%s)
                ORDER BY request_id FOR UPDATE""", (replay,members))
            record = self._request(replay, request, conn=conn)
            if record["version"] != version:
                raise dispatch.DispatchError(dispatch.VERSION_CONFLICT, "Stale request version")
            if record["status"] not in ("waiting", "reserved"):
                code = dispatch.EXPIRED_ERROR if record["status"] == "awaiting_extension" else dispatch.INVALID_STATE
                raise dispatch.DispatchError(code, "Request cannot accept shared consent")
            if record["pair_consent"]:
                raise dispatch.DispatchError(dispatch.INVALID_STATE, "Both passengers have already consented")
            if record["expires_at"] <= now:
                raise dispatch.DispatchError(dispatch.EXPIRED_ERROR, "Request has expired")
            if record["consent_reference"] and record["consent_reference"] != consent:
                raise dispatch.DispatchError(dispatch.INVALID_CONSENT, "Request already has a different consent")
            if not record["consent_reference"]:
                execute(conn, """
                    UPDATE ride_requests SET consent_reference = %s, version = version + 1, updated_at = now()
                    WHERE replay_id = %s AND request_id = %s
                """, (consent, replay, request))
                with conn.cursor() as cursor:
                    warehouse._write_journal(
                        cursor, replay_id=replay, entity_type="ride_request", entity_id=request, action="consented",
                        from_status=record["status"], to_status=record["status"], occurred_at=now.isoformat(),
                        details={"version": version + 1},
                    )
            proposal = trip = None
            if record["proposal_id"]:
                proposal = self.get_proposal(replay, record["proposal_id"], conn=conn)
                if all(self.get_request(replay, rid, conn=conn)["has_consent"] for rid in proposal["request_ids"]):
                    trip = self._dispatch(conn, replay, proposal, now, proposal["version"], key, None)
                    proposal = self.get_proposal(replay, record["proposal_id"], conn=conn)
            return {"request": self.get_request(replay, request, conn=conn), "proposal": proposal, "trip": trip}

        return self._operation(replay, now, key, ("consent", request, consent, version), submit)

    def reject_pair(self, replay, proposal, now, version, key):
        def reject(conn):
            require(warehouse.reject_pair(conn, replay_id=replay, proposal_id=proposal,
                                          rejected_by_request_id=None, now=now, expected_version=version))
            return self.get_proposal(replay, proposal, conn=conn)

        return self._operation(replay, now, key, ("reject", proposal, version), reject)

    def extend_request(self, replay, request, now, extension, version, key):
        seconds = int(extension.total_seconds())

        def extend(conn):
            if self.get_request(replay, request, conn=conn)["state"] != dispatch.EXPIRED:
                raise dispatch.DispatchError(dispatch.INVALID_STATE, "Only expired requests can be extended")
            require(warehouse.extend_request(conn, replay_id=replay, request_id=request,
                                              now=now, extension_seconds=seconds, expected_version=version))
            return self.get_request(replay, request, conn=conn)

        return self._operation(replay, now, key, ("extend", request, seconds, version), extend)

    def start_solo(self, replay, request, consent, now, version, key):
        def start(conn):
            record = self._request(replay, request, conn=conn)
            if record["status"] not in ("waiting", "reserved", "awaiting_extension") or record["requested_at"] > now:
                raise dispatch.DispatchError(dispatch.INVALID_STATE, "Request cannot start a solo trip")
            duration = record["source_duration_seconds"]
            if duration is None or not math.isfinite(duration) or duration < 0 or record["dropoff_zone_id"] is None:
                raise dispatch.DispatchError(dispatch.NOT_ELIGIBLE, "Valid duration and dropoff zone required")
            result = require(warehouse.start_solo(
                conn, replay_id=replay, request_id=request, now=now, idempotency_key=key,
                expected_version=version, consent_reference=consent, defer_schedule=self.target,
            ))
            return self.get_trip(replay, result["trip_id"], conn=conn)

        return self._operation(replay, now, key, ("solo", request, consent, version), start)

    def record_pickup(self, replay, trip, ids, at, *, dropoff_ordered=False):
        with self.store.locked("trip:" + trip) as conn:
            try:
                state = self.get_trip(replay, trip, conn=conn)
            except dispatch.DispatchError:
                return dispatch.UNKNOWN_TRIP
            if sorted(state["request_ids"]) != sorted(ids):
                return dispatch.MEMBER_MISMATCH
            if state["picked_up_at"]:
                return dispatch.DUPLICATE
            order = list(ids) if dropoff_ordered else []
            self.store.put("pickup_seen", [(trip, {"at": at, "order": order}, at, trip)], conn=conn)
            if self.target:
                pending = rows(conn, "DELETE FROM dispatch_pending_dropoff WHERE scope_id=%s AND trip_id=%s RETURNING *", (self.store.scope_id, trip))
                for item in pending:
                    if item["request_id"] in ids:
                        complete_request(conn, replay_id=replay, trip_id=trip, request_id=item["request_id"],
                                         completed_at=item["event_at"], dropoff_zone_id=item["zone"],
                                         event_id=item["event_id"], dropoff_order=order)
                    else:
                        self.store.put("invalid_dropoff", [(item["event_id"], {"reason":"member_mismatch"}, item["event_at"], trip)], conn=conn)
            return dispatch.APPLIED

    def record_dropoff(self, replay, trip, request, at, *, zone=None, event_id=None):
        self._replay(replay)
        with self.store.locked("trip:" + trip) as conn:
            pickup = self.store.get("pickup_seen", trip, conn=conn)
            if self.target and not pickup:
                execute(conn, """INSERT INTO dispatch_pending_dropoff(scope_id,trip_id,request_id,event_at,zone,event_id)
                    VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", (self.store.scope_id, trip, request, at, zone, event_id))
                return "pending_pickup"
            result = complete_request(conn, replay_id=replay, trip_id=trip, request_id=request, completed_at=at,
                                      dropoff_zone_id=zone, event_id=event_id, dropoff_order=(pickup or {}).get("order"))
            if not result.get("trip_found", True):
                return dispatch.MEMBER_MISMATCH
            return dispatch.DUPLICATE if result["idempotent_replay"] else dispatch.APPLIED

"""Short PostgreSQL transactions for owning and fencing Batch cutoff attempts."""
from dataclasses import dataclass
from uuid import uuid4

from .connection import transaction
from .replay_state import rows


class LostBatchLease(RuntimeError):
    pass


@dataclass(frozen=True)
class BatchLease:
    dsn: str
    scope: str
    cutoff: object
    token: str
    attempt: int
    seconds: int
    max_attempts: int

    @classmethod
    def claim(cls, dsn, scope, cutoff, *, seconds=90, max_attempts=5):
        token = uuid4().hex
        with transaction(dsn) as conn:
            claimed = rows(conn, """
                WITH ready AS (
                    SELECT scope_id,cutoff FROM batch_cutoff_work
                    WHERE scope_id=%s AND cutoff=%s AND available_at<=clock_timestamp()
                      AND (status IN ('queued','retry_wait')
                          OR (status='running' AND lease_until<=clock_timestamp()))
                      AND attempt<%s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE batch_cutoff_work w SET status='running', attempt=w.attempt+1, token=%s,
                    lease_until=clock_timestamp()+%s*interval '1 second', error=NULL,
                    started_at=clock_timestamp(),staged_at=NULL
                FROM ready r WHERE (w.scope_id,w.cutoff)=(r.scope_id,r.cutoff)
                RETURNING w.attempt
            """, (scope, cutoff, max_attempts, token, seconds))
            if not claimed:
                rows(conn, """
                    UPDATE batch_cutoff_work SET status='failed',error='lease expired after last attempt'
                    WHERE scope_id=%s AND cutoff=%s AND attempt>=%s
                      AND status='running' AND lease_until<=clock_timestamp()
                    RETURNING attempt
                """, (scope, cutoff, max_attempts))
                return None
        return cls(dsn, scope, cutoff, token, claimed[0]["attempt"], seconds, max_attempts)

    def renew(self):
        with transaction(self.dsn) as conn:
            return bool(rows(conn, """
                UPDATE batch_cutoff_work SET lease_until=clock_timestamp()+%s*interval '1 second'
                WHERE scope_id=%s AND cutoff=%s AND token=%s AND status='running'
                  AND lease_until>clock_timestamp()
                RETURNING attempt
            """, (self.seconds, self.scope, self.cutoff, self.token)))

    def fence(self, conn):
        if not rows(conn, """
            SELECT attempt FROM batch_cutoff_work WHERE scope_id=%s AND cutoff=%s
              AND token=%s AND lease_until>clock_timestamp() AND status='running' FOR UPDATE
        """, (self.scope, self.cutoff, self.token)):
            raise LostBatchLease(f"Batch lease expired for {self.cutoff}")

    def published(self, conn):
        rows(conn, """
            UPDATE batch_cutoff_work SET status='published',token=NULL,lease_until=NULL,
                published_at=clock_timestamp()
            WHERE scope_id=%s AND cutoff=%s AND token=%s RETURNING attempt
        """, (self.scope, self.cutoff, self.token))

    def staged(self):
        with transaction(self.dsn) as conn:
            self.fence(conn)
            rows(conn, """
                UPDATE batch_cutoff_work SET staged_at=clock_timestamp()
                WHERE scope_id=%s AND cutoff=%s AND token=%s RETURNING attempt
            """, (self.scope, self.cutoff, self.token))

    def fail(self, error):
        status = "failed" if self.attempt >= self.max_attempts else "retry_wait"
        with transaction(self.dsn) as conn:
            rows(conn, """
                UPDATE batch_cutoff_work SET status=%s,error=%s,token=NULL,lease_until=NULL,
                    available_at=clock_timestamp()+%s*interval '1 second'
                WHERE scope_id=%s AND cutoff=%s AND token=%s AND status='running'
                RETURNING attempt
            """, (status, str(error)[:2000], min(120, 2 ** self.attempt), self.scope, self.cutoff, self.token))

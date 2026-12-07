-- reliable-command V1: the troubleshooting queue (TSQ).
-- A message that cannot complete stays in its pgmq queue, hidden for good ("parked"), so the
-- later messages of its FIFO group wait behind it; this table says why, for an operator, who
-- retries it (visible again) or cancels it (deleted).
-- Schema reliable exists already: migrate creates it, or a DBA creates it for the app's role.
CREATE TABLE IF NOT EXISTS reliable.tsq (
    id bigserial PRIMARY KEY,
    queue text NOT NULL,
    msg_id bigint NOT NULL,
    fifo_group text,
    message jsonb NOT NULL,
    reason text NOT NULL,
    attempts integer NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolution text CHECK (resolution IN ('retried', 'cancelled')),
    resolved_at timestamptz,
    note text
);

-- at most one open entry per message
CREATE UNIQUE INDEX IF NOT EXISTS tsq_open ON reliable.tsq (queue, msg_id) WHERE resolution IS NULL;

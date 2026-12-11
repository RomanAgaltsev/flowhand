-- +goose Up
ALTER TABLE tasks
ADD COLUMN traceparent text,
ADD COLUMN tracestate text;
ALTER TABLE tasks_archive
ADD COLUMN traceparent text,
ADD COLUMN tracestate text;
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION move_to_archive()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO tasks_archive (id,idempotency_key,payload,status,created_at,handler,tenant_id,
        priority,earliest_at,attempt,max_attempts,shard_id,cancel_requested,updated_at,started_at,
        worker_id,lease_until,lease_epoch,trace_id,finished_at,traceparent,tracestate)
    VALUES (NEW.id,NEW.idempotency_key,NEW.payload,NEW.status,NEW.created_at,NEW.handler,NEW.tenant_id,
        NEW.priority,NEW.earliest_at,NEW.attempt,NEW.max_attempts,NEW.shard_id,NEW.cancel_requested,NEW.updated_at,NEW.started_at,
        NEW.worker_id,NEW.lease_until,NEW.lease_epoch,NEW.trace_id,now(),NEW.traceparent,NEW.tracestate);
    DELETE FROM tasks WHERE id=NEW.id;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd
-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION move_to_archive()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO tasks_archive (id,idempotency_key,payload,status,created_at,handler,tenant_id,
        priority,earliest_at,attempt,max_attempts,shard_id,cancel_requested,updated_at,started_at,
        worker_id,lease_until,lease_epoch,trace_id,finished_at)
    VALUES (NEW.id,NEW.idempotency_key,NEW.payload,NEW.status,NEW.created_at,NEW.handler,NEW.tenant_id,
        NEW.priority,NEW.earliest_at,NEW.attempt,NEW.max_attempts,NEW.shard_id,NEW.cancel_requested,NEW.updated_at,NEW.started_at,
        NEW.worker_id,NEW.lease_until,NEW.lease_epoch,NEW.trace_id,now());
    DELETE FROM tasks WHERE id=NEW.id;
    RETURN NULL;
END; $$;
-- +goose StatementEnd
ALTER TABLE tasks_archive
DROP COLUMN traceparent,
DROP COLUMN tracestate;
ALTER TABLE tasks
DROP COLUMN traceparent,
DROP COLUMN tracestate;

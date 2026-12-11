package tasks

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/propagation"

	domaintasks "github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
	"github.com/RomanAgaltsev/flowhand/internal/repository"
	"github.com/RomanAgaltsev/flowhand/internal/storage/queries"
)

// uniqueViolation is Postgres SQLSTATE 23505.
const uniqueViolation = "23505"

// Repo is the Postgres-backed task repository. It resolves its DBTX per call
// so the same instance works inside a transaction or on the bare pool,
// depending on what the Resolver finds bound to the context.
type Repo struct {
	resolver repository.Resolver
}

// New returns a task repository that resolves its connection through r.
func New(r repository.Resolver) *Repo {
	return &Repo{resolver: r}
}

// Insert persists a new task, its attempt history, and - when a claim is supplied
// - its ledger row, in whatever transaction the Resolver hands back, so they
// commit together. The ledger's composite PK (tenant_id, handler,
// idempotency_key) is the durable dedup floor; tasks carries no uniqueness of
// its own since the archive trigger would evaporate it on completion.
func (r *Repo) Insert(ctx context.Context, t domaintasks.Task, claim *domaintasks.IdempotencyClaim) error {
	q := queries.New(r.resolver.Resolve(ctx))
	params := toRow(t, claim, repository.TraceID(ctx))
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	if parent := carrier.Get("traceparent"); parent != "" {
		params.Traceparent = &parent
	}
	if state := carrier.Get("tracestate"); state != "" {
		params.Tracestate = &state
	}
	if err := q.CreateTask(ctx, params); err != nil {
		return fmt.Errorf("insert task %s: %w", t.ID(), err)
	}
	// Empty on the submit path - a freshly-submitted task has no attempts. The
	// loop is here so the aggregate and the row never disagree once a caller
	// inserts a task that already has history.
	for _, a := range toAttemptRows(t) {
		if err := q.CreateAttempt(ctx, a); err != nil {
			return fmt.Errorf("insert attempt %d of task %s: %w", a.Attempt, t.ID(), err)
		}
	}
	if claim == nil {
		return nil
	}
	err := q.InsertIdempotencyKey(ctx, queries.InsertIdempotencyKeyParams{
		TenantID:       defaultTenantID,
		Handler:        t.Handler().Name(),
		IdempotencyKey: claim.Key.String(),
		TaskID:         t.ID(),
		PayloadHash:    claim.Fingerprint[:],
	})
	if isUniqueViolation(err) {
		return fmt.Errorf("insert task %s: %w", t.ID(), domaintasks.ErrConflict)
	}
	if err != nil {
		return fmt.Errorf("insert idempotency key: %w", err)
	}
	return nil
}

// Get returns a task from repo by id, with its attempt history.
func (r *Repo) Get(ctx context.Context, id uuid.UUID) (domaintasks.Task, error) {
	q := queries.New(r.resolver.Resolve(ctx))
	row, err := q.GetTaskByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		archived, aerr := q.GetArchivedTaskByID(ctx, id)
		if aerr != nil {
			return domaintasks.Task{}, fmt.Errorf("get task %s: %w", id, translate(aerr))
		}
		row, err = taskFromArchive(archived), nil
	}
	if err != nil {
		return domaintasks.Task{}, fmt.Errorf("get task %s: %w", id, translate(err))
	}
	return r.hydrate(ctx, q, row)
}

// GetIdempotencyRecord returns what a key resolves to in the ledger: the task
// the first submit created and the fingerprint of its payload.
//
// The contract, pinned by TestRepo_GetIdempotencyRecord and TestFingerprintFromRow:
//   - scoped exactly as the primary key is: defaultTenantID, handler, key;
//   - a miss is domaintasks.ErrNotFound, through translate;
//   - a payload_hash that is not 16 bytes is an error, never a truncated or
//     zero-padded fingerprint.
func (r *Repo) GetIdempotencyRecord(
	ctx context.Context, handler domaintasks.Handler, key domaintasks.IdempotencyKey,
) (domaintasks.IdempotencyRecord, error) {
	q := queries.New(r.resolver.Resolve(ctx))
	row, err := q.GetIdempotencyRecord(ctx, queries.GetIdempotencyRecordParams{
		TenantID:       defaultTenantID,
		Handler:        handler.Name(),
		IdempotencyKey: key.String(),
	})
	if err != nil {
		return domaintasks.IdempotencyRecord{}, fmt.Errorf("get idempotency record for key %s: %w", key.String(), translate(err))
	}
	fp, err := fingerprintFromRow(row.PayloadHash)
	if err != nil {
		return domaintasks.IdempotencyRecord{}, fmt.Errorf("get idempotency record for key %s: %w", key.String(), err)
	}
	return domaintasks.IdempotencyRecord{TaskID: row.TaskID, Fingerprint: fp}, nil
}

// GetForUpdate returns the task with its attempt history, row-locked until the
// surrounding transaction ends. Outside a transaction the lock evaporates when
// the statement returns - the port documents this. The repo cannot enforce it.
func (r *Repo) GetForUpdate(ctx context.Context, id uuid.UUID) (domaintasks.Task, error) {
	q := queries.New(r.resolver.Resolve(ctx))
	row, err := q.GetTaskForUpdate(ctx, id)
	if err != nil {
		return domaintasks.Task{}, fmt.Errorf("get task %s for update: %w", id, translate(err))
	}
	return r.hydrate(ctx, q, row)
}

// PersistTransition writes the attempt row and the fenced status update.
// fenceEpoch is the epoch stamped AT DISPATCH and echoed by the worker - never
// a fresh lookup. Returns rows affected by the fenced UPDATE:
// 0 means the epoch moved and the caller must abort WITHOUT emitting events.
// On 0 the attempt row is skipped too: no audit record for a write we did
// not win.
func (r *Repo) PersistTransition(ctx context.Context, t domaintasks.Task, fenceEpoch int64) (int64, error) {
	q := queries.New(r.resolver.Resolve(ctx))

	rows, err := q.UpdateTaskStatus(ctx, queries.UpdateTaskStatusParams{
		ID:         t.ID(),
		Status:     string(t.Status()),
		EarliestAt: t.EarliestAt(),
		Attempt:    int32(t.AttemptCount()),
		LeaseEpoch: &fenceEpoch,
	})
	if err != nil {
		return 0, fmt.Errorf("persist transition of task %s: %w", t.ID(), err)
	}
	if rows == 0 {
		return 0, nil // fence rejected, caller branches on this
	}

	// The transition touched only the LAST attempt (Start appends one,
	// finishOpenAttempt closes one). Write exactly that row.
	if attempts := t.Attempts(); len(attempts) > 0 {
		last := attempts[len(attempts)-1]
		// AttemptCount rather than len: the domain's uint8 widens to the column's
		// int32 safely, where int -> int32 is a G115 narrowing.
		n := int32(t.AttemptCount())
		if err := q.UpsertAttempt(ctx, queries.UpsertAttemptParams{
			ID:            last.ID(),
			TaskID:        t.ID(),
			Attempt:       n,
			WorkerID:      last.WorkerID(),
			Status:        string(last.Status()),
			StartedAt:     last.StartedAt(),
			FinishedAt:    last.FinishedAt(),
			LastHeartbeat: last.LastHeartbeat(),
			ErrorClass:    ref(last.ErrorClass()),
			ErrorMessage:  ref(last.ErrorMessage()),
		}); err != nil {
			return rows, fmt.Errorf("upsert attempt %d of task %s: %w", n, t.ID(), err)
		}
	}
	return rows, nil
}

// errHeartbeatNotImplemented keeps the ports complete before the worker runtime
// exists; the fenced, ceiling-bounded SQL lands with the heartbeat work.
var errHeartbeatNotImplemented = errors.New("not implemented: lands with worker heartbeats")

// ExtendLease satisfies task.TasksRepo until the heartbeat work lands the fenced,
// ceiling-bounded UPDATE. It always returns errHeartbeatNotImplemented.
func (r *Repo) ExtendLease(ctx context.Context, id uuid.UUID, until time.Time, fenceEpoch int64, ceiling time.Duration) (int64, error) {
	return 0, errHeartbeatNotImplemented
}

// Heartbeat satisfies task.AttemptsRepo until the heartbeat work lands the task_attempts
// write. It always returns errHeartbeatNotImplemented.
func (r *Repo) Heartbeat(ctx context.Context, taskID uuid.UUID, progress *float32, now time.Time) error {
	return errHeartbeatNotImplemented
}

// hydrate loads a task row's attempts and rebuilds the aggregate. Two queries
// rather than a join: the attempt list is unbounded in principle and a join
// would repeat every task column per attempt. Both run on the same DBTX, so
// inside a transaction they see one consistent snapshot.
func (r *Repo) hydrate(ctx context.Context, q *queries.Queries, row queries.Task) (domaintasks.Task, error) {
	attempts, err := q.ListTaskAttempts(ctx, row.ID)
	if err != nil {
		return domaintasks.Task{}, fmt.Errorf("list attempts of task %s: %w", row.ID, translate(err))
	}
	return toDomain(row, attempts)
}

// translate maps driver errors to domain sentinels so no layer above this one
// has to import pgx.
func translate(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domaintasks.ErrNotFound
	}
	return err
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolation
}

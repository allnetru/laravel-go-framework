package queue

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/internal/telemetry"
)

// Batch describes the state and progress of a dispatched job batch loaded with
// [Queue.FindBatch]. It marshals to JSON with computed processed_jobs and
// progress fields so an HTTP handler can return it directly.
type Batch struct {
	// ID is the unique identifier assigned when the batch was dispatched.
	ID BatchID `json:"id"`
	// Name is the optional display name set with [PendingBatch.Name].
	Name string `json:"name"`
	// TotalJobs is the total number of jobs in the batch, including jobs added
	// dynamically with [Attempt.AddToBatch].
	TotalJobs int `json:"total_jobs"`
	// PendingJobs is the number of jobs that have not yet succeeded or been
	// skipped.
	PendingJobs int `json:"pending_jobs"`
	// FailedJobs is the number of jobs in the batch that failed permanently.
	FailedJobs int `json:"failed_jobs"`
	// CreatedAt is the time the batch was created.
	CreatedAt time.Time `json:"created_at"`
	// CancelledAt is the time the batch was canceled, or nil if it has not
	// been canceled.
	CancelledAt *time.Time `json:"cancelled_at"`
	// FinishedAt is the time every job in the batch finished, or nil if the
	// batch is still running.
	FinishedAt *time.Time `json:"finished_at"`
}

// ProcessedJobs returns the number of jobs in the batch that have succeeded or
// been skipped.
func (b *Batch) ProcessedJobs() int {
	return b.TotalJobs - b.PendingJobs
}

// Progress returns the percentage of jobs processed so far, from 0 to 100. An
// empty batch returns 100.
func (b *Batch) Progress() int {
	if b.TotalJobs == 0 {
		return 100
	}

	return b.ProcessedJobs() * 100 / b.TotalJobs
}

// MarshalJSON encodes the batch along with its computed processed_jobs and
// progress fields so clients polling the batch do not have to calculate them.
func (b *Batch) MarshalJSON() ([]byte, error) {
	type fields Batch
	return json.Marshal(struct {
		*fields
		ProcessedJobs int `json:"processed_jobs"`
		Progress      int `json:"progress"`
	}{(*fields)(b), b.ProcessedJobs(), b.Progress()})
}

// Finished reports whether every job in the batch has finished running.
func (b *Batch) Finished() bool { return b.FinishedAt != nil }

// Cancelled reports whether the batch was canceled, either manually or because
// a job failed without [PendingBatch.AllowFailures].
func (b *Batch) Cancelled() bool { return b.CancelledAt != nil }

// PendingBatch configures a batch of jobs before dispatch. Create one with
// [NewBatch] or [Queue.Batch]. Each configuration method returns a new copy.
type PendingBatch struct {
	q                    *Queue
	jobs                 []any
	name                 string
	then, catch, finally []any
	allowFailures        bool
}

// Batch returns a [*PendingBatch] that dispatches jobs on q, matching
// [NewBatch].
func (q *Queue) Batch(jobs ...any) *PendingBatch {
	return &PendingBatch{q: q, jobs: jobs}
}

// Name returns a copy of b with the given display name stored on the [Batch].
func (b *PendingBatch) Name(name string) *PendingBatch {
	copied := *b
	copied.name = name

	return &copied
}

// Then returns a copy of b that runs callbacks once every job in the batch has
// succeeded. Each callback must be registered in laravel.Options.Jobs and
// define Then(ctx context.Context) error or
// Then(ctx context.Context, batch *queue.Batch) error.
func (b *PendingBatch) Then(callbacks ...any) *PendingBatch {
	copied := *b
	copied.then = slices.Concat(b.then, callbacks)

	return &copied
}

// Catch returns a copy of b that runs callbacks with the failing error when
// the first job in the batch fails permanently. Each callback must be
// registered in laravel.Options.Jobs and define
// Catch(ctx context.Context, err error) error or
// Catch(ctx context.Context, batch *queue.Batch, err error) error.
func (b *PendingBatch) Catch(callbacks ...any) *PendingBatch {
	copied := *b
	copied.catch = slices.Concat(b.catch, callbacks)

	return &copied
}

// Finally returns a copy of b that runs callbacks once every job in the batch
// has finished, whether it succeeded, failed, or was skipped. Each callback
// must be registered in laravel.Options.Jobs and define
// Finally(ctx context.Context) error or
// Finally(ctx context.Context, batch *queue.Batch) error.
func (b *PendingBatch) Finally(callbacks ...any) *PendingBatch {
	copied := *b
	copied.finally = slices.Concat(b.finally, callbacks)

	return &copied
}

// AllowFailures returns a copy of b that continues running remaining jobs when
// a job fails permanently instead of canceling the batch. [PendingBatch.Then]
// callbacks run only after every failed job is retried and succeeds.
func (b *PendingBatch) AllowFailures() *PendingBatch {
	copied := *b
	copied.allowFailures = true

	return &copied
}

// OnConnection returns a copy of b whose jobs dispatch on the named connection.
// Dispatching panics if the application does not configure that connection.
func (b *PendingBatch) OnConnection(name string) *PendingBatch {
	copied := *b
	copied.q = b.q.onConnection(name)

	return &copied
}

// OnQueue returns a copy of b whose jobs dispatch on the named queue instead
// of each job's or connection's default queue.
func (b *PendingBatch) OnQueue(name string) *PendingBatch {
	copied := *b
	copied.q = b.q.OnQueue(name)

	return &copied
}

// Delay returns a copy of b whose jobs wait d before becoming available to
// workers. Jobs on [SyncDriver] still run immediately.
func (b *PendingBatch) Delay(d time.Duration) *PendingBatch {
	copied := *b
	copied.q = b.q.Delay(d)

	return &copied
}

// DelayUntil returns a copy of b whose jobs wait until t on the application's
// clock before becoming available to workers.
func (b *PendingBatch) DelayUntil(t time.Time) *PendingBatch {
	copied := *b
	copied.q = b.q.DelayUntil(t)

	return &copied
}

// Dispatch persists the batch, dispatches all of its jobs, and returns the new
// [BatchID]. Inside a database transaction, the batch is created and
// dispatched after the outermost transaction commits.
func (b *PendingBatch) Dispatch(ctx context.Context) (BatchID, error) {
	q := b.q.in(ctx, "a queue.NewBatch dispatch")
	spec, err := b.build(q)
	if err == nil {
		err = q.recordBatch(ctx, spec)
	}
	if err == nil {
		err = q.deduplicates(len(spec.Jobs))
	}
	if err != nil {
		return "", err
	}

	return spec.ID, db.AfterCommit(ctx, func(ctx context.Context) error {
		return q.dispatchBatch(ctx, spec, q.delayAt(ctx))
	})
}

// batchSpec is a batch as the queue stores it until it's dispatched, such
// as in a chain.
type batchSpec struct {
	ID         BatchID      `json:"id"`
	Name       string       `json:"name,omitempty"`
	Jobs       []chain      `json:"jobs"`
	Options    batchOptions `json:"options"`
	Connection string       `json:"connection,omitempty"`
	Queue      string       `json:"queue,omitempty"`
	Group      string       `json:"group,omitempty"`
}

// batchOptions are kept with the batch's row, for the worker that finishes
// it.
type batchOptions struct {
	Then          []encoded `json:"then,omitempty"`
	Catch         []encoded `json:"catch,omitempty"`
	Finally       []encoded `json:"finally,omitempty"`
	AllowFailures bool      `json:"allow_failures,omitempty"`
	// Next is the chain that continues once the batch has finished, when
	// the batch is a step of a chain.
	Next *chain `json:"next,omitempty"`
}

// build encodes the batch on q, which is b.q bound to a queue.
func (b *PendingBatch) build(q *Queue) (*batchSpec, error) {
	members, err := q.members(b.jobs)
	if err != nil {
		return nil, err
	}
	for _, member := range members {
		for _, l := range member.Jobs {
			if l.Batch != nil {
				return nil, errors.New("queue: a chain in a batch can't hold another batch")
			}
		}
	}
	spec := &batchSpec{
		ID:         BatchID(NewID()),
		Name:       b.name,
		Jobs:       members,
		Options:    batchOptions{AllowFailures: b.allowFailures},
		Connection: q.connection,
		Queue:      q.queue,
		Group:      q.group,
	}
	for _, callbacks := range []struct {
		from   []any
		into   *[]encoded
		method string
	}{{b.then, &spec.Options.Then, "Then"}, {b.catch, &spec.Options.Catch, "Catch"}, {b.finally, &spec.Options.Finally, "Finally"}} {
		for _, callback := range callbacks.from {
			e, err := q.encodeCallback(callback)
			if err != nil {
				return nil, err
			}
			if _, ok := reflect.TypeOf(callback).MethodByName(callbacks.method); !ok {
				return nil, fmt.Errorf("queue: the batch's %s callback %T has no %s method", callbacks.method, callback, callbacks.method)
			}
			*callbacks.into = append(*callbacks.into, e)
		}
	}

	return spec, nil
}

func (s *batchSpec) memberIDs() []string {
	var ids []string
	for _, member := range s.Jobs {
		ids = append(ids, member.memberIDs()...)
	}

	return ids
}

// dispatchBatch stores the batch and dispatches each of its chains.
func (q *Queue) dispatchBatch(ctx context.Context, spec *batchSpec, delay time.Duration) error {
	if fake, ok := q.shared.fake.Get(); ok {
		fake.RecordBatch(q.batched(spec))
		return nil
	}
	store := q.shared.cfg.Batches
	if store == nil {
		return errNoBatches
	}
	if err := store.create(ctx, spec); err != nil {
		return err
	}
	if len(spec.Jobs) == 0 {
		batch, _, err := store.Find(ctx, spec.ID)
		if err != nil {
			return err
		}
		q.callBatch(ctx, spec.Options.Then, "Then", batch, nil)
		q.callBatch(ctx, spec.Options.Finally, "Finally", batch, nil)

		return q.continueAfter(ctx, spec.Options)
	}
	for _, member := range spec.Jobs {
		member.Connection = cmp.Or(member.Connection, spec.Connection)
		member.Queue = cmp.Or(member.Queue, spec.Queue)
		member.Group = cmp.Or(member.Group, spec.Group)
		if err := q.dispatchChain(ctx, member, spec.ID, delay); err != nil {
			return err
		}
	}

	return nil
}

var errNoBatches = errors.New("queue: batches keep their progress in the database, but the application has none: set DATABASE_URL")

// continueAfter dispatches the chain that follows a finished batch.
func (q *Queue) continueAfter(ctx context.Context, options batchOptions) error {
	if options.Next == nil {
		return nil
	}

	return q.dispatchChain(ctx, *options.Next, "", 0)
}

// callBatch calls each callback's method. A callback isn't queued, so it
// isn't retried: its error is logged.
func (q *Queue) callBatch(ctx context.Context, callbacks []encoded, method string, batch *Batch, err error) {
	for _, callback := range callbacks {
		if callErr := q.callback(ctx, callback, method, batch, err); callErr != nil {
			q.shared.logger.ErrorContext(telemetry.LoggingError(ctx, callErr), callErr.Error(), "callback", callback.Job, "batch", batchIDOf(batch))
		}
	}
}

func (q *Queue) callback(ctx context.Context, callback encoded, method string, batch *Batch, failure error) error {
	d, ok := q.shared.byName[callback.Job]
	if !ok {
		return &UnknownJobError{Job: callback.Job}
	}
	value, err := q.decode(ctx, d, callback.Data, callback.Databases)
	if _, missing := errors.AsType[*MissingModelsError](err); missing && !d.failWhenMissingModels {
		q.shared.logger.InfoContext(ctx, "skipped a batch callback whose models are gone", "callback", callback.Job, "error", err)
		return nil
	}
	if err != nil {
		return err
	}
	switch method {
	case "Then":
		return d.then.call(value, ctx, batch)
	case "Catch":
		return d.catch.call(value, ctx, batch, reflect.ValueOf(&failure).Elem())
	case "Finally":
		return d.finally.call(value, ctx, batch)
	}

	return nil
}

func batchIDOf(b *Batch) BatchID {
	if b == nil {
		return ""
	}

	return b.ID
}

// FindBatch loads the [Batch] with the given id. It returns false with a nil
// error if no batch has that id, or an error if batch storage is not
// configured.
func (q *Queue) FindBatch(ctx context.Context, id BatchID) (*Batch, bool, error) {
	if q.shared.cfg.Batches == nil {
		return nil, false, errNoBatches
	}

	return q.shared.cfg.Batches.Find(ctx, id)
}

// CancelBatch marks the batch with the given id as canceled. Jobs that have
// not yet started are skipped when reserved, and the batch's
// [PendingBatch.Then] callbacks do not run.
func (q *Queue) CancelBatch(ctx context.Context, id BatchID) error {
	if q.shared.cfg.Batches == nil {
		return errNoBatches
	}

	return q.shared.cfg.Batches.cancel(ctx, id)
}

// RetryBatch re-dispatches every permanently failed job in the batch with the
// given id and returns how many jobs were retried. It returns an error if the
// batch does not exist, failed job storage is disabled, or the batch was
// canceled (batches must be dispatched with [PendingBatch.AllowFailures] to
// support retrying failed jobs).
func (q *Queue) RetryBatch(ctx context.Context, id BatchID) (int, error) {
	store, failed := q.shared.cfg.Batches, q.shared.cfg.Failed
	switch {
	case store == nil:
		return 0, errNoBatches
	case failed == nil:
		return 0, errors.New("queue: failed jobs aren't kept, so the batch's failed jobs can't be retried")
	}
	batch, ok, err := store.Find(ctx, id)
	switch {
	case err != nil:
		return 0, err
	case !ok:
		return 0, fmt.Errorf("queue: no batch has the ID `%s`", id)
	case batch.Cancelled():
		return 0, fmt.Errorf("queue: batch `%s` was cancelled, so its failed jobs can't be retried: dispatch it with `AllowFailures` to retry its failed jobs", id)
	}
	ids, err := store.failedJobs(ctx, id)
	if err != nil {
		return 0, err
	}
	retried := 0
	for _, jobID := range ids {
		job, ok, err := failed.Find(ctx, jobID)
		if err != nil {
			return retried, err
		}
		if !ok {
			continue
		}
		if err := q.Retry(ctx, job); err != nil {
			return retried, err
		}
		retried++
	}

	return retried, nil
}

// PruneBatches deletes batches matching which that are older than before and
// returns the number of deleted batches.
func (q *Queue) PruneBatches(ctx context.Context, before time.Time, which Prune) (int64, error) {
	if q.shared.cfg.Batches == nil {
		return 0, errNoBatches
	}

	return q.shared.cfg.Batches.prune(ctx, which, before)
}

// Prune selects which batches [Queue.PruneBatches] deletes.
type Prune int

const (
	// PruneFinished selects batches that finished before the cutoff time.
	PruneFinished Prune = iota
	// PruneUnfinished selects unfinished batches created before the cutoff
	// time.
	PruneUnfinished
	// PruneCancelled selects canceled batches created before the cutoff time.
	PruneCancelled
)

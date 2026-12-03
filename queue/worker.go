package queue

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/internal/callsite"
	"go.laravel.com/internal/scope"
	"go.laravel.com/internal/telemetry"
	"go.laravel.com/internal/values"
)

// errorsTTL is how long the worker counts a job's errors for MaxErrors.
const errorsTTL = 24 * time.Hour

// JobInfo identifies the job associated with a [JobProcessed] or [JobFailed]
// event.
type JobInfo struct {
	// ID is the [JobID] assigned when the job was dispatched.
	ID JobID
	// Name is the registered job name.
	Name string
	// Connection is the queue connection on which the job ran.
	Connection string
	// Queue is the queue name from which the job was reserved.
	Queue string
	// Attempt is the 1-based attempt number for this execution.
	Attempt int
}

// JobProcessed is emitted after a worker finishes processing a job attempt.
type JobProcessed struct {
	// Job identifies the job that ran.
	Job JobInfo
	// Outcome describes how the attempt ended.
	Outcome Outcome
	// Duration is the total elapsed time to process and settle the job.
	Duration time.Duration
}

// JobFailed is emitted after a job fails permanently on a worker.
type JobFailed struct {
	// Job identifies the job that failed.
	Job JobInfo
	// Err is the error that caused the permanent failure.
	Err error
}

// Worker reserves and executes jobs from a single queue connection. The
// queue:work command runs a Worker loop.
type Worker struct {
	q          *Queue
	connection string
	driver     Driver
}

// Worker returns a [*Worker] for the named connection. It returns an error if
// no connection with that name is configured.
func (q *Queue) Worker(connection string) (*Worker, error) {
	conn, ok := q.shared.cfg.Connections[connection]
	if !ok {
		return nil, fmt.Errorf("queue: there is no queue connection named %q", connection)
	}

	return &Worker{q: q, connection: connection, driver: conn.Driver}, nil
}

// Reserve claims the next available job from the first non-empty queue in
// queues, or returns nil with a nil error if no job is available.
func (w *Worker) Reserve(ctx context.Context, queues []string) (Reserved, error) {
	return w.driver.Reserve(ctx, queues)
}

// Processed summarizes the result of a single [Worker.Process] call.
type Processed struct {
	// Name is the registered job name, or "an unreadable job" if the payload
	// could not be parsed.
	Name string
	// Outcome describes how the attempt ended.
	Outcome Outcome
	// Duration is the elapsed time spent running and settling the job.
	Duration time.Duration
	// Err is the error returned by the job when the attempt failed.
	Err error
}

// place is where a run came from.
type place struct {
	connection, queue string
	number            int
}

// Process executes a single attempt of job while renewing its reservation
// every [Heartbeat], then deletes, releases, or permanently fails it according
// to the result. It returns an error only if settling the job with the driver
// fails, such as when the backend cannot be reached.
func (w *Worker) Process(ctx context.Context, job Reserved) (Processed, error) {
	ctx = db.TrackWrites(ctx)
	started := time.Now()
	p, err := decodePayload(job.Payload())
	if err == nil {
		ctx, err = p.restore(ctx)
	}
	if err != nil {
		return w.unreadable(ctx, job, err, started)
	}
	pl := place{connection: w.connection, queue: job.Queue(), number: job.Attempts()}
	options := w.q.options(p.Job, p.Data)
	var counted *errorCount
	if options.MaxErrors > 0 {
		counted = &errorCount{q: w.q, max: options.MaxErrors, id: p.ID}
	}

	spanCtx, span := startSpan(ctx, p, pl, messagingSystem(job))
	res, exhausted := w.exhausted(ctx, job, p, options, counted)
	if !exhausted {
		stop := w.heartbeat(ctx, job)
		res = w.q.attempt(spanCtx, p, pl, options)
		stop()
		if counted != nil {
			counted.finished(ctx)
		}
		res = res.waitForLimit(ctx, p, options).withinRetryFor(ctx, p, options, job.Attempts())
	}
	outcome, err := w.settle(ctx, spanCtx, job, p, pl, options, counted, res)
	endSpan(span, res)
	if err != nil {
		return Processed{}, err
	}
	processed := Processed{Name: p.Job, Outcome: outcome, Duration: time.Since(started)}
	if res.kind == ranFailed {
		processed.Err = res.err
	}
	w.q.emit(ctx, JobProcessed{Job: info(p, pl), Outcome: outcome, Duration: processed.Duration})

	return processed, nil
}

// exhausted fails a job that has run past its RetryFor or its Tries, or
// that stopped its last worker on its last MaxErrors, and reports whether
// it did.
func (w *Worker) exhausted(ctx context.Context, job Reserved, p *payload, options Options, counted *errorCount) (result, bool) {
	if expiresWithin(ctx, p, options, 0) {
		return failure(fmt.Errorf("queue: %s has run past its RetryFor", p.Job), false), true
	}
	if options.RetryFor == 0 && job.Attempts() > options.tries() {
		return failure(fmt.Errorf("queue: %s has been attempted more than its %d Tries allow", p.Job, options.tries()), false), true
	}
	if counted == nil || counted.started(ctx) {
		return result{}, false
	}
	w.q.shared.logger.WarnContext(ctx, "the worker running this job stopped before it finished, which counts as an error")
	if counted.exceeded(ctx) {
		return failure(fmt.Errorf("queue: %s stopped its worker, and that was the last of its %d MaxErrors", p.Job, counted.max), false), true
	}

	return result{}, false
}

// expiresWithin reports whether the job's RetryFor ends within d, on the
// clock of the application that ctx carries.
func expiresWithin(ctx context.Context, p *payload, options Options, d time.Duration) bool {
	return options.RetryFor > 0 && p.DispatchedAt+int64(options.RetryFor/time.Second) <= scope.Now(ctx).Add(d).Unix()
}

// heartbeat renews the job's reservation every [Heartbeat] until stop is
// called.
func (w *Worker) heartbeat(ctx context.Context, job Reserved) (stop func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(Heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				held, err := job.Renew(ctx)
				switch {
				case err != nil:
					w.q.shared.logger.WarnContext(ctx, "the job's reservation couldn't be renewed", "error", err)
				case !held:
					w.q.shared.logger.WarnContext(ctx, "another worker took over this job after its reservation lapsed, so it may run twice")
					return
				}
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}

// settle carries out how the run ended. Queue bookkeeping uses ctx (outside
// the job's span), while failure reporting and Failed hooks use spanCtx so
// error logs and panic stacks attach as span events.
func (w *Worker) settle(ctx, spanCtx context.Context, job Reserved, p *payload, pl place, options Options, counted *errorCount, res result) (Outcome, error) {
	ctx = context.WithoutCancel(ctx)
	spanCtx = context.WithoutCancel(spanCtx)
	switch res.kind {
	case ranReleased:
		_, err := job.Release(ctx, res.delay)
		return Released, err
	case ranFailed:
		if res.retry && !w.outOfRetries(ctx, job, options, counted) {
			delay := options.backoff(job.Attempts())
			w.q.warnRetry(spanCtx, res.err, "attempt", pl.number, "retry_in", delay.String())
			_, err := job.Release(ctx, delay)
			return Retrying, err
		}
		held, kept, err := remove(ctx, job, res.err)
		if err != nil {
			return Failed, err
		}
		if held {
			if !kept {
				w.q.recordFailed(ctx, FailedJob{ID: p.ID, Connection: pl.connection, Queue: pl.queue, Payload: job.Payload(), Error: res.err.Error(), FailedAt: scope.Now(ctx)})
			}
			w.q.failForGood(spanCtx, p, pl, options, res.err)
		}
		if counted != nil {
			counted.forget(ctx)
		}

		return Failed, nil
	}
	_, err := job.Delete(ctx)
	if counted != nil {
		counted.forget(ctx)
	}

	return res.kind.outcome(), err
}

// outOfRetries reports whether a failed job has used its last Tries or
// MaxErrors. [result.withinRetryFor] already ended a job whose RetryFor
// ends before its next attempt.
func (w *Worker) outOfRetries(ctx context.Context, job Reserved, options Options, counted *errorCount) bool {
	if options.RetryFor == 0 && job.Attempts() >= options.tries() {
		return true
	}

	return counted != nil && counted.exceeded(ctx)
}

// unreadable fails a job whose payload can't be read.
func (w *Worker) unreadable(ctx context.Context, job Reserved, err error, started time.Time) (Processed, error) {
	var stored struct {
		ID  JobID  `json:"id"`
		Job string `json:"job"`
	}
	_ = json.Unmarshal(job.Payload(), &stored)
	name := cmp.Or(stored.Job, "an unreadable job")
	ctx = values.WithEntry(ctx, slog.String("job", name))
	held, kept, deleteErr := remove(ctx, job, err)
	if deleteErr != nil {
		return Processed{}, deleteErr
	}
	if held && !kept {
		w.q.recordFailed(ctx, FailedJob{
			ID: JobID(cmp.Or(string(stored.ID), NewID())), Connection: w.connection, Queue: job.Queue(),
			Payload: job.Payload(), Error: err.Error(), FailedAt: scope.Now(ctx),
		})
	}
	if held {
		w.q.reportFailure(ctx, "", err)
	}

	return Processed{Name: name, Outcome: Failed, Duration: time.Since(started), Err: err}, nil
}

// failForGood ends the chain and batch of a job that failed for good, runs
// its Failed method, and reports the error.
func (q *Queue) failForGood(ctx context.Context, p *payload, pl place, options Options, err error) {
	q.failChainAndBatch(ctx, p, err)
	q.runFailed(ctx, p, pl, options, err)
	q.emit(ctx, JobFailed{Job: info(p, pl), Err: err})
	q.reportFailure(ctx, p.Job, err, "attempt", pl.number)
}

// warnRetry logs err, with attrs, as a warning about an attempt that failed
// and will be retried. Only the failure that ends the job is reported.
func (q *Queue) warnRetry(ctx context.Context, err error, attrs ...any) {
	if panicked, ok := errors.AsType[*PanicError](err); ok {
		attrs = append(attrs, "stack", string(panicked.Stack))
	}
	q.shared.logger.WarnContext(telemetry.LoggingError(ctx, err), "the job failed and will be retried: "+err.Error(), attrs...)
}

// reportFailure reports err as the failure of the job named job, or of an
// unreadable job when job is "", to the
// application that ctx carries, which logs it and passes it to its
// Errors.Report hook, or logs it with attrs when ctx carries none. Its
// location is where the job panicked, or else where its Handle is declared.
func (q *Queue) reportFailure(ctx context.Context, job string, err error, attrs ...any) {
	var at string
	if panicked, ok := errors.AsType[*PanicError](err); ok {
		at = callsite.Location(panicked.Stack)
		attrs = append(attrs, "stack", string(panicked.Stack))
	} else if d, ok := q.shared.byName[job]; ok {
		at = callsite.Method(d.typ, "Handle")
	}
	if at != "" {
		attrs = append(attrs, "location", at)
	}
	if app, ok := scope.Find[interface {
		ReportFailure(ctx context.Context, err error, attrs ...any)
	}](ctx); ok {
		app.ReportFailure(ctx, err, attrs...)
		return
	}
	q.shared.logger.ErrorContext(telemetry.LoggingError(ctx, err), err.Error(), attrs...)
}

func (q *Queue) recordFailed(ctx context.Context, job FailedJob) {
	failed := q.shared.cfg.Failed
	if failed == nil {
		return
	}
	if err := failed.record(ctx, job); err != nil {
		q.shared.logger.ErrorContext(telemetry.LoggingError(ctx, err), "a failed job couldn't be kept: "+err.Error())
	}
}

// failChainAndBatch calls the chain's Catch callbacks, and records the job
// as failed in its batch.
func (q *Queue) failChainAndBatch(ctx context.Context, p *payload, err error) {
	q.callBatch(ctx, p.Chain.Catch, "Catch", nil, err)
	if p.Batch == "" {
		return
	}
	if recordErr := q.recordMember(ctx, p, memberFailed, p.Chain.memberIDs(), nil, err); recordErr != nil {
		q.shared.logger.ErrorContext(telemetry.LoggingError(ctx, recordErr), "the job's failure couldn't be recorded in its batch: "+recordErr.Error(), "batch", p.Batch)
	}
}

// runFailed runs the job's Failed method, within the job's timeout.
func (q *Queue) runFailed(ctx context.Context, p *payload, pl place, options Options, err error) {
	d, ok := q.shared.byName[p.Job]
	if !ok || !d.failed.IsValid() {
		return
	}
	ctx, _, cancel := q.runContext(ctx, p, pl, options)
	defer cancel()
	job, decodeErr := q.decode(ctx, d, p.Data, p.Databases)
	if decodeErr != nil {
		return
	}
	if hookErr := call(d.failed, job, ctx, reflect.ValueOf(&err).Elem()); hookErr != nil {
		q.shared.logger.ErrorContext(telemetry.LoggingError(ctx, hookErr), "the job's Failed method failed: "+hookErr.Error())
	}
}

// runContext returns the context of a run of the job's Handle or Failed:
// limited to its timeout, with its [Attempt], as Config.Unit makes it.
func (q *Queue) runContext(ctx context.Context, p *payload, pl place, options Options) (context.Context, *Attempt, context.CancelFunc) {
	timeout := options.timeout()
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, &TimeoutError{Timeout: timeout})
	a := &Attempt{id: p.ID, name: p.Job, connection: pl.connection, queue: pl.queue, number: pl.number, batch: p.Batch, q: q}
	ctx = context.WithValue(ctx, attemptKey{}, a)
	if unit := q.shared.cfg.Unit; unit != nil {
		ctx = unit(ctx)
	}

	return ctx, a, cancel
}

// attempt runs one attempt of the job: its middleware and Handle, then the
// rest of its chain and its batch's bookkeeping.
func (q *Queue) attempt(ctx context.Context, p *payload, pl place, options Options) result {
	cancelled := false
	if p.Batch != "" && q.shared.cfg.Batches != nil {
		var err error
		if cancelled, err = q.shared.cfg.Batches.cancelled(ctx, p.Batch); err != nil {
			return failure(err, true)
		}
	}
	res := result{kind: ranSkipped}
	var a *Attempt
	if !cancelled {
		res, a = q.run(ctx, p, pl, options)
	}

	var err error
	switch res.kind {
	case ranSkipped, ranDebounced, ranMissingModels:
		if p.Batch != "" {
			err = q.recordMember(ctx, p, memberSkipped, p.Chain.memberIDs(), nil, nil)
		}
	case ranSucceeded, ranDeleted:
		err = q.continueChain(ctx, p, a)
	}
	if err != nil {
		return failure(err, true)
	}

	return res
}

// run decodes the job and runs its middleware and Handle.
func (q *Queue) run(ctx context.Context, p *payload, pl place, options Options) (result, *Attempt) {
	d, ok := q.shared.byName[p.Job]
	if !ok {
		return failure(&UnknownJobError{Job: p.Job}, false), nil
	}
	if q.superseded(ctx, p) {
		return result{kind: ranDebounced}, nil
	}
	ctx, a, cancel := q.runContext(ctx, p, pl, options)
	defer cancel()
	job, err := q.decode(ctx, d, p.Data, p.Databases)
	if err != nil {
		return q.unrestorable(ctx, options, err), nil
	}

	err = runSafely(ctx, func(ctx context.Context) error {
		next := func(ctx context.Context) error { return call(d.handle, job, ctx) }
		if d.middleware.IsValid() {
			middleware := d.middleware.Call([]reflect.Value{reflect.ValueOf(job)})[0].Interface().([]Middleware)
			for _, m := range slices.Backward(middleware) {
				inner := next
				next = func(ctx context.Context) error { return m(ctx, inner) }
			}
		}

		return next(ctx)
	})
	if err != nil && context.Cause(ctx) != nil && errors.Is(err, ctx.Err()) {
		err = context.Cause(ctx)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.errs) > 0 && err == nil {
		err = errors.Join(a.errs...)
	}

	return ended(err), a
}

// unrestorable is how a job ends when it couldn't be read back: deleted
// when its models are gone, unless its options ask to fail, failed for
// good when they're gone or its data doesn't decode, and retried when a
// query failed.
func (q *Queue) unrestorable(ctx context.Context, options Options, err error) result {
	_, missing := errors.AsType[*MissingModelsError](err)
	_, undecodable := errors.AsType[*UndecodableError](err)
	switch {
	case missing && !options.FailWhenMissingModels:
		q.shared.logger.InfoContext(ctx, "deleted a queued job whose models are gone", "error", err)
		return result{kind: ranMissingModels}
	case missing || undecodable:
		return failure(err, false)
	}

	return failure(err, true)
}

func runSafely(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = newPanicError(recovered)
		}
	}()

	return fn(ctx)
}

// continueChain dispatches the next step of the job's chain, with the jobs
// its attempt added, in the job's message group, and records its success
// in its batch.
func (q *Queue) continueChain(ctx context.Context, p *payload, a *Attempt) error {
	a.mu.Lock()
	rest := p.Chain
	rest.Group = p.Group
	rest.Jobs = slices.Concat(a.prepended, p.Chain.Jobs, a.appended)
	added, cancel := a.added, a.cancel
	a.mu.Unlock()
	if p.Batch == "" {
		return q.dispatchChain(ctx, rest, "", 0)
	}

	store := q.shared.cfg.Batches
	if store == nil {
		return errNoBatches
	}
	if cancel {
		if err := store.cancel(ctx, p.Batch); err != nil {
			return err
		}
	}
	var addedMembers []chain
	var joined []string
	for _, l := range added {
		if l.Batch != nil {
			return errors.New("queue: a batch can't hold another batch")
		}
		addedMembers = append(addedMembers, chain{Jobs: []link{l}, Connection: p.Chain.Connection, Queue: p.Chain.Queue, Group: p.Group})
		joined = append(joined, l.memberID())
	}
	original := p.Chain.memberIDs()
	for _, l := range rest.Jobs {
		if l.Batch != nil {
			return errors.New("queue: a chain in a batch can't hold another batch")
		}
		if !slices.Contains(original, l.memberID()) {
			joined = append(joined, l.memberID())
		}
	}
	if err := q.recordMember(ctx, p, memberSucceeded, original, joined, nil); err != nil {
		return err
	}
	for _, m := range append(addedMembers, rest) {
		if err := q.dispatchChain(ctx, m, p.Batch, 0); err != nil {
			return err
		}
	}

	return nil
}

// recordMember records how a member of a batch ended, and calls the
// callbacks that makes due.
func (q *Queue) recordMember(ctx context.Context, p *payload, to memberStatus, rest, joined []string, failure error) error {
	store := q.shared.cfg.Batches
	if store == nil {
		return errNoBatches
	}
	due, err := store.record(ctx, p.Batch, string(p.ID), to, rest, joined)
	if err != nil || due == nil {
		return err
	}
	batch, _, err := store.Find(ctx, p.Batch)
	if err != nil {
		return err
	}
	if due.catch {
		q.callBatch(ctx, due.options.Catch, "Catch", batch, failure)
	}
	if due.then {
		q.callBatch(ctx, due.options.Then, "Then", batch, nil)
	}
	if due.finally {
		q.callBatch(ctx, due.options.Finally, "Finally", batch, nil)
		if !due.cancelled {
			return q.continueAfter(ctx, due.options)
		}
	}

	return nil
}

// runOnce runs a job on the sync connection: one attempt, then its Failed
// method when it fails. It returns the job's error.
func (q *Queue) runOnce(ctx context.Context, job routed) error {
	p := job.p
	ctx = p.entry(ctx)
	pl := place{connection: job.connection, queue: job.queue, number: 1}
	ctx, span := startSpan(ctx, p, pl, "sync")
	var res result
	defer func() { endSpan(span, res) }()
	res = q.attempt(ctx, p, pl, job.options)
	if res.kind != ranFailed {
		return nil
	}
	q.failChainAndBatch(ctx, p, res.err)
	q.runFailed(ctx, p, pl, job.options, res.err)

	return res.err
}

func info(p *payload, pl place) JobInfo {
	return JobInfo{ID: p.ID, Name: p.Job, Connection: pl.connection, Queue: pl.queue, Attempt: pl.number}
}

func (q *Queue) emit(ctx context.Context, event any) {
	if q.shared.cfg.Events == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			q.shared.logger.ErrorContext(ctx, newPanicError(recovered).Error())
		}
	}()
	q.shared.cfg.Events(ctx, event)
}

// errorCount counts a job's errors in the cache, for MaxErrors. A run that
// starts while the last one's marker is still set means the last worker
// stopped before it finished, which counts as an error.
type errorCount struct {
	q   *Queue
	max int
	id  JobID
}

func (e *errorCount) keys() (count, running string) {
	return "laravel:job-errors:" + string(e.id), "laravel:job-running:" + string(e.id)
}

func (e *errorCount) started(ctx context.Context) bool {
	_, running := e.keys()
	added, err := e.q.shared.cache.Add(ctx, running, true, errorsTTL)
	if err != nil {
		e.warn(ctx, err)
		return true
	}

	return added
}

func (e *errorCount) finished(ctx context.Context) {
	_, running := e.keys()
	if err := e.q.shared.cache.Forget(ctx, running); err != nil {
		e.warn(ctx, err)
	}
}

func (e *errorCount) exceeded(ctx context.Context) bool {
	count, _ := e.keys()
	n, err := e.q.shared.cache.IncrementOrAdd(ctx, count, 1, errorsTTL)
	if err != nil {
		e.warn(ctx, err)
		return false
	}

	return n >= int64(e.max)
}

func (e *errorCount) forget(ctx context.Context) {
	count, running := e.keys()
	for _, key := range []string{count, running} {
		if err := e.q.shared.cache.Forget(ctx, key); err != nil {
			e.warn(ctx, err)
		}
	}
}

func (e *errorCount) warn(ctx context.Context, err error) {
	e.q.shared.logger.WarnContext(ctx, "a job's errors couldn't be counted in the cache", "error", err)
}

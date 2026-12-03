package queue

import (
	"context"
	"time"
)

// Attempted records the outcome of a single job attempt executed by
// [Queue.Attempt] in tests.
type Attempted struct {
	// Outcome is one of [Succeeded], [Released], [Deleted], [MissingModels],
	// or [Failed].
	Outcome Outcome
	// Delay is the release delay when Outcome is [Released].
	Delay time.Duration
	// Err is the error returned by the job when Outcome is [Failed].
	Err error
	// Retryable reports whether a worker would retry this failure if the job's
	// options allow another attempt.
	Retryable bool
	// Chained holds the jobs prepended or appended to the chain during the
	// attempt, in execution order.
	Chained []any
	// AddedToBatch holds the jobs added to the batch with
	// [Attempt.AddToBatch] during the attempt.
	AddedToBatch []any
	// CancelledBatch reports whether the attempt called [Attempt.CancelBatch].
	CancelledBatch bool
}

// Attempt runs a single attempt of job through its middleware for testing,
// without retrying, calling Failed, or dispatching chained or batched jobs.
// Pass number to set [Attempt.Number] (values below 1 default to 1), and pass
// a non-empty batch to simulate running inside that batch. Tests typically
// call queuetest.Attempt to assert on the returned [Attempted].
func (q *Queue) Attempt(ctx context.Context, job any, number int, batch BatchID) Attempted {
	e, options, err := q.encode(job)
	if err == nil {
		err = q.record(ctx, &e)
	}
	if err != nil {
		return Attempted{Outcome: Failed, Err: err}
	}
	dispatched := q.routed(ctx, e, options)
	p := dispatched.p
	p.DebounceID, p.Batch = "", batch
	res, a := q.run(ctx, p, place{connection: dispatched.connection, queue: dispatched.queue, number: max(number, 1)}, options)
	res = res.waitForLimit(ctx, p, options)

	out := Attempted{Outcome: res.kind.outcome(), Delay: res.delay, Err: res.err, Retryable: res.retry}
	if a != nil {
		a.mu.Lock()
		defer a.mu.Unlock()
		out.Chained = q.linkValues(append(append([]link(nil), a.prepended...), a.appended...))
		out.AddedToBatch = q.linkValues(a.added)
		out.CancelledBatch = a.cancel
	}

	return out
}

func (q *Queue) linkValues(links []link) []any {
	values := make([]any, len(links))
	for i, l := range links {
		if l.Batch != nil {
			values[i] = q.batched(l.Batch)
		} else {
			values[i] = l.Job.value
		}
	}

	return values
}

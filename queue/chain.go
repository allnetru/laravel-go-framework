package queue

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"go.laravel.com/db"
)

// Chain represents a sequence of jobs that run one after another. Each step is
// dispatched only after the previous step succeeds, so a permanent failure
// stops the remaining steps from running. A job that returns [Release] pauses
// the chain until it runs again and succeeds, while a job that returns
// [Delete] allows the chain to continue. Create a Chain with [NewChain] or
// [Queue.Chain].
type Chain struct {
	q     *Queue
	steps []any
	catch []any
}

// Chain returns a [*Chain] that runs jobs sequentially on q, matching
// [NewChain]. Any connection, queue, or SQS message group configured on q
// applies to every job in the chain, while q's delay and deduplication ID
// apply to the first job.
func (q *Queue) Chain(jobs ...any) *Chain {
	return &Chain{q: q, steps: jobs}
}

// Then returns a copy of c with jobs appended to the end of the chain.
func (c *Chain) Then(jobs ...any) *Chain {
	copied := *c
	copied.steps = slices.Concat(c.steps, jobs)

	return &copied
}

// Catch returns a copy of c that runs callbacks when a job in the chain fails
// permanently. Each callback must be registered in laravel.Options.Jobs and
// define Catch(ctx context.Context, err error) error (or also accept a
// *queue.Batch parameter, which receives nil for a chain). The worker invokes
// catch callbacks immediately before the failed job's Failed method and logs
// any callback error without retrying.
func (c *Chain) Catch(callbacks ...any) *Chain {
	copied := *c
	copied.catch = slices.Concat(c.catch, callbacks)

	return &copied
}

// OnConnection returns a copy of c whose jobs dispatch on the named connection.
// Dispatching panics if the application does not configure that connection.
func (c *Chain) OnConnection(name string) *Chain {
	copied := *c
	copied.q = c.q.onConnection(name)

	return &copied
}

// OnQueue returns a copy of c whose jobs dispatch on the named queue instead
// of each job's or connection's default queue.
func (c *Chain) OnQueue(name string) *Chain {
	copied := *c
	copied.q = c.q.OnQueue(name)

	return &copied
}

// Delay returns a copy of c whose first job waits d before becoming available
// to workers. Jobs on [SyncDriver] still run immediately.
func (c *Chain) Delay(d time.Duration) *Chain {
	copied := *c
	copied.q = c.q.Delay(d)

	return &copied
}

// DelayUntil returns a copy of c whose first job waits until t on the
// application's clock before becoming available to workers.
func (c *Chain) DelayUntil(t time.Time) *Chain {
	copied := *c
	copied.q = c.q.DelayUntil(t)

	return &copied
}

// Dispatch pushes the chain's first step onto the queue and returns its
// [JobID], or an empty string if the chain is empty or its first step is a
// [*PendingBatch]. Inside a database transaction, the chain is dispatched
// after the outermost transaction commits.
func (c *Chain) Dispatch(ctx context.Context) (JobID, error) {
	q := c.q.in(ctx, "a queue.NewChain dispatch")
	built, err := c.build(q)
	if err == nil {
		err = q.recordChain(ctx, &built)
	}
	if err != nil {
		return "", err
	}
	if len(built.Jobs) == 0 {
		return "", nil
	}
	var id JobID
	if first := built.Jobs[0]; first.Job != nil {
		id = first.Job.ID
	} else if err := q.deduplicates(len(first.Batch.Jobs)); err != nil {
		return "", err
	}

	return id, db.AfterCommit(ctx, func(ctx context.Context) error {
		return q.dispatchChain(ctx, built, "", q.delayAt(ctx))
	})
}

// build encodes the chain on q, which is c.q bound to a queue.
func (c *Chain) build(q *Queue) (chain, error) {
	links, err := q.links(c.steps)
	if err != nil {
		return chain{}, err
	}
	built := chain{Jobs: links, Connection: q.connection, Queue: q.queue, Group: q.group}
	for _, callback := range c.catch {
		e, err := q.encodeCallback(callback)
		if err != nil {
			return chain{}, err
		}
		built.Catch = append(built.Catch, e)
	}

	return built, nil
}

// links encodes a chain's steps: jobs and batches.
func (q *Queue) links(steps []any) ([]link, error) {
	steps = flattenJobs(steps)
	links := make([]link, 0, len(steps))
	for _, step := range steps {
		switch step := step.(type) {
		case *PendingBatch:
			spec, err := step.build(q.adopt(step.q))
			if err != nil {
				return nil, err
			}
			links = append(links, link{Batch: spec})
		case *Chain:
			return nil, fmt.Errorf("queue: a chain can't hold another chain: add its jobs with Then")
		default:
			e, _, err := q.encode(step)
			if err != nil {
				return nil, err
			}
			links = append(links, link{Job: &e})
		}
	}

	return links, nil
}

// members encodes a batch's jobs: each job is a chain of one, and a chain
// keeps its steps.
func (q *Queue) members(jobs []any) ([]chain, error) {
	jobs = flattenJobs(jobs)
	members := make([]chain, 0, len(jobs))
	for _, job := range jobs {
		if c, ok := job.(*Chain); ok {
			built, err := c.build(q.adopt(c.q))
			if err != nil {
				return nil, err
			}
			members = append(members, built)
			continue
		}
		links, err := q.links([]any{job})
		if err != nil {
			return nil, err
		}
		members = append(members, chain{Jobs: links})
	}

	return members, nil
}

// dispatchChain dispatches c's first step, holding the rest of c, as a
// member of batch when batch isn't "".
func (q *Queue) dispatchChain(ctx context.Context, c chain, batch BatchID, delay time.Duration) error {
	if len(c.Jobs) == 0 {
		return nil
	}
	first, rest := c.Jobs[0], c
	rest.Jobs = c.Jobs[1:]

	if first.Batch != nil {
		spec := *first.Batch
		spec.Group = cmp.Or(spec.Group, c.Group)
		spec.Options.Next = &rest

		return q.dispatchBatch(ctx, &spec, delay)
	}

	p := q.payload(ctx, *first.Job)
	p.Chain, p.Batch, p.Group = rest, batch, c.Group
	options := q.options(first.Job.Job, first.Job.Data)
	connection, queue := q.routeTo(c.Connection, cmp.Or(c.Queue, options.Queue))

	return q.send(ctx, routed{p: p, value: first.Job.value, options: options, connection: connection, queue: queue}, delay)
}

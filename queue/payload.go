package queue

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"log/slog"

	"go.laravel.com/internal/scope"
	"go.laravel.com/internal/telemetry"
	"go.laravel.com/internal/values"
)

// payload is a job as the queue stores it.
type payload struct {
	Version      int            `json:"version"`
	ID           JobID          `json:"id"`
	Job          string         `json:"job"`
	Data         jsontext.Value `json:"data"`
	DispatchedAt int64          `json:"dispatched_at"`
	DebounceID   string         `json:"debounce_id,omitempty"`
	Chain        chain          `json:"chain,omitzero"`
	Batch        BatchID        `json:"batch,omitempty"`
	// Group and DeduplicationID are for SQS: the job's message group, and
	// the ID a FIFO queue drops repeats of.
	Group           string `json:"group,omitempty"`
	DeduplicationID string `json:"deduplication_id,omitempty"`
	// Trace is the trace context of the span that dispatched the job,
	// which each attempt continues.
	Trace map[string]string `json:"trace,omitempty"`
	// Context and HiddenContext are the values that the dispatching
	// context carried, added with package log, which each attempt
	// restores.
	Context       jsontext.Value `json:"context,omitempty"`
	HiddenContext jsontext.Value `json:"hidden_context,omitempty"`
	// Databases are the database connections the job's model fields were
	// dispatched on, as [encoded.Databases] holds them.
	Databases map[string]string `json:"databases,omitempty"`
}

// encoded is a job ready to store: its name and its JSON.
type encoded struct {
	ID         JobID          `json:"id"`
	Job        string         `json:"job"`
	Data       jsontext.Value `json:"data"`
	DebounceID string         `json:"debounce_id,omitempty"`
	// Databases names, by field, the database connection that each model
	// field naming none was dispatched on, unless it's the default
	// database. The worker reads the field's models from it.
	Databases map[string]string `json:"databases,omitempty"`

	// value is the job that was encoded, for the fake.
	value any
}

// A link is one step of a chain: a job or a batch.
type link struct {
	Job   *encoded   `json:"job,omitempty"`
	Batch *batchSpec `json:"batch,omitempty"`
}

// memberID is the ID the link has as a member of a batch.
func (l link) memberID() string {
	if l.Job != nil {
		return string(l.Job.ID)
	}

	return string(l.Batch.ID)
}

// chain is the rest of a chain, which runs after the job that holds it.
type chain struct {
	Jobs       []link    `json:"jobs,omitempty"`
	Connection string    `json:"connection,omitempty"`
	Queue      string    `json:"queue,omitempty"`
	Group      string    `json:"group,omitempty"`
	Catch      []encoded `json:"catch,omitempty"`
}

func (c chain) memberIDs() []string {
	ids := make([]string, len(c.Jobs))
	for i, l := range c.Jobs {
		ids[i] = l.memberID()
	}

	return ids
}

// newPayload makes the payload of job, dispatched now on the clock of the
// application that ctx carries.
func newPayload(ctx context.Context, job encoded) *payload {
	return &payload{
		Version:      payloadVersion,
		ID:           job.ID,
		Job:          job.Job,
		Data:         job.Data,
		DebounceID:   job.DebounceID,
		DispatchedAt: scope.Now(ctx).Unix(),
		Databases:    job.Databases,
	}
}

// carry records what ctx carries into the job: the trace context of its
// span and its log values.
func (p *payload) carry(ctx context.Context) error {
	p.Trace = telemetry.Carrier(ctx)

	var err error
	p.Context, p.HiddenContext, err = values.Encode(ctx)
	if err != nil {
		return fmt.Errorf("queue: the job %s couldn't carry its context: %w", p.Job, err)
	}

	return nil
}

// restore returns ctx with the log values that the job was dispatched
// with, in place of ctx's own, and the job's name and ID on each log line.
func (p *payload) restore(ctx context.Context) (context.Context, error) {
	ctx, err := values.Restore(ctx, p.Context, p.HiddenContext)
	if err != nil {
		return ctx, fmt.Errorf("queue: the context of the job %s couldn't be read: %w", p.Job, err)
	}

	return p.entry(ctx), nil
}

// entry returns ctx with the job's name and ID on each log line.
func (p *payload) entry(ctx context.Context) context.Context {
	return values.WithEntry(ctx, slog.String("job", p.Job), slog.String("job_id", string(p.ID)))
}

func (p *payload) encode() ([]byte, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("queue: the job %s couldn't be encoded: %w", p.Job, err)
	}

	return data, nil
}

func decodePayload(data []byte) (*payload, error) {
	var p payload
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, fmt.Errorf("queue: a queued job couldn't be read: %w", err)
	}
	if p.Version != payloadVersion {
		return nil, fmt.Errorf("queue: the job %s was queued in payload format %d, which this application can't read", p.Job, p.Version)
	}

	return &p, nil
}

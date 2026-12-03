package queue

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"go.laravel.com/db"
	"go.laravel.com/internal/scope"
	"go.laravel.com/model"
)

// MissingModelsError reports that one or more database rows referenced by a
// job's queue:"model" fields no longer exist when the worker reloads them.
// By default, the worker deletes the job (or skips the callback) without
// running it. When [Options.FailWhenMissingModels] is true, the worker fails
// the job permanently with this error without retrying or calling Failed, and
// a callback logs the error.
type MissingModelsError struct {
	// Job is the registered name of the job or callback.
	Job string
	// Model is the Go type name of the missing model, such as "models.User".
	Model string
	// Keys holds the missing primary key values in field order.
	Keys []any
}

// Error returns a message listing the job, model type, and missing keys.
func (e *MissingModelsError) Error() string {
	keys := make([]string, len(e.Keys))
	for i, key := range e.Keys {
		keys[i] = fmt.Sprint(key)
	}
	noun := "ID"
	if len(keys) > 1 {
		noun = "IDs"
	}

	return fmt.Sprintf("queue: the job %s can't run, because no %s has the %s %s any more", e.Job, e.Model, noun, strings.Join(keys, ", "))
}

// A modelShape is how a model field holds its model.
type modelShape int

const (
	// oneModel is a model, such as models.User.
	oneModel modelShape = iota
	// optionalModel is a pointer to one, which may be nil.
	optionalModel
	// manyModels is a slice of them, which leaves out the rows that are
	// gone.
	manyModels
)

// A modelField is a field of a job tagged queue:"model", which the queue
// stores as its model's key and reads again before the job runs.
type modelField struct {
	name       string
	index      int
	shape      modelShape
	model      reflect.Type
	key        []int
	connection string
	// stored is the field's index in [jobModels.stored].
	stored int
}

// jobModels are the model fields of a job type, and the struct the queue
// stores the job as: the job's exported fields, with each model field
// holding its key.
type jobModels struct {
	fields []modelField
	stored reflect.Type
	// from is the job's field at each of stored's fields, or -1 for a model
	// field.
	from []int
}

// modelsOf reads the model fields of the struct type t. It returns nil
// when t has none.
func modelsOf(t reflect.Type) (*jobModels, error) {
	if t.Kind() != reflect.Struct {
		return nil, nil
	}
	m := &jobModels{}
	var stored []reflect.StructField
	var embedded []string
	for i := range t.NumField() {
		f := t.Field(i)
		tag, tagged := f.Tag.Lookup("queue")
		switch {
		case tagged:
			field, err := modelFieldOf(t, f, tag)
			if err != nil {
				return nil, err
			}
			field.stored = len(stored)
			m.fields = append(m.fields, field)
			m.from = append(m.from, -1)
			f.Type = storedKey(field.shape, f.Type, field.key)
			stored = append(stored, f)
		case f.Anonymous:
			embedded = append(embedded, f.Name)
		case f.IsExported():
			m.from = append(m.from, i)
			stored = append(stored, f)
		}
	}
	if len(m.fields) == 0 {
		return nil, nil
	}
	if len(embedded) > 0 {
		return nil, fmt.Errorf("the job %s has model fields, so it can't embed %s: give it a field name, tagged json:\",inline\" to keep its fields at the top level", t, strings.Join(embedded, " or "))
	}
	m.stored = reflect.StructOf(stored)

	return m, nil
}

func modelFieldOf(t reflect.Type, f reflect.StructField, tag string) (modelField, error) {
	what, options, _ := strings.Cut(tag, ",")
	connection, named := strings.CutPrefix(options, "connection=")
	if what != "model" || (options != "" && (!named || connection == "")) {
		return modelField{}, fmt.Errorf("the field %s.%s has the tag queue:%q: use queue:\"model\", or queue:\"model,connection=name\" for a model in another database", t, f.Name, tag)
	}
	if !f.IsExported() {
		return modelField{}, fmt.Errorf("the model field %s.%s is unexported, so the queue can't store it", t, f.Name)
	}

	field := modelField{name: f.Name, index: f.Index[0], model: f.Type, connection: connection}
	switch f.Type.Kind() {
	case reflect.Pointer:
		field.shape, field.model = optionalModel, f.Type.Elem()
	case reflect.Slice:
		field.shape, field.model = manyModels, f.Type.Elem()
	}
	key, err := model.KeyField(field.model)
	if err != nil {
		return modelField{}, fmt.Errorf("the field %s.%s is tagged queue:\"model\", so it holds a model, a pointer to one, or a slice of them: %w", t, f.Name, err)
	}
	field.key = key.Index

	return field, nil
}

// storedKey is the type the queue stores a model field of type t as: its
// key, a pointer to it, or a slice of them.
func storedKey(shape modelShape, t reflect.Type, key []int) reflect.Type {
	switch shape {
	case optionalModel:
		return reflect.PointerTo(t.Elem().FieldByIndex(key).Type)
	case manyModels:
		return reflect.SliceOf(t.Elem().FieldByIndex(key).Type)
	}

	return t.FieldByIndex(key).Type
}

// check fails when a model field reads from a database connection that
// isn't one of databases.
func (m *jobModels) check(job string, databases map[string]*db.DB) error {
	for _, f := range m.fields {
		if _, ok := databases[f.connection]; ok {
			continue
		}
		if f.connection == "" {
			return fmt.Errorf("queue: the job %s has model fields, which read from the default database, but Config.Databases has none", job)
		}

		return fmt.Errorf("queue: the job %s reads its %s field from the database connection %q, which isn't in config.Database.Connections", job, f.name, f.connection)
	}

	return nil
}

// store returns the job, a struct, as the queue stores it, with each model
// field holding its model's key. It fails when a model has no ID yet.
func (m *jobModels) store(name string, job reflect.Value) (reflect.Value, error) {
	stored := reflect.New(m.stored).Elem()
	for i, from := range m.from {
		if from >= 0 {
			stored.Field(i).Set(job.Field(from))
		}
	}
	for _, f := range m.fields {
		value, target := job.Field(f.index), stored.Field(f.stored)
		key := func(model reflect.Value) (reflect.Value, error) {
			key := model.FieldByIndex(f.key)
			if key.IsZero() {
				return key, fmt.Errorf("queue: the job %s's %s field holds a %s with no ID: create it before you dispatch the job", name, f.name, f.model)
			}

			return key, nil
		}
		switch {
		case f.shape == oneModel:
			k, err := key(value)
			if err != nil {
				return stored, err
			}
			target.Set(k)
		case value.IsNil():
		case f.shape == optionalModel:
			k, err := key(value.Elem())
			if err != nil {
				return stored, err
			}
			target.Set(reflect.New(k.Type()))
			target.Elem().Set(k)
		default:
			target.Set(reflect.MakeSlice(target.Type(), value.Len(), value.Len()))
			for i := range value.Len() {
				k, err := key(value.Index(i))
				if err != nil {
					return stored, err
				}
				target.Index(i).Set(k)
			}
		}
	}

	return stored, nil
}

// read decodes the stored job into a value of t, the job's struct, without
// its models, and returns it with the stored value that holds their keys.
func (m *jobModels) read(data []byte, t reflect.Type) (job, stored reflect.Value, err error) {
	stored = reflect.New(m.stored)
	if err := json.Unmarshal(data, stored.Interface()); err != nil {
		return job, stored, err
	}
	stored, job = stored.Elem(), reflect.New(t).Elem()
	for i, from := range m.from {
		if from >= 0 {
			job.Field(from).Set(stored.Field(i))
		}
	}

	return job, stored, nil
}

// fill sets the job's model fields to the models of dispatched, the job as
// it was dispatched, without their relationships, as a fake reads a job
// back without a database.
func (m *jobModels) fill(job, dispatched reflect.Value) {
	for _, f := range m.fields {
		from, target := dispatched.Field(f.index), job.Field(f.index)
		switch {
		case f.shape == oneModel:
			target.Set(model.WithoutRelations(from))
		case from.IsNil():
		case f.shape == optionalModel:
			target.Set(model.WithoutRelations(from.Elem()).Addr())
		default:
			target.Set(reflect.MakeSlice(from.Type(), from.Len(), from.Len()))
			for i := range from.Len() {
				target.Index(i).Set(model.WithoutRelations(from.Index(i)))
			}
		}
	}
}

// A modelGroup is the models of one type in one database, which restore
// reads in one query.
type modelGroup struct {
	model      reflect.Type
	connection string
	// dispatched reports whether connection is the one the models were
	// dispatched on, rather than the one their field names.
	dispatched bool
}

// groupOf returns the group of the field's models: those of its model type
// in the connection it names, or else the one dispatched names for it.
func (f modelField) groupOf(dispatched map[string]string) modelGroup {
	if name, ok := dispatched[f.name]; ok && f.connection == "" {
		return modelGroup{f.model, name, true}
	}

	return modelGroup{f.model, f.connection, false}
}

// restore reads the rows of the job's models from the writers of
// databases, or for a field that names no connection, of the one it was
// dispatched on, which dispatched names, or else of the one its model's
// Connector chooses or ctx's, and sets its model fields to them. It fails
// with a [*MissingModelsError] when the row of a model or pointer field is
// gone, naming the first model in field order whose rows are gone.
func (m *jobModels) restore(ctx context.Context, name string, databases map[string]*db.DB, dispatched map[string]string, job, stored reflect.Value) error {
	keys := map[modelGroup][]any{}
	keyField := map[modelGroup][]int{}
	var groups []modelGroup
	for _, f := range m.fields {
		g := f.groupOf(dispatched)
		if _, ok := keyField[g]; !ok {
			groups = append(groups, g)
			keyField[g] = f.key
		}
		keys[g] = append(keys[g], keysOf(f.shape, stored.Field(f.stored))...)
	}

	found := map[modelGroup]map[string]reflect.Value{}
	for _, g := range groups {
		if len(keys[g]) == 0 {
			continue
		}
		conn, ok := databases[g.connection]
		switch {
		case g.dispatched && !ok:
			return fmt.Errorf("queue: the job %s's %s models were dispatched on the database connection %q, which isn't in config.Database.Connections", name, g.model, g.connection)
		case g.dispatched:
			conn = conn.Within(ctx)
		case g.connection == "":
			var err error
			if conn, err = modelConnection(ctx, g.model); err != nil {
				return err
			}
		}
		rows, err := model.FindAll(conn.Writer().Context(ctx), g.model, keys[g])
		if err != nil {
			return err
		}
		found[g] = map[string]reflect.Value{}
		for i := range rows.Len() {
			found[g][fmt.Sprint(rows.Index(i).FieldByIndex(keyField[g]).Interface())] = rows.Index(i)
		}
	}

	var missing *MissingModelsError
	var missingFrom modelGroup
	for _, f := range m.fields {
		g := f.groupOf(dispatched)
		target := job.Field(f.index)
		for _, key := range keysOf(f.shape, stored.Field(f.stored)) {
			row, ok := found[g][fmt.Sprint(key)]
			switch {
			case f.shape == manyModels && ok:
				target.Set(reflect.Append(target, row))
			case f.shape == manyModels:
			case !ok:
				if missing == nil {
					missing, missingFrom = &MissingModelsError{Job: name, Model: g.model.String()}, g
				}
				if g == missingFrom && !slices.ContainsFunc(missing.Keys, func(k any) bool { return fmt.Sprint(k) == fmt.Sprint(key) }) {
					missing.Keys = append(missing.Keys, key)
				}
			case f.shape == optionalModel:
				target.Set(reflect.New(f.model))
				target.Elem().Set(row)
			default:
				target.Set(row)
			}
		}
	}
	if missing != nil {
		return missing
	}

	return nil
}

// modelConnection returns the connection that models of type t are read
// from when their field names none: the one t's [model.Connector] chooses,
// joining ctx's transaction on it, or else ctx's connection.
func modelConnection(ctx context.Context, t reflect.Type) (*db.DB, error) {
	connector, ok := reflect.New(t).Interface().(model.Connector)
	if !ok {
		return db.From(ctx), nil
	}
	conn, err := connector.Connection(ctx)
	switch {
	case err != nil:
		return nil, err
	case conn == nil:
		return db.From(ctx), nil
	}

	return conn.Within(ctx), nil
}

// dispatchedOn returns, by field, the name of the database connection that
// each of the job's model fields naming no connection holds its models on:
// the one each model's [model.Connector] chooses, or else ctx's. It leaves
// out the default database and a connection databases doesn't name, and
// returns nil when ctx carries neither an application nor a transaction.
func (m *jobModels) dispatchedOn(ctx context.Context, name string, databases map[string]*db.DB, job reflect.Value) (map[string]string, error) {
	if _, ok := scope.Find[interface{ DB() *db.DB }](ctx); !ok && !db.InTransaction(ctx) {
		return nil, nil
	}
	var names map[string]string
	for _, f := range m.fields {
		if f.connection != "" {
			continue
		}
		conn, err := f.dispatchedOn(ctx, name, job.Field(f.index))
		if err != nil {
			return nil, err
		}
		if connection := connectionName(conn, databases); connection != "" {
			if names == nil {
				names = map[string]string{}
			}
			names[f.name] = connection
		}
	}

	return names, nil
}

// dispatchedOn returns the connection that the field's models, in value,
// are on: the one they choose when they implement [model.Connector], or
// else ctx's, or nil when the field holds none. It fails when they choose
// different connections, since the worker reads them in one query.
func (f modelField) dispatchedOn(ctx context.Context, job string, value reflect.Value) (*db.DB, error) {
	var models []reflect.Value
	switch {
	case f.shape == oneModel:
		models = []reflect.Value{value}
	case value.IsNil():
	case f.shape == optionalModel:
		models = []reflect.Value{value.Elem()}
	default:
		for i := range value.Len() {
			models = append(models, value.Index(i))
		}
	}
	if len(models) == 0 {
		return nil, nil
	}
	if !reflect.PointerTo(f.model).Implements(reflect.TypeFor[model.Connector]()) {
		return db.From(ctx), nil
	}

	var chosen *db.DB
	for _, m := range models {
		copied := reflect.New(f.model)
		copied.Elem().Set(m)
		conn, err := copied.Interface().(model.Connector).Connection(ctx)
		switch {
		case err != nil:
			return nil, err
		case conn == nil:
			conn = db.From(ctx)
		}
		if chosen != nil && conn.Pool() != chosen.Pool() {
			return nil, fmt.Errorf("queue: the job %s's %s field holds models on different database connections, which the worker can't read back together: dispatch a job for each connection", job, f.name)
		}
		chosen = conn
	}

	return chosen, nil
}

// connectionName returns the name that databases gives conn's pool, or ""
// for the default database or a connection it doesn't name.
func connectionName(conn *db.DB, databases map[string]*db.DB) string {
	if conn == nil || conn.Pool() == nil {
		return ""
	}
	if d, ok := databases[""]; ok && d.Pool() == conn.Pool() {
		return ""
	}
	for _, name := range slices.Sorted(maps.Keys(databases)) {
		if databases[name].Pool() == conn.Pool() {
			return name
		}
	}

	return ""
}

// keysOf returns the keys a stored model field holds.
func keysOf(shape modelShape, stored reflect.Value) []any {
	switch {
	case shape == oneModel:
		return []any{stored.Interface()}
	case stored.IsNil():
		return nil
	case shape == optionalModel:
		return []any{stored.Elem().Interface()}
	}
	keys := make([]any, stored.Len())
	for i := range keys {
		keys[i] = stored.Index(i).Interface()
	}

	return keys
}

// decode reads a job of d's type from its stored data, and reads the rows
// of its model fields again from the connections they were dispatched on,
// which dispatched names, joining ctx's transaction there, so a job that
// [Queue.DispatchSync] runs in a transaction sees the rows the transaction
// wrote.
func (q *Queue) decode(ctx context.Context, d *definition, data []byte, dispatched map[string]string) (any, error) {
	job, stored, err := d.read(data)
	if err != nil {
		return nil, err
	}
	if d.models == nil {
		return d.value(job), nil
	}
	if err := d.models.restore(ctx, d.name, q.shared.cfg.Databases, dispatched, job, stored); err != nil {
		return nil, err
	}

	return d.value(job), nil
}

// record notes in e the connections that its job's model fields were
// dispatched on, as ctx and the models choose them.
func (q *Queue) record(ctx context.Context, e *encoded) error {
	d, ok := q.shared.byType[reflect.TypeOf(e.value)]
	if !ok || d.models == nil {
		return nil
	}
	databases, err := d.models.dispatchedOn(ctx, d.name, q.shared.cfg.Databases, reflect.Indirect(reflect.ValueOf(e.value)))
	if err != nil {
		return err
	}
	e.Databases = databases

	return nil
}

// recordChain records the connections of the model fields of each job and
// callback that c holds, as [Queue.record] does.
func (q *Queue) recordChain(ctx context.Context, c *chain) error {
	for _, l := range c.Jobs {
		switch {
		case l.Job != nil:
			if err := q.record(ctx, l.Job); err != nil {
				return err
			}
		case l.Batch != nil:
			if err := q.recordBatch(ctx, l.Batch); err != nil {
				return err
			}
		}
	}

	return q.recordAll(ctx, c.Catch)
}

// recordBatch records the connections of the model fields of each job and
// callback that b holds, as [Queue.record] does.
func (q *Queue) recordBatch(ctx context.Context, b *batchSpec) error {
	for i := range b.Jobs {
		if err := q.recordChain(ctx, &b.Jobs[i]); err != nil {
			return err
		}
	}
	for _, callbacks := range [][]encoded{b.Options.Then, b.Options.Catch, b.Options.Finally} {
		if err := q.recordAll(ctx, callbacks); err != nil {
			return err
		}
	}

	return nil
}

func (q *Queue) recordAll(ctx context.Context, all []encoded) error {
	for i := range all {
		if err := q.record(ctx, &all[i]); err != nil {
			return err
		}
	}

	return nil
}

// readBack decodes a stored job as a worker would, with its models taken
// from dispatched, the job as it was dispatched, rather than read again.
func (q *Queue) readBack(name string, data []byte, dispatched any) (any, error) {
	d, ok := q.shared.byName[name]
	if !ok {
		return nil, &UnknownJobError{Job: name}
	}
	job, _, err := d.read(data)
	if err != nil {
		return nil, err
	}
	if d.models != nil {
		d.models.fill(job, reflect.Indirect(reflect.ValueOf(dispatched)))
	}

	return d.value(job), nil
}

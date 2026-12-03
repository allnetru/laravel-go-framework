package model

import (
	"context"
	"fmt"
	"reflect"

	"go.laravel.com/db"
	"go.laravel.com/internal/hooks"
)

// KeyField returns the ID struct field of model type t for reflection-based
// callers such as the queue serializer. Its Index is the field's path from t,
// so it reaches an ID in an embedded struct. It returns an error if t is not
// a struct with an ID field or if t is a join-row wrapper struct.
func KeyField(t reflect.Type) (reflect.StructField, error) {
	if t.Kind() != reflect.Struct {
		return reflect.StructField{}, fmt.Errorf("model: a model is a struct with an ID field, but %s is a %s", t, t.Kind())
	}
	if holdsJoinRow(t) {
		return reflect.StructField{}, fmt.Errorf("model: %s holds a join row, so it isn't a model of its own", t)
	}
	if _, ok := t.FieldByName("ID"); !ok {
		return reflect.StructField{}, fmt.Errorf("model: a model's key is its ID field, but %s has no ID field", t)
	}

	path := schemaFor(t).key.Index
	field := t.FieldByIndex(path)
	field.Index = path

	return field, nil
}

// FindAll loads all rows of model type t whose primary keys are in keys from
// ctx's database connection without eager-loading relationships, returning a
// reflect.Value holding []t in database order and skipping missing keys.
// FindAll doesn't ask t's [Connector], since its caller chooses the
// connection.
func FindAll(ctx context.Context, t reflect.Type, keys []any) (reflect.Value, error) {
	s := schemaFor(t)
	models := reflect.New(reflect.SliceOf(t))
	err := db.Table(s.table).Select(s.table+".*").WhereIn(s.table+"."+s.key.Column, keys).GetInto(ctx, models.Interface())

	return models.Elem(), err
}

func init() {
	hooks.ModelScope = func(t reflect.Type, name string) (func(q *db.Query) *db.Query, error) {
		scope, ok := scopeOf(t, schemaFor(t), name)
		if !ok {
			return nil, fmt.Errorf("model: %s has no method func (%[1]s) %[2]s(q *model.Builder[%[1]s]) *model.Builder[%[1]s]", t.Name(), name)
		}

		return scope, nil
	}
	hooks.ModelRows = func(ctx context.Context, t reflect.Type, name, column string, keys []any) (reflect.Value, error) {
		s := schemaFor(t)
		method := reflect.New(t).MethodByName(name)
		b := reflect.New(method.Type().In(0).Elem()).Interface().(scopeBuilder)
		b.start(db.Table(s.table).Select(s.table + ".*"))

		return method.Call([]reflect.Value{reflect.ValueOf(b)})[0].Interface().(scopeBuilder).rows(ctx, column, keys)
	}
}

// WithoutRelations returns a copy of model m with all relationship fields and
// aggregate fields (counts, sums, averages, mins, maxes, and exists flags)
// reset to their zero values.
func WithoutRelations(m reflect.Value) reflect.Value {
	copied := reflect.New(m.Type()).Elem()
	copied.Set(m)
	for _, r := range schemaFor(m.Type()).relations {
		copied.FieldByIndex(r.index).SetZero()
		for _, a := range r.aggregates {
			copied.FieldByIndex(a.index).SetZero()
		}
	}

	return copied
}

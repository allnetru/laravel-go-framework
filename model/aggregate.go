package model

import (
	"context"
	"fmt"
	"reflect"

	"go.laravel.com/db"
)

// An aggregateLoad is an aggregate of a relationship's rows to load into
// the field tagged for it, of the rows that query keeps when it isn't nil.
type aggregateLoad struct {
	relation, fn, column string
	query                constraint
}

// WithCount populates each model's count field (tagged model:"count" and named
// after the relationship plus Count) without loading the related models:
//
//	type Post struct {
//		// ...
//		Comments      []Comment `json:"comments,omitzero" model:"has_many"`
//		CommentsCount *int      `json:"comments_count,omitzero" model:"count"`
//	}
//
//	posts, err := model.Query[Post]().WithCount("comments").Get(ctx)
//
// Using *int with omitzero leaves the count out of JSON when it wasn't loaded,
// while a loaded count of 0 still encodes as 0. Plain integer fields are also
// supported.
//
// WithCount panics if any relation does not exist, is a morph_to relationship,
// or has no matching count field on T.
func (b *Builder[T]) WithCount(relations ...string) *Builder[T] {
	c := b
	for _, relation := range relations {
		c = c.withAggregate(relation, "count", "", nil)
	}

	return c
}

// WithCountQuery populates each model's count field for relation like
// [Builder.WithCount], counting only related models that match query's
// clauses, such as approved comments.
func (b *Builder[T]) WithCountQuery[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	b.schema.aggregated(relation, "count", "")
	checkRelated[R](b.schema, relation, "WithCountQuery")

	return b.withAggregate(relation, "count", "", constrain(query))
}

// WithSum computes the sum of column across each model's related rows without
// loading them and stores the result in the field tagged
// model:"sum=relation.column":
//
//	type User struct {
//		// ...
//		Posts      []Post `json:"posts,omitzero" model:"has_many"`
//		PostsVotes *int64 `json:"posts_votes,omitzero" model:"sum=posts.votes"`
//	}
//
//	users, err := model.Query[User]().WithSum("posts", "votes").Get(ctx)
//
// Models with no related rows receive nil for a pointer field (or 0 for a value
// field).
func (b *Builder[T]) WithSum(relation, column string) *Builder[T] {
	return b.withAggregate(relation, "sum", column, nil)
}

// WithAvg computes the average of column across each model's related rows and
// stores the result in the field tagged model:"avg=relation.column". Use a
// pointer type such as *float64 when a model may have no related rows, in
// which case the field remains nil.
func (b *Builder[T]) WithAvg(relation, column string) *Builder[T] {
	return b.withAggregate(relation, "avg", column, nil)
}

// WithMin computes the minimum value of column across each model's related
// rows and stores the result in the field tagged model:"min=relation.column".
// Use a pointer field when a model may have no related rows so it remains nil.
func (b *Builder[T]) WithMin(relation, column string) *Builder[T] {
	return b.withAggregate(relation, "min", column, nil)
}

// WithMax computes the maximum value of column across each model's related
// rows and stores the result in the field tagged model:"max=relation.column".
// Use a pointer field when a model may have no related rows so it remains nil.
func (b *Builder[T]) WithMax(relation, column string) *Builder[T] {
	return b.withAggregate(relation, "max", column, nil)
}

// WithExists populates each model's boolean field (*bool or bool) tagged
// model:"exists=relation" indicating whether at least one related row exists,
// without loading the related models. Using *bool with omitzero leaves the
// field out of JSON when unloaded while still encoding false when loaded.
func (b *Builder[T]) WithExists(relations ...string) *Builder[T] {
	c := b
	for _, relation := range relations {
		c = c.withAggregate(relation, "exists", "", nil)
	}

	return c
}

// LoadCount populates count fields on an already-loaded model, as described by
// [Builder.WithCount]:
//
//	user, err := model.Find[User](ctx, r.PathValue("user"))
//	if err != nil {
//		return web.Fail(err)
//	}
//	err = model.LoadCount(ctx, &user, "posts")
//
// When querying multiple models, prefer [Builder.WithCount] to load counts in
// a single query.
func LoadCount[T any](ctx context.Context, m *T, relations ...string) error {
	return query[T]().WithCount(relations...).loadInto(ctx, values(m), "LoadCount")
}

// LoadExists populates model:"exists=relation" fields on an already-loaded
// model, as described by [Builder.WithExists].
func LoadExists[T any](ctx context.Context, m *T, relations ...string) error {
	return query[T]().WithExists(relations...).loadInto(ctx, values(m), "LoadExists")
}

// LoadSum populates the model:"sum=relation.column" field on an already-loaded
// model, as described by [Builder.WithSum]:
//
//	err := model.LoadSum(ctx, &user, "posts", "votes")
func LoadSum[T any](ctx context.Context, m *T, relation, column string) error {
	return query[T]().WithSum(relation, column).loadInto(ctx, values(m), "LoadSum")
}

// LoadAvg populates the model:"avg=relation.column" field on an already-loaded
// model, as described by [Builder.WithAvg].
func LoadAvg[T any](ctx context.Context, m *T, relation, column string) error {
	return query[T]().WithAvg(relation, column).loadInto(ctx, values(m), "LoadAvg")
}

// LoadMin populates the model:"min=relation.column" field on an already-loaded
// model, as described by [Builder.WithMin].
func LoadMin[T any](ctx context.Context, m *T, relation, column string) error {
	return query[T]().WithMin(relation, column).loadInto(ctx, values(m), "LoadMin")
}

// LoadMax populates the model:"max=relation.column" field on an already-loaded
// model, as described by [Builder.WithMax].
func LoadMax[T any](ctx context.Context, m *T, relation, column string) error {
	return query[T]().WithMax(relation, column).loadInto(ctx, values(m), "LoadMax")
}

// values returns m as the one model to load into.
func values[T any](m *T) []reflect.Value {
	return []reflect.Value{reflect.ValueOf(m).Elem()}
}

func (b *Builder[T]) withAggregate(relation, fn, column string, query constraint) *Builder[T] {
	r, _ := b.schema.aggregated(relation, fn, column)
	if column != "" {
		schemaFor(r.related).column(column)
	}

	return b.withLoading(loading{aggregates: []aggregateLoad{{relation, fn, column, query}}})
}

// aggregated returns the relationship called name, and its field tagged
// with the aggregate fn of column. It panics when it has no such field.
func (s *schema) aggregated(name, fn, column string) (*relation, aggregateField) {
	r := s.relation(name)
	if r.kind == morphTo {
		panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, which refers to one model, so it has no %s: filter with Has instead", s.name, name, fn))
	}
	for _, a := range r.aggregates {
		if a.fn == fn && a.column == column {
			return r, a
		}
	}
	if fn == "count" {
		panic(fmt.Sprintf("model: %s's %s has no count field: add %sCount *int `json:\"%s_count,omitzero\" model:\"count\"`", s.name, name, r.fieldName, name))
	}
	tag := fn + "=" + name
	if column != "" {
		tag += "." + column
	}
	panic(fmt.Sprintf("model: %s has no field for the %s of its %s: add a field tagged model:%q", s.name, fn, name, tag))
}

// loadAggregate reads the aggregate of every model's related rows in one
// query, and sets each model's field for it. A model without related rows
// counts 0, and holds the zero value of another aggregate's field.
func (s *schema) loadAggregate(ctx context.Context, models []reflect.Value, a aggregateLoad) error {
	r, f := s.aggregated(a.relation, a.fn, a.column)
	related := schemaFor(r.related)
	ctx, err := related.connect(ctx, reflect.Value{})
	if err != nil {
		return err
	}
	k := r.keys(s, related)
	local := s.keyField(k.local, r)
	fieldType := models[0].FieldByIndex(f.index).Type()
	valueType := fieldType
	if valueType.Kind() == reflect.Pointer {
		valueType = valueType.Elem()
	}
	counts := a.fn == "count" || a.fn == "exists"
	scanType := valueType
	if counts {
		scanType = reflect.TypeFor[int64]()
	}

	values := map[string]reflect.Value{}
	if keys := keysOf(models, local); len(keys) > 0 {
		expr := "count(*)"
		if !counts {
			expr = a.fn + "(" + db.From(ctx).Dialect().Quote(related.column(a.column)) + ")"
		}
		rows := reflect.New(reflect.SliceOf(reflect.StructOf([]reflect.StructField{
			{Name: "LaravelParent", Type: reflect.TypeFor[any](), Tag: `db:"laravel_parent"`},
			{Name: "LaravelValue", Type: reflect.PointerTo(scanType), Tag: `db:"laravel_value"`},
		}))).Elem()
		q := r.rows(s, related, keys).WhereIn(k.remote, keys)
		if a.query != nil {
			q, _ = a.query(q)
		}
		q = q.Select(k.remote + " as laravel_parent").
			SelectRaw(expr + " as laravel_value").
			GroupBy(k.remote)
		if err := q.GetInto(ctx, rows.Addr().Interface()); err != nil {
			return err
		}
		for i := range rows.Len() {
			row := rows.Index(i)
			if value := row.Field(1); !value.IsNil() {
				values[keyString(row.Field(0).Interface())] = value.Elem()
			}
		}
	}

	for _, m := range models {
		target := m.FieldByIndex(f.index)
		target.SetZero()
		var value reflect.Value
		key, hasKey := keyValue(local.Value(m))
		ok := false
		if hasKey {
			value, ok = values[keyString(key)]
		}
		switch {
		case a.fn == "count" && ok:
			value = value.Convert(valueType)
		case a.fn == "count":
			value, ok = reflect.Zero(valueType), true
		case a.fn == "exists" && hasKey:
			value, ok = reflect.ValueOf(ok && value.Int() > 0).Convert(valueType), true
		}
		switch {
		case !ok:
		case target.Kind() == reflect.Pointer:
			target.Set(reflect.New(fieldType.Elem()))
			target.Elem().Set(value)
		default:
			target.Set(value)
		}
	}

	return nil
}

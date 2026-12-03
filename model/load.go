package model

import (
	"context"
	"reflect"
	"slices"
	"strings"

	"go.laravel.com/db"
)

// loading is what a read loads into the models it returns: relationships,
// and counts and other aggregates of related models.
type loading struct {
	loads      []load
	aggregates []aggregateLoad
}

// A load is a relationship to load, by a dotted path such as
// comments.user, and the clauses for the last relationship's models.
type load struct {
	path  string
	query constraint
	// of is the model that query reads, which picks the model of a
	// morph_to relationship that the clauses apply to.
	of reflect.Type
}

// A constraint adds a constrained load's clauses to the query of the
// related models, and returns what to load into them.
type constraint func(q *db.Query) (*db.Query, loading)

func constrain[R any](query func(*Builder[R]) *Builder[R]) constraint {
	return func(q *db.Query) (*db.Query, loading) {
		var l loading
		q = q.Scope(func(q *db.Query) *db.Query {
			b := query(&Builder[R]{schema: schemaOf[R](), query: q})
			l = b.loading
			return b.query
		})
		return q, l
	}
}

// With eager-loads the named relationships into every model returned by the
// query using one query per relationship, avoiding N+1 queries:
//
//	posts, err := model.Query[Post]().With("user", "comments").Get(ctx)
//
// Use dot notation such as "comments.user" to load nested relationships. With
// panics if any relationship name does not exist on the corresponding model.
func (b *Builder[T]) With(relations ...string) *Builder[T] {
	loads := make([]load, len(relations))
	for i, relation := range relations {
		b.schema.path(relation)
		loads[i] = load{path: relation}
	}

	return b.withLoading(loading{loads: loads})
}

// WithQuery eager-loads relation with additional query clauses applied to the
// related models, such as loading each user's three newest posts:
//
//	users, err := model.Query[User]().
//		WithQuery("posts", func(q *model.Builder[Post]) *model.Builder[Post] {
//			return q.With("comments").Latest("id").Limit(3)
//		}).
//		Get(ctx)
//
// Limit and Offset apply per parent model rather than across the whole result
// set, and nested [Builder.With] calls inside query load further levels. For a
// dotted path, query constrains the final segment. For a morph_to
// relationship, set R to one of the concrete models implementing the
// relationship interface; query applies only to rows of type R.
func (b *Builder[T]) WithQuery[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	checkRelated[R](b.schema, relation, "WithQuery")

	return b.withLoading(loading{loads: []load{{relation, constrain(query), reflect.TypeFor[R]()}}})
}

func (b *Builder[T]) withLoading(l loading) *Builder[T] {
	c := *b
	c.loading = loading{slices.Concat(b.loading.loads, l.loads), slices.Concat(b.loading.aggregates, l.aggregates)}

	return &c
}

// Load eager-loads relations onto an already-loaded model, replacing any
// values already stored in those relationship fields:
//
//	post, err := model.Find[Post](ctx, r.PathValue("post"))
//	if err != nil {
//		return web.Fail(err)
//	}
//	err = model.Load(ctx, &post, "comments.user")
func Load[T any](ctx context.Context, m *T, relations ...string) error {
	return query[T]().With(relations...).loadInto(ctx, values(m), "Load")
}

// LoadMany eager-loads relations onto every model in models using one query
// per relationship, replacing any values already stored in those fields.
func LoadMany[T any](ctx context.Context, models []T, relations ...string) error {
	return query[T]().With(relations...).loadInto(ctx, elems(reflect.ValueOf(models)), "LoadMany")
}

// LoadQuery eager-loads relation onto an already-loaded model with additional
// clauses, as described by [Builder.WithQuery]:
//
//	err := model.LoadQuery(ctx, &user, "posts", func(q *model.Builder[Post]) *model.Builder[Post] {
//		return q.Latest("id").Limit(5)
//	})
func LoadQuery[T, R any](ctx context.Context, m *T, relation string, clauses func(*Builder[R]) *Builder[R]) error {
	return query[T]().WithQuery(relation, clauses).loadInto(ctx, values(m), "LoadQuery")
}

// LoadManyQuery eager-loads relation onto every model in models with
// additional clauses using a single query, applying Limit per parent model.
func LoadManyQuery[T, R any](ctx context.Context, models []T, relation string, clauses func(*Builder[R]) *Builder[R]) error {
	return query[T]().WithQuery(relation, clauses).loadInto(ctx, elems(reflect.ValueOf(models)), "LoadManyQuery")
}

// LoadMissing loads only the requested relationships whose fields on m are
// currently nil, preserving already-loaded relationships without running extra
// queries:
//
//	err := model.LoadMissing(ctx, &post, "user")
//
// Because a missing belongs_to or has_one record leaves the pointer field nil,
// LoadMissing queries it again. For dotted paths, nested relationships are
// loaded onto every related model whose nested field is nil, even if the
// parent relationship was already loaded.
func LoadMissing[T any](ctx context.Context, m *T, relations ...string) error {
	b := query[T]().With(relations...)
	ctx, err := b.schema.connect(ctx, reflect.ValueOf(m).Elem())
	if err != nil {
		return err
	}

	return b.schema.loadMissing(ctx, values(m), b.loading.loads)
}

// LoadManyMissing loads only the missing relationships across models, running
// one query per relationship for the subset of models that need it.
func LoadManyMissing[T any](ctx context.Context, models []T, relations ...string) error {
	b := query[T]().With(relations...)
	loaded := elems(reflect.ValueOf(models))
	ctx, err := b.schema.connectAll(ctx, loaded, "LoadManyMissing")
	if err != nil {
		return err
	}

	return b.schema.loadMissing(ctx, loaded, b.loading.loads)
}

// loadMissing loads each relationship into the models whose field for it
// is nil, then its nested relationships into every related model.
func (s *schema) loadMissing(ctx context.Context, models []reflect.Value, loads []load) error {
	for _, g := range groups(loads) {
		r := s.relation(g.name)
		missing := slices.DeleteFunc(slices.Clone(models), func(m reflect.Value) bool { return !m.FieldByIndex(r.index).IsNil() })
		if len(missing) > 0 {
			if err := s.loadRelation(ctx, missing, &group{name: g.name}); err != nil {
				return err
			}
		}
		if len(g.nested) == 0 {
			continue
		}

		var held []reflect.Value
		for _, m := range models {
			switch field := m.FieldByIndex(r.index); field.Kind() {
			case reflect.Pointer:
				if !field.IsNil() {
					held = append(held, field.Elem())
				}
			default:
				for i := range field.Len() {
					held = append(held, field.Index(i))
				}
			}
		}
		related := schemaFor(r.related)
		ctx, err := related.connect(ctx, reflect.Value{})
		if err != nil {
			return err
		}
		if err := related.loadMissing(ctx, held, g.nested); err != nil {
			return err
		}
	}

	return nil
}

// loadAll loads the builder's relationships and counts into models.
func (b *Builder[T]) loadAll(ctx context.Context, models []T) error {
	return b.load(ctx, elems(reflect.ValueOf(models)))
}

// elems returns the elements of list, a slice, as addressable values to
// load into.
func elems(list reflect.Value) []reflect.Value {
	values := make([]reflect.Value, list.Len())
	for i := range values {
		values[i] = list.Index(i)
	}

	return values
}

func (b *Builder[T]) load(ctx context.Context, models []reflect.Value) error {
	return b.schema.load(ctx, models, b.loading)
}

// loadInto loads the builder's relationships and counts into models, which
// operation was given, on the connection they choose.
func (b *Builder[T]) loadInto(ctx context.Context, models []reflect.Value, operation string) error {
	ctx, err := b.schema.connectAll(ctx, models, operation)
	if err != nil {
		return err
	}

	return b.load(ctx, models)
}

// load loads l into models, which are addressable values of s's type.
func (s *schema) load(ctx context.Context, models []reflect.Value, l loading) error {
	if len(models) == 0 {
		return nil
	}
	for _, g := range groups(l.loads) {
		if err := s.loadRelation(ctx, models, g); err != nil {
			return err
		}
	}
	for _, a := range l.aggregates {
		if err := s.loadAggregate(ctx, models, a); err != nil {
			return err
		}
	}

	return nil
}

// A group is the loads of one relationship: its clauses, and the loads of
// its models.
type group struct {
	name   string
	query  constraint
	nested []load
	// queries are the constrained loads of the relationship, which a
	// morph_to relationship picks from by model.
	queries []load
}

// groups gathers loads by their first relationship, so comments and
// comments.user load the comments once.
func groups(loads []load) []*group {
	var out []*group
	for _, l := range loads {
		name, rest, nested := strings.Cut(l.path, ".")
		i := slices.IndexFunc(out, func(g *group) bool { return g.name == name })
		if i < 0 {
			out = append(out, &group{name: name})
			i = len(out) - 1
		}
		switch {
		case nested:
			out[i].nested = append(out[i].nested, load{rest, l.query, l.of})
		case l.query != nil:
			out[i].query = l.query
			out[i].queries = append(out[i].queries, l)
		}
	}

	return out
}

// loadRelation reads the related models of every model in one query, loads
// their own relationships, and sets each model's field to its matches.
func (s *schema) loadRelation(ctx context.Context, models []reflect.Value, g *group) error {
	r := s.relation(g.name)
	if r.kind == morphTo {
		return s.loadMorph(ctx, models, r, g)
	}
	related := schemaFor(r.related)
	k := r.keys(s, related)
	local := s.keyField(k.local, r)
	ctx, err := related.connect(ctx, reflect.Value{})
	if err != nil {
		return err
	}

	// Each row holds a related model and laravel_parent, the key that
	// matches it with its parents.
	parentField := reflect.StructField{Name: "LaravelParent", Type: reflect.TypeFor[any](), Tag: `db:"laravel_parent"`}
	rows := reflect.New(reflect.SliceOf(related.rowType(r.related, parentField))).Elem()
	nested := loading{loads: g.nested}
	if keys := keysOf(models, local); len(keys) > 0 {
		q := r.rows(s, related, keys).
			Select(append(r.columns(s, related), k.remote+" as laravel_parent")...).
			WhereIn(k.remote, keys).
			LimitPer(k.remote)
		if g.query != nil {
			var more loading
			q, more = g.query(q)
			nested = loading{slices.Concat(nested.loads, more.loads), more.aggregates}
		}
		if err := q.GetInto(ctx, rows.Addr().Interface()); err != nil {
			return err
		}
	}

	found := make([]reflect.Value, rows.Len())
	matches := map[string][]reflect.Value{}
	for i := range found {
		found[i] = related.fromRow(rows.Index(i))
		parent := keyString(rows.Index(i).FieldByName("LaravelParent").Interface())
		matches[parent] = append(matches[parent], found[i])
	}
	// The related models get their own relationships before they're copied
	// into their parents, so each relationship is one query.
	if err := related.load(ctx, found, nested); err != nil {
		return err
	}

	for _, m := range models {
		var matched []reflect.Value
		if key, ok := keyValue(local.Value(m)); ok {
			matched = matches[keyString(key)]
		}
		target := m.FieldByIndex(r.index)
		switch {
		case r.typ.Kind() == reflect.Pointer:
			target.SetZero()
			if len(matched) > 0 {
				target.Set(matched[0].Addr())
			}
		default:
			list := reflect.MakeSlice(r.typ, 0, len(matched))
			for _, match := range matched {
				list = reflect.Append(list, match)
			}
			target.Set(list)
		}
	}

	return nil
}

// keysOf returns the distinct non-null values of f in models.
func keysOf(models []reflect.Value, f field) []any {
	seen := map[string]bool{}
	var keys []any
	for _, m := range models {
		key, ok := keyValue(f.Value(m))
		if ok && !seen[keyString(key)] {
			seen[keyString(key)] = true
			keys = append(keys, key)
		}
	}

	return keys
}

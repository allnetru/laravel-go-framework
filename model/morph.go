package model

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"go.laravel.com/db"
)

// MorphName returns the morph type string stored in polymorphic type columns
// for model T. It returns T's MorphName() string method result if defined, or
// the snake_case form of T's type name (for example, BlogPost returns
// "blog_post"):
//
//	onVideos, err := model.Query[Comment]().Where("commentable_type", "=", model.MorphName[Video]()).Get(ctx)
func MorphName[T any]() string {
	return morphNameOf(reflect.TypeFor[T]())
}

func morphNameOf(t reflect.Type) string {
	if named, ok := reflect.New(t).Interface().(interface{ MorphName() string }); ok {
		return named.MorphName()
	}

	return db.ColumnName(t.Name())
}

// FindMorph resolves a polymorphic model by its morph type name and primary
// key, returning it as the morph_to interface type I:
//
//	owner, err := model.FindMorph[models.Imageable](ctx, form.ImageableType, form.ImageableID)
//
// FindMorph looks up models registered in laravel.Options.Morphs whose pointer
// implements I. String keys are parsed into the matched model's ID type like
// [Builder.Find]. If no registered model matches name or no row matches key,
// FindMorph returns [*db.NotFoundError]. FindMorph panics if I is not an
// interface or if no registered models implement I.
func FindMorph[I any](ctx context.Context, name string, key any) (I, error) {
	var zero I
	iface := reflect.TypeFor[I]()
	if iface.Kind() != reflect.Interface {
		panic(fmt.Sprintf("model: FindMorph's type argument is a morph_to relationship's interface, such as Commentable, but %s is a %s", iface, iface.Kind()))
	}
	models := morphModels(db.From(ctx), iface, "FindMorph")
	i := slices.IndexFunc(models, func(m morphModel) bool { return m.name == name })
	if i < 0 {
		return zero, &db.NotFoundError{}
	}
	t := models[i].typ
	s := schemaFor(t)
	if text, ok := key.(string); ok {
		parsed, ok := parse(s.key.typ, text)
		if !ok {
			return zero, &db.NotFoundError{Table: s.table}
		}
		key = parsed
	}

	ctx, err := s.connect(ctx, reflect.Value{})
	if err != nil {
		return zero, err
	}
	found := reflect.New(t)
	if err := db.Table(s.table).Select(s.table+".*").Where(s.table+"."+s.key.Column, "=", key).FirstInto(ctx, found.Interface()); err != nil {
		return zero, err
	}

	return found.Interface().(I), nil
}

// A morphModel is a model that a morph_to relationship may hold, and the
// name its type column stores for it.
type morphModel struct {
	name string
	typ  reflect.Type
}

// morphModels returns the models in conn's morphs whose pointers implement
// iface. It panics when none do, or when two share a morph name, since the
// application's Morphs are part of the program.
func morphModels(conn *db.DB, iface reflect.Type, use string) []morphModel {
	var models []morphModel
	for _, m := range conn.Morphs() {
		t := reflect.TypeOf(m)
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct || !reflect.PointerTo(t).Implements(iface) {
			continue
		}
		name := morphNameOf(t)
		if i := slices.IndexFunc(models, func(m morphModel) bool { return m.name == name }); i >= 0 {
			panic(fmt.Sprintf("model: %s and %s both implement %s and have the morph name %q: give one a MorphName method", models[i].typ, t, iface, name))
		}
		models = append(models, morphModel{name, t})
	}
	if len(models) == 0 {
		panic(fmt.Sprintf("model: %s reads the models that implement %s, but laravel.Options.Morphs lists none: add them, such as models.Post{}", use, iface))
	}

	return models
}

// checkMorphModel panics unless the model t may be held by r, a morph_to
// relationship, for a method that takes a function of a *Builder[t].
func checkMorphModel(r *relation, t reflect.Type, method string) {
	if t.Kind() != reflect.Struct || !reflect.PointerTo(t).Implements(r.related) {
		panic(fmt.Sprintf("model: the %s relationship holds a %s, but %s was given a function of a *model.Builder[%s], and *%[4]s doesn't implement %[2]s", r.name, r.related, method, t))
	}
}

// checkInverse panics unless related's relationship that r names is a
// morph_to relationship whose interface parent's model implements, for a
// morph_one or morph_many relationship r.
func (r *relation) checkInverse(parent, related *schema) {
	inverse := related.relation(r.morph)
	if inverse.kind != morphTo {
		panic(fmt.Sprintf("model: %s's %s names %s's %s, which is a %s relationship, not morph_to", parent.name, r.name, related.name, r.morph, inverse.kind))
	}
	if !reflect.PointerTo(parent.model).Implements(inverse.related) {
		panic(fmt.Sprintf("model: %s's %s reads %s's %s, which holds a %s, but *%s doesn't implement %[5]s", parent.name, r.name, related.name, r.morph, inverse.related, parent.model))
	}
}

// joinMorph returns the join table's type column of a morph_to_many or
// morphed_by_many relationship, and the morph name its rows hold, or empty
// strings for another kind.
func (r *relation) joinMorph(parent, related *schema) (column, name string) {
	switch r.kind {
	case morphToMany:
		return r.morph + "_type", morphNameOf(parent.model)
	case morphedByMany:
		return r.morph + "_type", morphNameOf(related.model)
	}

	return "", ""
}

// morphColumns returns the type and key fields that r, a morph_to
// relationship of s, reads, such as CommentableType and CommentableID.
func (s *schema) morphColumns(r *relation) (typ, key field) {
	return s.keyField(r.name+"_type", r), s.keyField(r.name+"_id", r)
}

// hasMorph adds a condition to q that keeps the rows whose morph_to
// relationship r refers to a row that exists, or with exists false, the
// rows that refer to none. With of, it keeps only the rows that refer to an
// of model, and query adds clauses to that model's rows.
//
// The models are those of the connection's morphs, so the condition is
// built once the query runs.
func (s *schema) hasMorph(q *db.Query, r *relation, exists bool, query constraint, of reflect.Type) *db.Query {
	return q.WhereGroupOn(func(conn *db.DB, g *db.Query) *db.Query {
		return s.hasMorphOn(conn, g, r, exists, query, of)
	})
}

func (s *schema) hasMorphOn(conn *db.DB, q *db.Query, r *relation, exists bool, query constraint, of reflect.Type) *db.Query {
	typ, key := s.morphColumns(r)
	typeColumn, keyColumn := s.table+"."+typ.Column, s.table+"."+key.Column
	models := morphModels(conn, r.related, "Has")
	if of != nil {
		models = slices.DeleteFunc(models, func(m morphModel) bool { return m.typ != of })
		if len(models) == 0 {
			panic(fmt.Sprintf("model: WhereHas reads %s's %s as a %s, but laravel.Options.Morphs doesn't list it: add %[3]s{}", s.name, r.name, of))
		}
	}
	keys := func(m morphModel) *db.Query {
		related := schemaFor(m.typ)
		sub := db.Table(related.table).Select(related.table + "." + related.key.Column)
		if query != nil {
			sub, _ = query(sub)
		}

		return sub
	}

	if exists {
		return q.WhereGroup(func(g *db.Query) *db.Query {
			for i, m := range models {
				refers := func(g *db.Query) *db.Query { return g.Where(typeColumn, "=", m.name).WhereIn(keyColumn, keys(m)) }
				if i == 0 {
					g = g.WhereGroup(refers)
				} else {
					g = g.OrWhereGroup(refers)
				}
			}

			return g
		})
	}

	return q.WhereGroup(func(g *db.Query) *db.Query {
		return g.WhereNull(typeColumn).
			OrWhereGroup(func(g *db.Query) *db.Query { return g.WhereNull(keyColumn) }).
			OrWhereGroup(func(g *db.Query) *db.Query {
				for _, m := range models {
					g = g.WhereGroup(func(g *db.Query) *db.Query {
						return g.Where(typeColumn, "<>", m.name).OrWhereGroup(func(g *db.Query) *db.Query { return g.WhereNotIn(keyColumn, keys(m)) })
					})
				}

				return g
			})
	})
}

// loadMorph loads r, a morph_to relationship, into models with one query
// for each model type that their type columns name. A model whose row is
// gone, or whose columns are null, holds nil.
func (s *schema) loadMorph(ctx context.Context, models []reflect.Value, r *relation, g *group) error {
	typ, key := s.morphColumns(r)
	known := morphModels(db.From(ctx), r.related, "loading "+s.name+"'s "+r.name)
	refs := make([]string, len(models))
	keys := map[string][]any{}
	for i, m := range models {
		m.FieldByIndex(r.index).SetZero()
		name, hasName := keyValue(typ.Value(m))
		id, hasID := keyValue(key.Value(m))
		if !hasName || !hasID {
			continue
		}
		n := keyString(name)
		if !slices.ContainsFunc(known, func(m morphModel) bool { return m.name == n }) {
			return fmt.Errorf("model: a %s's %s is %q, but no model in laravel.Options.Morphs that implements %s has that morph name", s.name, typ.Column, n, r.related)
		}
		refs[i] = n + "\x00" + keyString(id)
		if !slices.ContainsFunc(keys[n], func(k any) bool { return keyString(k) == keyString(id) }) {
			keys[n] = append(keys[n], id)
		}
	}

	found := map[string]reflect.Value{}
	for _, m := range known {
		if len(keys[m.name]) == 0 {
			continue
		}
		related := schemaFor(m.typ)
		ctx, err := related.connect(ctx, reflect.Value{})
		if err != nil {
			return err
		}
		q := db.Table(related.table).Select(related.table+".*").WhereIn(related.table+"."+related.key.Column, keys[m.name])
		var nested loading
		if query := g.queryFor(m.typ); query != nil {
			q, nested = query(q)
		}
		rows := reflect.New(reflect.SliceOf(m.typ)).Elem()
		if err := q.GetInto(ctx, rows.Addr().Interface()); err != nil {
			return err
		}
		values := elems(rows)
		if err := related.load(ctx, values, nested); err != nil {
			return err
		}
		for _, v := range values {
			found[m.name+"\x00"+keyString(related.keyOf(v))] = v.Addr()
		}
	}

	for i, m := range models {
		if parent, ok := found[refs[i]]; ok {
			m.FieldByIndex(r.index).Set(parent)
		}
	}

	return nil
}

// associateMorph sets the type and key columns of r, a morph_to
// relationship of the model that v holds, to parent's, and puts a copy of
// parent in r's field.
func (s *schema) associateMorph(v reflect.Value, r *relation, parent any) {
	p := reflect.ValueOf(parent)
	if p.Kind() == reflect.Pointer {
		p = p.Elem()
	}
	if p.Kind() != reflect.Struct || !reflect.PointerTo(p.Type()).Implements(r.related) {
		panic(fmt.Sprintf("model: %s's %s holds a %s, but Associate was given a %T, which doesn't implement it", s.name, r.name, r.related, parent))
	}

	typ, key := s.morphColumns(r)
	for _, set := range []struct {
		field field
		value any
	}{{typ, morphNameOf(p.Type())}, {key, schemaFor(p.Type()).keyOf(p)}} {
		target := set.field.Value(v)
		target.SetZero()
		if err := assign(target, set.value); err != nil {
			panic(fmt.Sprintf("model: Associate sets %s.%s to the %s's: %v", s.name, set.field.Column, p.Type().Name(), err))
		}
	}
	copied := reflect.New(p.Type())
	copied.Elem().Set(p)
	v.FieldByIndex(r.index).Set(copied)
}

// queryFor returns the clauses that WithQuery gave the model t of a
// morph_to relationship, or nil.
func (g *group) queryFor(t reflect.Type) constraint {
	var query constraint
	for _, l := range g.queries {
		if l.of == t {
			query = l.query
		}
	}

	return query
}

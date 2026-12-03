package model

import (
	"cmp"
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"go.laravel.com/db"
)

// A relation is a relationship field of a model, which a model tag
// declares, such as Comments []Comment with model:"has_many". It isn't a
// column. Its name is the field's name in snake case.
type relation struct {
	name      string
	fieldName string
	kind      relationKind
	index     []int
	typ       reflect.Type
	related   reflect.Type
	// aggregates are the fields that WithCount, WithSum, WithAvg, WithMin,
	// WithMax, and WithExists fill.
	aggregates []aggregateField

	// The tag's options. An empty option takes its default when the
	// relation is used, since some defaults need the related model's
	// schema, and reading it while reading this one could loop.
	foreignKey, ownerKey, localKey     string
	table, parentColumn, relatedColumn string
	// morph is a polymorphic relationship's name option: the related
	// model's morph_to relationship, or the prefix of a join table's type
	// and key columns, such as commentable.
	morph string
	// owner is the name of the model whose field this is.
	owner string
	// scope is the scope option: the related model's method that keeps the
	// related rows the relationship holds, or "".
	scope string
	// ofMany is how a has_one, morph_one, or has_one_through relationship
	// picks one of many related rows, or nil.
	ofMany *ofMany
	// through is a through relationship's relationships: this model's to
	// the intermediate model, then the intermediate model's to the related
	// model.
	through []string
}

// An aggregateField is a field tagged with an aggregate of a relationship's
// rows, as in model:"sum=posts.votes" or model:"count": the function, the
// related model's column, which count and exists have none of, and the
// field's index.
type aggregateField struct {
	fn, column string
	index      []int
}

// aggregateKinds are the functions of an aggregate field's tag, with the
// kinds of field each fills.
var aggregateKinds = map[string]string{
	"count":  "an integer",
	"sum":    "a number",
	"avg":    "a float",
	"min":    "a value",
	"max":    "a value",
	"exists": "a bool",
}

// ofMany is the related row that a relationship's of_many option picks:
// the one with the largest value of column, or with desc false, the
// smallest, with ties broken by the key in the same direction. An empty
// column picks by the key.
type ofMany struct {
	column string
	desc   bool
}

type relationKind string

const (
	belongsTo      relationKind = "belongs_to"
	hasOne         relationKind = "has_one"
	hasMany        relationKind = "has_many"
	belongsToMany  relationKind = "belongs_to_many"
	morphTo        relationKind = "morph_to"
	morphOne       relationKind = "morph_one"
	morphMany      relationKind = "morph_many"
	morphToMany    relationKind = "morph_to_many"
	morphedByMany  relationKind = "morphed_by_many"
	hasOneThrough  relationKind = "has_one_through"
	hasManyThrough relationKind = "has_many_through"
)

// tagOptions are the tag options each kind takes, as in
// model:"belongs_to,foreign_key=author_id".
var tagOptions = map[relationKind][]string{
	belongsTo:      {"foreign_key", "owner_key", "scope"},
	hasOne:         {"foreign_key", "local_key", "of_many", "scope"},
	hasMany:        {"foreign_key", "local_key", "scope"},
	belongsToMany:  {"table", "parent_column", "related_column", "scope"},
	morphTo:        {},
	morphOne:       {"name", "local_key", "of_many", "scope"},
	morphMany:      {"name", "local_key", "scope"},
	morphToMany:    {"name", "table", "related_column", "scope"},
	morphedByMany:  {"name", "table", "parent_column", "scope"},
	hasOneThrough:  {"through", "of_many", "scope"},
	hasManyThrough: {"through", "scope"},
}

// joined reports whether the kind links its models through a join table.
func (k relationKind) joined() bool {
	return k == belongsToMany || k == morphToMany || k == morphedByMany
}

// isThrough reports whether the kind reaches its models through another
// model.
func (k relationKind) isThrough() bool {
	return k == hasOneThrough || k == hasManyThrough
}

// relationsOf reads the fields of t that have a model tag. It panics on a
// tag it can't use, since that's a mistake in the program.
func relationsOf(t reflect.Type) []*relation {
	var relations []*relation
	type tagged struct {
		fn, relation, column string
		field                reflect.StructField
	}
	var aggregates []tagged
	for i := range t.NumField() {
		f := t.Field(i)
		tag, ok := f.Tag.Lookup("model")
		if !ok {
			continue
		}
		kind, opts, _ := strings.Cut(tag, ",")
		if kind == "count" {
			aggregates = append(aggregates, tagged{fn: "count", field: f})
			continue
		}
		if fn, target, ok := strings.Cut(kind, "="); ok && fn != "count" && aggregateKinds[fn] != "" {
			relation, column, _ := strings.Cut(target, ".")
			aggregates = append(aggregates, tagged{fn, relation, column, f})
			continue
		}

		r := &relation{name: db.ColumnName(f.Name), fieldName: f.Name, kind: relationKind(kind), index: f.Index, typ: f.Type, owner: t.Name()}
		r.related = relatedType(t, f, r.kind)
		for opt := range strings.SplitSeq(opts, ",") {
			if opt == "" {
				continue
			}
			key, value, _ := strings.Cut(opt, "=")
			if len(tagOptions[r.kind]) == 0 {
				panic(fmt.Sprintf("model: %s.%s's tag has the option %q, but a %s relationship takes no options", t.Name(), f.Name, opt, kind))
			}
			if !slices.Contains(tagOptions[r.kind], key) || value == "" {
				panic(fmt.Sprintf("model: %s.%s's tag has the option %q, but a %s relationship takes %s, each with a value", t.Name(), f.Name, opt, kind, strings.Join(tagOptions[r.kind], ", ")))
			}
			switch key {
			case "foreign_key":
				r.foreignKey = value
			case "owner_key":
				r.ownerKey = value
			case "local_key":
				r.localKey = value
			case "table":
				r.table = value
			case "parent_column":
				r.parentColumn = value
			case "related_column":
				r.relatedColumn = value
			case "name":
				r.morph = value
			case "scope":
				r.scope = value
			case "of_many":
				r.ofMany = parseOfMany(t, f, value)
			case "through":
				r.through = strings.Split(value, ".")
			}
		}
		if r.morph == "" && slices.Contains(tagOptions[r.kind], "name") {
			panic(fmt.Sprintf("model: %s.%s is a %s relationship, so its tag names the morph_to relationship or the join table's columns it reads, as in model:\"%s,name=commentable\"", t.Name(), f.Name, kind, kind))
		}
		if r.kind.isThrough() && len(r.through) != 2 {
			panic(fmt.Sprintf("model: %s.%s is a %s relationship, so its tag names this model's relationship to the intermediate model and that model's relationship to the related model, as in model:\"%s,through=environments.deployments\"", t.Name(), f.Name, kind, kind))
		}
		relations = append(relations, r)
	}

	for _, a := range aggregates {
		if a.fn == "count" {
			a.relation = countOf(t, a.field, relations)
		}
		i := slices.IndexFunc(relations, func(r *relation) bool { return r.name == a.relation })
		if i < 0 || (a.fn == "count" || a.fn == "exists") != (a.column == "") {
			panic(fmt.Sprintf("model: %s.%s is tagged model:%q, but an aggregate names a relationship and its model's column, as in sum=posts.votes, or a relationship alone for exists, as in exists=posts", t.Name(), a.field.Name, a.field.Tag.Get("model")))
		}
		if relations[i].kind == morphTo {
			panic(fmt.Sprintf("model: %s.%s aggregates a morph_to relationship, which refers to one model: filter with Has instead", t.Name(), a.field.Name))
		}
		if !fitsAggregate(a.fn, a.field.Type) {
			panic(fmt.Sprintf("model: %s.%s is tagged model:%q, so it's %s or a pointer to one, but it's a %s", t.Name(), a.field.Name, a.field.Tag.Get("model"), aggregateKinds[a.fn], a.field.Type))
		}
		relations[i].aggregates = append(relations[i].aggregates, aggregateField{a.fn, a.column, a.field.Index})
	}

	return relations
}

// countOf returns the relationship that f, a field tagged model:"count",
// counts: the one whose name its name has before Count, such as comments
// for CommentsCount.
func countOf(t reflect.Type, f reflect.StructField, relations []*relation) string {
	of, isCount := strings.CutSuffix(db.ColumnName(f.Name), "_count")
	i := slices.IndexFunc(relations, func(r *relation) bool { return r.name == of })
	if !isCount || i < 0 {
		panic(fmt.Sprintf("model: %s.%s is a count, so its name is a relationship's followed by Count, such as CommentsCount for Comments", t.Name(), f.Name))
	}
	if relations[i].kind == morphTo {
		panic(fmt.Sprintf("model: %s.%s counts a morph_to relationship, which refers to one model, so it has no count: filter with Has instead", t.Name(), f.Name))
	}

	return of
}

// fitsAggregate reports whether a field of type t may hold the aggregate
// fn: an integer for count, a number for sum, a float for avg, and a bool
// for exists.
func fitsAggregate(fn string, t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch fn {
	case "count":
		return isInteger(t)
	case "sum":
		return isInteger(t) || t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64
	case "avg":
		return t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64
	case "exists":
		return t.Kind() == reflect.Bool
	}

	return true
}

// parseOfMany reads an of_many option: latest or oldest, which pick by the
// key, or max:column or min:column.
func parseOfMany(t reflect.Type, f reflect.StructField, value string) *ofMany {
	switch fn, column, _ := strings.Cut(value, ":"); {
	case value == "latest":
		return &ofMany{desc: true}
	case value == "oldest":
		return &ofMany{}
	case (fn == "max" || fn == "min") && column != "":
		return &ofMany{column: column, desc: fn == "max"}
	}
	panic(fmt.Sprintf("model: %s.%s's tag has the option of_many=%s, but of_many is latest, oldest, max:column, or min:column", t.Name(), f.Name, value))
}

// relatedType returns the model type of a relationship field: User for a
// belongs_to field of type *User, and Comment for a has_many field of type
// []Comment. A belongs_to_many field's may be an element type that holds a
// join row. A morph_to field's is the interface that its models implement.
func relatedType(t reflect.Type, f reflect.StructField, kind relationKind) reflect.Type {
	var related reflect.Type
	switch kind {
	case morphTo:
		if f.Type.Kind() != reflect.Interface {
			panic(fmt.Sprintf("model: %s.%s is a morph_to relationship, so it's an interface that its models implement, such as Commentable, but it's a %s", t.Name(), f.Name, f.Type))
		}
		return f.Type
	case belongsTo, hasOne, morphOne, hasOneThrough:
		if f.Type.Kind() != reflect.Pointer || f.Type.Elem().Kind() != reflect.Struct {
			panic(fmt.Sprintf("model: %s.%s is a %s relationship, so it's a pointer to a model, but it's a %s", t.Name(), f.Name, kind, f.Type))
		}
		related = f.Type.Elem()
	case hasMany, belongsToMany, morphMany, morphToMany, morphedByMany, hasManyThrough:
		if f.Type.Kind() != reflect.Slice || f.Type.Elem().Kind() != reflect.Struct {
			panic(fmt.Sprintf("model: %s.%s is a %s relationship, so it's a slice of models, but it's a %s", t.Name(), f.Name, kind, f.Type))
		}
		related = f.Type.Elem()
	default:
		panic(fmt.Sprintf("model: %s.%s's tag is model:%q, but a model tag is belongs_to, has_one, has_many, belongs_to_many, morph_to, morph_one, morph_many, morph_to_many, morphed_by_many, has_one_through, has_many_through, count, or an aggregate such as sum=posts.votes", t.Name(), f.Name, kind))
	}
	if !kind.joined() && holdsJoinRow(related) {
		panic(fmt.Sprintf("model: %s.%s is a %s relationship, but %s holds a join row, which only a belongs_to_many relationship has", t.Name(), f.Name, kind, related))
	}

	return related
}

func isInteger(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	}

	return false
}

// relation returns the relationship called name. It panics when the model
// has none by that name, naming the ones it has, as field does for columns.
func (s *schema) relation(name string) *relation {
	i := slices.IndexFunc(s.relations, func(r *relation) bool { return r.name == name })
	if i >= 0 {
		return s.relations[i]
	}

	if len(s.relations) == 0 {
		panic(fmt.Sprintf("model: %s has no relationship %q: it has none, so tag a field such as model:\"has_many\"", s.name, name))
	}
	names := make([]string, len(s.relations))
	for i, r := range s.relations {
		names[i] = r.name
	}
	panic(fmt.Sprintf("model: %s has no relationship %q: its relationships are %s", s.name, name, strings.Join(names, ", ")))
}

// path splits a dotted relationship name, such as comments.user, and checks
// each relationship, returning the last one. A morph_to relationship reads
// a different model for each type, so it can only come last.
func (s *schema) path(name string) ([]string, *relation) {
	segments := strings.Split(name, ".")
	var r *relation
	for i, segment := range segments {
		r = s.relation(segment)
		if r.kind == morphTo && i < len(segments)-1 {
			panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, so %q can't load past it: load each model's relationships with WithQuery(%q, func(q *model.Builder[M]) *model.Builder[M] { return q.With(...) })", s.name, segment, name, strings.Join(segments[:i+1], ".")))
		}
		if r.kind != morphTo {
			s = schemaFor(r.related)
		}
	}

	return segments, r
}

// checkRelated panics when the relationship called name doesn't read R
// models, for a method that takes a function of a *Builder[R]. R may be the
// relationship's model, or an element type that embeds it and holds a join
// row, such as UserRole, when the relationship joins a table. Through a
// morph_to relationship, R is one of the models that implement its
// interface.
func checkRelated[R any](s *schema, name, method string) {
	_, last := s.path(name)
	t := reflect.TypeFor[R]()
	if last.kind == morphTo {
		checkMorphModel(last, t, method)
		return
	}
	r := schemaOf[R]()
	if r.model != schemaFor(last.related).model {
		panic(fmt.Sprintf("model: %s's %s are %s models, but %s was given a function of a *model.Builder[%s]", s.name, name, last.related, method, t))
	}
	if r.join != nil && !last.kind.joined() {
		panic(fmt.Sprintf("model: %s holds a join row, but %s's %s is a %s relationship, which has none", t, s.name, name, last.kind))
	}
}

// keys are the columns that link a model's rows to a relationship's.
type keys struct {
	// local is the parent's column whose value finds the related rows.
	local string
	// remote is the column of the related query, qualified with its table,
	// that holds local's value. A belongs_to_many relationship's is the join
	// table's.
	remote string
}

func (r *relation) keys(parent, related *schema) keys {
	switch r.kind {
	case belongsTo:
		local, owner := cmp.Or(r.foreignKey, r.name+"_id"), cmp.Or(r.ownerKey, related.key.Column)
		return keys{local, related.table + "." + owner}
	case hasOne, hasMany:
		foreign := cmp.Or(r.foreignKey, db.ColumnName(parent.name)+"_id")
		return keys{cmp.Or(r.localKey, parent.key.Column), related.table + "." + foreign}
	case morphOne, morphMany:
		r.checkInverse(parent, related)
		return keys{cmp.Or(r.localKey, parent.key.Column), related.table + "." + r.morph + "_id"}
	case hasOneThrough, hasManyThrough:
		first, intermediate, _ := r.hops(parent, related)
		return first.keys(parent, intermediate)
	}

	return keys{local: parent.key.Column, remote: r.joinTable(parent, related) + "." + r.parentColumnFor(parent)}
}

// joinTable returns a belongs_to_many relationship's join table: both
// models' names in snake case, in alphabetical order, joined by _. A
// polymorphic one's is its name made plural, such as taggables.
func (r *relation) joinTable(parent, related *schema) string {
	if r.table != "" {
		return r.table
	}
	if r.morph != "" {
		return db.TableName(r.morph)
	}
	names := []string{db.ColumnName(parent.name), db.ColumnName(related.name)}
	slices.Sort(names)

	return strings.Join(names, "_")
}

func (r *relation) parentColumnFor(parent *schema) string {
	if r.kind == morphToMany {
		return r.morph + "_id"
	}

	return cmp.Or(r.parentColumn, db.ColumnName(parent.name)+"_id")
}

func (r *relation) relatedColumnFor(related *schema) string {
	if r.kind == morphedByMany {
		return r.morph + "_id"
	}

	return cmp.Or(r.relatedColumn, db.ColumnName(related.name)+"_id")
}

// base starts a query of the related table. A query through a join table
// joins it, so its remote column is there to filter by. A polymorphic
// relationship's query keeps only the rows whose type column holds the
// morph name it reads.
func (r *relation) base(parent, related *schema) *db.Query {
	q := db.Table(related.table)
	switch r.kind {
	case hasOneThrough, hasManyThrough:
		return r.throughBase(parent, related)
	case morphOne, morphMany:
		return q.Where(related.table+"."+r.morph+"_type", "=", morphNameOf(parent.model))
	case belongsToMany, morphToMany, morphedByMany:
		table := r.joinTable(parent, related)
		q = q.Join(table, table+"."+r.relatedColumnFor(related), "=", related.table+"."+related.key.Column)
		if column, name := r.joinMorph(parent, related); column != "" {
			q = q.Where(table+"."+column, "=", name)
		}
	}

	return q
}

// rows starts a query of the related rows that r holds: the rows that base
// reaches, the ones its scope keeps, and with of_many, the one it picks for
// each parent. With keys, it picks for the parents with those keys only.
func (r *relation) rows(parent, related *schema, keys []any) *db.Query {
	q := r.scoped(r.base(parent, related), related)
	if r.ofMany == nil {
		return q
	}

	remote := r.keys(parent, related).remote
	key := related.table + "." + related.key.Column
	order := (*db.Query).OrderBy
	if r.ofMany.desc {
		order = (*db.Query).OrderByDesc
	}
	picked := q.Select(key)
	if keys != nil {
		picked = picked.WhereIn(remote, keys)
	}
	if r.ofMany.column != "" {
		column := related.column(r.ofMany.column)
		picked = order(picked.WhereNotNull(column), column)
	}

	return q.WhereIn(key, order(picked, key).Limit(1).LimitPer(remote))
}

// scoped returns q, a query of r's related rows, with the clauses of the
// related model's method that r's scope option names.
func (r *relation) scoped(q *db.Query, related *schema) *db.Query {
	if r.scope == "" {
		return q
	}

	return applyScope(q, r.related, related, r.scope, r.owner+"."+r.fieldName)
}

// A scopeBuilder is a *Builder[T] of a type that only reflection knows,
// which a scope method takes and returns.
type scopeBuilder interface {
	// start makes the builder a query of q, and returns its model.
	start(q *db.Query) reflect.Type
	built() *db.Query
	// rows returns the models whose column is one of keys, as a []T.
	rows(ctx context.Context, column string, keys []any) (reflect.Value, error)
}

func (b *Builder[T]) start(q *db.Query) reflect.Type {
	b.schema, b.query = schemaOf[T](), q

	return b.schema.model
}

func (b *Builder[T]) built() *db.Query {
	return b.query
}

func (b *Builder[T]) rows(ctx context.Context, column string, keys []any) (reflect.Value, error) {
	models, err := b.WhereIn(column, keys).Get(ctx)

	return reflect.ValueOf(models), err
}

// applyScope returns q with the clauses of t's method called name, which
// takes and returns a *Builder of t's model. field names the relationship
// field whose tag names it. It panics when t has no such method.
func applyScope(q *db.Query, t reflect.Type, s *schema, name, field string) *db.Query {
	scope, ok := scopeOf(t, s, name)
	if !ok {
		panic(fmt.Sprintf("model: %s's tag has the option scope=%s, so %s has the method func (%[3]s) %[2]s(q *model.Builder[%[3]s]) *model.Builder[%[3]s]", field, name, t.Name()))
	}

	return scope(q)
}

// scopeOf returns the function that adds the clauses of t's method called
// name to a query, and reports false when t has no method with that name
// that takes and returns a *Builder of s's model.
func scopeOf(t reflect.Type, s *schema, name string) (func(q *db.Query) *db.Query, bool) {
	method := reflect.New(t).MethodByName(name)
	var b scopeBuilder
	if method.IsValid() {
		mt := method.Type()
		if mt.NumIn() == 1 && mt.NumOut() == 1 && mt.In(0) == mt.Out(0) && mt.In(0).Kind() == reflect.Pointer {
			b, _ = reflect.New(mt.In(0).Elem()).Interface().(scopeBuilder)
		}
	}
	if b == nil || b.start(db.Table(s.table)) != s.model {
		return nil, false
	}

	return func(q *db.Query) *db.Query {
		return q.Scope(func(q *db.Query) *db.Query {
			b := reflect.New(method.Type().In(0).Elem()).Interface().(scopeBuilder)
			b.start(q)
			return method.Call([]reflect.Value{reflect.ValueOf(b)})[0].Interface().(scopeBuilder).built()
		})
	}, true
}

// columns returns the columns a query of the related models selects: the
// related table's, and the join row's when related holds one, as rowType
// names them.
func (r *relation) columns(parent, related *schema) []string {
	columns := []string{related.table + ".*"}
	if related.join == nil {
		return columns
	}
	table := r.joinTable(parent, related)
	for i, f := range related.join.fields {
		columns = append(columns, table+"."+f.Column+" as laravel_join_"+strconv.Itoa(i))
	}

	return columns
}

// keyField returns the model's field for column, which a relationship needs
// to read its keys.
func (s *schema) keyField(column string, r *relation) field {
	f, ok := s.lookup(column)
	if !ok {
		panic(fmt.Sprintf("model: the %s relationship reads %s's %s column, but %s has no field for it", r.name, s.name, column, s.name))
	}

	return f
}

// keyValue returns the value a key field holds, following pointers and
// driver.Valuer, and false when it's null.
func keyValue(v reflect.Value) (any, bool) {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil, false
		}
		v = v.Elem()
	}
	value := v.Interface()
	if valuer, ok := value.(driver.Valuer); ok {
		if converted, err := valuer.Value(); err == nil {
			value = converted
		}
	}

	return value, value != nil
}

// keyString returns a map key that matches equal values of different Go
// types, such as an int64 ID and the int64 or []byte that a driver scans a
// column of keys into.
func keyString(value any) string {
	if b, ok := value.([]byte); ok {
		return string(b)
	}

	return fmt.Sprint(value)
}

// has adds a condition to q, a query of s's table, that keeps the rows that
// have a related row on the relationship path, or with exists false, the
// rows that have none. query adds WhereHas's clauses to the last
// relationship's rows, which are of the model of, through a morph_to
// relationship.
func (s *schema) has(q *db.Query, path []string, exists bool, query constraint, of reflect.Type) *db.Query {
	r := s.relation(path[0])
	if r.kind == morphTo {
		return s.hasMorph(q, r, exists, query, of)
	}
	related := schemaFor(r.related)
	k := r.keys(s, related)

	sub := r.rows(s, related, nil)
	switch {
	case len(path) > 1:
		sub = related.has(sub, path[1:], true, query, of)
	case query != nil:
		sub, _ = query(sub)
	}
	sub = sub.Select(k.remote).WhereNotNull(k.remote)

	if exists {
		return q.WhereIn(s.table+"."+k.local, sub)
	}

	return whereNotIn(q, s.table+"."+k.local, sub)
}

// whereNotIn keeps the rows whose local key isn't among sub's. A null key
// has no related row, but not in compares it with null, which matches
// nothing, so the condition keeps null keys too.
func whereNotIn(q *db.Query, local string, sub *db.Query) *db.Query {
	return q.WhereGroup(func(g *db.Query) *db.Query {
		return g.WhereNull(local).OrWhereGroup(func(g *db.Query) *db.Query { return g.WhereNotIn(local, sub) })
	})
}

// Has keeps models that have at least one related model on relation:
//
//	authors, err := model.Query[User]().Has("posts").Get(ctx)
//
// Use dot notation such as "posts.comments" to require a chain of related
// models.
func (b *Builder[T]) Has(relation string) *Builder[T] {
	path, _ := b.schema.path(relation)

	return b.with(b.schema.has(b.query, path, true, nil, nil))
}

// OrHas adds a [Builder.Has] condition joined to preceding conditions with OR.
func (b *Builder[T]) OrHas(relation string) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] { return q.Has(relation) })
}

// DoesntHave keeps models that have no related model on relation.
func (b *Builder[T]) DoesntHave(relation string) *Builder[T] {
	path, _ := b.schema.path(relation)

	return b.with(b.schema.has(b.query, path, false, nil, nil))
}

// OrDoesntHave adds a [Builder.DoesntHave] condition joined to preceding
// conditions with OR.
func (b *Builder[T]) OrDoesntHave(relation string) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] { return q.DoesntHave(relation) })
}

// WhereHas keeps models that have at least one related model matching query's
// clauses:
//
//	popular, err := model.Query[User]().
//		WhereHas("posts", func(q *model.Builder[Post]) *model.Builder[Post] {
//			return q.Where("votes", ">", 100)
//		}).
//		Get(ctx)
//
// R must match the relationship's model type (or for a dotted path, the final
// segment's model type). For a morph_to relationship, set R to one of the
// concrete models implementing the relationship interface; WhereHas keeps only
// models pointing to a matching row of type R.
func (b *Builder[T]) WhereHas[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	path, _ := b.schema.path(relation)
	checkRelated[R](b.schema, relation, "WhereHas")

	return b.with(b.schema.has(b.query, path, true, constrain(query), reflect.TypeFor[R]()))
}

// OrWhereHas adds a [Builder.WhereHas] condition joined to preceding
// conditions with OR:
//
//	users, err := model.Query[User]().
//		WhereLike("email", "%@laravel.com", false).
//		OrWhereHas("posts", func(q *model.Builder[Post]) *model.Builder[Post] {
//			return q.Where("votes", ">", 100)
//		}).
//		Get(ctx)
func (b *Builder[T]) OrWhereHas[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] { return q.WhereHas(relation, query) })
}

// WhereDoesntHave keeps models that have no related model matching query's
// clauses, including models with no related models at all:
//
//	unrecognized, err := model.Query[User]().
//		WhereDoesntHave("posts", func(q *model.Builder[Post]) *model.Builder[Post] {
//			return q.Where("votes", ">", 100)
//		}).
//		Get(ctx)
func (b *Builder[T]) WhereDoesntHave[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	path, _ := b.schema.path(relation)
	checkRelated[R](b.schema, relation, "WhereDoesntHave")

	return b.with(b.schema.has(b.query, path, false, constrain(query), reflect.TypeFor[R]()))
}

// OrWhereDoesntHave adds a [Builder.WhereDoesntHave] condition joined to
// preceding conditions with OR.
func (b *Builder[T]) OrWhereDoesntHave[R any](relation string, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] { return q.WhereDoesntHave(relation, query) })
}

// WhereRelation keeps models that have at least one related model on relation
// where column satisfies operator against value, avoiding a [Builder.WhereHas]
// callback for single-condition filters:
//
//	popular, err := model.Query[User]().WhereRelation("posts", "votes", ">", 100).Get(ctx)
//
// Dotted paths such as "posts.comments" filter the final relationship in the
// chain. Embedded struct columns tagged db:",embed" compare every column they
// span, matching [Builder.Where]. WhereRelation panics if relation does not
// exist or is a morph_to relationship.
func (b *Builder[T]) WhereRelation(relation, column, operator string, value any) *Builder[T] {
	return b.whereRelation(relation, column, operator, value, true)
}

// WhereRelationEq keeps models that have at least one related model on
// relation where column equals value, matching [Builder.WhereRelation]:
//
//	publishers, err := model.Query[User]().WhereRelationEq("posts", "published", true).Get(ctx)
func (b *Builder[T]) WhereRelationEq(relation, column string, value any) *Builder[T] {
	return b.whereRelation(relation, column, "=", value, true)
}

// OrWhereRelation adds a [Builder.WhereRelation] condition joined to preceding
// conditions with OR.
func (b *Builder[T]) OrWhereRelation(relation, column, operator string, value any) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] {
		return q.WhereRelation(relation, column, operator, value)
	})
}

// OrWhereRelationEq adds a [Builder.WhereRelationEq] condition joined to
// preceding conditions with OR.
func (b *Builder[T]) OrWhereRelationEq(relation, column string, value any) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] {
		return q.WhereRelationEq(relation, column, value)
	})
}

// WhereDoesntHaveRelation keeps models that have no related model on relation
// where column satisfies operator against value, including models with no
// related models at all:
//
//	unflagged, err := model.Query[User]().WhereDoesntHaveRelation("posts", "status", "=", "flagged").Get(ctx)
//
// WhereDoesntHaveRelation panics if relation does not exist or is a morph_to
// relationship.
func (b *Builder[T]) WhereDoesntHaveRelation(relation, column, operator string, value any) *Builder[T] {
	return b.whereRelation(relation, column, operator, value, false)
}

// WhereDoesntHaveRelationEq keeps models that have no related model on
// relation where column equals value, matching
// [Builder.WhereDoesntHaveRelation]:
//
//	unflagged, err := model.Query[User]().WhereDoesntHaveRelationEq("posts", "status", "flagged").Get(ctx)
func (b *Builder[T]) WhereDoesntHaveRelationEq(relation, column string, value any) *Builder[T] {
	return b.whereRelation(relation, column, "=", value, false)
}

// OrWhereDoesntHaveRelation adds a [Builder.WhereDoesntHaveRelation] condition
// joined to preceding conditions with OR.
func (b *Builder[T]) OrWhereDoesntHaveRelation(relation, column, operator string, value any) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] {
		return q.WhereDoesntHaveRelation(relation, column, operator, value)
	})
}

// OrWhereDoesntHaveRelationEq adds a [Builder.WhereDoesntHaveRelationEq]
// condition joined to preceding conditions with OR.
func (b *Builder[T]) OrWhereDoesntHaveRelationEq(relation, column string, value any) *Builder[T] {
	return b.OrWhereGroup(func(q *Builder[T]) *Builder[T] {
		return q.WhereDoesntHaveRelationEq(relation, column, value)
	})
}

func (b *Builder[T]) whereRelation(relation, column, operator string, value any, exists bool) *Builder[T] {
	path, last := b.schema.path(relation)
	if last.kind == morphTo {
		panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, which can point to different tables: filter it with WhereHas[Model](%q, ...)", b.schema.name, last.name, relation))
	}
	related := schemaFor(last.related)
	filter := func(q *db.Query) (*db.Query, loading) {
		if e, ok := related.embedded(column); ok {
			return q.WhereGroup(e.equals(related, operator, value)), loading{}
		}

		return q.Where(related.column(column), operator, value), loading{}
	}

	return b.with(b.schema.has(b.query, path, exists, filter, nil))
}

// HasCount keeps models whose related row count on relation satisfies operator
// (=, <>, !=, <, <=, >, or >=) against count:
//
//	prolific, err := model.Query[User]().HasCount("posts", ">=", 3).Get(ctx)
//
// For a dotted path such as "posts.comments", HasCount keeps models that have
// at least one intermediate record whose final relationship count satisfies
// the condition. HasCount panics if operator is invalid or relation is
// morph_to.
func (b *Builder[T]) HasCount(relation, operator string, count int) *Builder[T] {
	path, _ := b.schema.path(relation)

	return b.with(b.schema.hasCount(b.query, path, checkCount(operator), count, nil))
}

// WhereHasCount keeps models whose count of related rows matching query
// satisfies operator against count, as described by [Builder.HasCount]:
//
//	popular, err := model.Query[User]().
//		WhereHasCount("posts", ">=", 3, func(q *model.Builder[Post]) *model.Builder[Post] {
//			return q.Where("votes", ">", 100)
//		}).
//		Get(ctx)
func (b *Builder[T]) WhereHasCount[R any](relation, operator string, count int, query func(*Builder[R]) *Builder[R]) *Builder[T] {
	path, _ := b.schema.path(relation)
	checkRelated[R](b.schema, relation, "WhereHasCount")

	return b.with(b.schema.hasCount(b.query, path, checkCount(operator), count, constrain(query)))
}

// counts are the operators that compare a number of related models, with
// the operator that negates each.
var counts = map[string]string{"=": "<>", "<>": "=", "!=": "=", "<": ">=", "<=": ">", ">": "<=", ">=": "<"}

// checkCount panics unless operator compares a count.
func checkCount(operator string) string {
	if _, ok := counts[operator]; !ok {
		panic(fmt.Sprintf("model: a count compares with =, <>, <, <=, >, or >=, not %q", operator))
	}

	return operator
}

// hasCount adds a condition to q, a query of s's table, that keeps the rows
// whose number of related rows on the relationship path compares with
// count by operator. query adds its clauses to the last relationship's
// rows, the ones it counts, and the relationships before them need one
// related row whose count compares.
func (s *schema) hasCount(q *db.Query, path []string, operator string, count int, query constraint) *db.Query {
	r := s.relation(path[0])
	if r.kind == morphTo {
		panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, which refers to one model, so it has no count: filter with Has instead", s.name, r.name))
	}
	related := schemaFor(r.related)
	if len(path) > 1 {
		return s.has(q, path[:1], true, func(sub *db.Query) (*db.Query, loading) {
			return related.hasCount(sub, path[1:], operator, count, query), loading{}
		}, nil)
	}

	k := r.keys(s, related)
	sub := r.rows(s, related, nil)
	if query != nil {
		sub, _ = query(sub)
	}
	// A model without related rows has none in the subquery's groups, so
	// when no rows compare, the condition keeps the models outside the
	// groups that don't.
	zero := compareCount(0, operator, count)
	if zero {
		operator = counts[operator]
	}
	sub = sub.Select(k.remote).WhereNotNull(k.remote).GroupBy(k.remote).HavingRaw("count(*) "+operator+" ?", count)

	if !zero {
		return q.WhereIn(s.table+"."+k.local, sub)
	}

	return whereNotIn(q, s.table+"."+k.local, sub)
}

// OrderByCount sorts models by their related row count on relation in
// ascending order (fewest first), treating models with no related rows as 0.
// OrderByCount panics if relation is a morph_to relationship.
func (b *Builder[T]) OrderByCount(relation string) *Builder[T] {
	return b.orderByCount(relation, "asc")
}

// OrderByCountDesc sorts models by their related row count on relation in
// descending order (most first), treating models with no related rows as 0:
//
//	busiest, err := model.Query[User]().OrderByCountDesc("posts").Limit(10).Get(ctx)
func (b *Builder[T]) OrderByCountDesc(relation string) *Builder[T] {
	return b.orderByCount(relation, "desc")
}

// orderByCount joins the number of each model's related rows, counted in
// one grouped subquery, and sorts by it. A join rather than a subquery per
// row keeps a relationship of a model to its own table, such as a
// category's children, from reading the inner table as the outer one.
func (b *Builder[T]) orderByCount(relation, direction string) *Builder[T] {
	s := b.schema
	r := s.relation(relation)
	if r.kind == morphTo {
		panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, which refers to one model, so it has no count to order by", s.name, relation))
	}
	related := schemaFor(r.related)
	k := r.keys(s, related)
	alias := "laravel_count_" + relation
	counts := r.rows(s, related, nil).
		Select(k.remote + " as laravel_parent").
		SelectRaw("count(*) as laravel_count").
		WhereNotNull(k.remote).
		GroupBy(k.remote)
	q := b.query.LeftJoinSub(counts, alias, alias+".laravel_parent", "=", s.table+"."+k.local)

	return b.with(q.OrderByRaw("coalesce(" + alias + ".laravel_count, 0) " + direction))
}

// compareCount reports whether n compares with count by operator.
func compareCount(n int, operator string, count int) bool {
	switch operator {
	case "=":
		return n == count
	case "<>", "!=":
		return n != count
	case "<":
		return n < count
	case "<=":
		return n <= count
	case ">":
		return n > count
	}

	return n >= count
}

// Related returns a [Builder] scoped to m's related models of type R on
// relation:
//
//	comments, err := model.Related[Comment](&post, "comments").Latest("id").Get(ctx)
//
// Any additional clauses chain onto the relationship filter with AND, so wrap
// OR conditions in [Builder.WhereGroup]:
//
//	model.Related[Comment](&post, "comments").WhereGroup(func(q *model.Builder[Comment]) *model.Builder[Comment] {
//		return q.Where("approved", "=", true).OrWhere("user_id", "=", user.ID)
//	})
//
// The query runs on R's connection when R implements [Connector], and
// otherwise on the one m's Connector chooses, or on ctx's.
//
// Related panics if relation is a morph_to relationship (use [Load] or
// [FindMorph] instead) or does not hold type R.
func Related[R, T any](m *T, relation string) *Builder[R] {
	s := schemaOf[T]()
	r := s.relation(relation)
	if r.kind == morphTo {
		panic(fmt.Sprintf("model: %s's %s is a morph_to relationship, which Related can't query: load it with model.Load, or read it with model.FindMorph", s.name, relation))
	}
	checkRelated[R](s, relation, "Related")
	related := schemaOf[R]()
	k := r.keys(s, related)
	v := reflect.ValueOf(m).Elem()
	b := &Builder[R]{schema: related}
	if s.connector {
		parent := reflect.New(v.Type()).Elem()
		parent.Set(v)
		b.parent = func(ctx context.Context) (context.Context, error) { return s.connect(ctx, parent) }
	}

	value, ok := keyValue(s.keyField(k.local, r).Value(v))
	if !ok {
		b.query = r.rows(s, related, []any{}).Select(r.columns(s, related)...).WhereRaw("1 = 0")
		return b
	}
	b.query = r.rows(s, related, []any{value}).Select(r.columns(s, related)...).Where(k.remote, "=", value)

	return b
}

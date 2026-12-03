// Package model reads and writes database rows as Go structs. A model is a
// plain struct with an ID field, and its table name defaults to the plural
// snake_case form of the type name (for example, BlogPost maps to blog_posts).
// Define a TableName() string method to use a different table name. Columns
// map to struct fields using the same rules as the db package.
//
//	type Post struct {
//		ID          int64      `json:"id"`
//		Title       string     `json:"title"`
//		Votes       int64      `json:"votes" db:",default"`
//		PublishedAt *time.Time `json:"published_at"`
//		CreatedAt   time.Time  `json:"created_at"`
//		UpdatedAt   time.Time  `json:"updated_at"`
//	}
//
//	posts, err := model.Query[Post]().Where("votes", ">", 100).Latest("published_at").Get(ctx)
//	post, err := model.Find[Post](ctx, r.PathValue("post"))
//	err = model.Create(ctx, &post)
//	err = model.Update(ctx, &post, db.Values{"title": form.Title})
//
// Entry points such as [Query], [Find], [Create], [Update], and [Delete] run
// on the database carried by ctx, joining any open transaction started with
// db.Transaction. Call [Builder.On] to target a specific connection instead,
// or implement [Connector] on a model whose rows live on another connection.
// Missing rows return [*db.NotFoundError], which maps to HTTP 404.
//
// # Relationships
//
// Struct fields tagged with model:"belongs_to", "has_one", "has_many", or
// "belongs_to_many" represent relationships rather than table columns. Eager
// load them with [Builder.With] or [Load]:
//
//	type Post struct {
//		// ...
//		User     *User     `json:"user,omitzero" model:"belongs_to"`
//		Comments []Comment `json:"comments,omitzero" model:"has_many"`
//	}
//
//	posts, err := model.Query[Post]().With("user", "comments.user").Get(ctx)
//
// A belongs_to_many relationship can also include columns from the join table
// by using a wrapper struct that embeds the related model alongside a struct
// field tagged model:"join":
//
//	type PostTag struct {
//		Tag
//		Join struct {
//			Pinned bool `json:"pinned"`
//		} `json:"join" model:"join"`
//	}
//
//	tags, err := model.Related[PostTag](&post, "tags").Where("post_tag.pinned", "=", true).Get(ctx)
//
// Polymorphic relationships point to models of multiple types. A field tagged
// model:"morph_to" holds an interface implemented by those models and reads
// matching type and ID columns. Register polymorphic models in
// laravel.Options.Morphs. The inverse side uses morph_one or morph_many, and
// polymorphic many-to-many relationships use morph_to_many and morphed_by_many:
//
//	type Comment struct {
//		ID              int64
//		CommentableType string
//		CommentableID   int64
//		Commentable     Commentable `model:"morph_to"`
//	}
//
//	Comments []Comment `model:"morph_many,name=commentable"`
//
// The name option on a morph_one or morph_many field must match a morph_to
// relationship on the related model whose interface the parent implements, or
// using the relationship panics.
//
// Relationship keys and join table names follow naming conventions (such as
// user_id for a belongs_to field named User). Override them with tag options
// after the relationship kind, such as model:"belongs_to,foreign_key=author_id":
//
//   - belongs_to: foreign_key, owner_key
//   - has_one and has_many: foreign_key, local_key
//   - belongs_to_many: table, parent_column, related_column
//   - morph_one and morph_many: name, local_key
//   - morph_to_many: name, table, related_column
//   - morphed_by_many: name, table, parent_column
//
// A has_one_through or has_many_through field reaches distant models across
// intermediate relationships named by the through option, such as
// model:"has_many_through,through=environments.deployments".
//
// Every relationship kind except morph_to accepts a scope option naming a
// method on the related model that constrains its query, such as
// model:"has_many,scope=Published" for func (Post) Published(*Builder[Post])
// *Builder[Post]. A has_one, morph_one, or has_one_through field also accepts
// of_many (latest, oldest, max:column, or min:column), such as
// model:"has_one,of_many=latest", to select a single row from many.
package model

import (
	"context"
	"encoding"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"go.laravel.com/db"
	"go.laravel.com/internal/scope"
	"go.laravel.com/str"
)

// schema is what the package knows about a model type, or about an element
// type that embeds a model and holds its join row, such as UserRole. An
// element type's fields and relations are the model's, at their index in
// the element.
type schema struct {
	name   string
	table  string
	fields []field
	key    field
	// createdAt and updatedAt are the timestamp fields, or nil.
	createdAt, updatedAt *field
	relations            []*relation
	// embeds are the fields tagged db:",embed", which span several columns.
	embeds []embed
	// model is the model's type: the type itself, or the model an element
	// type embeds.
	model reflect.Type
	// join is an element type's join row, or nil for a model.
	join *joinRow
	// routeColumn is the column a RouteKeyName method names, or "" for the
	// ID.
	routeColumn string
	// connector reports whether the model implements [Connector].
	connector bool
}

// A joinRow is the field of an element type, tagged model:"join", that
// holds the join table's columns, such as UserRole's Join Membership.
type joinRow struct {
	index []int
	// fields are its columns, with indexes into the join row's struct.
	fields []field
}

type keyGenerator uint8

const (
	keyNone keyGenerator = iota
	keyUUIDv7
	keyULID
)

type field struct {
	db.Field
	typ reflect.Type
	// fallback marks a db:",default" field, which an insert leaves out when
	// it's zero so the column's default applies.
	fallback bool
	// generate records automatic key generation for an ID field: uuid.UUID
	// (unless tagged db:",default") or a string ID tagged db:",uuid" or db:",ulid".
	generate keyGenerator
}

var (
	timeType = reflect.TypeFor[time.Time]()
	uuidType = reflect.TypeFor[uuid.UUID]()
)

// schemaOf reads T's fields. It panics when T isn't a struct with an ID
// field, since that's a mistake in the program.
func schemaOf[T any]() *schema {
	return schemaFor(reflect.TypeFor[T]())
}

// schemas holds each type's schema once it's read. A schema depends only
// on its Go type, and nothing changes it once it's read, so every
// application in the process shares it, as encoding/json shares its
// encoders.
var schemas sync.Map

func keyGeneratorFor(model reflect.Type, f reflect.StructField, options []string, fallback bool) keyGenerator {
	hasUUID := slices.Contains(options, "uuid")
	hasULID := slices.Contains(options, "ulid")
	if hasUUID && hasULID {
		panic(fmt.Sprintf("model: %s.%s can't be tagged with both uuid and ulid", model.Name(), f.Name))
	}
	if hasULID {
		if f.Type.Kind() != reflect.String {
			panic(fmt.Sprintf("model: %s.%s is tagged db:\",ulid\", so its type must be string (or a defined string type), not %s", model.Name(), f.Name, f.Type))
		}

		return keyULID
	}
	if hasUUID {
		if f.Type != uuidType && f.Type.Kind() != reflect.String {
			panic(fmt.Sprintf("model: %s.%s is tagged db:\",uuid\", so its type must be uuid.UUID or string, not %s", model.Name(), f.Name, f.Type))
		}

		return keyUUIDv7
	}
	if f.Type == uuidType && !fallback {
		return keyUUIDv7
	}

	return keyNone
}

func (s *schema) generateKey() (any, bool) {
	switch s.key.generate {
	case keyUUIDv7:
		if s.key.typ == uuidType {
			return uuid.NewV7(), true
		}

		return reflect.ValueOf(str.UUID7()).Convert(s.key.typ).Interface(), true
	case keyULID:
		return reflect.ValueOf(str.ULID()).Convert(s.key.typ).Interface(), true
	default:
		return nil, false
	}
}

func schemaFor(t reflect.Type) *schema {
	if s, ok := schemas.Load(t); ok {
		return s.(*schema)
	}
	s, _ := schemas.LoadOrStore(t, readSchema(t))

	return s.(*schema)
}

// readSchema reads the fields of the model type t.
func readSchema(t reflect.Type) *schema {
	if t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct {
		panic(fmt.Sprintf("model: a model is a struct value with an ID field, not a pointer: use %s instead of %s", t.Elem(), t))
	}
	if t.Kind() != reflect.Struct {
		panic(fmt.Sprintf("model: a model is a struct with an ID field, but %s is a %s", t, t.Kind()))
	}

	s := &schema{name: t.Name(), table: db.TableName(t.Name()), model: t}
	embedded, join, isElement := elementOf(t)
	if isElement {
		s.name, s.table, s.model = embedded.Type.Name(), db.TableName(embedded.Type.Name()), embedded.Type
		s.join = &joinRow{index: join.Index}
		for _, f := range db.Fields(join.Type) {
			s.join.fields = append(s.join.fields, field{Field: f, typ: join.Type.FieldByIndex(f.Index).Type})
		}
	}
	checkHooks(t)
	s.connector = reflect.PointerTo(s.model).Implements(connectorType)
	if named, ok := reflect.New(t).Interface().(interface{ TableName() string }); ok {
		s.table = named.TableName()
	}

	s.embeds = embedsOf(t)
	id, hasID := t.FieldByName("ID")
	for _, f := range db.Fields(t) {
		structField := t.FieldByIndex(f.Index)
		_, rawOptions, _ := strings.Cut(structField.Tag.Get("db"), ",")
		options := strings.Split(rawOptions, ",")
		field := field{
			Field:    f,
			typ:      structField.Type,
			fallback: slices.Contains(options, "default"),
		}

		isKey := hasID && slices.Equal(f.Index, id.Index)
		if isKey {
			field.generate = keyGeneratorFor(t, structField, options, field.fallback)
		}
		s.fields = append(s.fields, field)

		switch {
		case isKey:
			s.key = field
		case (f.Column == "created_at" || f.Column == "updated_at") && (field.typ == timeType || field.typ == reflect.PointerTo(timeType)):
			if f.Column == "created_at" {
				s.createdAt = &field
			} else {
				s.updatedAt = &field
			}
		}
	}
	if s.key.Index == nil {
		panic(fmt.Sprintf("model: a model's key is its ID field, but %s has no ID column", t))
	}
	s.routeColumn = routeColumn(t, s)
	if !isElement {
		s.relations = relationsOf(t)
		return s
	}
	for _, r := range relationsOf(embedded.Type) {
		promoted := *r
		promoted.index = slices.Concat(embedded.Index, r.index)
		promoted.aggregates = nil
		for _, a := range r.aggregates {
			a.index = slices.Concat(embedded.Index, a.index)
			promoted.aggregates = append(promoted.aggregates, a)
		}
		s.relations = append(s.relations, &promoted)
	}

	return s
}

// elementOf returns the model that t embeds and t's join row, when t is an
// element type of a belongs_to_many relationship that holds each related
// model with its join row:
//
//	type UserRole struct {
//		Role
//		Join Membership `json:"join" model:"join"`
//	}
//
// It panics when t has a join row but isn't shaped like this.
func elementOf(t reflect.Type) (embedded, join reflect.StructField, ok bool) {
	if !holdsJoinRow(t) {
		return embedded, join, false
	}
	for i := range t.NumField() {
		switch f := t.Field(i); {
		case f.Tag.Get("model") == "join" && f.Type.Kind() == reflect.Struct:
			join = f
		case f.Anonymous && f.Type.Kind() == reflect.Struct && f.IsExported():
			embedded = f
		}
	}
	if t.NumField() != 2 || embedded.Type == nil || join.Type == nil {
		panic(fmt.Sprintf("model: %s holds a join row, so it embeds the related model and has one other field, a struct tagged model:\"join\", as in struct { Role; Join Membership `model:\"join\"` }", t))
	}

	return embedded, join, true
}

// holdsJoinRow reports whether the struct t has a field tagged model:"join".
func holdsJoinRow(t reflect.Type) bool {
	for i := range t.NumField() {
		if t.Field(i).Tag.Get("model") == "join" {
			return true
		}
	}

	return false
}

// rowType returns the struct that a query of s's models, as values of t,
// scans each row into: t embedded, then the join row's columns, which the
// query selects as laravel_join_0 and on, then extra.
func (s *schema) rowType(t reflect.Type, extra ...reflect.StructField) reflect.Type {
	fields := []reflect.StructField{{Name: "Model", Type: t, Anonymous: true}}
	if s.join != nil {
		for i, f := range s.join.fields {
			fields = append(fields, reflect.StructField{Name: "LaravelJoin" + strconv.Itoa(i), Type: f.typ, Tag: reflect.StructTag(`db:"laravel_join_` + strconv.Itoa(i) + `"`)})
		}
	}

	return reflect.StructOf(append(fields, extra...))
}

// fromRow returns the model that row, a value of a rowType, holds, with its
// join row filled in.
func (s *schema) fromRow(row reflect.Value) reflect.Value {
	m := row.Field(0)
	if s.join != nil {
		join := m.FieldByIndex(s.join.index)
		for i, f := range s.join.fields {
			f.Value(join).Set(row.Field(1 + i))
		}
	}

	return m
}

// lookup returns the model's field for column, and false when it has
// none.
func (s *schema) lookup(column string) (field, bool) {
	i := slices.IndexFunc(s.fields, func(f field) bool { return f.Column == column })
	if i < 0 {
		return field{}, false
	}

	return s.fields[i], true
}

// field returns the model's field for column. It panics when column isn't
// one of the model's, naming the columns it has. Column names are part of
// the program, so a typo is a bug that the first test to run the query
// finds.
func (s *schema) field(column string) field {
	if f, ok := s.lookup(column); ok {
		return f
	}

	columns := make([]string, len(s.fields))
	for i, f := range s.fields {
		columns[i] = f.Column
	}
	panic(fmt.Sprintf("model: %s has no column %q: its columns are %s", s.name, column, strings.Join(columns, ", ")))
}

// column checks a column a read names and qualifies it with the table, so
// it stays unambiguous after a join. A column of another table, such as
// users.name, is left as it is. A JSON path, as in options->language, is
// checked by its column.
func (s *schema) column(column string) string {
	column, path, json := strings.Cut(column, "->")
	if json {
		path = "->" + path
	}
	table, name, qualified := strings.Cut(strings.TrimSpace(column), ".")
	if !qualified {
		name = table
	} else if table != s.table {
		return column + path
	}
	s.field(name)

	return s.table + "." + name + path
}

// jsonColumn returns the column that a write names: the JSON column of a
// path to one of its keys, as in options->theme, or column itself.
func jsonColumn(column string) string {
	column, _, _ = strings.Cut(column, "->")

	return column
}

// parse converts text from a URL to a value of type t, as a column's field
// holds it. It reports false when the text doesn't parse.
func parse(t reflect.Type, key string) (any, bool) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	ptr := reflect.New(t)
	if text, ok := ptr.Interface().(encoding.TextUnmarshaler); ok {
		err := text.UnmarshalText([]byte(key))
		return ptr.Elem().Interface(), err == nil
	}

	v := ptr.Elem()
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(key, 10, v.Type().Bits())
		v.SetInt(n)
		return v.Interface(), err == nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(key, 10, v.Type().Bits())
		v.SetUint(n)
		return v.Interface(), err == nil
	case reflect.String:
		v.SetString(key)
		return v.Interface(), true
	}

	return key, true
}

// keyOf returns the model's ID.
func (s *schema) keyOf(v reflect.Value) any {
	return s.key.Value(v).Interface()
}

// stampTime is the time a write stamps: now, in UTC, truncated to the
// database's time precision, so the model holds the time the row stores.
func stampTime(ctx context.Context) time.Time {
	return scope.Now(ctx).UTC().Truncate(db.From(ctx).TimePrecision())
}

// stamp sets a timestamp field to at. With onlyZero, it keeps a time the
// field already has, so an import can keep the original times.
func stamp(v reflect.Value, f *field, at time.Time, onlyZero bool) {
	if f == nil {
		return
	}
	target := f.Value(v)
	if onlyZero && !target.IsZero() {
		return
	}
	if f.typ == timeType {
		target.Set(reflect.ValueOf(at))
	} else {
		target.Set(reflect.ValueOf(&at))
	}
}

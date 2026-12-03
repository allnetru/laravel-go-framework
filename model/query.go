package model

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"strings"

	"go.laravel.com/db"
)

// Builder constructs and executes queries that return models of type T. Like
// [db.Query], every clause method returns a new Builder without mutating the
// receiver, so a query can be stored and reused safely.
//
// Column names passed to clauses are validated against T's struct fields; an
// unknown column panics with the list of valid columns. After a join, qualify
// columns from other tables with their table name (such as "users.name");
// unqualified names are checked against T.
//
// Queries run on the database connection carried by ctx, joining any active
// transaction, or on the connection T's [Connector] chooses. Call
// [Builder.On] to target a specific connection instead.
// Model queries select all columns of T's table by default; use
// [Builder.Select] to project columns for a subquery, or start with [db.Table]
// for grouped aggregates.
type Builder[T any] struct {
	schema *schema
	// conn is the connection from On, or nil for the connection of the
	// ctx that runs the query.
	conn *db.DB
	// parent binds ctx to the connection of the model whose relationship
	// the query reads, for a model without a Connector, or is nil.
	parent  func(ctx context.Context) (context.Context, error)
	query   *db.Query
	loading loading
	// unioned reports whether the query has a union, whose order names the
	// columns without the table.
	unioned bool
}

// Query starts a new [Builder] for model type T:
//
//	posts, err := model.Query[Post]().Where("votes", ">", 100).Get(ctx)
//
// Query panics if T is not a struct with an ID field, or if T is a join-row
// wrapper type (read those through [Related] or [Builder.With] instead).
func Query[T any]() *Builder[T] {
	b := query[T]()
	if b.schema.join != nil {
		panic(fmt.Sprintf("model: %s holds a %s with its join row, so it's read through the relationship that joins them, with model.Related[%[1]s] or With", reflect.TypeFor[T](), b.schema.name))
	}

	return b
}

// query starts a query on T's table, which may be an element type's.
func query[T any]() *Builder[T] {
	s := schemaOf[T]()

	return &Builder[T]{schema: s, query: db.Table(s.table).Select(s.table + ".*")}
}

// On returns a copy of the builder that runs its query and loads eager
// relationships on conn instead of the connection carried by ctx or chosen
// by T's [Connector]. Relationships whose models implement Connector still
// load on the connections those choose.
func (b *Builder[T]) On(conn *db.DB) *Builder[T] {
	c := *b
	c.conn = conn

	return &c
}

// context returns the context the builder's queries run with: ctx, on the
// connection from On when it has one, or else on the one T's Connector
// chooses, or else on the connection of the model whose relationship the
// query reads.
func (b *Builder[T]) context(ctx context.Context) (context.Context, error) {
	switch {
	case b.conn != nil:
		return b.conn.Context(ctx), nil
	case b.parent != nil && !b.schema.connector:
		return b.parent(ctx)
	}

	return b.schema.connect(ctx, reflect.Value{})
}

func (b *Builder[T]) with(q *db.Query) *Builder[T] {
	c := *b
	c.query = q

	return &c
}

// Where adds a WHERE condition, such as Where("votes", ">", 100), as
// [db.Query.Where] does. For a field tagged db:",embed", Where compares every
// column the embedded struct spans with "=" (for example, Where("total", "=",
// price) matches both total_amount and total_currency).
func (b *Builder[T]) Where(column, operator string, value any) *Builder[T] {
	if e, ok := b.schema.embedded(column); ok {
		return b.with(b.query.WhereGroup(e.equals(b.schema, operator, value)))
	}

	return b.with(b.query.Where(b.schema.column(column), operator, value))
}

// OrWhere adds a WHERE condition joined to preceding conditions with OR.
func (b *Builder[T]) OrWhere(column, operator string, value any) *Builder[T] {
	if e, ok := b.schema.embedded(column); ok {
		return b.with(b.query.OrWhereGroup(e.equals(b.schema, operator, value)))
	}

	return b.with(b.query.OrWhere(b.schema.column(column), operator, value))
}

// WhereEq adds an AND equality condition (column = value), as in [Builder.Where].
func (b *Builder[T]) WhereEq(column string, value any) *Builder[T] {
	return b.Where(column, "=", value)
}

// WhereNe adds an AND inequality condition (column != value), as in [Builder.Where].
func (b *Builder[T]) WhereNe(column string, value any) *Builder[T] {
	return b.Where(column, "!=", value)
}

// WhereGt adds an AND greater-than condition (column > value), as in [Builder.Where].
func (b *Builder[T]) WhereGt(column string, value any) *Builder[T] {
	return b.Where(column, ">", value)
}

// WhereGe adds an AND greater-than-or-equal condition (column >= value), as in
// [Builder.Where].
func (b *Builder[T]) WhereGe(column string, value any) *Builder[T] {
	return b.Where(column, ">=", value)
}

// WhereLt adds an AND less-than condition (column < value), as in [Builder.Where].
func (b *Builder[T]) WhereLt(column string, value any) *Builder[T] {
	return b.Where(column, "<", value)
}

// WhereLe adds an AND less-than-or-equal condition (column <= value), as in
// [Builder.Where].
func (b *Builder[T]) WhereLe(column string, value any) *Builder[T] {
	return b.Where(column, "<=", value)
}

// OrWhereEq adds an OR equality condition (column = value), as in [Builder.OrWhere].
func (b *Builder[T]) OrWhereEq(column string, value any) *Builder[T] {
	return b.OrWhere(column, "=", value)
}

// OrWhereNe adds an OR inequality condition (column != value), as in [Builder.OrWhere].
func (b *Builder[T]) OrWhereNe(column string, value any) *Builder[T] {
	return b.OrWhere(column, "!=", value)
}

// OrWhereGt adds an OR greater-than condition (column > value), as in [Builder.OrWhere].
func (b *Builder[T]) OrWhereGt(column string, value any) *Builder[T] {
	return b.OrWhere(column, ">", value)
}

// OrWhereGe adds an OR greater-than-or-equal condition (column >= value), as in
// [Builder.OrWhere].
func (b *Builder[T]) OrWhereGe(column string, value any) *Builder[T] {
	return b.OrWhere(column, ">=", value)
}

// OrWhereLt adds an OR less-than condition (column < value), as in [Builder.OrWhere].
func (b *Builder[T]) OrWhereLt(column string, value any) *Builder[T] {
	return b.OrWhere(column, "<", value)
}

// OrWhereLe adds an OR less-than-or-equal condition (column <= value), as in
// [Builder.OrWhere].
func (b *Builder[T]) OrWhereLe(column string, value any) *Builder[T] {
	return b.OrWhere(column, "<=", value)
}

// WhereGroup wraps the conditions built by group in parentheses and joins them
// with AND.
func (b *Builder[T]) WhereGroup(group func(*Builder[T]) *Builder[T]) *Builder[T] {
	return b.with(b.query.WhereGroup(b.inner(group)))
}

// OrWhereGroup wraps the conditions built by group in parentheses and joins
// them with OR.
func (b *Builder[T]) OrWhereGroup(group func(*Builder[T]) *Builder[T]) *Builder[T] {
	return b.with(b.query.OrWhereGroup(b.inner(group)))
}

func (b *Builder[T]) inner(group func(*Builder[T]) *Builder[T]) func(*db.Query) *db.Query {
	return func(q *db.Query) *db.Query {
		return group(b.with(q)).query
	}
}

// WhereIn constrains column to match any element of values (a slice or a
// [*db.Query] subquery). An empty slice matches no rows.
func (b *Builder[T]) WhereIn(column string, values any) *Builder[T] {
	return b.with(b.query.WhereIn(b.schema.column(column), values))
}

// WhereNotIn constrains column to exclude all elements of values (a slice or a
// [*db.Query] subquery).
func (b *Builder[T]) WhereNotIn(column string, values any) *Builder[T] {
	return b.with(b.query.WhereNotIn(b.schema.column(column), values))
}

// WhereNull constrains column to NULL values.
func (b *Builder[T]) WhereNull(column string) *Builder[T] {
	return b.with(b.query.WhereNull(b.schema.column(column)))
}

// WhereNotNull constrains column to non-NULL values.
func (b *Builder[T]) WhereNotNull(column string) *Builder[T] {
	return b.with(b.query.WhereNotNull(b.schema.column(column)))
}

// WhereBetween constrains column to values in the inclusive range [low, high].
func (b *Builder[T]) WhereBetween(column string, low, high any) *Builder[T] {
	return b.with(b.query.WhereBetween(b.schema.column(column), low, high))
}

// WhereColumn compares two columns directly, such as
// WhereColumn("updated_at", ">", "created_at").
func (b *Builder[T]) WhereColumn(first, operator, second string) *Builder[T] {
	return b.with(b.query.WhereColumn(b.schema.column(first), operator, b.schema.column(second)))
}

// WhereDate compares the date portion of a date or timestamp column, such as
// WhereDate("created_at", "=", "2026-10-31"), as described by
// [db.Query.WhereDate].
func (b *Builder[T]) WhereDate(column, operator string, value any) *Builder[T] {
	return b.with(b.query.WhereDate(b.schema.column(column), operator, value))
}

// WhereTime compares the time-of-day portion of a date or timestamp column,
// such as WhereTime("created_at", ">=", "17:00:00").
func (b *Builder[T]) WhereTime(column, operator string, value any) *Builder[T] {
	return b.with(b.query.WhereTime(b.schema.column(column), operator, value))
}

// WhereYear compares the year of a date or timestamp column.
func (b *Builder[T]) WhereYear(column, operator string, year int) *Builder[T] {
	return b.with(b.query.WhereYear(b.schema.column(column), operator, year))
}

// WhereMonth compares the month of a date or timestamp column (1 for January
// through 12 for December).
func (b *Builder[T]) WhereMonth(column, operator string, month int) *Builder[T] {
	return b.with(b.query.WhereMonth(b.schema.column(column), operator, month))
}

// WhereDay compares the day of the month (1 through 31) of a date or timestamp
// column.
func (b *Builder[T]) WhereDay(column, operator string, day int) *Builder[T] {
	return b.with(b.query.WhereDay(b.schema.column(column), operator, day))
}

// WhereJSONContains constrains a JSON column or path to documents that contain
// value, as described by [db.Query.WhereJSONContains]:
//
//	model.Query[User]().WhereJSONContains("options->languages", "en")
func (b *Builder[T]) WhereJSONContains(column string, value any) *Builder[T] {
	return b.with(b.query.WhereJSONContains(b.schema.column(column), value))
}

// WhereJSONDoesntContain constrains a JSON column or path to documents that do
// not contain value.
func (b *Builder[T]) WhereJSONDoesntContain(column string, value any) *Builder[T] {
	return b.with(b.query.WhereJSONDoesntContain(b.schema.column(column), value))
}

// WhereJSONLength constrains the length of the JSON array at column or path,
// such as WhereJSONLength("options->languages", ">", 1).
func (b *Builder[T]) WhereJSONLength(column, operator string, length int) *Builder[T] {
	return b.with(b.query.WhereJSONLength(b.schema.column(column), operator, length))
}

// WhereFullText filters models using full-text search across search.Columns,
// as described by [db.Query.WhereFullText].
func (b *Builder[T]) WhereFullText(search db.FullText) *Builder[T] {
	return b.with(b.query.WhereFullText(b.schema.search(search)))
}

// OrderByRelevance sorts matching models by full-text search relevance, best
// match first.
func (b *Builder[T]) OrderByRelevance(search db.FullText) *Builder[T] {
	return b.with(b.query.OrderByRelevance(b.schema.search(search)))
}

// search checks the columns of a full-text search and qualifies them with
// the table.
func (s *schema) search(search db.FullText) db.FullText {
	columns := make([]string, len(search.Columns))
	for i, column := range search.Columns {
		columns[i] = s.column(column)
	}
	search.Columns = columns

	return search
}

// WhereVectorSimilarTo filters models whose vector column has a cosine
// similarity of at least minSimilarity to embedding and orders them most
// similar first, as described by [db.Query.WhereVectorSimilarTo].
func (b *Builder[T]) WhereVectorSimilarTo(column string, embedding db.Vector, minSimilarity float64) *Builder[T] {
	return b.with(b.query.WhereVectorSimilarTo(b.schema.column(column), embedding, minSimilarity))
}

// OrderByVectorDistance sorts models by cosine distance from embedding,
// nearest first.
func (b *Builder[T]) OrderByVectorDistance(column string, embedding db.Vector) *Builder[T] {
	return b.with(b.query.OrderByVectorDistance(b.schema.column(column), embedding))
}

// WhereRaw adds a raw SQL WHERE condition joined with AND. Column names inside
// sql are not checked against T.
func (b *Builder[T]) WhereRaw(sql string, args ...any) *Builder[T] {
	return b.with(b.query.WhereRaw(sql, args...))
}

// OrWhereRaw adds a raw SQL WHERE condition joined with OR. Column names
// inside sql are not checked against T.
func (b *Builder[T]) OrWhereRaw(sql string, args ...any) *Builder[T] {
	return b.with(b.query.OrWhereRaw(sql, args...))
}

// Join adds an INNER JOIN to table, such as
// Join("users", "users.id", "=", "user_id").
func (b *Builder[T]) Join(table, first, operator, second string) *Builder[T] {
	return b.with(b.query.Join(table, b.schema.column(first), operator, b.schema.column(second)))
}

// LeftJoin adds a LEFT JOIN to table.
func (b *Builder[T]) LeftJoin(table, first, operator, second string) *Builder[T] {
	return b.with(b.query.LeftJoin(table, b.schema.column(first), operator, b.schema.column(second)))
}

// Distinct returns each matching model at most once, which is useful when a
// join matches the same model row multiple times.
func (b *Builder[T]) Distinct() *Builder[T] {
	return b.with(b.query.Distinct())
}

// GroupBy groups rows by columns, typically paired with [Builder.Having] or
// [Builder.HavingRaw] when filtering on joined rows:
//
//	model.Query[Post]().
//		Join("comments", "comments.post_id", "=", "id").
//		GroupBy("id").
//		HavingRaw("count(*) > ?", 10)
func (b *Builder[T]) GroupBy(columns ...string) *Builder[T] {
	checked := make([]string, len(columns))
	for i, column := range columns {
		checked[i] = b.schema.column(column)
	}

	return b.with(b.query.GroupBy(checked...))
}

// HavingRaw adds a raw SQL HAVING condition on grouped rows. Column names
// inside sql are not checked against T.
func (b *Builder[T]) HavingRaw(sql string, args ...any) *Builder[T] {
	return b.with(b.query.HavingRaw(sql, args...))
}

// Union combines this query with other and removes duplicate rows, as
// described by [db.Query.Union]. Ordering, limit, and offset apply to the
// combined result, so chain them after Union:
//
//	model.Query[Post]().Where("votes", ">", 100).Union(model.Query[Post]().Where("featured", "=", true)).Latest("id")
//
// Because UNION compares full rows, PostgreSQL requires jsonb rather than json
// columns on models used with Union.
func (b *Builder[T]) Union(other *Builder[T]) *Builder[T] {
	c := b.with(b.query.Union(other.query))
	c.unioned = true

	return c
}

// UnionAll combines this query with other while keeping duplicate rows.
func (b *Builder[T]) UnionAll(other *Builder[T]) *Builder[T] {
	c := b.with(b.query.UnionAll(other.query))
	c.unioned = true

	return c
}

// OrderBy sorts models by column in ascending order. Additional OrderBy calls
// break ties in earlier sort columns.
func (b *Builder[T]) OrderBy(column string) *Builder[T] {
	return b.with(b.query.OrderBy(b.orderColumn(column)))
}

// OrderByDesc sorts models by column in descending order.
func (b *Builder[T]) OrderByDesc(column string) *Builder[T] {
	return b.with(b.query.OrderByDesc(b.orderColumn(column)))
}

// OrderBySub sorts models in ascending order by a scalar subquery returning
// one column of one row, such as each user's most recent login:
//
//	lastLogin := db.Table("logins").SelectRaw("max(created_at)").WhereColumn("logins.user_id", "=", "users.id")
//	users, err := model.Query[User]().OrderBySub(lastLogin).Get(ctx)
func (b *Builder[T]) OrderBySub(sub *db.Query) *Builder[T] {
	return b.with(b.query.OrderBySub(sub))
}

// OrderBySubDesc sorts models in descending order by a scalar subquery.
func (b *Builder[T]) OrderBySubDesc(sub *db.Query) *Builder[T] {
	return b.with(b.query.OrderBySubDesc(sub))
}

// orderColumn checks a column an order names, and qualifies it with the
// table unless the query has a union, whose order applies to the rows of
// every query in it.
func (b *Builder[T]) orderColumn(column string) string {
	qualified := b.schema.column(column)
	if !b.unioned {
		return qualified
	}

	return strings.TrimPrefix(qualified, b.schema.table+".")
}

// OrderByRaw sorts models by a raw SQL ORDER BY expression.
func (b *Builder[T]) OrderByRaw(sql string, args ...any) *Builder[T] {
	return b.with(b.query.OrderByRaw(sql, args...))
}

// Latest sorts models by column in descending order (newest first).
func (b *Builder[T]) Latest(column string) *Builder[T] {
	return b.OrderByDesc(column)
}

// Oldest sorts models by column in ascending order (oldest first).
func (b *Builder[T]) Oldest(column string) *Builder[T] {
	return b.OrderBy(column)
}

// Limit restricts the query to at most n models.
func (b *Builder[T]) Limit(n int) *Builder[T] {
	return b.with(b.query.Limit(n))
}

// Offset skips the first n matching models.
func (b *Builder[T]) Offset(n int) *Builder[T] {
	return b.with(b.query.Offset(n))
}

// LimitPer applies [Builder.Limit] and [Builder.Offset] independently within
// each partition of column, as described by [db.Query.LimitPer]. For example,
// this fetches each user's three newest posts:
//
//	model.Query[Post]().WhereIn("user_id", ids).Latest("id").Limit(3).LimitPer("user_id")
func (b *Builder[T]) LimitPer(column string) *Builder[T] {
	return b.with(b.query.LimitPer(b.schema.column(column)))
}

// LockForUpdate acquires an exclusive row lock (FOR UPDATE) on selected rows
// until the current transaction ends, as described by [db.Query.LockForUpdate].
func (b *Builder[T]) LockForUpdate() *Builder[T] {
	return b.with(b.query.LockForUpdate())
}

// SharedLock acquires a shared row lock on selected rows until the current
// transaction ends, preventing concurrent updates.
func (b *Builder[T]) SharedLock() *Builder[T] {
	return b.with(b.query.SharedLock())
}

// SkipLocked skips rows already locked by another transaction (SKIP LOCKED),
// allowing concurrent workers to claim distinct models.
func (b *Builder[T]) SkipLocked() *Builder[T] {
	return b.with(b.query.SkipLocked())
}

// NoWait causes the query to fail immediately if another transaction already
// holds a lock on a matching row (NOWAIT).
func (b *Builder[T]) NoWait() *Builder[T] {
	return b.with(b.query.NoWait())
}

// When applies fn to the builder if condition is true, and returns b unchanged
// otherwise. Use it for conditional filters based on user input.
func (b *Builder[T]) When(condition bool, fn func(*Builder[T]) *Builder[T]) *Builder[T] {
	if !condition {
		return b
	}

	return fn(b)
}

// Scope applies a reusable query function to the builder and wraps any WHERE
// conditions it adds in parentheses so an OrWhere inside the scope cannot
// widen outer conditions:
//
//	func Popular(q *model.Builder[Post]) *model.Builder[Post] {
//		return q.Where("votes", ">", 100).WhereNotNull("published_at")
//	}
//
//	posts, err := model.Query[Post]().Scope(Popular).Get(ctx)
func (b *Builder[T]) Scope(scope func(*Builder[T]) *Builder[T]) *Builder[T] {
	var scoped *Builder[T]
	q := b.query.Scope(func(q *db.Query) *db.Query {
		scoped = scope(b.with(q))
		return scoped.query
	})

	return scoped.with(q)
}

// Select converts the builder into a [*db.Query] projecting only columns,
// suitable for use as a subquery in another query:
//
//	banned := model.Query[User]().Where("banned", "=", true).Select("id")
//	posts, err := model.Query[Post]().WhereIn("user_id", banned).Get(ctx)
//
// Column names are validated against T's struct fields.
func (b *Builder[T]) Select(columns ...string) *db.Query {
	qualified := make([]string, len(columns))
	for i, column := range columns {
		qualified[i] = b.schema.column(column)
	}
	if !b.unioned {
		return b.query.Reselect(qualified...)
	}

	// Each query of a union reads every column, so the columns come from
	// the union's rows, which name them without the table.
	for i, column := range qualified {
		qualified[i] = strings.TrimPrefix(column, b.schema.table+".")
	}

	return db.TableSub(b.query, "laravel_union").Select(qualified...)
}

// ToSQL returns the generated SQL SELECT statement and its bound arguments for
// the connection carried by ctx.
func (b *Builder[T]) ToSQL(ctx context.Context) (string, []any, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return "", nil, err
	}

	return b.query.ToSQL(ctx)
}

// Get executes the query and returns all matching models along with any
// relationships requested via [Builder.With]. When no rows match, Get returns
// an empty non-nil slice so JSON encoding produces [].
func (b *Builder[T]) Get(ctx context.Context) ([]T, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return []T{}, err
	}
	models, err := b.get(ctx, b.query)
	if err != nil {
		return models, err
	}

	return models, b.loadAll(ctx, models)
}

// get reads q's rows as models, without loading relationships. The rows of
// an element type scan with their join rows.
func (b *Builder[T]) get(ctx context.Context, q *db.Query) ([]T, error) {
	if b.schema.join == nil {
		return q.Get[T](ctx)
	}

	models := []T{}
	rows := reflect.New(reflect.SliceOf(b.schema.rowType(reflect.TypeFor[T]()))).Elem()
	if err := q.GetInto(ctx, rows.Addr().Interface()); err != nil {
		return models, err
	}
	for i := range rows.Len() {
		models = append(models, b.schema.fromRow(rows.Index(i)).Interface().(T))
	}

	return models, nil
}

// First executes the query and returns the first matching model. If no row
// matches, First returns [*db.NotFoundError], which maps to HTTP 404.
func (b *Builder[T]) First(ctx context.Context) (T, error) {
	return b.one(ctx, 1)
}

// Find returns the model whose primary key equals key. String keys are parsed
// into the ID field's Go type (so route parameters work directly), and
// unparseable strings return [*db.NotFoundError]. Non-string keys are bound
// directly.
func (b *Builder[T]) Find(ctx context.Context, key any) (T, error) {
	if text, ok := key.(string); ok {
		return b.findBy(ctx, b.schema.key, text)
	}

	return b.Where(b.schema.key.Column, "=", key).First(ctx)
}

// FindMany returns the models whose primary keys match keys, skipping any
// missing keys:
//
//	posts, err := model.Query[Post]().FindMany(ctx, form.PostIDs)
func (b *Builder[T]) FindMany(ctx context.Context, keys any) ([]T, error) {
	return b.WhereIn(b.schema.key.Column, keys).Get(ctx)
}

// Sole returns the single matching model. It returns [*db.NotFoundError] if no
// row matches, or [*db.MultipleRowsError] if more than one row matches.
func (b *Builder[T]) Sole(ctx context.Context) (T, error) {
	return b.one(ctx, 2)
}

// one reads up to limit models, and returns the one that matched, with its
// relationships loaded. No match is a [*db.NotFoundError], and more than
// one is a [*db.MultipleRowsError].
func (b *Builder[T]) one(ctx context.Context, limit int) (T, error) {
	var m T
	ctx, err := b.context(ctx)
	if err != nil {
		return m, err
	}
	models, err := b.get(ctx, b.query.Limit(limit))
	switch {
	case err != nil:
		return m, err
	case len(models) == 0:
		return m, &db.NotFoundError{Table: b.schema.table}
	case len(models) > 1:
		return m, &db.MultipleRowsError{Table: b.schema.table}
	}
	m = models[0]

	return m, b.load(ctx, []reflect.Value{reflect.ValueOf(&m).Elem()})
}

// Count returns the number of matching models.
func (b *Builder[T]) Count(ctx context.Context) (int, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.query.Count(ctx)
}

// Exists reports whether at least one model matches the query.
func (b *Builder[T]) Exists(ctx context.Context) (bool, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return false, err
	}

	return b.query.Exists(ctx)
}

// CountDistinct returns the number of distinct non-NULL values in column
// across matching models.
func (b *Builder[T]) CountDistinct(ctx context.Context, column string) (int, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.query.CountDistinct(ctx, b.schema.column(column))
}

// Sum returns the sum of column across matching models as V, returning 0 when
// no rows match:
//
//	votes, err := model.Query[Post]().Where("user_id", "=", user.ID).Sum[int64](ctx, "votes")
func (b *Builder[T]) Sum[V any](ctx context.Context, column string) (V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		var zero V
		return zero, err
	}

	return b.query.Sum[V](ctx, b.schema.column(column))
}

// Avg returns the average of column across matching models as V. Use a pointer
// type such as *float64 when the query may match zero rows, in which case Avg
// returns nil.
func (b *Builder[T]) Avg[V any](ctx context.Context, column string) (V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		var zero V
		return zero, err
	}

	return b.query.Avg[V](ctx, b.schema.column(column))
}

// Min returns the smallest value of column across matching models as V. Use a
// pointer type when the query may match zero rows, in which case Min returns
// nil.
func (b *Builder[T]) Min[V any](ctx context.Context, column string) (V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		var zero V
		return zero, err
	}

	return b.query.Min[V](ctx, b.schema.column(column))
}

// Max returns the largest value of column across matching models as V. Use a
// pointer type when the query may match zero rows, in which case Max returns
// nil.
func (b *Builder[T]) Max[V any](ctx context.Context, column string) (V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		var zero V
		return zero, err
	}

	return b.query.Max[V](ctx, b.schema.column(column))
}

// Value returns a single column from the first matching model as V without
// scanning the entire struct. If no row matches, Value returns
// [*db.NotFoundError]:
//
//	title, err := model.Query[Post]().Latest("votes").Value[string](ctx, "title")
func (b *Builder[T]) Value[V any](ctx context.Context, column string) (V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		var zero V
		return zero, err
	}

	return b.query.Value[V](ctx, b.schema.column(column))
}

// Pluck returns a slice containing the value of column from every matching
// model:
//
//	titles, err := model.Query[Post]().OrderBy("title").Pluck[string](ctx, "title")
func (b *Builder[T]) Pluck[V any](ctx context.Context, column string) ([]V, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return nil, err
	}

	return b.query.Pluck[V](ctx, b.schema.column(column))
}

// Chunk iterates over matching models in offset-paginated batches of size,
// loading any relationships requested via [Builder.With] for each batch. Rows
// tied in the query's ORDER BY are ordered by ID for deterministic pages, and
// the query's own limit and offset still apply.
//
// Because Chunk uses OFFSET, modifying or deleting matching rows during
// iteration can skip records; use [Builder.ChunkByID] when mutating rows in
// the loop.
func (b *Builder[T]) Chunk(ctx context.Context, size int) iter.Seq2[[]T, error] {
	ctx, err := b.context(ctx)
	if err != nil {
		return failed[[]T](err)
	}
	ordered := b.OrderBy(b.schema.key.Column)

	return ordered.loaded(ctx, ordered.query.ChunkFunc(ctx, size, ordered.get))
}

// ChunkByID iterates over matching models in batches of size ordered by
// ascending primary key, as described by [db.Query.ChunkByID], loading any
// relationships requested via [Builder.With] for each batch. Unlike
// [Builder.Chunk], ChunkByID is safe when the loop updates or deletes the
// matched rows.
func (b *Builder[T]) ChunkByID(ctx context.Context, size int) iter.Seq2[[]T, error] {
	ctx, err := b.context(ctx)
	if err != nil {
		return failed[[]T](err)
	}

	return b.loaded(ctx, b.query.ChunkByIDFunc(ctx, size, b.schema.key.Column, b.get))
}

// LazyByID iterates over matching models one by one, fetching batches of size
// ordered by ascending primary key like [Builder.ChunkByID].
func (b *Builder[T]) LazyByID(ctx context.Context, size int) iter.Seq2[T, error] {
	return oneByOne(b.ChunkByID(ctx, size))
}

// loaded yields each page of pages with the relationships that With names
// loaded into it.
func (b *Builder[T]) loaded(ctx context.Context, pages iter.Seq2[[]T, error]) iter.Seq2[[]T, error] {
	return func(yield func([]T, error) bool) {
		for models, err := range pages {
			if err == nil {
				err = b.loadAll(ctx, models)
			}
			if !yield(models, err) || err != nil {
				return
			}
		}
	}
}

// failed yields err and nothing else, for a read that can't start.
func failed[V any](err error) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		var zero V
		yield(zero, err)
	}
}

// oneByOne yields the models of each page of pages, one at a time.
func oneByOne[T any](pages iter.Seq2[[]T, error]) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for models, err := range pages {
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			for _, m := range models {
				if !yield(m, nil) {
					return
				}
			}
		}
	}
}

// Update updates values on every matching row directly in the database without
// loading models, running hooks, or dispatching events, and returns the number
// of affected rows. If T has an UpdatedAt field and values does not include
// updated_at, Update sets updated_at automatically.
func (b *Builder[T]) Update(ctx context.Context, values db.Values) (int64, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.update(ctx, values)
}

// update runs Update on ctx, which is bound to the builder's connection.
func (b *Builder[T]) update(ctx context.Context, values db.Values) (int64, error) {
	values = resolveValues(values)
	if len(values) == 0 {
		return 0, nil
	}
	values, err := b.schema.encrypting(b.schema.touched(ctx, values))
	if err != nil {
		return 0, err
	}

	return b.query.Update(ctx, values)
}

// Increment atomically adds by to column on every matching row directly in the
// database and returns the number of affected rows:
//
//	model.Query[Post]().Where("user_id", "=", user.ID).Increment(ctx, "votes", 1)
//
// Like [Builder.Update], Increment updates updated_at automatically when T has
// an UpdatedAt field and does not run hooks or dispatch events.
func (b *Builder[T]) Increment(ctx context.Context, column string, by int64) (int64, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.update(ctx, db.Values{column: adding(ctx, column, by)})
}

// Decrement atomically subtracts by from column on every matching row directly
// in the database and returns the number of affected rows.
func (b *Builder[T]) Decrement(ctx context.Context, column string, by int64) (int64, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.update(ctx, db.Values{column: adding(ctx, column, -by)})
}

// Delete removes every matching row directly in the database without loading
// models, running hooks, or dispatching events, and returns the number of
// deleted rows.
func (b *Builder[T]) Delete(ctx context.Context) (int64, error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return 0, err
	}

	return b.query.Delete(ctx)
}

// touched checks the columns of values and returns them with updated_at
// set, when the model has it and values doesn't. An embedded value sets
// the columns it spans.
func (s *schema) touched(ctx context.Context, values db.Values) db.Values {
	values = s.expand(values)
	for column := range values {
		s.field(jsonColumn(column))
	}
	if s.updatedAt == nil {
		return values
	}
	if _, ok := values[s.updatedAt.Column]; ok {
		return values
	}

	touched := maps.Clone(values)
	touched[s.updatedAt.Column] = stampTime(ctx)

	return touched
}

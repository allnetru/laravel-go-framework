package model

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"go.laravel.com/db"
)

// Attach inserts join table rows linking m to the related records identified
// by keys (primary keys or persisted related models) on a belongs_to_many,
// morph_to_many, or morphed_by_many relationship:
//
//	err := model.Attach(ctx, &post, "tags", tag.ID)
//	err := model.Attach(ctx, &post, "tags", tag)
//
// Passing a key that is already attached inserts a duplicate row (or fails on
// a unique index). Use [Sync] to reconcile a full list, or [AttachWith] to set
// extra join table columns. If the relationship's join-row struct declares
// CreatedAt or UpdatedAt fields, Attach sets them automatically.
//
// Attach returns an error if m (or a passed model) has a zero ID, and panics
// if relation is not a join-table relationship.
func Attach[T, K any](ctx context.Context, m *T, relation string, keys ...K) error {
	ctx, join, err := joinOf(ctx, m, relation, "Attach")
	if err != nil {
		return err
	}
	resolved, err := join.resolveKeys(keys, "Attach")
	if err != nil {
		return err
	}

	return join.insert(ctx, resolved, nil)
}

// AttachWith inserts join table rows like [Attach] while setting additional
// join table columns for each related key from links:
//
//	err := model.AttachWith(ctx, &user, "roles", map[int64]db.Values{
//		admin.ID: {"level": "owner", "expires_at": expires},
//	})
func AttachWith[T any, K comparable](ctx context.Context, m *T, relation string, links map[K]db.Values) error {
	ctx, join, err := joinOf(ctx, m, relation, "AttachWith")
	if err != nil {
		return err
	}

	return join.insert(ctx, sortedKeys(links), func(key K) db.Values { return resolveValues(links[key]) })
}

// UpdateJoinRow updates extra columns on the join table row linking m to key
// (a primary key or persisted related model):
//
//	err := model.UpdateJoinRow(ctx, &user, "roles", admin.ID, db.Values{"level": "member"})
//
// If the join-row struct declares an UpdatedAt field and values does not set
// updated_at, UpdateJoinRow updates it automatically. If m is not linked to
// key, UpdateJoinRow makes no changes and returns nil.
func UpdateJoinRow[T, K any](ctx context.Context, m *T, relation string, key K, values db.Values) error {
	ctx, join, err := joinOf(ctx, m, relation, "UpdateJoinRow")
	if err != nil {
		return err
	}
	values = resolveValues(values)
	if len(values) == 0 {
		return nil
	}
	resolved, err := join.resolveKey(key, "UpdateJoinRow")
	if err != nil {
		return err
	}

	return join.update(ctx, resolved, values)
}

// Detach deletes the join table rows linking m to keys (primary keys or
// persisted related models) and returns the number of rows removed. To detach
// every linked record, call [Sync] with an empty slice.
func Detach[T, K any](ctx context.Context, m *T, relation string, keys ...K) (int64, error) {
	ctx, join, err := joinOf(ctx, m, relation, "Detach")
	if err != nil || len(keys) == 0 {
		return 0, err
	}
	resolved, err := join.resolveKeys(keys, "Detach")
	if err != nil {
		return 0, err
	}

	rows, err := join.held(ctx)
	if err != nil {
		return 0, err
	}

	return rows.WhereIn(join.relatedColumn, resolved).Delete(ctx)
}

// Changes reports which related keys were attached, detached, or updated by
// [Sync], [SyncWith], or [Toggle].
type Changes[K any] struct {
	// Attached holds the keys for which new join rows were inserted.
	Attached []K `json:"attached"`
	// Detached holds the keys whose existing join rows were deleted.
	Detached []K `json:"detached"`
	// Updated holds the keys whose existing join rows had columns updated.
	Updated []K `json:"updated"`
}

// Sync reconciles m's join-table relationship inside a transaction so it links
// to exactly keys, attaching missing keys and detaching any others:
//
//	changes, err := model.Sync(ctx, &post, "tags", form.TagIDs)
//
// Pass an empty slice to detach all linked records. Use [SyncWith] to set
// extra join table columns on attached and kept rows.
func Sync[T, K any](ctx context.Context, m *T, relation string, keys []K) (Changes[K], error) {
	return relink(ctx, m, relation, "Sync", syncing(keys, nil), nil)
}

// SyncWith reconciles m's join-table relationship like [Sync] while writing
// the extra join table columns in links on both newly attached rows and
// existing rows that remain linked:
//
//	changes, err := model.SyncWith(ctx, &user, "roles", map[int64]db.Values{
//		owner.ID:  {"level": "owner"},
//		member.ID: {"level": "member"},
//	})
func SyncWith[T any, K comparable](ctx context.Context, m *T, relation string, links map[K]db.Values) (Changes[K], error) {
	values := func(key K) db.Values { return resolveValues(links[key]) }

	return relink(ctx, m, relation, "SyncWith", syncing(sortedKeys(links), values), values)
}

// syncing returns the change that links exactly keys: it detaches the
// linked keys that aren't in keys, attaches the keys that aren't linked,
// and keeps the rest, which it updates when values gives them any.
func syncing[K any](keys []K, values func(K) db.Values) func(linked []K) Changes[K] {
	return func(linked []K) Changes[K] {
		changes := noChanges[K]()
		wanted, isLinked := keySet(keys), keySet(linked)
		for _, key := range linked {
			if !wanted[keyString(key)] {
				changes.Detached = append(changes.Detached, key)
			}
		}
		for _, key := range distinct(keys) {
			switch {
			case !isLinked[keyString(key)]:
				changes.Attached = append(changes.Attached, key)
			case values != nil && len(values(key)) > 0:
				changes.Updated = append(changes.Updated, key)
			}
		}

		return changes
	}
}

// Toggle flips the attachment state of each key in keys inside a transaction:
// currently attached keys are detached, and unattached keys are attached:
//
//	changes, err := model.Toggle(ctx, &post, "tags", []int64{tag.ID})
func Toggle[T, K any](ctx context.Context, m *T, relation string, keys []K) (Changes[K], error) {
	return relink(ctx, m, relation, "Toggle", func(linked []K) Changes[K] {
		changes := noChanges[K]()
		isLinked := keySet(linked)
		for _, key := range distinct(keys) {
			if isLinked[keyString(key)] {
				changes.Detached = append(changes.Detached, key)
			} else {
				changes.Attached = append(changes.Attached, key)
			}
		}

		return changes
	}, nil)
}

func noChanges[K any]() Changes[K] {
	return Changes[K]{Attached: []K{}, Detached: []K{}, Updated: []K{}}
}

// keySet returns the set of keys, by keyString.
func keySet[K any](keys []K) map[string]bool {
	set := make(map[string]bool, len(keys))
	for _, key := range keys {
		set[keyString(key)] = true
	}

	return set
}

// distinct returns keys without the repeats of an earlier key.
func distinct[K any](keys []K) []K {
	seen := map[string]bool{}

	return slices.DeleteFunc(slices.Clone(keys), func(key K) bool {
		repeated := seen[keyString(key)]
		seen[keyString(key)] = true
		return repeated
	})
}

// relink reads the keys the model links to, and attaches, detaches, and
// updates the keys that change returns for them, in a transaction. The
// rows it inserts and updates get each key's values.
func relink[T, K any](ctx context.Context, m *T, relation, operation string, change func(linked []K) Changes[K], values func(K) db.Values) (Changes[K], error) {
	ctx, join, err := joinOf(ctx, m, relation, operation)
	if err != nil {
		return noChanges[K](), err
	}

	var changes Changes[K]
	err = db.Transaction(ctx, func(ctx context.Context) error {
		rows, err := join.held(ctx)
		if err != nil {
			return err
		}
		linked, err := rows.OrderBy(join.relatedColumn).Pluck[K](ctx, join.relatedColumn)
		if err != nil {
			return err
		}
		changes = change(linked)

		if len(changes.Detached) > 0 {
			if _, err := rows.WhereIn(join.relatedColumn, changes.Detached).Delete(ctx); err != nil {
				return err
			}
		}
		if err := join.insert(ctx, changes.Attached, values); err != nil {
			return err
		}
		for _, key := range changes.Updated {
			if err := join.update(ctx, key, values(key)); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return noChanges[K](), err
	}

	return changes, nil
}

// A join is the join table of one model's belongs_to_many, morph_to_many,
// or morphed_by_many relationship.
type join struct {
	table, parentColumn, relatedColumn string
	// key is the model's key, which its join rows hold.
	key any
	// morphColumn is a polymorphic join table's type column, and morph the
	// morph name its rows hold, or empty.
	morphColumn, morph string
	// createdAt and updatedAt are the timestamp columns that the
	// relationship's join row declares, or empty.
	createdAt, updatedAt string
	// scoped is a query of the related models of a relationship with a
	// scope, whose join rows its writes may change, or nil.
	scoped *db.Query
	// relatedKey is the related table's key column.
	relatedKey string
	// related is the related model's schema, used to extract keys when callers
	// pass model structs or pointers directly.
	related *schema
}

// joinFor returns the join table of r, a belongs_to_many relationship of
// the parent model whose key is given. When r's element type holds a join
// row with CreatedAt or UpdatedAt fields, its writes set those columns.
func (r *relation) joinFor(parent, related *schema, key any) join {
	j := join{table: r.joinTable(parent, related), parentColumn: r.parentColumnFor(parent), relatedColumn: r.relatedColumnFor(related), key: key, related: related}
	j.morphColumn, j.morph = r.joinMorph(parent, related)
	if related.join == nil {
		return j
	}
	for _, f := range related.join.fields {
		if f.typ != timeType && f.typ != reflect.PointerTo(timeType) {
			continue
		}
		switch f.Column {
		case "created_at":
			j.createdAt = f.Column
		case "updated_at":
			j.updatedAt = f.Column
		}
	}

	return j
}

// resolveKey extracts the primary key if key is a value or pointer of the
// join's related model type, returning key unchanged otherwise.
func (j join) resolveKey(key any, operation string) (any, error) {
	if key == nil {
		return key, nil
	}
	v := reflect.ValueOf(key)
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return key, nil
		}
		v = v.Elem()
	}
	if v.Type() != j.related.model {
		return key, nil
	}
	ms := schemaFor(j.related.model)
	if err := ms.requireID(v, operation); err != nil {
		return nil, err
	}

	return ms.keyOf(v), nil
}

func (j join) resolveKeys[K any](keys []K, operation string) ([]any, error) {
	resolved := make([]any, len(keys))
	for i, key := range keys {
		k, err := j.resolveKey(key, operation)
		if err != nil {
			return nil, err
		}
		resolved[i] = k
	}

	return resolved, nil
}

// insert inserts a join row for each key, with the key's values when
// values isn't nil. Rows with the same columns share one statement.
func (j join) insert[K any](ctx context.Context, keys []K, values func(K) db.Values) error {
	var rows []db.Values
	at := stampTime(ctx)
	for _, key := range keys {
		row := db.Values{}
		if values != nil {
			maps.Copy(row, values(key))
		}
		row[j.parentColumn], row[j.relatedColumn] = j.key, key
		if j.morphColumn != "" {
			row[j.morphColumn] = j.morph
		}
		for _, column := range []string{j.createdAt, j.updatedAt} {
			if _, set := row[column]; column != "" && !set {
				row[column] = at
			}
		}
		if len(rows) > 0 && !sameColumns(rows[0], row) {
			if err := db.Table(j.table).Insert(ctx, rows...); err != nil {
				return err
			}
			rows = nil
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil
	}

	return db.Table(j.table).Insert(ctx, rows...)
}

// update sets values on the join row of key, and its updated_at unless
// values sets it.
func (j join) update(ctx context.Context, key any, values db.Values) error {
	if _, set := values[j.updatedAt]; j.updatedAt != "" && !set {
		values = maps.Clone(values)
		values[j.updatedAt] = stampTime(ctx)
	}
	rows, err := j.held(ctx)
	if err != nil {
		return err
	}
	_, err = rows.Where(j.relatedColumn, "=", key).Update(ctx, values)

	return err
}

// held starts a query of the join rows that the model's relationship
// holds: every join row of the model, or with a scope, the rows of the
// related models it keeps. MySQL can't write a table that a subquery of
// the write reads, so it reads their keys first.
func (j join) held(ctx context.Context) (*db.Query, error) {
	if j.scoped == nil {
		return j.rows(), nil
	}
	keys, err := j.scoped.Pluck[any](ctx, j.relatedKey)
	if err != nil {
		return nil, err
	}

	return j.rows().WhereIn(j.relatedColumn, keys), nil
}

// rows starts a query of the model's join rows.
func (j join) rows() *db.Query {
	q := db.Table(j.table).Where(j.parentColumn, "=", j.key)
	if j.morphColumn != "" {
		q = q.Where(j.morphColumn, "=", j.morph)
	}

	return q
}

func sameColumns(a, b db.Values) bool {
	if len(a) != len(b) {
		return false
	}
	for column := range a {
		if _, ok := b[column]; !ok {
			return false
		}
	}

	return true
}

// sortedKeys returns the map's keys in order: numbers by value, and other
// keys by their text, so the rows and Changes come out the same each time.
func sortedKeys[K comparable](links map[K]db.Values) []K {
	keys := slices.Collect(maps.Keys(links))
	slices.SortFunc(keys, func(a, b K) int {
		va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
		switch {
		case va.CanInt() && vb.CanInt():
			return cmp.Compare(va.Int(), vb.Int())
		case va.CanUint() && vb.CanUint():
			return cmp.Compare(va.Uint(), vb.Uint())
		}

		return cmp.Compare(keyString(a), keyString(b))
	})

	return keys
}

// joinOf returns the join table of m's relationship, and ctx bound to the
// relationship's connection. It panics when the relationship has no join
// table, and returns an error when m has no ID yet.
func joinOf[T any](ctx context.Context, m *T, relation, operation string) (context.Context, join, error) {
	s := schemaOf[T]()
	r := s.relation(relation)
	if !r.kind.joined() {
		panic(fmt.Sprintf("model: %s writes a join table, but %s's %s is a %s relationship, not belongs_to_many, morph_to_many, or morphed_by_many", operation, s.name, relation, r.kind))
	}
	v := reflect.ValueOf(m).Elem()
	if err := s.requireID(v, operation); err != nil {
		return ctx, join{}, err
	}

	related := schemaFor(r.related)
	ctx, err := s.connectRelated(ctx, v, related)
	if err != nil {
		return ctx, join{}, err
	}
	j := r.joinFor(s, related, s.keyOf(v))
	if r.scope != "" {
		j.scoped = r.rows(s, related, nil).Where(r.keys(s, related).remote, "=", j.key)
		j.relatedKey = related.table + "." + related.key.Column
	}

	return ctx, j, nil
}

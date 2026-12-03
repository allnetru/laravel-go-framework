package model

import (
	"context"
	"fmt"
	"reflect"

	"go.laravel.com/db"
)

// Connector is implemented by models whose rows live on a database
// connection of their own rather than on the one the context carries, such
// as users kept in a database that several applications share:
//
//	func (User) Connection(ctx context.Context) (*db.DB, error) {
//		return db.From(db.Connection(ctx, "users")), nil
//	}
//
// Every function in this package that reads or writes a model's rows asks
// its Connector for the connection, unless [Builder.On] names one. Queries
// ask T's zero value, while functions given a model, such as [Create],
// [Update], and [Delete], ask that model, so a row may choose its database by
// its own columns. Functions given several models, such as [CreateMany],
// ask each of them and fail unless they choose the same connection. The
// queries of a relationship, and the join rows that [Attach] and [Sync]
// write, run on the related model's connection when it implements
// Connector, and on the parent model's otherwise.
//
// A connection that ctx's transaction started on joins that transaction, as
// [db.DB.Within] does, and any other connection runs outside of it. The
// model's hooks, its writes' transactions, and its events' listeners
// receive ctx bound to the connection, just as they would from
// db.Connection. Connection may return nil to keep the model on ctx's
// connection, and an error it returns fails the call that asked for it.
type Connector interface {
	Connection(ctx context.Context) (*db.DB, error)
}

var connectorType = reflect.TypeFor[Connector]()

// connect returns ctx bound to the connection that the model v holds
// chooses with its Connector, or that the zero value of s's model chooses
// when v is the zero Value. It returns ctx itself when the model has no
// Connector or its Connector returns nil.
func (s *schema) connect(ctx context.Context, v reflect.Value) (context.Context, error) {
	if !s.connector {
		return ctx, nil
	}
	if !v.IsValid() {
		v = reflect.New(s.model).Elem()
	}
	conn, err := v.Addr().Interface().(Connector).Connection(ctx)
	if err != nil || conn == nil {
		return ctx, err
	}

	return conn.Within(ctx).Context(ctx), nil
}

// connectAll returns ctx bound to the connection that every model in
// models chooses. It fails when they choose different connections, since
// operation writes or loads them together.
func (s *schema) connectAll(ctx context.Context, models []reflect.Value, operation string) (context.Context, error) {
	if !s.connector || len(models) == 0 {
		return ctx, nil
	}
	bound, err := s.connect(ctx, models[0])
	if err != nil {
		return ctx, err
	}
	for i, m := range models[1:] {
		other, err := s.connect(ctx, m)
		if err != nil {
			return ctx, err
		}
		if db.From(other).Pool() != db.From(bound).Pool() {
			return ctx, fmt.Errorf("model: %s takes %s models that share a connection, but the one at index %d chooses another connection than the first", operation, s.name, i+1)
		}
	}

	return bound, nil
}

// connectRelated returns ctx bound to the connection of a relationship of
// the model that v holds: the related model's when it has a Connector, and
// otherwise the model's own.
func (s *schema) connectRelated(ctx context.Context, v reflect.Value, related *schema) (context.Context, error) {
	if related.connector {
		return related.connect(ctx, reflect.Value{})
	}

	return s.connect(ctx, v)
}

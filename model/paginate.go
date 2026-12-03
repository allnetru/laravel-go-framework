package model

import (
	"context"

	"go.laravel.com/db"
	"go.laravel.com/pagination"
)

// Paginate counts all matching models and loads the requested page into a
// [*pagination.Paginator], including any relationships requested via
// [Builder.With]:
//
//	posts, err := model.Query[Post]().Latest("id").Paginate(r, r.Page(15))
func (b *Builder[T]) Paginate(ctx context.Context, page pagination.Page) (*pagination.Paginator[T], error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return nil, err
	}

	return b.query.PaginateFunc(ctx, page, b.page)
}

// SimplePaginate loads the requested page into a
// [*pagination.SimplePaginator], fetching one extra row instead of running a
// count query to determine whether another page follows.
func (b *Builder[T]) SimplePaginate(ctx context.Context, page pagination.Page) (*pagination.SimplePaginator[T], error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return nil, err
	}

	return b.query.SimplePaginateFunc(ctx, page, b.page)
}

// CursorPaginate loads the page of models after or before page.Cursor into a
// [*pagination.CursorPaginator]. If the query has no explicit ordering, it
// orders by primary key:
//
//	posts, err := model.Query[Post]().Latest("created_at").Latest("id").CursorPaginate(r, r.Page(15))
func (b *Builder[T]) CursorPaginate(ctx context.Context, page pagination.Page) (*pagination.CursorPaginator[T], error) {
	ctx, err := b.context(ctx)
	if err != nil {
		return nil, err
	}

	return b.query.CursorPaginateFunc(ctx, page, b.page)
}

// page reads a page's models as Get reads any query's models, on ctx,
// which is bound to the builder's connection.
func (b *Builder[T]) page(ctx context.Context, q *db.Query) ([]T, error) {
	models, err := b.get(ctx, q)
	if err != nil {
		return models, err
	}

	return models, b.loadAll(ctx, models)
}
